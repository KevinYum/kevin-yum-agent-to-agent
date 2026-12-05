package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

const mediaPayloadPrefix = `{"__a2a_media":true,`

type pendingMediaPayload struct {
	Marker    bool     `json:"__a2a_media"`
	Text      string   `json:"text,omitempty"`
	ImageKeys []string `json:"image_keys"`
}

func encodePendingMedia(text string, imageKeys []string) (string, error) {
	data, err := json.Marshal(pendingMediaPayload{Marker: true, Text: strings.TrimSpace(text), ImageKeys: imageKeys})
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func parsePostContent(raw string) (string, []string, error) {
	type postNode struct {
		Tag      string `json:"tag"`
		Text     string `json:"text"`
		Href     string `json:"href"`
		ImageKey string `json:"image_key"`
		UserName string `json:"user_name"`
	}
	type postDoc struct {
		Title   string       `json:"title"`
		Content [][]postNode `json:"content"`
	}
	var doc postDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return "", nil, err
	}
	if doc.Title == "" && len(doc.Content) == 0 {
		var localized map[string]postDoc
		if err := json.Unmarshal([]byte(raw), &localized); err != nil {
			return "", nil, err
		}
		for _, locale := range []string{"zh_cn", "en_us", "ja_jp"} {
			if candidate, ok := localized[locale]; ok && (candidate.Title != "" || len(candidate.Content) > 0) {
				doc = candidate
				break
			}
		}
		if doc.Title == "" && len(doc.Content) == 0 {
			for _, candidate := range localized {
				if candidate.Title != "" || len(candidate.Content) > 0 {
					doc = candidate
					break
				}
			}
		}
	}
	var lines []string
	if title := strings.TrimSpace(doc.Title); title != "" {
		lines = append(lines, title)
	}
	var images []string
	for _, paragraph := range doc.Content {
		var parts []string
		for _, node := range paragraph {
			switch node.Tag {
			case "text":
				parts = append(parts, node.Text)
			case "a":
				if node.Text != "" && node.Href != "" && node.Text != node.Href {
					parts = append(parts, fmt.Sprintf("%s (%s)", node.Text, node.Href))
				} else if node.Text != "" {
					parts = append(parts, node.Text)
				} else if node.Href != "" {
					parts = append(parts, node.Href)
				}
			case "img":
				if key := strings.TrimSpace(node.ImageKey); key != "" {
					images = append(images, key)
				}
			}
		}
		if line := strings.TrimSpace(strings.Join(parts, "")); line != "" {
			lines = append(lines, line)
		}
	}
	text := leadingMentions.ReplaceAllString(strings.Join(lines, "\n"), "")
	return strings.TrimSpace(text), images, nil
}

func imageExtension(data []byte) string {
	switch http.DetectContentType(data) {
	case "image/png":
		return ".png"
	case "image/jpeg":
		return ".jpg"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	case "image/bmp":
		return ".bmp"
	default:
		return ".img"
	}
}

func safeMediaSegment(raw string) string {
	var builder strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			builder.WriteRune(r)
		} else {
			builder.WriteByte('_')
		}
	}
	out := builder.String()
	if out == "" {
		return "msg"
	}
	return out
}

func (adapter *Adapter) DownloadImage(ctx context.Context, roomID, messageID, imageKey string, index int) (string, error) {
	data, err := adapter.Bot.request(ctx, "GET",
		"/im/v1/messages/"+url.PathEscape(messageID)+"/resources/"+url.PathEscape(imageKey),
		url.Values{"type": {"image"}}, nil, nil)
	if err != nil {
		return "", err
	}
	if len(data) == 0 {
		return "", errors.New("empty image response")
	}
	baseDir := strings.TrimSpace(adapter.MediaDir)
	if baseDir == "" {
		baseDir = filepath.Join(os.TempDir(), "a2a-media")
	}
	dir := filepath.Join(baseDir, safeMediaSegment(roomID))
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	pruneOldMedia(dir, time.Now().Add(-7*24*time.Hour))
	name := fmt.Sprintf("%s_%d%s", safeMediaSegment(messageID), index+1, imageExtension(data))
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0600); err != nil {
		return "", err
	}
	return path, nil
}

func pruneOldMedia(dir string, cutoff time.Time) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err == nil && info.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(dir, entry.Name()))
		}
	}
}

func (adapter *Adapter) prepareMediaEvent(ctx context.Context, event model.InboxEvent) (string, error) {
	var payload pendingMediaPayload
	if err := json.Unmarshal([]byte(event.Body), &payload); err != nil {
		return "", err
	}
	var paths []string
	var failures []string
	for index, key := range payload.ImageKeys {
		path, err := adapter.DownloadImage(ctx, event.RoomID, event.MessageID, key, index)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", key, err))
			continue
		}
		paths = append(paths, path)
	}
	if len(paths) == 0 && payload.Text == "" {
		return "", errors.New("image download failed: " + strings.Join(failures, "; "))
	}
	var sections []string
	if payload.Text != "" {
		sections = append(sections, payload.Text)
	}
	if len(paths) > 0 {
		lines := []string{"[用户发送了图片，已自动下载到本地，请使用 read_file 查看]"}
		for _, path := range paths {
			lines = append(lines, "- "+path)
		}
		sections = append(sections, strings.Join(lines, "\n"))
	}
	if len(failures) > 0 {
		sections = append(sections, "[部分图片下载失败: "+strings.Join(failures, "; ")+"]")
	}
	return strings.Join(sections, "\n\n"), nil
}

func (adapter *Adapter) images(ctx context.Context) {
	for ctx.Err() == nil {
		var event model.InboxEvent
		err := adapter.Store.ReadDB.QueryRowContext(ctx, `SELECT message_id,room_id,body FROM inbox_events
WHERE source='human' AND prepared=0 AND state='pending' AND body LIKE '{"__a2a_media":true,%' ORDER BY created_at LIMIT 1`).
			Scan(&event.MessageID, &event.RoomID, &event.Body)
		if err == nil {
			imgCtx, cancel := context.WithTimeout(ctx, time.Minute)
			body, failure := adapter.prepareMediaEvent(imgCtx, event)
			cancel()
			if ctx.Err() != nil {
				return
			}
			err = adapter.Store.Write(ctx, func(transaction *store.Tx) error {
				if failure != nil {
					if _, err := transaction.Exec("UPDATE inbox_events SET state='superseded',prepared=1 WHERE message_id=?", event.MessageID); err != nil {
						return err
					}
					return enqueue(transaction, event.RoomID, event.MessageID, "alert", map[string]string{"tag": "ROLE_ERROR", "reason": failure.Error()})
				}
				_, err := transaction.Exec("UPDATE inbox_events SET body=?,prepared=1 WHERE message_id=? AND state='pending'", body, event.MessageID)
				return err
			})
			if err != nil {
				slog.Error("Image result persistence failed", "error", err)
			}
			adapter.Wake()
		}
		if !wait(ctx, 100*time.Millisecond) {
			return
		}
	}
}
