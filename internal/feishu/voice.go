package feishu

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/runner"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func (adapter *Adapter) Transcribe(ctx context.Context, id, key string) (string, error) {
	audio, err := adapter.Bot.request(ctx, "GET", "/im/v1/messages/"+url.PathEscape(id)+"/resources/"+url.PathEscape(key),
		url.Values{"type": {"file"}}, nil, nil)
	if err != nil {
		return "", err
	}
	directory, err := os.MkdirTemp("", "a2a-voice-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(directory)
	source := filepath.Join(directory, "audio")
	if err := os.WriteFile(source, audio, 0600); err != nil {
		return "", err
	}
	command := exec.CommandContext(ctx, adapter.FFmpeg, "-nostdin", "-v", "error", "-i", source,
		"-ac", "1", "-ar", "16000", "-f", "s16le", "pipe:1")
	var stderr bytes.Buffer
	command.Stderr = &stderr
	pcm, err := command.Output()
	if err != nil {
		return "", errors.New("ffmpeg conversion failed: " + stderr.String())
	}
	var text []string
	for _, chunk := range runner.VoiceChunks(len(pcm), id) {
		var result struct {
			RecognitionText string `json:"recognition_text"`
		}
		_, err := adapter.Bot.request(ctx, "POST", "/speech_to_text/v1/speech/file_recognize", nil,
			map[string]any{
				"speech": map[string]string{"speech": base64.StdEncoding.EncodeToString(pcm[chunk.Offset : chunk.Offset+chunk.Length])},
				"config": map[string]string{"file_id": chunk.FileID, "format": "pcm", "engine_type": "16k_auto"},
			}, &result)
		if err != nil {
			return "", err
		}
		text = append(text, result.RecognitionText)
	}
	transcript := strings.TrimSpace(strings.Join(text, "\n"))
	if transcript == "" {
		return "", errors.New("empty voice transcript")
	}
	return transcript, nil
}

func (adapter *Adapter) voices(ctx context.Context) {
	for ctx.Err() == nil {
		var event model.InboxEvent
		err := adapter.Store.ReadDB.QueryRowContext(ctx, `SELECT message_id,room_id,body FROM inbox_events
WHERE source='voice' AND prepared=0 AND state='pending' ORDER BY created_at LIMIT 1`).
			Scan(&event.MessageID, &event.RoomID, &event.Body)
		if err == nil {
			voiceContext, cancel := context.WithTimeout(ctx, 3*time.Minute)
			text, failure := adapter.Transcribe(voiceContext, event.MessageID, event.Body)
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
				_, err := transaction.Exec("UPDATE inbox_events SET body=?,prepared=1 WHERE message_id=? AND state='pending'", text, event.MessageID)
				return err
			})
			if err != nil {
				slog.Error("Voice result persistence failed", "error", err)
			}
			adapter.Wake()
		}
		if !wait(ctx, 100*time.Millisecond) {
			return
		}
	}
}
