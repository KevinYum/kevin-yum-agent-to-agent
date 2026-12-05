package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/reconciler"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/google/uuid"
)

func enqueue(transaction *store.Tx, roomID, key, kind string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return transaction.PutOutbox(model.OutboxItem{OutboxID: uuid.NewString(), RoomID: roomID, TurnID: key,
		Kind: kind, FeishuUUID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(key+":"+kind)).String(), Payload: payload, State: "pending"})
}

func ReplyCard(payload json.RawMessage, kind, owner string) map[string]any {
	return ReplyCardAt(payload, kind, owner, time.Now())
}

func ReplyCardAt(payload json.RawMessage, kind, owner string, at time.Time) map[string]any {
	var text string
	color, title := "blue", "A2A"
	if json.Unmarshal(payload, &text) != nil {
		var detail struct {
			Tag    string `json:"tag"`
			Reason string `json:"reason"`
			RoleID string `json:"role_id"`
			Phase  string `json:"phase"`
			TurnID string `json:"turn_id"`
		}
		_ = json.Unmarshal(payload, &detail)
		text = detail.Tag + "\n" + detail.Reason
		if kind == "alert" {
			title = detail.Tag
			if detail.RoleID != "" {
				title += " · " + detail.RoleID + " (" + detail.Phase + ")"
			}
			text = "角色: " + detail.RoleID + "\n阶段: " + detail.Phase + "\n原因: " + detail.Reason
			if detail.TurnID != "" {
				text += "\nTurn: " + detail.TurnID
			}
			if detail.RoleID == "coordinator" {
				text += "\n可重发消息重试，或发送 /new 重置会话"
			}
		}
	}
	state := ""
	if kind == "alert" {
		text = strings.NewReplacer("<", "＜", ">", "＞", "[", "［", "]", "］", "`", "｀").Replace(text)
	} else {
		state, text = reconciler.ReplyState(text)
	}
	if state == "NEED_INPUT" {
		color = "purple"
	}
	if kind == "status_card" {
		color = "orange"
		if title == "A2A" || title == "" {
			title = "⚠️ 节点状态告警"
		}
	}
	if kind == "alert" {
		color = "red"
		if title == "A2A" || title == "" {
			title = "ROLE_ERROR"
		}
	}
	if state == "NEED_INPUT" || state == "DONE_PAUSED" || kind == "alert" {
		text = "<at id=" + html.EscapeString(owner) + "></at>\n" + text
	}
	card := Card(title, text, color)
	if !at.IsZero() {
		body := card["body"].(map[string]any)
		elements := body["elements"].([]any)
		elements = append(elements, map[string]string{
			"tag":     "markdown",
			"content": "🕒 " + FormatBeijingTime(at),
		})
		body["elements"] = elements
	}
	return card
}

func (adapter *Adapter) FlushMessages(ctx context.Context) error {
	items, err := adapter.Store.PendingOutbox(ctx, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.Kind == "reaction" {
			continue
		}
		var pinned struct {
			Pinned bool `json:"pinned"`
		}
		_ = json.Unmarshal(item.Payload, &pinned)
		if pinned.Pinned {
			continue
		}
		var chat string
		if err := adapter.Store.ReadDB.QueryRowContext(ctx, "SELECT chat_id FROM rooms WHERE room_id=?", item.RoomID).Scan(&chat); err != nil {
			return err
		}
		id, failure := adapter.Bot.send(ctx, chat, item.FeishuUUID, ReplyCardAt(item.Payload, item.Kind, adapter.Owner, time.Now()))
		if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
			state, retry := "sent", int64(0)
			if failure != nil {
				state, retry = "failed", time.Now().Add(RetryDelay(failure, item.Attempts)).UnixMilli()
			} else if _, err := transaction.Exec("UPDATE outbox SET message_id=? WHERE outbox_id=?", id, item.OutboxID); err != nil {
				return err
			}
			return transaction.OutboxAttempt(item.OutboxID, state, retry)
		}); err != nil {
			return err
		}
		if failure == nil && adapter.ReplySent != nil {
			adapter.ReplySent(item.RoomID, time.Now())
		}
	}
	return nil
}

func (adapter *Adapter) SyncNames(ctx context.Context) error {
	rooms, err := adapter.Store.Rooms(ctx)
	if err != nil {
		return err
	}
	for _, room := range rooms {
		desired, err := adapter.Store.Meta(ctx, "room_state:"+room.RoomID)
		if err != nil {
			return err
		}
		applied, err := adapter.Store.Meta(ctx, "room_name_state:"+room.RoomID)
		if err != nil {
			return err
		}
		if desired == applied || room.Persistent || room.Kind != "task" {
			continue
		}
		var chat struct {
			Name string `json:"name"`
		}
		path := "/im/v1/chats/" + url.PathEscape(room.ChatID)
		if _, err := adapter.Bot.request(ctx, "GET", path, nil, nil, &chat); err != nil {
			return err
		}
		name := strings.TrimPrefix(chat.Name, "[SOLVED] ")
		if desired == "DONE_PAUSED" {
			name = "[SOLVED] " + name
		}
		if name != chat.Name {
			if _, err := adapter.Bot.request(ctx, "PUT", path, nil, map[string]string{"name": name}, nil); err != nil {
				return err
			}
		}
		if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
			if err := transaction.SetMeta("chat_name:"+room.RoomID, name); err != nil {
				return err
			}
			return transaction.SetMeta("room_name_state:"+room.RoomID, desired)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (adapter *Adapter) messages(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	nextNames := time.Time{}
	for ctx.Err() == nil {
		if err := adapter.FlushMessages(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("Outbox delivery failed", "error", err)
		}
		if time.Now().After(nextNames) {
			err := adapter.SyncNames(ctx)
			nextNames = time.Now().Add(2 * time.Second)
			if err != nil {
				nextNames = time.Now().Add(RetryDelay(err, 4))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-adapter.outbound:
		case <-ticker.C:
		}
	}
}

func (adapter *Adapter) findReaction(ctx context.Context, messageID string) (string, error) {
	identity, err := adapter.Bot.identity(ctx)
	if err != nil {
		return "", err
	}
	page := ""
	for {
		var result struct {
			Items []struct {
				ReactionID string `json:"reaction_id"`
				Operator   struct {
					OperatorID   string `json:"operator_id"`
					OperatorType string `json:"operator_type"`
				} `json:"operator"`
			} `json:"items"`
			HasMore   bool   `json:"has_more"`
			PageToken string `json:"page_token"`
		}
		_, err := adapter.Bot.request(ctx, "GET", "/im/v1/messages/"+url.PathEscape(messageID)+"/reactions",
			url.Values{"reaction_type": {"OnIt"}, "page_token": {page}, "page_size": {"100"}}, nil, &result)
		if err != nil {
			return "", err
		}
		for _, reaction := range result.Items {
			if reaction.Operator.OperatorID == identity || (reaction.Operator.OperatorType == "app" && reaction.Operator.OperatorID == adapter.Bot.AppID) {
				return reaction.ReactionID, nil
			}
		}
		if !result.HasMore {
			return "", nil
		}
		if result.PageToken == "" || result.PageToken == page {
			return "", errors.New("reaction pagination did not advance")
		}
		page = result.PageToken
	}
}

func (adapter *Adapter) SyncReactions(ctx context.Context) error {
	items, err := adapter.Store.PendingOutbox(ctx, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.Kind != "reaction" {
			continue
		}
		if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
			var payload struct {
				InputIDs []string `json:"input_ids"`
			}
			if err := json.Unmarshal(item.Payload, &payload); err != nil {
				return err
			}
			for _, id := range payload.InputIDs {
				if _, err := transaction.Exec("UPDATE inbox_events SET reaction_done=1 WHERE message_id=?", id); err != nil {
					return err
				}
			}
			return transaction.OutboxAttempt(item.OutboxID, "sent", 0)
		}); err != nil {
			return err
		}
	}
	rows, err := adapter.Store.ReadDB.QueryContext(ctx, `SELECT message_id,reaction_id,reaction_started,
(reaction_done=1 OR state!='pending') FROM inbox_events WHERE source IN ('human','voice') AND sender_open_id=?
AND (reaction_started=1 OR (reaction_done=0 AND state='pending')) ORDER BY created_at`, adapter.Owner)
	if err != nil {
		return err
	}
	type reaction struct {
		id, remote    string
		started, done bool
	}
	var records []reaction
	for rows.Next() {
		var record reaction
		if err := rows.Scan(&record.id, &record.remote, &record.started, &record.done); err != nil {
			rows.Close()
			return err
		}
		records = append(records, record)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	var failures []error
	for _, record := range records {
		if !record.done && record.remote != "" {
			continue
		}
		err = nil
		if record.remote == "" && record.started {
			record.remote, err = adapter.findReaction(ctx, record.id)
			if err != nil {
				failures = append(failures, err)
				continue
			}
		}
		path := "/im/v1/messages/" + url.PathEscape(record.id) + "/reactions"
		if !record.done && record.remote == "" {
			if _, err := adapter.Store.WriteDB.ExecContext(ctx, "UPDATE inbox_events SET reaction_started=1 WHERE message_id=?", record.id); err != nil {
				return err
			}
			var result struct {
				ReactionID string `json:"reaction_id"`
			}
			_, err = adapter.Bot.request(ctx, "POST", path, nil,
				map[string]any{"reaction_type": map[string]string{"emoji_type": "OnIt"}}, &result)
			if err == nil && result.ReactionID == "" {
				err = fmt.Errorf("missing reaction ID for %s", record.id)
			}
			record.remote = result.ReactionID
		}
		if record.done && record.remote != "" {
			_, err = adapter.Bot.request(ctx, "DELETE", path+"/"+url.PathEscape(record.remote), nil, nil, nil)
			var failure *APIError
			if errors.As(err, &failure) && (failure.Status == 404 || failure.Code == 231003) {
				err = nil
			}
		}
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if record.done {
			_, err = adapter.Store.WriteDB.ExecContext(ctx, "UPDATE inbox_events SET reaction_id='',reaction_started=0,reaction_done=1 WHERE message_id=?", record.id)
		} else {
			_, err = adapter.Store.WriteDB.ExecContext(ctx, "UPDATE inbox_events SET reaction_id=? WHERE message_id=?", record.remote, record.id)
		}
		if err != nil {
			return err
		}
	}
	return errors.Join(failures...)
}

func (adapter *Adapter) reactions(ctx context.Context) {
	for ctx.Err() == nil {
		delay := 3 * time.Second
		if err := adapter.SyncReactions(ctx); err != nil {
			slog.Warn("Reaction reconciliation failed", "error", err)
			delay = RetryDelay(err, 1)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-adapter.inbound:
			timer.Stop()
		case <-timer.C:
		}
	}
}
