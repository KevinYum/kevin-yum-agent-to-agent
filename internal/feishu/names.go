package feishu

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func (bot *Bot) ChatName(ctx context.Context, chatID string) (string, error) {
	var chat struct {
		Name string `json:"name"`
	}
	_, err := bot.request(ctx, "GET", "/im/v1/chats/"+url.PathEscape(chatID), nil, nil, &chat)
	if err == nil && strings.TrimSpace(chat.Name) == "" {
		err = errors.New("missing chat name")
	}
	return chat.Name, err
}

func (adapter *Adapter) CacheChatName(ctx context.Context, roomID, name string) error {
	if strings.TrimSpace(name) == "" {
		return nil
	}
	cached, err := adapter.Store.Meta(ctx, "chat_name:"+roomID)
	if err != nil || cached == name {
		return err
	}
	return adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		return transaction.SetMeta("chat_name:"+roomID, name)
	})
}

func (adapter *Adapter) RefreshChatName(ctx context.Context, roomID, chatID string) error {
	name, err := adapter.Bot.ChatName(ctx, chatID)
	if err != nil {
		return err
	}
	return adapter.CacheChatName(ctx, roomID, name)
}

func (adapter *Adapter) HandleChatUpdated(ctx context.Context, incoming *larkim.P2ChatUpdatedV1) error {
	if incoming == nil || incoming.Event == nil || incoming.Event.AfterChange == nil || incoming.Event.AfterChange.Name == nil {
		return nil
	}
	var roomID string
	err := adapter.Store.ReadDB.QueryRowContext(ctx, "SELECT room_id FROM rooms WHERE chat_id=?", value(incoming.Event.ChatId)).Scan(&roomID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return adapter.CacheChatName(ctx, roomID, value(incoming.Event.AfterChange.Name))
}

func (adapter *Adapter) chatNames(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		rooms, err := adapter.Store.Rooms(ctx)
		if err == nil {
			for _, room := range rooms {
				if err := adapter.RefreshChatName(ctx, room.RoomID, room.ChatID); err != nil && ctx.Err() == nil {
					slog.Warn("Chat name refresh failed; keeping cached name", "room", room.RoomID, "error", err)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
