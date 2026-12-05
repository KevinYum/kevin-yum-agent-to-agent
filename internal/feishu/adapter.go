package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/reconciler"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"github.com/larksuite/oapi-sdk-go/v3/ws"
)

type Adapter struct {
	Images       *Cards
	AcceptSolved func(context.Context, string, string, string) error
	Store        *store.Store
	Bot          *Bot
	Owner        string
	Wake         func()
	StateChanged func()
	ReplySent    func(roomID string, at time.Time)
	CardAction   func(context.Context, *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error)
	FFmpeg       string
	MediaDir     string
	connected    atomic.Bool
	catchup      chan struct{}
	inbound      chan struct{}
	outbound     chan struct{}
}

func New(database *store.Store, bot *Bot, owner string, wake func()) *Adapter {
	return &Adapter{Store: database, Bot: bot, Owner: owner, Wake: wake, FFmpeg: "ffmpeg",
		Images:       NewCards(database, bot),
		AcceptSolved: (&reconciler.Reconciler{Store: database}).AcceptSolved,
		catchup:      make(chan struct{}, 1), inbound: make(chan struct{}, 1), outbound: make(chan struct{}, 1)}
}

func (adapter *Adapter) Notify() {
	for _, channel := range []chan struct{}{adapter.inbound, adapter.outbound} {
		select {
		case channel <- struct{}{}:
		default:
		}
	}
}

func (adapter *Adapter) Connected() bool { return adapter.connected.Load() }

func (adapter *Adapter) ConnectionChanged(connected bool) {
	changed := adapter.connected.Swap(connected) != connected
	if changed && adapter.StateChanged != nil {
		adapter.StateChanged()
	}
	if connected {
		select {
		case adapter.catchup <- struct{}{}:
		default:
		}
	}
}

func (adapter *Adapter) WS(appID, secret string) (*ws.Client, error) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(secret) == "" {
		return nil, errors.New("app ID and secret are required")
	}
	ready := func() { adapter.ConnectionChanged(true) }
	disconnected := func() { adapter.ConnectionChanged(false) }
	handler := adapter.eventDispatcher()
	return ws.NewClient(appID, secret, ws.WithEventHandler(handler),
		ws.WithOnReady(ready), ws.WithOnReconnected(ready),
		ws.WithOnReconnecting(disconnected), ws.WithOnDisconnected(disconnected),
		ws.WithOnError(func(err error) {
			disconnected()
			slog.Warn("Feishu WebSocket error", "error", err)
		})), nil
}

func (adapter *Adapter) eventDispatcher() *dispatcher.EventDispatcher {
	return dispatcher.NewEventDispatcher("", "").OnP2MessageReceiveV1(adapter.Handle).
		OnP2MessageReactionCreatedV1(adapter.HandleReaction).
		OnP2ChatUpdatedV1(adapter.HandleChatUpdated).OnP2CardActionTrigger(adapter.HandleCardAction)
}

func CardToast(kind, text string) *callback.CardActionTriggerResponse {
	return &callback.CardActionTriggerResponse{Toast: &callback.Toast{Type: kind, Content: text}}
}

func (adapter *Adapter) HandleCardAction(ctx context.Context, incoming *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
	if incoming == nil || incoming.Event == nil || incoming.Event.Operator == nil ||
		adapter.Owner == "" || incoming.Event.Operator.OpenID != adapter.Owner {
		return CardToast("warning", "仅 Owner 可操作控制台"), nil
	}
	if incoming.Event.Action == nil || adapter.CardAction == nil {
		return CardToast("warning", "控制台操作暂不可用"), nil
	}
	return adapter.CardAction(ctx, incoming)
}

func value(pointer *string) string {
	if pointer == nil {
		return ""
	}
	return *pointer
}

func (adapter *Adapter) Handle(ctx context.Context, incoming *larkim.P2MessageReceiveV1) error {
	if adapter.Store == nil {
		return errors.New("probe does not acknowledge messages")
	}
	if incoming == nil || incoming.Event == nil || incoming.Event.Message == nil ||
		incoming.Event.Sender == nil || incoming.Event.Sender.SenderId == nil {
		return nil
	}
	message, sender := incoming.Event.Message, incoming.Event.Sender
	if value(sender.SenderType) != "user" {
		return nil
	}
	return adapter.Receive(ctx, value(message.MessageId), value(message.ChatId),
		value(sender.SenderId.OpenId), value(message.MessageType), value(message.Content), value(message.CreateTime))
}

var leadingMentions = regexp.MustCompile(`^(?:\s*@_user_[0-9]+\s*)+`)

func (adapter *Adapter) Receive(ctx context.Context, id, chat, sender, kind, content, created string) error {
	if id == "" || (kind != "text" && kind != "audio" && kind != "image" && kind != "post") {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var roomID string
	err := adapter.Store.ReadDB.QueryRowContext(ctx, "SELECT room_id FROM rooms WHERE chat_id=? AND status!='closed'", chat).Scan(&roomID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	timestamp, err := strconv.ParseInt(created, 10, 64)
	if err != nil {
		return err
	}
	event := model.InboxEvent{MessageID: id, RoomID: roomID, SenderOpenID: sender,
		Source: "human", TargetRole: "coordinator", CreatedAt: timestamp}
	needsPrepare := false
	switch kind {
	case "text", "audio":
		var body struct {
			Text    string `json:"text"`
			FileKey string `json:"file_key"`
		}
		if err := json.Unmarshal([]byte(content), &body); err != nil {
			return err
		}
		if kind == "audio" {
			event.Source, event.Body, needsPrepare = "voice", body.FileKey, true
		} else {
			event.Body = leadingMentions.ReplaceAllString(body.Text, "")
		}
	case "image":
		var body struct {
			ImageKey string `json:"image_key"`
		}
		if err := json.Unmarshal([]byte(content), &body); err != nil {
			return err
		}
		if strings.TrimSpace(body.ImageKey) == "" {
			return nil
		}
		encoded, err := encodePendingMedia("", []string{strings.TrimSpace(body.ImageKey)})
		if err != nil {
			return err
		}
		event.Body, needsPrepare = encoded, true
	case "post":
		text, imageKeys, err := parsePostContent(content)
		if err != nil {
			return err
		}
		if text == "" && len(imageKeys) == 0 {
			return nil
		}
		if len(imageKeys) > 0 {
			encoded, err := encodePendingMedia(text, imageKeys)
			if err != nil {
				return err
			}
			event.Body, needsPrepare = encoded, true
		} else {
			event.Body = text
		}
	}
	if sender != adapter.Owner || adapter.Owner == "" {
		event.State = "superseded"
	}
	err = adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		inserted, err := transaction.InsertInbox(event)
		if err != nil || !inserted {
			return err
		}
		if needsPrepare && event.State != "superseded" {
			_, err = transaction.ExecContext(ctx, "UPDATE inbox_events SET prepared=0 WHERE message_id=?", id)
		}
		return err
	})
	if err == nil {
		adapter.Wake()
		adapter.Notify()
	}
	return err
}

func (adapter *Adapter) CatchupActiveRooms(ctx context.Context) error {
	rooms, err := adapter.Store.Rooms(ctx)
	if err != nil {
		return err
	}
	var failures []error
rooms:
	for _, room := range rooms {
		if room.Status == "closed" {
			continue
		}
		page := ""
		for {
			var result struct {
				Items []struct {
					MessageID  string `json:"message_id"`
					MsgType    string `json:"msg_type"`
					CreateTime string `json:"create_time"`
					Sender     struct {
						ID         string `json:"id"`
						SenderType string `json:"sender_type"`
					} `json:"sender"`
					Body struct {
						Content string `json:"content"`
					} `json:"body"`
				} `json:"items"`
				HasMore   bool   `json:"has_more"`
				PageToken string `json:"page_token"`
			}
			_, err := adapter.Bot.request(ctx, "GET", "/im/v1/messages", url.Values{
				"container_id_type": {"chat"}, "container_id": {room.ChatID},
				"start_time": {strconv.FormatInt(max(0, room.LastSeenCreateTime/1000-1), 10)},
				"sort_type":  {"ByCreateTimeAsc"}, "page_size": {"50"}, "page_token": {page},
			}, nil, &result)
			if err != nil {
				slog.Warn("Feishu room catchup failed", "room", room.RoomID, "error", err)
				failures = append(failures, err)
				continue rooms
			}
			for _, message := range result.Items {
				if message.Sender.SenderType != "user" {
					continue
				}
				if err := adapter.Receive(ctx, message.MessageID, room.ChatID, message.Sender.ID,
					message.MsgType, message.Body.Content, message.CreateTime); err != nil {
					slog.Warn("Feishu room catchup failed", "room", room.RoomID, "error", err)
					failures = append(failures, err)
					continue rooms
				}
			}
			if !result.HasMore {
				break
			}
			if result.PageToken == "" || result.PageToken == page {
				err := errors.New("catchup pagination did not advance")
				slog.Warn("Feishu room catchup failed", "room", room.RoomID, "error", err)
				failures = append(failures, err)
				continue rooms
			}
			page = result.PageToken
		}
	}
	if err := adapter.CatchupSolved(ctx); err != nil {
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

func (adapter *Adapter) Run(ctx context.Context) {
	var workers sync.WaitGroup
	for _, work := range []func(context.Context){adapter.messages, adapter.reactions, adapter.voices, adapter.images, adapter.chatNames} {
		workers.Add(1)
		go func() { defer workers.Done(); work(ctx) }()
	}
	defer workers.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-adapter.catchup:
			for attempts := 0; ; attempts++ {
				err := adapter.CatchupActiveRooms(ctx)
				if err == nil || ctx.Err() != nil {
					break
				}
				slog.Warn("Feishu catchup failed", "error", err)
				if !wait(ctx, RetryDelay(err, attempts)) {
					return
				}
			}
		}
	}
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
