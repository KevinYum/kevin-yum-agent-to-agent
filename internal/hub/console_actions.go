package hub

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

type consoleView struct {
	WorkflowSignature     [32]byte
	Bucket                string
	Refreshing            bool
	Pending               bool
	LastReplyAt           time.Time
	LastResurfaceAt       time.Time
	RepliesSinceResurface int
}

func (hub *Hub) onRoomReplySent(roomID string, at time.Time) {
	hub.consoleMu.Lock()
	view := hub.consoleView(roomID)
	if at.After(view.LastReplyAt) {
		view.LastReplyAt = at
	}
	view.RepliesSinceResurface++
	hub.consoleMu.Unlock()
	hub.wakeSnapshots()
}

func (hub *Hub) readConsoleSnapshot(ctx context.Context) (console.Snapshot, error) {
	return console.New(console.Config{ReadDB: hub.Store.ReadDB, States: hub.Broker.States,
		Connected: hub.Feishu.Connected, Started: hub.Started, DisplayLimit: hub.Config.DisplayLimit}).Snapshot(ctx)
}

func (hub *Hub) consoleView(roomID string) *consoleView {
	view := hub.consoleViews[roomID]
	if view == nil {
		view = &consoleView{Bucket: "10m"}
		hub.consoleViews[roomID] = view
	}
	return view
}

func (hub *Hub) cacheConsoleState(state console.Snapshot) {
	if hub.consoleState == nil || !state.At.Before(hub.consoleState.At) {
		hub.consoleState = &state
	}
}

func (hub *Hub) stopConsole() {
	hub.consoleMu.Lock()
	hub.consoleClosed = true
	if hub.consoleCancel != nil {
		hub.consoleCancel()
	}
	hub.consoleMu.Unlock()
	hub.consoleWorkers.Wait()
}

func (hub *Hub) finishConsoleAction(roomID string) {
	_ = hub.Cards.Hold(context.Background(), roomID, false)
	hub.consoleMu.Lock()
	view := hub.consoleView(roomID)
	view.Refreshing, view.Pending = false, true
	hub.consoleMu.Unlock()
	hub.consoleWorkers.Done()
	hub.wakeSnapshots()
}

func consoleResponse(card map[string]any, at time.Time, toastType, message string) (*callback.CardActionTriggerResponse, error) {
	if !at.IsZero() {
		data, err := json.Marshal(card)
		if err != nil {
			return nil, err
		}
		card, err = feishu.TimestampedCard(string(data), at)
		if err != nil {
			return nil, err
		}
	}
	response := feishu.CardToast(toastType, message)
	response.Card = &callback.Card{Type: "raw", Data: card}
	return response, nil
}

func refreshToast(at time.Time) string {
	if at.IsZero() {
		return "已刷新"
	}
	return "已刷新 · " + at.In(time.FixedZone("CST", 8*3600)).Format("15:04:05")
}

func (hub *Hub) handleConsoleAction(ctx context.Context, incoming *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
	action := incoming.Event.Action.Value
	command, _ := action["action"].(string)
	roomID, _ := action["room_id"].(string)
	bucket, _ := action["bucket"].(string)
	if command != "console_refresh" && command != "console_bucket" {
		return feishu.CardToast("warning", "未知控制台操作"), nil
	}
	if command == "console_bucket" && bucket != "10m" && bucket != "24h" {
		return feishu.CardToast("warning", "仅支持 10m / 24h"), nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if hub.consoleContext != nil {
		stop := context.AfterFunc(hub.consoleContext, cancel)
		defer stop()
	}
	room, err := hub.Store.Room(ctx, roomID)
	if err != nil || room.Status == "closed" {
		return feishu.CardToast("warning", "房间不存在或已关闭"), nil
	}
	messageID := ""
	if location := incoming.Event.Context; location != nil {
		if location.OpenChatID != "" && location.OpenChatID != room.ChatID {
			return feishu.CardToast("warning", "卡片与房间不匹配"), nil
		}
		messageID = location.OpenMessageID
	}
	if messageID == "" {
		messageID = room.PinnedCardID
	}
	if messageID == "" {
		return feishu.CardToast("warning", "没有可更新的控制台卡片"), nil
	}
	hub.consoleMu.Lock()
	view := hub.consoleView(roomID)
	if view.Refreshing || hub.consoleClosed {
		hub.consoleMu.Unlock()
		return feishu.CardToast("info", "刷新进行中，请稍候…"), nil
	}
	view.Refreshing = true
	selectedBucket := view.Bucket
	hub.consoleWorkers.Add(1)
	hub.consoleMu.Unlock()
	defer hub.finishConsoleAction(roomID)
	if err := hub.Cards.Hold(ctx, roomID, true); err != nil {
		return feishu.CardToast("warning", "控制台更新繁忙，请稍后重试"), nil
	}
	if incoming.Event.Context == nil || incoming.Event.Context.OpenMessageID == "" {
		current, err := hub.Store.Room(ctx, roomID)
		if err != nil || current.PinnedCardID == "" {
			return feishu.CardToast("warning", "没有可更新的控制台卡片"), nil
		}
		messageID = current.PinnedCardID
	}
	state, err := hub.consoleRead(ctx)
	if err != nil {
		slog.Warn("Manual console snapshot failed", "room", roomID, "action", command, "error", err)
		if command == "console_bucket" {
			return feishu.CardToast("warning", "读取失败，请重试"), nil
		}
		return feishu.CardToast("warning", "刷新失败，请重试"), nil
	}
	targetBucket := selectedBucket
	if command == "console_bucket" {
		targetBucket = bucket
	}
	card := console.RenderCardView(state, roomID, hub.Config.ConsoleURL, targetBucket, false)
	if err := hub.Cards.AcceptCallbackCard(ctx, roomID, messageID, card); err != nil {
		return feishu.CardToast("warning", "更新失败，请重试"), nil
	}
	if incoming.Event.Context == nil || incoming.Event.Context.OpenMessageID == "" {
		if err := hub.Cards.ForceUpdateCard(ctx, roomID, messageID, card, state.At); err != nil {
			slog.Warn("Manual console PATCH failed", "room", roomID, "action", command, "error", err)
			return feishu.CardToast("warning", "更新失败，请重试"), nil
		}
	}
	hub.consoleMu.Lock()
	if command == "console_bucket" {
		view.Bucket = targetBucket
	}
	hub.cacheConsoleState(state)
	hub.consoleMu.Unlock()
	if command == "console_bucket" {
		return consoleResponse(card, state.At, "info", "已切换到 "+targetBucket)
	}
	return consoleResponse(card, state.At, "success", refreshToast(state.At))
}
