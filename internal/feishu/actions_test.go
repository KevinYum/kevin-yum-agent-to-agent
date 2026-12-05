package feishu

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

func TestCardActionDispatcherRegistrationAndOwnerAuthorization(t *testing.T) {
	adapter := New(nil, nil, "owner", func() {})
	calls := 0
	adapter.CardAction = func(ctx context.Context, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
		calls++
		return CardToast("info", "accepted"), nil
	}
	dispatch := adapter.eventDispatcher()
	for _, operator := range []string{"stranger", "owner"} {
		body, _ := json.Marshal(map[string]any{"schema": "2.0", "header": map[string]string{"event_type": "card.action.trigger"},
			"event": map[string]any{"operator": map[string]string{"open_id": operator},
				"action": map[string]any{"tag": "button", "value": map[string]string{"action": "console_refresh", "room_id": "room"}}}})
		response := dispatch.Handle(context.Background(), &larkevent.EventReq{Header: map[string][]string{}, Body: body})
		if response.StatusCode != http.StatusOK {
			t.Fatal(response)
		}
		var reply callback.CardActionTriggerResponse
		if err := json.Unmarshal(response.Body, &reply); err != nil {
			t.Fatal(err)
		}
		if operator == "stranger" && (calls != 0 || reply.Toast.Type != "warning") {
			t.Fatal("non-owner reached hook", calls, reply)
		}
		if operator == "owner" && (calls != 1 || reply.Toast.Content != "accepted") {
			t.Fatal("callback not registered", calls, reply)
		}
	}
	for _, incoming := range []*callback.CardActionTriggerEvent{nil, {}, {Event: &callback.CardActionTriggerRequest{}}} {
		response, err := adapter.HandleCardAction(context.Background(), incoming)
		if err != nil || response.Toast.Type != "warning" {
			t.Fatal(response, err)
		}
	}
}

func TestReactionAndConsoleCallbacksShareDispatcher(t *testing.T) {
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		t.Error("dispatcher registration test must not call Feishu")
	})
	ctx := context.Background()
	if err := adapter.Store.Write(ctx, func(transaction *store.Tx) error {
		return transaction.PutSolveState("room", store.SolveState{OutboxID: "done", MessageID: "completion"})
	}); err != nil {
		t.Fatal(err)
	}
	reactions, actions := 0, 0
	adapter.AcceptSolved = func(ctx context.Context, roomID, messageID, source string) error {
		if roomID != "room" || messageID != "completion" || source != "reaction" {
			t.Error(roomID, messageID, source)
		}
		reactions++
		return nil
	}
	adapter.CardAction = func(context.Context, *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
		actions++
		return CardToast("info", "accepted"), nil
	}
	dispatch := adapter.eventDispatcher()
	for _, incoming := range []struct {
		kind  string
		event map[string]any
	}{
		{"im.message.reaction.created_v1", map[string]any{
			"operator_type": "user", "user_id": map[string]string{"open_id": adapter.Owner},
			"reaction_type": map[string]string{"emoji_type": "THUMBSUP"}, "message_id": "completion",
		}},
		{"card.action.trigger", map[string]any{
			"operator": map[string]string{"open_id": adapter.Owner},
			"action":   map[string]any{"tag": "button", "value": map[string]string{"action": "console_refresh", "room_id": "room"}},
		}},
	} {
		body, _ := json.Marshal(map[string]any{"schema": "2.0", "header": map[string]string{"event_type": incoming.kind}, "event": incoming.event})
		response := dispatch.Handle(ctx, &larkevent.EventReq{Header: map[string][]string{}, Body: body})
		if response.StatusCode != http.StatusOK {
			t.Fatal(incoming.kind, response)
		}
	}
	if reactions != 1 || actions != 1 {
		t.Fatal("merge dropped a shared WebSocket handler", reactions, actions)
	}
}
