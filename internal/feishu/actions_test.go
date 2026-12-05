package feishu

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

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
