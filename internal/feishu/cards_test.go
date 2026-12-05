package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"golang.org/x/time/rate"
)

func TestStructuredCardFingerprintIgnoresFooterTimeAndPreservesPanels(t *testing.T) {
	var patches atomic.Int32
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != "PATCH" {
			t.Errorf("unexpected operation %s %s", request.Method, request.URL.Path)
		}
		patches.Add(1)
		var payload map[string]string
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		if !strings.Contains(payload["content"], "collapsible_panel") || !strings.Contains(payload["content"], "快照于") {
			t.Error("missing panel or footer", payload)
		}
		fmt.Fprint(writer, `{"code":0}`)
	})
	now := time.Now()
	if err := adapter.Store.Write(context.Background(), func(transaction *store.Tx) error {
		_, err := transaction.Exec("UPDATE rooms SET pinned_card_id='existing',pinned_card_created_at=? WHERE room_id='room'", now.Unix())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	if cards.Debounce != 5*time.Second || cards.MaxWait != 15*time.Second {
		t.Fatal("refresh contract defaults changed")
	}
	card := Card("title", "business", "blue")
	body := card["body"].(map[string]any)
	body["elements"] = []any{map[string]any{"tag": "collapsible_panel", "expanded": false,
		"header":   map[string]any{"title": map[string]string{"tag": "plain_text", "content": "Details"}},
		"elements": []any{map[string]string{"tag": "markdown", "content": "same"}}}}
	before, _ := json.Marshal(card)
	for _, offset := range []time.Duration{0, time.Minute, 5 * time.Minute, time.Hour} {
		if err := cards.UpdateCard(context.Background(), "room", card, now.Add(offset)); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := json.Marshal(card)
	if patches.Load() != 1 || string(before) != string(after) {
		t.Fatal("time-only update PATCHed or mutated business content", patches.Load())
	}
	restarted := NewCards(adapter.Store, adapter.Bot)
	restarted.Limiter = rate.NewLimiter(rate.Inf, 1)
	if err := restarted.UpdateCard(context.Background(), "room", card, now.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if patches.Load() != 1 {
		t.Fatal("restart ignored persisted fingerprint")
	}
	card["header"] = map[string]any{"title": map[string]string{"tag": "plain_text", "content": "changed"}, "template": "blue"}
	if err := cards.UpdateCard(context.Background(), "room", card, now.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if patches.Load() != 2 {
		t.Fatal("business change not patched")
	}
}

func TestStructuredCardRequestsAreImmutableAndRespectMaxWait(t *testing.T) {
	cards := NewCards(nil, nil)
	now := time.Now()
	for second := 0; second <= 15; second++ {
		card := Card("title", fmt.Sprint(second), "blue")
		if err := cards.RequestCard("room", card, now.Add(time.Duration(second)*time.Second)); err != nil {
			t.Fatal(err)
		}
		card["header"] = "caller mutation"
		update := cards.pending["room"]
		if strings.Contains(update.business, "caller mutation") {
			t.Fatal("caller mutated pending payload")
		}
		if cards.due(update, now.Add(time.Duration(second)*time.Second)) != (second == 15) {
			t.Fatal("maximum wait not enforced", second)
		}
	}
	quiet := Card("title", "same", "blue")
	if err := cards.RequestCard("quiet", quiet, now); err != nil {
		t.Fatal(err)
	}
	if err := cards.RequestCard("quiet", quiet, now.Add(4*time.Second)); err != nil {
		t.Fatal(err)
	}
	if !cards.due(cards.pending["quiet"], now.Add(5*time.Second)) {
		t.Fatal("identical request postponed debounce")
	}
}

func TestCardRunnerWakesAtDebounceDeadlineWithoutPollingDelay(t *testing.T) {
	sent := make(chan struct{}, 1)
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages") {
			sent <- struct{}{}
			fmt.Fprint(writer, `{"code":0,"data":{"message_id":"sample"}}`)
			return
		}
		fmt.Fprint(writer, `{"code":0}`)
	})
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Debounce, cards.MaxWait = 20*time.Millisecond, 60*time.Millisecond
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { cards.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	cards.Request("room", "title", "same", time.Now())
	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("card runner added a polling interval beyond the debounce deadline")
	}
}
