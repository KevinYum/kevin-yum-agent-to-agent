package feishu

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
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
		if !strings.Contains(payload["content"], "collapsible_panel") || !strings.Contains(payload["content"], "最近刷新：") {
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

func TestManualForcePatchBypassesHashAndTargetsOnlyRequestedMessage(t *testing.T) {
	calls := make(chan string, 10)
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != "PATCH" {
			t.Errorf("manual update must PATCH, not %s", request.Method)
		}
		calls <- request.URL.Path
		fmt.Fprint(writer, `{"code":0}`)
	})
	now := time.Now()
	if _, err := adapter.Store.WriteDB.Exec("UPDATE rooms SET pinned_card_id='pinned',pinned_card_created_at=?", now.Unix()); err != nil {
		t.Fatal(err)
	}
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	business := Card("console", "same", "blue")
	if err := cards.UpdateCard(context.Background(), "room", business, now); err != nil {
		t.Fatal(err)
	}
	if err := cards.UpdateCard(context.Background(), "room", business, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 1 {
		t.Fatal("normal timestamp change PATCHed", len(calls))
	}
	if err := cards.ForceUpdateCard(context.Background(), "room", "", business, now.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 {
		t.Fatal("manual same-hash refresh skipped")
	}
	before, err := adapter.Store.Meta(context.Background(), "card:room")
	if err != nil {
		t.Fatal(err)
	}
	if err := cards.ForceUpdateCard(context.Background(), "room", "sample", Card("sample", "different", "blue"), now); err != nil {
		t.Fatal(err)
	}
	after, err := adapter.Store.Meta(context.Background(), "card:room")
	if err != nil || before != after {
		t.Fatal("sample changed pin receipt", before, after, err)
	}
	for _, expected := range []string{"pinned", "pinned", "sample"} {
		if path := <-calls; !strings.HasSuffix(path, "/"+expected) {
			t.Fatal(path, expected)
		}
	}
	cards.Request("room", "old", "stale", now)
	if err := cards.Hold(context.Background(), "room", true); err != nil {
		t.Fatal(err)
	}
	cards.Request("room", "old", "stale", now)
	if len(cards.pending) != 0 {
		t.Fatal("loading room retained background update")
	}
	if err := cards.Hold(context.Background(), "room", false); err != nil {
		t.Fatal(err)
	}
	if err := cards.UpdateCard(context.Background(), "room", business, now.Add(3*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 0 {
		t.Fatal("force did not save pin fingerprint")
	}
}

func TestUnifiedRefreshTimestampIsUniqueAndBeijingTime(t *testing.T) {
	data, _ := json.Marshal(Card("title", "body", "blue"))
	at := time.Date(2026, 12, 5, 2, 35, 15, 0, time.UTC)
	for range 2 {
		card, err := TimestampedCard(string(data), at)
		if err != nil {
			t.Fatal(err)
		}
		data, _ = json.Marshal(card)
	}
	if strings.Count(string(data), "最近刷新：") != 1 || !strings.Contains(string(data), "最近刷新：2026-12-05 10:35:15 北京时间") ||
		strings.Contains(string(data), "快照于") {
		t.Fatal(string(data))
	}
}

func TestInteractiveWriteLockHonorsCallbackDeadline(t *testing.T) {
	cards := NewCards(nil, nil)
	if err := cards.lockWrite(context.Background(), "room"); err != nil {
		t.Fatal(err)
	}
	defer cards.unlockWrite("room")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := cards.Hold(ctx, "room", true); err == nil {
		t.Fatal("busy writer ignored callback deadline")
	}
	if time.Since(started) > time.Second {
		t.Fatal("callback blocked behind network writer")
	}
	if cards.held["room"] {
		t.Fatal("failed hold left room blocked")
	}
}

// The same running DAG used to upload a new image every minute.
func TestUnchangedRunningDAGUsesOneImage(t *testing.T) {
	var renders, uploads atomic.Int32
	adapter, _ := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/images") {
			uploads.Add(1)
			fmt.Fprint(w, `{"code":0,"data":{"image_key":"cached-image"}}`)
			return
		}
		fmt.Fprint(w, `{"code":0}`)
	})
	ctx := context.Background()
	now := time.Now()
	if _, err := adapter.Store.WriteDB.Exec("UPDATE rooms SET pinned_card_id='pin',pinned_card_created_at=?", now.Unix()); err != nil {
		t.Fatal(err)
	}
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	cards.Rasterizer = func(context.Context, string) ([]byte, error) { renders.Add(1); return []byte("png"), nil }
	wf, err := workflow.New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "build", Role: "worker"}}})
	if err != nil {
		t.Fatal(err)
	}
	wf.State.Nodes["build"].Status, wf.State.Nodes["build"].ActiveTurnID = model.NodeRunning, "turn"
	turns := []model.Turn{{TurnID: "turn", Phase: model.Running, CreatedAt: now.Add(-time.Minute).UnixMilli()}}
	for _, offset := range []time.Duration{0, 0, 5 * time.Minute, time.Hour} {
		content := PinnedContent{Title: "live", Text: "progress", Color: "blue", ImageSVG: workflow.RenderSVG(wf, true, turns, now.Add(offset))}
		if err := cards.UpdateSlot(ctx, "room", "", content, now.Add(offset)); err != nil {
			t.Fatal(err)
		}
	}
	if renders.Load() != 1 || uploads.Load() != 1 {
		t.Fatalf("unchanged DAG rendered %d times and uploaded %d times", renders.Load(), uploads.Load())
	}
}

// Even the same room's interactive writer must remain available during image preparation.
func TestCardRunnerPreparesImageBeforeRoomWrite(t *testing.T) {
	adapter, _ := setup(t, func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"code":0}`) })
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Debounce, cards.MaxWait = 0, 0
	ctx, cancel := context.WithCancel(context.Background())
	entered := make(chan struct{})
	cards.Rasterizer = func(context.Context, string) ([]byte, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	cards.RequestSlot("room", "", PinnedContent{ImageSVG: "<svg/>"}, time.Now())
	done := make(chan struct{})
	go func() { defer close(done); cards.Run(ctx) }()
	defer func() { cancel(); <-done }()
	<-entered
	holdCtx, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer stop()
	if err := cards.Hold(holdCtx, "room", true); err != nil {
		t.Fatal("image preparation held the room writer", err)
	}
}

func TestImageKeyCachesPersistentHitsInMemory(t *testing.T) {
	adapter, _ := setup(t, func(w http.ResponseWriter, _ *http.Request) { t.Error("cached image reached the API") })
	svg := "<svg/>"
	key := fmt.Sprintf("img_cache:%x", sha256.Sum256([]byte(svg)))
	if err := adapter.Store.Write(context.Background(), func(tx *store.Tx) error { return tx.SetMeta(key, "persisted-image") }); err != nil {
		t.Fatal(err)
	}
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Rasterizer = func(context.Context, string) ([]byte, error) { t.Error("cached image rendered again"); return nil, nil }
	if got := cards.imageKey(context.Background(), svg); got != "persisted-image" {
		t.Fatal(got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := cards.imageKey(ctx, svg); got != "persisted-image" {
		t.Fatal("memory hit attempted a canceled SQLite read", got)
	}
}

func TestRoomWritersAreIndependentAndRemovedWhenIdle(t *testing.T) {
	cards := NewCards(nil, nil)
	ctx := context.Background()
	if err := cards.lockWrite(ctx, "task"); err != nil {
		t.Fatal(err)
	}
	if err := cards.lockWrite(ctx, "console"); err != nil {
		t.Fatal(err)
	}
	cards.unlockWrite("console")
	done := make(chan error, 1)
	go func() { done <- cards.lockWrite(ctx, "task") }()
	select {
	case <-done:
		t.Fatal("same room has two writers")
	case <-time.After(10 * time.Millisecond):
	}
	cards.unlockWrite("task")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	cards.unlockWrite("task")
	if len(cards.writing) != 0 {
		t.Fatal("idle room retained writer channels", cards.writing)
	}
}

func TestConcurrentCardRefreshDoesNotRepeatResurface(t *testing.T) {
	var cards *Cards
	var sends atomic.Int32
	operations := make(chan string, 16)
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		operations <- request.Method + " " + request.URL.Path
		if request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages") {
			if sends.Add(1) == 1 {
				if err := cards.RequestCard("room", Card("console", "updated during send", "blue"), time.Now()); err != nil {
					t.Error(err)
				}
			}
			fmt.Fprint(writer, `{"code":0,"data":{"message_id":"new-bottom"}}`)
			return
		}
		fmt.Fprint(writer, `{"code":0,"data":{}}`)
	})
	now := time.Now()
	if _, err := adapter.Store.WriteDB.Exec("UPDATE rooms SET pinned_card_id='old-top',pinned_card_created_at=?", now.Unix()); err != nil {
		t.Fatal(err)
	}
	cards = NewCards(adapter.Store, adapter.Bot)
	cards.Debounce, cards.MaxWait = 0, 0
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	if err := cards.RequestResurfaceCard("room", Card("console", "fresh", "blue"), now); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { cards.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cards.mu.Lock()
		dirty := cards.pending["room"].dirty
		cards.mu.Unlock()
		if !dirty {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("card updates did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	var got []string
	for len(operations) > 0 {
		got = append(got, <-operations)
	}
	want := []string{
		"POST /open-apis/im/v1/messages",
		"POST /open-apis/im/v1/pins",
		"DELETE /open-apis/im/v1/pins/old-top",
		"DELETE /open-apis/im/v1/messages/old-top",
		"PATCH /open-apis/im/v1/messages/new-bottom",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("concurrent refresh must patch the new bottom card, not withdraw it again: got %v; want %v", got, want)
	}
}

func TestCardRunnerRetainsResurfaceAfterSendFailure(t *testing.T) {
	adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != "POST" || !strings.HasSuffix(request.URL.Path, "/messages") {
			t.Errorf("unexpected operation %s %s", request.Method, request.URL.Path)
		}
		writer.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(writer, `{"code":500,"msg":"transient"}`)
	})
	cards := NewCards(adapter.Store, adapter.Bot)
	cards.Debounce, cards.MaxWait = 0, 0
	cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	if err := cards.RequestResurfaceCard("room", Card("console", "fresh", "blue"), time.Now()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { cards.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cards.mu.Lock()
		update := cards.pending["room"]
		cards.mu.Unlock()
		if update.attempts > 0 {
			if !update.dirty || !update.resurface || update.retry.IsZero() {
				t.Fatalf("failed send lost the pending resurface retry: %+v", update)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("failed send did not schedule a retry")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestResurfaceOrderWithdrawAndStubFallback(t *testing.T) {
	t.Run("withdraw-primary", func(t *testing.T) {
		var ops []string
		adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
			ops = append(ops, request.Method+" "+request.URL.Path)
			if request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages") {
				fmt.Fprint(writer, `{"code":0,"data":{"message_id":"new-bottom"}}`)
				return
			}
			fmt.Fprint(writer, `{"code":0,"data":{}}`)
		})
		now := time.Now()
		if _, err := adapter.Store.WriteDB.Exec("UPDATE rooms SET pinned_card_id='old-top',pinned_card_created_at=?", now.Unix()); err != nil {
			t.Fatal(err)
		}
		cards := NewCards(adapter.Store, adapter.Bot)
		cards.Limiter = rate.NewLimiter(rate.Inf, 1)
		if err := cards.ResurfaceCard(context.Background(), "room", Card("console", "fresh", "blue"), now); err != nil {
			t.Fatal(err)
		}
		want := []string{
			"POST /open-apis/im/v1/messages",
			"POST /open-apis/im/v1/pins",
			"DELETE /open-apis/im/v1/pins/old-top",
			"DELETE /open-apis/im/v1/messages/old-top",
		}
		if len(ops) != len(want) {
			t.Fatalf("ops=%v want=%v", ops, want)
		}
		for i := range want {
			if ops[i] != want[i] {
				t.Fatalf("op[%d]=%s want %s (all=%v)", i, ops[i], want[i], ops)
			}
		}
		room, err := adapter.Store.Room(context.Background(), "room")
		if err != nil || room.PinnedCardID != "new-bottom" {
			t.Fatalf("pinned_card_id=%s err=%v", room.PinnedCardID, err)
		}
		// Subsequent update patches the new bottom card, never old-top.
		ops = nil
		if err := cards.UpdateCard(context.Background(), "room", Card("console", "v2", "blue"), now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if len(ops) != 1 || ops[0] != "PATCH /open-apis/im/v1/messages/new-bottom" {
			t.Fatalf("subsequent update ops=%v", ops)
		}
	})

	t.Run("stub-fallback-and-transient-retry", func(t *testing.T) {
		var withdrawAttempts atomic.Int32
		var stubPatched string
		var sends atomic.Int32
		adapter, _ := setup(t, func(writer http.ResponseWriter, request *http.Request) {
			if request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages") {
				sends.Add(1)
				fmt.Fprint(writer, `{"code":0,"data":{"message_id":"new-card"}}`)
				return
			}
			if request.Method == "DELETE" && strings.HasSuffix(request.URL.Path, "/messages/old-card") {
				if withdrawAttempts.Add(1) == 1 {
					writer.WriteHeader(http.StatusInternalServerError)
					fmt.Fprint(writer, `{"code":500,"msg":"transient"}`)
					return
				}
				writer.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(writer, `{"code":230010,"msg":"cannot recall"}`)
				return
			}
			if request.Method == "PATCH" && strings.HasSuffix(request.URL.Path, "/messages/old-card") {
				var payload map[string]string
				_ = json.NewDecoder(request.Body).Decode(&payload)
				stubPatched = payload["content"]
				fmt.Fprint(writer, `{"code":0}`)
				return
			}
			fmt.Fprint(writer, `{"code":0,"data":{}}`)
		})
		now := time.Now()
		if _, err := adapter.Store.WriteDB.Exec("UPDATE rooms SET pinned_card_id='old-card',pinned_card_created_at=?", now.Unix()); err != nil {
			t.Fatal(err)
		}
		cards := NewCards(adapter.Store, adapter.Bot)
		cards.Limiter = rate.NewLimiter(rate.Inf, 1)
		// First call hits transient 500 on withdraw; new card is already pinned and saved.
		if err := cards.ResurfaceCard(context.Background(), "room", Card("console", "fresh", "blue"), now); err == nil {
			t.Fatal("expected transient withdraw failure to retry")
		}
		// Retry via normal UpdateCard finishes retirement without resending a duplicate card, falling back to A2 stub.
		if err := cards.UpdateCard(context.Background(), "room", Card("console", "fresh", "blue"), now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if sends.Load() != 1 {
			t.Fatalf("duplicate card sent on retry: %d", sends.Load())
		}
		if !strings.Contains(stubPatched, "控制台已移至会话底部最新消息") {
			t.Fatalf("A2 stub fallback missing: %q", stubPatched)
		}
	})
}
