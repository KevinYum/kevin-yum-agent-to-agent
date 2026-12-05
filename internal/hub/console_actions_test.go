package hub

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	"golang.org/x/time/rate"
)

type consolePatch struct{ path, content string }

func TestWorkflowCardsUseSnapshotRolesAndStartTime(t *testing.T) {
	control, patches := consoleActionSetup(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wf, err := workflow.New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "build", Role: "worker"}}})
	if err != nil {
		t.Fatal(err)
	}
	wf.State.Nodes["build"].Status, wf.State.Nodes["build"].ActiveTurnID = model.NodeRunning, "turn"
	started := time.Date(2026, 12, 5, 13, 12, 0, 0, time.UTC)
	now := time.Now()
	turn := model.Turn{TurnID: "turn", RoomID: "room", WorkflowID: wf.WorkflowID, WorkflowNodeID: "build", Phase: model.Running, CreatedAt: started.UnixMilli()}
	if err := control.Store.Write(ctx, func(tx *store.Tx) error {
		for _, live := range []bool{false, true} {
			svg := workflow.RenderSVG(wf, live, []model.Turn{turn}, now)
			if err := tx.SetMeta(fmt.Sprintf("img_cache:%x", sha256.Sum256([]byte(svg))), "cached"); err != nil {
				return err
			}
		}
		return tx.SetMeta("card_slot:room:brief", fmt.Sprintf(`{"pinned_card_id":"brief-pin","pinned_card_created_at":%d}`, now.Unix()))
	}); err != nil {
		t.Fatal(err)
	}
	room := console.Room{ID: "room", Slug: "task", Status: "active", Roles: []console.Role{
		{ID: "worker", Runner: "codex", Provider: "ferry", Model: "gpt-6-astra", Enabled: true,
			Turns: []console.Turn{{ID: turn.TurnID, WorkflowID: turn.WorkflowID, WorkflowNodeID: turn.WorkflowNodeID, Phase: "Running", CreatedAt: started.Add(-time.Hour).UnixMilli(), StartedAt: started.UnixMilli()}}},
		{ID: "disabled", Enabled: false},
	}}
	if err := control.workflowCards(ctx, room, wf, false); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); control.Cards.Run(ctx) }()
	defer func() { cancel(); <-done }()
	for range 2 {
		select {
		case patch := <-patches:
			if strings.HasSuffix(patch.path, "/brief-pin") {
				if !strings.Contains(patch.content, "Ferry-GPT (gpt-6-astra)") || strings.Contains(patch.content, "disabled") {
					t.Fatal(patch)
				}
			} else if !strings.Contains(patch.content, "build (21:12起)") || strings.Contains(patch.content, "20:12起") {
				t.Fatal(patch)
			}
		case <-time.After(time.Second):
			t.Fatal("snapshot workflow cards not sent")
		}
	}
}

func consoleActionSetup(t *testing.T) (*Hub, chan consolePatch) {
	t.Helper()
	control, err := Open(context.Background(), faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	patches := make(chan consolePatch, 20)
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "tenant_access_token") {
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
			return
		}
		if request.Method != "PATCH" {
			t.Errorf("unexpected live-card operation: %s %s", request.Method, request.URL.Path)
		}
		var payload map[string]string
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		patches <- consolePatch{request.URL.Path, payload["content"]}
		fmt.Fprint(writer, `{"code":0}`)
	}))
	t.Cleanup(func() { control.Close(); api.Close() })
	control.Cards.Bot, err = feishu.NewBot("cli_console_actions", "test-secret", lark.WithOpenBaseUrl(api.URL))
	if err != nil {
		t.Fatal(err)
	}
	control.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	control.Cards.Debounce = 0
	if err := control.Store.Write(context.Background(), func(transaction *store.Tx) error {
		return transaction.PutRoom(model.Room{RoomID: "room", Slug: "真实任务群", ChatID: "chat", Kind: "concierge", Status: "active",
			PinnedCardID: "pinned", PinnedCardCreatedAt: time.Now().Unix()})
	}); err != nil {
		t.Fatal(err)
	}
	state, err := control.consoleRead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	control.consoleState = &state
	return control, patches
}

func TestSilentProgressPatchesPinnedCardWithoutReplyOrResurface(t *testing.T) {
	control, patches := consoleActionSetup(t)
	control.Feishu.Bot = control.Cards.Bot
	control.Reconciler.WorkerCheckInterval = 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := control.Store.Write(ctx, func(tx *store.Tx) error {
		if _, err := tx.Exec("UPDATE rooms SET kind='task' WHERE room_id='room'"); err != nil {
			return err
		}
		for _, role := range []string{"coordinator", "worker-one"} {
			kind, trigger := "worker", "dispatch"
			if role == "coordinator" {
				kind, trigger = "coordinator", "dispatch_result"
			}
			agent := model.Agent{RoomID: "room", RoleID: role, RoleType: kind, Node: "mac", Runner: "agy", Enabled: true}
			if err := tx.PutAgent(agent); err != nil {
				return err
			}
			if err := tx.PutTurn(model.Turn{TurnID: role, RoomID: "room", RoleID: role, Phase: model.Running,
				Trigger: trigger, Request: &model.Start{Agent: agent}, CreatedAt: time.Now().UnixMilli()}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	reconcilerDone, snapshotDone, cardsDone := make(chan error, 1), make(chan error, 1), make(chan struct{})
	go func() { reconcilerDone <- control.Reconciler.Run(ctx) }()
	go func() { snapshotDone <- control.snapshots(ctx) }()
	go func() { control.Cards.Run(ctx); close(cardsDone) }()
	defer func() { cancel(); <-reconcilerDone; <-snapshotDone; <-cardsDone }()
	select {
	case <-patches:
	case <-time.After(3 * time.Second):
		t.Fatal("initial PATCH missing")
	}
	result := model.Result{TurnID: "coordinator", Phase: model.Succeeded, InputEvidence: "Exact", Reply: "Quiet progress"}
	if err := control.Reconciler.Handle(ctx, "mac", model.Wrap(model.TurnResult, result.TurnID, 0, result)); err != nil {
		t.Fatal(err)
	}
	found := false
	for !found {
		select {
		case patch := <-patches:
			if !strings.HasSuffix(patch.path, "/pinned") {
				t.Fatal("progress moved to another card", patch)
			}
			found = strings.Contains(patch.content, "最新进展：Quiet progress")
		case <-time.After(3 * time.Second):
			t.Fatal("progress PATCH missing")
		}
	}
	if err := control.Feishu.FlushMessages(ctx); err != nil {
		t.Fatal(err)
	}
	var replies int
	if err := control.Store.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE kind='reply'").Scan(&replies); err != nil || replies != 0 {
		t.Fatal(replies, err)
	}
	control.consoleMu.Lock()
	view := *control.consoleView("room")
	control.consoleMu.Unlock()
	if !view.LastReplyAt.IsZero() || !view.LastResurfaceAt.IsZero() || view.RepliesSinceResurface != 0 {
		t.Fatal("silent result invoked ReplySent", view)
	}
	room, err := control.Store.Room(ctx, "room")
	if err != nil || room.PinnedCardID != "pinned" {
		t.Fatal(room, err)
	}
}

func consoleAction(control *Hub, command, bucket, message string) *callback.CardActionTriggerEvent {
	return &callback.CardActionTriggerEvent{Event: &callback.CardActionTriggerRequest{
		Operator: &callback.Operator{OpenID: control.Config.OwnerOpenID},
		Action:   &callback.CallBackAction{Tag: "button", Value: map[string]any{"action": command, "room_id": "room", "bucket": bucket}},
		Context:  &callback.Context{OpenChatID: "chat", OpenMessageID: message}}}
}

func consoleIdle(t *testing.T, control *Hub) {
	t.Helper()
	await(t, func() bool {
		control.consoleMu.Lock()
		defer control.consoleMu.Unlock()
		return !control.consoleView("room").Refreshing
	})
}

func TestConsoleRefreshSynchronousCallbackAndReentry(t *testing.T) {
	for _, target := range []string{"pinned", "sample", ""} {
		t.Run(target, func(t *testing.T) {
			control, patches := consoleActionSetup(t)
			state := *control.consoleState
			state.At = state.At.Add(time.Minute)
			started, release := make(chan struct{}), make(chan struct{})
			var reads atomic.Int32
			control.consoleRead = func(ctx context.Context) (console.Snapshot, error) {
				reads.Add(1)
				close(started)
				select {
				case <-release:
					return state, nil
				case <-ctx.Done():
					return console.Snapshot{}, ctx.Err()
				}
			}
			type result struct {
				response *callback.CardActionTriggerResponse
				err      error
			}
			done := make(chan result, 1)
			go func() {
				resp, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", target))
				done <- result{resp, err}
			}()
			<-started
			for _, command := range []string{"console_refresh", "console_bucket"} {
				busy, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, command, "24h", target))
				if err != nil || busy.Card != nil || busy.Toast.Content != "刷新进行中，请稍候…" {
					t.Fatal(busy, err)
				}
			}
			if reads.Load() != 1 {
				t.Fatal("reentrant snapshot")
			}
			control.Cards.Request("room", "stale", "must not replace refresh", time.Now())
			close(release)
			got := <-done
			if got.err != nil || got.response == nil || got.response.Card == nil || got.response.Card.Type != "raw" {
				t.Fatal(got.response, got.err)
			}
			if got.response.Toast == nil || got.response.Toast.Type != "success" || !strings.HasPrefix(got.response.Toast.Content, "已刷新 · ") {
				t.Fatal("unexpected refresh toast", got.response.Toast)
			}
			raw, _ := json.Marshal(got.response.Card.Data)
			if !strings.Contains(string(raw), "最近刷新："+feishu.FormatBeijingTime(state.At)) ||
				strings.Contains(string(raw), "刷新中") || strings.Contains(string(raw), `"disabled":true`) {
				t.Fatal("callback card not synchronously refreshed", string(raw))
			}
			if target == "" {
				select {
				case patch := <-patches:
					if !strings.HasSuffix(patch.path, "/pinned") || !strings.Contains(patch.content, "最近刷新："+feishu.FormatBeijingTime(state.At)) {
						t.Fatal(patch)
					}
				case <-time.After(time.Second):
					t.Fatal("missing message ID did not fall back to pin PATCH")
				}
			} else if len(patches) != 0 {
				t.Fatal("synchronous refresh with open_message_id should not send redundant PATCH")
			}
			consoleIdle(t, control)
			if target != "sample" {
				if err := control.Cards.UpdateCard(context.Background(), "room", console.RenderCard(state, "room", ""), state.At.Add(time.Minute)); err != nil {
					t.Fatal(err)
				}
				if len(patches) != 0 {
					t.Fatal("pinned receipt not synchronized")
				}
			}
		})
	}
}

// A task's slow image preparation or card write must not occupy the console's writer.
func TestConsoleRefreshDuringSlowTaskCard(t *testing.T) {
	for _, stage := range []string{"rasterize", "write"} {
		t.Run(stage, func(t *testing.T) {
			control, _ := consoleActionSetup(t)
			ctx, cancel := context.WithCancel(context.Background())
			entered := make(chan struct{})
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "tenant_access_token") {
					fmt.Fprint(w, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
					return
				}
				if stage == "write" && strings.HasSuffix(r.URL.Path, "/task-pin") {
					close(entered)
					<-ctx.Done()
				}
				fmt.Fprint(w, `{"code":0}`)
			}))
			defer api.Close()
			var err error
			control.Cards.Bot, err = feishu.NewBot("slow-task-"+stage, "test-secret", lark.WithOpenBaseUrl(api.URL))
			if err != nil {
				t.Fatal(err)
			}
			control.Cards.Rasterizer = func(context.Context, string) ([]byte, error) {
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			if err := control.Store.Write(ctx, func(tx *store.Tx) error {
				return tx.PutRoom(model.Room{RoomID: "task", Slug: "task", ChatID: "task-chat", Kind: "task", Status: "active",
					PinnedCardID: "task-pin", PinnedCardCreatedAt: time.Now().Unix()})
			}); err != nil {
				t.Fatal(err)
			}
			content := feishu.PinnedContent{Title: "task", Text: "progress", Color: "blue"}
			if stage == "rasterize" {
				content.ImageSVG = "<svg/>"
			}
			control.Cards.RequestSlot("task", "", content, time.Now())
			done := make(chan struct{})
			go func() { defer close(done); control.Cards.Run(ctx) }()
			defer func() { cancel(); <-done }()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("task did not enter slow operation")
			}
			started := time.Now()
			response, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", "pinned"))
			elapsed := time.Since(started)
			if err != nil || response.Card == nil || response.Toast.Type != "success" || !strings.HasPrefix(response.Toast.Content, "已刷新 · ") {
				t.Fatalf("console blocked by task %s after %s: %+v, %v", stage, elapsed, response, err)
			}
			if elapsed >= 500*time.Millisecond {
				t.Fatalf("console refresh took %s", elapsed)
			}
			t.Logf("console refresh while task %s is blocked: %s", stage, elapsed)
		})
	}
}

func TestConsoleBucketSwitchPersistsIntoAutomaticUpdates(t *testing.T) {
	control, patches := consoleActionSetup(t)
	state := *control.consoleState
	state.Models10m = []console.ModelHealth{{Model: "ten-minute-model"}}
	state.Models24h = []console.ModelHealth{{Model: "daily-model"}}
	control.consoleRead = func(context.Context) (console.Snapshot, error) { return state, nil }
	for _, bucket := range []string{"24h", "10m", "24h"} {
		response, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_bucket", bucket, "pinned"))
		if err != nil || response.Card == nil {
			t.Fatal(response, err)
		}
		raw, _ := json.Marshal(response.Card.Data)
		required := "daily-model"
		if bucket == "10m" {
			required = "ten-minute-model"
		}
		if !strings.Contains(string(raw), required) {
			t.Fatal("wrong bucket", string(raw))
		}
		if err := control.Cards.UpdateCard(context.Background(), "room", console.RenderCardView(state, "room", "", bucket, false), time.Now()); err != nil {
			t.Fatal(err)
		}
		if len(patches) != 0 {
			t.Fatal("callback hash not synchronized")
		}
	}
	state.At = state.At.Add(time.Minute)
	state.Models24h[0].Model = "updated-daily-model"
	ctx, cancel := context.WithCancel(context.Background())
	snapshots, cards := make(chan error, 1), make(chan struct{})
	go func() { snapshots <- control.snapshots(ctx) }()
	go func() { control.Cards.Run(ctx); close(cards) }()
	defer func() { cancel(); <-snapshots; <-cards }()
	select {
	case patch := <-patches:
		if !strings.Contains(patch.content, "updated-daily-model") || !strings.Contains(patch.content, "模型 · 最近 24h（分钟桶）") {
			t.Fatal("automatic refresh forgot selection", patch)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("automatic refresh missing")
	}
}

func TestConsoleActionsRejectUnauthorizedAndInvalidTargets(t *testing.T) {
	control, patches := consoleActionSetup(t)
	for _, mutate := range []func(*callback.CardActionTriggerEvent){
		func(event *callback.CardActionTriggerEvent) { event.Event.Operator.OpenID = "stranger" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Context.OpenChatID = "other" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Action.Value["room_id"] = "missing" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Action.Value["bucket"] = "1h" },
		func(event *callback.CardActionTriggerEvent) { event.Event.Action.Value["action"] = "unknown" },
	} {
		event := consoleAction(control, "console_bucket", "24h", "pinned")
		mutate(event)
		response, err := control.Feishu.HandleCardAction(context.Background(), event)
		if err != nil || response.Card != nil || response.Toast.Type != "warning" {
			t.Fatal(response, err)
		}
	}
	if len(patches) != 0 {
		t.Fatal("invalid action reached API")
	}
}

func TestConsoleRefreshFailureReturnsWarningWithoutDisablingCard(t *testing.T) {
	control, patches := consoleActionSetup(t)
	control.consoleRead = func(context.Context) (console.Snapshot, error) {
		return console.Snapshot{}, errors.New("snapshot failure")
	}
	response, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", "pinned"))
	if err != nil || response.Card != nil || response.Toast == nil || response.Toast.Type != "warning" || response.Toast.Content != "刷新失败，请重试" {
		t.Fatal(response, err)
	}
	if len(patches) != 0 {
		t.Fatal("failure sent unexpected PATCH")
	}
	consoleIdle(t, control)
}

func TestBucketWithoutMessageIDPatchesPinAndShutdownCancelsRefresh(t *testing.T) {
	control, patches := consoleActionSetup(t)
	response, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_bucket", "24h", ""))
	if err != nil || response.Card == nil {
		t.Fatal(response, err)
	}
	select {
	case patch := <-patches:
		if !strings.HasSuffix(patch.path, "/pinned") || !strings.Contains(patch.content, "最近 24h") {
			t.Fatal(patch)
		}
	case <-time.After(time.Second):
		t.Fatal("missing message ID did not fall back to pin")
	}
	started := make(chan struct{})
	control.consoleRead = func(ctx context.Context) (console.Snapshot, error) {
		close(started)
		<-ctx.Done()
		return console.Snapshot{}, ctx.Err()
	}
	actionDone := make(chan *callback.CardActionTriggerResponse, 1)
	go func() {
		resp, _ := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", "pinned"))
		actionDone <- resp
	}()
	<-started
	stopped := make(chan struct{})
	go func() { control.stopConsole(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("refresh outlived shutdown")
	}
	resp := <-actionDone
	if resp == nil || resp.Card != nil || resp.Toast == nil || resp.Toast.Type != "warning" {
		t.Fatal("canceled refresh did not return warning toast", resp)
	}
	if len(patches) != 0 {
		t.Fatal("shutdown sent a refresh")
	}
	consoleIdle(t, control)
}

func TestRefreshDoesNotLoseEventsObservedWhileRefreshing(t *testing.T) {
	control, patches := consoleActionSetup(t)
	older := *control.consoleState
	older.Hub.PID = 111
	older.Rooms = append(append([]console.Room{}, older.Rooms...), console.Room{ID: "task-1", Name: "任务-111", Kind: "task", Status: "active"})
	newer := older
	newer.Hub.PID = 222
	newer.Rooms = append(append([]console.Room{}, control.consoleState.Rooms...), console.Room{ID: "task-1", Name: "任务-222", Kind: "task", Status: "active"})
	newer.At = newer.At.Add(time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	var reads atomic.Int32
	control.consoleRead = func(ctx context.Context) (console.Snapshot, error) {
		if reads.Add(1) == 1 {
			close(started)
			select {
			case <-release:
				return older, nil
			case <-ctx.Done():
				return console.Snapshot{}, ctx.Err()
			}
		}
		return newer, nil
	}
	done := make(chan *callback.CardActionTriggerResponse, 1)
	go func() {
		resp, err := control.Feishu.HandleCardAction(context.Background(), consoleAction(control, "console_refresh", "", "pinned"))
		if err != nil {
			t.Error(err)
		}
		done <- resp
	}()
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	snapshots, cards := make(chan error, 1), make(chan struct{})
	go func() { snapshots <- control.snapshots(ctx) }()
	go func() { control.Cards.Run(ctx); close(cards) }()
	defer func() { cancel(); <-snapshots; <-cards }()
	await(t, func() bool {
		control.consoleMu.Lock()
		defer control.consoleMu.Unlock()
		return control.consoleState.Hub.PID == 222
	})
	close(release)
	resp := <-done
	raw, _ := json.Marshal(resp.Card.Data)
	if !strings.Contains(string(raw), "任务-111") {
		t.Fatal("callback did not return refreshed snapshot", string(raw))
	}
	select {
	case patch := <-patches:
		if !strings.Contains(patch.content, "任务-222") {
			t.Fatal("newer snapshot missing", patch)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("refresh swallowed a newer event")
	}
}
