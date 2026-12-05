package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	"golang.org/x/time/rate"
)

func TestWorkflowNextAfterNonCheckpointCompletion(t *testing.T) {
	for _, origin := range []string{"", "human"} {
		t.Run("origin="+origin, func(t *testing.T) {
			ctx := context.Background()
			control, err := Open(ctx, faultConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			room := model.Room{RoomID: "stages", Slug: "stages", ChatID: "chat", Kind: "task"}
			if _, err := control.Execute(ctx, Command{Operation: "room create", Room: room, Template: "quick-fix"}); err != nil {
				t.Fatal(err)
			}
			if _, err := control.Execute(ctx, Command{Operation: "workflow activate", Room: room, Approve: "execute"}); err != nil {
				t.Fatal(err)
			}
			first, err := control.Store.Workflow(ctx, room.RoomID)
			if err != nil || first.Spec.Checkpoint || first.Status != model.WorkflowDone {
				t.Fatal(first, err)
			}
			if err := control.Reconciler.AcceptSolved(ctx, room.RoomID, "", "chat"); err != nil {
				t.Fatal(err)
			}
			if err := control.Store.Write(ctx, func(transaction *store.Tx) error {
				state, err := transaction.SolveState(room.RoomID)
				if err != nil || !state.Solved || state.OutboxID == "" {
					t.Fatal(state, err)
				}
				if _, err := transaction.BindSolveMessage(room.RoomID, state.OutboxID, "completion"); err != nil {
					return err
				}
				if origin != "" {
					if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: origin, RoomID: room.RoomID, Source: "human"}); err != nil {
						return err
					}
					return transaction.PutTurn(model.Turn{TurnID: origin, RoomID: room.RoomID, RoleID: "coordinator", Trigger: "human", Phase: model.Succeeded, InputIDs: []string{origin}})
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := control.Execute(ctx, Command{Operation: "workflow next", Room: room, WorkflowID: "stage-2",
				Template: "quick-fix", Activate: true, TurnID: origin}); err != nil {
				t.Fatal(err)
			}
			current, err := control.Store.Workflow(ctx, room.RoomID)
			if err != nil || current.WorkflowID != "stage-2" || current.Seq != 2 || !current.State.Activated ||
				current.Status != model.WorkflowActive || current.State.CauseID == first.State.CauseID {
				t.Fatal("next stage was not activated", current, err)
			}
			if err := control.Store.Write(ctx, func(transaction *store.Tx) error {
				archived, err := transaction.WorkflowByID(room.RoomID, first.WorkflowID)
				if err != nil || !archived.Archived || archived.Status != model.WorkflowDone ||
					*archived.State.Nodes["execute"] != *first.State.Nodes["execute"] {
					t.Fatal("completed stage was not preserved", archived, err)
				}
				state, err := transaction.SolveState(room.RoomID)
				if err != nil || state.Solved || state.OutboxID != "" || state.MessageID != "" {
					t.Fatal("next stage retained solved state", state, err)
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if state, err := control.Store.Meta(ctx, "room_state:"+room.RoomID); err != nil || state == "SOLVED" {
				t.Fatal(state, err)
			}
			if _, err := control.Execute(ctx, Command{Operation: "workflow retry", Room: room, WorkflowID: first.WorkflowID, Step: "execute"}); err == nil ||
				!strings.Contains(err.Error(), "read-only") {
				t.Fatal("archived stage accepted mutation", err)
			}
		})
	}
}

func TestWorkflowAdminDefaultsDraftEditingAndApprovalOrigins(t *testing.T) {
	ctx := context.Background()
	control, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	for _, test := range []struct{ id, kind, template, expected string }{
		{"task", "task", "", "dev-ship"},
		{"concierge", "concierge", "", ""},
		{"legacy", "task", "none", ""},
		{"quick", "task", "quick-fix", "quick-fix"},
	} {
		_, err := control.Execute(ctx, Command{Operation: "room create", Room: model.Room{RoomID: test.id, Slug: test.id, ChatID: test.id, Kind: test.kind}, Template: test.template})
		if err != nil {
			t.Fatal(err)
		}
		wf, err := control.Store.Workflow(ctx, test.id)
		if test.expected == "" {
			if err == nil {
				t.Fatal("unexpected workflow", wf)
			}
		} else if err != nil || wf.Template != test.expected || wf.Status != model.WorkflowDraft {
			t.Fatal(wf, err)
		}
	}
	command := Command{Operation: "workflow set", Room: model.Room{RoomID: "task"}, Template: "batch-case"}
	if _, err := control.Execute(ctx, command); err != nil {
		t.Fatal(err)
	}
	command.Spec = json.RawMessage(`{"nodes":[{"id":"root","role":"coordinator","human_gate":true}]}`)
	command.Template = ""
	if _, err := control.Execute(ctx, command); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ id, trigger, step string }{
		{"workflow", "dispatch", "root"}, {"callback", "dispatch_result", ""}, {"timer", "timer", ""}, {"dispatch", "dispatch", ""}, {"human-workflow", "human", "root"}, {"human", "human", ""},
	} {
		err := control.Store.Write(ctx, func(transaction *store.Tx) error {
			if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: test.id, RoomID: "task", Source: "human"}); err != nil {
				return err
			}
			return transaction.PutTurn(model.Turn{TurnID: test.id, RoomID: "task", RoleID: "coordinator", Trigger: test.trigger, Phase: model.Succeeded, WorkflowNodeID: test.step, InputIDs: []string{test.id}})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, origin := range []string{"workflow", "callback", "timer", "dispatch", "human-workflow", "missing"} {
		if _, err := control.Execute(ctx, Command{Operation: "say", Room: model.Room{RoomID: "task"}, TurnID: origin, Text: "  /solved"}); err == nil || !strings.Contains(err.Error(), "human turn") {
			t.Fatalf("self-solved accepted from %s: %v", origin, err)
		}
		for _, action := range []string{"workflow activate", "workflow approve", "say"} {
			_, err := control.Execute(ctx, Command{Operation: action, Room: model.Room{RoomID: "task"}, TurnID: origin, Text: "  /approve root"})
			if err == nil || !strings.Contains(err.Error(), "human turn") {
				t.Fatalf("%s %s: %v", origin, action, err)
			}
		}
	}
	_, err = control.Execute(ctx, Command{Operation: "workflow activate", Room: model.Room{RoomID: "task"}, TurnID: "human", Approve: "root"})
	if err != nil {
		t.Fatal(err)
	}
	wf, _ := control.Store.Workflow(ctx, "task")
	if !wf.State.Activated || wf.State.Nodes["root"].Status != model.NodeDone || wf.Status != model.WorkflowDone {
		t.Fatal(wf)
	}
	if _, err := control.Execute(ctx, command); err == nil || !strings.Contains(err.Error(), "draft-only") {
		t.Fatal(err)
	}
	for _, room := range []string{"concierge", "quick"} {
		if room == "quick" {
			if _, err := control.Store.WriteDB.Exec("UPDATE rooms SET status='closed' WHERE room_id='quick'"); err != nil {
				t.Fatal(err)
			}
		}
		for _, action := range []string{"show", "set", "activate", "approve", "retry", "skip"} {
			if _, err := control.Execute(ctx, Command{Operation: "workflow " + action, Room: model.Room{RoomID: room}, Template: "dev-ship", Step: "root"}); err == nil {
				t.Fatal(room, action)
			}
		}
	}
	if _, err := control.Execute(ctx, Command{Operation: "workflow set", Room: model.Room{RoomID: "legacy"}, Template: "quick-fix"}); err != nil {
		t.Fatal(err)
	}
	if _, err := control.Execute(ctx, Command{Operation: "workflow activate", Room: model.Room{RoomID: "legacy"}, Approve: "execute"}); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowSayOperatorApprovalAndAtomicRootValidation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	control, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := control.Execute(ctx, Command{Operation: "room create", Room: model.Room{RoomID: "room", Slug: "room", ChatID: "chat"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := control.Execute(ctx, Command{Operation: "workflow activate", Room: model.Room{RoomID: "room"}, Approve: "verify"}); err == nil {
		t.Fatal("non-root gate approved")
	}
	done := make(chan error, 1)
	go func() { done <- control.Reconciler.Run(ctx) }()
	defer func() { cancel(); <-done }()
	if _, err := control.Execute(ctx, Command{Operation: "say", Room: model.Room{RoomID: "room"}, Text: "/approve design"}); err != nil {
		t.Fatal(err)
	}
	wf, err := control.Store.Workflow(ctx, "room")
	if err != nil || !wf.State.Activated || wf.State.Nodes["design"].Status != model.NodeDone {
		t.Fatal(wf, err)
	}
}

func TestPinnedWorkflowSnapshotsRenderedThroughFakeFeishu(t *testing.T) {
	control, err := Open(context.Background(), faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := control.Execute(context.Background(), Command{Operation: "room create",
		Room: model.Room{RoomID: "room", Slug: "demo", ChatID: "chat"}}); err != nil {
		t.Fatal(err)
	}
	cards := make(chan string, 20)
	var briefUpdates atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.Contains(request.URL.Path, "tenant_access_token") {
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"trial","expire":7200}`)
			return
		}
		if request.Method == "PATCH" || strings.HasSuffix(request.URL.Path, "/messages") {
			var payload struct {
				Content string `json:"content"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			cards <- payload.Content
			if strings.Contains(payload.Content, "📌 任务档案") {
				briefUpdates.Add(1)
			}
		}
		fmt.Fprint(writer, `{"code":0,"data":{"message_id":"pinned"}}`)
	}))
	defer server.Close()
	bot, err := feishu.NewBot("workflow-test", "test-secret", lark.WithOpenBaseUrl(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	control.Cards.Bot = bot
	control.Cards.Rasterizer = nil
	control.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	control.Cards.Debounce, control.Cards.MaxWait = 0, 0
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	workers.Add(2)
	go func() { defer workers.Done(); control.Cards.Run(ctx) }()
	go func() { defer workers.Done(); _ = control.snapshots(ctx) }()
	defer func() { cancel(); workers.Wait() }()
	read := func(color string, texts ...string) {
		t.Helper()
		for {
			select {
			case raw := <-cards:
				if strings.Contains(raw, "📌 任务档案") {
					continue
				}
				var card struct {
					Header struct {
						Template string `json:"template"`
					} `json:"header"`
					Config struct {
						Multi   bool `json:"update_multi"`
						Summary struct {
							Content string `json:"content"`
						} `json:"summary"`
					} `json:"config"`
				}
				if err := json.Unmarshal([]byte(raw), &card); err != nil {
					t.Fatal(err)
				}
				if card.Header.Template != color || !card.Config.Multi || !strings.Contains(card.Config.Summary.Content, "实时进度") {
					t.Fatal(raw)
				}
				for _, text := range texts {
					if !strings.Contains(raw, text) {
						t.Fatal("missing", text, raw)
					}
				}
				return
			case <-time.After(5 * time.Second):
				t.Fatal("missing pinned card")
			}
		}
	}
	read("purple", "📋 实时进度 · demo", "design", "implement", "verify", "draft")
	await(t, func() bool { return briefUpdates.Load() == 1 })
	if _, err := control.Store.WriteDB.Exec("UPDATE rooms SET status='paused'"); err != nil {
		t.Fatal(err)
	}
	control.wakeSnapshots()
	read("grey", "手动暂停")
	if briefUpdates.Load() != 1 {
		t.Fatal("brief changed with execution state")
	}
	if err := control.Store.Write(context.Background(), func(transaction *store.Tx) error {
		return transaction.PutAgent(model.Agent{RoomID: "room", RoleID: "worker-new", RoleType: "worker", Node: "mac", Runner: "codex", Provider: "ferry", Enabled: true})
	}); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool { return briefUpdates.Load() == 2 })
}

func TestWorkflowHubCancellationDuringReconcile(t *testing.T) {
	for attempt := range 12 {
		t.Run(fmt.Sprint(attempt), func(t *testing.T) {
			control, err := Open(context.Background(), faultConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			defer control.Close()
			if _, err := control.Execute(context.Background(), Command{Operation: "room create",
				Room: model.Room{RoomID: "shutdown", Slug: "shutdown", ChatID: "shutdown"}}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- control.Run(ctx) }()
			if err := control.Reconciler.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			control.Reconciler.Wake()
			cancel()
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatal("cancelled workflow transaction surfaced as a database failure", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("workflow reconciliation blocked Hub shutdown")
			}
		})
	}
}

func TestWorkflowDualPinsRemainIsolatedFromConciergeResurface(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	control, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	for _, kind := range []string{"task", "concierge"} {
		if _, err := control.Execute(ctx, Command{Operation: "room create",
			Room: model.Room{RoomID: kind, Kind: kind, Slug: kind, ChatID: kind}}); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	if err := control.Store.Write(ctx, func(transaction *store.Tx) error {
		if _, err := transaction.Exec("UPDATE rooms SET pinned_card_id=room_id||'-pin',pinned_card_created_at=?", now.Unix()); err != nil {
			return err
		}
		return transaction.SetMeta("card_slot:task:brief", fmt.Sprintf(`{"pinned_card_id":"task-brief","pinned_card_created_at":%d}`, now.Unix()))
	}); err != nil {
		t.Fatal(err)
	}
	var patches, sends, retired atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.Contains(request.URL.Path, "tenant_access_token") {
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
			return
		}
		if request.Method == "PATCH" || (request.Method == "POST" && strings.HasSuffix(request.URL.Path, "/messages")) {
			var payload struct {
				Content   string `json:"content"`
				ReceiveID string `json:"receive_id"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			var card struct {
				Header struct {
					Title struct {
						Content string `json:"content"`
					} `json:"title"`
				} `json:"header"`
			}
			if err := json.Unmarshal([]byte(payload.Content), &card); err != nil {
				t.Error(err)
			}
			if request.Method == "PATCH" {
				patches.Add(1)
				expected := map[string]string{
					"task-pin": "📋 实时进度", "task-brief": "📌 任务档案", "concierge-pin": "🌐 A2A 全局控制台",
				}
				messageID := strings.TrimPrefix(request.URL.Path, "/open-apis/im/v1/messages/")
				if title := expected[messageID]; title == "" || !strings.HasPrefix(card.Header.Title.Content, title) {
					t.Error("card update crossed room or slot boundary", messageID, card.Header.Title.Content)
				}
			} else {
				sends.Add(1)
				switch payload.ReceiveID {
				case "concierge":
					if card.Header.Title.Content != "🌐 A2A 全局控制台" {
						t.Error("unexpected concierge resurface title", card.Header.Title.Content)
					}
					fmt.Fprint(writer, `{"code":0,"data":{"message_id":"concierge-new"}}`)
					return
				case "task":
					if !strings.HasPrefix(card.Header.Title.Content, "📋 实时进度") {
						t.Error("unexpected task resurface title (brief must stay static)", card.Header.Title.Content)
					}
					fmt.Fprint(writer, `{"code":0,"data":{"message_id":"task-new"}}`)
					return
				default:
					t.Error("unexpected resurface target", payload.ReceiveID, card.Header.Title.Content)
				}
			}
		}
		if request.Method == "DELETE" && strings.Contains(request.URL.Path, "/messages/") {
			if !strings.HasSuffix(request.URL.Path, "/concierge-pin") && !strings.HasSuffix(request.URL.Path, "/task-pin") {
				t.Error("resurface retired unexpected card", request.URL.Path)
			}
			retired.Add(1)
		}
		fmt.Fprint(writer, `{"code":0,"data":{"message_id":"unused-new"}}`)
	}))
	defer api.Close()
	control.Cards.Bot, err = feishu.NewBot("workflow-isolation", "test-secret", lark.WithOpenBaseUrl(api.URL))
	if err != nil {
		t.Fatal(err)
	}
	control.Cards.Rasterizer = nil
	control.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	control.Cards.Debounce, control.Cards.MaxWait = 0, 0
	var workers sync.WaitGroup
	workers.Add(2)
	go func() { defer workers.Done(); control.Cards.Run(ctx) }()
	go func() { defer workers.Done(); _ = control.snapshots(ctx) }()
	defer func() { cancel(); workers.Wait() }()
	await(t, func() bool { return patches.Load() >= 3 })
	for range 4 {
		control.Feishu.ReplySent("task", now.Add(-10*time.Second))
		control.Feishu.ReplySent("concierge", now.Add(-10*time.Second))
	}
	await(t, func() bool { return retired.Load() == 2 })
	if sends.Load() != 2 || patches.Load() != 3 {
		t.Fatal("expected concierge + task live progress to resurface once each while brief stays static", sends.Load(), patches.Load())
	}
	task, _ := control.Store.Room(ctx, "task")
	concierge, _ := control.Store.Room(ctx, "concierge")
	brief, _ := control.Store.Meta(ctx, "card_slot:task:brief")
	consoleBrief, _ := control.Store.Meta(ctx, "card_slot:concierge:brief")
	if task.PinnedCardID != "task-new" || concierge.PinnedCardID != "concierge-new" ||
		!strings.Contains(brief, `"pinned_card_id":"task-brief"`) || consoleBrief != "" {
		t.Fatal("slot receipts mixed across task and concierge", task.PinnedCardID, concierge.PinnedCardID, brief, consoleBrief)
	}
}
