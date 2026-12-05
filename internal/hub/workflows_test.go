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
			return transaction.PutTurn(model.Turn{TurnID: test.id, RoomID: "task", RoleID: "coordinator", Trigger: test.trigger, Phase: model.Succeeded, WorkflowNodeID: test.step})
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
