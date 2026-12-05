package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	"golang.org/x/time/rate"
)

func TestWorkflowNextAtomicAuthorizationAndHistory(t *testing.T) {
	ctx := context.Background()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	room := model.Room{RoomID: "stages", Slug: "stages", ChatID: "chat", Kind: "task"}
	if _, err := hub.Execute(ctx, Command{Operation: "room create", Room: room, Template: "quick-fix"}); err != nil {
		t.Fatal(err)
	}
	spec := json.RawMessage(`{"checkpoint":true,"nodes":[{"id":"step","role":"coordinator","human_gate":true}]}`)
	if _, err := hub.Execute(ctx, Command{Operation: "workflow set", Room: room, Spec: spec}); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "workflow activate", Room: room, Approve: "step"}); err != nil {
		t.Fatal(err)
	}
	first, _ := hub.Store.Workflow(ctx, room.RoomID)
	if first.Status != model.WorkflowDone || first.State.CheckpointTurnID == "" {
		t.Fatal(first)
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		for _, turn := range []model.Turn{
			{TurnID: "descendant", RoomID: room.RoomID, RoleID: "coordinator", ParentTurnID: first.State.CheckpointTurnID, Trigger: "dispatch_result", Phase: model.Running},
			{TurnID: "workflow-node", RoomID: room.RoomID, WorkflowID: "default", WorkflowNodeID: "step", RoleID: "coordinator", Phase: model.Succeeded, Trigger: "dispatch"},
		} {
			if err := tx.PutTurn(turn); err != nil {
				return err
			}
		}
		return tx.PutSolveState(room.RoomID, store.SolveState{OutboxID: "stale", MessageID: "stale-message", Solved: true})
	}); err != nil {
		t.Fatal(err)
	}
	next := Command{Operation: "workflow next", Room: room, WorkflowID: "stage-2", Activate: true,
		Spec: json.RawMessage(`{"nodes":[{"id":"step","role":"coordinator","human_gate":true}]}`)}
	for _, origin := range []string{"descendant", "workflow-node", "missing"} {
		next.TurnID = origin
		if _, err := hub.Execute(ctx, next); err == nil {
			t.Fatal("unauthorized next", origin)
		}
		stages, _ := hub.Store.RoomWorkflows(ctx, room.RoomID)
		if len(stages) != 1 || stages[0].Archived {
			t.Fatal("partial advancement", stages)
		}
	}
	next.TurnID = first.State.CheckpointTurnID
	next.Approve = "step"
	if _, err := hub.Execute(ctx, next); err == nil {
		t.Fatal("next accepted --approve")
	}
	next.Approve = ""
	next.Spec = json.RawMessage(`{"nodes":[]}`)
	if _, err := hub.Execute(ctx, next); err == nil {
		t.Fatal("invalid next spec accepted")
	}
	first, _ = hub.Store.Workflow(ctx, room.RoomID)
	if first.Archived {
		t.Fatal("failed next archived predecessor")
	}
	next.Spec = json.RawMessage(`{"nodes":[{"id":"step","role":"coordinator","human_gate":true}]}`)
	if _, err := hub.Execute(ctx, next); err != nil {
		t.Fatal(err)
	}
	current, _ := hub.Store.Workflow(ctx, room.RoomID)
	if current.WorkflowID != "stage-2" || current.Seq != 2 || !current.State.Activated || current.State.CauseID == first.State.CauseID {
		t.Fatal(current)
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		state, err := tx.SolveState(room.RoomID)
		if err != nil || state.Solved || state.MessageID != "" || state.OutboxID != "" {
			t.Fatal(state, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"set", "activate", "approve", "retry", "skip", "archive"} {
		_, err := hub.Execute(ctx, Command{Operation: "workflow " + action, Room: room, WorkflowID: "default", Template: "quick-fix", Step: "step"})
		if err == nil || !strings.Contains(err.Error(), "read-only") {
			t.Fatal(action, err)
		}
	}
	shown, err := hub.Execute(ctx, Command{Operation: "workflow show", Room: room, WorkflowID: "default"})
	if err != nil || !shown.(model.Workflow).Archived {
		t.Fatal(shown, err)
	}
	listed, err := hub.Execute(ctx, Command{Operation: "workflow list", Room: room})
	if err != nil || len(listed.([]model.Workflow)) != 2 {
		t.Fatal(listed, err)
	}
}

func TestWorkflowNodeCannotDispatchAdHocWorkerViaAdmin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	done := make(chan error, 1)
	go func() { done <- hub.Reconciler.Run(ctx) }()
	defer func() { cancel(); <-done }()
	room := model.Room{RoomID: "dispatch-fence", Slug: "dispatch-fence", ChatID: "chat", Kind: "task"}
	if _, err := hub.Execute(ctx, Command{Operation: "room create", Room: room}); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "role attach", Room: room, Agent: model.Agent{RoleID: "worker-coder"}}); err != nil {
		t.Fatal(err)
	}
	if err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
		return transaction.PutTurn(model.Turn{TurnID: "workflow-node", RoomID: room.RoomID, RoleID: "coordinator",
			WorkflowID: "default", WorkflowNodeID: "design", Phase: model.Succeeded, Trigger: "dispatch"})
	}); err != nil {
		t.Fatal(err)
	}
	for _, operation := range []string{"dispatch", "say"} {
		if _, err := hub.Execute(ctx, Command{Operation: operation, Room: room, TurnID: "workflow-node",
			Agent: model.Agent{RoleID: "worker-coder"}, Text: "escape"}); err == nil ||
			!strings.Contains(err.Error(), "workflow node turns cannot dispatch") {
			t.Fatal("workflow node escaped through "+operation, err)
		}
	}
	turns, err := hub.Store.Turns(ctx, "WHERE parent_turn_id=?", "workflow-node")
	if err != nil || len(turns) != 0 {
		t.Fatal("rejected dispatch persisted a worker turn", turns, err)
	}
}

func TestCheckpointRecoveryRestoresExactNextActivationAuthorization(t *testing.T) {
	for _, action := range []string{"pause", "new", "retry"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hub, err := Open(ctx, faultConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			defer hub.Close()
			done := make(chan error, 1)
			go func() { done <- hub.Reconciler.Run(ctx) }()
			defer func() { cancel(); <-done }()
			room := model.Room{RoomID: "checkpoint", Slug: "checkpoint", ChatID: "chat", Kind: "task"}
			if _, err := hub.Execute(ctx, Command{Operation: "room create", Room: room, Template: "none"}); err != nil {
				t.Fatal(err)
			}
			if _, err := hub.Execute(ctx, Command{Operation: "workflow set", Room: room,
				Spec: json.RawMessage(`{"checkpoint":true,"nodes":[{"id":"step","role":"coordinator","human_gate":true}]}`)}); err != nil {
				t.Fatal(err)
			}
			if _, err := hub.Execute(ctx, Command{Operation: "workflow activate", Room: room, Approve: "step"}); err != nil {
				t.Fatal(err)
			}
			previous, err := hub.Store.Workflow(ctx, room.RoomID)
			if err != nil || previous.State.CheckpointTurnID == "" {
				t.Fatal(previous, err)
			}
			if action == "retry" {
				if _, err := hub.Execute(ctx, Command{Operation: "workflow retry", Room: room, Step: "step"}); err != nil {
					t.Fatal(err)
				}
				if err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
					current, err := transaction.Workflow(room.RoomID)
					if err != nil {
						return err
					}
					if current.State.CheckpointTurnID != "" || requireNextActivationOrigin(transaction, current, previous.State.CheckpointTurnID) == nil {
						t.Fatal("retry retained checkpoint authorization", current)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return
			}
			if _, err := hub.Execute(ctx, Command{Operation: "say", Room: room, Text: "/" + action}); err != nil {
				t.Fatal(err)
			}
			if err := hub.Reconciler.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			if action == "pause" {
				paused, err := hub.Store.Workflow(ctx, room.RoomID)
				if err != nil || paused.State.CheckpointTurnID != previous.State.CheckpointTurnID {
					t.Fatal("paused checkpoint was replaced", paused, err)
				}
				if _, err := hub.Execute(ctx, Command{Operation: "room resume", Room: room}); err != nil {
					t.Fatal(err)
				}
				if err := hub.Reconciler.Tick(ctx); err != nil {
					t.Fatal(err)
				}
			}
			current, err := hub.Store.Workflow(ctx, room.RoomID)
			if err != nil || current.State.CheckpointTurnID == "" || current.State.CheckpointTurnID == previous.State.CheckpointTurnID {
				t.Fatal("interrupted checkpoint was not replaced", current, err)
			}
			next := Command{Operation: "workflow next", Room: room, WorkflowID: "stage-2", Template: "quick-fix", Activate: true,
				TurnID: previous.State.CheckpointTurnID}
			if _, err := hub.Execute(ctx, next); err == nil {
				t.Fatal("obsolete checkpoint advanced the stage")
			}
			next.TurnID = current.State.CheckpointTurnID
			if _, err := hub.Execute(ctx, next); err != nil {
				t.Fatal("replacement checkpoint could not activate next stage", err)
			}
			current, err = hub.Store.Workflow(ctx, room.RoomID)
			if err != nil || current.WorkflowID != "stage-2" || !current.State.Activated {
				t.Fatal(current, err)
			}
		})
	}
}

func TestMultistagePinnedStripAndCurrentDiagram(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	room := model.Room{RoomID: "pins", Slug: "pins", ChatID: "pins", Kind: "task"}
	if _, err := hub.Execute(ctx, Command{Operation: "room create", Room: room}); err != nil {
		t.Fatal(err)
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		wf, err := tx.Workflow(room.RoomID)
		if err != nil {
			return err
		}
		wf.State.Activated = true
		for _, state := range wf.State.Nodes {
			state.Status = model.NodeDone
		}
		return tx.PutWorkflow(wf)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "workflow next", Room: room, WorkflowID: "stage-2", Template: "quick-fix"}); err != nil {
		t.Fatal(err)
	}
	received := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.Contains(request.URL.Path, "tenant_access_token") {
			fmt.Fprint(writer, `{"code":0,"tenant_access_token":"test-token","expire":7200}`)
			return
		}
		if strings.HasSuffix(request.URL.Path, "/images") {
			fmt.Fprint(writer, `{"code":0,"data":{"image_key":"dag"}}`)
			return
		}
		if strings.HasSuffix(request.URL.Path, "/messages") {
			var payload struct {
				Content string `json:"content"`
			}
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Error(err)
			}
			received <- payload.Content
			if strings.Contains(payload.Content, "📌") {
				fmt.Fprint(writer, `{"code":0,"data":{"message_id":"brief"}}`)
			} else {
				fmt.Fprint(writer, `{"code":0,"data":{"message_id":"live"}}`)
			}
			return
		}
		fmt.Fprint(writer, `{"code":0}`)
	}))
	defer server.Close()
	hub.Cards.Bot, err = feishu.NewBot("pins", "test-secret", lark.WithOpenBaseUrl(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	hub.Cards.Rasterizer = func(ctx context.Context, svg string) ([]byte, error) {
		if !strings.Contains(svg, `id="execute"`) || strings.Contains(svg, `id="design"`) {
			t.Error("wrong stage SVG")
		}
		return []byte("png"), nil
	}
	hub.Cards.Limiter = rate.NewLimiter(rate.Inf, 1)
	hub.Cards.Debounce, hub.Cards.MaxWait = 0, 0
	done := make(chan struct{})
	go func() { defer close(done); hub.Cards.Run(ctx) }()
	defer func() { cancel(); <-done }()
	current, _ := hub.Store.Workflow(ctx, room.RoomID)
	if err := hub.workflowCards(ctx, console.Room{ID: room.RoomID, Slug: room.Slug, Status: room.Status}, current, false); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case raw := <-received:
			if !strings.Contains(raw, `"img_key":"dag"`) {
				t.Fatal(raw)
			}
			if strings.Contains(raw, "📌") {
				if !strings.Contains(raw, "✅ default(3/3)") || !strings.Contains(raw, "stage-2(0/1)") {
					t.Fatal(raw)
				}
			} else if !strings.Contains(raw, "[stage-2] 进度 0/1") || strings.Contains(raw, "`execute`") {
				t.Fatal(raw)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing dual pinned cards")
		}
	}
}

func TestWorkflowNextLimitsAndExactRoomFence(t *testing.T) {
	ctx := context.Background()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	room := model.Room{RoomID: "limits", Slug: "limits", ChatID: "chat", Kind: "task"}
	if _, err := hub.Execute(ctx, Command{Operation: "room create", Room: room, Template: "quick-fix"}); err != nil {
		t.Fatal(err)
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		wf, err := tx.Workflow(room.RoomID)
		if err != nil {
			return err
		}
		wf.State.Activated, wf.Spec.Checkpoint, wf.State.CheckpointTurnID = true, true, "wrong-room"
		wf.State.Nodes["execute"].Status = model.NodeDone
		if err := tx.PutWorkflow(wf); err != nil {
			return err
		}
		if err := tx.PutRoom(model.Room{RoomID: "other", Slug: "other", ChatID: "other", Kind: "task", Status: "active"}); err != nil {
			return err
		}
		if err := tx.PutAgent(model.Agent{RoomID: "other", RoleID: "coordinator", RoleType: "coordinator", Node: "mac", Runner: "codex", Enabled: true}); err != nil {
			return err
		}
		return tx.PutTurn(model.Turn{TurnID: "wrong-room", RoomID: "other", RoleID: "coordinator", Phase: model.Running, Trigger: "dispatch_result"})
	}); err != nil {
		t.Fatal(err)
	}
	next := Command{Operation: "workflow next", Room: room, WorkflowID: "stage-2", Template: "quick-fix", Activate: true, TurnID: "wrong-room"}
	if _, err := hub.Execute(ctx, next); err == nil {
		t.Fatal("other-room checkpoint accepted")
	}
	next.TurnID = ""
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		return tx.PutTurn(model.Turn{TurnID: "busy", RoomID: room.RoomID, RoleID: "coordinator", WorkflowID: "default", WorkflowNodeID: "execute", Phase: model.Queued, Trigger: "dispatch"})
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, next); err == nil || !strings.Contains(err.Error(), "unsettled") {
		t.Fatal(err)
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		_, err := tx.Exec("UPDATE turns SET phase='Succeeded' WHERE turn_id='busy'")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	next.Activate = false
	for sequence := 2; sequence <= 16; sequence++ {
		next.WorkflowID = fmt.Sprintf("stage-%d", sequence)
		if _, err := hub.Execute(ctx, next); err != nil {
			t.Fatal(sequence, err)
		}
		if _, err := hub.Execute(ctx, Command{Operation: "workflow archive", Room: room}); err != nil {
			t.Fatal(err)
		}
	}
	next.WorkflowID = "overflow"
	if _, err := hub.Execute(ctx, next); err == nil || !strings.Contains(err.Error(), "16 stages") {
		t.Fatal(err)
	}
}
