package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

func TestWorkflowPromptChineseFanInE2BIG(t *testing.T) {
	var spec model.WorkflowSpec
	final := model.WorkflowNode{ID: "aggregate", Role: "coordinator", Prompt: strings.Repeat("界", 5461) + "x"}
	for index := range 21 {
		id := fmt.Sprintf("parent-%d", index)
		spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: id, Role: "worker"})
		final.DependsOn = append(final.DependsOn, id)
	}
	spec.Nodes = append(spec.Nodes, final)
	wf, err := workflow.New("room", spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, parent := range final.DependsOn {
		wf.State.Nodes[parent].LastTurnID = "turn-" + parent
		wf.State.Nodes[parent].LastSummary = strings.Repeat("中文输出", 2000)
	}
	wf.State.Nodes[final.ID].RetryFeedback = strings.Repeat("返修", 100000)
	prompt := workflowPrompt(wf, final)
	assembled := coordinatorGuide + "\n\n" + prompt
	if !utf8.ValidString(assembled) || len(assembled) > 65536 || !strings.Contains(prompt, final.Prompt) {
		t.Fatalf("invalid prompt: %d bytes, valid=%t", len(assembled), utf8.ValidString(assembled))
	}
	for _, parent := range final.DependsOn {
		if !strings.Contains(prompt, "id="+parent+" turn_id=turn-"+parent+"\n中文") {
			t.Fatal("lost parent reference or unfair summary share:", parent)
		}
	}
	upstream := strings.Split(strings.Split(prompt, "[UPSTREAM_OUTPUTS]")[1], "[RETRY_FEEDBACK]")[0]
	if len(upstream)+len("[UPSTREAM_OUTPUTS]") > 32768 {
		t.Fatal("upstream budget exceeded", len(upstream))
	}
	if workflowSafetyBudget(32) != 1000 || workflowSafetyBudget(128) != 2560 {
		t.Fatal("incorrect dynamic safety budget")
	}
}

func TestCheckpointCompletionWakeAndArchivedIsolation(t *testing.T) {
	for _, gate := range []bool{false, true} {
		t.Run(fmt.Sprint(gate), func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Checkpoint: true, Nodes: []model.WorkflowNode{
				{ID: "step", Role: "coordinator", HumanGate: gate},
			}})
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			turn := harness.finish("step", model.Succeeded, "Exact", "", "checkpoint evidence")
			if gate {
				if err := harness.command("approve", "step"); err != nil {
					t.Fatal(err)
				}
			}
			wf := harness.workflow()
			if wf.Status != model.WorkflowDone || wf.State.CheckpointTurnID == "" {
				t.Fatal(wf)
			}
			harness.write(func(tx *store.Tx) error {
				state, err := tx.SolveState("room")
				if err != nil || state.OutboxID != "" || state.Solved {
					t.Fatal("checkpoint became solvable", state, err)
				}
				wake, err := tx.Turn(wf.State.CheckpointTurnID)
				if err != nil || wake.Trigger != "dispatch_result" || wake.WorkflowID != "" || wake.WorkflowNodeID != "" ||
					wake.CauseID != "checkpoint:room:default" || !strings.Contains(wake.Prompt, "[WORKFLOW_CHECKPOINT]") {
					t.Fatal(wake, err)
				}
				if err := acceptSolved(tx, "room", "", "approve"); err == nil {
					t.Fatal("checkpoint accepted as solved")
				}
				if err := harness.control.settleWorkflowTurn(tx, turn); err != nil {
					return err
				}
				wakes, err := tx.Turns("WHERE cause_id=?", wake.CauseID)
				if err != nil || len(wakes) != 1 {
					t.Fatal(wakes, err)
				}
				return nil
			})
			cards := harness.outbox("reply")
			var metadata struct {
				Kind  string `json:"card_kind"`
				SVG   string `json:"image_svg"`
				Solve bool   `json:"solve_on_ack"`
			}
			if err := json.Unmarshal(cards[len(cards)-1].Meta, &metadata); err != nil ||
				metadata.Kind != "milestone" || metadata.Solve || !strings.Contains(metadata.SVG, `<g id="step">`) {
				t.Fatal(metadata, err)
			}
			harness.write(func(tx *store.Tx) error {
				wf.Archived = true
				if err := tx.PutWorkflow(wf); err != nil {
					return err
				}
				next, _ := workflow.New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
				next.WorkflowID, next.Seq, next.State.Activated, next.State.CauseID = "stage-2", 2, true, "second"
				if err := tx.PutWorkflow(next); err != nil {
					return err
				}
				if err := harness.control.settleWorkflowTurn(tx, turn); err != nil {
					return err
				}
				for _, action := range []string{"approve", "activate", "retry", "skip"} {
					if _, err := WorkflowStageControl(tx, "room", "default", action, "step", ""); err == nil {
						t.Fatal("archived mutation accepted", action)
					}
				}
				return nil
			})
			harness.tick()
			if state := harness.workflow().State.Nodes["step"]; state.Status != model.NodeRunning || state.ActiveTurnID == turn.TurnID {
				t.Fatal("duplicate step IDs crossed stages", state)
			}
			harness.finish("step", model.Succeeded, "Exact", "", "final evidence")
			if err := harness.control.AcceptSolved(context.Background(), "room", "", "chat"); err != nil {
				t.Fatal(err)
			}
			harness.write(func(tx *store.Tx) error {
				return workflowReceipt(tx, model.InboxEvent{RoomID: "room", MessageID: "history"}, "default")
			})
			receipts := harness.outbox("status_card")
			if !strings.Contains(string(receipts[len(receipts)-1].Meta), "image_svg") {
				t.Fatal("archived diagram missing")
			}
		})
	}
}

func TestFinalGateCannotSolveEarlyAndArchivedQueueCannotRun(t *testing.T) {
	spec, _ := workflow.Template("quick-fix")
	harness := newWorkflowHarness(t, spec)
	if err := harness.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	harness.finish("execute", model.Succeeded, "Exact", "", "ready for approval")
	if err := harness.control.AcceptSolved(context.Background(), "room", "", "chat"); err == nil {
		t.Fatal("waiting final gate was accepted as solved")
	}
	if err := harness.command("approve", "execute"); err != nil {
		t.Fatal(err)
	}
	harness.write(func(tx *store.Tx) error {
		old, err := tx.Workflow("room")
		if err != nil {
			return err
		}
		old.Archived = true
		if err := tx.PutWorkflow(old); err != nil {
			return err
		}
		next, _ := workflow.New("room", spec)
		next.WorkflowID, next.Seq = "stage-2", 2
		if err := tx.PutWorkflow(next); err != nil {
			return err
		}
		return tx.PutTurn(model.Turn{TurnID: "archived-queued", RoomID: "room", RoleID: "coordinator",
			WorkflowID: "default", WorkflowNodeID: "execute", Trigger: "dispatch", Phase: model.Queued})
	})
	harness.tick()
	harness.write(func(tx *store.Tx) error {
		stale, err := tx.Turn("archived-queued")
		if err != nil || stale.Phase != model.Interrupted || stale.Request != nil {
			t.Fatal(stale, err)
		}
		old, err := tx.WorkflowByID("room", "default")
		if err != nil || old.State.Nodes["execute"].Status != model.NodeDone {
			t.Fatal(old, err)
		}
		current, err := tx.Workflow("room")
		if err != nil || current.State.Nodes["execute"].Status != model.NodePending {
			t.Fatal(current, err)
		}
		return nil
	})
}
