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

func TestFinalGateAcceptanceAndArchivedQueueCannotRun(t *testing.T) {
	spec, _ := workflow.Template("quick-fix")
	harness := newWorkflowHarness(t, spec)
	if err := harness.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	harness.finish("execute", model.Succeeded, "Exact", "", "ready for approval")
	if err := harness.control.AcceptSolved(context.Background(), "room", "", "chat"); err != nil {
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

func TestCheckpointRetryInvalidatesWakeAndRepeatsCompletionHistory(t *testing.T) {
	harness := newWorkflowHarness(t, model.WorkflowSpec{Checkpoint: true, Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	if err := harness.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	harness.finish("step", model.Succeeded, "Exact", "", "first completion")
	previous := harness.workflow().State.CheckpointTurnID
	if previous == "" || len(harness.outbox("reply")) != 1 {
		t.Fatal("missing initial checkpoint")
	}
	if err := harness.command("retry", "step"); err != nil {
		t.Fatal(err)
	}
	if current := harness.workflow(); current.State.CheckpointTurnID != "" || current.Status != model.WorkflowActive {
		t.Fatal("retry retained obsolete checkpoint authorization", current)
	}
	harness.tick()
	harness.finish("step", model.Succeeded, "Exact", "", "second completion")
	current := harness.workflow()
	if current.State.CheckpointTurnID == "" || current.State.CheckpointTurnID == previous || current.Status != model.WorkflowDone {
		t.Fatal("re-completion did not enqueue a fresh checkpoint", current)
	}
	if cards := harness.outbox("reply"); len(cards) != 2 || !strings.Contains(string(cards[1].Payload), "second completion") {
		t.Fatal("re-completion lost its history card", cards)
	}
}

func TestCheckpointWakeRecoversOnlyInterruptedActiveStage(t *testing.T) {
	for _, action := range []string{"pause", "new", "succeeded", "failed", "queued", "running", "closed", "archived"} {
		t.Run(action, func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Checkpoint: true, Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("step", model.Succeeded, "Exact", "", "checkpoint evidence")
			previous := harness.workflow().State.CheckpointTurnID
			harness.write(func(transaction *store.Tx) error {
				var jobs []job
				switch action {
				case "pause", "new", "closed":
					command := "/" + action
					if action == "closed" {
						command = "/close"
					}
					if err := harness.control.control(transaction, model.InboxEvent{RoomID: "room", MessageID: action, Body: command}, &jobs); err != nil {
						return err
					}
				case "archived":
					wf, err := transaction.Workflow("room")
					if err != nil {
						return err
					}
					wf.Archived = true
					if err := transaction.PutWorkflow(wf); err != nil {
						return err
					}
					_, err = transaction.Exec("UPDATE turns SET phase=? WHERE turn_id=?", model.Interrupted, previous)
					return err
				default:
					phase := map[string]model.Phase{"succeeded": model.Succeeded, "failed": model.Failed, "queued": model.Queued, "running": model.Running}[action]
					_, err := transaction.Exec("UPDATE turns SET phase=? WHERE turn_id=?", phase, previous)
					return err
				}
				return nil
			})
			reconcile := func() {
				harness.write(func(transaction *store.Tx) error {
					var jobs []job
					return harness.control.reconcileWorkflows(transaction, &jobs)
				})
			}
			reconcile()
			if action == "pause" {
				if harness.workflow().State.CheckpointTurnID != previous {
					t.Fatal("checkpoint woke while paused")
				}
				harness.write(func(transaction *store.Tx) error {
					var jobs []job
					return harness.control.control(transaction, model.InboxEvent{RoomID: "room", MessageID: "resume", Body: "/resume"}, &jobs)
				})
				reconcile()
			}
			reconcile()
			recovered := action == "pause" || action == "new"
			current := harness.workflow()
			if (current.State.CheckpointTurnID != previous) != recovered || current.State.CheckpointTurnID == "" {
				t.Fatal("incorrect checkpoint recovery", current)
			}
			harness.write(func(transaction *store.Tx) error {
				wakes, err := transaction.Turns("WHERE cause_id=?", "checkpoint:room:default")
				expected := 1
				if recovered {
					expected = 2
				}
				if err != nil || len(wakes) != expected {
					t.Fatal("checkpoint recovery was not idempotent", wakes, err)
				}
				wake, err := transaction.Turn(current.State.CheckpointTurnID)
				agent, agentErr := transaction.Agent("room", "coordinator")
				if recovered && (err != nil || agentErr != nil || wake.Phase != model.Queued || wake.SessionEpoch != agent.SessionEpoch ||
					!strings.Contains(wake.Prompt, "[WORKFLOW_CHECKPOINT]") || !strings.Contains(wake.Prompt, "checkpoint evidence")) {
					t.Fatal(wake, err, agentErr)
				}
				return err
			})
			if len(harness.outbox("reply")) != 1 {
				t.Fatal("wake recovery duplicated completion history")
			}
		})
	}
}

func TestMissingWorkflowSettlementDoesNotFailTick(t *testing.T) {
	harness := newWorkflowHarness(t, workerSpec())
	harness.write(func(transaction *store.Tx) error {
		return harness.control.settleWorkflowTurn(transaction, model.Turn{TurnID: "orphan", RoomID: "room",
			WorkflowID: "missing", WorkflowNodeID: "step", Phase: model.Succeeded})
	})
	harness.tick()
}
