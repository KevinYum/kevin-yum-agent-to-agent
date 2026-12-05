package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func (h *workflowHarness) revise(spec model.WorkflowSpec, expect int, gate string, discard bool) error {
	return h.database.Write(context.Background(), func(tx *store.Tx) error {
		wf, err := tx.Workflow("room")
		if err != nil {
			return err
		}
		return ReviseWorkflow(tx, wf, spec, expect, gate, "调整后续安排", discard)
	})
}

func TestRevisionHoldsCommitAndRunningSettlement(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{
		{ID: "gate", Role: "coordinator", HumanGate: true},
		{ID: "edit", Role: "worker-coder"},
		{ID: "down", Role: "worker-2", DependsOn: []string{"edit"}},
		{ID: "remove", Role: "worker-coder", DependsOn: []string{"gate"}},
		{ID: "lane", Role: "worker-1"},
	}})
	if err := h.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	h.write(func(tx *store.Tx) error {
		wf, _ := tx.Workflow("room")
		wf.State.Nodes["gate"].Status = model.NodeWaitingGate
		wf.State.Nodes["gate"].LastSummary = "human decision"
		return tx.PutWorkflow(wf)
	})
	spec := h.workflow().Spec
	spec.Nodes[1].Prompt = "updated task"
	spec.Nodes = append(spec.Nodes[:3], spec.Nodes[4], model.WorkflowNode{ID: "new", Role: "worker-2", DependsOn: []string{"gate"}})
	if err := h.revise(spec, 2, "gate", false); err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatal(err)
	}
	if err := h.revise(spec, 0, "gate", false); err != nil {
		t.Fatal(err)
	}
	if err := h.revise(spec, 0, "gate", false); err != nil {
		t.Fatal(err)
	}
	if len(h.outbox("reply")) != 1 || !strings.Contains(string(h.outbox("reply")[0].Meta), "image_svg") {
		t.Fatal("preview must be deduplicated and contain candidate SVG")
	}
	h.tick()
	before := h.workflow()
	if before.State.Nodes["edit"].Status != model.NodePending || before.State.Nodes["down"].Status != model.NodePending ||
		before.State.Nodes["lane"].Status != model.NodeRunning || len(before.State.PendingRevision.HeldNodes) != 3 {
		t.Fatal("affected frontier was not held selectively", before.State)
	}
	if err := h.command("approve", ""); err != nil {
		t.Fatal(err)
	}
	after := h.workflow()
	if after.State.Revision != 1 || after.State.PendingRevision != nil || after.State.Nodes["remove"] != nil ||
		after.State.Nodes["new"].Status != model.NodePending || after.State.Nodes["gate"].Status != model.NodeDone ||
		after.State.Nodes["gate"].LastSummary != "human decision" ||
		!reflect.DeepEqual(before.State.Nodes["lane"], after.State.Nodes["lane"]) {
		t.Fatal(after.State)
	}
	h.finish("lane", model.Succeeded, "Exact", "", "lane complete after revision")
	if h.workflow().State.Nodes["lane"].Status != model.NodeDone {
		t.Fatal("revision rejected an unchanged running result")
	}
	h.tick()
	if h.workflow().State.Nodes["edit"].Status != model.NodeRunning {
		t.Fatal("committed frontier did not resume")
	}
	data, err := h.database.Meta(context.Background(), "workflow_rev_history:room:default")
	if err != nil || !strings.Contains(data, "updated task") {
		t.Fatal("missing durable audit", data, err)
	}
	if data, err := h.database.Meta(context.Background(), "workflow_rev:room:default"); err != nil || data != "" {
		t.Fatal("applied proposal still present", data, err)
	}
	var events int
	if err := h.database.ReadDB.QueryRow("SELECT COUNT(*) FROM events WHERE kind='WorkflowRevised'").Scan(&events); err != nil || events != 1 {
		t.Fatal(events, err)
	}
}

func TestRevisionApprovalRevalidatesLiveState(t *testing.T) {
	for _, status := range []model.WorkflowNodeStatus{model.NodeRunning, model.NodeDone, model.NodeFailed, model.NodeSkipped, model.NodeWaitingGate, model.NodePending} {
		for _, remove := range []bool{false, true} {
			t.Run(string(status)+"/remove="+map[bool]string{true: "yes", false: "no"}[remove], func(t *testing.T) {
				h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{
					{ID: "edit", Role: "worker-coder"}, {ID: "keep", Role: "coordinator", HumanGate: true},
				}})
				if err := h.command("activate", ""); err != nil {
					t.Fatal(err)
				}
				spec := h.workflow().Spec
				spec.Nodes[0].Title = "changed"
				if remove {
					spec.Nodes = spec.Nodes[1:]
				}
				if err := h.revise(spec, 0, "", false); err != nil {
					t.Fatal(err)
				}
				h.write(func(tx *store.Tx) error {
					wf, _ := tx.Workflow("room")
					wf.State.Nodes["edit"].Status = status
					if status == model.NodePending {
						wf.State.Nodes["edit"].ActiveTurnID = "live"
					}
					return tx.PutWorkflow(wf)
				})
				before, _ := json.Marshal(h.workflow())
				if err := h.command("approve", ""); err == nil || !strings.Contains(err.Error(), "no longer applies") {
					t.Fatal(err)
				}
				after, _ := json.Marshal(h.workflow())
				if string(before) != string(after) {
					t.Fatal("failed approval changed state")
				}
			})
		}
	}
}

func TestRevisionDiscardAndCompletionDeferral(t *testing.T) {
	for _, discard := range []bool{false, true} {
		t.Run(map[bool]string{false: "commit", true: "discard"}[discard], func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			spec := h.workflow().Spec
			if err := h.revise(spec, -1, "", false); err == nil || !strings.Contains(err.Error(), "workflow set") {
				t.Fatal("draft revision accepted", err)
			}
			if err := h.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			spec.Nodes[0].Prompt = "hold me"
			if err := h.revise(spec, -1, "", false); err != nil {
				t.Fatal(err)
			}
			h.tick()
			if h.workflow().State.Nodes["step"].Status != model.NodePending {
				t.Fatal("hold ignored")
			}
			if err := h.revise(model.WorkflowSpec{}, -1, "", true); err != nil {
				t.Fatal(err)
			}
			if data, err := h.database.Meta(context.Background(), "workflow_rev:room:default"); err != nil || data != "" {
				t.Fatal("discarded proposal still present", data, err)
			}
			h.tick()
			spec = h.workflow().Spec
			spec.Title = "new stage description"
			if err := h.revise(spec, -1, "", false); err != nil {
				t.Fatal(err)
			}
			h.finish("step", model.Succeeded, "Exact", "", "finished while awaiting revision")
			if h.workflow().Status == model.WorkflowDone {
				t.Fatal("pending revision completed")
			}
			h.write(func(tx *store.Tx) error {
				wf, _ := tx.Workflow("room")
				if err := acceptSolved(tx, "room", "", "approve"); err == nil {
					t.Fatal("pending revision solved")
				}
				return completeWorkflow(tx, &wf, model.Turn{RoomID: "room", TurnID: "blocked-completion"})
			})
			if len(h.outbox("reply")) != 2 {
				t.Fatal("completion card emitted during proposal")
			}
			if discard {
				if err := h.revise(model.WorkflowSpec{}, -1, "", true); err != nil {
					t.Fatal(err)
				}
			} else if err := h.command("approve", ""); err != nil {
				t.Fatal(err)
			}
			if h.workflow().Status != model.WorkflowDone || len(h.outbox("reply")) != 3 {
				t.Fatal("completion not released")
			}
			if err := h.revise(spec, -1, "", false); err == nil || !strings.Contains(err.Error(), "workflow next") {
				t.Fatal("done revision accepted", err)
			}
		})
	}
}

// Revision approval must use the same final-gate acceptance path as ordinary approval.
func TestRevisionFinalGateAcceptance(t *testing.T) {
	for _, checkpoint := range []bool{false, true} {
		t.Run(fmt.Sprint("checkpoint=", checkpoint), func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Checkpoint: checkpoint,
				Nodes: []model.WorkflowNode{{ID: "gate", Role: "coordinator", HumanGate: true}}})
			if err := h.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			h.tick()
			h.finish("gate", model.Succeeded, "Exact", "", "ready for acceptance")
			spec := h.workflow().Spec
			spec.Title = "revised title"
			if err := h.revise(spec, 0, "gate", false); err != nil {
				t.Fatal(err)
			}
			before := len(h.outbox("reply"))
			if err := h.command("approve", "gate"); err != nil {
				t.Fatal(err)
			}
			wf := h.workflow()
			if wf.Status != model.WorkflowDone || wf.State.Revision != 1 || wf.State.PendingRevision != nil {
				t.Fatal(wf)
			}
			h.write(func(tx *store.Tx) error {
				state, err := tx.SolveState("room")
				roomState, metaErr := tx.Meta("room_state:room")
				if err != nil || metaErr != nil || state.Solved == checkpoint || (roomState == "SOLVED") == checkpoint {
					t.Fatal(state, roomState, err, metaErr)
				}
				return nil
			})
			extra := len(h.outbox("reply")) - before
			if (!checkpoint && extra != 0) || (checkpoint && (extra != 1 || wf.State.CheckpointTurnID == "")) {
				t.Fatal("incorrect completion path", checkpoint, extra, wf.State.CheckpointTurnID)
			}
		})
	}
}

// An old final-gate receipt must not accept a graph that acquired new work.
func TestRevisionInvalidatesOldCompletion(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "gate", Role: "coordinator", HumanGate: true}}})
	if err := h.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	h.tick()
	h.finish("gate", model.Succeeded, "Exact", "", "old completion")
	var oldOutbox string
	h.write(func(tx *store.Tx) error {
		state, err := tx.SolveState("room")
		if err != nil || state.OutboxID == "" {
			t.Fatal(state, err)
		}
		oldOutbox = state.OutboxID
		_, err = tx.BindSolveMessage("room", oldOutbox, "old-green")
		return err
	})
	spec := h.workflow().Spec
	spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: "new", Role: "worker-coder"})
	if err := h.revise(spec, 0, "", false); err != nil {
		t.Fatal(err)
	}
	if err := h.command("approve", ""); err != nil {
		t.Fatal(err)
	}
	h.write(func(tx *store.Tx) error {
		state, err := tx.SolveState("room")
		if err != nil || state.OutboxID != "" || state.MessageID != "" || state.Solved {
			t.Fatal("obsolete solve state survived revision", state, err)
		}
		bound, err := tx.BindSolveMessage("room", oldOutbox, "late-old-green")
		if err != nil || bound {
			t.Fatal("late delivery rebound obsolete receipt", bound, err)
		}
		return nil
	})
	h.tick()
	h.finish("new", model.Succeeded, "Exact", "", "new work done")
	for _, message := range []string{"old-green", "late-old-green"} {
		if err := h.control.AcceptSolved(context.Background(), "room", message, "reaction"); err != nil {
			t.Fatal(err)
		}
	}
	if h.workflow().State.Nodes["gate"].Status != model.NodeWaitingGate {
		t.Fatal("old reaction accepted the revised graph")
	}
	if state, _ := h.database.Meta(context.Background(), "room_state:room"); state == "SOLVED" {
		t.Fatal("old receipt solved the room")
	}
}

// Invalidating an old receipt must leave a fresh way to accept the revised final gate.
func TestRevisionRenewsFinalGateReceipt(t *testing.T) {
	for _, branch := range []bool{false, true} {
		for _, source := range []string{"reaction", "solved"} {
			t.Run(fmt.Sprintf("branch=%t/%s", branch, source), func(t *testing.T) {
				h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{
					{ID: "gate", Title: "Final review", Role: "coordinator", HumanGate: true},
				}})
				if err := h.command("activate", ""); err != nil {
					t.Fatal(err)
				}
				h.tick()
				h.finish("gate", model.Succeeded, "Exact", "", "Ready for acceptance")
				var oldOutbox string
				h.write(func(tx *store.Tx) error {
					solve, err := tx.SolveState("room")
					if err != nil || solve.OutboxID == "" {
						t.Fatal(solve, err)
					}
					oldOutbox = solve.OutboxID
					_, err = tx.BindSolveMessage("room", oldOutbox, "old-green")
					return err
				})
				spec := h.workflow().Spec
				spec.Title = "Revised title"
				if branch {
					spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: "branch", Role: "worker-coder", Notify: model.NotifyMilestone})
				}
				if err := h.revise(spec, 0, "", false); err != nil {
					t.Fatal(err)
				}
				if err := h.command("approve", ""); err != nil {
					t.Fatal(err)
				}
				if branch {
					for _, status := range []model.WorkflowNodeStatus{model.NodePending, model.NodeRunning} {
						if status == model.NodeRunning {
							h.tick()
						}
						h.write(func(tx *store.Tx) error {
							wf, _ := tx.Workflow("room")
							solve, err := tx.SolveState("room")
							if err != nil || solve.OutboxID != "" || wf.State.Nodes["branch"].Status != status {
								t.Fatal("premature completion receipt", solve, wf.State, err)
							}
							return nil
						})
					}
					h.finish("branch", model.Succeeded, "Exact", "", "Independent work done")
				}
				h.tick()
				var fresh store.SolveState
				h.write(func(tx *store.Tx) error {
					var err error
					fresh, err = tx.SolveState("room")
					if err != nil || fresh.OutboxID == "" || fresh.OutboxID == oldOutbox || fresh.Solved {
						t.Fatal("missing fresh completion receipt", fresh, err)
					}
					if bound, err := tx.BindSolveMessage("room", oldOutbox, "late-old-green"); err != nil || bound {
						t.Fatal("old delivery rebound receipt", bound, err)
					}
					for _, id := range []string{"old-green", "late-old-green"} {
						if err := acceptSolved(tx, "room", id, "reaction"); err != nil {
							return err
						}
					}
					wf, _ := tx.Workflow("room")
					if wf.State.Nodes["gate"].Status != model.NodeWaitingGate {
						t.Fatal("revision or old receipt approved the gate")
					}
					if state, _ := tx.Meta("room_state:room"); state != "DONE_PAUSED" {
						t.Fatal("fresh receipt did not mark room ready for acceptance", state)
					}
					// Re-enter the finish path while the fresh card is still pending.
					for range 2 {
						if err := finishRevision(tx, wf, false); err != nil {
							return err
						}
					}
					_, err = tx.BindSolveMessage("room", fresh.OutboxID, "new-green")
					return err
				})
				completions := 0
				for _, card := range h.outbox("reply") {
					if strings.Contains(string(card.Meta), `"solve_on_ack":true`) {
						completions++
						if card.OutboxID == fresh.OutboxID && (!strings.Contains(string(card.Meta), `"card_kind":"done"`) ||
							!strings.Contains(string(card.Payload), "Ready for acceptance")) {
							t.Fatal("wrong final-gate card format", card)
						}
					}
				}
				if completions != 2 {
					t.Fatal("expected one old and one fresh completion, including pending cards", completions)
				}
				if source == "reaction" {
					if err := h.control.AcceptSolved(context.Background(), "room", "new-green", "reaction"); err != nil {
						t.Fatal(err)
					}
				} else {
					h.write(func(tx *store.Tx) error {
						if _, err := tx.InsertInbox(model.InboxEvent{MessageID: "solved", RoomID: "room", Source: "human",
							Body: "/solved", CreatedAt: fresh.DoneAt + 1}); err != nil {
							return err
						}
						var jobs []job
						return h.control.controls(tx, &jobs)
					})
				}
				h.write(func(tx *store.Tx) error {
					wf, _ := tx.Workflow("room")
					solve, err := tx.SolveState("room")
					state, _ := tx.Meta("room_state:room")
					if err != nil || !solve.Solved || state != "SOLVED" || wf.Status != model.WorkflowDone ||
						wf.State.Nodes["gate"].Status != model.NodeDone {
						t.Fatal("new receipt did not complete acceptance", wf, solve, state, err)
					}
					return nil
				})
			})
		}
	}
}

// Skipping or approving a revised branch must renew the original final gate's receipt.
func TestRevisionControlRenewsFinalGateReceipt(t *testing.T) {
	for _, action := range []string{"skip", "approve"} {
		t.Run(action, func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{
				{ID: "gate", Role: "coordinator", HumanGate: true},
			}})
			if err := h.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			h.tick()
			h.finish("gate", model.Succeeded, "Exact", "", "Ready for acceptance")
			var oldOutbox string
			h.write(func(tx *store.Tx) error {
				solve, err := tx.SolveState("room")
				if err != nil || solve.OutboxID == "" {
					t.Fatal(solve, err)
				}
				oldOutbox = solve.OutboxID
				_, err = tx.BindSolveMessage("room", oldOutbox, "old-green")
				return err
			})
			spec := h.workflow().Spec
			spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: "branch", Role: "worker-coder", HumanGate: action == "approve"})
			if err := h.revise(spec, 0, "", false); err != nil {
				t.Fatal(err)
			}
			if err := h.command("approve", ""); err != nil {
				t.Fatal(err)
			}
			if action == "approve" {
				h.tick()
				h.finish("branch", model.Succeeded, "Exact", "", "Branch ready")
			}
			h.write(func(tx *store.Tx) error {
				solve, err := tx.SolveState("room")
				if err != nil || solve.OutboxID != "" {
					t.Fatal("premature completion receipt", solve, err)
				}
				return nil
			})
			if err := h.command(action, "branch"); err != nil {
				t.Fatal(err)
			}
			h.tick()
			var fresh store.SolveState
			h.write(func(tx *store.Tx) error {
				var err error
				fresh, err = tx.SolveState("room")
				if err != nil || fresh.OutboxID == "" || fresh.OutboxID == oldOutbox || fresh.Solved {
					t.Fatal("control did not renew completion receipt", fresh, err)
				}
				if err := acceptSolved(tx, "room", "old-green", "reaction"); err != nil {
					return err
				}
				wf, _ := tx.Workflow("room")
				if wf.State.Nodes["gate"].Status != model.NodeWaitingGate {
					t.Fatal("control or old receipt approved the final gate")
				}
				if state, _ := tx.Meta("room_state:room"); state != "DONE_PAUSED" {
					t.Fatal("room not ready for acceptance", state)
				}
				_, err = tx.BindSolveMessage("room", fresh.OutboxID, "new-green")
				return err
			})
			completions := 0
			for _, card := range h.outbox("reply") {
				if strings.Contains(string(card.Meta), `"solve_on_ack":true`) {
					completions++
				} else if card.OutboxID == fresh.OutboxID {
					t.Fatal("fresh receipt is not actionable", card)
				}
			}
			if completions != 2 {
				t.Fatal("expected one old and one fresh completion receipt", completions)
			}
			if action == "skip" {
				if err := h.control.AcceptSolved(context.Background(), "room", "new-green", "reaction"); err != nil {
					t.Fatal(err)
				}
			} else {
				h.write(func(tx *store.Tx) error {
					if _, err := tx.InsertInbox(model.InboxEvent{MessageID: "solved", RoomID: "room", Source: "human",
						Body: "/solved", CreatedAt: fresh.DoneAt + 1}); err != nil {
						return err
					}
					var jobs []job
					return h.control.controls(tx, &jobs)
				})
			}
			h.write(func(tx *store.Tx) error {
				wf, _ := tx.Workflow("room")
				solve, err := tx.SolveState("room")
				state, _ := tx.Meta("room_state:room")
				if err != nil || !solve.Solved || state != "SOLVED" || wf.Status != model.WorkflowDone ||
					wf.State.Nodes["gate"].Status != model.NodeDone {
					t.Fatal("fresh receipt did not complete acceptance", wf, solve, state, err)
				}
				return nil
			})
		})
	}
}

// A step supplied to revision approval must not be silently ignored.
func TestRevisionApprovalRejectsMismatchedStep(t *testing.T) {
	for _, gate := range []string{"", "gate"} {
		t.Run("approve-gate="+gate, func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "gate", Role: "coordinator", HumanGate: true}}})
			h.write(func(tx *store.Tx) error { return setWorkflowTestStatus(tx, "waiting_gate") })
			spec := h.workflow().Spec
			spec.Title = "updated"
			if err := h.revise(spec, 0, gate, false); err != nil {
				t.Fatal(err)
			}
			before, _ := json.Marshal(h.workflow())
			if err := h.command("approve", "wrong"); err == nil || !strings.Contains(err.Error(), "approve_gate") {
				t.Fatal("ignored wrong step", err)
			}
			after, _ := json.Marshal(h.workflow())
			if string(before) != string(after) {
				t.Fatal("rejected approval changed workflow")
			}
		})
	}
}

// Revision audit must be bounded while keeping the most recent proposals.
func TestRevisionHistoryKeepsLatestTwenty(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	if err := h.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	for revision := range 22 {
		spec := h.workflow().Spec
		spec.Nodes[0].Prompt = fmt.Sprintf("revision %d", revision+1)
		if err := h.revise(spec, revision, "", false); err != nil {
			t.Fatal(err)
		}
		if err := h.command("approve", ""); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := h.database.Meta(context.Background(), "workflow_rev_history:room:default")
	var history []model.PendingRevision
	if err != nil || json.Unmarshal([]byte(raw), &history) != nil || len(history) != 20 {
		t.Fatal("incorrect history length", len(history), err)
	}
	if history[0].BaseRevision != 2 || history[19].BaseRevision != 21 {
		t.Fatal("history lost newest entries", history)
	}
}

func TestDraftReminderAfterTenMinutes(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "coordinator"}}})
	h.tick()
	if len(h.outbox("reply")) != 0 {
		t.Fatal("early reminder")
	}
	h.write(func(tx *store.Tx) error {
		_, err := tx.Exec("UPDATE workflows SET updated_at=?", time.Now().Add(-10*time.Minute).UnixMilli())
		return err
	})
	h.tick()
	h.tick()
	if len(h.outbox("reply")) != 1 || !strings.Contains(string(h.outbox("reply")[0].Payload), "草稿待确认") {
		t.Fatal("reminder missing or repeated")
	}
}
