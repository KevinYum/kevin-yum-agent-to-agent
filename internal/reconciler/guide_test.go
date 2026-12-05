package reconciler

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func setWorkflowTestStatus(tx *store.Tx, status string) error {
	wf, err := tx.Workflow("room")
	if err != nil {
		return err
	}
	wf.State.Activated = status != "draft"
	wf.Archived = status == "archived"
	for _, state := range wf.State.Nodes {
		switch status {
		case "done", "archived":
			state.Status = model.NodeDone
		case "waiting_gate":
			state.Status = model.NodeWaitingGate
		}
	}
	return tx.PutWorkflow(wf)
}

func TestEveryCoordinatorTurnGetsLiveWorkflowState(t *testing.T) {
	for _, status := range []string{"draft", "active", "waiting_gate", "done", "archived"} {
		for _, trigger := range []string{"human", "timer", "dispatch_result", "dispatch", "workflow_node", "long_check"} {
			t.Run(status+"/"+trigger, func(t *testing.T) {
				h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
				h.write(func(tx *store.Tx) error {
					if err := setWorkflowTestStatus(tx, status); err != nil {
						return err
					}
					turn := model.Turn{TurnID: "check", RoomID: "room", RoleID: "coordinator", Phase: model.Queued, Trigger: trigger, Prompt: "question"}
					if trigger == "long_check" {
						turn.Trigger, turn.CauseID, turn.Prompt = "dispatch", "long_check:worker", "[LONG_RUNNING_TURN] worker"
					}
					if trigger == "workflow_node" {
						// Archived DAG turns are intentionally not started.
						if status == "archived" {
							return nil
						}
						wf, _ := tx.Workflow("room")
						wf.Spec.Nodes[0].Role = "coordinator"
						wf.State.Nodes["step"].Status, wf.State.Nodes["step"].ActiveTurnID = model.NodeRunning, turn.TurnID
						if err := tx.PutWorkflow(wf); err != nil {
							return err
						}
						turn.Trigger, turn.WorkflowID, turn.WorkflowNodeID = "dispatch", wf.WorkflowID, "step"
					}
					return tx.PutTurn(turn)
				})
				if trigger == "workflow_node" && status == "archived" {
					return
				}
				h.tick()
				h.write(func(tx *store.Tx) error {
					turn, err := tx.Turn("check")
					if err != nil {
						return err
					}
					prompt := turn.Request.Prompt
					wf, _ := tx.Workflow("room")
					for _, marker := range []string{"[WORKFLOW_STATE]", "wf=default seq=1 rev=0", "status=" + string(wf.Status),
						fmt.Sprintf("archived=%t pending_rev=false", wf.Archived), "gates=[", "adhoc_running=["} {
						if !strings.Contains(prompt, marker) {
							t.Fatal("missing", marker, prompt)
						}
					}
					if strings.Count(prompt, "[WORKFLOW_STATE]") != 1 || len(prompt) > workflowPromptBudget {
						t.Fatal(prompt)
					}
					return nil
				})
			})
		}
	}
}

func TestGuideHashRefreshAndCodexRoles(t *testing.T) {
	for _, runner := range []string{"codex", "agy", "claude"} {
		for _, role := range []string{"coordinator", "worker-coder", "worker-review"} {
			t.Run(runner+"/"+role, func(t *testing.T) {
				h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
				h.write(func(tx *store.Tx) error {
					kind := "worker"
					if role == "coordinator" {
						kind = "coordinator"
					}
					return tx.PutAgent(model.Agent{RoomID: "room", RoleID: role, RoleType: kind, Node: "mac", Runner: runner,
						SessionID: "existing-session", Enabled: true, Workdir: "/isolated/" + role})
				})
				key := "guide_hash:room:" + role
				for index := 0; index < 3; index++ {
					id := fmt.Sprint("guide-", index)
					h.write(func(tx *store.Tx) error {
						if index == 2 {
							if err := tx.SetMeta(key, "old-guide"); err != nil {
								return err
							}
						}
						return tx.PutTurn(model.Turn{TurnID: id, RoomID: "room", RoleID: role, Trigger: "timer", Phase: model.Queued,
							Prompt: strings.Repeat("x", workflowPromptBudget)})
					})
					h.tick()
					h.write(func(tx *store.Tx) error {
						turn, err := tx.Turn(id)
						if err != nil {
							return err
						}
						prompt := turn.Request.Prompt
						wantGuide := index != 1
						if strings.Contains(prompt, codexGuardrail) != (runner == "codex" && wantGuide) ||
							strings.Contains(prompt, coordinatorGuide) != (role == "coordinator" && wantGuide) ||
							len(prompt) > workflowPromptBudget {
							t.Fatal("unexpected guide refresh", runner, role, index, len(prompt))
						}
						hash, err := tx.Meta(key)
						if err != nil || len(hash) != 16 || hash == "old-guide" {
							t.Fatal(hash, err)
						}
						turn.Phase = model.Succeeded
						return tx.PutTurn(turn)
					})
				}
			})
		}
	}
}

// Rejected NEXT_TARGET used to roll back the successful parent's settlement.
func TestWorkflowFencePreservesNextTargetSettlement(t *testing.T) {
	for _, status := range []string{"draft", "active", "waiting_gate", "done", "archived"} {
		t.Run(status, func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			h.write(func(tx *store.Tx) error {
				if err := setWorkflowTestStatus(tx, status); err != nil {
					return err
				}
				return tx.PutTurn(model.Turn{TurnID: "parent", RoomID: "room", RoleID: "coordinator", CauseID: "human",
					Phase: model.Queued, Trigger: "human", Prompt: "question"})
			})
			h.tick()
			h.write(func(tx *store.Tx) error {
				return h.control.result(tx, "mac", model.Result{TurnID: "parent", Phase: model.Succeeded, InputEvidence: "Exact",
					SessionID: "settled-session", Reply: "answer\nNEXT_TARGET: @worker-1"})
			})
			h.write(func(tx *store.Tx) error {
				turn, err := tx.Turn("parent")
				children, childErr := tx.Turns("WHERE parent_turn_id='parent'")
				agent, agentErr := tx.Agent("room", "coordinator")
				if err != nil || childErr != nil || agentErr != nil || turn.Phase != model.Succeeded || turn.Result == nil ||
					len(children) != 0 || agent.SessionID != "settled-session" {
					t.Fatal("rejection rolled back settlement", turn, children, agent, err, childErr, agentErr)
				}
				return nil
			})
			if len(h.outbox("status_card")) != 1 || !strings.Contains(string(h.outbox("status_card")[0].Payload), "未派发给") {
				t.Fatal("missing rejection receipt")
			}
		})
	}
}

func TestWorkflowNodeStillCannotDispatchReadonlyAndTimerRuns(t *testing.T) {
	h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
	if err := h.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	h.tick()
	h.write(func(tx *store.Tx) error {
		agent, _ := tx.Agent("room", "worker-1")
		agent.Readonly = true
		if err := tx.PutAgent(agent); err != nil {
			return err
		}
		wf, _ := tx.Workflow("room")
		if err := h.control.dispatch(tx, model.Turn{TurnID: "blocked", RoomID: "room", RoleID: "worker-1", Trigger: "dispatch",
			CauseID: "test", ParentTurnID: wf.State.Nodes["step"].ActiveTurnID}); err == nil {
			t.Fatal("workflow node dispatched readonly worker")
		}
		return tx.PutTimer(model.Timer{ID: "timer", RoomID: "room", RoleID: "worker-2", Body: "periodic inspection",
			DueAt: time.Now().Unix() - 1, Remaining: 1, CauseID: "periodic"})
	})
	h.tick()
	turns, err := h.database.Turns(context.Background(), "WHERE trigger='timer'")
	if err != nil || len(turns) != 1 || turns[0].Phase != model.Running {
		t.Fatal("room fence stopped timer", turns, err)
	}
}
