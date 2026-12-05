package reconciler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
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
					provider := ""
					if runner == "codex" {
						provider = "ark_lujq"
					}
					if role == "coordinator" {
						kind = "coordinator"
					}
					return tx.PutAgent(model.Agent{RoomID: "room", RoleID: role, RoleType: kind, Node: "mac", Runner: runner, Provider: provider,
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
							!strings.HasSuffix(prompt, turn.Prompt) {
							t.Fatal("unexpected guide refresh", runner, role, index, len(prompt))
						}
						hash, err := tx.Meta(key)
						if err != nil || (index == 0 && hash != "") || (index == 2 && hash != "old-guide") {
							t.Fatal("hash persisted before delivery", hash, err)
						}
						if err := h.control.result(tx, "mac", model.Result{TurnID: id, Phase: model.Succeeded, InputEvidence: "Exact"}); err != nil {
							return err
						}
						hash, err = tx.Meta(key)
						if err != nil || len(hash) != 16 || hash == "old-guide" {
							t.Fatal(hash, err)
						}
						return nil
					})
				}
			})
		}
	}
}

// Header budgeting must never remove the newest input from a merged human turn.
func TestLongHumanPromptPreservesTailWithBoundedWorkflowState(t *testing.T) {
	spec := model.WorkflowSpec{}
	for index := range 128 {
		spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: fmt.Sprintf("gate-%03d-%s", index, strings.Repeat("x", 23)),
			Role: "coordinator", HumanGate: true})
	}
	h := newWorkflowHarness(t, spec)
	first, tail := strings.Repeat("正文", 20000), "最后一条用户指令必须完整保留。"
	h.write(func(tx *store.Tx) error {
		if err := setWorkflowTestStatus(tx, "waiting_gate"); err != nil {
			return err
		}
		if _, err := tx.InsertInbox(model.InboxEvent{MessageID: "first", RoomID: "room", TargetRole: "coordinator",
			Source: "human", State: "pending", Body: first, CreatedAt: 1}); err != nil {
			return err
		}
		var jobs []job
		return h.control.mergeInputs(tx, &jobs)
	})
	h.write(func(tx *store.Tx) error {
		_, err := tx.InsertInbox(model.InboxEvent{MessageID: "tail", RoomID: "room", TargetRole: "coordinator",
			Source: "human", State: "pending", Body: tail, CreatedAt: 2})
		return err
	})
	h.tick()
	h.write(func(tx *store.Tx) error {
		header, err := workflowStatePrompt(tx, "room")
		if err != nil || len(header) > 2048 || !strings.Contains(header, "workflow revise") ||
			!strings.Contains(header, "gates=[") || !strings.Contains(header, "] adhoc_running=[") {
			t.Error("unbounded or incomplete workflow header", len(header), err)
		}
		turns, err := tx.Turns("WHERE trigger='human'")
		if err != nil || len(turns) != 1 || len(turns[0].InputIDs) != 2 {
			t.Fatal(turns, err)
		}
		prompt := turns[0].Request.Prompt
		if !strings.HasSuffix(prompt, first+"\n\n"+tail) || strings.Count(prompt, "[WORKFLOW_STATE]") != 1 {
			t.Fatal("user input truncated or state duplicated", len(prompt))
		}
		return nil
	})
}

func TestWorkflowNodePromptBudgetIncludesGuides(t *testing.T) {
	for _, role := range []string{"coordinator", "worker-coder"} {
		t.Run(role, func(t *testing.T) {
			h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: role, Prompt: "task"}}})
			h.write(func(tx *store.Tx) error {
				wf, _ := tx.Workflow("room")
				wf.State.Activated = true
				wf.State.Nodes["step"].RetryFeedback = strings.Repeat("feedback ", 10000)
				return tx.PutWorkflow(wf)
			})
			h.tick()
			h.write(func(tx *store.Tx) error {
				wf, _ := tx.Workflow("room")
				turn, err := tx.Turn(wf.State.Nodes["step"].ActiveTurnID)
				if err != nil || turn.Request == nil || len(turn.Request.Prompt) > workflowPromptBudget ||
					!strings.Contains(turn.Request.Prompt, codexGuardrail) || !strings.Contains(turn.Request.Prompt, "[RETRY_FEEDBACK]") {
					t.Fatal("workflow prompt exceeded its own budget or lost context", turn, err)
				}
				return nil
			})
		})
	}
}

// Delivery attempts must not consume a refresh before the node accepts or succeeds.
func TestGuideRefreshSurvivesDeliveryRetry(t *testing.T) {
	for _, failure := range []string{"not-ready", "io-error", "deferred", "failed"} {
		for _, receipt := range []string{"accepted", "succeeded"} {
			t.Run(failure+"/"+receipt, func(t *testing.T) {
				h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "coordinator"}}})
				const key = "guide_hash:room:coordinator"
				h.write(func(tx *store.Tx) error {
					agent, _ := tx.Agent("room", "coordinator")
					agent.SessionID = "resumed"
					agent.Provider = "ark_lujq"
					if err := tx.PutAgent(agent); err != nil {
						return err
					}
					if err := tx.SetMeta(key, "old-guide"); err != nil {
						return err
					}
					return tx.PutTurn(model.Turn{TurnID: "delivery", RoomID: "room", RoleID: "coordinator",
						Phase: model.Queued, Trigger: "timer", Prompt: "inspect"})
				})
				h.tick()
				h.write(func(tx *store.Tx) error {
					hash, err := tx.Meta(key)
					if err != nil || hash != "old-guide" {
						t.Fatal("dispatch consumed refresh", hash, err)
					}
					turn, _ := tx.Turn("delivery")
					if !strings.Contains(turn.Request.Prompt, codexGuardrail) {
						t.Fatal("missing refreshed guide")
					}
					var jobs []job
					switch failure {
					case "deferred":
						return h.control.apply(tx, request{kind: "node", node: "mac",
							envelope: model.Wrap(model.Accepted, turn.TurnID, 0, map[string]bool{"deferred": true})}, &jobs)
					case "failed":
						return h.control.result(tx, "mac", model.Result{TurnID: turn.TurnID, Phase: model.Failed, InputEvidence: "Exact"})
					default:
						err := errors.New("connection reset")
						if failure == "not-ready" {
							err = broker.ErrNotReady
						}
						return h.control.apply(tx, request{kind: "io_error", failure: err,
							job: job{kind: model.StartTurn, start: *turn.Request}}, &jobs)
					}
				})
				id := "delivery"
				h.write(func(tx *store.Tx) error {
					hash, err := tx.Meta(key)
					if err != nil || hash != "old-guide" {
						t.Fatal("failed or deferred delivery consumed refresh", hash, err)
					}
					if failure == "io-error" {
						var jobs []job
						err := h.control.apply(tx, request{kind: "node", node: "mac",
							envelope: model.Wrap(model.Hello, "", 0, model.NodeHello{})}, &jobs)
						if err != nil || len(jobs) != 1 || !strings.Contains(jobs[0].start.Prompt, codexGuardrail) {
							t.Fatal("reconnect lost refresh", jobs, err)
						}
					}
					if failure == "failed" {
						id = "retry"
						return tx.PutTurn(model.Turn{TurnID: id, RoomID: "room", RoleID: "coordinator",
							Phase: model.Queued, Trigger: "timer", Prompt: "retry"})
					}
					return nil
				})
				h.tick()
				h.write(func(tx *store.Tx) error {
					turn, err := tx.Turn(id)
					if err != nil || turn.Request == nil || !strings.Contains(turn.Request.Prompt, codexGuardrail) {
						t.Fatal("retry lost guide", turn, err)
					}
					if receipt == "accepted" {
						var jobs []job
						if err := h.control.apply(tx, request{kind: "node", node: "mac",
							envelope: model.Wrap(model.Accepted, id, 0, map[string]bool{"deferred": false})}, &jobs); err != nil {
							return err
						}
						hash, err := tx.Meta(key)
						if err != nil || len(hash) != 16 || hash == "old-guide" {
							t.Fatal("acceptance did not persist refresh", hash, err)
						}
					}
					if err := h.control.result(tx, "mac", model.Result{TurnID: id, Phase: model.Succeeded, InputEvidence: "Exact"}); err != nil {
						return err
					}
					hash, err := tx.Meta(key)
					if err != nil || len(hash) != 16 || hash == "old-guide" {
						t.Fatal("success did not persist refresh", hash, err)
					}
					return tx.PutTurn(model.Turn{TurnID: "later", RoomID: "room", RoleID: "coordinator",
						Phase: model.Queued, Trigger: "timer", Prompt: "later"})
				})
				h.tick()
				h.write(func(tx *store.Tx) error {
					turn, err := tx.Turn("later")
					if err != nil || strings.Contains(turn.Request.Prompt, codexGuardrail) || strings.Contains(turn.Request.Prompt, coordinatorGuide) {
						t.Fatal("accepted guide repeated", turn, err)
					}
					return nil
				})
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
