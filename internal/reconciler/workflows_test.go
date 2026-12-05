package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

type workflowHarness struct {
	database *store.Store
	control  *Reconciler
	test     *testing.T
}

func TestSoleWaitingFinalGate(t *testing.T) {
	for _, scenario := range []string{"sole", "skipped", "archived", "checkpoint", "revision", "draft", "done", "not-human", "pending", "running", "two-gates"} {
		t.Run(scenario, func(t *testing.T) {
			wf, err := workflow.New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{
				{ID: "work", Role: "worker-coder"}, {ID: "gate", Role: "coordinator", HumanGate: true},
			}})
			if err != nil {
				t.Fatal(err)
			}
			wf.State.Activated = true
			wf.State.Nodes["work"].Status = model.NodeDone
			wf.State.Nodes["gate"].Status = model.NodeWaitingGate
			switch scenario {
			case "skipped":
				wf.State.Nodes["work"].Status = model.NodeSkipped
			case "archived":
				wf.Archived = true
			case "checkpoint":
				wf.Spec.Checkpoint = true
			case "revision":
				wf.State.PendingRevision = &model.PendingRevision{}
			case "draft":
				wf.State.Activated = false
			case "done":
				wf.State.Nodes["gate"].Status = model.NodeDone
			case "not-human":
				wf.Spec.Nodes[1].HumanGate = false
			case "pending":
				wf.State.Nodes["work"].Status = model.NodePending
			case "running":
				wf.State.Nodes["work"].Status = model.NodeRunning
			case "two-gates":
				wf.Spec.Nodes[0].HumanGate = true
				wf.State.Nodes["work"].Status = model.NodeWaitingGate
			}
			gate, ok := soleWaitingFinalGate(wf)
			if ok != (scenario == "sole" || scenario == "skipped") || (ok && gate.ID != "gate") {
				t.Fatal(gate, ok)
			}
		})
	}
}

func newWorkflowHarness(t *testing.T, spec model.WorkflowSpec) *workflowHarness {
	t.Helper()
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "workflow.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	harness := &workflowHarness{database: database, control: &Reconciler{Store: database, OwnerOpenID: "owner", Budget: 1000}, test: t}
	harness.write(func(transaction *store.Tx) error {
		if err := transaction.PutRoom(model.Room{RoomID: "room", Slug: "trial", ChatID: "chat", Kind: "task", Status: "active"}); err != nil {
			return err
		}
		for _, role := range []string{"coordinator", "worker-coder", "worker-1", "worker-2"} {
			kind := "worker"
			if role == "coordinator" {
				kind = "coordinator"
			}
			if err := transaction.PutAgent(model.Agent{RoomID: "room", RoleID: role, RoleType: kind, Node: "mac", Runner: "codex",
				Workdir: "/isolated/" + role, Enabled: true, StepIndex: -1}); err != nil {
				return err
			}
		}
		wf, err := workflow.New("room", spec)
		if err != nil {
			return err
		}
		return transaction.PutWorkflow(wf)
	})
	return harness
}

func (harness *workflowHarness) write(action func(*store.Tx) error) {
	harness.test.Helper()
	if err := harness.database.Write(context.Background(), action); err != nil {
		harness.test.Fatal(err)
	}
}

func (harness *workflowHarness) workflow() model.Workflow {
	harness.test.Helper()
	wf, err := harness.database.Workflow(context.Background(), "room")
	if err != nil {
		harness.test.Fatal(err)
	}
	return wf
}

func (harness *workflowHarness) tick() {
	harness.test.Helper()
	harness.write(func(transaction *store.Tx) error {
		var jobs []job
		if err := harness.control.controls(transaction, &jobs); err != nil {
			return err
		}
		return harness.control.reconcile(transaction, map[string]model.NodeStatus{"mac": {State: model.Ready}}, &jobs)
	})
}

func (harness *workflowHarness) command(action, step string) error {
	harness.test.Helper()
	return harness.database.Write(context.Background(), func(transaction *store.Tx) error {
		_, err := WorkflowControl(transaction, "room", action, step, "human feedback")
		return err
	})
}

func (harness *workflowHarness) finish(step string, phase model.Phase, evidence, reason, reply string) model.Turn {
	harness.test.Helper()
	var turn model.Turn
	harness.write(func(transaction *store.Tx) error {
		wf, err := transaction.Workflow("room")
		if err != nil {
			return err
		}
		turn, err = transaction.Turn(wf.State.Nodes[step].ActiveTurnID)
		if err != nil {
			return err
		}
		if turn.Phase != model.Running {
			return fmt.Errorf("expected running %s, got %s", step, turn.Phase)
		}
		return harness.control.result(transaction, "mac", model.Result{TurnID: turn.TurnID, SessionEpoch: turn.SessionEpoch,
			Phase: phase, InputEvidence: evidence, Reason: reason, Reply: reply})
	})
	return turn
}

func (harness *workflowHarness) outbox(kind string) []model.OutboxItem {
	harness.test.Helper()
	items, err := harness.database.PendingOutbox(context.Background(), 1)
	if err != nil {
		harness.test.Fatal(err)
	}
	var selected []model.OutboxItem
	for _, item := range items {
		if item.Kind == kind {
			selected = append(selected, item)
		}
	}
	return selected
}

func TestCheckpointWakeRecoversOnlySafeQueuedInterruptions(t *testing.T) {
	for _, scenario := range []struct {
		name, reason, evidence string
		started, recover       bool
	}{
		{name: "cancel", reason: "operator_cancelled"},
		{name: "cancel-with-reason", reason: "operator_cancelled: owner stopped"},
		{name: "unknown-reason", reason: "Unknown"},
		{name: "unknown-pause", reason: "/pause", evidence: "Unknown"},
		{name: "unknown-new", reason: "/new", evidence: "Unknown"},
		{name: "unknown-superseded", reason: "superseded", evidence: "Unknown"},
		{name: "other-interruption", reason: "node_crashed", evidence: "Exact"},
		{name: "started-pause", reason: "/pause", evidence: "Exact", started: true},
		{name: "started-new", reason: "/new", evidence: "Exact", started: true},
		{name: "started-superseded", reason: "superseded", evidence: "Exact", started: true},
		{name: "pause", reason: "/pause", recover: true},
		{name: "new", reason: "/new", recover: true},
		{name: "superseded", reason: "superseded", recover: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Checkpoint: true, Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("step", model.Succeeded, "Exact", "", "checkpoint evidence")
			previous := harness.workflow().State.CheckpointTurnID
			harness.write(func(transaction *store.Tx) error {
				var jobs []job
				switch scenario.name {
				case "cancel":
					return harness.control.cancelRequestedTurn(transaction, model.Turn{RoomID: "room", RoleID: "coordinator"}, &jobs)
				case "pause", "new":
					return harness.control.control(transaction, model.InboxEvent{RoomID: "room", MessageID: scenario.name, Body: scenario.reason}, &jobs)
				default:
					wake, err := transaction.Turn(previous)
					if err != nil {
						return err
					}
					wake.Phase, wake.Reason = model.Interrupted, scenario.reason
					if scenario.evidence != "" {
						wake.Result = &model.Result{Phase: model.Interrupted, Reason: scenario.reason, InputEvidence: scenario.evidence}
					}
					if scenario.started {
						wake.Request = &model.Start{TurnID: previous}
					}
					return transaction.PutTurn(wake)
				}
			})
			if scenario.name == "pause" {
				harness.tick()
				if harness.workflow().State.CheckpointTurnID != previous {
					t.Fatal("paused checkpoint woke before resume")
				}
				harness.write(func(transaction *store.Tx) error {
					var jobs []job
					return harness.control.control(transaction, model.InboxEvent{RoomID: "room", MessageID: "resume", Body: "/resume"}, &jobs)
				})
			}
			harness.tick()
			harness.tick()
			current := harness.workflow()
			if current.State.CheckpointTurnID == "" || (current.State.CheckpointTurnID != previous) != scenario.recover {
				t.Fatal("unsafe or missing checkpoint recovery", current.State.CheckpointTurnID, previous)
			}
			harness.write(func(transaction *store.Tx) error {
				wakes, err := transaction.Turns("WHERE cause_id=?", "checkpoint:room:default")
				expected := 1
				if scenario.recover {
					expected = 2
				}
				if err != nil || len(wakes) != expected {
					t.Fatal("checkpoint recovery was not idempotent", wakes, err)
				}
				original, err := transaction.Turn(previous)
				if err != nil || original.Phase != model.Interrupted || original.Reason != scenario.reason {
					t.Fatal("original interruption changed", original, err)
				}
				if scenario.recover {
					wake, err := transaction.Turn(current.State.CheckpointTurnID)
					agent, agentErr := transaction.Agent("room", "coordinator")
					if err != nil || agentErr != nil || wake.Phase != model.Running || wake.SessionEpoch != agent.SessionEpoch ||
						!strings.Contains(wake.Prompt, "[WORKFLOW_CHECKPOINT]") {
						t.Fatal(wake, err, agentErr)
					}
				}
				return err
			})
			if len(harness.outbox("reply")) != 1 {
				t.Fatal("checkpoint recovery duplicated completion history")
			}
		})
	}
}

func TestMissingWorkflowRowsDoNotBlockQueuedTurns(t *testing.T) {
	for _, missing := range []string{"checkpoint-turn", "workflow"} {
		t.Run(missing, func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Checkpoint: true, Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}})
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			if missing == "checkpoint-turn" {
				harness.tick()
				harness.finish("step", model.Succeeded, "Exact", "", "checkpoint evidence")
			}
			previous := harness.workflow().State.CheckpointTurnID
			harness.write(func(transaction *store.Tx) error {
				if missing == "checkpoint-turn" {
					if _, err := transaction.Exec("DELETE FROM turns WHERE turn_id=?", previous); err != nil {
						return err
					}
				} else {
					if _, err := transaction.Exec("DELETE FROM workflows WHERE room_id='room'"); err != nil {
						return err
					}
					if err := transaction.PutTurn(model.Turn{TurnID: "orphan", RoomID: "room", RoleID: "worker-coder",
						WorkflowID: "default", WorkflowNodeID: "step", Phase: model.Queued, Trigger: "dispatch"}); err != nil {
						return err
					}
				}
				return transaction.PutTurn(model.Turn{TurnID: "independent", RoomID: "room", RoleID: "worker-1", Phase: model.Queued, Trigger: "dispatch"})
			})
			harness.tick()
			harness.tick()
			harness.write(func(transaction *store.Tx) error {
				independent, err := transaction.Turn("independent")
				if err != nil || independent.Phase != model.Running {
					t.Fatal("missing row blocked unrelated work", independent, err)
				}
				if missing == "workflow" {
					orphan, err := transaction.Turn("orphan")
					if err != nil || orphan.Phase != model.Interrupted || orphan.Reason != "workflow_superseded" || orphan.Request != nil {
						t.Fatal("orphaned workflow turn was not superseded", orphan, err)
					}
				} else {
					wf, err := transaction.Workflow("room")
					wakes, turnsErr := transaction.Turns("WHERE cause_id=?", "checkpoint:room:default")
					if err != nil || turnsErr != nil || wf.State.CheckpointTurnID != previous || len(wakes) != 0 {
						t.Fatal("missing checkpoint was recreated without evidence", wf, wakes, err, turnsErr)
					}
				}
				return err
			})
		})
	}
}

func TestArchivedFinalGateRejectsStaleAcceptance(t *testing.T) {
	for _, source := range []string{"reaction", "chat"} {
		t.Run(source, func(t *testing.T) {
			spec, _ := workflow.Template("quick-fix")
			harness := newWorkflowHarness(t, spec)
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("execute", model.Succeeded, "Exact", "", "ready for acceptance")
			before := harness.workflow()
			harness.write(func(transaction *store.Tx) error {
				state, err := transaction.SolveState("room")
				if err != nil {
					return err
				}
				if _, err := transaction.BindSolveMessage("room", state.OutboxID, "completion"); err != nil {
					return err
				}
				before.Archived = true
				return transaction.PutWorkflow(before)
			})
			if err := harness.control.AcceptSolved(context.Background(), "room", "completion", source); !errors.Is(err, errNoCompletion) {
				t.Fatal("archived completion was accepted", err)
			}
			after := harness.workflow()
			if !after.Archived || after.Status != model.WorkflowWaitingGate ||
				*after.State.Nodes["execute"] != *before.State.Nodes["execute"] {
				t.Fatal("acceptance mutated the frozen terminal gate", after)
			}
			if state, err := harness.database.Meta(context.Background(), "room_state:room"); err != nil || state == "SOLVED" {
				t.Fatal(state, err)
			}
		})
	}
}

func TestWorkflowDevShipGatesSilentHandoffAndRetries(t *testing.T) {
	spec, _ := workflow.Template("dev-ship")
	harness := newWorkflowHarness(t, spec)
	harness.tick()
	if harness.workflow().State.Nodes["design"].ActiveTurnID != "" {
		t.Fatal("draft scheduled")
	}
	if err := harness.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	if harness.workflow().State.Nodes["design"].Attempts != 0 {
		t.Fatal("attempt charged at dispatch")
	}
	harness.finish("design", model.Succeeded, "Unknown", "", "CARD_TITLE: 方案\nTASK_STATE: DONE_PAUSED\napproved design")
	wf := harness.workflow()
	room, _ := harness.database.Room(context.Background(), "room")
	if wf.Status != model.WorkflowWaitingGate || room.Status != "active" || len(harness.outbox("reply")) != 1 {
		t.Fatal(wf, room)
	}
	if err := harness.command("approve", ""); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	harness.finish("implement", model.Failed, "Unknown", "codex_exit_1", "")
	wf = harness.workflow()
	if wf.State.Nodes["implement"].Status != model.NodePending || wf.State.Nodes["implement"].Attempts != 1 {
		t.Fatal("Codex Unknown failure must retry", wf)
	}
	alerts := harness.outbox("alert")
	if len(alerts) != 1 || !strings.Contains(string(alerts[0].Payload), "自动重试中") ||
		!strings.Contains(string(alerts[0].Payload), `"attempt":1`) || !strings.Contains(string(alerts[0].Payload), `"limit":3`) {
		t.Fatal(alerts)
	}
	harness.tick()
	harness.finish("implement", model.Succeeded, "Unknown", "", strings.Repeat("界", 2200))
	if len(harness.outbox("reply")) != 1 {
		t.Fatal("silent worker emitted reply")
	}
	harness.tick()
	wf = harness.workflow()
	if len([]rune(wf.State.Nodes["implement"].LastSummary)) != 1000 {
		t.Fatal("summary not bounded")
	}
	harness.write(func(transaction *store.Tx) error {
		turn, err := transaction.Turn(wf.State.Nodes["verify"].ActiveTurnID)
		if err == nil && (!strings.Contains(turn.Prompt, wf.State.Nodes["implement"].LastTurnID) || strings.Contains(turn.Prompt, "[WORKER_RESULT]")) {
			t.Fatal(turn.Prompt)
		}
		return err
	})
	harness.finish("verify", model.Succeeded, "Unknown", "", "NEXT_TARGET: @worker-coder\nCARD_TITLE: 已验证\nfinished")
	wf = harness.workflow()
	state, _ := harness.database.Meta(context.Background(), "room_state:room")
	if wf.Status != model.WorkflowWaitingGate || state != "DONE_PAUSED" || len(harness.outbox("reply")) != 2 {
		t.Fatal(wf, state)
	}
	if !strings.Contains(string(harness.outbox("reply")[1].Meta), `"card_kind":"done"`) || len(harness.outbox("status_card")) != 1 {
		t.Fatal("terminal gate card or ignored NEXT_TARGET notice missing")
	}
	if err := harness.command("approve", "verify"); err != nil {
		t.Fatal(err)
	}
	if harness.workflow().Status != model.WorkflowDone || len(harness.outbox("reply")) != 2 {
		t.Fatal("approval duplicated the final completion card")
	}
	harness.write(func(transaction *store.Tx) error {
		var jobs []job
		return harness.control.control(transaction, model.InboxEvent{MessageID: "resume-done", RoomID: "room", Body: "/resume"}, &jobs)
	})
	if state, err := harness.database.Meta(context.Background(), "room_state:room"); err != nil || state != "SOLVED" {
		t.Fatal("manual resume overrode derived workflow completion", state, err)
	}
}

func TestWorkflowBatchFanoutGateDoesNotPauseIndependentBranch(t *testing.T) {
	spec, _ := workflow.Template("batch-case")
	spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: "item-2", Role: "worker-2", DependsOn: []string{"plan"}, HumanGate: true})
	spec.Nodes[2].DependsOn = append(spec.Nodes[2].DependsOn, "item-2")
	harness := newWorkflowHarness(t, spec)
	if err := harness.command("activate", "plan"); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	harness.finish("item-2", model.Succeeded, "Unknown", "", "TASK_STATE: NEED_INPUT\nquestion")
	harness.tick()
	wf := harness.workflow()
	if wf.State.Nodes["item-1"].Status != model.NodeRunning || wf.State.Nodes["aggregate"].Status != model.NodePending {
		t.Fatal(wf)
	}
	harness.finish("item-1", model.Succeeded, "Unknown", "", "item complete")
	if err := harness.command("approve", "item-2"); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	harness.finish("aggregate", model.Succeeded, "Unknown", "", "aggregate complete")
	if err := harness.command("approve", ""); err != nil {
		t.Fatal(err)
	}
	if harness.workflow().Status != model.WorkflowDone {
		t.Fatal(harness.workflow())
	}
}

func TestWorkflowFailedNodeDoesNotBlockIndependentBranch(test *testing.T) {
	for _, checkpoint := range []bool{false, true} {
		test.Run(fmt.Sprintf("checkpoint=%t", checkpoint), func(test *testing.T) {
			harness := newWorkflowHarness(test, model.WorkflowSpec{Checkpoint: checkpoint, Nodes: []model.WorkflowNode{
				{ID: "a1", Role: "worker-1"},
				{ID: "a2", Role: "worker-1", DependsOn: []string{"a1"}},
				{ID: "a3", Role: "worker-1", DependsOn: []string{"a2"}},
				{ID: "b1", Role: "worker-2"},
				{ID: "b2", Role: "worker-2", DependsOn: []string{"b1"}},
			}})
			harness.write(func(transaction *store.Tx) error {
				_, err := transaction.Exec("UPDATE agents SET enabled=0 WHERE role_id='worker-2'")
				return err
			})
			if err := harness.command("activate", ""); err != nil {
				test.Fatal(err)
			}
			harness.tick()
			harness.finish("a1", model.Failed, "Exact", "case failed", "")
			if wf := harness.workflow(); wf.Status != model.WorkflowFailed || wf.State.Nodes["b1"].Status != model.NodePending {
				test.Fatal(wf)
			}
			alerts := harness.outbox("alert")
			if len(alerts) != 1 || !strings.Contains(string(alerts[0].Payload), "ROLE_ERROR") {
				test.Fatal("missing failure alert", alerts)
			}
			harness.write(func(transaction *store.Tx) error {
				_, err := transaction.Exec("UPDATE agents SET enabled=1 WHERE role_id='worker-2'")
				return err
			})
			for _, step := range []string{"b1", "b2"} {
				harness.tick()
				if wf := harness.workflow(); wf.Status != model.WorkflowFailed || wf.State.Nodes[step].Status != model.NodeRunning {
					test.Fatal("independent branch stalled", wf)
				}
				harness.finish(step, model.Succeeded, "Exact", "", "case complete")
			}
			harness.tick()
			wf := harness.workflow()
			if wf.Status != model.WorkflowFailed || wf.State.Nodes["a1"].Status != model.NodeFailed || wf.State.Nodes["a1"].Attempts != 1 ||
				wf.State.Nodes["a2"].Status != model.NodePending || wf.State.Nodes["a3"].Status != model.NodePending ||
				wf.State.Nodes["b1"].Status != model.NodeDone || wf.State.Nodes["b2"].Status != model.NodeDone {
				test.Fatal(wf)
			}
			if wf.State.CheckpointTurnID != "" || len(harness.outbox("reply")) != 0 || len(harness.outbox("alert")) != 1 {
				test.Fatal("failed workflow completed or repeated its alert", wf)
			}
		})
	}
}

func TestWorkflowFailureExhaustionRefusalAndUnknownInterruption(t *testing.T) {
	for _, test := range []struct {
		name     string
		phase    model.Phase
		reason   string
		evidence string
		status   model.WorkflowNodeStatus
		attempts int
	}{
		{"refusal", model.Failed, "claude_safeguard_refusal", "Unknown", model.NodeFailed, 1},
		{"ordinary", model.Failed, "cli_exit", "Unknown", model.NodePending, 1},
		{"crash", model.Interrupted, "node_crashed", "Unknown", model.NodeFailed, 0},
		{"cancel", model.Interrupted, "cancelled", "Exact", model.NodeFailed, 0},
		{"cancel-unknown", model.Interrupted, "cancelled", "Unknown", model.NodeFailed, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec, _ := workflow.Template("quick-fix")
			harness := newWorkflowHarness(t, spec)
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("execute", test.phase, test.evidence, test.reason, "")
			state := harness.workflow().State.Nodes["execute"]
			if state.Status != test.status || state.Attempts != test.attempts || state.ActiveTurnID != "" {
				t.Fatal(state)
			}
			if strings.HasPrefix(test.name, "cancel") {
				if alerts := harness.outbox("alert"); len(alerts) != 0 {
					t.Fatal("ordinary cancellation emitted a crash alert", alerts)
				}
				if err := harness.command("retry", "execute"); err != nil {
					t.Fatal("ordinary cancellation incorrectly requires /new", err)
				}
			}
			if test.name == "crash" {
				if err := harness.command("retry", "execute"); err == nil || !strings.Contains(err.Error(), "/new") {
					t.Fatal("unknown epoch not blocked", err)
				}
				harness.write(func(transaction *store.Tx) error {
					var jobs []job
					return harness.control.control(transaction, model.InboxEvent{RoomID: "room", MessageID: "new", Body: "/new"}, &jobs)
				})
				if err := harness.command("retry", "execute"); err != nil {
					t.Fatal(err)
				}
				if harness.workflow().State.Nodes["execute"].ExtraRetries != 1 {
					t.Fatal("extra retry missing")
				}
			}
			if test.name == "ordinary" {
				harness.tick()
				harness.finish("execute", model.Failed, "Unknown", "again", "")
				if harness.workflow().Status != model.WorkflowFailed || len(harness.outbox("alert")) != 2 {
					t.Fatal(harness.workflow())
				}
				if !strings.Contains(string(harness.outbox("alert")[1].Payload), "已耗尽重试") {
					t.Fatal("disposition")
				}
			}
		})
	}
}

func TestWorkflowBounceInvalidBusyExhaustedAndSkipped(t *testing.T) {
	for _, scenario := range []string{"valid", "invalid", "busy", "exhausted"} {
		t.Run(scenario, func(t *testing.T) {
			spec, _ := workflow.Template("dev-ship")
			spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: "branch", Role: "worker-2", DependsOn: []string{"implement"}})
			harness := newWorkflowHarness(t, spec)
			if err := harness.command("activate", "design"); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("implement", model.Succeeded, "Unknown", "", "code")
			if scenario != "busy" {
				harness.write(func(transaction *store.Tx) error {
					wf, err := transaction.Workflow("room")
					if err != nil {
						return err
					}
					wf.State.Nodes["branch"].Status = model.NodeSkipped
					if scenario == "exhausted" {
						wf.State.Nodes["verify"].Bounces = 3
					}
					return transaction.PutWorkflow(wf)
				})
			}
			harness.tick()
			target := "implement"
			if scenario == "invalid" {
				target = "verify"
			}
			harness.finish("verify", model.Succeeded, "Unknown", "", "NODE_RETRY: "+target+" fix tests\nreview")
			wf := harness.workflow()
			if scenario == "valid" {
				if wf.State.Nodes["implement"].Status != model.NodePending || wf.State.Nodes["verify"].Status != model.NodePending ||
					wf.State.Nodes["branch"].Status != model.NodeSkipped || wf.State.Nodes["verify"].Bounces != 1 ||
					wf.State.Nodes["implement"].RetryFeedback != "fix tests" || wf.State.Nodes["implement"].Attempts != 0 ||
					wf.State.Nodes["implement"].TotalAttempts != 1 {
					t.Fatal(wf)
				}
				harness.tick()
				if harness.workflow().State.Nodes["implement"].Status != model.NodeRunning {
					t.Fatal("bounce not scheduled")
				}
			} else {
				if wf.State.Nodes["verify"].Status != model.NodeWaitingGate || wf.State.Nodes["verify"].ActiveTurnID != "" {
					t.Fatal("settlement stranded node running", wf)
				}
				if scenario == "exhausted" {
					if wf.State.Nodes["implement"].Status != model.NodeDone || len(harness.outbox("alert")) != 0 || len(harness.outbox("reply")) != 1 {
						t.Fatal(wf)
					}
				} else {
					notices := harness.outbox("status_card")
					if len(notices) != 1 || !strings.Contains(string(notices[0].Payload), "/approve") || !strings.Contains(string(notices[0].Payload), "/retry") {
						t.Fatal(notices)
					}
				}
			}
		})
	}
}

func TestWorkflowConsistencyRepairFencingAndLocalTerminalPaths(t *testing.T) {
	for _, scenario := range []string{"empty", "missing", "terminal", "pause", "new", "close", "superseded", "stale"} {
		t.Run(scenario, func(t *testing.T) {
			spec, _ := workflow.Template("quick-fix")
			harness := newWorkflowHarness(t, spec)
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.write(func(transaction *store.Tx) error {
				var jobs []job
				if err := harness.control.reconcileWorkflows(transaction, &jobs); err != nil {
					return err
				}
				wf, err := transaction.Workflow("room")
				if err != nil {
					return err
				}
				state := wf.State.Nodes["execute"]
				turn, err := transaction.Turn(state.ActiveTurnID)
				if err != nil {
					return err
				}
				switch scenario {
				case "empty":
					if _, err := transaction.Exec("DELETE FROM turns WHERE turn_id=?", turn.TurnID); err != nil {
						return err
					}
					state.ActiveTurnID = ""
					return transaction.PutWorkflow(wf)
				case "missing":
					_, err := transaction.Exec("DELETE FROM turns WHERE turn_id=?", turn.TurnID)
					return err
				case "terminal":
					turn.Phase = model.Succeeded
					turn.Result = &model.Result{Phase: model.Succeeded, InputEvidence: "Unknown", Reply: "recovered"}
					return transaction.PutTurn(turn)
				case "pause", "new", "close":
					return harness.control.control(transaction, model.InboxEvent{RoomID: "room", MessageID: scenario, Body: "/" + scenario}, &jobs)
				case "superseded":
					_, err := transaction.Exec("UPDATE agents SET session_epoch=1")
					return err
				case "stale":
					agent, err := transaction.Agent("room", "coordinator")
					if err != nil {
						return err
					}
					turn.Phase, turn.Request = model.Running, &model.Start{Agent: agent}
					if err := transaction.PutTurn(turn); err != nil {
						return err
					}
					if _, err := transaction.Exec("UPDATE agents SET session_epoch=1"); err != nil {
						return err
					}
					return harness.control.result(transaction, "mac", model.Result{TurnID: turn.TurnID, Phase: model.Succeeded, InputEvidence: "Unknown"})
				}
				return nil
			})
			if scenario == "pause" || scenario == "close" || scenario == "new" || scenario == "stale" {
				state := harness.workflow().State.Nodes["execute"]
				if state.Status != model.NodePending || state.Attempts != 0 {
					t.Fatal(state)
				}
			}
			harness.tick()
			state := harness.workflow().State.Nodes["execute"]
			switch scenario {
			case "missing":
				if state.Status != model.NodeFailed {
					t.Fatal(state)
				}
			case "terminal":
				if state.Status != model.NodeWaitingGate || state.Attempts != 1 {
					t.Fatal(state)
				}
			case "superseded":
				if state.Status != model.NodePending || state.Attempts != 0 {
					t.Fatal(state)
				}
			}
			before, _ := json.Marshal(harness.workflow().State)
			harness.write(func(transaction *store.Tx) error {
				return harness.control.settleWorkflowTurn(transaction, model.Turn{TurnID: "old-turn", RoomID: "room", WorkflowNodeID: "execute", Phase: model.Failed})
			})
			after, _ := json.Marshal(harness.workflow().State)
			if string(before) != string(after) {
				t.Fatal("stale turn mutated state")
			}
		})
	}
}

func TestWorkflowWaitingRoleControlsAndAdhocIsolation(t *testing.T) {
	spec, _ := workflow.Template("dev-ship")
	harness := newWorkflowHarness(t, spec)
	if err := harness.command("activate", "design"); err != nil {
		t.Fatal(err)
	}
	harness.write(func(transaction *store.Tx) error {
		_, err := transaction.Exec("UPDATE agents SET enabled=0 WHERE role_id='worker-coder'")
		return err
	})
	harness.tick()
	harness.tick()
	var events int
	if err := harness.database.ReadDB.QueryRow("SELECT COUNT(*) FROM events WHERE kind='WorkflowWaitingRole'").Scan(&events); err != nil || events != 1 {
		t.Fatal(events, err)
	}
	harness.write(func(transaction *store.Tx) error {
		_, err := transaction.Exec("UPDATE agents SET enabled=1")
		return err
	})
	harness.tick()
	for _, action := range []string{"retry", "skip"} {
		if err := harness.command(action, "design"); err == nil {
			t.Fatal("busy descendants accepted", action)
		}
	}
	harness.write(func(transaction *store.Tx) error {
		_, err := transaction.InsertInbox(model.InboxEvent{MessageID: "human", RoomID: "room", Source: "human", TargetRole: "coordinator", SenderOpenID: "owner", Body: "question"})
		return err
	})
	harness.tick()
	harness.write(func(transaction *store.Tx) error {
		turns, err := transaction.Turns("WHERE workflow_node_id='' AND trigger='human'")
		if err != nil {
			return err
		}
		if len(turns) != 1 || turns[0].Request == nil || !strings.Contains(turns[0].Request.Prompt, "[WORKFLOW_STATE]") ||
			!strings.Contains(turns[0].Request.Prompt, "status=active") || !strings.Contains(turns[0].Request.Prompt, "done=1/3") {
			t.Fatal(turns)
		}
		turn := turns[0]
		return harness.control.result(transaction, "mac", model.Result{TurnID: turn.TurnID, Phase: model.Succeeded, InputEvidence: "Unknown",
			Reply: "TASK_STATE: NEED_INPUT\nNODE_RETRY: implement ignored\nanswer"})
	})
	room, _ := harness.database.Room(context.Background(), "room")
	if room.Status != "active" || len(harness.outbox("status_card")) != 1 {
		t.Fatal(room)
	}
	harness.finish("implement", model.Succeeded, "Unknown", "", "done")
	if err := harness.command("skip", "verify"); err != nil {
		t.Fatal(err)
	}
	if harness.workflow().Status != model.WorkflowDone {
		t.Fatal(harness.workflow())
	}
	completions := 0
	for _, card := range harness.outbox("reply") {
		if strings.Contains(string(card.Meta), `"solve_on_ack":true`) {
			completions++
		}
	}
	if completions != 1 {
		t.Fatal("skipping the terminal step must still emit a completion card", completions)
	}
}

func TestReplyMetadataStripsAllDirectives(t *testing.T) {
	meta, body := ParseReplyMeta("CARD_TITLE: " + strings.Repeat("字", 25) + "\nTASK_STATE: NEED_INPUT\nNODE_RETRY: implement fix tests\nNEXT_TARGET: @worker-1\nvisible")
	if body != "visible" || meta.State != "NEED_INPUT" || len([]rune(meta.CardTitle)) != 24 || meta.RetryNode != "implement" || meta.RetryReason != "fix tests" || !meta.HasNextTarget {
		t.Fatal(meta, body)
	}
	state, clean := ReplyState("TASK_STATE: ACTIVE\ntext")
	if state != "ACTIVE" || clean != "text" {
		t.Fatal(state, clean)
	}
}

func TestWorkflowMilestoneDoneNeedInputAndSafetyFuse(t *testing.T) {
	spec := model.WorkflowSpec{Nodes: []model.WorkflowNode{
		{ID: "first", Role: "coordinator"},
		{ID: "last", Role: "worker-coder", DependsOn: []string{"first"}},
	}}
	for _, scenario := range []string{"complete", "need_input", "budget"} {
		t.Run(scenario, func(t *testing.T) {
			harness := newWorkflowHarness(t, spec)
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			if scenario == "budget" {
				harness.write(func(transaction *store.Tx) error {
					wf, err := transaction.Workflow("room")
					if err != nil {
						return err
					}
					for index := range workflowSafetyBudget(len(wf.Spec.Nodes)) {
						if err := transaction.PutTurn(model.Turn{TurnID: fmt.Sprint(index), RoomID: "room", RoleID: "worker-coder",
							Trigger: "dispatch", Phase: model.Succeeded, CauseID: wf.State.CauseID}); err != nil {
							return err
						}
					}
					return nil
				})
				harness.tick()
				if harness.workflow().Status != model.WorkflowFailed || len(harness.outbox("alert")) != 1 {
					t.Fatal("silent safety freeze")
				}
				return
			}
			harness.tick()
			harness.finish("first", model.Succeeded, "Unknown", "", "milestone")
			if !strings.Contains(string(harness.outbox("reply")[0].Meta), `"card_kind":"milestone"`) {
				t.Fatal("missing milestone")
			}
			harness.tick()
			reply := "complete"
			if scenario == "need_input" {
				reply = "TASK_STATE: NEED_INPUT\nquestion"
			}
			harness.finish("last", model.Succeeded, "Unknown", "", reply)
			wf := harness.workflow()
			metadata := string(harness.outbox("reply")[1].Meta)
			state, _ := harness.database.Meta(context.Background(), "room_state:room")
			if scenario == "need_input" {
				if wf.Status != model.WorkflowWaitingGate || !strings.Contains(metadata, `"card_kind":"gate"`) || state == "DONE_PAUSED" {
					t.Fatal(wf, metadata, state)
				}
			} else if wf.Status != model.WorkflowDone || !strings.Contains(metadata, `"card_kind":"done"`) || state != "DONE_PAUSED" {
				t.Fatal(wf, metadata, state)
			}
		})
	}
}

func TestWorkflowQueuedHumanMergeAndPauseResume(t *testing.T) {
	spec, _ := workflow.Template("quick-fix")
	harness := newWorkflowHarness(t, spec)
	if err := harness.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	harness.write(func(transaction *store.Tx) error {
		var jobs []job
		if err := harness.control.reconcileWorkflows(transaction, &jobs); err != nil {
			return err
		}
		for _, id := range []string{"one", "two"} {
			if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: id, RoomID: "room", Source: "human", TargetRole: "coordinator", SenderOpenID: "owner", Body: id}); err != nil {
				return err
			}
		}
		if err := harness.control.mergeInputs(transaction, &jobs); err != nil {
			return err
		}
		turns, err := transaction.Turns("WHERE phase='Queued'")
		if err != nil {
			return err
		}
		if len(turns) != 2 || turns[0].WorkflowNodeID != "execute" || len(turns[0].InputIDs) != 0 || len(turns[1].InputIDs) != 2 {
			t.Fatal(turns)
		}
		return harness.control.control(transaction, model.InboxEvent{MessageID: "pause", RoomID: "room", Body: "/pause"}, &jobs)
	})
	harness.tick()
	if harness.workflow().State.Nodes["execute"].Status != model.NodePending {
		t.Fatal(harness.workflow())
	}
	harness.write(func(transaction *store.Tx) error {
		var jobs []job
		return harness.control.control(transaction, model.InboxEvent{MessageID: "resume", RoomID: "room", Body: "/resume"}, &jobs)
	})
	harness.tick()
	if harness.workflow().State.Nodes["execute"].Status != model.NodeRunning || harness.workflow().State.Nodes["execute"].Attempts != 0 {
		t.Fatal(harness.workflow())
	}
}

func TestWorkflowStaleFailureStillEmitsOneCommonAlert(t *testing.T) {
	spec, _ := workflow.Template("quick-fix")
	harness := newWorkflowHarness(t, spec)
	if err := harness.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	harness.tick()
	harness.write(func(transaction *store.Tx) error {
		wf, err := transaction.Workflow("room")
		if err != nil {
			return err
		}
		oldID := wf.State.Nodes["execute"].ActiveTurnID
		wf.State.Nodes["execute"].ActiveTurnID = "replacement"
		if err := transaction.PutWorkflow(wf); err != nil {
			return err
		}
		return harness.control.result(transaction, "mac", model.Result{
			TurnID: oldID, Phase: model.Failed, InputEvidence: "Unknown", Reason: "late failure"})
	})
	state := harness.workflow().State.Nodes["execute"]
	if state.ActiveTurnID != "replacement" || state.Status != model.NodeRunning || state.Attempts != 0 || len(harness.outbox("alert")) != 1 {
		t.Fatal("stale failure changed workflow state or lost its role alert", state)
	}
}
