package reconciler

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

func TestDevShipFinalGateAcceptanceCompletesWorkflow(t *testing.T) {
	for _, source := range []string{"reaction", "solved", "approve"} {
		t.Run(source, func(t *testing.T) {
			spec, _ := workflow.Template("dev-ship")
			harness := newWorkflowHarness(t, spec)
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("design", model.Succeeded, "Exact", "", "design ready")
			if err := harness.command("approve", "design"); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("implement", model.Succeeded, "Exact", "", "implementation ready")
			harness.tick()
			harness.finish("verify", model.Succeeded, "Exact", "", "verification complete")
			if wf := harness.workflow(); wf.Status != model.WorkflowWaitingGate || wf.State.Nodes["verify"].Status != model.NodeWaitingGate {
				t.Fatal(wf)
			}
			harness.write(func(transaction *store.Tx) error {
				state, err := transaction.SolveState("room")
				if err != nil {
					return err
				}
				_, err = transaction.BindSolveMessage("room", state.OutboxID, "completion")
				return err
			})
			if err := harness.control.AcceptSolved(context.Background(), "room", "stale", "reaction"); err != nil {
				t.Fatal(err)
			}
			if harness.workflow().State.Nodes["verify"].Status != model.NodeWaitingGate {
				t.Fatal("stale reaction completed the terminal gate")
			}
			if source == "reaction" {
				if err := harness.control.AcceptSolved(context.Background(), "room", "completion", source); err != nil {
					t.Fatal(err)
				}
			} else {
				harness.write(func(transaction *store.Tx) error {
					if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: source, RoomID: "room",
						SenderOpenID: "owner", Source: "human", Body: "/" + source}); err != nil {
						return err
					}
					var jobs []job
					return harness.control.controls(transaction, &jobs)
				})
			}
			if wf := harness.workflow(); wf.Status != model.WorkflowDone || wf.State.Nodes["verify"].Status != model.NodeDone {
				t.Fatal("human acceptance did not complete the terminal gate", wf)
			}
			if state, err := harness.database.Meta(context.Background(), "room_state:room"); err != nil || state != "SOLVED" {
				t.Fatal(state, err)
			}
			completions := 0
			for _, card := range harness.outbox("reply") {
				if strings.Contains(string(card.Meta), `"solve_on_ack":true`) {
					completions++
				}
			}
			if completions != 1 {
				t.Fatal("acceptance duplicated the green completion card", completions)
			}
			harness.write(func(transaction *store.Tx) error {
				state, err := transaction.SolveState("room")
				if err != nil || !state.Solved || state.MessageID != "completion" {
					t.Fatal(state, err)
				}
				return err
			})
		})
	}
}

func TestAcceptanceRejectsIncompleteWorkflowAndCheckpoint(t *testing.T) {
	for _, scenario := range []string{"multiple-incomplete", "not-waiting", "checkpoint", "no-completion"} {
		t.Run(scenario, func(t *testing.T) {
			spec := model.WorkflowSpec{Checkpoint: scenario == "checkpoint", Nodes: []model.WorkflowNode{
				{ID: "first", Role: "coordinator"}, {ID: "last", Role: "worker-coder", HumanGate: true},
			}}
			harness := newWorkflowHarness(t, spec)
			harness.write(func(transaction *store.Tx) error {
				wf, err := transaction.Workflow("room")
				if err != nil {
					return err
				}
				wf.State.Activated = true
				wf.State.Nodes["first"].Status = model.NodeDone
				wf.State.Nodes["last"].Status = model.NodeWaitingGate
				switch scenario {
				case "multiple-incomplete":
					wf.State.Nodes["first"].Status = model.NodePending
				case "not-waiting":
					wf.State.Nodes["last"].Status = model.NodeFailed
				}
				if err := transaction.PutWorkflow(wf); err != nil {
					return err
				}
				if scenario == "no-completion" {
					return nil
				}
				return transaction.PutSolveState("room", store.SolveState{OutboxID: "done", MessageID: "completion"})
			})
			if err := harness.control.AcceptSolved(context.Background(), "room", "", "chat"); err == nil {
				t.Fatal("accepted an ineligible workflow")
			}
			if harness.workflow().State.Nodes["last"].Status == model.NodeDone {
				t.Fatal("failed acceptance mutated the gate")
			}
		})
	}
}

func TestCompletionRequiresHumanAcceptance(t *testing.T) {
	for _, via := range []string{"chat", "reaction", "approve"} {
		t.Run(via, func(t *testing.T) {
			harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "finish", Role: "coordinator", HumanGate: via == "approve"}}})
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("finish", model.Succeeded, "Exact", "", "TASK_STATE: DONE_PAUSED\nready")
			if state, _ := harness.database.Meta(context.Background(), "room_state:room"); state == "SOLVED" {
				t.Fatal("automatic acceptance")
			}
			var completion store.SolveState
			harness.write(func(transaction *store.Tx) error {
				var err error
				completion, err = transaction.SolveState("room")
				if err != nil || completion.OutboxID == "" || completion.Solved || completion.DoneAt == 0 {
					t.Fatal(completion, err)
				}
				_, err = transaction.BindSolveMessage("room", completion.OutboxID, "completion")
				return err
			})
			switch via {
			case "approve":
				if err := harness.command("approve", "finish"); err != nil {
					t.Fatal(err)
				}
			case "reaction":
				if err := harness.control.AcceptSolved(context.Background(), "room", "stale", "reaction"); err != nil {
					t.Fatal(err)
				}
				if state, _ := harness.database.Meta(context.Background(), "room_state:room"); state == "SOLVED" {
					t.Fatal("stale reaction accepted")
				}
				if err := harness.control.AcceptSolved(context.Background(), "room", "completion", "reaction"); err != nil {
					t.Fatal(err)
				}
			case "chat":
				harness.write(func(transaction *store.Tx) error {
					if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: "solved", RoomID: "room", Source: "human", Body: "/solved", CreatedAt: completion.DoneAt + 1}); err != nil {
						return err
					}
					var jobs []job
					return harness.control.controls(transaction, &jobs)
				})
			}
			if state, _ := harness.database.Meta(context.Background(), "room_state:room"); state != "SOLVED" {
				t.Fatal(state)
			}
			receipts := len(harness.outbox("status_card"))
			if err := harness.control.AcceptSolved(context.Background(), "room", "", "chat"); err != nil || len(harness.outbox("status_card")) != receipts {
				t.Fatal("acceptance is not idempotent", err)
			}
			for index, body := range []string{"/status", "/workflow", "/help", "/approve finish", "/solved"} {
				harness.write(func(transaction *store.Tx) error {
					_, err := transaction.InsertInbox(model.InboxEvent{MessageID: body, RoomID: "room", Source: "human", Body: body, CreatedAt: completion.DoneAt + int64(index) + 1})
					return err
				})
			}
			if state, _ := harness.database.Meta(context.Background(), "room_state:room"); state != "SOLVED" {
				t.Fatal("read-only command invalidated completion")
			}
			harness.write(func(transaction *store.Tx) error {
				if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: "new-work", RoomID: "room", Source: "human", Body: "next task", CreatedAt: completion.DoneAt + 100}); err != nil {
					return err
				}
				state, err := transaction.SolveState("room")
				if err != nil || state.Solved || state.MessageID != "" || state.OutboxID != "" {
					t.Fatal(state, err)
				}
				bound, err := transaction.BindSolveMessage("room", completion.OutboxID, "delayed")
				if bound {
					t.Fatal("late send revived invalidated completion")
				}
				return err
			})
			if state, _ := harness.database.Meta(context.Background(), "room_state:room"); state != "ACTIVE" {
				t.Fatal(state)
			}
		})
	}
}

func TestReviewerBounceBudgetsAreIndependent(t *testing.T) {
	spec := model.WorkflowSpec{Nodes: []model.WorkflowNode{
		{ID: "build1", Role: "worker-1"}, {ID: "build2", Role: "worker-2"},
		{ID: "review1", Role: "worker-reviewer", DependsOn: []string{"build1"}, MaxRetries: 1},
		{ID: "review2", Role: "worker-auditor", DependsOn: []string{"build2"}, MaxRetries: 1},
	}}
	harness := newWorkflowHarness(t, spec)
	harness.write(func(transaction *store.Tx) error {
		for _, role := range []string{"worker-reviewer", "worker-auditor"} {
			if err := transaction.PutAgent(model.Agent{RoomID: "room", RoleID: role, RoleType: "worker", Runner: "codex", Node: "mac", Workdir: "/isolated/" + role, Enabled: true}); err != nil {
				return err
			}
		}
		return nil
	})
	if err := harness.command("activate", ""); err != nil {
		t.Fatal(err)
	}
	for round := 1; round <= 4; round++ {
		harness.tick()
		harness.finish("build1", model.Succeeded, "Unknown", "", "built")
		harness.finish("build2", model.Succeeded, "Unknown", "", "built")
		harness.tick()
		if round == 1 {
			harness.finish("review1", model.Failed, "Unknown", "cli_error", "")
			harness.tick()
			if harness.workflow().State.Nodes["review1"].Bounces != 0 {
				t.Fatal("CLI retry consumed bounce budget")
			}
		}
		harness.finish("review1", model.Succeeded, "Unknown", "", "NODE_RETRY: build1 improve\nreview")
		harness.finish("review2", model.Succeeded, "Unknown", "", "NODE_RETRY: build2 improve\nreview")
		wf := harness.workflow()
		for _, step := range []string{"review1", "review2"} {
			if wf.State.Nodes[step].Bounces != min(round, 3) {
				t.Fatal("per-reviewer budget reset or shared", wf.State.Nodes[step])
			}
			if round == 4 && wf.State.Nodes[step].Status != model.NodeWaitingGate {
				t.Fatal(wf.State.Nodes[step])
			}
		}
		if round == 4 {
			for _, step := range []string{"build1", "build2"} {
				if wf.State.Nodes[step].Status != model.NodeDone {
					t.Fatal("ancestor failed at bounce cap")
				}
			}
			cards := harness.outbox("reply")
			if len(cards) != 2 || !strings.Contains(string(cards[0].Meta), `"card_kind":"gate"`) || !strings.Contains(string(cards[0].Payload), "上限 3 轮") {
				t.Fatal(cards)
			}
		}
	}
}

func TestLegacyDoneNoticeTracksCompletionWithoutSolving(t *testing.T) {
	harness := newWorkflowHarness(t, workerSpec())
	harness.write(func(transaction *store.Tx) error {
		if err := notice(transaction, "room", "legacy", "reply", "reply", "TASK_STATE: DONE_PAUSED\nready"); err != nil {
			return err
		}
		state, err := transaction.SolveState("room")
		if err != nil || state.OutboxID == "" || state.Solved || state.DoneAt > time.Now().UnixMilli() {
			t.Fatal(state, err)
		}
		return notice(transaction, "room", "legacy", "reply", "reply", "TASK_STATE: DONE_PAUSED\nready")
	})
	if len(harness.outbox("reply")) != 1 {
		t.Fatal("duplicate completion")
	}
}
