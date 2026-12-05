package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

// Workers used to dispatch duplicate reports before Hub delivered their terminal result.
func TestWorkerManualDispatchRejectedWithoutLosingTerminalCallback(t *testing.T) {
	for _, phase := range []model.Phase{model.Succeeded, model.Failed, model.Interrupted} {
		t.Run(string(phase), func(t *testing.T) {
			test := setup(t, 20)
			peer := test.peer(t, model.NodeHello{})
			test.dispatch(t, "worker-turn", "worker-one", "cause")
			start := nextStart(t, peer)
			for _, role := range []string{"coordinator", "worker-two"} {
				err := test.reconciler.Dispatch(test.ctx, model.Turn{TurnID: "manual-" + role, RoomID: "room",
					RoleID: role, ParentTurnID: start.TurnID, CauseID: "manual", Trigger: "dispatch", Prompt: "duplicate"})
				if err == nil || err.Error() != "workers cannot call dispatch; finish your turn and Hub will automatically deliver [WORKER_RESULT] to coordinator" {
					t.Fatalf("worker dispatch to %s: %v", role, err)
				}
			}
			for range 2 {
				test.finish(t, start, phase, "Exact", nil)
			}
			callback := nextStart(t, peer)
			if callback.Agent.RoleID != "coordinator" || !strings.Contains(callback.Prompt, "[WORKER_RESULT] role=worker-one phase="+string(phase)) {
				t.Fatal(callback)
			}
			children, err := test.database.Turns(test.ctx, "WHERE parent_turn_id=?", start.TurnID)
			if err != nil || len(children) != 1 || children[0].Trigger != "dispatch_result" || children[0].CauseID != "cause" {
				t.Fatal("manual dispatch or repeated settlement duplicated callback", children, err)
			}
		})
	}
}

func TestDispatchGuardPreservesExternalCoordinatorAndIdempotentCalls(t *testing.T) {
	test := setup(t, 20)
	test.dispatch(t, "external", "worker-one", "external-cause")
	test.dispatch(t, "parent", "coordinator", "coordinator-cause")
	child := model.Turn{TurnID: "child", RoomID: "room", RoleID: "worker-two", ParentTurnID: "parent",
		CauseID: "replaced", Trigger: "dispatch", Prompt: "work"}
	for range 2 {
		if err := test.reconciler.Dispatch(test.ctx, child); err != nil {
			t.Fatal(err)
		}
	}
	turns := test.turns(t)
	if len(turns) != 3 || turns[0].ParentTurnID != "" || turns[0].CauseID != "external-cause" ||
		turns[2].ParentTurnID != "parent" || turns[2].CauseID != "coordinator-cause" {
		t.Fatal(turns)
	}
}

// Even invalid presentation metadata must never leak into the visible body.
func TestParseReplyMetaStripsFeishuPost(t *testing.T) {
	for _, value := range []string{"SKIP", "skip", "sKiP", "POST", "invalid", "", "SKIP extra"} {
		t.Run(value, func(t *testing.T) {
			meta, body := ParseReplyMeta("FEISHU_POST: " + value + "\nTASK_STATE: ACTIVE\nCARD_TITLE: Update\nvisible")
			if body != "visible" || meta.State != "ACTIVE" || meta.CardTitle != "Update" ||
				meta.SkipFeishu != strings.EqualFold(value, "SKIP") {
				t.Fatal(meta, body)
			}
			_, body = ParseReplyMeta("visible\n  FEISHU_POST: " + value + "  ")
			if body != "visible" {
				t.Fatal(body)
			}
		})
	}
	for _, reply := range []string{"visible", "FEISHU_POST: SKIP\nFEISHU_POST:\nvisible", "FEISHU_POST: SKIP\nFEISHU_POST: invalid\nvisible"} {
		meta, body := ParseReplyMeta(reply)
		if meta.SkipFeishu || body != "visible" {
			t.Fatal("missing or invalid directive suppressed reply", meta, body)
		}
	}
}

// Lowercase configuration examples used to be swallowed as engine directives.
func TestReplyDirectiveKeysRequireUppercase(t *testing.T) {
	for _, line := range []string{"card_title: visible", "task_state: NEED_INPUT", "feishu_post: SEND",
		"card_kind: milestone", "node_retry: step reason", "next_target: @worker-one", "Next_Target: @worker-one"} {
		meta, body := ParseReplyMeta(line)
		if !reflect.DeepEqual(meta, ReplyMeta{}) || body != line {
			t.Fatal("ordinary text swallowed", line, meta, body)
		}
		if body, targets := nextTargets(line); body != line || len(targets) != 0 {
			t.Fatal("ordinary text dispatched", line, body, targets)
		}
	}
	meta, body := ParseReplyMeta("CARD_TITLE: Visible\nTASK_STATE: ACTIVE\nFEISHU_POST: sEnD\nCARD_KIND: MiLeStOnE\nNODE_RETRY: step why\nNEXT_TARGET: @worker-one\ntext")
	if body != "text" || meta.CardTitle != "Visible" || meta.State != "ACTIVE" || !meta.SendFeishu ||
		meta.CardKind != "milestone" || meta.RetryNode != "step" || len(meta.NextTargets) != 1 {
		t.Fatal(meta, body)
	}
}

// SKIP must remove the reply row, not just its body, while preserving all side effects.
func TestFeishuPostSkipPresentationOnly(t *testing.T) {
	for _, scenario := range []struct {
		name, trigger, directives, body string
		input                           bool
		skip                            bool
		children                        int
		state                           string
		warning                         bool
	}{
		{name: "callback-empty", trigger: "dispatch_result", skip: true},
		{name: "callback-body", trigger: "dispatch_result", body: "internal update", skip: true},
		{name: "timer-empty", trigger: "timer", skip: true},
		{name: "timer-body", trigger: "timer", body: "internal update", skip: true},
		{name: "legacy-dispatch", trigger: "dispatch", skip: true},
		{name: "callback-handoff-empty", trigger: "dispatch_result", directives: "TASK_STATE: ACTIVE\nNEXT_TARGET: @worker-one", skip: true, children: 1, state: "ACTIVE"},
		{name: "timer-handoff-empty", trigger: "timer", directives: "TASK_STATE: ACTIVE\nNEXT_TARGET: @worker-one", skip: true, children: 1, state: "ACTIVE"},
		{name: "callback-handoff-body", trigger: "dispatch_result", directives: "TASK_STATE: ACTIVE\nNEXT_TARGET: @worker-one", body: "next step", skip: true, children: 1, state: "ACTIVE"},
		{name: "human", trigger: "human"},
		{name: "callback-with-input", trigger: "dispatch_result", input: true},
		{name: "timer-with-input", trigger: "timer", input: true},
		{name: "need-input", trigger: "dispatch_result", directives: "TASK_STATE: NEED_INPUT", state: "NEED_INPUT"},
		{name: "done-paused", trigger: "timer", directives: "TASK_STATE: DONE_PAUSED", state: "DONE_PAUSED"},
		{name: "missing-target", trigger: "dispatch_result", directives: "NEXT_TARGET: @worker-missing", warning: true},
		{name: "coordinator-target", trigger: "timer", directives: "NEXT_TARGET: @coordinator", warning: true},
		{name: "disabled-target", trigger: "dispatch_result", directives: "NEXT_TARGET: @worker-review", warning: true},
		{name: "mixed-targets", trigger: "timer", directives: "NEXT_TARGET: @worker-one @worker-missing", children: 1, warning: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			test := setup(t, 20)
			previousSolve := store.SolveState{OutboxID: "previous-completion", MessageID: "previous-message", Solved: true, DoneAt: 1}
			if err := test.database.Write(test.ctx, func(tx *store.Tx) error {
				if _, err := tx.Exec("UPDATE rooms SET kind='concierge' WHERE room_id='room'"); err != nil {
					return err
				}
				agent, err := tx.Agent("room", "coordinator")
				if err != nil {
					return err
				}
				if _, err := tx.Exec("UPDATE agents SET enabled=0 WHERE role_id='worker-review'"); err != nil {
					return err
				}
				turn := model.Turn{TurnID: "reply-turn", RoomID: "room", RoleID: "coordinator", Phase: model.Running,
					Trigger: scenario.trigger, CauseID: "cause", Request: &model.Start{Agent: agent}}
				if scenario.input {
					turn.InputIDs = []string{"human-input"}
					if _, err := tx.InsertInbox(model.InboxEvent{MessageID: "human-input", RoomID: "room", Source: "human", State: "pending"}); err != nil {
						return err
					}
				}
				if scenario.state == "ACTIVE" {
					if _, err := tx.Exec("UPDATE rooms SET status='paused' WHERE room_id='room'"); err != nil {
						return err
					}
					if err := tx.SetMeta("room_state:room", "NEED_INPUT"); err != nil {
						return err
					}
				}
				if err := tx.PutTurn(turn); err != nil {
					return err
				}
				if err := tx.PutSolveState("room", previousSolve); err != nil {
					return err
				}
				result := model.Result{TurnID: turn.TurnID, Phase: model.Succeeded, InputEvidence: "Exact",
					CommittedInputIDs: turn.InputIDs, Reply: "FEISHU_POST: SKIP\n" + scenario.directives + "\n" + scenario.body}
				for range 2 {
					if err := test.reconciler.result(tx, "mac", result); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			var replies, health, clears, events int
			for query, dest := range map[string]*int{
				"SELECT COUNT(*) FROM outbox WHERE kind='reply'":                                     &replies,
				"SELECT COALESCE(SUM(turns),0) FROM model_health":                                    &health,
				"SELECT COUNT(*) FROM outbox WHERE kind='reaction' AND payload_json LIKE '%remove%'": &clears,
				"SELECT COUNT(*) FROM events WHERE turn_id='reply-turn' AND kind='TurnSucceeded'":    &events,
			} {
				if err := test.database.ReadDB.QueryRow(query).Scan(dest); err != nil {
					t.Fatal(err)
				}
			}
			wantReplies := 1
			if scenario.skip {
				wantReplies = 0
			}
			if replies != wantReplies || health != 1 || clears != 1 || events != 1 {
				t.Fatalf("replies=%d want=%d health=%d clears=%d events=%d", replies, wantReplies, health, clears, events)
			}
			turns, err := test.database.Turns(test.ctx, "WHERE turn_id='reply-turn'")
			if err != nil || len(turns) != 1 || turns[0].Phase != model.Succeeded || turns[0].Result == nil {
				t.Fatal("reply not settled", turns, err)
			}
			children, err := test.database.Turns(test.ctx, "WHERE parent_turn_id='reply-turn'")
			if err != nil || len(children) != scenario.children {
				t.Fatal("handoff not preserved", children, err)
			}
			for _, child := range children {
				if child.Prompt != scenario.body || child.Trigger != "dispatch" || child.CauseID != "cause" {
					t.Fatal("metadata leaked into child", child)
				}
			}
			state, err := test.database.Meta(test.ctx, "room_state:room")
			if err != nil || state != scenario.state {
				t.Fatal(state, err)
			}
			room, err := test.database.Room(test.ctx, "room")
			wantStatus := "active"
			if scenario.state == "NEED_INPUT" || scenario.state == "DONE_PAUSED" {
				wantStatus = "paused"
			}
			if err != nil || room.Status != wantStatus {
				t.Fatal(room, err)
			}
			if err := test.database.Write(test.ctx, func(tx *store.Tx) error {
				solve, err := tx.SolveState("room")
				if err != nil {
					return err
				}
				if scenario.state == "DONE_PAUSED" {
					if solve.OutboxID == "" || solve.OutboxID == previousSolve.OutboxID || solve.Solved {
						t.Fatal("missing new completion acknowledgement", solve)
					}
				} else if solve != previousSolve {
					t.Fatal("presentation directive changed solve state", solve)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if scenario.input {
				var state string
				if err := test.database.ReadDB.QueryRow("SELECT state FROM inbox_events WHERE message_id='human-input'").Scan(&state); err != nil || state != "committed" {
					t.Fatal("input not committed", state, err)
				}
			}
			if !scenario.skip {
				var payload, rawMeta string
				if err := test.database.ReadDB.QueryRow("SELECT payload_json,meta_json FROM outbox WHERE kind='reply'").Scan(&payload, &rawMeta); err != nil {
					t.Fatal(err)
				}
				var reply string
				if err := json.Unmarshal([]byte(payload), &reply); err != nil {
					t.Fatal(err)
				}
				_, body := ParseReplyMeta(reply)
				if body == "" || strings.Contains(body, "FEISHU_POST:") || scenario.warning && !strings.Contains(body, "未派发给") {
					t.Fatal("missing visible reply or warning", reply)
				}
				if got := strings.Contains(rawMeta, `"solve_on_ack":true`); got != (scenario.state == "DONE_PAUSED") {
					t.Fatal("completion acknowledgement changed", rawMeta)
				}
			}
		})
	}
}

func TestFeishuPostInvalidValuesStillPostForHumans(t *testing.T) {
	for _, directive := range []string{"", "FEISHU_POST:", "FEISHU_POST: invalid", "FEISHU_POST: POST"} {
		t.Run(directive, func(t *testing.T) {
			test := setup(t, 20)
			peer := test.peer(t, model.NodeHello{})
			test.ingest(t, "human", "request")
			start := nextStart(t, peer)
			result := model.Result{TurnID: start.TurnID, Phase: model.Succeeded, InputEvidence: "Exact", Reply: directive}
			if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, start.TurnID, 0, result)); err != nil {
				t.Fatal(err)
			}
			var raw string
			if err := test.database.ReadDB.QueryRow("SELECT payload_json FROM outbox WHERE kind='reply'").Scan(&raw); err != nil {
				t.Fatal("invalid directive suppressed card", err)
			}
			var reply string
			if err := json.Unmarshal([]byte(raw), &reply); err != nil {
				t.Fatal(err)
			}
			_, body := ParseReplyMeta(reply)
			if body != "已收到。" {
				t.Fatal("missing empty-body fallback", reply)
			}
		})
	}
}

func TestFeishuPostSkipKeepsVoiceReplyAndErrorAlerts(t *testing.T) {
	for _, phase := range []model.Phase{model.Succeeded, model.Failed} {
		t.Run(string(phase), func(t *testing.T) {
			test := setup(t, 20)
			peer := test.peer(t, model.NodeHello{})
			if err := test.reconciler.Ingest(test.ctx, model.InboxEvent{MessageID: "voice", RoomID: "room",
				SenderOpenID: "owner", Source: "voice", Body: "transcribed request"}); err != nil {
				t.Fatal(err)
			}
			start := nextStart(t, peer)
			result := model.Result{TurnID: start.TurnID, Phase: phase, InputEvidence: "Exact",
				CommittedInputIDs: start.InputIDs, Reply: "FEISHU_POST: SKIP", Reason: "test result"}
			if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, start.TurnID, 0, result)); err != nil {
				t.Fatal(err)
			}
			kind := "reply"
			if phase == model.Failed {
				kind = "alert"
			}
			var count int
			if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE turn_id=? AND kind=?", start.TurnID, kind).Scan(&count); err != nil || count != 1 {
				t.Fatal("voice reply or error alert suppressed", kind, count, err)
			}
		})
	}
}

func TestFeishuPostSkipPreservesWorkflowIsolation(t *testing.T) {
	for _, state := range []string{"ACTIVE", "NEED_INPUT", "DONE_PAUSED"} {
		t.Run(state, func(t *testing.T) {
			harness := newWorkflowHarness(t, workerSpec())
			before := harness.workflow()
			harness.write(func(tx *store.Tx) error {
				if err := tx.SetMeta("room_state:room", "RESUME"); err != nil {
					return err
				}
				agent, err := tx.Agent("room", "coordinator")
				if err != nil {
					return err
				}
				turn := model.Turn{TurnID: "ad-hoc", RoomID: "room", RoleID: "coordinator", Phase: model.Running,
					Trigger: "dispatch_result", Request: &model.Start{Agent: agent}}
				if err := tx.PutTurn(turn); err != nil {
					return err
				}
				return harness.control.result(tx, "mac", model.Result{TurnID: turn.TurnID, Phase: model.Succeeded,
					InputEvidence: "Exact", Reply: "FEISHU_POST: SKIP\nTASK_STATE: " + state})
			})
			if after := harness.workflow(); !reflect.DeepEqual(before, after) {
				t.Fatal("ad-hoc reply changed workflow", before, after)
			}
			room, err := harness.database.Room(context.Background(), "room")
			if err != nil || room.Status != "active" {
				t.Fatal("ad-hoc state paused workflow room", room, err)
			}
			if count := len(harness.outbox("reply")); state == "ACTIVE" && count != 0 || state != "ACTIVE" && count != 1 {
				t.Fatal("unexpected reply count", state, count)
			}
			if state == "ACTIVE" {
				value, err := harness.database.Meta(context.Background(), "room_state:room")
				if err != nil || value != "RESUME" {
					t.Fatal("silent ad-hoc reply overwrote workflow state", value, err)
				}
			}
		})
	}
}

func TestFeishuPostSkipKeepsWorkflowCardsAndCheckpoints(t *testing.T) {
	for _, kind := range []string{"gate", "done", "milestone", "checkpoint"} {
		t.Run(kind, func(t *testing.T) {
			spec := model.WorkflowSpec{Checkpoint: kind == "checkpoint",
				Nodes: []model.WorkflowNode{{ID: "step", Role: "coordinator", HumanGate: kind == "gate"}}}
			if kind == "gate" || kind == "milestone" {
				spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: "next", Role: "worker-coder", DependsOn: []string{"step"}})
			}
			if kind == "milestone" {
				spec.Nodes[0].Notify = model.NotifyMilestone
			}
			harness := newWorkflowHarness(t, spec)
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			harness.finish("step", model.Succeeded, "Exact", "", "FEISHU_POST: SKIP\nevidence")
			cards := harness.outbox("reply")
			if len(cards) != 1 {
				t.Fatal("workflow-generated card suppressed", cards)
			}
			want := kind
			if kind == "checkpoint" {
				want = "milestone"
			}
			var meta map[string]any
			if err := json.Unmarshal(cards[0].Meta, &meta); err != nil || meta["card_kind"] != want {
				t.Fatal(meta, err)
			}
			if strings.Contains(string(cards[0].Payload), "FEISHU_POST") {
				t.Fatal("metadata leaked into workflow card", string(cards[0].Payload))
			}
			if (harness.workflow().State.CheckpointTurnID != "") != (kind == "checkpoint") {
				t.Fatal("checkpoint wake changed", harness.workflow())
			}
		})
	}
}

// Legacy persisted manual reports need the same card semantics as automatic callbacks.
func TestReplyNoticeClassifiesLegacyWorkerDispatch(t *testing.T) {
	for _, trigger := range []string{"dispatch", "dispatch_result"} {
		for _, parentKind := range []string{"worker", "timer", "workflow", "coordinator", "missing", "external"} {
			t.Run(trigger+"/"+parentKind, func(t *testing.T) {
				test := setup(t, 20)
				if err := test.database.Write(test.ctx, func(tx *store.Tx) error {
					turn := model.Turn{TurnID: "reply", RoomID: "room", RoleID: "coordinator", Trigger: trigger,
						ParentTurnID: "parent", Prompt: "[WORKER_RESULT] role=worker-fallback\nresult"}
					parent := model.Turn{TurnID: "parent", RoomID: "room", RoleID: "worker-one", Trigger: "dispatch", Phase: model.Succeeded}
					switch parentKind {
					case "timer":
						parent.Trigger = "timer"
					case "coordinator":
						parent.RoleID = "coordinator"
					case "workflow":
						parent.WorkflowNodeID = "review"
						wf, err := workflow.New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "review", Role: "worker-one", Title: "Review evidence"}}})
						if err != nil {
							return err
						}
						if err := tx.PutWorkflow(wf); err != nil {
							return err
						}
					case "external":
						turn.ParentTurnID = ""
					}
					if parentKind != "missing" && parentKind != "external" {
						if err := tx.PutTurn(parent); err != nil {
							return err
						}
					}
					return replyNotice(tx, turn, "report", ReportingDecision{Loud: true})
				}); err != nil {
					t.Fatal(err)
				}
				var raw string
				if err := test.database.ReadDB.QueryRow("SELECT meta_json FROM outbox WHERE kind='reply'").Scan(&raw); err != nil {
					t.Fatal(err)
				}
				var meta map[string]any
				if raw != "" {
					if err := json.Unmarshal([]byte(raw), &meta); err != nil {
						t.Fatal(err)
					}
				}
				if trigger == "dispatch" && (parentKind == "coordinator" || parentKind == "missing" || parentKind == "external") {
					if meta["card_kind"] != nil {
						t.Fatal("ordinary dispatch classified as worker report", meta)
					}
					return
				}
				kind, title := "worker_report", "worker-one"
				switch parentKind {
				case "timer":
					kind = "patrol"
				case "workflow":
					title = "Review evidence"
				case "coordinator":
					title = "coordinator"
				case "missing", "external":
					title = "worker-fallback"
				}
				if meta["card_kind"] != kind || meta["title"] != title {
					t.Fatal(meta, fmt.Sprintf("want %s / %s", kind, title))
				}
			})
		}
	}
}
