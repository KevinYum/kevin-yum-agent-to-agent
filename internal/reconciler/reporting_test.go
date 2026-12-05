package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestReportingPolicy(t *testing.T) {
	now := time.Unix(1800000000, 0)
	for _, test := range []struct {
		name, trigger, reply string
		input, targetError   bool
		last                 time.Time
		loud, milestone      bool
	}{
		{name: "human", trigger: "human", reply: "FEISHU_POST: SKIP", loud: true},
		{name: "voice", trigger: "voice", reply: "FEISHU_POST: SKIP", loud: true},
		{name: "input", trigger: "timer", input: true, loud: true},
		{name: "callback", trigger: "dispatch_result"},
		{name: "timer", trigger: "timer"},
		{name: "dispatch", trigger: "dispatch", loud: true},
		{name: "dispatch-skip", trigger: "dispatch", reply: "FEISHU_POST: SKIP"},
		{name: "long-turn", trigger: "[LONG_RUNNING_TURN]"},
		{name: "invalid", trigger: "timer", reply: "FEISHU_POST: invalid"},
		{name: "need-input", reply: "TASK_STATE: NEED_INPUT\nFEISHU_POST: SKIP", loud: true, last: now},
		{name: "done", reply: "TASK_STATE: DONE_PAUSED\nFEISHU_POST: SKIP", loud: true, last: now},
		{name: "target-error", reply: "FEISHU_POST: SKIP", targetError: true, loud: true, last: now},
		{name: "send", reply: "FEISHU_POST: sEnD", loud: true, milestone: true},
		{name: "milestone", reply: "CARD_KIND: MiLeStOnE\nFEISHU_POST: SKIP", loud: true, milestone: true},
		{name: "throttled-send", reply: "FEISHU_POST: SEND", last: now.Add(-10*time.Minute + time.Millisecond)},
		{name: "throttled-kind", reply: "CARD_KIND: milestone", last: now.Add(-time.Minute)},
		{name: "boundary", reply: "FEISHU_POST: SEND", last: now.Add(-10 * time.Minute), loud: true, milestone: true},
		{name: "clock-backward", reply: "FEISHU_POST: SEND", last: now.Add(time.Second)},
		{name: "human-no-quota", trigger: "human", reply: "FEISHU_POST: SEND", last: now, loud: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			turn := model.Turn{Trigger: test.trigger}
			if test.input {
				turn.InputIDs = []string{"voice"}
			}
			meta, body := ParseReplyMeta(test.reply)
			if body != "" {
				t.Fatal("metadata leaked", body)
			}
			got := ReportingPolicy(turn, meta, test.targetError, now, test.last)
			if got.Loud != test.loud || got.Milestone != test.milestone {
				t.Fatal(got)
			}
		})
	}
}

func reportingHarness(t *testing.T) *workflowHarness {
	t.Helper()
	h := newWorkflowHarness(t, workerSpec())
	h.write(func(tx *store.Tx) error {
		_, err := tx.Exec("DELETE FROM workflows")
		return err
	})
	return h
}

func reportResult(h *workflowHarness, id, trigger, reply string) {
	h.test.Helper()
	h.write(func(tx *store.Tx) error {
		agent, err := tx.Agent("room", "coordinator")
		if err != nil {
			return err
		}
		turn := model.Turn{TurnID: id, RoomID: "room", RoleID: "coordinator", Trigger: trigger,
			Phase: model.Running, CauseID: "cause", Request: &model.Start{Agent: agent}}
		if err := tx.PutTurn(turn); err != nil {
			return err
		}
		return h.control.result(tx, "mac", model.Result{TurnID: id, Phase: model.Succeeded,
			InputEvidence: "Exact", Reply: reply})
	})
}

func readProgress(t *testing.T, database *store.Store) model.ProgressSnapshot {
	t.Helper()
	raw, err := database.Meta(context.Background(), "room_progress:room")
	var result model.ProgressSnapshot
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestIdleUnfinishedFallbackAfterDispatch(t *testing.T) {
	for _, scenario := range []struct {
		name, kind, status, workload, reply string
		wantFallback                        bool
	}{
		{name: "idle", wantFallback: true},
		{name: "skip", reply: "FEISHU_POST: SKIP", wantFallback: true},
		{name: "throttled", reply: "FEISHU_POST: SEND", workload: "throttled", wantFallback: true},
		{name: "expired-timer", workload: "expired-timer", wantFallback: true},
		{name: "done-workflow", workload: "done", wantFallback: true},
		{name: "failed-workflow", workload: "failed", wantFallback: true},
		{name: "archived-workflow", workload: "archived", wantFallback: true},
		{name: "concierge", kind: "concierge", reply: "FEISHU_POST: SKIP"},
		{name: "paused", status: "paused"},
		{name: "closed", status: "closed"},
		{name: "running", workload: "Running"},
		{name: "queued", workload: "Queued"},
		{name: "timer", workload: "timer"},
		{name: "draft", workload: "draft"},
		{name: "workflow-active", workload: "active"},
		{name: "workflow-gate", workload: "waiting_gate"},
		{name: "pending-callback", workload: "callback"},
		{name: "completed", workload: "DONE_PAUSED"},
		{name: "accepted", workload: "SOLVED"},
		{name: "handoff", reply: "TASK_STATE: ACTIVE\nNEXT_TARGET: @worker-coder"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			h := reportingHarness(t)
			now := time.Unix(1800000000, 0)
			h.control.Now = func() time.Time { return now }
			h.write(func(tx *store.Tx) error {
				if scenario.kind != "" {
					if _, err := tx.Exec("UPDATE rooms SET kind=?", scenario.kind); err != nil {
						return err
					}
				}
				if scenario.status != "" {
					if _, err := tx.Exec("UPDATE rooms SET status=?", scenario.status); err != nil {
						return err
					}
				}
				switch scenario.workload {
				case "callback":
					return tx.SetMeta("callback_batch:room", `{"items":[{"turn_id":"pending"}]}`)
				case "DONE_PAUSED", "SOLVED":
					return tx.SetMeta("room_state:room", scenario.workload)
				case "Running", "Queued":
					return tx.PutTurn(model.Turn{TurnID: "busy", RoomID: "room", RoleID: "worker-coder", Trigger: "dispatch", Phase: model.Phase(scenario.workload)})
				case "timer", "expired-timer":
					remaining := 1
					if scenario.workload == "expired-timer" {
						remaining = 0
					}
					return tx.PutTimer(model.Timer{ID: "timer", RoomID: "room", RoleID: "coordinator", Remaining: remaining, DueAt: now.Add(time.Hour).Unix()})
				case "draft", "active", "waiting_gate", "done", "failed", "archived":
					nodeStatus := model.NodePending
					if scenario.workload == "waiting_gate" || scenario.workload == "done" || scenario.workload == "failed" {
						nodeStatus = model.WorkflowNodeStatus(scenario.workload)
					}
					return tx.PutWorkflow(model.Workflow{RoomID: "room", WorkflowID: "default", Seq: 1,
						Spec: model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker-coder"}}},
						State: model.WorkflowState{Activated: scenario.workload != "draft",
							Nodes: map[string]*model.WorkflowNodeState{"step": {Status: nodeStatus}}},
						Archived: scenario.workload == "archived"})
				case "throttled":
					return tx.SetMeta("milestone_last_post:room", fmt.Sprint(now.UnixMilli()))
				}
				return nil
			})
			reportResult(h, "finish", "dispatch_result", scenario.reply+"\nvisible progress")
			progress := readProgress(t, h.database)
			if progress.Silent == scenario.wantFallback {
				t.Fatal(progress)
			}
			cards := h.outbox("reply")
			wantCards := 0
			if scenario.wantFallback {
				wantCards = 1
			}
			if len(cards) != wantCards {
				t.Fatal(cards)
			}
			if scenario.workload == "DONE_PAUSED" || scenario.workload == "SOLVED" {
				state, err := h.database.Meta(context.Background(), "room_state:room")
				if err != nil || state != scenario.workload || progress.State != state {
					t.Fatal("completion state overwritten", state, progress, err)
				}
			}
			if scenario.wantFallback {
				state, err := h.database.Meta(context.Background(), "room_state:room")
				if err != nil || state != "NEED_INPUT" || progress.State != "NEED_INPUT" ||
					!strings.Contains(string(cards[0].Payload), "TASK_STATE: NEED_INPUT") ||
					!strings.Contains(string(cards[0].Meta), `"card_kind":"gate"`) {
					t.Fatal(state, progress, cards, err)
				}
				room, err := h.database.Room(context.Background(), "room")
				if err != nil || room.Status != "paused" {
					t.Fatal(room, err)
				}
			}
		})
	}
}

// Cancelling the last queued Worker must not make a still-pending result batch look idle.
func TestIdleFallbackCountsBatchAfterLastWorkerCancel(t *testing.T) {
	h := reportingHarness(t)
	callbackWorker(h, "one", "worker-1", model.Running)
	callbackWorker(h, "two", "worker-2", model.Queued)
	callbackFinish(h, "one")
	h.write(func(tx *store.Tx) error {
		if _, err := tx.InsertInbox(model.InboxEvent{MessageID: "cancel", RoomID: "room", Source: "human",
			Body: "/cancel worker-2", State: "pending"}); err != nil {
			return err
		}
		var jobs []job
		return h.control.controls(tx, &jobs)
	})
	reportResult(h, "patrol", "timer", "Waiting for the collected result")
	if len(h.outbox("reply")) != 0 || !readProgress(t, h.database).Silent || len(readBatch(h).Items) != 1 {
		t.Fatal("pending batch triggered idle gate")
	}
	flushCallbacks(h)
	if len(callbackTurns(h)) != 1 {
		t.Fatal("cancel stranded the pending batch")
	}
}

// External dispatch and concierge completion reports used to disappear into the default-silent path.
func TestReportingDispatchCompatibilityAndConciergeCompletion(t *testing.T) {
	for _, test := range []struct {
		name, trigger, workload, directives string
		wantLoud                            bool
	}{
		{name: "external", trigger: "dispatch", wantLoud: true},
		{name: "external-skip", trigger: "dispatch", directives: "FEISHU_POST: SKIP"},
		{name: "concierge-complete", trigger: "dispatch_result", wantLoud: true},
		{name: "concierge-complete-send-throttled", trigger: "dispatch_result", directives: "FEISHU_POST: SEND", wantLoud: true},
		{name: "concierge-complete-kind-throttled", trigger: "dispatch_result", directives: "CARD_KIND: milestone", wantLoud: true},
		{name: "concierge-skip", trigger: "dispatch_result", directives: "FEISHU_POST: SKIP"},
		{name: "concierge-running", trigger: "dispatch_result", workload: "Running"},
		{name: "concierge-queued", trigger: "dispatch_result", workload: "Queued"},
		{name: "concierge-batch", trigger: "dispatch_result", workload: "batch"},
		{name: "concierge-new-worker", trigger: "dispatch_result", directives: "NEXT_TARGET: @worker-coder"},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := reportingHarness(t)
			now := time.Unix(1800000000, 0)
			h.control.Now = func() time.Time { return now }
			h.write(func(tx *store.Tx) error {
				if _, err := tx.Exec("UPDATE rooms SET kind='concierge'"); err != nil {
					return err
				}
				if err := tx.SetMeta("milestone_last_post:room", fmt.Sprint(now.UnixMilli())); err != nil {
					return err
				}
				switch test.workload {
				case "batch":
					return tx.SetMeta("callback_batch:room", `{"items":[{"turn_id":"pending"}]}`)
				case "Running", "Queued":
					return tx.PutTurn(model.Turn{TurnID: "busy", RoomID: "room", RoleID: "worker-1", Trigger: "dispatch", Phase: model.Phase(test.workload)})
				}
				return nil
			})
			reportResult(h, "report", test.trigger, test.directives+"\nReport")
			cards := h.outbox("reply")
			if (len(cards) == 1) != test.wantLoud || readProgress(t, h.database).Silent == test.wantLoud {
				t.Fatal(cards, readProgress(t, h.database))
			}
			if len(cards) > 0 && (strings.Contains(string(cards[0].Meta), "milestone") || strings.Contains(string(cards[0].Meta), `"gate"`)) {
				t.Fatal("ordinary report was classified as milestone/gate", cards)
			}
			if state, err := h.database.Meta(context.Background(), "room_state:room"); err != nil || state == "NEED_INPUT" {
				t.Fatal(state, err)
			}
		})
	}
	meta, _ := ParseReplyMeta("report")
	if got := ReportingPolicy(model.Turn{Trigger: "dispatch", ParentTurnID: "parent"}, meta, false, time.Now(), time.Time{}); got.Loud {
		t.Fatal("internal dispatch must remain silent")
	}
}

// SEND must not classify mandatory human/diagnostic replies as rate-limited milestones.
func TestMandatoryReplyDoesNotAcquireMilestoneKindOrQuota(t *testing.T) {
	for _, trigger := range []string{"human", "dispatch_result"} {
		t.Run(trigger, func(t *testing.T) {
			h := reportingHarness(t)
			reply := "FEISHU_POST: SEND\nCARD_KIND: milestone\nNormal report"
			if trigger == "dispatch_result" {
				reply += "\nNEXT_TARGET: @missing"
			}
			reportResult(h, "mandatory", trigger, reply)
			cards := h.outbox("reply")
			if len(cards) != 1 || strings.Contains(string(cards[0].Meta), "milestone") {
				t.Fatal(cards)
			}
			if raw, err := h.database.Meta(context.Background(), "milestone_last_post:room"); err != nil || raw != "" {
				t.Fatal("mandatory reply consumed quota", raw, err)
			}
		})
	}
}

// Long-context template leakage must be removed before directives, persistence and delivery.
func TestDegradedReplyCannotLeakToProgressOrOutbox(t *testing.T) {
	h := reportingHarness(t)
	reply := "CARD_TITLE: 修复报告\n正常正文已完成" + strings.Repeat("\n", 200) +
		"ユーザー\n<USER_REQUEST>internal request\n<SYSTEM_MESSAGE>internal system\nNEXT_TARGET: @worker-coder\nTASK_STATE: NEED_INPUT"
	reportResult(h, "degraded", "human", reply)
	progress := readProgress(t, h.database)
	cards := h.outbox("reply")
	if progress.Summary != "正常正文已完成" || progress.Title != "修复报告" || progress.State != "" || len(cards) != 1 {
		t.Fatal(progress, cards)
	}
	var body string
	if err := json.Unmarshal(cards[0].Payload, &body); err != nil || body != "CARD_TITLE: 修复报告\n正常正文已完成" {
		t.Fatal(body, err)
	}
	turns, err := h.database.Turns(context.Background(), "WHERE parent_turn_id='degraded'")
	if err != nil || len(turns) != 0 {
		t.Fatal("leaked directives dispatched a worker", turns, err)
	}
}

func TestMilestonePersistenceAndProgress(t *testing.T) {
	h := reportingHarness(t)
	h.write(func(tx *store.Tx) error {
		return tx.PutTurn(model.Turn{TurnID: "busy", RoomID: "room", RoleID: "worker-coder", Trigger: "dispatch", Phase: model.Running})
	})
	now := time.Unix(1800000000, 0)
	h.control.Now = func() time.Time { return now }
	for index, reply := range []string{
		"FEISHU_POST: SEND\nCARD_TITLE: Release\n<font color='grey'>first</font>",
		"CARD_KIND: milestone\nsecond",
		"FEISHU_POST: SEND\nthird",
		"FEISHU_POST: SKIP\nTASK_STATE: NEED_INPUT\nconfirm",
	} {
		if index == 1 {
			// A fresh reconciler must retain the room's quota.
			h.control = &Reconciler{Now: func() time.Time { return now }}
			now = now.Add(9 * time.Minute)
		}
		if index == 2 {
			now = now.Add(time.Minute)
		}
		reportResult(h, fmt.Sprint(index), "timer", reply)
		progress := readProgress(t, h.database)
		if progress.Silent != (index == 1) || progress.UpdatedAt != now.UnixMilli() ||
			strings.Contains(progress.Summary, "<font") || strings.Contains(progress.Summary, "FEISHU_POST") {
			t.Fatal(progress)
		}
		if index == 0 && (progress.Title != "Release" || progress.Summary != "first") {
			t.Fatal(progress)
		}
	}
	if len(h.outbox("reply")) != 3 {
		t.Fatal(h.outbox("reply"))
	}
	// A different room has its own quota, even on the same clock.
	h.write(func(tx *store.Tx) error {
		room := model.Room{RoomID: "other", Slug: "other", Kind: "concierge", Status: "active"}
		if err := tx.PutRoom(room); err != nil {
			return err
		}
		return h.control.reportReply(tx, model.Turn{TurnID: "other", RoomID: "other"}, room, "FEISHU_POST: SEND\nother", false)
	})
	if len(h.outbox("reply")) != 4 {
		t.Fatal("rooms shared a quota")
	}
}

func TestProgressDefaultSilentAndRuneBounds(t *testing.T) {
	h := reportingHarness(t)
	h.write(func(tx *store.Tx) error {
		_, err := tx.Exec("UPDATE rooms SET kind='concierge'")
		return err
	})
	reportResult(h, "auto", "timer", "CARD_KIND: invalid\n"+strings.Repeat("字", 170))
	progress := readProgress(t, h.database)
	if !progress.Silent || len([]rune(progress.Title)) != 24 || len([]rune(progress.Summary)) != 160 || len(h.outbox("reply")) != 0 {
		t.Fatal(progress)
	}
	reportResult(h, "human", "human", "FEISHU_POST: SKIP\nhello")
	progress = readProgress(t, h.database)
	if progress.Silent || progress.Summary != "hello" || len(h.outbox("reply")) != 1 {
		t.Fatal(progress)
	}
}

func TestReportingPreservesDispatchBudgetPause(t *testing.T) {
	h := reportingHarness(t)
	h.control.Budget = 1
	reportResult(h, "budget", "dispatch_result", "NEXT_TARGET: @worker-coder")
	room, err := h.database.Room(context.Background(), "room")
	state, stateErr := h.database.Meta(context.Background(), "room_state:room")
	if err != nil || stateErr != nil || room.Status != "paused" || state == "NEED_INPUT" ||
		len(h.outbox("reply")) != 0 || len(h.outbox("alert")) != 1 {
		t.Fatal("idle fallback overrode budget pause", room, state, err, stateErr)
	}
}

func TestInvalidMilestoneTimestampCannotBlockHumanSettlement(t *testing.T) {
	h := reportingHarness(t)
	h.write(func(tx *store.Tx) error {
		return tx.SetMeta("milestone_last_post:room", "invalid")
	})
	reportResult(h, "human", "human", "FEISHU_POST: SKIP\nanswer")
	if len(h.outbox("reply")) != 1 || readProgress(t, h.database).Silent {
		t.Fatal("presentation metadata blocked human reply")
	}
}

func TestRoleErrorsBypassPolicyAndBatchWait(t *testing.T) {
	for _, role := range []string{"coordinator", "worker-coder"} {
		for _, phase := range []model.Phase{model.Failed, model.Interrupted} {
			t.Run(role+"/"+string(phase), func(t *testing.T) {
				h := reportingHarness(t)
				h.write(func(tx *store.Tx) error {
					agent, err := tx.Agent("room", role)
					if err != nil {
						return err
					}
					if err := tx.PutTurn(model.Turn{TurnID: "busy", RoomID: "room", RoleID: "worker-1", Trigger: "dispatch", Phase: model.Running}); err != nil {
						return err
					}
					if err := tx.PutTurn(model.Turn{TurnID: "failed", RoomID: "room", RoleID: role, Trigger: "dispatch", Phase: model.Running, Request: &model.Start{Agent: agent}}); err != nil {
						return err
					}
					return h.control.result(tx, "mac", model.Result{TurnID: "failed", Phase: phase, InputEvidence: "Unknown", Reply: "FEISHU_POST: SKIP"})
				})
				cards := h.outbox("alert")
				if len(cards) != 1 || !strings.Contains(string(cards[0].Payload), "ROLE_ERROR") || len(h.outbox("reaction")) != 1 {
					t.Fatal(cards)
				}
				if role != "coordinator" {
					raw, err := h.database.Meta(context.Background(), "callback_batch:room")
					if err != nil || !strings.Contains(raw, `"turn_id":"failed"`) {
						t.Fatal(raw, err)
					}
				}
			})
		}
	}
}

func startReportingLoop(t *testing.T, h *workflowHarness, window time.Duration) {
	t.Helper()
	transport, err := broker.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	control := New(h.database, transport, "owner")
	control.CoalesceWindow = window
	control.WorkerCheckInterval = 0
	h.control = control
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done; transport.Close() })
}
