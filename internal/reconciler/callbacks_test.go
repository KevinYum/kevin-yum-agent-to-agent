package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func callbackWorker(h *workflowHarness, id, role string, phase model.Phase) {
	h.test.Helper()
	h.write(func(tx *store.Tx) error {
		agent, err := tx.Agent("room", role)
		if err != nil {
			return err
		}
		return tx.PutTurn(model.Turn{TurnID: id, RoomID: "room", RoleID: role, Phase: phase,
			Trigger: "dispatch", CauseID: "cause-" + id, Request: &model.Start{Agent: agent}})
	})
}

func callbackFinish(h *workflowHarness, id string) {
	h.test.Helper()
	h.write(func(tx *store.Tx) error {
		return h.control.result(tx, "mac", model.Result{TurnID: id, Phase: model.Succeeded, InputEvidence: "Exact", Reply: "reply-" + id})
	})
}

func callbackTurns(h *workflowHarness) []model.Turn {
	h.test.Helper()
	turns, err := h.database.Turns(context.Background(), "WHERE trigger='dispatch_result'")
	if err != nil {
		h.test.Fatal(err)
	}
	return turns
}

func readBatch(h *workflowHarness) callbackBatch {
	h.test.Helper()
	raw, err := h.database.Meta(context.Background(), "callback_batch:room")
	var batch callbackBatch
	if err != nil {
		h.test.Fatal(err)
	}
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &batch); err != nil {
			h.test.Fatal(err)
		}
	}
	return batch
}

func flushCallbacks(h *workflowHarness) time.Time {
	h.test.Helper()
	var next time.Time
	h.write(func(tx *store.Tx) error {
		var err error
		next, err = h.control.reconcileCallbacks(tx)
		return err
	})
	return next
}

func TestCallbackFixedWindowDedupAndLastWorkerRelease(t *testing.T) {
	h := reportingHarness(t)
	now := time.Unix(1800000000, 0)
	h.control.Now = func() time.Time { return now }
	callbackWorker(h, "one", "worker-1", model.Running)
	callbackWorker(h, "two", "worker-2", model.Running)
	callbackWorker(h, "three", "worker-coder", model.Queued)
	callbackFinish(h, "one")
	first := readBatch(h)
	if first.FirstAtMS != now.UnixMilli() || first.DeadlineMS != now.Add(30*time.Second).UnixMilli() || len(first.Items) != 1 {
		t.Fatal(first)
	}
	now = now.Add(20 * time.Second)
	callbackFinish(h, "two")
	callbackFinish(h, "two")
	batch := readBatch(h)
	if len(batch.Items) != 2 || batch.DeadlineMS != first.DeadlineMS || batch.FirstAtMS != first.FirstAtMS || len(callbackTurns(h)) != 0 {
		t.Fatal("window slid, duplicate item, or premature flush", batch)
	}
	if next := flushCallbacks(h); next.UnixMilli() != first.DeadlineMS {
		t.Fatal(next)
	}
	// Queued workers count as outstanding; their terminal result releases immediately.
	callbackFinish(h, "three")
	callbackFinish(h, "three")
	turns := callbackTurns(h)
	if len(turns) != 1 || turns[0].Phase != model.Queued || turns[0].ParentTurnID != "one" ||
		turns[0].CauseID != "cause-one" || len(readBatch(h).Items) != 0 ||
		!strings.HasPrefix(turns[0].Prompt, "[WORKER_RESULTS n=3]\n") || strings.Count(turns[0].Prompt, "\n---\n") != 2 {
		t.Fatal(turns)
	}
	for _, role := range []string{"worker-1", "worker-2", "worker-coder"} {
		if strings.Count(turns[0].Prompt, "[WORKER_RESULT] role="+role) != 1 {
			t.Fatal(turns[0].Prompt)
		}
	}
}

func TestCallbackSingleWorkerZeroDelayAndCoordinatorNotPreempted(t *testing.T) {
	h := reportingHarness(t)
	callbackWorker(h, "coordinator", "coordinator", model.Running)
	callbackWorker(h, "one", "worker-1", model.Running)
	callbackFinish(h, "one")
	turns := callbackTurns(h)
	if len(turns) != 1 || turns[0].Phase != model.Queued ||
		turns[0].Prompt != "[WORKER_RESULT] role=worker-1 phase=Succeeded reason=\nreply-one" ||
		len(readBatch(h).Items) != 0 {
		t.Fatal(turns)
	}
	h.tick()
	turns = callbackTurns(h)
	if len(turns) != 1 || turns[0].Phase != model.Queued || turns[0].Reason != "waiting_turn" {
		t.Fatal(turns)
	}
	running, err := h.database.Turns(context.Background(), "WHERE turn_id='coordinator'")
	if err != nil || len(running) != 1 || running[0].Phase != model.Running || running[0].Reason == "cancel_pending" {
		t.Fatal("batch preempted coordinator", running, err)
	}
}

func TestCallbackDeadlineAndRestartRecovery(t *testing.T) {
	for _, overdue := range []bool{false, true} {
		t.Run(map[bool]string{true: "overdue", false: "pending"}[overdue], func(t *testing.T) {
			h := reportingHarness(t)
			h.control.CoalesceWindow = time.Second
			callbackWorker(h, "one", "worker-1", model.Running)
			callbackWorker(h, "two", "worker-2", model.Running)
			now := time.Now()
			if overdue {
				now = now.Add(-time.Minute)
			}
			h.control.Now = func() time.Time { return now }
			callbackFinish(h, "one")
			if len(callbackTurns(h)) != 0 {
				t.Fatal("batch did not persist")
			}
			// A new Run must arm the persisted deadline without external ticks/events.
			startReportingLoop(t, h, time.Hour)
			if !overdue {
				await(t, func() bool {
					var count int
					err := h.database.ReadDB.QueryRow("SELECT COUNT(*) FROM events WHERE kind='HubRestarted'").Scan(&count)
					return err == nil && count > 0
				})
				if len(callbackTurns(h)) != 0 {
					t.Fatal("pending restart batch released before deadline")
				}
			}
			await(t, func() bool { return len(callbackTurns(h)) == 1 })
			if len(readBatch(h).Items) != 0 || len(callbackTurns(h)) != 1 {
				t.Fatal("recovery duplicated callback")
			}
		})
	}
}

func TestCallbackDeadlineDoesNotSlideAndFlushesPartialBatch(t *testing.T) {
	h := reportingHarness(t)
	now := time.Unix(1800000000, 0)
	h.control.Now = func() time.Time { return now }
	callbackWorker(h, "one", "worker-1", model.Running)
	callbackWorker(h, "two", "worker-2", model.Running)
	callbackFinish(h, "one")
	now = now.Add(30*time.Second - time.Millisecond)
	if flushCallbacks(h).IsZero() || len(callbackTurns(h)) != 0 {
		t.Fatal("flushed before deadline")
	}
	now = now.Add(time.Millisecond)
	if !flushCallbacks(h).IsZero() || len(callbackTurns(h)) != 1 {
		t.Fatal("deadline missed")
	}
	callbackFinish(h, "two")
	if len(callbackTurns(h)) != 2 || strings.Contains(callbackTurns(h)[0].Prompt, "[WORKER_RESULTS") {
		t.Fatal(callbackTurns(h))
	}
}

func TestCallbackReleaseHonorsRoomStateAndBudget(t *testing.T) {
	for _, mode := range []string{"paused", "closed", "disabled", "budget"} {
		t.Run(mode, func(t *testing.T) {
			h := reportingHarness(t)
			now := time.Now()
			h.control.Now = func() time.Time { return now }
			callbackWorker(h, "one", "worker-1", model.Running)
			callbackWorker(h, "two", "worker-2", model.Running)
			callbackFinish(h, "one")
			h.write(func(tx *store.Tx) error {
				switch mode {
				case "paused", "closed":
					_, err := tx.Exec("UPDATE rooms SET status=?", mode)
					return err
				case "disabled":
					_, err := tx.Exec("UPDATE agents SET enabled=0 WHERE role_id='coordinator'")
					return err
				}
				return nil
			})
			if mode == "budget" {
				h.control.Budget = 1
			}
			now = now.Add(time.Minute)
			if !flushCallbacks(h).IsZero() || len(callbackTurns(h)) != 0 {
				t.Fatal("inactive/budget-limited room got callback")
			}
			if mode == "paused" || mode == "disabled" {
				if len(readBatch(h).Items) != 1 {
					t.Fatal("deferred callback lost")
				}
				h.write(func(tx *store.Tx) error {
					if _, err := tx.Exec("UPDATE rooms SET status='active'"); err != nil {
						return err
					}
					_, err := tx.Exec("UPDATE agents SET enabled=1")
					return err
				})
				flushCallbacks(h)
				if len(callbackTurns(h)) != 1 {
					t.Fatal("deferred callback not resumed")
				}
			} else if len(readBatch(h).Items) != 0 {
				t.Fatal("terminal batch retained")
			}
			if mode == "budget" && len(h.outbox("alert")) != 1 {
				t.Fatal("automatic budget bypassed")
			}
		})
	}
}

func TestCallbackAndProgressRollbackTogetherWithSettlement(t *testing.T) {
	h := reportingHarness(t)
	callbackWorker(h, "one", "worker-1", model.Running)
	sentinel := errors.New("rollback")
	err := h.database.Write(context.Background(), func(tx *store.Tx) error {
		if err := h.control.result(tx, "mac", model.Result{TurnID: "one", Phase: model.Succeeded, InputEvidence: "Exact"}); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) || len(callbackTurns(h)) != 0 || len(readBatch(h).Items) != 0 {
		t.Fatal("partial callback commit", err)
	}
	callbackFinish(h, "one")
	if len(callbackTurns(h)) != 1 {
		t.Fatal("settlement could not retry")
	}
	err = h.database.Write(context.Background(), func(tx *store.Tx) error {
		room, err := tx.Room("room")
		if err != nil {
			return err
		}
		if err := h.control.reportReply(tx, model.Turn{RoomID: "room", TurnID: "rollback"}, room, "FEISHU_POST: SEND\nprogress", false); err != nil {
			return err
		}
		return sentinel
	})
	for _, key := range []string{"room_progress:room", "milestone_last_post:room"} {
		raw, readErr := h.database.Meta(context.Background(), key)
		if !errors.Is(err, sentinel) || readErr != nil || raw != "" || len(h.outbox("reply")) != 0 {
			t.Fatal("partial reporting commit", key, raw, err, readErr)
		}
	}
}
