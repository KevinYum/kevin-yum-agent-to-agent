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

// Expiring callbacks used to flush before /pause and remain stuck after /resume.
func TestRunIngestControlsPrecedeCallbackRelease(t *testing.T) {
	start := time.Now()
	h := setup(t, 100, func(r *Reconciler) {
		r.Now = func() time.Time { return start }
		r.CoalesceWindow = time.Hour
		r.WorkerCheckInterval = 0
	})
	if err := h.database.Write(h.ctx, func(tx *store.Tx) error {
		for _, role := range []string{"worker-one", "worker-two"} {
			agent, err := tx.Agent("room", role)
			if err != nil {
				return err
			}
			if err := tx.PutTurn(model.Turn{TurnID: role, RoomID: "room", RoleID: role,
				Phase: model.Queued, Trigger: "dispatch", Request: &model.Start{Agent: agent}}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	result := model.Result{TurnID: "worker-one", Phase: model.Succeeded, InputEvidence: "Exact", Reply: "first"}
	if err := h.reconciler.Handle(h.ctx, "mac", model.Wrap(model.TurnResult, result.TurnID, 0, result)); err != nil {
		t.Fatal(err)
	}
	// Expire the persisted batch without firing the already-armed one-hour timer:
	// the next wake must be the real /pause Ingest, not a racing synthetic clock tick.
	if err := h.database.Write(h.ctx, func(tx *store.Tx) error {
		raw, err := tx.Meta("callback_batch:room")
		if err != nil {
			return err
		}
		var batch callbackBatch
		if err := json.Unmarshal([]byte(raw), &batch); err != nil {
			return err
		}
		batch.DeadlineMS = start.UnixMilli()
		data, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		return tx.SetMeta("callback_batch:room", string(data))
	}); err != nil {
		t.Fatal(err)
	}
	h.ingest(t, "pause", "/pause")
	if raw, err := h.database.Meta(h.ctx, "callback_batch:room"); err != nil || raw == "" {
		t.Fatal("pause lost the expiring batch", raw, err)
	}
	turns, err := h.database.Turns(h.ctx, "WHERE trigger='dispatch_result'")
	if err != nil || len(turns) != 0 {
		t.Fatal("pause created then cancelled the callback", turns, err)
	}
	h.ingest(t, "resume", "/resume")
	turns, err = h.database.Turns(h.ctx, "WHERE trigger='dispatch_result'")
	if err != nil || len(turns) != 1 || turns[0].Phase != model.Queued {
		t.Fatal("resume did not release the callback in the same wake", turns, err)
	}
	if raw, err := h.database.Meta(h.ctx, "callback_batch:room"); err != nil || raw != "" {
		t.Fatal(raw, err)
	}
}

// Corrupt per-room metadata must not roll back valid Worker settlement or another room's wake.
func TestCorruptCallbackIsolation(t *testing.T) {
	for _, raw := range []string{"{", `{"items":"wrong"}`, `{"deadline_ms":"wrong"}`} {
		for _, action := range []string{"append", "scan"} {
			t.Run(action+"/"+raw, func(t *testing.T) {
				h := reportingHarness(t)
				callbackWorker(h, "one", "worker-1", model.Running)
				h.write(func(tx *store.Tx) error {
					if err := tx.PutRoom(model.Room{RoomID: "broken", Slug: "broken", Status: "active", Kind: "task"}); err != nil {
						return err
					}
					if action == "append" {
						return tx.SetMeta("callback_batch:room", raw)
					}
					if err := tx.SetMeta("callback_batch:broken", raw); err != nil {
						return err
					}
					return tx.SetMeta("callback_batch:room", `{"items":[{"turn_id":"healthy","reply":"valid"}]}`)
				})
				if action == "append" {
					callbackFinish(h, "one")
				} else {
					flushCallbacks(h)
				}
				if len(callbackTurns(h)) != 1 {
					t.Fatal("healthy callback blocked", callbackTurns(h))
				}
				flushCallbacks(h)
				var corruptEvents, batchCount int
				if err := h.database.ReadDB.QueryRow("SELECT COUNT(*) FROM events WHERE kind='CallbackBatchCorrupt'").Scan(&corruptEvents); err != nil {
					t.Fatal(err)
				}
				if err := h.database.ReadDB.QueryRow("SELECT COUNT(*) FROM meta WHERE key GLOB 'callback_batch:*'").Scan(&batchCount); err != nil {
					t.Fatal(err)
				}
				if corruptEvents != 1 || batchCount != 0 {
					t.Fatal("corruption retried or retained", corruptEvents, batchCount)
				}
			})
		}
	}
}

// /new and close must not carry projections, quotas or pending results into another session.
func TestReportingMetadataClearedBySessionControls(t *testing.T) {
	for _, command := range []string{"/new", "/close", "/stop"} {
		t.Run(command, func(t *testing.T) {
			h := setup(t, 100)
			keys := []string{"callback_batch:room", "room_progress:room", "milestone_last_post:room"}
			if err := h.database.Write(h.ctx, func(tx *store.Tx) error {
				for _, key := range keys {
					if err := tx.SetMeta(key, `{"items":[]}`); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			h.ingest(t, "control", command)
			for _, key := range keys {
				if raw, err := h.database.Meta(h.ctx, key); err != nil || raw != "" {
					t.Fatal(command, key, raw, err)
				}
			}
		})
	}
}

// Appending a new result must never merge an older coordinator session's batch.
func TestCallbackAppendDiscardsOldEpoch(t *testing.T) {
	h := reportingHarness(t)
	callbackWorker(h, "new", "worker-1", model.Running)
	callbackWorker(h, "busy", "worker-2", model.Running)
	h.write(func(tx *store.Tx) error {
		if _, err := tx.Exec("UPDATE agents SET session_epoch=2 WHERE role_id='coordinator'"); err != nil {
			return err
		}
		return tx.SetMeta("callback_batch:room", `{"session_epoch":1,"items":[{"turn_id":"old","reply":"old reply"}]}`)
	})
	callbackFinish(h, "new")
	batch := readBatch(h)
	if batch.SessionEpoch != 2 || len(batch.Items) != 1 || batch.Items[0].TurnID != "new" {
		t.Fatal("old epoch merged or new epoch not persisted", batch)
	}
	callbackFinish(h, "busy")
	turns := callbackTurns(h)
	if len(turns) != 1 || turns[0].SessionEpoch != 2 || strings.Contains(turns[0].Prompt, "old reply") {
		t.Fatal(turns)
	}
}

// A Worker settling after its Coordinator was removed/disabled must not create an immortal batch.
func TestCallbackAppendWithoutCoordinatorDropsBatch(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{false: "disabled", true: "missing"}[missing], func(t *testing.T) {
			h := reportingHarness(t)
			callbackWorker(h, "worker", "worker-1", model.Running)
			h.write(func(tx *store.Tx) error {
				if err := tx.SetMeta("callback_batch:room", `{"items":[{"turn_id":"old"}]}`); err != nil {
					return err
				}
				query := "UPDATE agents SET enabled=0 WHERE role_id='coordinator'"
				if missing {
					query = "DELETE FROM agents WHERE role_id='coordinator'"
				}
				_, err := tx.Exec(query)
				return err
			})
			callbackFinish(h, "worker")
			if len(readBatch(h).Items) != 0 || len(callbackTurns(h)) != 0 {
				t.Fatal("unusable coordinator retained a batch")
			}
		})
	}
}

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
	for _, mode := range []string{"paused", "closed", "disabled", "missing", "epoch", "budget"} {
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
				case "missing":
					_, err := tx.Exec("DELETE FROM agents WHERE role_id='coordinator'")
					return err
				case "epoch":
					_, err := tx.Exec("UPDATE agents SET session_epoch=1 WHERE role_id='coordinator'")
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
			if mode == "paused" {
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
