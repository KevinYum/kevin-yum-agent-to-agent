package reconciler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func workerSpec() model.WorkflowSpec {
	return model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "build", Role: "worker-coder", MaxRetries: 2}}}
}

func workerTurn(t *testing.T, harness *workflowHarness) model.Turn {
	t.Helper()
	turns, err := harness.database.Turns(context.Background(), "WHERE workflow_node_id='build'")
	if err != nil || len(turns) == 0 {
		t.Fatal(turns, err)
	}
	return turns[len(turns)-1]
}

func TestWorkerCheckInterval(t *testing.T) {
	for _, test := range []struct {
		value string
		want  time.Duration
	}{{"", 20 * time.Minute}, {"invalid", 20 * time.Minute}, {" 5m ", 5 * time.Minute}, {"0", 0}, {"-1s", -time.Second}} {
		t.Run(test.value, func(t *testing.T) {
			t.Setenv("A2A_WORKER_CHECK_INTERVAL", test.value)
			if got := defaultWorkerCheckInterval(); got != test.want {
				t.Fatal(got, test.want)
			}
		})
	}
}

func TestCancelledWorkflowTurnSettlesWithoutCrashAlert(t *testing.T) {
	for _, role := range []string{"coordinator", "worker-coder", "worker-auditor"} {
		for _, evidence := range []string{"Exact", "Unknown"} {
			t.Run(role+"/"+evidence, func(t *testing.T) {
				harness := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "build", Role: role}}})
				if role == "worker-auditor" {
					harness.write(func(transaction *store.Tx) error {
						return transaction.PutAgent(model.Agent{RoomID: "room", RoleID: role, RoleType: "worker", Playbook: "auditor", Node: "mac", Runner: "codex", Enabled: true})
					})
				}
				if err := harness.command("activate", ""); err != nil {
					t.Fatal(err)
				}
				harness.tick()
				turn := harness.finish("build", model.Interrupted, evidence, "cancelled", "")
				settled, err := harness.database.Turns(context.Background(), "WHERE turn_id=?", turn.TurnID)
				if err != nil || len(settled) != 1 || settled[0].Phase != model.Interrupted || settled[0].Reason != "cancelled" || settled[0].Result == nil {
					t.Fatal("cancelled turn was not settled normally", settled, err)
				}
				if alerts := harness.outbox("alert"); len(alerts) != 0 {
					t.Fatal("clean cancellation emitted a crash alert", alerts)
				}
				if state := harness.workflow().State.Nodes["build"]; state.ActiveTurnID != "" || state.Status != model.NodeFailed {
					t.Fatal("cancelled workflow step still running", state)
				}
			})
		}
	}
}

func TestLongRunningWorkerInspectionBucketsAndPileup(t *testing.T) {
	for _, auditor := range []string{"absent", "enabled", "disabled", "self"} {
		t.Run(auditor, func(t *testing.T) {
			spec := workerSpec()
			if auditor == "self" {
				spec.Nodes[0].Role = "worker-auditor"
			}
			harness := newWorkflowHarness(t, spec)
			harness.control.WorkerCheckInterval = 20 * time.Minute
			harness.control.AdminSocket = "/trial/admin.sock"
			if auditor != "absent" {
				harness.write(func(transaction *store.Tx) error {
					return transaction.PutAgent(model.Agent{RoomID: "room", RoleID: "worker-auditor", RoleType: "worker", Node: "mac",
						Runner: "codex", Workdir: "/isolated/auditor", Enabled: auditor != "disabled"})
				})
			}
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			worker := workerTurn(t, harness)
			if worker.Request.TimeoutSeconds != 0 {
				t.Fatal(worker.Request)
			}
			start := time.Now().Truncate(time.Second)
			harness.write(func(transaction *store.Tx) error {
				_, err := transaction.Exec("UPDATE events SET created_at=? WHERE turn_id=? AND kind='TurnStarted'", start.Unix(), worker.TurnID)
				return err
			})
			check := func(elapsed time.Duration, want int) []model.Turn {
				t.Helper()
				harness.write(func(transaction *store.Tx) error {
					return harness.control.checkLongRunningWorkers(transaction, start.Add(elapsed))
				})
				turns, err := harness.database.Turns(context.Background(), "WHERE cause_id=?", "long_check:"+worker.TurnID)
				if err != nil || len(turns) != want {
					t.Fatalf("elapsed=%s inspections=%d want=%d: %v", elapsed, len(turns), want, err)
				}
				return turns
			}
			check(19*time.Minute, 0)
			inspection := check(20*time.Minute, 1)[0]
			wantRole := "coordinator"
			if auditor == "enabled" {
				wantRole = "worker-auditor"
			}
			if inspection.RoleID != wantRole || inspection.Trigger != "timer" || inspection.WorkflowNodeID != "" ||
				!strings.Contains(inspection.Prompt, "[LONG_RUNNING_TURN]") ||
				!strings.Contains(inspection.Prompt, "turn cancel --room room --turn-id "+worker.TurnID) {
				t.Fatal(inspection)
			}
			check(21*time.Minute, 1)
			check(40*time.Minute, 1)
			harness.tick()
			inspection = check(41*time.Minute, 1)[0]
			if inspection.Phase != model.Running || inspection.Request.AdminSocket != "/trial/admin.sock" {
				t.Fatal(inspection)
			}
			wantTimeout := 900
			if wantRole == "worker-auditor" {
				wantTimeout = 0
			}
			if inspection.Request.TimeoutSeconds != wantTimeout {
				t.Fatal(inspection.Request)
			}
			harness.write(func(transaction *store.Tx) error {
				inspection.Phase = model.Succeeded
				return transaction.PutTurn(inspection)
			})
			check(22*time.Minute, 1)
			check(42*time.Minute, 2)
			harness.write(func(transaction *store.Tx) error {
				bucket, err := transaction.Meta("worker_check:" + worker.TurnID)
				if err != nil || bucket != "2" {
					t.Fatal(bucket, err)
				}
				var count int
				if err := transaction.QueryRow("SELECT count(*) FROM events WHERE turn_id=? AND kind='WorkerLongRunning'", worker.TurnID).Scan(&count); err != nil || count != 2 {
					t.Fatal(count, err)
				}
				return nil
			})
			if current := workerTurn(t, harness); current.Phase != model.Running || current.Reason != worker.Reason {
				t.Fatal("inspection killed worker", current)
			}
			harness.finish("build", model.Succeeded, "Unknown", "", "complete")
			if marker, err := harness.database.Meta(context.Background(), "worker_check:"+worker.TurnID); err != nil || marker != "" {
				t.Fatal(marker, err)
			}
		})
	}
}

func TestLongRunningWorkerEligibilityAndStartTime(t *testing.T) {
	for _, variant := range []string{"fallback", "start_event", "paused", "closed", "queued", "coordinator", "cancel_pending", "disabled", "no_inspector"} {
		t.Run(variant, func(t *testing.T) {
			harness := newWorkflowHarness(t, workerSpec())
			harness.control.WorkerCheckInterval = 20 * time.Minute
			now := time.Now().Truncate(time.Second)
			harness.write(func(transaction *store.Tx) error {
				turn := model.Turn{TurnID: "long", RoomID: "room", RoleID: "worker-coder", Phase: model.Running, Trigger: "dispatch", CreatedAt: now.Add(-time.Hour).UnixMilli()}
				switch variant {
				case "disabled":
					harness.control.WorkerCheckInterval = 0
				case "cancel_pending":
					turn.Reason = "cancel_pending"
				case "queued":
					turn.Phase = model.Queued
				case "coordinator":
					turn.RoleID = "coordinator"
				case "paused", "closed":
					if _, err := transaction.Exec("UPDATE rooms SET status=?", variant); err != nil {
						return err
					}
				case "no_inspector":
					if _, err := transaction.Exec("UPDATE agents SET enabled=0 WHERE role_id='coordinator'"); err != nil {
						return err
					}
				case "start_event":
					if err := transaction.AddEvent(model.Event{ID: "start", RoomID: "room", TurnID: turn.TurnID, Kind: "TurnStarted", Payload: []byte(`{}`), CreatedAt: now.Add(-time.Minute).Unix()}); err != nil {
						return err
					}
				}
				if err := transaction.PutTurn(turn); err != nil {
					return err
				}
				return harness.control.checkLongRunningWorkers(transaction, now)
			})
			turns, err := harness.database.Turns(context.Background(), "WHERE cause_id='long_check:long'")
			want := 0
			if variant == "fallback" {
				want = 1
			}
			if err != nil || len(turns) != want {
				t.Fatal(turns, err)
			}
		})
	}
}

func TestExplicitCancelWorkflowAndRetry(t *testing.T) {
	for _, phase := range []model.Phase{model.Queued, model.Running} {
		for _, selector := range []string{"turn", "role", "chat"} {
			for _, evidence := range []string{"Exact", "Unknown"} {
				t.Run(fmt.Sprint(phase, "/", selector, "/", evidence), func(t *testing.T) {
					harness := newWorkflowHarness(t, workerSpec())
					if err := harness.command("activate", ""); err != nil {
						t.Fatal(err)
					}
					harness.write(func(transaction *store.Tx) error {
						states := map[string]model.NodeStatus{}
						if phase == model.Running {
							states["mac"] = model.NodeStatus{State: model.Ready}
						}
						var jobs []job
						return harness.control.reconcile(transaction, states, &jobs)
					})
					turn := workerTurn(t, harness)
					harness.write(func(transaction *store.Tx) error {
						if err := transaction.SetMeta("worker_check:"+turn.TurnID, "1"); err != nil {
							return err
						}
						target := model.Turn{RoomID: "room", Reason: "confirmed hung"}
						var jobs []job
						if selector == "chat" {
							if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: "cancel", RoomID: "room", State: "pending", Source: "human", Body: "/cancel worker-coder confirmed hung"}); err != nil {
								return err
							}
							if err := harness.control.controls(transaction, &jobs); err != nil {
								return err
							}
						} else {
							if selector == "turn" {
								target.TurnID = turn.TurnID
							} else {
								target.RoleID = turn.RoleID
							}
							if err := harness.control.apply(transaction, request{kind: "cancel", turn: target}, &jobs); err != nil {
								return err
							}
						}
						if phase == model.Running {
							if len(jobs) != 1 || jobs[0].kind != model.CancelTurn || jobs[0].start.TurnID != turn.TurnID {
								t.Fatal(jobs)
							}
							return harness.control.result(transaction, "mac", model.Result{TurnID: turn.TurnID, SessionEpoch: turn.SessionEpoch, Phase: model.Interrupted, InputEvidence: evidence, Reason: "cancelled"})
						}
						if len(jobs) != 0 {
							t.Fatal(jobs)
						}
						return nil
					})
					harness.tick()
					state := harness.workflow().State.Nodes["build"]
					if state.Status != model.NodeFailed || state.ActiveTurnID != "" || state.Attempts != 0 || state.TotalAttempts != 0 || !strings.Contains(state.LastError, "/retry build or /skip build") {
						t.Fatal(state)
					}
					for _, prefix := range []string{"worker_check:", "turn_cancel_reason:"} {
						marker, err := harness.database.Meta(context.Background(), prefix+turn.TurnID)
						if err != nil || marker != "" {
							t.Fatal(marker, err)
						}
					}
					if receipts := harness.outbox("status_card"); len(receipts) == 0 {
						t.Fatal("missing cancel receipt")
					}
					if err := harness.command("retry", "build"); err != nil {
						t.Fatal(err)
					}
					harness.tick()
					if retry := workerTurn(t, harness); retry.Phase != model.Running || retry.TurnID == turn.TurnID {
						t.Fatal(retry)
					}
				})
			}
		}
	}
}

func TestCancelTargetValidationAndDefaultReason(t *testing.T) {
	harness := newWorkflowHarness(t, workerSpec())
	for _, target := range []model.Turn{
		{}, {RoomID: "room"}, {RoomID: "room", TurnID: "missing"}, {RoomID: "room", RoleID: "missing"},
		{RoomID: "room", TurnID: "turn", RoleID: "worker-coder"}, {RoomID: "missing", RoleID: "worker-coder"},
	} {
		err := harness.database.Write(context.Background(), func(transaction *store.Tx) error {
			var jobs []job
			return harness.control.cancelRequestedTurn(transaction, target, &jobs)
		})
		if !errors.Is(err, errCancelTarget) {
			t.Fatal(target, err)
		}
	}
	harness.write(func(transaction *store.Tx) error {
		for _, phase := range []model.Phase{model.Queued, model.Running} {
			if err := transaction.PutTurn(model.Turn{RoomID: "room", TurnID: string(phase), RoleID: "worker-coder", Phase: phase, Trigger: "dispatch",
				Request: &model.Start{TurnID: string(phase)}}); err != nil {
				return err
			}
		}
		var jobs []job
		if err := harness.control.cancelRequestedTurn(transaction, model.Turn{RoomID: "room", RoleID: "worker-coder"}, &jobs); err != nil {
			return err
		}
		if len(jobs) != 1 || jobs[0].start.TurnID != "Running" {
			t.Fatal("did not prefer running target", jobs)
		}
		marker, err := transaction.Meta("turn_cancel_reason:Running")
		if err != nil || marker != "operator_cancelled" {
			t.Fatal(marker, err)
		}
		if _, err := transaction.Exec("UPDATE rooms SET status='closed'"); err != nil {
			return err
		}
		if err := harness.control.cancelRequestedTurn(transaction, model.Turn{RoomID: "room", TurnID: "Queued"}, &jobs); !errors.Is(err, errCancelTarget) {
			t.Fatal(err)
		}
		return nil
	})
}

func TestWorkerMarkersTerminalRaces(t *testing.T) {
	for _, variant := range []string{"failed", "stale", "cancel_stale", "cancel_success"} {
		t.Run(variant, func(t *testing.T) {
			harness := newWorkflowHarness(t, workerSpec())
			if err := harness.command("activate", ""); err != nil {
				t.Fatal(err)
			}
			harness.tick()
			turn := workerTurn(t, harness)
			harness.write(func(transaction *store.Tx) error {
				if err := transaction.SetMeta("worker_check:"+turn.TurnID, "1"); err != nil {
					return err
				}
				if strings.HasPrefix(variant, "cancel_") {
					var jobs []job
					if err := harness.control.cancelRequestedTurn(transaction, model.Turn{RoomID: "room", TurnID: turn.TurnID}, &jobs); err != nil {
						return err
					}
				}
				if strings.HasSuffix(variant, "stale") {
					if _, err := transaction.Exec("UPDATE agents SET session_epoch=session_epoch+1 WHERE room_id='room'"); err != nil {
						return err
					}
				}
				phase := model.Interrupted
				if variant == "failed" {
					phase = model.Failed
				} else if variant == "cancel_success" {
					phase = model.Succeeded
				}
				return harness.control.result(transaction, "mac", model.Result{TurnID: turn.TurnID, Phase: phase, Reason: "original", InputEvidence: "Unknown"})
			})
			want := model.NodePending
			if variant == "cancel_stale" {
				want = model.NodeFailed
			} else if variant == "cancel_success" {
				want = model.NodeDone
			}
			if state := harness.workflow().State.Nodes["build"]; state.Status != want {
				t.Fatal(state)
			}
			for _, prefix := range []string{"worker_check:", "turn_cancel_reason:"} {
				marker, err := harness.database.Meta(context.Background(), prefix+turn.TurnID)
				if err != nil || marker != "" {
					t.Fatal(marker, err)
				}
			}
		})
	}
}

func TestWorkerInspectionAndCancelThroughBroker(t *testing.T) {
	t.Setenv("A2A_WORKER_CHECK_INTERVAL", "1m")
	test := setup(t, 1000)
	peer := test.peer(t, model.NodeHello{})
	test.dispatch(t, "long-worker", "worker-one", "trial")
	worker := nextStart(t, peer)
	if worker.TimeoutSeconds != 0 {
		t.Fatal(worker)
	}
	if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
		_, err := transaction.Exec("UPDATE events SET created_at=? WHERE turn_id=? AND kind='TurnStarted'", time.Now().Add(-2*time.Minute).Unix(), worker.TurnID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := test.reconciler.Tick(test.ctx); err != nil {
		t.Fatal(err)
	}
	inspector := nextStart(t, peer)
	if inspector.Agent.RoleID != "coordinator" || inspector.TimeoutSeconds != 900 || !strings.Contains(inspector.Prompt, "[LONG_RUNNING_TURN]") {
		t.Fatal(inspector)
	}
	select {
	case cancelled := <-peer.cancels:
		t.Fatal("soft threshold cancelled worker", cancelled)
	default:
	}
	if err := test.reconciler.Cancel(test.ctx, "room", worker.TurnID, "", "inspector confirmed hang"); err != nil {
		t.Fatal(err)
	}
	select {
	case cancelled := <-peer.cancels:
		if cancelled.TurnID != worker.TurnID {
			t.Fatal(cancelled)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing CancelTurn")
	}
	test.finish(t, worker, model.Interrupted, "Unknown", nil)
	for _, turn := range test.turns(t) {
		if turn.TurnID == worker.TurnID && (turn.Phase != model.Interrupted || turn.Reason != "operator_cancelled: inspector confirmed hang") {
			t.Fatal(turn)
		}
	}
}

func TestLongRunningAuditorStillDeliversOneWorkerResult(t *testing.T) {
	t.Setenv("A2A_WORKER_CHECK_INTERVAL", "1m")
	test := setup(t, 1000, func(r *Reconciler) { r.CoalesceWindow = 80 * time.Millisecond })
	if err := test.database.Write(test.ctx, func(tx *store.Tx) error {
		return tx.PutAgent(model.Agent{RoomID: "room", RoleID: "worker-auditor", RoleType: "worker",
			Node: "mac", Runner: "agy", Workdir: "/work/auditor", Enabled: true})
	}); err != nil {
		t.Fatal(err)
	}
	peer := test.peer(t, model.NodeHello{})
	test.dispatch(t, "long-worker", "worker-one", "cause")
	worker := nextStart(t, peer)
	if err := test.database.Write(test.ctx, func(tx *store.Tx) error {
		_, err := tx.Exec("UPDATE events SET created_at=? WHERE turn_id=? AND kind='TurnStarted'", time.Now().Add(-2*time.Minute).Unix(), worker.TurnID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := test.reconciler.Tick(test.ctx); err != nil {
		t.Fatal(err)
	}
	inspector := nextStart(t, peer)
	if inspector.Agent.RoleID != "worker-auditor" {
		t.Fatal(inspector)
	}
	for range 2 {
		test.finish(t, inspector, model.Succeeded, "Exact", nil)
	}
	callback := nextStart(t, peer)
	if callback.Agent.RoleID != "coordinator" || !strings.Contains(callback.Prompt, "[WORKER_RESULT] role=worker-auditor") {
		t.Fatal(callback)
	}
	turns, err := test.database.Turns(test.ctx, "WHERE cause_id=?", "long_check:"+worker.TurnID)
	if err != nil || len(turns) != 2 || turns[0].Trigger != "timer" ||
		turns[1].Trigger != "dispatch_result" || turns[1].ParentTurnID != inspector.TurnID {
		t.Fatal("long_check callback duplicated or lost", turns, err)
	}
	test.finish(t, callback, model.Succeeded, "Exact", nil)
	var cards int
	if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE kind='reply' AND turn_id=?", callback.TurnID).Scan(&cards); err != nil ||
		cards != 0 || !readProgress(t, test.database).Silent {
		t.Fatal("auditor callback should only update progress", cards, err)
	}
}
