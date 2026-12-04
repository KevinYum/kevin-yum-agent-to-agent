package reconciler

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestStartNotDeliveredReturnsToQueueAndRetriesOnReady(t *testing.T) {
	test := setup(t, 20)
	test.ingest(t, "input", "request")
	turn := test.turns(t)[0]
	if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
		agent, err := transaction.Agent(turn.RoomID, turn.RoleID)
		if err != nil {
			return err
		}
		turn.Phase, turn.Reason = model.Running, "dispatching"
		turn.Request = &model.Start{TurnID: turn.TurnID, Agent: agent, Prompt: turn.Prompt, InputIDs: turn.InputIDs}
		return transaction.PutTurn(turn)
	}); err != nil {
		t.Fatal(err)
	}
	if err := test.reconciler.call(test.ctx, request{kind: "io_error",
		job: job{kind: model.StartTurn, start: *turn.Request}, failure: fmt.Errorf("delivery: %w", broker.ErrNotReady)}); err != nil {
		t.Fatal(err)
	}
	queued := test.turns(t)[0]
	if queued.Phase != model.Queued || queued.Reason != "waiting_node" {
		t.Fatal(queued)
	}
	peer := test.peer(t, model.NodeHello{})
	start := nextStart(t, peer)
	if start.TurnID != turn.TurnID || !reflect.DeepEqual(start.InputIDs, turn.InputIDs) {
		t.Fatal(start)
	}
	test.finish(t, start, model.Succeeded, "Exact", start.InputIDs)
}

func TestHelloResendsMissingRunningTurnButNotInventoryResult(t *testing.T) {
	for _, reason := range []string{"dispatching", "Unknown", ""} {
		t.Run(reason, func(t *testing.T) {
			test := setup(t, 20)
			peer := test.peer(t, model.NodeHello{})
			test.ingest(t, "input", "request")
			first := nextStart(t, peer)
			test.transport.Disconnect("mac")
			await(t, func() bool { return test.transport.Status("mac").State == model.NotReady })
			if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
				_, err := transaction.Exec("UPDATE turns SET reason=? WHERE turn_id=?", reason, first.TurnID)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			reconnected := test.peer(t, model.NodeHello{})
			resent := nextStart(t, reconnected)
			if !reflect.DeepEqual(first, resent) {
				t.Fatal("changed retried assignment", first, resent)
			}
			test.transport.Disconnect("mac")
			await(t, func() bool { return test.transport.Status("mac").State == model.NotReady })
			result := model.Result{TurnID: first.TurnID, Phase: model.Succeeded, InputEvidence: "Exact", CommittedInputIDs: first.InputIDs}
			final := test.peer(t, model.NodeHello{Results: []model.Result{result}})
			select {
			case ack := <-final.acks:
				if ack.TurnID != first.TurnID {
					t.Fatal(ack)
				}
			case <-time.After(time.Second):
				t.Fatal("missing ResultAck")
			}
			if err := test.reconciler.Tick(test.ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case start := <-final.starts:
				t.Fatal("completed turn resent", start)
			default:
			}
		})
	}
}

func TestHelloUnknownInventoryIsLoggedAndResultsAcknowledged(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{
		RunningTurns: []model.RunningTurn{{TurnID: "deleted-running"}},
		Results:      []model.Result{{TurnID: "deleted-result", Phase: model.Succeeded, InputEvidence: "Unknown"}},
	})
	select {
	case ack := <-peer.acks:
		if ack.TurnID != "deleted-result" {
			t.Fatal(ack)
		}
	case <-time.After(time.Second):
		t.Fatal("unknown result was not acknowledged")
	}
	var count int
	if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM events WHERE kind='UnknownNodeTurn'").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
	test.ingest(t, "input", "still usable")
	nextStart(t, peer)
}

func TestUncertainDeliveryStaysRunningUntilHello(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "input", "request")
	start := nextStart(t, peer)
	if err := test.reconciler.call(test.ctx, request{kind: "io_error", job: job{kind: model.StartTurn, start: start}, failure: errors.New("connection reset")}); err != nil {
		t.Fatal(err)
	}
	turn := test.turns(t)[0]
	if turn.Phase != model.Running || turn.Reason != "Unknown" {
		t.Fatal(turn)
	}
}

func TestWorkerDispatchRequiresExplicitResume(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "pause", "/pause")
	if err := test.reconciler.Dispatch(test.ctx, model.Turn{TurnID: "job", RoomID: "room",
		RoleID: "worker-one", Trigger: "dispatch", CauseID: "cause", Prompt: "work"}); err == nil {
		t.Fatal("dispatch resumed a paused room")
	}
	if turns := test.turns(t); len(turns) != 0 {
		t.Fatal("paused dispatch created a turn", turns)
	}
	test.ingest(t, "resume", "/resume")
	test.dispatch(t, "job", "worker-one", "cause")
	start := nextStart(t, peer)
	room, err := test.database.Room(test.ctx, "room")
	if err != nil || room.Status != "active" || start.TurnID != "job" {
		t.Fatal(room, start, err)
	}
}
