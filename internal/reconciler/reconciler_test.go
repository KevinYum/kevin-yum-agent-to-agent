package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type harness struct {
	reconciler *Reconciler
	database   *store.Store
	transport  *broker.Broker
	server     *httptest.Server
	ctx        context.Context
}

type testPeer struct {
	connection *websocket.Conn
	starts     chan model.Start
	cancels    chan model.Envelope
	acks       chan model.Envelope
}

func setup(t *testing.T, budget int, configure ...func(*Reconciler)) *harness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	database, err := store.Open(ctx, filepath.Join(t.TempDir(), "a2a.db"))
	if err != nil {
		t.Fatal(err)
	}
	err = database.Write(ctx, func(transaction *store.Tx) error {
		if err := transaction.PutRoom(model.Room{RoomID: "room", Slug: "test", ChatID: "chat", Kind: "task", Status: "active"}); err != nil {
			return err
		}
		for _, role := range []string{"coordinator", "worker-one", "worker-two", "worker-review"} {
			roleType := "worker"
			if role == "coordinator" {
				roleType = "coordinator"
			}
			if err := transaction.PutAgent(model.Agent{RoomID: "room", RoleID: role, RoleType: roleType, Node: "mac",
				Runner: "agy", Workdir: "/work/" + role, StepIndex: -1, Enabled: true, Readonly: role == "worker-review"}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	transport, _ := broker.New([]model.NodeConfig{{Name: "mac", Token: "mac"}, {Name: "boe-cn", Token: "boe"}})
	reconciler := New(database, transport, "owner")
	reconciler.Budget = budget
	for _, apply := range configure {
		apply(reconciler)
	}
	server := httptest.NewServer(transport)
	done := make(chan error, 1)
	go func() { done <- reconciler.Run(ctx) }()
	t.Cleanup(func() { transport.Close(); cancel(); <-done; server.Close(); database.Close() })
	return &harness{reconciler: reconciler, database: database, transport: transport, server: server, ctx: ctx}
}

func TestManualPauseClearsStaleNeedInputAndDoneState(t *testing.T) {
	for _, previous := range []string{"NEED_INPUT", "DONE_PAUSED"} {
		t.Run(previous, func(t *testing.T) {
			test := setup(t, 0)
			if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
				if err := transaction.SetMeta("room_state:room", previous); err != nil {
					return err
				}
				var jobs []job
				return test.reconciler.control(transaction, model.InboxEvent{RoomID: "room", MessageID: "manual-pause", Body: "/pause"}, &jobs)
			}); err != nil {
				t.Fatal(err)
			}
			var status, state string
			if err := test.database.ReadDB.QueryRow("SELECT status,(SELECT value FROM meta WHERE key='room_state:room') FROM rooms WHERE room_id='room'").Scan(&status, &state); err != nil {
				t.Fatal(err)
			}
			if status != "paused" || state != "PAUSED" {
				t.Fatal("manual pause retained automatic wait state", status, state)
			}
		})
	}
}

func TestMergeInputsClearsNeedInputOnlyForHumanReplies(t *testing.T) {
	for _, scenario := range []struct {
		status string
		state  string
	}{
		{status: "paused", state: "NEED_INPUT"},
		{status: "active", state: "NEED_INPUT"},
		{status: "paused", state: "PAUSED"},
		{status: "paused", state: "DONE_PAUSED"},
		{status: "paused", state: "SOLVED"},
		{status: "active", state: "ACTIVE"},
		{status: "closed", state: "NEED_INPUT"},
	} {
		for _, source := range []string{"human", "voice", "cli"} {
			t.Run(scenario.status+"/"+scenario.state+"/"+source, func(t *testing.T) {
				test := setup(t, 0)
				if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
					if _, err := transaction.Exec("UPDATE rooms SET status=? WHERE room_id='room'", scenario.status); err != nil {
						return err
					}
					if err := transaction.SetMeta("room_state:room", scenario.state); err != nil {
						return err
					}
					if _, err := transaction.InsertInbox(model.InboxEvent{MessageID: "reply", RoomID: "room", TargetRole: "coordinator",
						SenderOpenID: "owner", Source: source, Body: "Please continue with this answer."}); err != nil {
						return err
					}
					var jobs []job
					return test.reconciler.mergeInputs(transaction, &jobs)
				}); err != nil {
					t.Fatal(err)
				}
				wantStatus, wantState := scenario.status, scenario.state
				if source != "cli" && scenario.status != "closed" && scenario.state == "NEED_INPUT" {
					wantStatus, wantState = "active", "ACTIVE"
				}
				var status, state string
				if err := test.database.ReadDB.QueryRow("SELECT status,(SELECT value FROM meta WHERE key='room_state:room') FROM rooms WHERE room_id='room'").Scan(&status, &state); err != nil {
					t.Fatal(err)
				}
				if status != wantStatus || state != wantState {
					t.Fatalf("reply left status=%s state=%s; want status=%s state=%s", status, state, wantStatus, wantState)
				}
			})
		}
	}
}

func TestDrainingNodeLeavesNewTurnsQueuedUntilConverged(t *testing.T) {
	test := setup(t, 0)
	peer := test.peer(t, model.NodeHello{Draining: true, Version: "old"})
	test.dispatch(t, "upgrade-queued", "worker-one", "operator")
	turns := test.turns(t)
	if len(turns) != 1 || turns[0].Phase != model.Queued || turns[0].Reason != "waiting_upgrade" {
		t.Fatal(turns)
	}
	select {
	case start := <-peer.starts:
		t.Fatal("dispatched while draining", start)
	default:
	}
	test.transport.SetUpgrade("mac", "op", "", false, "")
	start := nextStart(t, peer)
	if start.TurnID != "upgrade-queued" {
		t.Fatal(start)
	}
	// An in-flight StartTurn racing drain is explicitly deferred, not failed.
	test.transport.SetUpgrade("mac", "op", "new", true, "")
	if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.Accepted, start.TurnID, start.SessionEpoch, map[string]bool{"deferred": true})); err != nil {
		t.Fatal(err)
	}
	turns = test.turns(t)
	if turns[0].Phase != model.Queued || turns[0].Reason != "waiting_upgrade" {
		t.Fatal(turns)
	}
	test.transport.SetUpgrade("mac", "op", "", false, "")
	if nextStart(t, peer).TurnID != start.TurnID {
		t.Fatal("deferred turn identity changed")
	}
}

func await(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (test *harness) peer(t *testing.T, inventory model.NodeHello) *testPeer {
	t.Helper()
	connection, _, err := websocket.Dial(test.ctx, "ws"+strings.TrimPrefix(test.server.URL, "http")+"?node=mac",
		&websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer mac"}}})
	if err != nil {
		t.Fatal(err)
	}
	peer := &testPeer{connection: connection, starts: make(chan model.Start, 50), cancels: make(chan model.Envelope, 100), acks: make(chan model.Envelope, 100)}
	t.Cleanup(func() { connection.CloseNow() })
	if err := wsjson.Write(test.ctx, connection, model.Wrap(model.Hello, "", 0, inventory)); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			var envelope model.Envelope
			if err := wsjson.Read(test.ctx, connection, &envelope); err != nil {
				return
			}
			switch envelope.Type {
			case model.StartTurn:
				var start model.Start
				if json.Unmarshal(envelope.Payload, &start) != nil {
					return
				}
				peer.starts <- start
			case model.CancelTurn:
				peer.cancels <- envelope
			case model.ResultAck:
				peer.acks <- envelope
			}
		}
	}()
	await(t, func() bool { return test.transport.Status("mac").State == model.Ready })
	return peer
}

func nextStart(t *testing.T, peer *testPeer) model.Start {
	t.Helper()
	select {
	case start := <-peer.starts:
		return start
	case <-time.After(5 * time.Second):
		t.Fatal("missing StartTurn")
		return model.Start{}
	}
}

func (test *harness) ingest(t *testing.T, id, body string) {
	t.Helper()
	if err := test.reconciler.Ingest(test.ctx, model.InboxEvent{MessageID: id, RoomID: "room", SenderOpenID: "owner", Source: "human", Body: body}); err != nil {
		t.Fatal(err)
	}
}

func (test *harness) finish(t *testing.T, start model.Start, phase model.Phase, evidence string, committed []string) {
	t.Helper()
	result := model.Result{TurnID: start.TurnID, SessionEpoch: start.SessionEpoch, Phase: phase, InputEvidence: evidence, CommittedInputIDs: committed,
		SessionID: "session", StepIndex: 12, Reply: "done"}
	if err := test.reconciler.Handle(test.ctx, start.Agent.Node, model.Wrap(model.TurnResult, start.TurnID, start.SessionEpoch, result)); err != nil {
		t.Fatal(err)
	}
}

func (test *harness) turns(t *testing.T) []model.Turn {
	t.Helper()
	var turns []model.Turn
	if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
		var err error
		turns, err = transaction.Turns("")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return turns
}

func (test *harness) dispatch(t *testing.T, id, role, cause string) {
	t.Helper()
	if err := test.reconciler.Dispatch(test.ctx, model.Turn{TurnID: id, RoomID: "room", RoleID: role, Trigger: "dispatch", CauseID: cause, Prompt: "work"}); err != nil {
		t.Fatal(err)
	}
}

func TestOfflineMergingRestoreAndIdempotentSettlement(t *testing.T) {
	test := setup(t, 20)
	test.ingest(t, "one", "first")
	test.ingest(t, "two", "second")
	test.ingest(t, "three", "third")
	test.ingest(t, "one", "duplicate")
	turns := test.turns(t)
	if len(turns) != 1 || turns[0].Phase != model.Queued || turns[0].Reason != "waiting_node" || len(turns[0].InputIDs) != 3 {
		t.Fatal(turns)
	}
	peer := test.peer(t, model.NodeHello{})
	start := nextStart(t, peer)
	if start.Prompt != coordinatorGuide+"\n\nfirst\n\nsecond\n\nthird" {
		t.Fatal(start)
	}
	test.finish(t, start, model.Succeeded, "Exact", start.InputIDs)
	test.finish(t, start, model.Succeeded, "Exact", start.InputIDs)
	var replies, health int
	if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE kind='reply'").Scan(&replies); err != nil {
		t.Fatal(err)
	}
	if err := test.database.ReadDB.QueryRow("SELECT SUM(turns) FROM model_health").Scan(&health); err != nil {
		t.Fatal(err)
	}
	if replies != 1 || health != 1 {
		t.Fatalf("replies=%d health=%d", replies, health)
	}
	if len(test.turns(t)) != 1 {
		t.Fatal("input was replayed")
	}
}

func TestPreemptionUsesOnlyTerminalCursor(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(map[bool]string{false: "uncommitted", true: "committed"}[committed], func(t *testing.T) {
			test := setup(t, 20)
			peer := test.peer(t, model.NodeHello{})
			test.ingest(t, "one", "first")
			first := nextStart(t, peer)
			test.ingest(t, "two", "second")
			if turn := test.turns(t)[0]; !turn.Preemptible || turn.Reason != "cancel_pending" {
				t.Fatal("agy preemption was deferred", turn)
			}
			test.ingest(t, "three", "third")
			select {
			case <-peer.cancels:
			case <-time.After(5 * time.Second):
				t.Fatal("no preemption")
			}
			var cursor []string
			if committed {
				cursor = first.InputIDs
			}
			test.finish(t, first, model.Interrupted, "Exact", cursor)
			second := nextStart(t, peer)
			expected := []string{"one", "two", "three"}
			if committed {
				expected = []string{"two", "three"}
			}
			if !reflect.DeepEqual(second.InputIDs, expected) {
				t.Fatalf("%v != %v", second.InputIDs, expected)
			}
			if second.Agent.SessionID != "session" || second.Agent.StepIndex != 12 {
				t.Fatal(second)
			}
			if !committed {
				turns := test.turns(t)
				if turns[len(turns)-1].ParentTurnID != first.TurnID {
					t.Fatal(turns)
				}
			}
		})
	}
}

func TestNewFencesLateResult(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "new", "/new")
	test.ingest(t, "three", "fresh")
	fresh := nextStart(t, peer)
	if fresh.SessionEpoch != 1 || fresh.Agent.SessionID != "" || !reflect.DeepEqual(fresh.InputIDs, []string{"three"}) {
		t.Fatal(fresh)
	}
	test.ingest(t, "new-again", "/new")
	test.ingest(t, "four", "fresh again")
	test.finish(t, fresh, model.Succeeded, "Exact", fresh.InputIDs)
	newest := nextStart(t, peer)
	if newest.SessionEpoch != 2 || newest.Agent.SessionID != "" {
		t.Fatal("old session polluted new epoch", newest)
	}
	turns := test.turns(t)
	for _, turn := range turns {
		if turn.TurnID == fresh.TurnID && turn.Reason != "stale_epoch" {
			t.Fatal(turn)
		}
	}
}

func TestNonAgyHumanMessagesQueueWithoutPreemptionOrLoss(t *testing.T) {
	for _, runner := range []string{"codex", "claude"} {
		t.Run(runner, func(t *testing.T) {
			test := setup(t, 20)
			if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
				_, err := transaction.Exec("UPDATE agents SET runner=? WHERE role_id='coordinator'", runner)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			peer := test.peer(t, model.NodeHello{})
			test.ingest(t, "one", "first")
			first := nextStart(t, peer)
			test.ingest(t, "two", "second")
			test.ingest(t, "three", "third")
			turns := test.turns(t)
			if len(turns) != 2 || turns[0].Phase != model.Running || turns[0].Preemptible ||
				turns[1].Phase != model.Queued || turns[1].Reason != "waiting_turn" || turns[1].Preemptible {
				t.Fatal(turns)
			}
			select {
			case cancel := <-peer.cancels:
				t.Fatal("non-agy was preempted", cancel)
			default:
			}
			test.finish(t, first, model.Succeeded, "Unknown", nil)
			second := nextStart(t, peer)
			if !reflect.DeepEqual(second.InputIDs, []string{"two", "three"}) || second.Prompt != "second\n\nthird" {
				t.Fatal("queued inputs lost or replayed", second)
			}
			test.finish(t, second, model.Succeeded, "Unknown", nil)
			if err := test.reconciler.Tick(test.ctx); err != nil {
				t.Fatal(err)
			}
			for _, turn := range test.turns(t) {
				if turn.Phase != model.Succeeded {
					t.Fatal("room remains locked", turn)
				}
			}
		})
	}
}

func TestWorkdirMutexReadonlyAndCallbackBudget(t *testing.T) {
	test := setup(t, 2, func(r *Reconciler) { r.CoalesceWindow = 80 * time.Millisecond })
	if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
		for _, role := range []string{"worker-one", "worker-two", "worker-review"} {
			agent, err := transaction.Agent("room", role)
			if err != nil {
				return err
			}
			agent.Workdir = "/shared/worktree"
			if err := transaction.PutAgent(agent); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	peer := test.peer(t, model.NodeHello{})
	test.dispatch(t, "worker1", "worker-one", "cause1")
	first := nextStart(t, peer)
	test.dispatch(t, "worker2", "worker-two", "cause2")
	test.dispatch(t, "review", "worker-review", "cause3")
	review := nextStart(t, peer)
	if review.TurnID != "review" {
		t.Fatal("writer mutex failed", review)
	}
	for _, turn := range test.turns(t) {
		if turn.TurnID == "worker2" && (turn.Phase != model.Queued || turn.Reason != "waiting_workdir") {
			t.Fatal(turn)
		}
	}
	test.finish(t, first, model.Succeeded, "Unknown", nil)
	starts := []model.Start{nextStart(t, peer), nextStart(t, peer)}
	var callback model.Start
	for _, start := range starts {
		if start.Agent.RoleType == "coordinator" {
			callback = start
		}
	}
	if callback.TurnID == "" {
		t.Fatal("missing worker callback", starts)
	}
	test.finish(t, first, model.Succeeded, "Unknown", nil)
	var count int
	if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM turns WHERE parent_turn_id=?", first.TurnID).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	test.dispatch(t, "over-budget", "worker-one", "cause1")
	var status string
	if err := test.database.ReadDB.QueryRow("SELECT status FROM rooms WHERE room_id='room'").Scan(&status); err != nil || status != "paused" {
		t.Fatal(status, err)
	}
	if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM events WHERE kind='BudgetExceeded'").Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
}

func TestNonHumanNotPreemptedPersistentVoiceAndOwner(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
		room, err := transaction.Room("room")
		if err != nil {
			return err
		}
		room.Persistent = true
		return transaction.PutRoom(room)
	}); err != nil {
		t.Fatal(err)
	}
	test.dispatch(t, "auto", "coordinator", "cause")
	start := nextStart(t, peer)
	test.ingest(t, "human", "hello")
	test.ingest(t, "stop", "/stop")
	if err := test.reconciler.Ingest(test.ctx, model.InboxEvent{MessageID: "foreign", RoomID: "room", SenderOpenID: "stranger", Source: "human", Body: "/close"}); err != nil {
		t.Fatal(err)
	}
	if err := test.reconciler.Ingest(test.ctx, model.InboxEvent{MessageID: "voice", RoomID: "room", SenderOpenID: "owner", Source: "voice", Body: "/close"}); err != nil {
		t.Fatal(err)
	}
	select {
	case envelope := <-peer.cancels:
		t.Fatal("ordinary human or protected command preempted automatic turn", envelope)
	default:
	}
	test.finish(t, start, model.Succeeded, "Unknown", nil)
	human := nextStart(t, peer)
	if human.Prompt != "hello\n\n/close" {
		t.Fatal(human)
	}
	var status string
	if err := test.database.ReadDB.QueryRow("SELECT status FROM rooms").Scan(&status); err != nil || status != "active" {
		t.Fatal(status, err)
	}
	test.ingest(t, "pause", "/pause")
	select {
	case <-peer.cancels:
	case <-time.After(5 * time.Second):
		t.Fatal("pause must cancel")
	}
	test.finish(t, human, model.Interrupted, "Exact", human.InputIDs)
	test.ingest(t, "paused-human", "answer while paused")
	paused := nextStart(t, peer)
	if paused.Prompt != "answer while paused" {
		t.Fatal(paused)
	}
}

func TestLeaseLossAndReconnectNeverRestartRunning(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "one", "hello")
	start := nextStart(t, peer)
	test.transport.Disconnect("mac")
	await(t, func() bool { return test.transport.Status("mac").State == model.NotReady })
	for range 3 {
		if err := test.reconciler.Tick(test.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if turns := test.turns(t); len(turns) != 1 || turns[0].Phase != model.Running {
		t.Fatal(turns)
	}
	reconnected := test.peer(t, model.NodeHello{RunningTurns: []model.RunningTurn{{TurnID: start.TurnID, SessionEpoch: start.SessionEpoch}}})
	if err := test.reconciler.Tick(test.ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case received := <-reconnected.starts:
		t.Fatal("running turn restarted", received)
	default:
	}
	test.finish(t, start, model.Succeeded, "Exact", start.InputIDs)
}

func TestPendingRestartWaitsForRequestingTurn(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "one", "restart after me")
	start := nextStart(t, peer)
	if err := test.reconciler.PendingRestart(test.ctx, start.TurnID); err != nil {
		t.Fatal(err)
	}
	test.ingest(t, "two", "wait")
	select {
	case <-test.reconciler.RestartReady:
		t.Fatal("restarted before requesting turn finished")
	default:
	}
	test.finish(t, start, model.Succeeded, "Exact", start.InputIDs)
	select {
	case <-test.reconciler.RestartReady:
	case <-time.After(5 * time.Second):
		t.Fatal("restart not ready")
	}
	var marker string
	if err := test.database.ReadDB.QueryRow("SELECT value FROM meta WHERE key='pending_restart'").Scan(&marker); err != nil || marker != "ready" {
		t.Fatal(marker, err)
	}
	select {
	case start := <-peer.starts:
		t.Fatal("dispatched while pending restart", start)
	default:
	}
}

func TestRefusalClearsSessionWithoutRetryAndTimersPause(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "one", "request")
	start := nextStart(t, peer)
	result := model.Result{TurnID: start.TurnID, Phase: model.Failed, Reason: "claude_safeguard_refusal", ClearSession: true, InputEvidence: "Unknown"}
	if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, start.TurnID, 0, result)); err != nil {
		t.Fatal(err)
	}
	if err := test.reconciler.Tick(test.ctx); err != nil {
		t.Fatal(err)
	}
	if len(test.turns(t)) != 1 {
		t.Fatal("refusal retried")
	}
	if err := test.database.Write(test.ctx, func(transaction *store.Tx) error {
		agent, err := transaction.Agent("room", "coordinator")
		if err != nil {
			return err
		}
		if agent.SessionID != "" {
			t.Fatal(agent)
		}
		return transaction.PutTimer(model.Timer{ID: "timer", RoomID: "room", RoleID: "coordinator", CauseID: "timer-cause", Body: "scheduled", DueAt: time.Now().Unix(), Remaining: 2, Interval: 300})
	}); err != nil {
		t.Fatal(err)
	}
	if err := test.reconciler.Tick(test.ctx); err != nil {
		t.Fatal(err)
	}
	timed := nextStart(t, peer)
	if timed.Prompt != coordinatorGuide+"\n\nscheduled" {
		t.Fatal(timed)
	}
	test.ingest(t, "pause", "/pause")
	var count int
	if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM timers").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}

func TestCoordinatorGuideAndMultipleNextTargets(t *testing.T) {
	test := setup(t, 20)
	test.reconciler.AdminSocket = "/hub/admin.sock"
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "human", "do the work")
	start := nextStart(t, peer)
	if start.TimeoutSeconds != 900 || start.AdminSocket != "/hub/admin.sock" ||
		start.Prompt != coordinatorGuide+"\n\ndo the work" || len(strings.Split(coordinatorGuide, "\n")) > 9 {
		t.Fatal(start)
	}
	result := model.Result{TurnID: start.TurnID, Phase: model.Succeeded, InputEvidence: "Exact",
		CommittedInputIDs: start.InputIDs, SessionID: "coordinator-session",
		Reply: "NEXT_TARGET: @worker-one\nNEXT_TARGET: @worker-two @worker-one"}
	for range 2 {
		if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, start.TurnID, 0, result)); err != nil {
			t.Fatal(err)
		}
	}
	seen := make(map[string]bool)
	for range 2 {
		child := nextStart(t, peer)
		seen[child.Agent.RoleID] = true
		if child.TimeoutSeconds != 0 || child.Prompt != "" || child.AdminSocket != "" {
			t.Fatal(child)
		}
	}
	if !seen["worker-one"] || !seen["worker-two"] {
		t.Fatal(seen)
	}
	var raw string
	if err := test.database.ReadDB.QueryRow("SELECT payload_json FROM outbox WHERE kind='reply'").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var reply string
	if err := json.Unmarshal([]byte(raw), &reply); err != nil || reply != "已派发给 worker-one, worker-two 执行，完成后自动汇报。" {
		t.Fatal(reply, err)
	}
	for _, turn := range test.turns(t) {
		if turn.Trigger == "dispatch" && (turn.CauseID != "human" || turn.ParentTurnID != start.TurnID) {
			t.Fatal(turn)
		}
	}
	test.ingest(t, "followup", "more")
	resumed := nextStart(t, peer)
	if resumed.Prompt != "more" || resumed.Agent.SessionID != "coordinator-session" {
		t.Fatal("guide repeated on resume", resumed)
	}
}

func TestNextTargetPromptDoesNotAccumulateWorkerResults(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.dispatch(t, "worker-turn", "worker-one", "cause")
	worker := nextStart(t, peer)
	for range 3 {
		test.finish(t, worker, model.Succeeded, "Unknown", nil)
		coordinator := nextStart(t, peer)
		if !strings.Contains(coordinator.Prompt, "[WORKER_RESULT]") {
			t.Fatal(coordinator)
		}
		result := model.Result{TurnID: coordinator.TurnID, Phase: model.Succeeded, InputEvidence: "Unknown",
			Reply: "TASK_STATE: ACTIVE\nNEXT_TARGET: @worker-one\nnext step"}
		if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, coordinator.TurnID, 0, result)); err != nil {
			t.Fatal(err)
		}
		worker = nextStart(t, peer)
		if worker.Prompt != "next step" {
			t.Fatal("worker prompt accumulated history or control lines", worker)
		}
	}
}

func TestPausedRoomRejectsDispatchAndWorkerCallbacks(t *testing.T) {
	for _, phase := range []model.Phase{model.Succeeded, model.Failed, model.Interrupted} {
		t.Run(string(phase), func(t *testing.T) {
			test := setup(t, 20)
			peer := test.peer(t, model.NodeHello{})
			test.dispatch(t, "worker-turn", "worker-one", "cause")
			start := nextStart(t, peer)
			test.ingest(t, "pause", "/pause")
			for _, role := range []string{"coordinator", "worker-one"} {
				err := test.reconciler.Dispatch(test.ctx, model.Turn{TurnID: "paused-" + role, RoomID: "room",
					RoleID: role, Trigger: "dispatch", CauseID: "cause", Prompt: "work"})
				if err == nil || !strings.Contains(err.Error(), "paused") {
					t.Fatal("dispatch ignored pause", role, err)
				}
			}
			test.finish(t, start, phase, "Unknown", nil)
			turns := test.turns(t)
			if len(turns) != 1 || turns[0].Result == nil || turns[0].Phase != phase {
				t.Fatal("worker result queued a callback in paused room", turns)
			}
			room, err := test.database.Room(test.ctx, "room")
			if err != nil || room.Status != "paused" {
				t.Fatal("room was unpaused", room, err)
			}
		})
	}
}

func TestPausedNextTargetStillSettlesCoordinator(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "human", "work")
	start := nextStart(t, peer)
	result := model.Result{TurnID: start.TurnID, Phase: model.Succeeded, InputEvidence: "Unknown",
		Reply: "TASK_STATE: NEED_INPUT\nNEXT_TARGET: @worker-one\nplease confirm"}
	if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, start.TurnID, 0, result)); err != nil {
		t.Fatal(err)
	}
	turns := test.turns(t)
	if len(turns) != 1 || turns[0].Phase != model.Succeeded {
		t.Fatal("NEXT_TARGET rolled back settlement", turns)
	}
	room, err := test.database.Room(test.ctx, "room")
	if err != nil || room.Status != "paused" {
		t.Fatal("NEXT_TARGET unpaused room", room, err)
	}
}

func TestInvalidNextTargetDoesNotBreakSettlementOrExposeControl(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.ingest(t, "human", "request")
	start := nextStart(t, peer)
	result := model.Result{TurnID: start.TurnID, Phase: model.Succeeded, InputEvidence: "Exact",
		Reply: "TASK_STATE: NEED_INPUT\nNEXT_TARGET: @coordinator\nNEXT_TARGET: @worker-absent"}
	if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, start.TurnID, 0, result)); err != nil {
		t.Fatal(err)
	}
	turns := test.turns(t)
	if len(turns) != 1 || turns[0].Phase != model.Succeeded {
		t.Fatal(turns)
	}
	var raw string
	if err := test.database.ReadDB.QueryRow("SELECT payload_json FROM outbox WHERE kind='reply'").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(raw, "NEXT_TARGET:") || !strings.Contains(raw, "未派发给") || !strings.Contains(raw, "TASK_STATE: NEED_INPUT") {
		t.Fatal(raw)
	}
}

func TestWorkerCallbacksPreserveEveryTerminalOutcome(t *testing.T) {
	for _, outcome := range []struct {
		phase  model.Phase
		reason string
		reply  string
	}{
		{model.Succeeded, "", ""},
		{model.Failed, "turn_timeout", "partial output"},
		{model.Failed, "cancelled", "failure is not a clean interruption"},
		{model.Interrupted, "node_crashed", ""},
		{model.Interrupted, "turn_timeout", ""},
		{model.Interrupted, "unrecognized", ""},
		{model.Interrupted, "cancelled", "partial output"},
	} {
		t.Run(string(outcome.phase)+outcome.reason, func(t *testing.T) {
			test := setup(t, 20)
			peer := test.peer(t, model.NodeHello{})
			test.dispatch(t, "worker-turn", "worker-one", "cause")
			start := nextStart(t, peer)
			result := model.Result{TurnID: start.TurnID, Phase: outcome.phase, Reason: outcome.reason,
				Reply: outcome.reply, InputEvidence: "Unknown"}
			if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, start.TurnID, 0, result)); err != nil {
				t.Fatal(err)
			}
			callback := nextStart(t, peer)
			expected := "[WORKER_RESULT] role=worker-one phase=" + string(outcome.phase) + " reason=" + outcome.reason + "\n" + outcome.reply
			if callback.Agent.RoleID != "coordinator" || callback.Prompt != coordinatorGuide+"\n\n"+expected {
				t.Fatal(callback)
			}
			wantAlert := outcome.phase == model.Failed || (outcome.phase == model.Interrupted && outcome.reason != "cancelled")
			var alerts int
			if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE kind='alert' AND turn_id=?", start.TurnID).Scan(&alerts); err != nil {
				t.Fatal(err)
			}
			if (alerts > 0) != wantAlert {
				t.Fatalf("ordinary cancellation must not alert, real failures must: %s %s alerts=%d", outcome.phase, outcome.reason, alerts)
			}
			if wantAlert {
				var payload string
				if err := test.database.ReadDB.QueryRow("SELECT payload_json FROM outbox WHERE kind='alert'").Scan(&payload); err != nil {
					t.Fatal(err)
				}
				var alert map[string]string
				if err := json.Unmarshal([]byte(payload), &alert); err != nil || alert["role_id"] != "worker-one" ||
					alert["turn_id"] != start.TurnID || alert["phase"] != string(outcome.phase) || alert["reason"] != outcome.reason ||
					alert["tag"] != "ROLE_ERROR" || alert["color"] != "red" || alert["to_role"] != "user" {
					t.Fatal(alert, err)
				}
			}
		})
	}
}

func TestBudgetDefaultEnvAndZeroUnlimited(t *testing.T) {
	t.Setenv("A2A_AUTO_BUDGET", "")
	if got := defaultBudget(); got != 1000 {
		t.Fatalf("defaultBudget=%d want 1000", got)
	}
	t.Setenv("A2A_AUTO_BUDGET", "0")
	if got := defaultBudget(); got != 0 {
		t.Fatalf("defaultBudget env=0 got %d", got)
	}
	test := setup(t, 0)
	for index := range 5 {
		test.dispatch(t, fmt.Sprintf("unlimited-%d", index), "worker-one", "cause-unlimited")
	}
	var status string
	if err := test.database.ReadDB.QueryRow("SELECT status FROM rooms WHERE room_id='room'").Scan(&status); err != nil || status != "active" {
		t.Fatalf("budget=0 paused room: %s %v", status, err)
	}
	t.Setenv("A2A_WORKER_TIMEOUT_SECONDS", "")
	if got := defaultWorkerTimeout(); got != 0 {
		t.Fatalf("defaultWorkerTimeout=%d want 0", got)
	}
	t.Setenv("A2A_WORKER_TIMEOUT_SECONDS", "3600")
	if got := defaultWorkerTimeout(); got != 3600 {
		t.Fatalf("defaultWorkerTimeout env=3600 got %d", got)
	}
}

// Offline turns must remain queued without emitting the old NotReady group warning.
func TestOfflineQueueDoesNotWarnRegression(t *testing.T) {
	h := newWorkflowHarness(t, workerSpec())
	h.write(func(tx *store.Tx) error {
		if _, err := tx.Exec("DELETE FROM workflows"); err != nil {
			return err
		}
		if err := tx.PutTurn(model.Turn{TurnID: "offline", RoomID: "room", RoleID: "coordinator",
			Trigger: "human", Phase: model.Queued}); err != nil {
			return err
		}
		var jobs []job
		return h.control.reconcile(tx, map[string]model.NodeStatus{
			"mac": {State: model.NotReady, StateChangedAt: time.Now().Add(-time.Hour)},
		}, &jobs)
	})
	if cards := h.outbox("status_card"); len(cards) != 0 {
		t.Fatalf("offline queue emitted %d group warning(s)", len(cards))
	}
}

func TestNotReadyWaitsSilentlyAndResumes(t *testing.T) {
	test := setup(t, 20)
	test.ingest(t, "m1", "hello during restart")
	for range 3 {
		if err := test.reconciler.Tick(test.ctx); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := test.database.ReadDB.QueryRow("SELECT COUNT(*) FROM outbox WHERE kind IN ('status_card','alert')").Scan(&count); err != nil || count != 0 {
			t.Fatal("offline queue produced a group warning", count, err)
		}
		turns := test.turns(t)
		if len(turns) != 1 || turns[0].Phase != model.Queued || turns[0].Reason != "waiting_node" {
			t.Fatal(turns)
		}
	}
	peer := test.peer(t, model.NodeHello{})
	if start := nextStart(t, peer); len(start.InputIDs) != 1 || start.InputIDs[0] != "m1" {
		t.Fatal("queued input lost on reconnect", start)
	}
}

func TestInterruptedWorkerWithoutInputsDoesNotDeadlockRole(t *testing.T) {
	test := setup(t, 20)
	peer := test.peer(t, model.NodeHello{})
	test.dispatch(t, "w1", "worker-one", "cause-1")
	first := nextStart(t, peer)
	// Node restart interrupts worker with InputEvidence=Unknown and zero human inbox inputs.
	result := model.Result{TurnID: first.TurnID, Phase: model.Interrupted, Reason: "node_crashed", InputEvidence: "Unknown"}
	if err := test.reconciler.Handle(test.ctx, "mac", model.Wrap(model.TurnResult, first.TurnID, 0, result)); err != nil {
		t.Fatal(err)
	}
	// Drain coordinator callback turn.
	cb := nextStart(t, peer)
	test.finish(t, cb, model.Succeeded, "Exact", nil)
	// Dispatching a new turn to the same worker must start immediately without waiting for /new.
	test.ingest(t, "resume", "/resume")
	test.dispatch(t, "w2", "worker-one", "cause-2")
	second := nextStart(t, peer)
	if second.TurnID != "w2" || second.Agent.RoleID != "worker-one" {
		t.Fatalf("expected worker-one to start w2 immediately, got %+v", second)
	}
	test.finish(t, second, model.Succeeded, "Exact", nil)
}

// CLI relays used to acquire human provenance by merging into the same queued turn.
func TestMergeInputsSeparatesCLIFromHumanAndVoice(t *testing.T) {
	for _, first := range []string{"human", "voice", "cli"} {
		for _, queued := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/queued=%t", first, queued), func(t *testing.T) {
				h := newWorkflowHarness(t, model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "coordinator"}}})
				order := []string{first}
				for _, source := range []string{"human", "voice", "cli"} {
					if source != first {
						order = append(order, source)
					}
				}
				for index, source := range order {
					h.write(func(tx *store.Tx) error {
						_, err := tx.InsertInbox(model.InboxEvent{MessageID: source, RoomID: "room", TargetRole: "coordinator",
							Source: source, Body: source + " text", CreatedAt: int64(index + 1)})
						if err != nil {
							return err
						}
						if queued || index == len(order)-1 {
							var jobs []job
							return h.control.mergeInputs(tx, &jobs)
						}
						return nil
					})
				}
				h.write(func(tx *store.Tx) error {
					turns, err := tx.Turns("WHERE phase='Queued'")
					if err != nil || len(turns) != 2 {
						t.Fatal("origins not kept in separate turns", turns, err)
					}
					for _, turn := range turns {
						if reflect.DeepEqual(turn.InputIDs, []string{"cli"}) {
							if turn.Prompt != "cli text" {
								t.Fatal(turn)
							}
						} else if len(turn.InputIDs) != 2 || !strings.Contains(turn.Prompt, "human text") ||
							!strings.Contains(turn.Prompt, "voice text") || strings.Contains(turn.Prompt, "cli text") {
							t.Fatal("mixed or lost inputs", turn)
						}
					}
					return nil
				})
			})
		}
	}
}
