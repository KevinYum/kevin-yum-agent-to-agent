package reconciler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"github.com/google/uuid"
)

type request struct {
	kind     string
	inbox    model.InboxEvent
	turn     model.Turn
	node     string
	envelope model.Envelope
	job      job
	failure  error
	reply    chan error
}

type job struct {
	kind  model.MessageType
	start model.Start
}

type Reconciler struct {
	Store               *store.Store
	Broker              *broker.Broker
	OwnerOpenID         string
	AdminSocket         string
	Budget              int
	WorkerCheckInterval time.Duration
	CoalesceWindow      time.Duration
	Now                 func() time.Time
	RestartReady        chan struct{}
	requests            chan request
	wake                chan struct{}
	stopped             chan struct{}
}

func defaultWorkerTimeout() int {
	if raw := strings.TrimSpace(os.Getenv("A2A_WORKER_TIMEOUT_SECONDS")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed >= 0 {
			return parsed
		}
	}
	return 0
}

func defaultBudget() int {
	if raw := strings.TrimSpace(os.Getenv("A2A_AUTO_BUDGET")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			return parsed
		}
	}
	return 1000
}

func New(database *store.Store, transport *broker.Broker, owner string) *Reconciler {
	reconciler := &Reconciler{Store: database, Broker: transport, OwnerOpenID: owner, Budget: defaultBudget(),
		CoalesceWindow:      defaultCoalesceWindow,
		WorkerCheckInterval: defaultWorkerCheckInterval(),
		RestartReady:        make(chan struct{}, 1), requests: make(chan request, 128), wake: make(chan struct{}, 1), stopped: make(chan struct{})}
	transport.Handle = reconciler.Handle
	transport.Changed = reconciler.Wake
	return reconciler
}

func (reconciler *Reconciler) Wake() {
	select {
	case reconciler.wake <- struct{}{}:
	default:
	}
}

func (reconciler *Reconciler) call(ctx context.Context, input request) error {
	input.reply = make(chan error, 1)
	select {
	case reconciler.requests <- input:
	case <-reconciler.stopped:
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-input.reply:
		return err
	case <-reconciler.stopped:
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (reconciler *Reconciler) Ingest(ctx context.Context, event model.InboxEvent) error {
	return reconciler.call(ctx, request{kind: "inbox", inbox: event})
}

func (reconciler *Reconciler) Dispatch(ctx context.Context, turn model.Turn) error {
	return reconciler.call(ctx, request{kind: "dispatch", turn: turn})
}

func (reconciler *Reconciler) Cancel(ctx context.Context, roomID, turnID, roleID, reason string) error {
	return reconciler.call(ctx, request{kind: "cancel", turn: model.Turn{RoomID: roomID, TurnID: turnID, RoleID: roleID, Reason: reason}})
}

func (reconciler *Reconciler) Tick(ctx context.Context) error {
	return reconciler.call(ctx, request{kind: "tick"})
}

func (reconciler *Reconciler) PendingRestart(ctx context.Context, turnID string) error {
	return reconciler.call(ctx, request{kind: "restart", turn: model.Turn{TurnID: turnID}})
}

func (reconciler *Reconciler) Handle(ctx context.Context, node string, envelope model.Envelope) error {
	return reconciler.call(ctx, request{kind: "node", node: node, envelope: envelope})
}

func (reconciler *Reconciler) Run(ctx context.Context) error {
	defer close(reconciler.stopped)
	if err := reconciler.Store.Write(ctx, func(transaction *store.Tx) error {
		pending, err := transaction.Meta("pending_restart")
		if err != nil {
			return err
		}
		if pending == "ready" {
			if err := transaction.SetMeta("pending_restart", ""); err != nil {
				return err
			}
		}
		return addEvent(transaction, "", "", "HubRestarted", nil)
	}); err != nil {
		return err
	}
	work := make(chan job)
	workerContext, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	for range 4 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-workerContext.Done():
					return
				case task := <-work:
					var err error
					if task.kind == model.StartTurn {
						err = reconciler.Broker.Start(workerContext, task.start)
					} else {
						err = reconciler.Broker.Cancel(workerContext, task.start.Agent.Node, task.start.TurnID, task.start.SessionEpoch)
					}
					if err != nil {
						select {
						case reconciler.requests <- request{kind: "io_error", job: task, failure: err}:
						case <-workerContext.Done():
							return
						}
					}
				}
			}
		}()
	}
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	callbackTimer := time.NewTimer(time.Hour)
	callbackTimer.Stop()
	defer callbackTimer.Stop()
	var callbackDeadline time.Time
	var backlog []job
	previous := make(map[string]model.Readiness)
	reconciler.Wake()
	for {
		var output chan job
		var next job
		if len(backlog) != 0 {
			output, next = work, backlog[0]
		}
		var input request
		var callbackWake <-chan time.Time
		if !callbackDeadline.IsZero() {
			callbackTimer.Reset(max(0, callbackDeadline.Sub(reconciler.now())))
			callbackWake = callbackTimer.C
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case output <- next:
			backlog = backlog[1:]
			continue
		case input = <-reconciler.requests:
		case <-reconciler.wake:
		case <-ticker.C:
		case <-callbackWake:
		}
		callbackTimer.Stop()
		states := reconciler.Broker.States()
		var decisions []job
		restartReady := false
		var rejected error
		var nextCallbackDeadline time.Time
		err := reconciler.Store.Write(ctx, func(transaction *store.Tx) error {
			for name, status := range states {
				old, exists := previous[name]
				if (exists && old != status.State) || (!exists && status.State == model.Ready) {
					if err := addEvent(transaction, "", "", "Node"+string(status.State), name); err != nil {
						return err
					}
				}
			}
			if err := reconciler.apply(transaction, input, &decisions); err != nil {
				if input.kind != "dispatch" || !errors.Is(err, errWorkflowDispatch) {
					return err
				}
				// Keep the draft reminder while returning the rejection to the caller.
				rejected = err
			}
			if err := reconciler.controls(transaction, &decisions); err != nil {
				return err
			}
			var err error
			nextCallbackDeadline, err = reconciler.reconcileCallbacks(transaction)
			if err != nil {
				return err
			}
			if err := reconciler.reconcile(transaction, states, &decisions); err != nil {
				return err
			}
			pending, err := transaction.Meta("pending_restart")
			if err != nil {
				return err
			}
			if strings.HasPrefix(pending, "waiting:") {
				turn, err := transaction.Turn(strings.TrimPrefix(pending, "waiting:"))
				if err != nil {
					return err
				}
				if turn.Phase.Terminal() {
					if err = transaction.SetMeta("pending_restart", "ready"); err != nil {
						return err
					}
					restartReady = true
				}
			} else {
				restartReady = pending == "ready"
			}
			return transaction.CleanupEvents(time.Now())
		})
		if err == nil {
			callbackDeadline = nextCallbackDeadline
			backlog = append(backlog, decisions...)
			for name, status := range states {
				previous[name] = status.State
			}
			if restartReady {
				select {
				case reconciler.RestartReady <- struct{}{}:
				default:
				}
			}
		}
		if input.reply != nil {
			if err == nil {
				err = rejected
			}
			input.reply <- err
		} else if err != nil {
			return err
		}
	}
}

func addEvent(transaction *store.Tx, roomID, turnID, kind string, payload any) error {
	data, _ := json.Marshal(payload)
	return transaction.AddEvent(model.Event{ID: uuid.NewString(), RoomID: roomID, TurnID: turnID,
		Kind: kind, Payload: data, CreatedAt: time.Now().Unix()})
}

func workerRoleFromPrompt(prompt string) string {
	line, _, _ := strings.Cut(prompt, "\n")
	if !strings.HasPrefix(line, "[WORKER_RESULT]") {
		return ""
	}
	for _, field := range strings.Fields(line) {
		if role, ok := strings.CutPrefix(field, "role="); ok && role != "" {
			return role
		}
	}
	return ""
}

func replyNotice(transaction *store.Tx, turn model.Turn, reply string, decision ReportingDecision) error {
	reply = sanitizeModelReply(reply)
	data, _ := json.Marshal(reply)
	parsed, _ := ParseReplyMeta(reply)
	metaMap := map[string]any{}
	if parsed.State == "DONE_PAUSED" {
		metaMap["card_kind"] = "done"
		metaMap["solve_on_ack"] = true
	} else if parsed.State == "NEED_INPUT" {
		metaMap["card_kind"] = "gate"
	} else if decision.Milestone {
		metaMap["card_kind"] = "milestone"
	} else {
		switch turn.Trigger {
		case "timer":
			metaMap["card_kind"] = "patrol"
		case "dispatch", "dispatch_result":
			kind, fallbackTitle := "worker_report", workerRoleFromPrompt(turn.Prompt)
			var parent model.Turn
			if turn.ParentTurnID != "" {
				parent, _ = transaction.Turn(turn.ParentTurnID)
			}
			if turn.Trigger == "dispatch" && (parent.TurnID == "" || parent.RoleID == "coordinator") {
				break
			}
			if parent.Trigger == "timer" {
				kind = "patrol"
			}
			if parent.RoleID != "" {
				fallbackTitle = parent.RoleID
			}
			if parent.WorkflowNodeID != "" {
				if wf, wfErr := transaction.Workflow(turn.RoomID); wfErr == nil {
					for _, node := range wf.Spec.Nodes {
						if node.ID == parent.WorkflowNodeID && node.Title != "" {
							fallbackTitle = node.Title
							break
						}
					}
				}
			}
			metaMap["card_kind"] = kind
			if parsed.CardTitle == "" && fallbackTitle != "" {
				metaMap["title"] = workflow.Truncate(fallbackTitle, 24)
			}
		}
	}
	var meta json.RawMessage
	if len(metaMap) > 0 {
		meta, _ = json.Marshal(metaMap)
	}
	return transaction.PutOutbox(model.OutboxItem{OutboxID: uuid.NewString(), RoomID: turn.RoomID, TurnID: turn.TurnID,
		Kind: "reply", FeishuUUID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(turn.TurnID+":reply")).String(), Payload: data, Meta: meta, State: "pending"})
}

func notice(transaction *store.Tx, roomID, turnID, kind, key string, payload any) error {
	data, _ := json.Marshal(payload)
	var meta json.RawMessage
	if text, ok := payload.(string); ok && kind == "reply" {
		if parsed, _ := ParseReplyMeta(text); parsed.State == "DONE_PAUSED" {
			meta = json.RawMessage(`{"card_kind":"done","solve_on_ack":true}`)
		}
	}
	return transaction.PutOutbox(model.OutboxItem{OutboxID: uuid.NewString(), RoomID: roomID, TurnID: turnID,
		Kind: kind, FeishuUUID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(turnID+":"+key)).String(), Payload: data, Meta: meta, State: "pending"})
}

func (reconciler *Reconciler) apply(transaction *store.Tx, input request, jobs *[]job) error {
	switch input.kind {
	case "inbox":
		event := input.inbox
		if event.CreatedAt == 0 {
			event.CreatedAt = time.Now().UnixMilli()
		}
		if event.TargetRole == "" {
			event.TargetRole = "coordinator"
		}
		if event.SenderOpenID != reconciler.OwnerOpenID || reconciler.OwnerOpenID == "" {
			event.State = "superseded"
		} else {
			event.State = "pending"
		}
		inserted, err := transaction.InsertInbox(event)
		if err != nil || !inserted || event.State != "pending" {
			return err
		}
	case "dispatch":
		return reconciler.dispatch(transaction, input.turn)
	case "cancel":
		return reconciler.cancelRequestedTurn(transaction, input.turn, jobs)
	case "restart":
		if input.turn.TurnID == "" {
			return transaction.SetMeta("pending_restart", "ready")
		}
		if _, err := transaction.Turn(input.turn.TurnID); err != nil {
			return err
		}
		return transaction.SetMeta("pending_restart", "waiting:"+input.turn.TurnID)
	case "io_error":
		turn, err := transaction.Turn(input.job.start.TurnID)
		if err != nil {
			return err
		}
		if turn.Phase != model.Running || turn.Result != nil {
			return nil
		}
		if input.job.kind == model.StartTurn && turn.Reason == "dispatching" {
			if errors.Is(input.failure, broker.ErrNotReady) {
				turn.Phase, turn.Reason = model.Queued, "waiting_node"
			} else {
				turn.Reason = "Unknown"
			}
			if err := transaction.PutTurn(turn); err != nil {
				return err
			}
			if turn.Phase == model.Queued {
				return addEvent(transaction, turn.RoomID, turn.TurnID, "DeliveryDeferred", input.failure.Error())
			}
		}
		return addEvent(transaction, turn.RoomID, turn.TurnID, "DeliveryUnknown", input.failure.Error())
	case "node":
		switch input.envelope.Type {
		case model.Hello:
			var inventory model.NodeHello
			if err := json.Unmarshal(input.envelope.Payload, &inventory); err != nil {
				return err
			}
			for _, result := range inventory.Results {
				if err := reconciler.result(transaction, input.node, result); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						if err := addEvent(transaction, "", result.TurnID, "UnknownNodeTurn", input.node); err != nil {
							return err
						}
						continue
					}
					return err
				}
			}
			for _, running := range inventory.RunningTurns {
				turn, err := assigned(transaction, input.node, running.TurnID, running.SessionEpoch)
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						if err := addEvent(transaction, "", running.TurnID, "UnknownNodeTurn", input.node); err != nil {
							return err
						}
						continue
					}
					return err
				}
				if turn.Phase == model.Running && turn.Request != nil {
					if turn.Reason != "cancel_pending" {
						turn.Reason = ""
						if err := transaction.PutTurn(turn); err != nil {
							return err
						}
					}
				}
			}
			turns, err := transaction.Turns("WHERE phase='Running'")
			if err != nil {
				return err
			}
			for _, turn := range turns {
				if turn.Request == nil || turn.Request.Agent.Node != input.node ||
					slices.ContainsFunc(inventory.RunningTurns, func(running model.RunningTurn) bool { return running.TurnID == turn.TurnID }) ||
					slices.ContainsFunc(inventory.Results, func(result model.Result) bool { return result.TurnID == turn.TurnID }) {
					continue
				}
				if turn.Reason != "cancel_pending" {
					if inventory.Draining {
						turn.Phase, turn.Reason = model.Queued, "waiting_upgrade"
						if err := transaction.PutTurn(turn); err != nil {
							return err
						}
						continue
					}
					turn.Reason = "dispatching"
				}
				if err := transaction.PutTurn(turn); err != nil {
					return err
				}
				*jobs = append(*jobs, job{kind: model.StartTurn, start: *turn.Request})
			}
		case model.Accepted:
			turn, err := assigned(transaction, input.node, input.envelope.TurnID, input.envelope.SessionEpoch)
			if err != nil {
				return err
			}
			if turn.Phase == model.Running && turn.Reason != "cancel_pending" {
				var receipt struct {
					Deferred bool `json:"deferred"`
				}
				_ = json.Unmarshal(input.envelope.Payload, &receipt)
				if receipt.Deferred {
					turn.Phase, turn.Reason = model.Queued, "waiting_upgrade"
					return transaction.PutTurn(turn)
				}
				if turn.Request.GuideHash != "" {
					if err := transaction.SetMeta("guide_hash:"+turn.RoomID+":"+turn.RoleID, turn.Request.GuideHash); err != nil {
						return err
					}
				}
				turn.Reason = ""
				return transaction.PutTurn(turn)
			}
		case model.TurnResult:
			var result model.Result
			if err := json.Unmarshal(input.envelope.Payload, &result); err != nil {
				return err
			}
			if result.TurnID != input.envelope.TurnID || result.SessionEpoch != input.envelope.SessionEpoch {
				return errors.New("result envelope mismatch")
			}
			return reconciler.result(transaction, input.node, result)
		default:
			return errors.New("unsupported node event")
		}
	}
	return nil
}

func assigned(transaction *store.Tx, node, turnID string, epoch int64) (model.Turn, error) {
	turn, err := transaction.Turn(turnID)
	if err != nil {
		return turn, err
	}
	if turn.Request == nil || turn.Request.Agent.Node != node || turn.SessionEpoch != epoch {
		return turn, errors.New("node result does not match assignment")
	}
	return turn, nil
}

func cancelTurn(transaction *store.Tx, turn model.Turn, jobs *[]job) error {
	if turn.Phase == model.Running && turn.Request != nil && turn.Reason != "cancel_pending" {
		turn.Reason = "cancel_pending"
		if err := transaction.PutTurn(turn); err != nil {
			return err
		}
		*jobs = append(*jobs, job{kind: model.CancelTurn, start: *turn.Request})
	}
	return nil
}

func (reconciler *Reconciler) control(transaction *store.Tx, event model.InboxEvent, jobs *[]job) error {
	room, err := transaction.Room(event.RoomID)
	if err != nil {
		return err
	}
	command := strings.TrimSpace(event.Body)
	if room.Persistent && (command == "/stop" || command == "/close") {
		if err := notice(transaction, room.RoomID, event.MessageID, "status_card", "protected", "Persistent room cannot be closed"); err != nil {
			return err
		}
		return transaction.InputState([]string{event.MessageID}, "committed", "")
	}
	if command == "/resume" {
		if room.Status != "closed" {
			room.Status = "active"
		}
		if _, err := transaction.Workflow(room.RoomID); errors.Is(err, sql.ErrNoRows) {
			if err := transaction.SetMeta("room_state:"+room.RoomID, "RESUME"); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
	} else {
		if command == "/new" {
			prefix := "codex_sessions:" + room.RoomID + ":"
			if _, err = transaction.Exec("DELETE FROM meta WHERE substr(key, 1, length(?)) = ?", prefix, prefix); err != nil {
				return err
			}
			if _, err = transaction.Exec("UPDATE agents SET session_epoch=session_epoch+1,session_id='',step_index=-1 WHERE room_id=?", room.RoomID); err != nil {
				return err
			}
		} else if command == "/pause" {
			room.Status = "paused"
			if err := transaction.SetMeta("room_state:"+room.RoomID, "PAUSED"); err != nil {
				return err
			}
		} else {
			room.Status = "closed"
		}
		if command == "/new" || room.Status == "closed" {
			if _, err := transaction.Exec("DELETE FROM meta WHERE key IN (?,?,?)",
				"callback_batch:"+room.RoomID, "room_progress:"+room.RoomID, "milestone_last_post:"+room.RoomID); err != nil {
				return err
			}
		}
		turns, err := transaction.Turns("WHERE room_id=? AND phase IN ('Queued','Running')", room.RoomID)
		if err != nil {
			return err
		}
		for _, turn := range turns {
			if turn.Phase == model.Queued {
				turn.Phase, turn.Reason = model.Interrupted, command
				if err := transaction.PutTurn(turn); err != nil {
					return err
				}
				if err := reconciler.settleWorkflowTurn(transaction, turn); err != nil {
					return err
				}
			} else if err := cancelTurn(transaction, turn, jobs); err != nil {
				return err
			}
		}
		if _, err := transaction.Exec("UPDATE inbox_events SET state='superseded' WHERE room_id=? AND state='pending' AND message_id!=?", room.RoomID, event.MessageID); err != nil {
			return err
		}
		if command != "/new" {
			if _, err := transaction.Exec("DELETE FROM timers WHERE room_id=?", room.RoomID); err != nil {
				return err
			}
		}
	}
	if err := transaction.PutRoom(room); err != nil {
		return err
	}
	if err := notice(transaction, room.RoomID, event.MessageID, "status_card", "command", command); err != nil {
		return err
	}
	return transaction.InputState([]string{event.MessageID}, "committed", "")
}

func (reconciler *Reconciler) automatic(transaction *store.Tx, turn model.Turn) error {
	count, err := transaction.AutomaticCount(turn.CauseID)
	if err != nil {
		return err
	}
	if reconciler.Budget > 0 && count >= reconciler.Budget {
		if _, err := transaction.Exec("UPDATE rooms SET status='paused' WHERE room_id=?", turn.RoomID); err != nil {
			return err
		}
		if _, err := transaction.Exec("DELETE FROM timers WHERE room_id=?", turn.RoomID); err != nil {
			return err
		}
		if err := addEvent(transaction, turn.RoomID, turn.ParentTurnID, "BudgetExceeded", turn.CauseID); err != nil {
			return err
		}
		return notice(transaction, turn.RoomID, turn.CauseID, "alert", "budget", map[string]string{
			"tag": "BudgetExceeded", "role_id": turn.RoleID, "phase": "Paused",
			"reason":  fmt.Sprintf("单条指令连续自动轮次已达上限 (%d)，房间已自动暂停以防死循环；发送 /resume 可继续", reconciler.Budget),
			"to_role": "user", "owner_open_id": reconciler.OwnerOpenID})
	}
	return transaction.PutTurn(turn)
}

var errWorkflowDispatch = errors.New("workflow dispatch blocked")

func (reconciler *Reconciler) dispatch(transaction *store.Tx, turn model.Turn) error {
	if turn.Trigger != "dispatch" || turn.CauseID == "" || turn.TurnID == "" {
		return errors.New("dispatch requires turn_id, cause_id and trigger=dispatch")
	}
	if _, err := transaction.Turn(turn.TurnID); err == nil {
		return nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	room, err := transaction.Room(turn.RoomID)
	if err != nil {
		return fmt.Errorf("dispatch room %q: %w", turn.RoomID, err)
	}
	if room.Status != "active" {
		return fmt.Errorf("cannot dispatch to a %s room", room.Status)
	}
	agent, err := transaction.Agent(turn.RoomID, turn.RoleID)
	if err != nil {
		return fmt.Errorf("dispatch target %q: %w", turn.RoleID, err)
	}
	if !agent.Enabled {
		return fmt.Errorf("dispatch target %q is disabled", turn.RoleID)
	}
	if turn.ParentTurnID != "" {
		parent, err := transaction.Turn(turn.ParentTurnID)
		if err != nil {
			return fmt.Errorf("dispatch parent turn: %w", err)
		}
		if parent.RoleID != "coordinator" {
			return errors.New("workers cannot call dispatch; finish your turn and Hub will automatically deliver [WORKER_RESULT] to coordinator")
		}
		if parent.RoomID != turn.RoomID {
			return errors.New("dispatch must stay in the originating room")
		}
		if parent.WorkflowNodeID != "" {
			return fmt.Errorf("%w: workflow node turns cannot dispatch ad-hoc worker turns; use NODE_RETRY or TASK_STATE: NEED_INPUT", errWorkflowDispatch)
		}
		if parent.RoleID == "coordinator" && agent.RoleType == "coordinator" {
			return errors.New("coordinator cannot dispatch to itself")
		}
		turn.CauseID = parent.CauseID
	}
	wf, err := transaction.Workflow(turn.RoomID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && agent.RoleType != "coordinator" && !agent.Readonly {
		hint := "use workflow revise and await /approve"
		switch {
		case wf.Archived || wf.Status == model.WorkflowDone:
			hint = "use workflow next"
		case wf.Status == model.WorkflowDraft:
			hint = "await /approve to activate the draft"
			if err := DraftNotice(transaction, wf, true); err != nil {
				return err
			}
		}
		return fmt.Errorf("%w: writable worker %s must run through the DAG; %s", errWorkflowDispatch, agent.RoleID, hint)
	}
	turn.Phase, turn.SessionEpoch, turn.CreatedAt = model.Queued, agent.SessionEpoch, time.Now().UnixMilli()
	turn.Preemptible = false
	return reconciler.automatic(transaction, turn)
}

func nextTargets(reply string) (string, []string) {
	var lines, targets []string
	for _, line := range strings.Split(reply, "\n") {
		key, value, control := strings.Cut(strings.TrimSpace(line), ":")
		if !control || key != "NEXT_TARGET" {
			lines = append(lines, line)
			continue
		}
		for _, target := range strings.Fields(strings.ReplaceAll(value, ",", " ")) {
			if strings.HasPrefix(target, "@") {
				role := strings.TrimPrefix(target, "@")
				if !slices.Contains(targets, role) {
					targets = append(targets, role)
				}
			}
		}
	}
	return strings.TrimSpace(strings.Join(lines, "\n")), targets
}

func (reconciler *Reconciler) result(transaction *store.Tx, node string, result model.Result) error {
	turn, err := assigned(transaction, node, result.TurnID, result.SessionEpoch)
	if err != nil {
		return err
	}
	if turn.Result != nil {
		return nil
	}
	cancelReason, err := transaction.Meta("turn_cancel_reason:" + turn.TurnID)
	if err != nil {
		return err
	}
	if err := clearWorkerMarkers(transaction, turn.TurnID); err != nil {
		return err
	}
	agent, err := transaction.Agent(turn.RoomID, turn.RoleID)
	if err != nil {
		return err
	}
	if result.SessionEpoch != agent.SessionEpoch {
		stale := model.Result{TurnID: turn.TurnID, SessionEpoch: turn.SessionEpoch,
			Phase: model.Interrupted, Reason: "stale_epoch", InputEvidence: "Exact"}
		if cancelReason != "" {
			stale.Reason = operatorCancelReason(cancelReason)
		}
		if _, err := transaction.Settle(stale); err != nil {
			return err
		}
		turn.Phase, turn.Reason, turn.Result = stale.Phase, stale.Reason, &stale
		return reconciler.settleWorkflowTurn(transaction, turn)
	}
	if !result.Phase.Terminal() || (result.InputEvidence != "Exact" && result.InputEvidence != "Unknown") {
		return errors.New("invalid terminal result")
	}
	for _, id := range result.CommittedInputIDs {
		if result.InputEvidence != "Exact" || !slices.Contains(turn.InputIDs, id) {
			return errors.New("invalid committed input cursor")
		}
	}
	if result.Phase == model.Interrupted && cancelReason != "" {
		result.Reason = operatorCancelReason(cancelReason)
	}
	unknown := result.Phase == model.Interrupted && result.InputEvidence == "Unknown" && !operatorCancelled(result.Reason)
	result.Reply = sanitizeModelReply(result.Reply)
	result.Health.Error = result.Phase == model.Failed
	result.Health.Interrupted = result.Phase == model.Interrupted
	changed, err := transaction.Settle(result)
	if err != nil || !changed {
		return err
	}
	var updates []model.SessionUpdate
	if turn.Request.SessionPool != nil {
		updates = result.SessionUpdates
	}
	clearDisplay := result.ClearSession && len(updates) == 0
	if len(updates) > 0 {
		pool, err := loadSessionPool(transaction, turn.RoomID, turn.RoleID, agent)
		if err != nil {
			return err
		}
		for _, update := range updates {
			if update.Slot != "" && update.Clear && pool.Slots[update.Slot].ID == agent.SessionID {
				clearDisplay = true
			}
			pool.Apply(update)
		}
		if err := saveSessionPool(transaction, turn.RoomID, turn.RoleID, pool); err != nil {
			return err
		}
	}
	if len(updates) > 0 && result.SessionID != "" {
		clearDisplay = false
	}
	if result.Phase == model.Succeeded && turn.Request.GuideHash != "" {
		if err := transaction.SetMeta("guide_hash:"+turn.RoomID+":"+turn.RoleID, turn.Request.GuideHash); err != nil {
			return err
		}
	}
	if unknown && len(turn.InputIDs) > 0 {
		if _, err := transaction.Exec("UPDATE turns SET reason='Unknown' WHERE turn_id=?", turn.TurnID); err != nil {
			return err
		}
	}
	if clearDisplay {
		if err := addEvent(transaction, turn.RoomID, turn.TurnID, "SessionFlagged", agent.SessionID); err != nil {
			return err
		}
		agent.SessionID, agent.StepIndex = "", -1
	} else {
		if result.SessionID != "" {
			if result.SessionID != agent.SessionID {
				agent.StepIndex = -1
			}
			agent.SessionID = result.SessionID
		}
		agent.StepIndex = max(agent.StepIndex, result.StepIndex)
	}
	if err := transaction.PutAgent(agent); err != nil {
		return err
	}
	if err := transaction.InputState(result.CommittedInputIDs, "committed", turn.TurnID); err != nil {
		return err
	}
	if result.Phase != model.Interrupted || operatorCancelled(result.Reason) {
		if err := transaction.InputState(turn.InputIDs, "superseded", turn.TurnID); err != nil {
			return err
		}
	}
	if err := transaction.AddHealth(turn.Request.Agent, result.Health, time.Now()); err != nil {
		return err
	}
	if err := addEvent(transaction, turn.RoomID, turn.TurnID, "Turn"+string(result.Phase), result.Reason); err != nil {
		return err
	}
	if turn.WorkflowNodeID != "" {
		turn.Phase, turn.Reason, turn.Result = result.Phase, result.Reason, &result
		if err := reconciler.settleWorkflowTurn(transaction, turn); err != nil {
			return err
		}
	}
	if result.Phase == model.Failed || unknown {
		if err := notice(transaction, turn.RoomID, turn.TurnID, "alert", "error", map[string]string{
			"tag": "ROLE_ERROR", "to_role": "user", "color": "red", "reason": result.Reason, "input_evidence": result.InputEvidence,
			"role_id": turn.RoleID, "phase": string(result.Phase), "turn_id": turn.TurnID}); err != nil {
			return err
		}
	}
	if err := notice(transaction, turn.RoomID, turn.TurnID, "reaction", "clear", map[string]any{
		"action": "remove", "input_ids": turn.InputIDs}); err != nil {
		return err
	}
	if turn.WorkflowNodeID != "" {
		if agent.RoleType == "coordinator" && result.Phase == model.Succeeded {
			var posted bool
			if err := transaction.QueryRow("SELECT EXISTS(SELECT 1 FROM outbox WHERE turn_id=? AND kind='reply')", turn.TurnID).Scan(&posted); err != nil {
				return err
			}
			return persistProgress(transaction, turn.RoomID, result.Reply, !posted, reconciler.now())
		}
		return nil
	}
	_, workflowErr := transaction.Workflow(turn.RoomID)
	if workflowErr != nil && !errors.Is(workflowErr, sql.ErrNoRows) {
		return workflowErr
	}
	meta, _ := ParseReplyMeta(result.Reply)
	if meta.RetryNode != "" {
		if err := notice(transaction, turn.RoomID, turn.TurnID, "status_card", "node_retry",
			"临时轮次忽略 NODE_RETRY；请使用 a2a ctl workflow retry --step <step>。"); err != nil {
			return err
		}
	}
	if agent.RoleType == "coordinator" {
		if result.Phase == model.Succeeded {
			reply, targets := nextTargets(result.Reply)
			if errors.Is(workflowErr, sql.ErrNoRows) {
				if err := applyReplyState(transaction, turn.RoomID, reply); err != nil {
					return err
				}
			}
			_, body := ReplyState(reply)
			room, err := transaction.Room(turn.RoomID)
			if err != nil {
				return err
			}
			var dispatched []string
			hasTargetError := false
			for _, role := range targets {
				target, err := transaction.Agent(turn.RoomID, role)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				if err != nil || !target.Enabled || target.RoleType == "coordinator" || room.Status != "active" {
					reply += fmt.Sprintf("\n未派发给 %s：目标必须是已启用 Worker，且房间处于 active 状态。", role)
					hasTargetError = true
					continue
				}
				child := model.Turn{TurnID: uuid.NewString(), RoomID: turn.RoomID, RoleID: role,
					CauseID: turn.CauseID, ParentTurnID: turn.TurnID, Trigger: "dispatch",
					Prompt: body}
				if err := reconciler.dispatch(transaction, child); err != nil {
					if !errors.Is(err, errWorkflowDispatch) {
						return err
					}
					if err := notice(transaction, turn.RoomID, turn.TurnID, "status_card", "dispatch:"+role,
						fmt.Sprintf("未派发给 %s：%s", role, err)); err != nil {
						return err
					}
					continue
				}
				if _, err := transaction.Turn(child.TurnID); err == nil {
					dispatched = append(dispatched, role)
				} else if !errors.Is(err, sql.ErrNoRows) {
					return err
				}
			}
			if _, visible := ReplyState(reply); visible == "" && len(dispatched) > 0 {
				reply = strings.TrimSpace(reply + "\n已派发给 " + strings.Join(dispatched, ", ") + " 执行，完成后自动汇报。")
			}
			return reconciler.reportReply(transaction, turn, room, reply, hasTargetError)
		}
		return nil
	}
	room, err := transaction.Room(turn.RoomID)
	if err != nil || room.Status == "closed" {
		return err
	}
	return reconciler.appendCallback(transaction, turn, result)
}

func (reconciler *Reconciler) reconcile(transaction *store.Tx, states map[string]model.NodeStatus, jobs *[]job) error {
	pendingRestart, err := transaction.Meta("pending_restart")
	if err != nil {
		return err
	}
	if pendingRestart != "" {
		return nil
	}
	cancelling, err := transaction.Turns("WHERE phase='Running' AND reason='cancel_pending'")
	if err != nil {
		return err
	}
	for _, turn := range cancelling {
		if turn.Request != nil && states[turn.Request.Agent.Node].State == model.Ready {
			*jobs = append(*jobs, job{kind: model.CancelTurn, start: *turn.Request})
		}
	}
	timers, err := transaction.DueTimers(time.Now().Unix())
	if err != nil {
		return err
	}
	for _, timer := range timers {
		agent, err := transaction.Agent(timer.RoomID, timer.RoleID)
		if err != nil {
			return err
		}
		turn := model.Turn{TurnID: uuid.NewString(), RoomID: timer.RoomID, RoleID: timer.RoleID, Phase: model.Queued,
			CauseID: timer.CauseID, SessionEpoch: agent.SessionEpoch, Trigger: "timer", Prompt: timer.Body, CreatedAt: time.Now().UnixMilli()}
		if err := reconciler.automatic(transaction, turn); err != nil {
			return err
		}
		timer.Remaining--
		timer.DueAt = time.Now().Unix() + max(timer.Interval, 1)
		room, err := transaction.Room(timer.RoomID)
		if err != nil {
			return err
		}
		if room.Status == "active" {
			if err := transaction.PutTimer(timer); err != nil {
				return err
			}
		}
	}
	if err := reconciler.mergeInputs(transaction, jobs); err != nil {
		return err
	}
	if err := reconciler.reconcileWorkflows(transaction, jobs); err != nil {
		return err
	}
	if err := reconciler.checkLongRunningWorkers(transaction, time.Now()); err != nil {
		return err
	}
	turns, err := transaction.Turns("WHERE phase='Queued'")
	if err != nil {
		return err
	}
	for _, turn := range turns {
		if turn.WorkflowNodeID != "" {
			current, err := transaction.Workflow(turn.RoomID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			state := current.State.Nodes[turn.WorkflowNodeID]
			if errors.Is(err, sql.ErrNoRows) || current.Archived || current.WorkflowID != turn.WorkflowID || state == nil || state.ActiveTurnID != turn.TurnID {
				turn.Phase, turn.Reason = model.Interrupted, "workflow_superseded"
				if err := transaction.PutTurn(turn); err != nil {
					return err
				}
				if err := reconciler.settleWorkflowTurn(transaction, turn); err != nil {
					return err
				}
				continue
			}
		}
		agent, err := transaction.Agent(turn.RoomID, turn.RoleID)
		if err != nil {
			return err
		}
		turn.Preemptible = turn.Trigger == "human" && agent.Runner == "agy"
		room, err := transaction.Room(turn.RoomID)
		if err != nil {
			return err
		}
		if room.Status == "closed" || turn.SessionEpoch != agent.SessionEpoch {
			turn.Phase, turn.Reason = model.Interrupted, "superseded"
		} else if !agent.Enabled || (room.Status == "paused" && turn.Trigger != "human") {
			turn.Reason = "paused"
		} else {
			busy, err := transaction.Turns(`WHERE room_id=? AND role_id=? AND
(phase='Running' OR (session_epoch=? AND phase='Interrupted' AND reason='Unknown' AND input_ids_json NOT IN ('','null','[]')))`, turn.RoomID, turn.RoleID, turn.SessionEpoch)
			if err != nil {
				return err
			}
			agent.Workdir = filepath.Clean(agent.Workdir)
			workdirBusy, err := transaction.WorkdirBusy(agent)
			if err != nil {
				return err
			}
			switch {
			case states[agent.Node].Draining:
				turn.Reason = "waiting_upgrade"
			case len(busy) > 0:
				turn.Reason = "waiting_turn"
			case workdirBusy:
				turn.Reason = "waiting_workdir"
			case states[agent.Node].State != model.Ready:
				turn.Reason = "waiting_node"
			default:
				dispatchAgent := agent
				isCodexAuto := agent.Runner == "codex" && (agent.Provider == "" || agent.Provider == "auto")
				routed := slices.Contains(states[agent.Node].Caps, model.GPTRouterV1)
				sessionPoolCapable := slices.Contains(states[agent.Node].Caps, model.CodexSessionPoolV1)
				var pool *model.SessionPool
				if isCodexAuto && sessionPoolCapable {
					pool, err = loadSessionPool(transaction, turn.RoomID, agent.RoleID, agent)
					if err != nil {
						return err
					}
					if err := saveSessionPool(transaction, turn.RoomID, agent.RoleID, pool); err != nil {
						return err
					}
					dispatchAgent.SessionID = ""
				} else if isCodexAuto && !routed {
					dispatchAgent.Provider = "ferry"
					if dispatchAgent.Model == "" || dispatchAgent.Model == "gpt-6-astra" {
						dispatchAgent.Model = "ferry-gpt-6-astra-ap"
					}
				}
				turn.Phase, turn.Reason = model.Running, "dispatching"
				turn.Request = &model.Start{TurnID: turn.TurnID, SessionEpoch: turn.SessionEpoch,
					Agent: dispatchAgent, Prompt: turn.Prompt, InputIDs: turn.InputIDs,
					TimeoutSeconds: defaultWorkerTimeout()}
				if agent.RoleType == "coordinator" || strings.HasPrefix(turn.CauseID, "long_check:") {
					turn.Request.AdminSocket = reconciler.AdminSocket
				}
				if agent.RoleType == "coordinator" {
					turn.Request.TimeoutSeconds = 900
					state, err := workflowStatePrompt(transaction, turn.RoomID)
					if err != nil {
						return err
					}
					turn.Request.Prompt = state + turn.Request.Prompt
				}
				guide := ""
				if agent.RoleType == "coordinator" {
					guide = coordinatorGuide
				}
				if agent.Runner == "codex" {
					if guide != "" {
						guide += "\n\n"
					}
					guide += codexGuardrail
				}
				hash := sha256.Sum256([]byte(guide))
				guideHash := fmt.Sprintf("%x", hash[:8])
				if isCodexAuto && sessionPoolCapable {
					turn.Request.SessionPool = pool
					turn.Request.Guide, turn.Request.GuideHash = guide, guideHash
				} else {
					previous, err := transaction.Meta("guide_hash:" + turn.RoomID + ":" + agent.RoleID)
					if err != nil {
						return err
					}
					if dispatchAgent.SessionID == "" || previous != guideHash {
						if guide != "" {
							turn.Request.Prompt = guide + "\n\n" + turn.Request.Prompt
						}
						turn.Request.GuideHash = guideHash
					}
				}
				*jobs = append(*jobs, job{kind: model.StartTurn, start: *turn.Request})
				if err := addEvent(transaction, turn.RoomID, turn.TurnID, "TurnStarted", agent.Node); err != nil {
					return err
				}
			}
		}
		if err := transaction.PutTurn(turn); err != nil {
			return err
		}
		if turn.Phase.Terminal() {
			if err := reconciler.settleWorkflowTurn(transaction, turn); err != nil {
				return err
			}
		}
	}
	return nil
}

const coordinatorGuide = `你是唯一向用户发声的角色；新指令先简短及时确认，进度与阶段汇报按用户要求或业务 Playbook 完整输出，不得因简短省略明细。
回复可用独立行 CARD_TITLE: <24字内标题>、TASK_STATE: NEED_INPUT|DONE_PAUSED|ACTIVE。
非人类触发的交接、内部派单或巡检默认静默，仅更新置顶进展；外部 CLI 直接派单默认回复，总控台最后一批 Worker 结算后的汇报默认发卡（可用 FEISHU_POST: SKIP 静默）。里程碑用 FEISHU_POST: SEND 或 CARD_KIND: milestone（每房间10分钟最多一次）；拍板/完工用 TASK_STATE: NEED_INPUT|DONE_PAUSED 强制发卡并@用户，人类直回不可用 SKIP 静默。指令键名必须大写。
工作流四个触发：开工先 workflow set 草稿预览等 /approve；done/archived 后新任务用 workflow next；执行中转向或用户重塑用 workflow revise 预览等 /approve；工作流房间永不自由派发可写 Worker，只读调研可用 --readonly。普通问答直接回复。命令前缀 a2a ctl，阶段用 --wf。
activate/approve、/solved 仅可转达人类确认，禁止自批；仅 [WORKFLOW_CHECKPOINT] 原始轮次可 workflow next --wf <id> --file <spec> --activate。[WORKFLOW_NODE] 禁止派单（含只读），打回用 NODE_RETRY: <上游step> <原因>，需拍板用 TASK_STATE: NEED_INPUT。
挂载用 a2a ctl role attach --role worker-<name> --workdir <dir>；无工作流房间可 ctl dispatch 或 NEXT_TARGET: @worker-<name>。对外人话翻译闸门：用户要求 > 业务 Playbook > 默认简短；Codex/Worker 汇报须去内部命令/黑话，用大白话讲清体验变化与利弊；全量逐题表及必报字段不得省略、折叠或用“其余略/详见文档”替代。
独立子任务群用 a2a ctl room create --room-id t_<id> --slug "<name>" --workdir <dir>。
自由派单 Worker 完工或失败后以 [WORKER_RESULT] 或30秒合批的 [WORKER_RESULTS n=N] 唤醒你；[LONG_RUNNING_TURN] 只检查进展，确认卡死才用 a2a ctl turn cancel --room <room> --turn-id <turn>，不可因耗时长盲杀。
长报告用 a2a ctl artifact publish --room "$A2A_ROOM_ID" --file <md> 发布飞书云文档；Hub 重启一律由总控群统一统筹，子任务群调用 a2a ctl hub restart --text "<原因>" 将自动转交总控群处理。`

const codexGuardrail = `【Codex 双重硬闸门（必读）】
1. 反过度防御：你存在明显的 overdefensive 倾向；执行任务时严禁添加明确指令之外的任何额外防御机制、锁、校验包装或冗余仪式层；凡被指出 defensive 行为，必须以最高优先级第一时间彻底拆除。
2. 强制说人话：凡面向人类阅读的结论、方案、选项、报告或汇报，必须用大白话讲清“现象、影响、体验变化”，严禁堆砌内部命令、字段名、状态机黑话或无关工程细节；但用户或业务 Playbook 明确要求的全量题号、指标与明细表必须完整保留、禁止省略。`

func workflowStatePrompt(transaction *store.Tx, roomID string) (string, error) {
	wf, err := transaction.Workflow(roomID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	turns, err := transaction.Turns("WHERE room_id=? AND phase IN ('Queued','Running')", roomID)
	if err != nil {
		return "", err
	}
	var gates []string
	for _, node := range wf.Spec.Nodes {
		if wf.State.Nodes[node.ID].Status == model.NodeWaitingGate {
			gates = append(gates, node.ID)
		}
	}
	hint := "执行中调整用 workflow revise 预览，等 /approve；禁止自由派发可写 Worker。"
	switch {
	case wf.Archived || wf.Status == model.WorkflowDone:
		hint = "普通问答直接回复；新任务用 workflow next。"
	case wf.Status == model.WorkflowDraft:
		hint = "草稿等待 /approve 激活；禁止自由派发可写 Worker。"
	}
	done, total := workflow.Progress(wf)
	header := fmt.Sprintf("[WORKFLOW_STATE]\nwf=%s seq=%d rev=%d status=%s archived=%t pending_rev=%t done=%d/%d",
		wf.WorkflowID, wf.Seq, wf.State.Revision, wf.Status, wf.Archived, wf.State.PendingRevision != nil,
		done, total)
	const lists = " gates=[%s] adhoc_running=[%s]\n"
	suffix := hint + "\n\n"
	budget := workflowStatePromptBudget - len(header) - len(fmt.Sprintf(lists, "", "")) - len(suffix)
	gateList := workflow.TruncateBytes(strings.Join(gates, ","), budget/2)
	adhocList := workflow.TruncateBytes(strings.Join(workflow.AdhocRoles(roomID, turns), ","), budget-len(gateList))
	return header + fmt.Sprintf(lists, gateList, adhocList) + suffix, nil
}

func (reconciler *Reconciler) mergeInputs(transaction *store.Tx, jobs *[]job) error {
	pending, err := transaction.PendingInbox()
	if err != nil {
		return err
	}
	turns, err := transaction.Turns("WHERE workflow_node_id='' AND (phase IN ('Queued','Running') OR (phase='Interrupted' AND reason='Unknown'))")
	if err != nil {
		return err
	}
	occupied := make(map[string]bool)
	groups := make(map[string][]model.InboxEvent)
	origins := make(map[string]string)
	var order []string
	for _, turn := range turns {
		for _, id := range turn.InputIDs {
			occupied[id] = true
		}
	}
	for _, event := range pending {
		origin := event.Source
		if origin == "voice" {
			origin = "human"
		}
		origins[event.MessageID] = origin
		if occupied[event.MessageID] {
			continue
		}
		key := event.RoomID + "\x00" + event.TargetRole + "\x00" + origin
		if _, exists := groups[key]; !exists {
			order = append(order, key)
		}
		groups[key] = append(groups[key], event)
	}
	for _, key := range order {
		inputs := groups[key]
		first := inputs[0]
		agent, err := transaction.Agent(first.RoomID, first.TargetRole)
		if err != nil {
			return err
		}
		hasHuman := false
		for _, event := range inputs {
			if event.Source == "human" || event.Source == "voice" {
				hasHuman = true
				break
			}
		}
		if hasHuman {
			room, err := transaction.Room(first.RoomID)
			if err != nil {
				return err
			}
			state, err := transaction.Meta("room_state:" + first.RoomID)
			if err != nil {
				return err
			}
			if room.Status != "closed" && state == "NEED_INPUT" {
				if _, err := transaction.Exec("UPDATE rooms SET status='active' WHERE room_id=?", first.RoomID); err != nil {
					return err
				}
				if err := transaction.SetMeta("room_state:"+first.RoomID, "ACTIVE"); err != nil {
					return err
				}
			}
		}
		var queued *model.Turn
		for _, turn := range turns {
			if turn.RoomID != first.RoomID || turn.RoleID != first.TargetRole || turn.SessionEpoch != agent.SessionEpoch {
				continue
			}
			if hasHuman && turn.Phase == model.Running && turn.Preemptible && agent.Runner == "agy" {
				if err := cancelTurn(transaction, turn, jobs); err != nil {
					return err
				}
			}
			if turn.Phase == model.Queued && turn.Trigger == "human" && len(turn.InputIDs) > 0 &&
				!slices.ContainsFunc(turn.InputIDs, func(id string) bool { return origins[id] != origins[first.MessageID] }) {
				copy := turn
				queued = &copy
			}
		}
		if queued == nil {
			queued = &model.Turn{TurnID: uuid.NewString(), RoomID: first.RoomID, RoleID: first.TargetRole,
				Phase: model.Queued, CauseID: first.MessageID, SessionEpoch: agent.SessionEpoch,
				Trigger: "human", Preemptible: agent.Runner == "agy", CreatedAt: time.Now().UnixMilli()}
		}
		for _, event := range inputs {
			queued.InputIDs = append(queued.InputIDs, event.MessageID)
		}
		selected := queued.InputIDs
		queued.InputIDs, queued.Prompt = nil, ""
		for _, event := range pending {
			if !slices.Contains(selected, event.MessageID) {
				continue
			}
			queued.InputIDs = append(queued.InputIDs, event.MessageID)
			if queued.Prompt != "" {
				queued.Prompt += "\n\n"
			}
			queued.Prompt += event.Body
		}
		parents, err := transaction.Turns("WHERE room_id=? AND role_id=? AND session_epoch=? AND phase='Interrupted' AND workflow_node_id=''", first.RoomID, first.TargetRole, agent.SessionEpoch)
		if err != nil {
			return err
		}
		for _, parent := range parents {
			if len(queued.InputIDs) > 0 && slices.Contains(parent.InputIDs, queued.InputIDs[0]) {
				queued.ParentTurnID, queued.CauseID = parent.TurnID, parent.CauseID
			}
		}
		if err := transaction.PutTurn(*queued); err != nil {
			return err
		}
	}
	return nil
}
