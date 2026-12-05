package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/reconciler"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"github.com/google/uuid"
)

type Command struct {
	ExpectRev   int             `json:"expect_rev"`
	ApproveGate string          `json:"approve_gate,omitempty"`
	Summary     string          `json:"summary,omitempty"`
	Discard     bool            `json:"discard,omitempty"`
	WorkflowID  string          `json:"workflow_id,omitempty"`
	Activate    bool            `json:"activate,omitempty"`
	Version     string          `json:"version,omitempty"`
	Nodes       string          `json:"nodes,omitempty"`
	Hub         bool            `json:"hub,omitempty"`
	Force       bool            `json:"force,omitempty"`
	BinDir      string          `json:"bin_dir,omitempty"`
	Template    string          `json:"template,omitempty"`
	Step        string          `json:"step,omitempty"`
	Approve     string          `json:"approve,omitempty"`
	Spec        json.RawMessage `json:"spec,omitempty"`
	Operation   string          `json:"operation"`
	Room        model.Room      `json:"room"`
	Agent       model.Agent     `json:"agent"`
	Timer       model.Timer     `json:"timer"`
	TurnID      string          `json:"turn_id"`
	MessageID   string          `json:"message_id"`
	Text        string          `json:"text"`
	Path        string          `json:"path"`
	Name        string          `json:"name"`
}

func DefaultAgent(agent model.Agent) model.Agent {
	if agent.Node == "" {
		agent.Node = "boe-cn"
	}
	if agent.RoleID == "coordinator" {
		agent.RoleType = "coordinator"
		if agent.Runner == "" {
			agent.Runner = "agy"
		}
	} else {
		agent.RoleType = "worker"
		if agent.Runner == "" {
			agent.Runner = "codex"
		}
	}
	if agent.Runner == "codex" && agent.Provider == "" {
		agent.Provider = "auto"
	}
	if agent.Model == "" {
		switch agent.Runner {
		case "agy":
			agent.Model = "gemini-4-neon-high"
		case "codex":
			if agent.Provider == "ferry" {
				agent.Model = "ferry-gpt-6-astra-ap"
			} else {
				agent.Model = "gpt-6-astra"
			}
		}
	}
	return agent
}

func (hub *Hub) admin(writer http.ResponseWriter, request *http.Request) {
	command := Command{ExpectRev: -1}
	writer.Header().Set("Content-Type", "application/json")
	if err := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 4<<20)).Decode(&command); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	result, err := hub.Execute(request.Context(), command)
	if err != nil {
		writer.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(writer).Encode(map[string]any{"error": err.Error(), "result": result})
		return
	}
	_ = json.NewEncoder(writer).Encode(result)
}

func (hub *Hub) relayNotice(ctx context.Context, destRoomID string, fromRoom model.Room, msgID, text string) {
	source := strings.TrimSpace(fromRoom.Slug)
	for _, prefix := range []string{"[SOLVED]", "[A2A]"} {
		if strings.HasPrefix(source, prefix) {
			source = strings.TrimSpace(strings.TrimPrefix(source, prefix))
		}
	}
	if source == "" {
		source = fromRoom.RoomID
	}
	preview := strings.TrimSpace(text)
	runes := []rune(preview)
	if len(runes) > 600 {
		preview = string(runes[:600]) + "…"
	}
	body := fmt.Sprintf("**来源**：%s（`%s`）\n\n%s", source, fromRoom.RoomID, preview)
	payload, _ := json.Marshal(body)
	meta, _ := json.Marshal(map[string]any{
		"card_kind": "relay",
		"title":     workflow.Truncate("来自 "+source, 24),
	})
	_ = hub.Store.Write(ctx, func(transaction *store.Tx) error {
		return transaction.PutOutbox(model.OutboxItem{
			OutboxID:   uuid.NewString(),
			RoomID:     destRoomID,
			Kind:       "status_card",
			FeishuUUID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(msgID+":relay")).String(),
			Payload:    payload,
			Meta:       meta,
			State:      "pending",
		})
	})
}

func (hub *Hub) Execute(ctx context.Context, command Command) (any, error) {
	switch command.Operation {
	case "fleet status":
		return hub.fleetStatus(ctx)
	case "fleet upgrade":
		return hub.fleetUpgrade(ctx, command)
	case "hub status":
		turns, err := hub.Store.Turns(ctx, "WHERE turn_id IN (SELECT turn_id FROM turns ORDER BY created_at DESC LIMIT 100)")
		if err != nil {
			return nil, err
		}
		return map[string]any{"liveness": "ok", "readiness": map[string]any{
			"ws_connected": hub.Feishu.Connected(), "nodes": hub.Broker.States()}, "turns": turns}, nil
	case "hub restart":
		return hub.restartCommand(ctx, command)
	case "room list":
		return hub.Store.Rooms(ctx)
	case "room create":
		room := command.Room
		if room.RoomID == "" || room.Slug == "" {
			return nil, errors.New("room_id and slug are required")
		}
		if room.Kind == "" {
			room.Kind = "task"
		}
		if room.Kind != "task" && room.Kind != "concierge" {
			return nil, errors.New("room kind must be task or concierge")
		}
		template := command.Template
		if template == "" {
			template = "dev-ship"
			if room.Kind == "concierge" {
				template = "none"
			}
		}
		spec, err := workflow.Template(template)
		if err != nil {
			return nil, err
		}
		if room.Kind == "concierge" && template != "none" {
			return nil, errors.New("concierge rooms cannot have workflows")
		}
		room.Status = "active"
		if room.LastSeenCreateTime == 0 {
			room.LastSeenCreateTime = time.Now().UnixMilli()
		}
		agent := command.Agent
		agent.RoomID, agent.RoleID, agent.RoleType, agent.Enabled, agent.StepIndex = room.RoomID, "coordinator", "coordinator", true, -1
		agent = DefaultAgent(agent)
		if err := reconciler.ValidateAgent(agent); err != nil {
			return nil, err
		}
		var existing int
		if err := hub.Store.ReadDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM rooms WHERE room_id=?", room.RoomID).Scan(&existing); err != nil {
			return nil, err
		}
		if existing != 0 {
			return nil, errors.New("room already exists")
		}
		createdChat := room.ChatID == ""
		if createdChat {
			if hub.Config.Offline {
				return nil, errors.New("offline room creation requires chat_id")
			}
			var err error
			room.ChatID, err = hub.Feishu.Bot.CreateChat(ctx, room.Slug, hub.Config.OwnerOpenID,
				uuid.NewSHA1(uuid.NameSpaceOID, []byte("room:"+room.RoomID)).String())
			if err != nil {
				return nil, err
			}
		}
		err = hub.Store.Write(ctx, func(transaction *store.Tx) error {
			if _, err := transaction.Room(room.RoomID); err == nil {
				return errors.New("room already exists")
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err := transaction.PutRoom(room); err != nil {
				return err
			}
			if createdChat {
				if err := transaction.SetMeta("chat_name:"+room.RoomID, room.Slug); err != nil {
					return err
				}
			}
			if err := transaction.PutAgent(agent); err != nil {
				return err
			}
			if template != "none" {
				wf, err := workflow.New(room.RoomID, spec)
				if err != nil {
					return err
				}
				if err := transaction.PutWorkflow(wf); err != nil {
					return err
				}
				return reconciler.DraftNotice(transaction, wf, false)
			}
			return nil
		})
		if err == nil && !createdChat && !hub.Config.Offline {
			if refreshErr := hub.Feishu.RefreshChatName(ctx, room.RoomID, room.ChatID); refreshErr != nil {
				slog.Warn("Initial chat name refresh failed", "room", room.RoomID, "error", refreshErr)
			}
		}
		hub.Reconciler.Wake()
		return room, err
	case "dispatch":
		if command.MessageID == "" {
			command.MessageID = uuid.NewString()
		}
		if strings.TrimSpace(command.Text) == "" || command.Agent.RoleID == "" {
			return nil, errors.New("dispatch requires role and text")
		}
		return command.MessageID, hub.Reconciler.Dispatch(ctx, model.Turn{TurnID: command.MessageID,
			RoomID: command.Room.RoomID, RoleID: command.Agent.RoleID, CauseID: command.MessageID,
			ParentTurnID: command.TurnID, Trigger: "dispatch", Prompt: command.Text})
	case "room pause", "room resume", "room close", "say":
		text := command.Text
		if command.Operation == "say" && command.TurnID != "" {
			if err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
				caller, err := transaction.Turn(command.TurnID)
				if errors.Is(err, sql.ErrNoRows) {
					return nil
				}
				if err != nil {
					return err
				}
				if caller.RoleID != "coordinator" {
					return errors.New("workers cannot call say; finish your turn and Hub will automatically deliver [WORKER_RESULT] to coordinator")
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		if command.Operation != "say" {
			text = "/" + strings.TrimPrefix(command.Operation, "room ")
		}
		if command.Operation == "say" {
			if role, body := reconciler.WorkerMessage(text); role != "" {
				command.Agent.RoleID, text = role, body
			}
		}
		if command.Operation == "say" && (command.Agent.RoleID == "" || command.Agent.RoleID == "coordinator") &&
			(strings.HasPrefix(strings.TrimSpace(text), "/approve") || strings.HasPrefix(strings.TrimSpace(text), "/solved")) {
			if err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
				return requireHumanApprovalOrigin(transaction, command.TurnID)
			}); err != nil {
				return nil, err
			}
		}
		if command.MessageID == "" {
			command.MessageID = uuid.NewString()
		}
		if command.Operation == "say" && command.Agent.RoleID != "" && command.Agent.RoleID != "coordinator" {
			return command.MessageID, hub.Reconciler.Dispatch(ctx, model.Turn{TurnID: command.MessageID,
				RoomID: command.Room.RoomID, RoleID: command.Agent.RoleID, CauseID: command.MessageID, ParentTurnID: command.TurnID,
				Trigger: "dispatch", Prompt: text})
		}
		room, err := hub.Store.Room(ctx, command.Room.RoomID)
		if err != nil {
			return nil, err
		}
		if room.Persistent && command.Operation == "room close" {
			return nil, errors.New("persistent room cannot be closed")
		}
		role := command.Agent.RoleID
		if role == "" {
			role = "coordinator"
		}
		if _, err := hub.Store.Agent(ctx, room.RoomID, role); err != nil {
			return nil, err
		}
		if err := hub.Reconciler.Ingest(ctx, model.InboxEvent{
			MessageID: command.MessageID, RoomID: command.Room.RoomID, SenderOpenID: hub.Config.OwnerOpenID,
			Source: "cli", TargetRole: command.Agent.RoleID, Body: text, CallerTurnID: command.TurnID}); err != nil {
			return nil, err
		}
		if command.Operation == "say" && command.TurnID != "" && !strings.HasPrefix(strings.TrimSpace(text), "/") {
			if turns, turnErr := hub.Store.Turns(ctx, "WHERE turn_id=?", command.TurnID); turnErr == nil && len(turns) > 0 &&
				turns[0].RoomID != "" && turns[0].RoomID != room.RoomID {
				if fromRoom, roomErr := hub.Store.Room(ctx, turns[0].RoomID); roomErr == nil {
					hub.relayNotice(ctx, room.RoomID, fromRoom, command.MessageID, text)
				}
			}
		}
		return command.MessageID, nil
	case "role clear-error":
		if command.Room.RoomID == "" || command.Agent.RoleID == "" {
			return nil, errors.New("room and role are required")
		}
		err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
			if _, err := transaction.Agent(command.Room.RoomID, command.Agent.RoleID); err != nil {
				return err
			}
			return transaction.SetMeta(
				fmt.Sprintf("error_cleared_at:%s:%s", command.Room.RoomID, command.Agent.RoleID),
				fmt.Sprintf("%d", time.Now().UnixMilli()),
			)
		})
		return "ok", err
	case "role attach", "role detach", "role move":
		err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
			agent := command.Agent
			agent.RoomID = command.Room.RoomID
			existing, err := transaction.Agent(agent.RoomID, agent.RoleID)
			found := err == nil
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			turns, err := transaction.Turns("WHERE room_id=? AND role_id=? AND phase IN ('Queued','Running')", agent.RoomID, agent.RoleID)
			if err != nil {
				return err
			}
			if len(turns) > 0 {
				return errors.New("role has unsettled turns; pause and settle before changing it")
			}
			switch command.Operation {
			case "role attach":
				if found && existing.Enabled {
					return errors.New("role already attached")
				}
				if found {
					agent = existing
					if err := transaction.SetMeta(
						fmt.Sprintf("error_cleared_at:%s:%s", agent.RoomID, agent.RoleID),
						fmt.Sprintf("%d", time.Now().UnixMilli()),
					); err != nil {
						return err
					}
				} else {
					agent = DefaultAgent(agent)
				}
				agent.Enabled, agent.StepIndex = true, -1
			case "role detach":
				if !found {
					return sql.ErrNoRows
				}
				if existing.RoleID == "coordinator" {
					return errors.New("coordinator is required")
				}
				agent = existing
				agent.Enabled = false
			case "role move":
				if !found {
					return sql.ErrNoRows
				}
				if existing.SessionID != "" && agent.Node != existing.Node {
					return errors.New("node-bound session must be reset with /new before moving")
				}
				existing.Node = agent.Node
				if agent.Workdir != "" {
					existing.Workdir = agent.Workdir
				}
				agent = existing
			}
			if err := reconciler.ValidateAgent(agent); err != nil {
				return err
			}
			return transaction.PutAgent(agent)
		})
		hub.Reconciler.Wake()
		return "ok", err
	case "timer set":
		timer := command.Timer
		if timer.Remaining < 1 || timer.DueAt < 1 || (timer.Remaining > 1 && timer.Interval < 1) {
			return nil, errors.New("timer requires due_at and a positive finite count and interval")
		}
		if timer.ID == "" {
			timer.ID = uuid.NewString()
		}
		if timer.CauseID == "" {
			timer.CauseID = timer.ID
		}
		err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
			room, err := transaction.Room(timer.RoomID)
			if err != nil {
				return err
			}
			if room.Status != "active" {
				return errors.New("timers require an active room")
			}
			if _, err := transaction.Agent(timer.RoomID, timer.RoleID); err != nil {
				return err
			}
			return transaction.PutTimer(timer)
		})
		hub.Reconciler.Wake()
		return timer.ID, err
	case "artifact publish":
		return hub.Artifacts.Publish(ctx, command.Path, command.Name, time.Now())
	case "migrate-v1":
		return hub.MigrateV1(ctx, command.Path)
	case "workflow show", "workflow set", "workflow activate", "workflow approve", "workflow retry", "workflow skip", "workflow next", "workflow list", "workflow archive", "workflow revise":
		return hub.workflowCommand(ctx, command)
	case "turn cancel":
		err := hub.Reconciler.Cancel(ctx, command.Room.RoomID, command.TurnID, command.Agent.RoleID, command.Text)
		return map[string]bool{"ok": err == nil}, err
	default:
		return nil, fmt.Errorf("unknown operation %q", command.Operation)
	}
}

func requireHumanApprovalOrigin(transaction *store.Tx, callerTurnID string) error {
	if callerTurnID == "" {
		return nil
	}
	turn, err := transaction.Turn(callerTurnID)
	if err != nil || turn.Trigger != "human" || turn.WorkflowNodeID != "" || len(turn.InputIDs) == 0 {
		return errors.New("workflow approval requires an ad-hoc human turn or terminal operator")
	}
	for _, id := range turn.InputIDs {
		var real bool
		if err := transaction.QueryRow(`SELECT EXISTS(SELECT 1 FROM inbox_events
WHERE message_id=? AND room_id=? AND source IN ('human','voice'))`, id, turn.RoomID).Scan(&real); err != nil {
			return err
		}
		if !real {
			return errors.New("workflow approval requires only real Feishu human/voice inputs; CLI relays cannot approve")
		}
	}
	return nil
}

func (hub *Hub) workflowCommand(ctx context.Context, command Command) (any, error) {
	var result any
	err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
		room, err := transaction.Room(command.Room.RoomID)
		if err != nil {
			return err
		}
		if room.Kind == "concierge" || room.Status == "closed" {
			return errors.New("workflow commands require a non-closed task room")
		}
		action := strings.TrimPrefix(command.Operation, "workflow ")
		if action == "list" {
			result, err = transaction.RoomWorkflows(room.RoomID)
			return err
		}
		current, err := transaction.Workflow(room.RoomID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		existing := current
		if command.WorkflowID != "" {
			existing, err = transaction.WorkflowByID(room.RoomID, command.WorkflowID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		newStage := action == "next" || (action == "set" && command.WorkflowID != "" && errors.Is(err, sql.ErrNoRows) && current.WorkflowID != "")
		if action != "show" && !newStage && existing.WorkflowID != "" && (existing.Archived || existing.WorkflowID != current.WorkflowID) {
			return errors.New("archived workflows are read-only")
		}
		if action == "activate" || action == "approve" {
			if err := requireHumanApprovalOrigin(transaction, command.TurnID); err != nil {
				return err
			}
		}
		if action == "set" || action == "next" {
			if command.Approve != "" {
				return errors.New("set/next never accepts --approve")
			}
			if action == "set" && command.Activate {
				return errors.New("use workflow next for atomic activation")
			}
			if !newStage && existing.State.Activated {
				return errors.New("workflow set is draft-only")
			}
			if newStage {
				if current.State.PendingRevision != nil {
					return errors.New("pending workflow revision: /approve or workflow revise --discard before workflow next")
				}
				if current.WorkflowID == "" || !workflow.ValidID(command.WorkflowID) {
					return errors.New("next requires an existing stage and a valid new --wf ID")
				}
				if existing.WorkflowID != "" {
					return errors.New("workflow ID already exists")
				}
				stages, err := transaction.RoomWorkflows(room.RoomID)
				if err != nil {
					return err
				}
				if len(stages) >= workflow.MaxWorkflowStages {
					return errors.New("room requires at most 16 stages")
				}
				if current.Status != model.WorkflowDone && !current.Archived {
					return errors.New("current stage must be done or archived")
				}
				if err := requireSettledStage(transaction, current); err != nil {
					return err
				}
				if command.Activate {
					if err := requireNextActivationOrigin(transaction, current, command.TurnID); err != nil {
						return err
					}
				}
			}
			if command.Template != "" && len(command.Spec) != 0 {
				return errors.New("choose template or spec, not both")
			}
			if command.Template == "none" {
				if newStage || current.Seq > 1 {
					return errors.New("cannot remove stages from workflow history")
				}
				_, err := transaction.Exec("DELETE FROM workflows WHERE room_id=? AND workflow_id=?", room.RoomID, current.WorkflowID)
				result = "none"
				return err
			}
			var spec model.WorkflowSpec
			if command.Template != "" {
				spec, err = workflow.Template(command.Template)
			} else {
				err = json.Unmarshal(command.Spec, &spec)
			}
			if err != nil {
				return err
			}
			if command.WorkflowID != "" && !workflow.ValidID(command.WorkflowID) {
				return errors.New("invalid workflow ID")
			}
			wf, err := workflow.New(room.RoomID, spec)
			if err != nil {
				return err
			}
			if existing.WorkflowID != "" {
				wf.WorkflowID, wf.Seq = existing.WorkflowID, existing.Seq
				wf.State.Revision = existing.State.Revision + 1
			} else if command.WorkflowID != "" {
				wf.WorkflowID = command.WorkflowID
			}
			if newStage {
				current.Archived = true
				if err := transaction.PutWorkflow(current); err != nil {
					return err
				}
				wf.Seq = current.Seq + 1
				if command.Activate {
					wf.State.Activated, wf.State.CauseID = true, uuid.NewString()
				}
				if err := transaction.InvalidateSolved(room.RoomID); err != nil {
					return err
				}
			}
			if err := transaction.PutWorkflow(wf); err != nil {
				return err
			}
			if err := reconciler.DraftNotice(transaction, wf, false); err != nil {
				return err
			}
		} else if action == "revise" {
			if err != nil {
				return err
			}
			var spec model.WorkflowSpec
			if !command.Discard {
				if command.Template != "" && len(command.Spec) != 0 {
					return errors.New("choose template or spec, not both")
				}
				if command.Template != "" {
					spec, err = workflow.Template(command.Template)
				} else {
					err = json.Unmarshal(command.Spec, &spec)
				}
				if err != nil {
					return err
				}
			}
			if err := reconciler.ReviseWorkflow(transaction, existing, spec, command.ExpectRev, command.ApproveGate, command.Summary, command.Discard); err != nil {
				return err
			}
		} else if action == "archive" {
			if err != nil {
				return err
			}
			if err := requireSettledStage(transaction, existing); err != nil {
				return err
			}
			existing.Archived = true
			if err := transaction.PutWorkflow(existing); err != nil {
				return err
			}
		} else if action != "show" {
			step := command.Step
			if action == "activate" {
				step = command.Approve
			}
			receipt, err := reconciler.WorkflowStageControl(transaction, room.RoomID, command.WorkflowID, action, step, command.Text)
			if err != nil {
				return err
			}
			payload, _ := json.Marshal(receipt)
			if err := transaction.PutOutbox(model.OutboxItem{OutboxID: uuid.NewString(), RoomID: room.RoomID,
				Kind: "status_card", FeishuUUID: uuid.NewString(), Payload: payload, State: "pending"}); err != nil {
				return err
			}
		}
		wf, err := transaction.Workflow(room.RoomID)
		if command.WorkflowID != "" {
			wf, err = transaction.WorkflowByID(room.RoomID, command.WorkflowID)
		}
		result = wf
		return err
	})
	if err == nil {
		hub.Reconciler.Wake()
		hub.wakeSnapshots()
	}
	return result, err
}

func requireSettledStage(transaction *store.Tx, wf model.Workflow) error {
	if wf.State.PendingRevision != nil {
		return errors.New("pending workflow revision: /approve or workflow revise --discard first")
	}
	turns, err := transaction.Turns("WHERE room_id=? AND workflow_id=? AND phase IN ('Queued','Running')", wf.RoomID, wf.WorkflowID)
	if err != nil {
		return err
	}
	if len(turns) != 0 {
		return errors.New("stage has unsettled turns")
	}
	return nil
}

func requireNextActivationOrigin(transaction *store.Tx, previous model.Workflow, callerTurnID string) error {
	if err := requireHumanApprovalOrigin(transaction, callerTurnID); err == nil {
		return nil
	}
	caller, err := transaction.Turn(callerTurnID)
	if err == nil && callerTurnID != "" && callerTurnID == previous.State.CheckpointTurnID &&
		caller.RoomID == previous.RoomID && caller.RoleID == "coordinator" &&
		previous.Status == model.WorkflowDone && previous.Spec.Checkpoint {
		return nil
	}
	return errors.New("next --activate requires human origin or the exact persisted checkpoint turn")
}

func (hub *Hub) restartCommand(ctx context.Context, command Command) (any, error) {
	callerRoomID := strings.TrimSpace(command.Room.RoomID)
	if command.TurnID != "" {
		turns, err := hub.Store.Turns(ctx, "WHERE turn_id=?", command.TurnID)
		if err != nil {
			return nil, err
		}
		if len(turns) > 0 && turns[0].RoomID != "" {
			callerRoomID = turns[0].RoomID
		}
	}
	if callerRoomID != "" {
		callerRoom, err := hub.Store.Room(ctx, callerRoomID)
		if err == nil && callerRoom.Kind != "concierge" {
			rooms, err := hub.Store.Rooms(ctx)
			if err != nil {
				return nil, err
			}
			var concierge *model.Room
			for index := range rooms {
				if rooms[index].Kind == "concierge" && rooms[index].Status != "closed" {
					concierge = &rooms[index]
					break
				}
			}
			if concierge == nil {
				return nil, errors.New("hub restart is restricted to the concierge room; no active concierge room found")
			}
			reason := strings.TrimSpace(command.Text)
			if reason == "" {
				reason = "子任务请求平滑重启 Hub"
			}
			msgID := command.MessageID
			if msgID == "" {
				msgID = uuid.NewString()
			}
			body := fmt.Sprintf("[HUB_RESTART_REQUEST] 来自子任务群 %s（%s）的 Hub 重启请求。\n原因/摘要：%s\n请总控先通过 a2a ctl room list 与 a2a ctl hub status 统筹核查所有活跃任务状态，确认安全窗口后由总控统一执行 a2a ctl hub restart。",
				callerRoom.RoomID, callerRoom.Slug, reason)
			if err := hub.Reconciler.Ingest(ctx, model.InboxEvent{
				MessageID: msgID, RoomID: concierge.RoomID, SenderOpenID: hub.Config.OwnerOpenID,
				Source: "cli", TargetRole: "coordinator", Body: body}); err != nil {
				return nil, err
			}
			hub.relayNotice(ctx, concierge.RoomID, callerRoom, msgID, body)
			return map[string]any{
				"status":            "forwarded_to_concierge",
				"concierge_room_id": concierge.RoomID,
				"from_room_id":      callerRoom.RoomID,
				"message_id":        msgID,
			}, nil
		}
	}
	return "pending_restart", hub.Reconciler.PendingRestart(ctx, command.TurnID)
}
