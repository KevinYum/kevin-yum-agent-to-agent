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
	"github.com/google/uuid"
)

type Command struct {
	Operation string      `json:"operation"`
	Room      model.Room  `json:"room"`
	Agent     model.Agent `json:"agent"`
	Timer     model.Timer `json:"timer"`
	TurnID    string      `json:"turn_id"`
	MessageID string      `json:"message_id"`
	Text      string      `json:"text"`
	Path      string      `json:"path"`
	Name      string      `json:"name"`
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
	if agent.Model == "" {
		switch agent.Runner {
		case "agy":
			agent.Model = "gemini-4-neon-high"
		case "codex":
			agent.Model = "ferry-gpt-6-astra-ap"
		}
	}
	if agent.Runner == "codex" && agent.Provider == "" {
		agent.Provider = "ferry"
	}
	return agent
}

func (hub *Hub) admin(writer http.ResponseWriter, request *http.Request) {
	var command Command
	writer.Header().Set("Content-Type", "application/json")
	if err := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1024*1024)).Decode(&command); err != nil {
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

func (hub *Hub) Execute(ctx context.Context, command Command) (any, error) {
	switch command.Operation {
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
		err := hub.Store.Write(ctx, func(transaction *store.Tx) error {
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
			return transaction.PutAgent(agent)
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
		if command.Operation != "say" {
			text = "/" + strings.TrimPrefix(command.Operation, "room ")
		}
		if command.MessageID == "" {
			command.MessageID = uuid.NewString()
		}
		if command.Operation == "say" && command.TurnID != "" && command.Agent.RoleID != "" && command.Agent.RoleID != "coordinator" {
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
		return command.MessageID, hub.Reconciler.Ingest(ctx, model.InboxEvent{
			MessageID: command.MessageID, RoomID: command.Room.RoomID, SenderOpenID: hub.Config.OwnerOpenID,
			Source: "cli", TargetRole: command.Agent.RoleID, Body: text})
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
	default:
		return nil, fmt.Errorf("unknown operation %q", command.Operation)
	}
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
