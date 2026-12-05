package console

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

type Snapshot struct {
	At           time.Time     `json:"at"`
	Hub          HubState      `json:"hub"`
	Nodes        []Node        `json:"nodes"`
	Rooms        []Room        `json:"rooms"`
	Health       Health        `json:"health"`
	Events       []Event       `json:"events"`
	Tasks        []Task        `json:"tasks"`
	Coordinators []AgentView   `json:"coordinators"`
	Workers      []AgentView   `json:"workers"`
	Models       []ModelHealth `json:"models"`
}

type Task struct {
	Workflow         *WorkflowSummary `json:"workflow,omitempty"`
	RoomID           string           `json:"room_id"`
	Slug             string           `json:"slug"`
	Kind             string           `json:"kind"`
	Status           string           `json:"status"`
	Persistent       bool             `json:"persistent"`
	CoordinatorModel string           `json:"coordinator_model"`
	WorkerCount      int              `json:"worker_count"`
	ActiveTurns      int              `json:"active_turns"`
	LastEventAt      int64            `json:"last_event_at"`
}

type WorkflowSummary struct {
	Template string               `json:"template"`
	Status   model.WorkflowStatus `json:"status"`
	Done     int                  `json:"done"`
	Total    int                  `json:"total"`
}

type AgentView struct {
	RoomID   string `json:"room_id"`
	TaskSlug string `json:"task_slug"`
	Role
}

type ModelHealth struct {
	Runner   string `json:"runner"`
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Health
	Status string `json:"status"`
}

type HubState struct {
	PID         int       `json:"pid"`
	StartedAt   time.Time `json:"started_at"`
	Uptime      float64   `json:"uptime_seconds"`
	WSConnected bool      `json:"ws_connected"`
}

type Node struct {
	Name           string          `json:"name"`
	State          model.Readiness `json:"state"`
	LastHeartbeat  *time.Time      `json:"last_heartbeat"`
	StateChangedAt *time.Time      `json:"state_changed_at"`
	ActiveTurns    int             `json:"active_turns"`
}

type Room struct {
	ID         string `json:"room_id"`
	Slug       string `json:"slug"`
	Kind       string `json:"kind"`
	Status     string `json:"status"`
	Persistent bool   `json:"persistent"`
	Roles      []Role `json:"roles"`
}

type Role struct {
	ID            string `json:"role_id"`
	Node          string `json:"node"`
	Runner        string `json:"runner"`
	Model         string `json:"model"`
	Provider      string `json:"provider"`
	SessionPrefix string `json:"session_prefix"`
	Enabled       bool   `json:"enabled"`
	Turns         []Turn `json:"turns"`
	roleType      string
}

type Turn struct {
	ID        string `json:"turn_id"`
	Phase     string `json:"phase"`
	Reason    string `json:"reason"`
	CreatedAt int64  `json:"created_at"`
	StartedAt int64  `json:"started_at"`
}

type Health struct {
	From          int64   `json:"from"`
	Turns         int64   `json:"turns"`
	Errors        int64   `json:"errors"`
	HTTP          int64   `json:"http"`
	Timeouts      int64   `json:"timeouts"`
	FairShare     int64   `json:"fair_share"`
	Queue         int64   `json:"queue"`
	Reconnect     int64   `json:"reconnect"`
	PeakWait      float64 `json:"peak_wait_seconds"`
	SlowWaitCount int64   `json:"slow_wait_count"`
}

type Event struct {
	ID        string `json:"id"`
	RoomID    string `json:"room_id"`
	TurnID    string `json:"turn_id"`
	Kind      string `json:"kind"`
	CreatedAt int64  `json:"created_at"`
}

func readRows(ctx context.Context, transaction *sql.Tx, query string, scan func(*sql.Rows) error, args ...any) error {
	rows, err := transaction.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func timestamp(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	return &value
}

func (console *Console) snapshot(ctx context.Context) (Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	now := time.Now()
	state := Snapshot{
		At: now,
		Hub: HubState{PID: os.Getpid(), StartedAt: console.config.Started,
			Uptime: max(0, now.Sub(console.config.Started).Seconds()), WSConnected: console.config.Connected()},
		Nodes: []Node{}, Rooms: []Room{}, Events: []Event{},
		Tasks: []Task{}, Coordinators: []AgentView{}, Workers: []AgentView{}, Models: []ModelHealth{},
		Health: Health{From: now.Add(-24*time.Hour).Unix() / 3600 * 3600},
	}
	transaction, err := console.config.ReadDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return state, err
	}
	defer transaction.Rollback()
	roomIndices := make(map[string]int)
	err = readRows(ctx, transaction, "SELECT room_id,slug,kind,status,persistent FROM rooms ORDER BY room_id", func(rows *sql.Rows) error {
		room := Room{Roles: []Role{}}
		if err := rows.Scan(&room.ID, &room.Slug, &room.Kind, &room.Status, &room.Persistent); err != nil {
			return err
		}
		roomIndices[room.ID] = len(state.Rooms)
		state.Rooms = append(state.Rooms, room)
		return nil
	})
	if err != nil {
		return state, err
	}
	roleIndices := make(map[[2]string]int)
	err = readRows(ctx, transaction, `SELECT room_id,role_id,node,runner,model,provider,substr(session_id,1,12),enabled,role_type
FROM agents ORDER BY room_id,role_id`, func(rows *sql.Rows) error {
		var roomID string
		role := Role{Turns: []Turn{}}
		if err := rows.Scan(&roomID, &role.ID, &role.Node, &role.Runner, &role.Model, &role.Provider, &role.SessionPrefix, &role.Enabled, &role.roleType); err != nil {
			return err
		}
		if index, ok := roomIndices[roomID]; ok {
			room := &state.Rooms[index]
			roleIndices[[2]string{roomID, role.ID}] = len(room.Roles)
			room.Roles = append(room.Roles, role)
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	activeTurns := make(map[string]int)
	err = readRows(ctx, transaction, `SELECT turns.room_id,role_id,turns.turn_id,phase,reason,turns.created_at,
COALESCE((SELECT MIN(created_at)*1000 FROM events WHERE turn_id=turns.turn_id AND kind='TurnStarted'),0),
COALESCE(json_extract(request_json,'$.agent.node'),'')
FROM turns WHERE phase IN ('Queued','Running') ORDER BY turns.created_at,turns.turn_id`, func(rows *sql.Rows) error {
		var roomID, roleID, node string
		var turn Turn
		if err := rows.Scan(&roomID, &roleID, &turn.ID, &turn.Phase, &turn.Reason, &turn.CreatedAt, &turn.StartedAt, &node); err != nil {
			return err
		}
		if roomIndex, ok := roomIndices[roomID]; ok {
			if roleIndex, ok := roleIndices[[2]string{roomID, roleID}]; ok {
				role := &state.Rooms[roomIndex].Roles[roleIndex]
				role.Turns = append(role.Turns, turn)
				if node == "" {
					node = role.Node
				}
			}
		}
		if turn.Phase == "Running" {
			activeTurns[node]++
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	err = readRows(ctx, transaction, `SELECT runner,provider,model,COALESCE(SUM(turns),0),COALESCE(SUM(errors),0),
COALESCE(SUM(http),0),COALESCE(SUM(timeout),0),COALESCE(SUM(fair_share),0),COALESCE(SUM(queue),0),
COALESCE(SUM(reconnect),0),COALESCE(MAX(max_wait),0),COALESCE(SUM(slow_wait_count),0)
FROM model_health WHERE hour>=? AND hour<=? GROUP BY runner,provider,model ORDER BY runner,provider,model`,
		func(rows *sql.Rows) error {
			health := ModelHealth{Status: "healthy"}
			if err := rows.Scan(&health.Runner, &health.Provider, &health.Model, &health.Turns,
				&health.Errors, &health.HTTP, &health.Timeouts, &health.FairShare, &health.Queue,
				&health.Reconnect, &health.PeakWait, &health.SlowWaitCount); err != nil {
				return err
			}
			health.From = state.Health.From
			if health.FairShare > 0 || health.Queue > 0 || health.Reconnect > 0 || health.SlowWaitCount > 0 || health.PeakWait > 45 {
				health.Status = "degraded"
			}
			if health.Errors > 0 || health.HTTP > 0 || health.Timeouts > 0 {
				health.Status = "alert"
			}
			state.Models = append(state.Models, health)
			state.Health.Turns += health.Turns
			state.Health.Errors += health.Errors
			state.Health.HTTP += health.HTTP
			state.Health.Timeouts += health.Timeouts
			state.Health.FairShare += health.FairShare
			state.Health.Queue += health.Queue
			state.Health.Reconnect += health.Reconnect
			state.Health.SlowWaitCount += health.SlowWaitCount
			state.Health.PeakWait = max(state.Health.PeakWait, health.PeakWait)
			return nil
		}, state.Health.From, now.Unix()/3600*3600)
	if err != nil {
		return state, err
	}
	lastEvents := make(map[string]int64)
	err = readRows(ctx, transaction, `SELECT room_id,COALESCE((SELECT MAX(created_at) FROM events WHERE room_id=rooms.room_id),0) FROM rooms`, func(rows *sql.Rows) error {
		var roomID string
		var at int64
		if err := rows.Scan(&roomID, &at); err != nil {
			return err
		}
		lastEvents[roomID] = at
		return nil
	})
	if err != nil {
		return state, err
	}
	workflows := make(map[string]*WorkflowSummary)
	err = readRows(ctx, transaction, "SELECT room_id,template,spec_json,state_json FROM workflows", func(rows *sql.Rows) error {
		var wf model.Workflow
		var spec, execution string
		if err := rows.Scan(&wf.RoomID, &wf.Template, &spec, &execution); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(spec), &wf.Spec); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(execution), &wf.State); err != nil {
			return err
		}
		done, total := workflow.Progress(wf)
		workflows[wf.RoomID] = &WorkflowSummary{Template: wf.Template, Status: workflow.DeriveStatus(wf.Spec, wf.State), Done: done, Total: total}
		return nil
	})
	if err != nil {
		return state, err
	}
	for _, room := range state.Rooms {
		task := Task{RoomID: room.ID, Slug: room.Slug, Kind: room.Kind, Status: room.Status,
			Persistent: room.Persistent, LastEventAt: lastEvents[room.ID], Workflow: workflows[room.ID]}
		for _, role := range room.Roles {
			view := AgentView{RoomID: room.ID, TaskSlug: room.Slug, Role: role}
			if role.roleType == "coordinator" {
				task.CoordinatorModel = role.Model
				state.Coordinators = append(state.Coordinators, view)
			} else {
				task.WorkerCount++
				state.Workers = append(state.Workers, view)
			}
			for _, turn := range role.Turns {
				if turn.Phase == "Running" {
					task.ActiveTurns++
				}
			}
		}
		state.Tasks = append(state.Tasks, task)
	}
	err = readRows(ctx, transaction, `SELECT id,room_id,turn_id,kind,created_at
FROM events ORDER BY created_at DESC,rowid DESC LIMIT 50`, func(rows *sql.Rows) error {
		var event Event
		if err := rows.Scan(&event.ID, &event.RoomID, &event.TurnID, &event.Kind, &event.CreatedAt); err != nil {
			return err
		}
		state.Events = append(state.Events, event)
		return nil
	})
	if err != nil {
		return state, err
	}
	if err := transaction.Commit(); err != nil {
		return state, err
	}
	nodes := console.config.States()
	for _, name := range []string{"boe-cn", "mac"} {
		status, exists := nodes[name]
		if !exists {
			status.State = model.NotReady
		}
		state.Nodes = append(state.Nodes, Node{Name: name, State: status.State,
			LastHeartbeat: timestamp(status.LastLeaseMono), StateChangedAt: timestamp(status.StateChangedAt),
			ActiveTurns: activeTurns[name]})
	}
	return state, nil
}
