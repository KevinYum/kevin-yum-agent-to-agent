package console

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
)

type Snapshot struct {
	DisplayLimit    int           `json:"display_limit"`
	At              time.Time     `json:"at"`
	Hub             HubState      `json:"hub"`
	Nodes           []Node        `json:"nodes"`
	Rooms           []Room        `json:"rooms"`
	Health          Health        `json:"health"`
	Events          []Event       `json:"events"`
	Tasks           []Task        `json:"tasks"`
	Coordinators    []AgentView   `json:"coordinators"`
	Workers         []AgentView   `json:"workers"`
	Models          []ModelHealth `json:"models"`
	Models10m       []ModelHealth `json:"models_10m"`
	Models24h       []ModelHealth `json:"models_24h"`
	Health24h       Health        `json:"health_24h"`
	FailureRevision int64         `json:"failure_revision"`
	ErrorRevision   int64         `json:"error_revision"`
}

type Task struct {
	RoomState        string `json:"room_state"`
	DisplayState     string `json:"display_state"`
	LastActivityAt   int64  `json:"last_activity_at"`
	RoomID           string `json:"room_id"`
	Slug             string `json:"slug"`
	Name             string `json:"name"`
	Kind             string `json:"kind"`
	Status           string `json:"status"`
	Persistent       bool   `json:"persistent"`
	CoordinatorModel string `json:"coordinator_model"`
	WorkerCount      int    `json:"worker_count"`
	ActiveTurns      int    `json:"active_turns"`
	LastEventAt      int64  `json:"last_event_at"`
}

type AgentView struct {
	RoomID   string `json:"room_id"`
	TaskSlug string `json:"task_slug"`
	TaskName string `json:"task_name"`
	Role
}

type ModelHealth struct {
	Runner   string `json:"runner"`
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Health
	Status      string       `json:"status"`
	ErrorRate   *float64     `json:"error_rate"`
	ErrorTurns  int64        `json:"error_turns"`
	MetricBasis string       `json:"metric_basis"`
	Requests    int64        `json:"requests"`
	OK          int64        `json:"ok"`
	Other       int64        `json:"other"`
	Legacy      *ModelHealth `json:"legacy,omitempty"`
}

type HubState struct {
	Version     string    `json:"version"`
	PID         int       `json:"pid"`
	StartedAt   time.Time `json:"started_at"`
	Uptime      float64   `json:"uptime_seconds"`
	WSConnected bool      `json:"ws_connected"`
}

type Node struct {
	Version        string          `json:"version"`
	Draining       bool            `json:"draining"`
	Name           string          `json:"name"`
	State          model.Readiness `json:"state"`
	LastHeartbeat  *time.Time      `json:"last_heartbeat"`
	StateChangedAt *time.Time      `json:"state_changed_at"`
	ActiveTurns    int             `json:"active_turns"`
	Caps           []string        `json:"caps"`
}

type Room struct {
	Progress       *model.ProgressSnapshot `json:"progress,omitempty"`
	RoomState      string                  `json:"room_state"`
	DisplayState   string                  `json:"display_state"`
	LastActivityAt int64                   `json:"last_activity_at"`
	ActiveTimers   int                     `json:"active_timers"`
	WaitingGate    bool                    `json:"waiting_gate"`
	ID             string                  `json:"room_id"`
	Slug           string                  `json:"slug"`
	Name           string                  `json:"name"`
	Kind           string                  `json:"kind"`
	Status         string                  `json:"status"`
	Persistent     bool                    `json:"persistent"`
	Roles          []Role                  `json:"roles"`
}

type Role struct {
	LastOutcome     string `json:"last_outcome"`
	LastOutcomeAt   int64  `json:"last_outcome_at,omitempty"`
	ErrorClearedAt  int64  `json:"error_cleared_at,omitempty"`
	ErrorSuperseded bool   `json:"error_superseded,omitempty"`
	DisplayState    string `json:"display_state"`
	LastActivityAt  int64  `json:"last_activity_at"`
	ID              string `json:"role_id"`
	Node            string `json:"node"`
	Runner          string `json:"runner"`
	Model           string `json:"model"`
	Provider        string `json:"provider"`
	ActiveProvider  string `json:"active_provider,omitempty"`
	ActiveModel     string `json:"active_model,omitempty"`
	SessionPrefix   string `json:"session_prefix"`
	Enabled         bool   `json:"enabled"`
	ActiveTimers    int    `json:"active_timers,omitempty"`
	TimerInterval   int64  `json:"timer_interval,omitempty"`
	Turns           []Turn `json:"turns"`
	roleType        string
}

type Turn struct {
	WorkflowID     string `json:"workflow_id,omitempty"`
	WorkflowNodeID string `json:"workflow_node_id,omitempty"`
	Trigger        string `json:"trigger,omitempty"`
	ID             string `json:"turn_id"`
	Phase          string `json:"phase"`
	Reason         string `json:"reason"`
	CreatedAt      int64  `json:"created_at"`
	StartedAt      int64  `json:"started_at"`
}

type Health struct {
	From            int64   `json:"from"`
	Turns           int64   `json:"turns"`
	Errors          int64   `json:"errors"`
	HTTP            int64   `json:"http"`
	Timeouts        int64   `json:"timeouts"`
	FairShare       int64   `json:"fair_share"`
	Queue           int64   `json:"queue"`
	Reconnect       int64   `json:"reconnect"`
	PeakWait        float64 `json:"peak_wait_seconds"`
	SlowWaitCount   int64   `json:"slow_wait_count"`
	Quota           int64   `json:"quota"`
	AffectedTurns   int64   `json:"affected_turns"`
	ClassifiedTurns int64   `json:"classified_turns"`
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

func (console *Console) Snapshot(ctx context.Context) (Snapshot, error) {
	return console.snapshot(ctx)
}

func (health *ModelHealth) classify() {
	health.Status, health.ErrorRate = "no_samples", nil
	health.ErrorTurns = max(health.Errors, health.AffectedTurns)
	if health.Turns == 0 {
		return
	}
	if health.MetricBasis == "request" {
		health.ErrorTurns = health.Errors
	} else if health.Provider == "model_hub" && health.ClassifiedTurns < health.Turns {
		health.ErrorTurns = health.AffectedTurns
		health.Status = "incomplete"
		return
	}
	rate := 100 * float64(health.ErrorTurns) / float64(health.Turns)
	health.ErrorRate, health.Status = &rate, "healthy"
	if rate >= 5 {
		health.Status = "degraded"
	}
	if rate > 15 {
		health.Status = "alert"
	}
}

func (console *Console) snapshot(ctx context.Context) (Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	now := console.config.Now()
	state := Snapshot{
		DisplayLimit: console.config.DisplayLimit,
		At:           now,
		Hub: HubState{PID: os.Getpid(), StartedAt: console.config.Started, Version: version.Version,
			Uptime: max(0, now.Sub(console.config.Started).Seconds()), WSConnected: console.config.Connected()},
		Nodes: []Node{}, Rooms: []Room{}, Events: []Event{},
		Tasks: []Task{}, Coordinators: []AgentView{}, Workers: []AgentView{}, Models: []ModelHealth{},
	}
	transaction, err := console.config.ReadDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return state, err
	}
	defer transaction.Rollback()
	roomIndices := make(map[string]int)
	err = readRows(ctx, transaction, `SELECT room_id,slug,kind,status,persistent,
COALESCE(NULLIF(trim((SELECT value FROM meta WHERE key='chat_name:'||room_id)),''),slug),
COALESCE((SELECT value FROM meta WHERE key='room_state:'||room_id),''),last_seen_create_time,
COALESCE((SELECT value FROM meta WHERE key='room_progress:'||room_id),''),
COALESCE((SELECT status IN ('draft','waiting_gate') OR json_extract(state_json,'$.pending_revision') IS NOT NULL
FROM workflows WHERE room_id=rooms.room_id AND archived=0 ORDER BY seq DESC LIMIT 1),0)
FROM rooms ORDER BY room_id`, func(rows *sql.Rows) error {
		room := Room{Roles: []Role{}}
		var progress string
		if err := rows.Scan(&room.ID, &room.Slug, &room.Kind, &room.Status, &room.Persistent, &room.Name, &room.RoomState, &room.LastActivityAt, &progress, &room.WaitingGate); err != nil {
			return err
		}
		if progress != "" {
			if err := json.Unmarshal([]byte(progress), &room.Progress); err != nil {
				slog.Warn("Ignoring corrupt room progress", "room_id", room.ID, "error", err)
				room.Progress = nil
			}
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
		role.Model = model.ModelName(role.Model)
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
	err = readRows(ctx, transaction, roleActivityQuery, func(rows *sql.Rows) error {
		var roomID, roleID, outcome string
		var activity, outcomeAt int64
		if err := rows.Scan(&roomID, &roleID, &activity, &outcome, &outcomeAt); err != nil {
			return err
		}
		if roomIndex, ok := roomIndices[roomID]; ok {
			room := &state.Rooms[roomIndex]
			room.LastActivityAt = max(room.LastActivityAt, activity)
			if roleIndex, ok := roleIndices[[2]string{roomID, roleID}]; ok {
				room.Roles[roleIndex].LastActivityAt = activity
				room.Roles[roleIndex].LastOutcome = outcome
				room.Roles[roleIndex].LastOutcomeAt = outcomeAt
			}
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	err = readRows(ctx, transaction, `SELECT key, value FROM meta WHERE key LIKE 'error_cleared_at:%'`, func(rows *sql.Rows) error {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return err
		}
		rest := strings.TrimPrefix(key, "error_cleared_at:")
		roomID, roleID, ok := strings.Cut(rest, ":")
		if !ok {
			return nil
		}
		clearedAt, convErr := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if convErr != nil {
			return nil
		}
		if roomIndex, exists := roomIndices[roomID]; exists {
			if roleIndex, exists := roleIndices[[2]string{roomID, roleID}]; exists {
				state.Rooms[roomIndex].Roles[roleIndex].ErrorClearedAt = clearedAt
			}
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	err = readRows(ctx, transaction, `SELECT room_id,COALESCE(NULLIF(target_role,''),'coordinator'),MAX(created_at)
FROM inbox_events GROUP BY room_id,COALESCE(NULLIF(target_role,''),'coordinator')`, func(rows *sql.Rows) error {
		var roomID, roleID string
		var activity int64
		if err := rows.Scan(&roomID, &roleID, &activity); err != nil {
			return err
		}
		if roomIndex, ok := roomIndices[roomID]; ok {
			room := &state.Rooms[roomIndex]
			room.LastActivityAt = max(room.LastActivityAt, activity)
			if roleIndex, ok := roleIndices[[2]string{roomID, roleID}]; ok {
				role := &room.Roles[roleIndex]
				role.LastActivityAt = max(role.LastActivityAt, activity)
			}
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	activeTurns := make(map[string]int)
	err = readRows(ctx, transaction, `SELECT turns.room_id,role_id,turns.turn_id,phase,reason,turns.created_at,
COALESCE((SELECT MIN(created_at)*1000 FROM events WHERE turn_id=turns.turn_id AND kind='TurnStarted'),0),
COALESCE(json_extract(request_json,'$.agent.node'),''),
COALESCE(json_extract(request_json,'$.agent.provider'),''),
COALESCE(json_extract(request_json,'$.agent.model'),''),
COALESCE((SELECT provider FROM model_request_metrics_1m WHERE turn_id=turns.turn_id AND provider!='' ORDER BY updated_at DESC, minute DESC LIMIT 1),''),
COALESCE((SELECT model FROM model_request_metrics_1m WHERE turn_id=turns.turn_id AND provider!='' ORDER BY updated_at DESC, minute DESC LIMIT 1),''),
workflow_id,workflow_node_id,trigger
FROM turns WHERE phase IN ('Queued','Running') ORDER BY turns.created_at,turns.turn_id`, func(rows *sql.Rows) error {
		var roomID, roleID, node, reqProvider, reqModel, liveProvider, liveModel string
		var turn Turn
		if err := rows.Scan(&roomID, &roleID, &turn.ID, &turn.Phase, &turn.Reason, &turn.CreatedAt, &turn.StartedAt,
			&node, &reqProvider, &reqModel, &liveProvider, &liveModel, &turn.WorkflowID, &turn.WorkflowNodeID, &turn.Trigger); err != nil {
			return err
		}
		if roomIndex, ok := roomIndices[roomID]; ok {
			if roleIndex, ok := roleIndices[[2]string{roomID, roleID}]; ok {
				role := &state.Rooms[roomIndex].Roles[roleIndex]
				role.Turns = append(role.Turns, turn)
				if turn.Phase == "Running" {
					if liveProvider != "" {
						role.ActiveProvider = liveProvider
						if liveModel != "" {
							role.ActiveModel = liveModel
						}
					} else if reqProvider != "" && reqProvider != "auto" {
						role.ActiveProvider = reqProvider
						if reqModel != "" {
							role.ActiveModel = reqModel
						}
					}
				}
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
	err = readRows(ctx, transaction, `SELECT room_id, role_id, COUNT(*), COALESCE(MIN(NULLIF(interval,0)),0) FROM timers WHERE remaining > 0 GROUP BY room_id, role_id`, func(rows *sql.Rows) error {
		var roomID, roleID string
		var count int
		var interval int64
		if err := rows.Scan(&roomID, &roleID, &count, &interval); err != nil {
			return err
		}
		if roomIndex, ok := roomIndices[roomID]; ok {
			state.Rooms[roomIndex].ActiveTimers += count
			if roleIndex, ok := roleIndices[[2]string{roomID, roleID}]; ok {
				state.Rooms[roomIndex].Roles[roleIndex].ActiveTimers = count
				state.Rooms[roomIndex].Roles[roleIndex].TimerInterval = interval
			}
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	nodes := console.config.States()
	state.Models10m, state.Health, err = readRequestModels(ctx, transaction, state.Rooms, nodes, (now.Unix()-600)/60*60, now.Unix()/60*60, false)
	if err != nil {
		return state, err
	}
	state.Models24h, state.Health24h, err = readRequestModels(ctx, transaction, state.Rooms, nodes, (now.Unix()-86400)/60*60, now.Unix()/60*60, true)
	if err != nil {
		return state, err
	}
	state.Models = state.Models10m
	if err := transaction.QueryRowContext(ctx, `SELECT COALESCE(MAX(rowid),0) FROM events WHERE kind='TurnFailed'`).Scan(&state.FailureRevision); err != nil {
		return state, err
	}
	if err := transaction.QueryRowContext(ctx, `SELECT COALESCE((SELECT value FROM meta WHERE key='health_error_revision'),0)`).Scan(&state.ErrorRevision); err != nil {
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
		if roomIndex, ok := roomIndices[roomID]; ok {
			state.Rooms[roomIndex].LastActivityAt = max(state.Rooms[roomIndex].LastActivityAt, at*1000)
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	state.Rooms = PrioritizeRooms(state.Rooms)
	for _, room := range state.Rooms {
		task := Task{RoomID: room.ID, Slug: room.Slug, Name: room.Name, Kind: room.Kind, Status: room.Status,
			RoomState: room.RoomState, DisplayState: room.DisplayState, LastActivityAt: room.LastActivityAt,
			Persistent: room.Persistent, LastEventAt: lastEvents[room.ID]}
		for _, role := range room.Roles {
			view := AgentView{RoomID: room.ID, TaskSlug: room.Slug, TaskName: room.Name, Role: role}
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
	for _, name := range []string{"boe-cn", "mac"} {
		status, exists := nodes[name]
		if !exists {
			status.State = model.NotReady
		}
		state.Nodes = append(state.Nodes, Node{Name: name, State: status.State,
			Version: status.Version, Draining: status.Draining,
			LastHeartbeat: timestamp(status.LastLeaseMono), StateChangedAt: timestamp(status.StateChangedAt),
			ActiveTurns: activeTurns[name], Caps: slices.Clone(status.Caps)})
	}
	return state, nil
}

func readRequestModels(ctx context.Context, tx *sql.Tx, rooms []Room, nodes map[string]model.NodeStatus, from, until int64, legacy24h bool) ([]ModelHealth, Health, error) {
	table, column, legacyFrom, legacyUntil := "model_health_1m", "minute", from, until
	if legacy24h {
		table, column, legacyFrom, legacyUntil = "model_health", "hour", from/3600*3600, until/3600*3600
	}
	legacy, _, err := readModels(ctx, tx, rooms, table, column, legacyFrom, legacyUntil)
	total := Health{From: from}
	if err != nil {
		return nil, total, err
	}
	type key = [3]string
	models := make(map[key]ModelHealth)
	supported := make(map[key]bool)
	known := make(map[key]bool)
	addNode := func(k key, node string) {
		capable := slices.Contains(nodes[node].Caps, model.HealthRequestV1)
		supported[k] = (!known[k] || supported[k]) && capable
		known[k] = true
	}
	for _, room := range rooms {
		for _, role := range room.Roles {
			addNode(key{role.Runner, role.Provider, role.Model}, role.Node)
		}
	}
	err = readRows(ctx, tx, fmt.Sprintf(`SELECT DISTINCT runner,provider,COALESCE(NULLIF(trim(model),''),'default'),node
FROM %s WHERE %s>=? AND %s<=?`, table, column, column), func(rows *sql.Rows) error {
		var k key
		var node string
		if err := rows.Scan(&k[0], &k[1], &k[2], &node); err != nil {
			return err
		}
		addNode(k, node)
		return nil
	}, legacyFrom, legacyUntil)
	if err != nil {
		return nil, total, err
	}
	for _, old := range legacy {
		k := key{old.Runner, old.Provider, old.Model}
		health := ModelHealth{Runner: old.Runner, Provider: old.Provider, Model: old.Model,
			Health: Health{From: from, PeakWait: old.PeakWait, SlowWaitCount: old.SlowWaitCount}, MetricBasis: "request", Status: "no_samples"}
		if !known[k] || !supported[k] {
			health.Status = "upgrade_required"
			if legacy24h && old.Turns > 0 {
				old.MetricBasis = "legacy_turn"
				health.Legacy = &old
			}
		}
		models[k] = health
		total.PeakWait = max(total.PeakWait, old.PeakWait)
		total.SlowWaitCount += old.SlowWaitCount
	}
	err = readRows(ctx, tx, `SELECT runner,provider,model,SUM(ok),SUM(err),SUM(fair_share),SUM(queue),
SUM(http),SUM(timeout),SUM(quota),SUM(reconnect),SUM(other)
FROM model_request_metrics_1m WHERE minute>=? AND minute<=?
GROUP BY runner,provider,model HAVING SUM(ok)+SUM(err)>0`, func(rows *sql.Rows) error {
		health := ModelHealth{Health: Health{From: from}, MetricBasis: "request"}
		if err := rows.Scan(&health.Runner, &health.Provider, &health.Model, &health.OK, &health.Errors,
			&health.FairShare, &health.Queue, &health.HTTP, &health.Timeouts, &health.Quota, &health.Reconnect, &health.Other); err != nil {
			return err
		}
		health.Requests = health.OK + health.Errors
		health.Turns = health.Requests
		health.classify()
		k := key{health.Runner, health.Provider, health.Model}
		health.PeakWait = models[k].PeakWait
		health.SlowWaitCount = models[k].SlowWaitCount
		models[k] = health
		total.Turns += health.Requests
		total.Errors += health.Errors
		total.FairShare += health.FairShare
		total.Queue += health.Queue
		total.HTTP += health.HTTP
		total.Timeouts += health.Timeouts
		total.Quota += health.Quota
		total.Reconnect += health.Reconnect
		return nil
	}, from, until)
	result := make([]ModelHealth, 0, len(models))
	for _, health := range models {
		result = append(result, health)
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.Runner != b.Runner {
			return a.Runner < b.Runner
		}
		if a.Provider != b.Provider {
			return a.Provider < b.Provider
		}
		return a.Model < b.Model
	})
	return result, total, err
}

func readModels(ctx context.Context, transaction *sql.Tx, rooms []Room, table, column string, from, until int64) ([]ModelHealth, Health, error) {
	models := []ModelHealth{}
	total := Health{From: from}
	err := readRows(ctx, transaction, fmt.Sprintf(`SELECT runner,provider,COALESCE(NULLIF(trim(model),''),'default') AS model_name,
SUM(turns),SUM(errors),SUM(http),SUM(timeout),SUM(fair_share),SUM(queue),SUM(reconnect),MAX(max_wait),
SUM(slow_wait_count),SUM(quota),SUM(affected_turns),SUM(classified_turns)
FROM %s WHERE %s>=? AND %s<=? GROUP BY runner,provider,model_name`, table, column, column), func(rows *sql.Rows) error {
		health := ModelHealth{Health: Health{From: from}}
		if err := rows.Scan(&health.Runner, &health.Provider, &health.Model, &health.Turns,
			&health.Errors, &health.HTTP, &health.Timeouts, &health.FairShare, &health.Queue,
			&health.Reconnect, &health.PeakWait, &health.SlowWaitCount,
			&health.Quota, &health.AffectedTurns, &health.ClassifiedTurns); err != nil {
			return err
		}
		health.classify()
		models = append(models, health)
		total.Turns += health.Turns
		total.Errors += health.Errors
		total.HTTP += health.HTTP
		total.Timeouts += health.Timeouts
		total.FairShare += health.FairShare
		total.Queue += health.Queue
		total.Reconnect += health.Reconnect
		total.SlowWaitCount += health.SlowWaitCount
		total.PeakWait = max(total.PeakWait, health.PeakWait)
		total.Quota += health.Quota
		total.AffectedTurns += health.AffectedTurns
		total.ClassifiedTurns += health.ClassifiedTurns
		return nil
	}, from, until)
	if err != nil {
		return nil, total, err
	}
	seen := make(map[[3]string]bool)
	for _, health := range models {
		seen[[3]string{health.Runner, health.Provider, health.Model}] = true
	}
	for _, room := range rooms {
		for _, role := range room.Roles {
			key := [3]string{role.Runner, role.Provider, role.Model}
			if !seen[key] {
				health := ModelHealth{Runner: role.Runner, Provider: role.Provider, Model: role.Model, Health: Health{From: from}}
				health.classify()
				models = append(models, health)
				seen[key] = true
			}
		}
	}
	sort.Slice(models, func(first, second int) bool {
		left, right := models[first], models[second]
		if left.Runner != right.Runner {
			return left.Runner < right.Runner
		}
		if left.Provider != right.Provider {
			return left.Provider < right.Provider
		}
		return left.Model < right.Model
	})
	return models, total, nil
}
