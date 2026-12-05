package console

import (
	"cmp"
	"fmt"
	"slices"
)

const DefaultDisplayLimit = 8

const roleActivityQuery = `WITH alerts AS (
SELECT DISTINCT turn_id FROM outbox WHERE kind='alert' AND json_extract(payload_json,'$.tag')='ROLE_ERROR'
), history AS (
SELECT turns.room_id,turns.role_id,turns.rowid AS turn_order,
MAX(turns.created_at,COALESCE(MAX(events.created_at)*1000,0)) AS activity_at,
CASE WHEN turns.phase='Failed' OR alerts.turn_id IS NOT NULL THEN 'Failed'
WHEN turns.phase='Succeeded' THEN 'Succeeded' ELSE '' END AS outcome,
COALESCE(MAX(CASE WHEN events.kind IN ('TurnFailed','TurnSucceeded','TurnInterrupted') THEN events.created_at*1000 END),turns.created_at) AS outcome_at,
COALESCE(MAX(CASE WHEN events.kind IN ('TurnFailed','TurnSucceeded','TurnInterrupted') THEN events.rowid END),0) AS outcome_order
FROM turns LEFT JOIN events ON events.turn_id=turns.turn_id AND events.room_id=turns.room_id
LEFT JOIN alerts ON alerts.turn_id=turns.turn_id GROUP BY turns.turn_id
), ranked AS (
SELECT room_id,role_id,outcome,MAX(activity_at) OVER (PARTITION BY room_id,role_id) AS last_activity_at,
ROW_NUMBER() OVER (PARTITION BY room_id,role_id ORDER BY (outcome!='') DESC,outcome_at DESC,outcome_order DESC,turn_order DESC) AS ranking
FROM history
)
SELECT room_id,role_id,last_activity_at,outcome FROM ranked WHERE ranking=1`

func (role Role) Running() bool {
	for _, turn := range role.Turns {
		if turn.Phase == "Running" {
			return true
		}
	}
	return false
}

func (role Role) Queued() bool {
	for _, turn := range role.Turns {
		if turn.Phase == "Queued" {
			return true
		}
	}
	return false
}

func (role Role) Active() bool {
	return role.Running() || role.Queued()
}

func (role Role) State() string {
	if role.Running() {
		return "Running"
	}
	if role.Enabled && role.LastOutcome == "Failed" {
		return "Error"
	}
	return "Idle"
}

func (room Room) HasActiveWork() bool {
	if room.ActiveTimers > 0 {
		return true
	}
	for _, role := range room.Roles {
		if role.Active() {
			return true
		}
	}
	return false
}

func (room Room) State() string {
	if room.Status == "closed" {
		return "closed"
	}
	for _, role := range room.Roles {
		if role.State() == "Error" {
			return "error"
		}
	}
	if room.HasActiveWork() {
		return "active"
	}
	if room.RoomState == "NEED_INPUT" {
		return "need_input"
	}
	if room.RoomState == "DONE_PAUSED" {
		return "done"
	}
	if room.Status == "active" {
		if room.Kind == "concierge" {
			return "active"
		}
		return "need_input"
	}
	return "paused"
}

func (room Room) Priority() int {
	switch room.State() {
	case "error":
		return 0
	case "need_input":
		return 1
	case "active":
		return 2
	case "done", "paused":
		return 3
	default:
		return 4
	}
}

func (room Room) Icon() string {
	switch room.State() {
	case "error":
		return "🚨"
	case "need_input":
		return "🙋"
	case "active":
		return "🟢"
	case "done":
		return "✅"
	case "paused":
		return "⏸️"
	default:
		return ""
	}
}

func (room Room) Label() string {
	switch room.State() {
	case "error":
		return "🚨 error"
	case "need_input":
		return "🙋 need_input"
	case "active":
		return "🟢 active"
	case "done":
		return "✅ done"
	case "paused":
		return "⏸️ paused"
	default:
		return "closed"
	}
}

func (room Room) RoleCounts() string {
	errors, running := 0, 0
	for _, role := range room.Roles {
		switch role.State() {
		case "Error":
			errors++
		case "Running":
			running++
		}
	}
	if errors > 0 && running > 0 {
		return fmt.Sprintf("%d error · %d running", errors, running)
	}
	if errors > 0 {
		return fmt.Sprintf("%d error", errors)
	}
	if running > 0 {
		return fmt.Sprintf("%d running", running)
	}
	if room.ActiveTimers > 0 {
		return "定时巡检中"
	}
	return ""
}

func PrioritizeRooms(rooms []Room) []Room {
	ordered := append([]Room{}, rooms...)
	rolePriority := map[string]int{"Error": 0, "Running": 1, "Idle": 2}
	for index := range ordered {
		room := &ordered[index]
		room.Roles = append([]Role{}, room.Roles...)
		for roleIndex := range room.Roles {
			room.Roles[roleIndex].DisplayState = room.Roles[roleIndex].State()
		}
		slices.SortFunc(room.Roles, func(left, right Role) int {
			if order := cmp.Compare(rolePriority[left.State()], rolePriority[right.State()]); order != 0 {
				return order
			}
			if order := cmp.Compare(right.LastActivityAt, left.LastActivityAt); order != 0 {
				return order
			}
			return cmp.Compare(left.ID, right.ID)
		})
		room.DisplayState = room.State()
	}
	slices.SortFunc(ordered, func(left, right Room) int {
		if order := cmp.Compare(left.Priority(), right.Priority()); order != 0 {
			return order
		}
		if order := cmp.Compare(right.LastActivityAt, left.LastActivityAt); order != 0 {
			return order
		}
		return cmp.Compare(left.ID, right.ID)
	})
	return ordered
}

func VisibleRooms(rooms []Room, limit int) ([]Room, int) {
	if limit <= 0 {
		limit = DefaultDisplayLimit
	}
	visible := []Room{}
	hidden := 0
	for _, room := range PrioritizeRooms(rooms) {
		priority := room.Priority()
		if priority > 3 {
			continue
		}
		if priority < 3 || len(visible) < limit {
			visible = append(visible, room)
		} else {
			hidden++
		}
	}
	return visible, hidden
}
