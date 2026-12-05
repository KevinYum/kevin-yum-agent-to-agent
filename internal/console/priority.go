package console

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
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
SELECT room_id,role_id,outcome,outcome_at,MAX(activity_at) OVER (PARTITION BY room_id,role_id) AS last_activity_at,
ROW_NUMBER() OVER (PARTITION BY room_id,role_id ORDER BY (outcome!='') DESC,outcome_at DESC,outcome_order DESC,turn_order DESC) AS ranking
FROM history
)
SELECT room_id,role_id,last_activity_at,outcome,outcome_at FROM ranked WHERE ranking=1`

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

func (role Role) Scheduled() bool {
	return role.Enabled && role.ActiveTimers > 0
}

func (role Role) Active() bool {
	return role.Running() || role.Queued()
}

func (role Role) State() string {
	if role.Running() {
		return "Running"
	}
	if role.Enabled && role.LastOutcome == "Failed" && !role.ErrorSuperseded &&
		(role.ErrorClearedAt == 0 || role.LastOutcomeAt > role.ErrorClearedAt) {
		return "Error"
	}
	return "Idle"
}

func applyWorkerErrorRecovery(room *Room) {
	var coordSucceededAt int64
	for _, role := range room.Roles {
		if role.ID == "coordinator" && role.LastOutcome == "Succeeded" {
			coordSucceededAt = role.LastOutcomeAt
			break
		}
	}
	if coordSucceededAt == 0 {
		return
	}
	for i := range room.Roles {
		role := &room.Roles[i]
		if role.ID == "coordinator" || !role.Enabled || role.Running() || role.LastOutcome != "Failed" || role.LastOutcomeAt == 0 {
			continue
		}
		if role.ErrorClearedAt > 0 && role.LastOutcomeAt <= role.ErrorClearedAt {
			continue
		}
		if coordSucceededAt <= role.LastOutcomeAt {
			continue
		}
		for _, sibling := range room.Roles {
			if sibling.ID == role.ID || sibling.ID == "coordinator" {
				continue
			}
			if sibling.LastOutcome == "Succeeded" && sibling.LastOutcomeAt > role.LastOutcomeAt {
				role.ErrorSuperseded = true
				break
			}
			if !sibling.Enabled {
				continue
			}
			for _, turn := range sibling.Turns {
				if turn.Phase == "Running" && turn.CreatedAt > role.LastOutcomeAt {
					role.ErrorSuperseded = true
					break
				}
			}
			if role.ErrorSuperseded {
				break
			}
		}
	}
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
	if room.WaitingGate || room.RoomState == "NEED_INPUT" {
		return "need_input"
	}
	if room.HasActiveWork() {
		return "active"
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
	errors, running, scheduled := 0, 0, 0
	for _, role := range room.Roles {
		switch role.State() {
		case "Error":
			errors++
		case "Running":
			running++
		default:
			if role.Scheduled() {
				scheduled++
			}
		}
	}
	var parts []string
	if errors > 0 {
		parts = append(parts, fmt.Sprintf("%d error", errors))
	}
	if running > 0 {
		parts = append(parts, fmt.Sprintf("%d running", running))
	}
	if scheduled > 0 {
		parts = append(parts, fmt.Sprintf("%d 定时", scheduled))
	}
	if len(parts) > 0 {
		return strings.Join(parts, " · ")
	}
	if room.ActiveTimers > 0 {
		return "定时巡检中"
	}
	return ""
}

func roleOrder(role Role) int {
	switch role.State() {
	case "Error":
		return 0
	case "Running":
		return 1
	default:
		if role.Scheduled() {
			return 2
		}
		return 3
	}
}

func PrioritizeRooms(rooms []Room) []Room {
	ordered := append([]Room{}, rooms...)
	for index := range ordered {
		room := &ordered[index]
		room.Roles = append([]Role{}, room.Roles...)
		applyWorkerErrorRecovery(room)
		for roleIndex := range room.Roles {
			room.Roles[roleIndex].DisplayState = room.Roles[roleIndex].State()
		}
		slices.SortFunc(room.Roles, func(left, right Role) int {
			if order := cmp.Compare(roleOrder(left), roleOrder(right)); order != 0 {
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
