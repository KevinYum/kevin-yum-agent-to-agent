package reconciler

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

const Help = "/help /status /new /pause /resume /stop /close /worker <message> /worker-<name> <message>"

func (reconciler *Reconciler) controls(transaction *store.Tx, jobs *[]job) error {
	inputs, err := transaction.PendingInbox()
	if err != nil {
		return err
	}
	for _, event := range inputs {
		if event.Source != "human" && event.Source != "cli" {
			continue
		}
		body := strings.TrimSpace(event.Body)
		switch body {
		case "/new", "/pause", "/resume", "/stop", "/close":
			if err := reconciler.control(transaction, event, jobs); err != nil {
				return err
			}
		case "/help", "/status":
			reply := Help
			if body == "/status" {
				room, err := transaction.Room(event.RoomID)
				if err != nil {
					return err
				}
				reply = fmt.Sprintf("%s: %s", room.Slug, room.Status)
			}
			if err := notice(transaction, event.RoomID, event.MessageID, "reply", "command", reply); err != nil {
				return err
			}
			if err := transaction.InputState([]string{event.MessageID}, "committed", ""); err != nil {
				return err
			}
		default:
			fields := strings.Fields(body)
			if len(fields) == 0 || (fields[0] != "/worker" && !strings.HasPrefix(fields[0], "/worker-")) {
				continue
			}
			role := strings.TrimPrefix(fields[0], "/")
			agent, err := transaction.Agent(event.RoomID, role)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			text := strings.TrimSpace(strings.TrimPrefix(body, fields[0]))
			if err != nil || !agent.Enabled || text == "" {
				if err := notice(transaction, event.RoomID, event.MessageID, "reply", "command", "Worker unavailable or message missing"); err != nil {
					return err
				}
				if err := transaction.InputState([]string{event.MessageID}, "committed", ""); err != nil {
					return err
				}
			} else if _, err := transaction.Exec("UPDATE inbox_events SET target_role=?,body=? WHERE message_id=?", role, text, event.MessageID); err != nil {
				return err
			}
		}
	}
	return nil
}

func ReplyState(reply string) (string, string) {
	var state string
	var lines []string
	for _, line := range strings.Split(reply, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "TASK_STATE:") {
			value := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "TASK_STATE:"))
			switch value {
			case "NEED_INPUT", "DONE_PAUSED", "RESUME", "ACTIVE":
				state = value
				continue
			}
		}
		lines = append(lines, line)
	}
	return state, strings.TrimSpace(strings.Join(lines, "\n"))
}

func applyReplyState(transaction *store.Tx, roomID, reply string) error {
	state, _ := ReplyState(reply)
	if state == "" {
		return nil
	}
	status := "active"
	if state == "NEED_INPUT" || state == "DONE_PAUSED" {
		status = "paused"
	}
	if _, err := transaction.Exec("UPDATE rooms SET status=? WHERE room_id=? AND status!='closed'", status, roomID); err != nil {
		return err
	}
	if status == "paused" {
		if _, err := transaction.Exec("DELETE FROM timers WHERE room_id=?", roomID); err != nil {
			return err
		}
	}
	return transaction.SetMeta("room_state:"+roomID, state)
}

func ValidateAgent(agent model.Agent) error {
	if agent.RoleID == "coordinator" {
		if agent.RoleType != "coordinator" {
			return errors.New("coordinator must have coordinator role_type")
		}
	} else if (agent.RoleID != "worker" && !strings.HasPrefix(agent.RoleID, "worker-")) || agent.RoleType != "worker" {
		return errors.New("role must be coordinator, worker or worker-<name>")
	}
	if agent.Node != "mac" && agent.Node != "boe-cn" {
		return errors.New("node must be mac or boe-cn")
	}
	if agent.Runner != "agy" && agent.Runner != "codex" && agent.Runner != "claude" {
		return errors.New("runner must be agy, codex or claude")
	}
	if agent.Runner == "claude" && agent.Node != "mac" {
		return errors.New("Claude is only supported on mac")
	}
	return nil
}
