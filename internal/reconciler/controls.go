package reconciler

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
	"github.com/google/uuid"
)

const Help = "/help /status /workflow /approve [step] /solved /retry <step> [reason] /skip <step> /cancel <role> [reason] /new /pause /resume /stop /close /worker <message> /worker-<name> <message>"

func WorkerMessage(text string) (role, body string) {
	text = strings.TrimSpace(text)
	fields := strings.Fields(text)
	if len(fields) == 0 || (fields[0] != "/worker" && !strings.HasPrefix(fields[0], "/worker-")) {
		return "", text
	}
	return strings.TrimPrefix(fields[0], "/"), strings.TrimSpace(strings.TrimPrefix(text, fields[0]))
}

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
		fields := strings.Fields(body)
		if body == "/solved" {
			if err := acceptSolved(transaction, event.RoomID, "", "chat"); err != nil {
				if !errors.Is(err, errNoCompletion) {
					return err
				}
				if err := notice(transaction, event.RoomID, event.MessageID, "status_card", "solved", err.Error()); err != nil {
					return err
				}
			}
			if err := transaction.InputState([]string{event.MessageID}, "committed", ""); err != nil {
				return err
			}
			continue
		}
		if len(fields) > 0 && fields[0] == "/cancel" {
			target := model.Turn{RoomID: event.RoomID}
			if len(fields) > 1 {
				target.RoleID, target.Reason = fields[1], strings.Join(fields[2:], " ")
			}
			if err := reconciler.cancelRequestedTurn(transaction, target, jobs); err != nil {
				if !errors.Is(err, errCancelTarget) {
					return err
				}
				if err := notice(transaction, event.RoomID, event.MessageID, "status_card", "cancel", err.Error()); err != nil {
					return err
				}
			}
			if err := transaction.InputState([]string{event.MessageID}, "committed", ""); err != nil {
				return err
			}
			continue
		}
		if len(fields) > 0 && (fields[0] == "/workflow" || fields[0] == "/approve" || fields[0] == "/retry" || fields[0] == "/skip") {
			step, reason := "", ""
			if len(fields) > 1 {
				step = fields[1]
			}
			if len(fields) > 2 {
				reason = strings.Join(fields[2:], " ")
			}
			action := strings.TrimPrefix(fields[0], "/")
			if action == "workflow" {
				if err := workflowReceipt(transaction, event, step); err != nil {
					return err
				}
				continue
			}
			reply, failure := WorkflowControl(transaction, event.RoomID, action, step, reason)
			if failure != nil {
				reply = failure.Error()
			}
			if err := notice(transaction, event.RoomID, event.MessageID, "status_card", "workflow", reply); err != nil {
				return err
			}
			if err := transaction.InputState([]string{event.MessageID}, "committed", ""); err != nil {
				return err
			}
			continue
		}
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
			if err := notice(transaction, event.RoomID, event.MessageID, "status_card", "command", reply); err != nil {
				return err
			}
			if err := transaction.InputState([]string{event.MessageID}, "committed", ""); err != nil {
				return err
			}
		default:
			role, text := WorkerMessage(body)
			if role == "" {
				continue
			}
			agent, err := transaction.Agent(event.RoomID, role)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err != nil || !agent.Enabled || text == "" {
				if err := notice(transaction, event.RoomID, event.MessageID, "status_card", "command", "Worker unavailable or message missing"); err != nil {
					return err
				}
			} else {
				err := reconciler.dispatch(transaction, model.Turn{TurnID: event.MessageID, RoomID: event.RoomID, RoleID: role,
					CauseID: event.MessageID, ParentTurnID: event.CallerTurnID, Trigger: "dispatch", Prompt: text})
				if err != nil {
					if err := notice(transaction, event.RoomID, event.MessageID, "status_card", "command", err.Error()); err != nil {
						return err
					}
				}
			}
			if err := transaction.InputState([]string{event.MessageID}, "committed", ""); err != nil {
				return err
			}
		}
	}
	return nil
}

func workflowReceipt(transaction *store.Tx, event model.InboxEvent, stageID string) error {
	room, err := transaction.Room(event.RoomID)
	if err != nil {
		return err
	}
	reply, svg := "", ""
	if room.Status == "closed" || room.Kind != "task" {
		reply = "workflow commands require a non-closed task room"
	} else if stageID == "list" {
		stages, err := transaction.RoomWorkflows(event.RoomID)
		if err != nil {
			return err
		}
		for _, stage := range stages {
			done, total := workflow.Progress(stage)
			reply += fmt.Sprintf("%s · %s · %d/%d · archived=%t\n", stage.WorkflowID, stage.Status, done, total, stage.Archived)
		}
	} else {
		wf, err := transaction.Workflow(event.RoomID)
		if stageID != "" {
			wf, err = transaction.WorkflowByID(event.RoomID, stageID)
		}
		if errors.Is(err, sql.ErrNoRows) {
			reply = "workflow unavailable"
		} else if err != nil {
			return err
		} else {
			turns, err := transaction.Turns("WHERE room_id=? AND workflow_id=? AND phase IN ('Queued','Running')", wf.RoomID, wf.WorkflowID)
			if err != nil {
				return err
			}
			reply = "[" + wf.WorkflowID + "]\n" + workflow.RenderBoard(room, wf, turns)
			svg = workflow.RenderSVG(wf, true, turns, time.Now())
		}
	}
	payload, _ := json.Marshal(reply)
	meta, _ := json.Marshal(map[string]string{"image_svg": svg})
	if err := transaction.PutOutbox(model.OutboxItem{
		OutboxID: uuid.NewString(), RoomID: event.RoomID, Kind: "status_card",
		FeishuUUID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(event.MessageID+":workflow")).String(),
		Payload:    payload, Meta: meta, State: "pending",
	}); err != nil {
		return err
	}
	return transaction.InputState([]string{event.MessageID}, "committed", "")
}

type ReplyMeta struct {
	State         string
	CardTitle     string
	RetryNode     string
	RetryReason   string
	NextTargets   []string
	HasNextTarget bool
	SkipFeishu    bool
	SendFeishu    bool
	CardKind      string
}

func ParseReplyMeta(reply string) (ReplyMeta, string) {
	var meta ReplyMeta
	var lines []string
	for _, line := range strings.Split(reply, "\n") {
		key, value, found := strings.Cut(strings.TrimSpace(line), ":")
		value = strings.TrimSpace(value)
		if found {
			switch key {
			case "TASK_STATE":
				switch value {
				case "NEED_INPUT", "DONE_PAUSED", "RESUME", "ACTIVE":
					meta.State = value
				}
				continue
			case "CARD_TITLE":
				meta.CardTitle = workflow.Truncate(value, 24)
				continue
			case "FEISHU_POST":
				meta.SkipFeishu = strings.EqualFold(value, "SKIP")
				meta.SendFeishu = strings.EqualFold(value, "SEND")
				continue
			case "CARD_KIND":
				meta.CardKind = strings.ToLower(value)
				continue
			case "NODE_RETRY":
				fields := strings.Fields(value)
				if len(fields) > 0 {
					meta.RetryNode = fields[0]
					meta.RetryReason = strings.TrimSpace(strings.TrimPrefix(value, fields[0]))
				}
				continue
			case "NEXT_TARGET":
				meta.HasNextTarget = true
				_, targets := nextTargets(line)
				meta.NextTargets = append(meta.NextTargets, targets...)
				continue
			}
		}
		lines = append(lines, line)
	}
	return meta, strings.TrimSpace(strings.Join(lines, "\n"))
}

func ReplyState(reply string) (string, string) {
	meta, body := ParseReplyMeta(reply)
	return meta.State, body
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
