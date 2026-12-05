package reconciler

import (
	"encoding/json"
	"html"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

const milestoneInterval = 10 * time.Minute

type ReportingDecision struct {
	Loud      bool
	Milestone bool
}

// ReportingPolicy only gates ordinary replies; settlement and dispatch are independent.
func ReportingPolicy(turn model.Turn, meta ReplyMeta, hasTargetError bool, now, lastMilestone time.Time) ReportingDecision {
	if turn.Trigger == "human" || turn.Trigger == "voice" || len(turn.InputIDs) > 0 ||
		meta.State == "NEED_INPUT" || meta.State == "DONE_PAUSED" || hasTargetError {
		return ReportingDecision{Loud: true}
	}
	if turn.Trigger == "dispatch" && turn.ParentTurnID == "" {
		return ReportingDecision{Loud: !meta.SkipFeishu}
	}
	if (meta.SendFeishu || meta.CardKind == "milestone") &&
		(lastMilestone.IsZero() || !now.Before(lastMilestone.Add(milestoneInterval))) {
		return ReportingDecision{Loud: true, Milestone: true}
	}
	return ReportingDecision{}
}

func (reconciler *Reconciler) now() time.Time {
	if reconciler.Now != nil {
		return reconciler.Now()
	}
	return time.Now()
}

func idleUnfinishedTask(transaction *store.Tx, room model.Room) (bool, error) {
	if room.Kind == "concierge" || room.Status != "active" {
		return false, nil
	}
	state, err := transaction.Meta("room_state:" + room.RoomID)
	if err != nil || state == "DONE_PAUSED" || state == "SOLVED" {
		return false, err
	}
	var busy bool
	err = transaction.QueryRow(`SELECT
EXISTS(SELECT 1 FROM turns WHERE room_id=? AND phase IN ('Running','Queued')) OR
EXISTS(SELECT 1 FROM timers WHERE room_id=? AND remaining>0) OR
EXISTS(SELECT 1 FROM meta WHERE key='callback_batch:'||? AND value!='') OR
EXISTS(SELECT 1 FROM workflows WHERE room_id=? AND archived=0 AND status IN ('draft','active','waiting_gate'))`,
		room.RoomID, room.RoomID, room.RoomID, room.RoomID).Scan(&busy)
	return !busy, err
}

var progressTags = regexp.MustCompile(`<[^>]*>`)

func persistProgress(transaction *store.Tx, roomID, reply string, silent bool, now time.Time) error {
	meta, body := ParseReplyMeta(sanitizeModelReply(reply))
	body = html.UnescapeString(progressTags.ReplaceAllString(body, ""))
	title := meta.CardTitle
	if title == "" {
		title, _, _ = strings.Cut(body, "\n")
		title = workflow.Truncate(strings.TrimSpace(title), 24)
	}
	state := meta.State
	if state == "" {
		var err error
		state, err = transaction.Meta("room_state:" + roomID)
		if err != nil {
			return err
		}
	}
	progress := model.ProgressSnapshot{UpdatedAt: now.UnixMilli(), Title: title,
		Summary: workflow.Truncate(strings.Join(strings.Fields(body), " "), 160), State: state, Silent: silent}
	data, err := json.Marshal(progress)
	if err != nil {
		return err
	}
	return transaction.SetMeta("room_progress:"+roomID, string(data))
}

func (reconciler *Reconciler) reportReply(transaction *store.Tx, turn model.Turn, room model.Room, reply string, hasTargetError bool) error {
	reply = sanitizeModelReply(reply)
	meta, _ := ParseReplyMeta(reply)
	raw, err := transaction.Meta("milestone_last_post:" + room.RoomID)
	if err != nil {
		return err
	}
	var last time.Time
	if raw != "" {
		if ms, err := strconv.ParseInt(raw, 10, 64); err == nil {
			last = time.UnixMilli(ms)
		}
	}
	now := reconciler.now()
	decision := ReportingPolicy(turn, meta, hasTargetError, now, last)
	if room.Kind == "concierge" && turn.Trigger == "dispatch_result" && !meta.SkipFeishu {
		var pending bool
		if err := transaction.QueryRow(`SELECT
EXISTS(SELECT 1 FROM turns t JOIN agents a ON a.room_id=t.room_id AND a.role_id=t.role_id
WHERE t.room_id=? AND a.role_type!='coordinator' AND t.phase IN ('Running','Queued')) OR
EXISTS(SELECT 1 FROM meta WHERE key='callback_batch:'||? AND value!='')`, room.RoomID, room.RoomID).Scan(&pending); err != nil {
			return err
		}
		if !pending {
			decision = ReportingDecision{Loud: true}
		}
	}
	if !decision.Loud {
		// Dispatch budget enforcement may have paused the room since it was read.
		room, err = transaction.Room(room.RoomID)
		if err != nil {
			return err
		}
		idle, err := idleUnfinishedTask(transaction, room)
		if err != nil {
			return err
		}
		if idle {
			reply += "\nTASK_STATE: NEED_INPUT\n当前没有继续执行的轮次或巡检，请确认下一步或验收任务。"
			if err := applyReplyState(transaction, room.RoomID, reply); err != nil {
				return err
			}
			decision.Loud = true
		}
	}
	if err := persistProgress(transaction, room.RoomID, reply, !decision.Loud, now); err != nil {
		return err
	}
	if !decision.Loud {
		return nil
	}
	if decision.Milestone {
		if err := transaction.SetMeta("milestone_last_post:"+room.RoomID, strconv.FormatInt(now.UnixMilli(), 10)); err != nil {
			return err
		}
	}
	if _, body := ParseReplyMeta(reply); body == "" {
		reply += "\n已收到。"
	}
	return replyNotice(transaction, turn, reply, decision)
}
