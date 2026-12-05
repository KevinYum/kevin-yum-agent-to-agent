package reconciler

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/google/uuid"
)

func defaultWorkerCheckInterval() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("A2A_WORKER_CHECK_INTERVAL")); raw != "" {
		if interval, err := time.ParseDuration(raw); err == nil {
			return interval
		}
	}
	return 20 * time.Minute
}

func (reconciler *Reconciler) checkLongRunningWorkers(transaction *store.Tx, now time.Time) error {
	interval := reconciler.WorkerCheckInterval
	if interval <= 0 {
		return nil
	}
	turns, err := transaction.Turns(`WHERE phase='Running' AND reason!='cancel_pending'
AND room_id IN (SELECT room_id FROM rooms WHERE status='active')`)
	if err != nil {
		return err
	}
	for _, turn := range turns {
		agent, err := transaction.Agent(turn.RoomID, turn.RoleID)
		if err != nil {
			return err
		}
		if agent.RoleType != "worker" {
			continue
		}
		var started sql.NullInt64
		if err := transaction.QueryRow("SELECT MAX(created_at) FROM events WHERE turn_id=? AND kind='TurnStarted'", turn.TurnID).Scan(&started); err != nil {
			return err
		}
		start := time.UnixMilli(turn.CreatedAt)
		if started.Valid {
			start = time.Unix(started.Int64, 0)
		}
		elapsed := now.Sub(start)
		bucket := int(elapsed / interval)
		if bucket < 1 {
			continue
		}
		key := "worker_check:" + turn.TurnID
		previous, err := transaction.Meta(key)
		if err != nil {
			return err
		}
		checked, _ := strconv.Atoi(previous)
		if checked >= bucket {
			continue
		}
		var inspector model.Agent
		for _, role := range []string{"worker-auditor", "coordinator"} {
			candidate, err := transaction.Agent(turn.RoomID, role)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err == nil && candidate.Enabled && candidate.RoleID != turn.RoleID {
				inspector = candidate
				break
			}
		}
		if inspector.RoleID == "" {
			continue
		}
		cause := "long_check:" + turn.TurnID
		pending, err := transaction.Turns("WHERE room_id=? AND cause_id=? AND phase IN ('Queued','Running')", turn.RoomID, cause)
		if err != nil {
			return err
		}
		if len(pending) > 0 {
			continue
		}
		if err := transaction.SetMeta(key, strconv.Itoa(bucket)); err != nil {
			return err
		}
		if err := addEvent(transaction, turn.RoomID, turn.TurnID, "WorkerLongRunning", map[string]any{
			"role": turn.RoleID, "inspector": inspector.RoleID, "elapsed_seconds": int64(elapsed.Seconds()), "bucket": bucket,
		}); err != nil {
			return err
		}
		prompt := fmt.Sprintf(`[LONG_RUNNING_TURN]
room=%s role=%s turn_id=%s elapsed=%s workdir=%s node=%s
Inspect whether this worker is still making progress using logs, artifacts and process activity. Long Go, Docker and evaluation jobs are legitimate; elapsed time alone is NOT evidence of a hang. Do not restart or duplicate its work.
ONLY if genuinely stuck or hung, call: a2a ctl turn cancel --room %s --turn-id %s --text "<evidence of a hang>"
Otherwise leave it running and briefly report the evidence of progress.`, turn.RoomID, turn.RoleID, turn.TurnID, elapsed.Round(time.Second), agent.Workdir, agent.Node, turn.RoomID, turn.TurnID)
		if err := transaction.PutTurn(model.Turn{TurnID: uuid.NewString(), RoomID: turn.RoomID, RoleID: inspector.RoleID,
			Phase: model.Queued, CauseID: cause, Trigger: "timer", SessionEpoch: inspector.SessionEpoch,
			Prompt: prompt, CreatedAt: now.UnixMilli()}); err != nil {
			return err
		}
	}
	return nil
}

var errCancelTarget = errors.New("cannot cancel turn")

func operatorCancelReason(reason string) string {
	if reason == "operator_cancelled" {
		return reason
	}
	return "operator_cancelled: " + reason
}

func operatorCancelled(reason string) bool {
	return reason == "cancelled" || reason == "operator_cancelled" || strings.HasPrefix(reason, "operator_cancelled: ")
}

func clearWorkerMarkers(transaction *store.Tx, turnID string) error {
	_, err := transaction.Exec("DELETE FROM meta WHERE key IN (?,?)", "worker_check:"+turnID, "turn_cancel_reason:"+turnID)
	return err
}

func (reconciler *Reconciler) cancelRequestedTurn(transaction *store.Tx, target model.Turn, jobs *[]job) error {
	if target.RoomID == "" || (target.TurnID == "") == (target.RoleID == "") {
		return fmt.Errorf("%w: room and exactly one of turn-id or role are required", errCancelTarget)
	}
	room, err := transaction.Room(target.RoomID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && room.Status == "closed") {
		return fmt.Errorf("%w: room missing or closed", errCancelTarget)
	}
	if err != nil {
		return err
	}
	where, selector := "turn_id", target.TurnID
	if target.RoleID != "" {
		where, selector = "role_id", target.RoleID
	}
	turns, err := transaction.Turns("WHERE room_id=? AND "+where+"=? AND phase IN ('Queued','Running')", target.RoomID, selector)
	if err != nil {
		return err
	}
	if len(turns) == 0 {
		return fmt.Errorf("%w: no queued or running turn found", errCancelTarget)
	}
	turn := turns[0]
	for _, candidate := range turns {
		if candidate.Phase == model.Running {
			turn = candidate
			break
		}
	}
	if turn.Phase == model.Running && turn.Request == nil {
		return fmt.Errorf("%w: running turn has no execution request", errCancelTarget)
	}
	reason := strings.TrimSpace(target.Reason)
	if reason == "" {
		reason = "operator_cancelled"
	}
	if err := transaction.SetMeta("turn_cancel_reason:"+turn.TurnID, reason); err != nil {
		return err
	}
	if err := addEvent(transaction, turn.RoomID, turn.TurnID, "TurnCancelRequested", reason); err != nil {
		return err
	}
	if turn.Phase == model.Queued {
		turn.Phase, turn.Reason = model.Interrupted, "operator_cancelled"
		if err := transaction.PutTurn(turn); err != nil {
			return err
		}
		if err := reconciler.settleWorkflowTurn(transaction, turn); err != nil {
			return err
		}
		if err := clearWorkerMarkers(transaction, turn.TurnID); err != nil {
			return err
		}
		if err := transaction.InputState(turn.InputIDs, "superseded", turn.TurnID); err != nil {
			return err
		}
		if err := notice(transaction, turn.RoomID, turn.TurnID, "reaction", "clear", map[string]any{
			"action": "remove", "input_ids": turn.InputIDs}); err != nil {
			return err
		}
	} else if err := cancelTurn(transaction, turn, jobs); err != nil {
		return err
	}
	return notice(transaction, turn.RoomID, turn.TurnID, "status_card", "cancel",
		fmt.Sprintf("已请求取消 %s (%s)：%s；工作流节点停止自动重试，可用 /retry <step> 或 /skip <step>。", turn.RoleID, turn.TurnID, reason))
}
