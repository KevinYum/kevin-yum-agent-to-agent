package reconciler

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/google/uuid"
)

var errNoCompletion = errors.New("暂无待验收的完成回执")

func (reconciler *Reconciler) AcceptSolved(ctx context.Context, roomID, messageID, source string) error {
	return reconciler.Store.Write(ctx, func(transaction *store.Tx) error {
		return acceptSolved(transaction, roomID, messageID, source)
	})
}

func acceptSolved(transaction *store.Tx, roomID, messageID, source string) error {
	room, err := transaction.Room(roomID)
	if err != nil {
		return err
	}
	if room.Status == "closed" || room.Kind != "task" {
		return errNoCompletion
	}
	current, err := transaction.Workflow(roomID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && (current.Status != model.WorkflowDone || current.Spec.Checkpoint) {
		return errNoCompletion
	}
	state, err := transaction.SolveState(roomID)
	if err != nil {
		return err
	}
	if source == "reaction" && (messageID == "" || messageID != state.MessageID || state.OutboxID == "") {
		return nil
	}
	if state.Solved {
		return nil
	}
	if state.OutboxID == "" {
		if source != "approve" {
			return errNoCompletion
		}
		state.OutboxID, state.DoneAt = "approval:"+uuid.NewString(), time.Now().UnixMilli()
	}
	state.Solved = true
	if err := transaction.PutSolveState(roomID, state); err != nil {
		return err
	}
	if err := transaction.SetMeta("room_state:"+roomID, "SOLVED"); err != nil {
		return err
	}
	return notice(transaction, roomID, state.OutboxID, "status_card", "solved", "已确认验收，群名标记为 [SOLVED]")
}
