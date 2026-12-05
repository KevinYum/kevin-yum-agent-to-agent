package reconciler

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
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
	var terminalGate *model.WorkflowNodeState
	if err == nil {
		if current.Archived || current.Spec.Checkpoint || current.State.PendingRevision != nil {
			return errNoCompletion
		}
		if current.Status != model.WorkflowDone {
			if current.Status != model.WorkflowWaitingGate {
				return errNoCompletion
			}
			for _, node := range current.Spec.Nodes {
				state := current.State.Nodes[node.ID]
				if workflow.Complete(state) {
					continue
				}
				if terminalGate != nil || state.Status != model.NodeWaitingGate {
					return errNoCompletion
				}
				terminalGate = state
			}
			if terminalGate == nil {
				return errNoCompletion
			}
		}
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
	if terminalGate != nil {
		terminalGate.Status, terminalGate.UpdatedAt = model.NodeDone, time.Now().UnixMilli()
		if err := saveWorkflow(transaction, current); err != nil {
			return err
		}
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
