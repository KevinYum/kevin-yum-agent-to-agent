package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

type SolveState struct {
	OutboxID  string `json:"outbox_id"`
	MessageID string `json:"message_id"`
	Solved    bool   `json:"solved"`
	DoneAt    int64  `json:"done_at"`
}

func (transaction *Tx) SolveState(roomID string) (SolveState, error) {
	var state SolveState
	raw, err := transaction.Meta("solve_state:" + roomID)
	if err == nil && raw != "" {
		err = json.Unmarshal([]byte(raw), &state)
	}
	return state, err
}

func (transaction *Tx) PutSolveState(roomID string, state SolveState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return transaction.SetMeta("solve_state:"+roomID, string(data))
}

func (transaction *Tx) BindSolveMessage(roomID, outboxID, messageID string) (bool, error) {
	state, err := transaction.SolveState(roomID)
	if err != nil || state.OutboxID != outboxID || outboxID == "" {
		return false, err
	}
	state.MessageID = messageID
	return !state.Solved, transaction.PutSolveState(roomID, state)
}

func (transaction *Tx) InvalidateSolved(roomID string) error {
	state, err := transaction.SolveState(roomID)
	if err != nil {
		return err
	}
	if state.OutboxID != "" || state.MessageID != "" || state.Solved {
		state.OutboxID, state.MessageID, state.Solved = "", "", false
		if err := transaction.PutSolveState(roomID, state); err != nil {
			return err
		}
	}
	return transaction.SetMeta("room_state:"+roomID, "ACTIVE")
}

func (transaction *Tx) newHumanWork(event model.InboxEvent) error {
	if event.State != "pending" || (event.Source != "human" && event.Source != "voice" && event.Source != "cli") {
		return nil
	}
	if event.Source == "cli" && event.CallerTurnID != "" {
		caller, err := transaction.Turn(event.CallerTurnID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if caller.Trigger != "human" || caller.WorkflowNodeID != "" {
			return nil
		}
	}
	fields := strings.Fields(event.Body)
	if event.Source != "voice" && len(fields) > 0 {
		switch fields[0] {
		case "/solved", "/approve", "/status", "/workflow", "/help":
			return nil
		}
	}
	state, err := transaction.SolveState(event.RoomID)
	if err != nil || state.DoneAt == 0 || event.CreatedAt <= state.DoneAt {
		return err
	}
	return transaction.InvalidateSolved(event.RoomID)
}

func (transaction *Tx) completionEnqueued(item model.OutboxItem) error {
	var metadata struct {
		SolveOnAck bool `json:"solve_on_ack"`
	}
	if len(item.Meta) == 0 {
		return nil
	}
	if err := json.Unmarshal(item.Meta, &metadata); err != nil {
		return err
	}
	if !metadata.SolveOnAck {
		return nil
	}
	if err := transaction.PutSolveState(item.RoomID, SolveState{OutboxID: item.OutboxID, DoneAt: time.Now().UnixMilli()}); err != nil {
		return err
	}
	return transaction.SetMeta("room_state:"+item.RoomID, "DONE_PAUSED")
}
