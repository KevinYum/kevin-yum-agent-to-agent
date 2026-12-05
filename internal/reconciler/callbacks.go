package reconciler

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/google/uuid"
)

const defaultCoalesceWindow = 30 * time.Second

type callbackItem struct {
	TurnID  string      `json:"turn_id"`
	RoleID  string      `json:"role_id"`
	Phase   model.Phase `json:"phase"`
	Reason  string      `json:"reason"`
	Reply   string      `json:"reply"`
	CauseID string      `json:"cause_id"`
}

type callbackBatch struct {
	SessionEpoch int64          `json:"session_epoch"`
	FirstAtMS    int64          `json:"first_at_ms"`
	DeadlineMS   int64          `json:"deadline_ms"`
	Items        []callbackItem `json:"items"`
}

func (reconciler *Reconciler) appendCallback(transaction *store.Tx, turn model.Turn, result model.Result) error {
	key := "callback_batch:" + turn.RoomID
	coordinator, err := transaction.Agent(turn.RoomID, "coordinator")
	if errors.Is(err, sql.ErrNoRows) || err == nil && !coordinator.Enabled {
		_, err := transaction.Exec("DELETE FROM meta WHERE key=?", key)
		return err
	}
	if err != nil {
		return err
	}
	raw, err := transaction.Meta(key)
	if err != nil {
		return err
	}
	var batch callbackBatch
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &batch); err != nil {
			if err := discardCorruptCallback(transaction, turn.RoomID, err); err != nil {
				return err
			}
			batch = callbackBatch{}
		}
		if batch.SessionEpoch != coordinator.SessionEpoch {
			batch = callbackBatch{}
		}
	}
	if len(batch.Items) == 0 {
		window := reconciler.CoalesceWindow
		if window <= 0 {
			window = defaultCoalesceWindow
		}
		now := reconciler.now()
		batch.FirstAtMS, batch.DeadlineMS = now.UnixMilli(), now.Add(window).UnixMilli()
		batch.SessionEpoch = coordinator.SessionEpoch
	}
	for _, item := range batch.Items {
		if item.TurnID == turn.TurnID {
			return nil
		}
	}
	batch.Items = append(batch.Items, callbackItem{TurnID: turn.TurnID, RoleID: turn.RoleID,
		Phase: result.Phase, Reason: result.Reason, Reply: result.Reply, CauseID: turn.CauseID})
	data, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	if err := transaction.SetMeta(key, string(data)); err != nil {
		return err
	}
	_, err = reconciler.releaseCallback(transaction, turn.RoomID, batch)
	return err
}

func callbackPrompt(items []callbackItem) string {
	parts := make([]string, 0, len(items))
	for _, item := range items {
		parts = append(parts, fmt.Sprintf("[WORKER_RESULT] role=%s phase=%s reason=%s\n%s",
			item.RoleID, item.Phase, item.Reason, item.Reply))
	}
	prompt := strings.Join(parts, "\n---\n")
	if len(items) > 1 {
		prompt = fmt.Sprintf("[WORKER_RESULTS n=%d]\n", len(items)) + prompt
	}
	return prompt
}

// Batch deletion and callback creation share the settlement transaction.
func (reconciler *Reconciler) releaseCallback(transaction *store.Tx, roomID string, batch callbackBatch) (time.Time, error) {
	clear := func() (time.Time, error) {
		_, err := transaction.Exec("DELETE FROM meta WHERE key=?", "callback_batch:"+roomID)
		return time.Time{}, err
	}
	room, err := transaction.Room(roomID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (room.Status == "closed" || len(batch.Items) == 0) {
		return clear()
	}
	if err != nil {
		return time.Time{}, err
	}
	coordinator, err := transaction.Agent(roomID, "coordinator")
	if errors.Is(err, sql.ErrNoRows) || err == nil && (!coordinator.Enabled || batch.SessionEpoch != coordinator.SessionEpoch) {
		return clear()
	}
	if err != nil || room.Status != "active" {
		return time.Time{}, err
	}
	var busy bool
	if err := transaction.QueryRow(`SELECT EXISTS(SELECT 1 FROM turns t
JOIN agents a ON a.room_id=t.room_id AND a.role_id=t.role_id
WHERE t.room_id=? AND a.role_type!='coordinator' AND t.phase IN ('Running','Queued'))`, roomID).Scan(&busy); err != nil {
		return time.Time{}, err
	}
	deadline := time.UnixMilli(batch.DeadlineMS)
	if busy && reconciler.now().Before(deadline) {
		return deadline, nil
	}
	first := batch.Items[0]
	callback := model.Turn{TurnID: uuid.NewString(), RoomID: roomID, RoleID: coordinator.RoleID,
		Phase: model.Queued, CauseID: first.CauseID, ParentTurnID: first.TurnID, SessionEpoch: coordinator.SessionEpoch,
		Trigger: "dispatch_result", Prompt: callbackPrompt(batch.Items), CreatedAt: reconciler.now().UnixMilli()}
	if err := reconciler.automatic(transaction, callback); err != nil {
		return time.Time{}, err
	}
	return clear()
}

func discardCorruptCallback(transaction *store.Tx, roomID string, cause error) error {
	slog.Warn("Discarding corrupt callback batch", "room_id", roomID, "error", cause)
	if _, err := transaction.Exec("DELETE FROM meta WHERE key=?", "callback_batch:"+roomID); err != nil {
		return err
	}
	return addEvent(transaction, roomID, "", "CallbackBatchCorrupt", cause.Error())
}

// Scan persisted batches on every wake, including the first wake after Hub restart.
func (reconciler *Reconciler) reconcileCallbacks(transaction *store.Tx) (time.Time, error) {
	rows, err := transaction.Query("SELECT key,value FROM meta WHERE key GLOB 'callback_batch:*' ORDER BY key")
	if err != nil {
		return time.Time{}, err
	}
	batches := map[string]callbackBatch{}
	corrupt := map[string]error{}
	for rows.Next() {
		var key, raw string
		var batch callbackBatch
		if err := rows.Scan(&key, &raw); err != nil {
			rows.Close()
			return time.Time{}, err
		}
		if err := json.Unmarshal([]byte(raw), &batch); err != nil {
			corrupt[strings.TrimPrefix(key, "callback_batch:")] = err
			continue
		}
		batches[strings.TrimPrefix(key, "callback_batch:")] = batch
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return time.Time{}, err
	}
	for roomID, cause := range corrupt {
		if err := discardCorruptCallback(transaction, roomID, cause); err != nil {
			return time.Time{}, err
		}
	}
	var next time.Time
	for roomID, batch := range batches {
		deadline, err := reconciler.releaseCallback(transaction, roomID, batch)
		if err != nil {
			return time.Time{}, err
		}
		if !deadline.IsZero() && (next.IsZero() || deadline.Before(next)) {
			next = deadline
		}
	}
	return next, nil
}
