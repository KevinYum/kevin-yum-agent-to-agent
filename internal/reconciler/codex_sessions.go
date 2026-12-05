package reconciler

import (
	"encoding/json"
	"log/slog"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func loadSessionPool(transaction *store.Tx, roomID, roleID string, agent model.Agent) (*model.SessionPool, error) {
	value, err := transaction.Meta("codex_sessions:" + roomID + ":" + roleID)
	if err != nil {
		return nil, err
	}
	pool := &model.SessionPool{}
	if value != "" {
		if err := json.Unmarshal([]byte(value), pool); err != nil {
			slog.Warn("Discarding corrupt Codex session pool", "room_id", roomID, "role_id", roleID, "error", err)
			return &model.SessionPool{Epoch: agent.SessionEpoch, Slots: make(map[string]model.SessionRef)}, nil
		}
	}
	if value == "" || pool.Epoch != agent.SessionEpoch {
		pool = &model.SessionPool{Epoch: agent.SessionEpoch, Slots: make(map[string]model.SessionRef)}
		if agent.SessionID != "" {
			pool.Apply(model.SessionUpdate{Slot: "legacy", ID: agent.SessionID, Node: agent.Node, MadeProgress: true})
		}
	}
	return pool, nil
}

func saveSessionPool(transaction *store.Tx, roomID, roleID string, pool *model.SessionPool) error {
	value, err := json.Marshal(pool)
	if err != nil {
		return err
	}
	return transaction.SetMeta("codex_sessions:"+roomID+":"+roleID, string(value))
}
