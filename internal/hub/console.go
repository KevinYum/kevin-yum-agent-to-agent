package hub

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"slices"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
)

type refreshContract struct {
	discrete [32]byte
	window   time.Time
}

func discreteFingerprint(state console.Snapshot) [32]byte {
	fields := []any{state.Hub.PID, state.Hub.WSConnected, state.FailureRevision, state.ErrorRevision, state.DisplayLimit}
	for _, node := range state.Nodes {
		fields = append(fields, []any{node.Name, node.State})
	}
	rooms := slices.Clone(state.Rooms)
	slices.SortFunc(rooms, func(left, right console.Room) int { return cmp.Compare(left.ID, right.ID) })
	for _, room := range rooms {
		fields = append(fields, []any{room.ID, room.Name, room.Status, room.RoomState, room.State()})
		roles := slices.Clone(room.Roles)
		slices.SortFunc(roles, func(left, right console.Role) int { return cmp.Compare(left.ID, right.ID) })
		for _, role := range roles {
			fields = append(fields, []any{room.ID, role.ID, role.Node, role.Runner, role.Provider, role.Model, role.Enabled, role.State(), role.Running()})
		}
	}
	for _, health := range state.Models {
		fields = append(fields, []any{health.Runner, health.Provider, health.Model, health.Status})
	}
	data, _ := json.Marshal(fields)
	return sha256.Sum256(data)
}

func (contract *refreshContract) request(state console.Snapshot, now time.Time) bool {
	fingerprint := discreteFingerprint(state)
	window := contract.window.IsZero() || !now.Before(contract.window.Add(5*time.Minute))
	changed := fingerprint != contract.discrete
	contract.discrete = fingerprint
	if window {
		contract.window = now
	}
	return changed || window
}

func (hub *Hub) snapshots(ctx context.Context) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	view := console.New(console.Config{ReadDB: hub.Store.ReadDB, States: hub.Broker.States,
		Connected: hub.Feishu.Connected, Started: hub.Started, DisplayLimit: hub.Config.DisplayLimit})
	var contract refreshContract
	hub.wakeSnapshots()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case <-hub.snapshotWake:
		}
		state, err := view.Snapshot(ctx)
		if err != nil {
			slog.Warn("Console snapshot read failed", "error", err)
			continue
		}
		if !contract.request(state, time.Now()) {
			continue
		}
		for _, room := range state.Rooms {
			if room.Status == "closed" {
				continue
			}
			if err := hub.Cards.RequestCard(room.ID, console.RenderCard(state, room.ID, hub.Config.ConsoleURL), time.Now()); err != nil {
				slog.Warn("Console card render failed", "room", room.ID, "error", err)
			}
		}
	}
}
