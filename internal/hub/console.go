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
		fields = append(fields, []any{room.ID, room.Name, room.Status, room.RoomState, room.State(), room.ActiveTimers})
		roles := slices.Clone(room.Roles)
		slices.SortFunc(roles, func(left, right console.Role) int { return cmp.Compare(left.ID, right.ID) })
		for _, role := range roles {
			fields = append(fields, []any{room.ID, role.ID, role.Node, role.Runner, role.Provider, role.Model, role.Enabled, role.State(), role.Queued(), role.LastOutcome == "Failed"})
		}
	}
	for _, health := range state.Models10m {
		fields = append(fields, []any{health.Runner, health.Provider, health.Model, health.Status})
	}
	data, _ := json.Marshal(fields)
	return sha256.Sum256(data)
}

func (contract *refreshContract) request(state console.Snapshot, now time.Time) bool {
	fingerprint := discreteFingerprint(state)
	window := contract.window.IsZero() || !now.Before(contract.window.Add(2*time.Minute))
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
	var contract refreshContract
	hub.wakeSnapshots()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case <-hub.snapshotWake:
		}
		state, err := hub.consoleRead(ctx)
		if err != nil {
			slog.Warn("Console snapshot read failed", "error", err)
			continue
		}
		hub.consoleMu.Lock()
		hub.cacheConsoleState(state)
		state = *hub.consoleState
		hub.consoleMu.Unlock()
		requested := contract.request(state, time.Now())
		for _, room := range state.Rooms {
			if room.Status == "closed" {
				continue
			}
			hub.consoleMu.Lock()
			view := hub.consoleView(room.ID)
			if view.Refreshing {
				hub.consoleMu.Unlock()
				continue
			}
			if !requested && !view.Pending {
				hub.consoleMu.Unlock()
				continue
			}
			err := hub.Cards.RequestCard(room.ID, console.RenderCardView(state, room.ID, hub.Config.ConsoleURL, view.Bucket, false), time.Now())
			if err == nil {
				view.Pending = false
			}
			hub.consoleMu.Unlock()
			if err != nil {
				slog.Warn("Console card render failed", "room", room.ID, "error", err)
			}
		}
	}
}
