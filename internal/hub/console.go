package hub

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

type refreshContract struct {
	discrete [32]byte
	window   time.Time
}

func workflowFingerprint(room console.Room, wf model.Workflow, resurface bool) [32]byte {
	fields := []any{wf.WorkflowID, wf.UpdatedAt, wf.State.Revision, room.Status, room.Slug, resurface}
	roles := slices.Clone(room.Roles)
	slices.SortFunc(roles, func(a, b console.Role) int { return cmp.Compare(a.ID, b.ID) })
	for _, role := range roles {
		if role.Enabled {
			fields = append(fields, []any{role.ID, role.Runner, role.Provider, role.Model})
		}
		turns := slices.Clone(role.Turns)
		slices.SortFunc(turns, func(a, b console.Turn) int { return cmp.Compare(a.ID, b.ID) })
		for _, turn := range turns {
			fields = append(fields, []any{turn.ID, turn.Phase, turn.WorkflowID, turn.WorkflowNodeID, turn.Trigger, turn.StartedAt})
		}
	}
	data, _ := json.Marshal(fields)
	return sha256.Sum256(data)
}

func discreteFingerprint(state console.Snapshot) [32]byte {
	fields := []any{state.Hub.PID, state.Hub.WSConnected, state.Hub.Version, state.FailureRevision, state.ErrorRevision, state.DisplayLimit}
	for _, node := range state.Nodes {
		fields = append(fields, []any{node.Name, node.State, node.Version, node.Draining})
	}
	rooms := slices.Clone(state.Rooms)
	slices.SortFunc(rooms, func(left, right console.Room) int { return cmp.Compare(left.ID, right.ID) })
	for _, room := range rooms {
		fields = append(fields, []any{room.ID, room.Name, room.Status, room.RoomState, room.State(), room.ActiveTimers, room.Progress})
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

const (
	conciergeResurfaceQuiet    = 5 * time.Second
	conciergeResurfaceCooldown = 2 * time.Minute
	conciergeResurfaceReplies  = 2
)

func conciergeCoordinatorBusy(room console.Room) bool {
	for _, role := range room.Roles {
		if role.ID == "coordinator" && role.Active() {
			return true
		}
	}
	return false
}

func shouldResurfaceBottom(room console.Room, view *consoleView, now time.Time) bool {
	if room.Status == "closed" || view.Refreshing {
		return false
	}
	if view.LastReplyAt.IsZero() || !view.LastReplyAt.After(view.LastResurfaceAt) {
		return false
	}
	if conciergeCoordinatorBusy(room) {
		return false
	}
	if now.Sub(view.LastReplyAt) < conciergeResurfaceQuiet {
		return false
	}
	if view.LastResurfaceAt.IsZero() {
		return true
	}
	return now.Sub(view.LastResurfaceAt) >= conciergeResurfaceCooldown ||
		view.RepliesSinceResurface >= conciergeResurfaceReplies
}

func shouldResurfaceConcierge(room console.Room, view *consoleView, now time.Time) bool {
	if room.Kind != "concierge" {
		return false
	}
	return shouldResurfaceBottom(room, view, now)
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
		now := time.Now()
		requested := contract.request(state, now)
		for _, room := range state.Rooms {
			if room.Status == "closed" {
				continue
			}
			if room.Kind == "task" {
				wf, err := hub.Store.Workflow(ctx, room.ID)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					slog.Warn("Snapshot workflow read failed", "room", room.ID, "error", err)
					continue
				}
				if err == nil {
					hub.consoleMu.Lock()
					view := hub.consoleView(room.ID)
					resurface := shouldResurfaceBottom(room, view, now)
					signature := workflowFingerprint(room, wf, resurface)
					if view.Refreshing || (signature == view.WorkflowSignature && !resurface && !view.Pending) {
						hub.consoleMu.Unlock()
						continue
					}
					hub.consoleMu.Unlock()
					if err := hub.workflowCards(ctx, room, wf, resurface); err != nil {
						slog.Warn("Workflow cards failed", "room", room.ID, "error", err)
					} else {
						hub.consoleMu.Lock()
						view.WorkflowSignature = workflowFingerprint(room, wf, false)
						view.Pending = false
						if resurface {
							view.LastResurfaceAt = now
							view.RepliesSinceResurface = 0
						}
						hub.consoleMu.Unlock()
					}
					continue
				}
			}
			hub.consoleMu.Lock()
			view := hub.consoleView(room.ID)
			if view.Refreshing {
				hub.consoleMu.Unlock()
				continue
			}
			resurface := shouldResurfaceConcierge(room, view, now)
			if !requested && !view.Pending && !resurface {
				hub.consoleMu.Unlock()
				continue
			}
			card := console.RenderCardView(state, room.ID, hub.Config.ConsoleURL, view.Bucket, false)
			var err error
			if resurface {
				err = hub.Cards.RequestResurfaceCard(room.ID, card, now)
				if err == nil {
					view.LastResurfaceAt = now
					view.RepliesSinceResurface = 0
					view.Pending = false
				}
			} else {
				err = hub.Cards.RequestCard(room.ID, card, now)
				if err == nil {
					view.Pending = false
				}
			}
			hub.consoleMu.Unlock()
			if err != nil {
				slog.Warn("Console card render failed", "room", room.ID, "error", err)
			}
		}
	}
}
