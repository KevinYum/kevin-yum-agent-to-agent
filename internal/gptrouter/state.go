package gptrouter

import (
	"sync"
	"time"
)

type MetricTags struct {
	Reason           string
	StatusCode       int
	FairShare        bool
	Queue            bool
	HTTP             bool
	Timeout          bool
	Quota            bool
	Other            bool
	FirstByteTimeout bool
	Cancelled        bool
}

func (tags MetricTags) congestion() bool {
	return tags.FairShare || tags.Queue || tags.Quota || tags.Timeout || tags.Other ||
		tags.StatusCode == 429 || tags.StatusCode >= 500
}

type RouterStatus struct {
	State            string    `json:"state"`
	MaxInFlight      int       `json:"max_inflight"`
	EffectiveLimit   int       `json:"effective_limit"`
	InFlightModelHub int       `json:"inflight_model_hub"`
	InFlightFerry    int       `json:"inflight_ferry"`
	CooldownUntil    time.Time `json:"cooldown_until"`
	TotalPrimary     uint64    `json:"total_primary"`
	TotalOverflow    uint64    `json:"total_overflow"`
	TotalFailover    uint64    `json:"total_failover"`
	LastEvent        string    `json:"last_event"`
}

type TurnBinding struct {
	Provider string
	Model    string
	Primary  bool
	Reason   string
}

type admission struct {
	primary       bool
	probe         bool
	generation    uint64
	reason        string
	turnID        string
	roomID        string
	roleID        string
	abortFailover bool
	unknown       bool
}

type turnMeta struct {
	roomID         string
	roleID         string
	primary        bool
	probe          bool
	reason         string
	failover       bool
	failoverReason string
	onFailover     func()
}

type roomLimit struct {
	ceiling       int
	limited       bool
	modelHubRoles map[string]bool
	peakWorkers   int
	inFlight      int
	lastTripGen   uint64
}

type controller struct {
	mu               sync.Mutex
	config           Config
	status           RouterStatus
	consecutiveClean int
	reTripCount      int
	lastRamp         time.Time
	generation       uint64
	queueEvents      []time.Time
	httpEvents       []time.Time
	timeoutEvents    []time.Time
	turns            map[string]turnMeta
	rooms            map[string]*roomLimit
}

func newController(config Config) *controller {
	return &controller{config: config, status: RouterStatus{
		State: "closed", MaxInFlight: config.MaxInFlight, EffectiveLimit: config.MaxInFlight,
	}, turns: make(map[string]turnMeta), rooms: make(map[string]*roomLimit)}
}

func (control *controller) binding(meta turnMeta) TurnBinding {
	upstream := control.config.Fallback
	if meta.primary {
		upstream = control.config.Primary
	}
	return TurnBinding{Provider: upstream.Provider, Model: upstream.Model, Primary: meta.primary, Reason: meta.reason}
}

func (control *controller) assignTurn(turnID, roomID, roleID string, forceFerry bool, onFailover func()) TurnBinding {
	control.mu.Lock()
	defer control.mu.Unlock()
	previous, exists := control.turns[turnID]
	if exists {
		return control.binding(previous)
	}
	meta := turnMeta{roomID: roomID, roleID: roleID, reason: "failover"}
	room := control.roomState(roomID)
	if !forceFerry {
		bound := 0
		for _, other := range control.turns {
			if other.primary && !other.failover {
				bound++
			}
		}
		meta.primary, meta.probe, meta.reason = control.choosePrimary(max(bound, control.status.InFlightModelHub), control.roomCanAdmit(roomID, roleID))
		if meta.primary {
			meta.onFailover = onFailover
			if room != nil {
				room.modelHubRoles[roleID] = true
				room.peakWorkers = max(room.peakWorkers, len(room.modelHubRoles))
			}
		}
	}
	control.turns[turnID] = meta
	return control.binding(meta)
}

func (control *controller) choosePrimary(bound int, roomAvailable bool) (primary, probe bool, reason string) {
	status := &control.status
	reason = "overflow"
	if !roomAvailable {
		reason = "room_ceiling"
	} else if status.State == "open" {
		if control.config.Now().Before(status.CooldownUntil) {
			reason = "breaker_open"
		} else if bound < status.MaxInFlight {
			status.State, status.LastEvent = "half_open", "half_open_probe"
			primary, probe, reason = true, true, "half_open_probe"
		}
	} else if status.State == "closed" && bound < status.EffectiveLimit {
		primary, reason = true, "primary"
	}
	if !primary && reason == "overflow" {
		status.TotalOverflow++
	}
	return
}

func (control *controller) roomState(roomID string) *roomLimit {
	if roomID == "" {
		return nil
	}
	state := control.rooms[roomID]
	if state == nil {
		state = &roomLimit{modelHubRoles: make(map[string]bool)}
		control.rooms[roomID] = state
	}
	return state
}

func (control *controller) roomCanAdmit(roomID, roleID string) bool {
	room := control.roomState(roomID)
	if room == nil || !room.limited {
		return true
	}
	roomBound := 0
	for _, meta := range control.turns {
		if meta.roomID == roomID && meta.primary && !meta.failover {
			roomBound++
		}
	}
	return room.ceiling > max(roomBound, room.inFlight) &&
		(room.modelHubRoles[roleID] || len(room.modelHubRoles) < room.ceiling)
}

func (control *controller) decrementRoomCeiling(roomID string) {
	room := control.rooms[roomID]
	if room == nil || room.lastTripGen == control.generation {
		return
	}
	room.lastTripGen = control.generation
	current := room.ceiling
	if !room.limited {
		current = min(max(room.peakWorkers, len(room.modelHubRoles), room.inFlight, 1), control.status.MaxInFlight)
		room.limited = true
	}
	room.ceiling = max(0, current-1)
}

func (control *controller) roomCeilings() map[string]int {
	control.mu.Lock()
	defer control.mu.Unlock()
	ceilings := make(map[string]int)
	for id, room := range control.rooms {
		if room.limited {
			ceilings[id] = room.ceiling
		}
	}
	return ceilings
}

func (control *controller) restoreRoomCeiling(roomID string, ceiling int) {
	control.mu.Lock()
	defer control.mu.Unlock()
	room := control.roomState(roomID)
	if room != nil {
		if !room.limited || ceiling < room.ceiling {
			room.ceiling = max(0, ceiling)
		}
		room.limited = true
	}
}

func (control *controller) snapshot() RouterStatus {
	control.mu.Lock()
	defer control.mu.Unlock()
	return control.status
}

func (control *controller) admit() admission {
	return control.admitTurn("", false)
}

func (control *controller) removeInactiveRole(meta turnMeta) {
	for _, other := range control.turns {
		if other.roomID == meta.roomID && other.roleID == meta.roleID && other.primary && !other.failover {
			return
		}
	}
	if room := control.rooms[meta.roomID]; room != nil {
		delete(room.modelHubRoles, meta.roleID)
	}
}

func (control *controller) releaseTurn(turnID string) {
	control.mu.Lock()
	defer control.mu.Unlock()
	meta, exists := control.turns[turnID]
	delete(control.turns, turnID)
	if exists {
		control.removeInactiveRole(meta)
		if meta.probe && control.status.State == "half_open" {
			control.status.State = "open"
			control.status.CooldownUntil = control.config.Now()
		}
	}
}

func (control *controller) admitTurn(turnID string, compact bool) admission {
	control.mu.Lock()
	defer control.mu.Unlock()
	meta, exists := control.turns[turnID]
	result := admission{generation: control.generation, turnID: turnID, roomID: meta.roomID, roleID: meta.roleID}
	if !exists && turnID != "" {
		result.unknown = true
		return result
	}
	room := control.roomState(meta.roomID)
	if exists {
		result.primary, result.probe, result.reason = meta.primary, meta.probe, meta.reason
		if meta.primary {
			if compact {
				result.abortFailover, result.reason = true, "compact"
				return result
			}
			exceedsCeiling := false
			if room != nil && room.limited {
				rank := 0
				for id, other := range control.turns {
					if other.roomID == meta.roomID && other.primary && !other.failover && id <= turnID {
						rank++
					}
				}
				exceedsCeiling = rank > room.ceiling
			}
			if meta.failover || control.status.State == "open" || exceedsCeiling {
				result.abortFailover = true
				result.reason = "congestion"
				return result
			}
		}
	} else {
		result.primary, result.probe, result.reason = control.choosePrimary(control.status.InFlightModelHub, true)
	}
	if result.primary {
		control.status.InFlightModelHub++
		control.status.TotalPrimary++
		if room != nil {
			room.inFlight++
		}
	} else {
		control.status.InFlightFerry++
	}
	return result
}

func (control *controller) triggerFailover(turnID, reason string) bool {
	control.mu.Lock()
	meta, exists := control.turns[turnID]
	if !exists || !meta.primary || meta.failover {
		control.mu.Unlock()
		return false
	}
	meta.failover = true
	meta.failoverReason = reason
	control.turns[turnID] = meta
	control.status.TotalFailover++
	control.removeInactiveRole(meta)
	callback := meta.onFailover
	control.mu.Unlock()
	if callback != nil {
		callback()
	}
	return true
}

func (control *controller) takeFailover(turnID string) (bool, string) {
	control.mu.Lock()
	defer control.mu.Unlock()
	meta := control.turns[turnID]
	return meta.failover, meta.failoverReason
}

func recent(events []time.Time, now time.Time, window time.Duration, add bool, capCount int) []time.Time {
	kept := events[:0]
	for _, at := range events {
		if now.Sub(at) <= window {
			kept = append(kept, at)
		}
	}
	if add {
		kept = append(kept, now)
	}
	if len(kept) > capCount {
		kept = kept[len(kept)-capCount:]
	}
	return kept
}

func (control *controller) trip(now time.Time) {
	control.status.State, control.status.EffectiveLimit = "open", 0
	delay := control.config.Cooldown
	for count := 0; count < control.reTripCount && delay < 15*time.Minute; count++ {
		delay = min(2*delay, 15*time.Minute)
	}
	control.reTripCount = min(control.reTripCount+1, 32)
	control.status.CooldownUntil = now.Add(delay)
	control.status.LastEvent = "breaker_open"
	control.generation++
}

func (control *controller) finish(ticket admission, ok bool, tags MetricTags) {
	control.mu.Lock()
	defer control.mu.Unlock()
	if !ticket.primary {
		control.status.InFlightFerry--
		return
	}
	control.status.InFlightModelHub--
	if ticket.roomID != "" {
		if room := control.rooms[ticket.roomID]; room != nil && room.inFlight > 0 {
			room.inFlight--
		}
	}
	now := control.config.Now()
	if tags.Cancelled {
		if ticket.probe && control.status.State == "half_open" {
			control.status.State = "open"
			control.status.CooldownUntil = now
		}
		return
	}
	if !ok {
		control.consecutiveClean = 0
		control.lastRamp = now
		control.generation++
		if tags.congestion() {
			control.status.LastEvent = "congestion"
			control.queueEvents = recent(control.queueEvents, now, 60*time.Second, tags.Queue, 3)
			control.httpEvents = recent(control.httpEvents, now, 30*time.Second, tags.StatusCode == 429 || tags.StatusCode == 503 || tags.FairShare, 2)
			control.timeoutEvents = recent(control.timeoutEvents, now, 60*time.Second, tags.FirstByteTimeout || tags.Timeout, 2)
			if control.status.State == "closed" {
				control.status.EffectiveLimit = max(1, control.status.EffectiveLimit/2)
			}
		}
		if control.status.State != "open" && (ticket.probe || control.status.State == "half_open" || len(control.queueEvents) >= 3 ||
			len(control.httpEvents) >= 2 || len(control.timeoutEvents) >= 2) {
			control.trip(now)
			if ticket.roomID != "" {
				control.decrementRoomCeiling(ticket.roomID)
			}
			for id, room := range control.rooms {
				if len(room.modelHubRoles) > 0 || room.inFlight > 0 {
					control.decrementRoomCeiling(id)
				}
			}
		}
		return
	}
	if ticket.generation != control.generation {
		return
	}
	if ticket.probe && control.status.State == "half_open" {
		control.status.State, control.status.EffectiveLimit = "closed", 1
		if meta, exists := control.turns[ticket.turnID]; exists {
			meta.probe = false
			control.turns[ticket.turnID] = meta
		}
		control.status.CooldownUntil = time.Time{}
		control.status.LastEvent = "probe_succeeded"
		control.reTripCount, control.consecutiveClean = 0, 0
		control.queueEvents, control.httpEvents, control.timeoutEvents = nil, nil, nil
		control.lastRamp = now
		control.generation++
	} else if control.status.State == "closed" && control.status.EffectiveLimit < control.status.MaxInFlight {
		control.consecutiveClean++
		if control.consecutiveClean >= control.config.RampCleanCount && now.Sub(control.lastRamp) >= 15*time.Second {
			control.status.EffectiveLimit++
			control.status.LastEvent = "ramp_up"
			control.consecutiveClean = 0
			control.lastRamp = now
		}
	}
}
