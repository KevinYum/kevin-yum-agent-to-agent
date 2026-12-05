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

type admission struct {
	primary    bool
	probe      bool
	generation uint64
	reason     string
	turnID     string
	roomID     string
	roleID     string
	returning  *stickyEntry
}

type turnMeta struct {
	roomID string
	roleID string
}

type roomLimit struct {
	ceiling       int
	limited       bool
	modelHubRoles map[string]bool
	peakWorkers   int
	inFlight      int
	lastTripGen   uint64
}

type stickyEntry struct {
	until     time.Time
	attempts  int
	lastUsed  time.Time
	returning bool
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
	stickyFerry      map[string]*stickyEntry
	turns            map[string]turnMeta
	rooms            map[string]*roomLimit
}

func newController(config Config) *controller {
	return &controller{config: config, status: RouterStatus{
		State: "closed", MaxInFlight: config.MaxInFlight, EffectiveLimit: config.MaxInFlight,
	}, stickyFerry: make(map[string]*stickyEntry), turns: make(map[string]turnMeta), rooms: make(map[string]*roomLimit)}
}

func (control *controller) registerTurn(turnID, roomID, roleID string) {
	if turnID == "" || roomID == "" {
		return
	}
	control.mu.Lock()
	control.turns[turnID] = turnMeta{roomID: roomID, roleID: roleID}
	control.mu.Unlock()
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

func (control *controller) roomCanAdmit(room *roomLimit, roleID string) bool {
	if room == nil || !room.limited {
		return true
	}
	if room.ceiling <= 0 || room.inFlight >= room.ceiling {
		return false
	}
	if roleID != "" && !room.modelHubRoles[roleID] && len(room.modelHubRoles) >= room.ceiling {
		return false
	}
	return true
}

func (control *controller) markRoomAdmit(room *roomLimit, roleID string) {
	if room == nil {
		return
	}
	room.inFlight++
	if roleID != "" {
		room.modelHubRoles[roleID] = true
		if len(room.modelHubRoles) > room.peakWorkers {
			room.peakWorkers = len(room.modelHubRoles)
		}
	} else if room.inFlight > room.peakWorkers {
		room.peakWorkers = room.inFlight
	}
}

func (control *controller) decrementRoomCeiling(roomID string) {
	room := control.rooms[roomID]
	if room == nil || room.lastTripGen == control.generation {
		return
	}
	room.lastTripGen = control.generation
	current := room.ceiling
	if !room.limited {
		current = max(room.peakWorkers, len(room.modelHubRoles), room.inFlight, 1)
		if current > control.status.MaxInFlight {
			current = control.status.MaxInFlight
		}
		room.limited = true
	}
	room.ceiling = max(0, current-1)
	room.peakWorkers = room.ceiling
	clear(room.modelHubRoles)
}

func (control *controller) snapshot() RouterStatus {
	control.mu.Lock()
	defer control.mu.Unlock()
	return control.status
}

func (control *controller) admit() admission {
	return control.admitTurn("")
}

func (control *controller) pruneSticky(now time.Time) {
	if len(control.stickyFerry) == 0 {
		return
	}
	for id, entry := range control.stickyFerry {
		if !entry.returning && now.Sub(entry.lastUsed) > 6*time.Hour {
			delete(control.stickyFerry, id)
		}
	}
}

func (control *controller) releaseTurn(turnID string) {
	if turnID == "" {
		return
	}
	control.mu.Lock()
	meta, ok := control.turns[turnID]
	delete(control.turns, turnID)
	delete(control.stickyFerry, turnID)
	if ok && meta.roomID != "" && meta.roleID != "" {
		stillActive := false
		for _, other := range control.turns {
			if other.roomID == meta.roomID && other.roleID == meta.roleID {
				stillActive = true
				break
			}
		}
		if !stillActive {
			if room := control.rooms[meta.roomID]; room != nil {
				delete(room.modelHubRoles, meta.roleID)
			}
		}
	}
	control.mu.Unlock()
}

func (control *controller) admitTurn(turnID string) admission {
	control.mu.Lock()
	defer control.mu.Unlock()
	now := control.config.Now()
	control.pruneSticky(now)
	status := &control.status
	meta := control.turns[turnID]
	room := control.roomState(meta.roomID)
	result := admission{reason: "overflow", generation: control.generation, turnID: turnID, roomID: meta.roomID, roleID: meta.roleID}
	if room != nil && room.limited && room.ceiling == 0 {
		status.InFlightFerry++
		result.reason = "room_ceiling"
		if turnID != "" {
			if entry := control.stickyFerry[turnID]; entry != nil {
				entry.lastUsed = now
			} else {
				control.stickyFerry[turnID] = &stickyEntry{until: now.Add(control.config.StickyCooldown), lastUsed: now}
			}
		}
		return result
	}
	if turnID != "" {
		if entry, latched := control.stickyFerry[turnID]; latched {
			entry.lastUsed = now
			if now.Before(entry.until) || entry.returning || status.State != "closed" ||
				status.InFlightModelHub >= status.EffectiveLimit || !control.roomCanAdmit(room, meta.roleID) {
				status.InFlightFerry++
				if !control.roomCanAdmit(room, meta.roleID) {
					result.reason = "room_ceiling"
				} else {
					result.reason = "sticky_ferry"
				}
				return result
			}
			// Give each return its own identity so a late completion cannot release a newer attempt.
			returning := *entry
			returning.returning = true
			control.stickyFerry[turnID] = &returning
			result.primary, result.reason, result.turnID, result.returning = true, "primary_return", turnID, &returning
			status.InFlightModelHub++
			status.TotalPrimary++
			control.markRoomAdmit(room, meta.roleID)
			return result
		}
	}
	if !control.roomCanAdmit(room, meta.roleID) {
		result.reason = "room_ceiling"
	} else if status.State == "open" {
		if now.Before(status.CooldownUntil) {
			result.reason = "breaker_open"
		} else if status.InFlightModelHub < status.MaxInFlight {
			status.State = "half_open"
			status.LastEvent = "half_open_probe"
			result.primary, result.probe, result.reason = true, true, "half_open_probe"
		}
	} else if status.State == "closed" && status.InFlightModelHub < status.EffectiveLimit {
		result.primary, result.reason = true, "primary"
	}
	if result.primary {
		status.InFlightModelHub++
		status.TotalPrimary++
		control.markRoomAdmit(room, meta.roleID)
	} else {
		status.InFlightFerry++
		if result.reason == "overflow" {
			status.TotalOverflow++
		}
		if turnID != "" {
			control.stickyFerry[turnID] = &stickyEntry{until: now.Add(control.config.StickyCooldown), lastUsed: now}
		}
	}
	return result
}

func (control *controller) directFallback(reason string) admission {
	control.mu.Lock()
	defer control.mu.Unlock()
	control.status.InFlightFerry++
	return admission{reason: reason}
}

func (control *controller) failover(turnID ...string) admission {
	control.mu.Lock()
	defer control.mu.Unlock()
	now := control.config.Now()
	control.status.InFlightFerry++
	control.status.TotalFailover++
	if len(turnID) > 0 && turnID[0] != "" {
		if meta, ok := control.turns[turnID[0]]; ok && meta.roomID != "" && meta.roleID != "" {
			if room := control.rooms[meta.roomID]; room != nil {
				delete(room.modelHubRoles, meta.roleID)
			}
		}
		if entry := control.stickyFerry[turnID[0]]; entry == nil {
			control.stickyFerry[turnID[0]] = &stickyEntry{until: now.Add(control.config.StickyCooldown), lastUsed: now}
		} else if entry.returning {
			control.backoffSticky(entry, now)
		}
	}
	return admission{reason: "failover"}
}

func (control *controller) backoffSticky(entry *stickyEntry, now time.Time) {
	entry.attempts = min(entry.attempts+1, 32)
	delay := control.config.StickyCooldown
	for count := 0; count < entry.attempts && delay < 12*time.Minute; count++ {
		delay = min(delay*2, 12*time.Minute)
	}
	entry.until, entry.lastUsed, entry.returning = now.Add(delay), now, false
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
	if ticket.returning != nil && control.stickyFerry[ticket.turnID] == ticket.returning && ticket.returning.returning {
		switch {
		case tags.Cancelled:
			// Cancellation is not evidence of primary failure.
			ticket.returning.returning = false
		case ok:
			delete(control.stickyFerry, ticket.turnID)
		default:
			// A subsequent failover sees returning=false and cannot back off twice.
			control.backoffSticky(ticket.returning, now)
		}
	}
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
