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
	stickyFerry      map[string]time.Time
}

func newController(config Config) *controller {
	return &controller{config: config, status: RouterStatus{
		State: "closed", MaxInFlight: config.MaxInFlight, EffectiveLimit: config.MaxInFlight,
	}, stickyFerry: make(map[string]time.Time)}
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
	for id, at := range control.stickyFerry {
		if now.Sub(at) > 6*time.Hour {
			delete(control.stickyFerry, id)
		}
	}
}

func (control *controller) releaseTurn(turnID string) {
	if turnID == "" {
		return
	}
	control.mu.Lock()
	delete(control.stickyFerry, turnID)
	control.mu.Unlock()
}

func (control *controller) admitTurn(turnID string) admission {
	control.mu.Lock()
	defer control.mu.Unlock()
	now := control.config.Now()
	control.pruneSticky(now)
	status := &control.status
	result := admission{reason: "overflow", generation: control.generation}
	if turnID != "" {
		if _, latched := control.stickyFerry[turnID]; latched {
			status.InFlightFerry++
			result.reason = "sticky_ferry"
			return result
		}
	}
	if status.State == "open" {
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
	} else {
		status.InFlightFerry++
		if result.reason == "overflow" {
			status.TotalOverflow++
		}
		if turnID != "" {
			control.stickyFerry[turnID] = now
		}
	}
	return result
}

func (control *controller) failover(turnID ...string) admission {
	control.mu.Lock()
	defer control.mu.Unlock()
	now := control.config.Now()
	control.status.InFlightFerry++
	control.status.TotalFailover++
	if len(turnID) > 0 && turnID[0] != "" {
		control.stickyFerry[turnID[0]] = now
	}
	return admission{reason: "failover"}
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
			control.queueEvents = recent(control.queueEvents, now, 60*time.Second, tags.Queue || tags.FairShare, 3)
			control.httpEvents = recent(control.httpEvents, now, 30*time.Second, tags.StatusCode == 429 || tags.StatusCode == 503, 2)
			control.timeoutEvents = recent(control.timeoutEvents, now, 60*time.Second, tags.FirstByteTimeout, 2)
			if control.status.State == "closed" {
				control.status.EffectiveLimit = max(1, control.status.EffectiveLimit/2)
			}
		}
		if control.status.State != "open" && (ticket.probe || control.status.State == "half_open" || len(control.queueEvents) >= 3 ||
			len(control.httpEvents) >= 2 || len(control.timeoutEvents) >= 2) {
			control.trip(now)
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
