package gptrouter

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func testController(t *testing.T) (*controller, *time.Time) {
	t.Helper()
	now := time.Unix(1700000000, 0)
	config, err := (Config{
		Primary: Upstream{BaseURL: "http://primary.invalid/v1"}, Fallback: Upstream{BaseURL: "http://fallback.invalid/v1"},
		Now: func() time.Time { return now },
	}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	return newController(config), &now
}

func TestAdmissionCeilingAndOverflow(t *testing.T) {
	control, _ := testController(t)
	var tickets []admission
	for range 8 {
		tickets = append(tickets, control.admit())
	}
	status := control.snapshot()
	if status.InFlightModelHub != 5 || status.InFlightFerry != 3 || status.TotalOverflow != 3 {
		t.Fatal(status)
	}
	for index, ticket := range tickets {
		if ticket.primary != (index < 5) {
			t.Fatal(index, ticket)
		}
		control.finish(ticket, true, MetricTags{})
	}
	if status = control.snapshot(); status.InFlightModelHub != 0 || status.InFlightFerry != 0 {
		t.Fatal(status)
	}
}

func TestCongestionTripWindowsAndCooldown(t *testing.T) {
	for _, test := range []struct {
		name   string
		tags   MetricTags
		count  int
		window time.Duration
	}{
		{"queue", MetricTags{Queue: true}, 3, 60 * time.Second},
		{"fair_share", MetricTags{FairShare: true}, 2, 30 * time.Second},
		{"429", MetricTags{HTTP: true, StatusCode: 429}, 2, 30 * time.Second},
		{"503", MetricTags{HTTP: true, StatusCode: 503}, 2, 30 * time.Second},
		{"timeout", MetricTags{Timeout: true, FirstByteTimeout: true}, 2, 60 * time.Second},
		{"slow_timeout", MetricTags{Timeout: true}, 2, 60 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			control, now := testController(t)
			control.finish(control.admit(), false, test.tags)
			if status := control.snapshot(); status.State != "closed" || status.EffectiveLimit != 2 {
				t.Fatal(status)
			}
			*now = now.Add(test.window + time.Nanosecond)
			control.finish(control.admit(), false, test.tags)
			if status := control.snapshot(); status.State != "closed" || status.EffectiveLimit != 1 {
				t.Fatal("expired congestion counted", status)
			}
			for range test.count - 1 {
				control.finish(control.admit(), false, test.tags)
			}
			status := control.snapshot()
			if status.State != "open" || status.EffectiveLimit != 0 || !status.CooldownUntil.Equal(now.Add(120*time.Second)) {
				t.Fatal(status)
			}
			ticket := control.admit()
			if ticket.primary || ticket.reason != "breaker_open" {
				t.Fatal(ticket)
			}
			control.finish(ticket, true, MetricTags{})
			for _, delay := range []time.Duration{240, 480, 900, 900} {
				*now = control.snapshot().CooldownUntil
				probe := control.admit()
				if !probe.probe || probe.reason != "half_open_probe" {
					t.Fatal(probe)
				}
				overflow := control.admit()
				if overflow.primary || overflow.reason != "overflow" {
					t.Fatal(overflow)
				}
				control.finish(overflow, true, MetricTags{})
				control.finish(probe, false, MetricTags{Other: true})
				if status = control.snapshot(); !status.CooldownUntil.Equal(now.Add(delay * time.Second)) {
					t.Fatal(delay, status)
				}
			}
		})
	}
}

func TestProbeRecoveryAndAdditiveRampSpacing(t *testing.T) {
	control, now := testController(t)
	for range 2 {
		control.finish(control.admit(), false, MetricTags{StatusCode: 503})
	}
	*now = control.snapshot().CooldownUntil
	control.finish(control.admit(), true, MetricTags{})
	if status := control.snapshot(); status.State != "closed" || status.EffectiveLimit != 1 || control.reTripCount != 0 {
		t.Fatal(status)
	}
	for limit := 2; limit <= 5; limit++ {
		for range 3 {
			control.finish(control.admit(), true, MetricTags{})
		}
		if status := control.snapshot(); status.EffectiveLimit != limit-1 {
			t.Fatal("ramp ignored spacing", status)
		}
		*now = now.Add(15 * time.Second)
		control.finish(control.admit(), true, MetricTags{})
		if status := control.snapshot(); status.EffectiveLimit != limit {
			t.Fatal(status)
		}
	}
}

func TestOldSuccessCannotCloseBreakerOrRamp(t *testing.T) {
	control, now := testController(t)
	old := control.admit()
	control.finish(control.admit(), false, MetricTags{Queue: true})
	*now = now.Add(time.Minute)
	control.finish(old, true, MetricTags{})
	if control.consecutiveClean != 0 {
		t.Fatal("stale success contributed to ramp")
	}
	control, _ = testController(t)
	old = control.admit()
	first, second := control.admit(), control.admit()
	control.finish(first, false, MetricTags{StatusCode: 503})
	control.finish(second, false, MetricTags{StatusCode: 503})
	cooldown := control.snapshot().CooldownUntil
	control.finish(old, true, MetricTags{})
	if status := control.snapshot(); status.State != "open" || !status.CooldownUntil.Equal(cooldown) {
		t.Fatal(status)
	}
}

func TestConcurrentAdmissionAndCancelledProbe(t *testing.T) {
	control, now := testController(t)
	var workers sync.WaitGroup
	for range 100 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			ticket := control.admit()
			if status := control.snapshot(); status.InFlightModelHub > 5 {
				t.Error(status)
			}
			control.finish(ticket, true, MetricTags{})
		}()
	}
	workers.Wait()
	for range 2 {
		control.finish(control.admit(), false, MetricTags{StatusCode: 429})
	}
	*now = control.snapshot().CooldownUntil
	control.finish(control.admit(), false, MetricTags{Cancelled: true})
	probe := control.admit()
	if !probe.probe {
		t.Fatal("cancelled probe stranded breaker", probe)
	}
	control.finish(probe, true, MetricTags{})
}

func TestLateFailureCannotStrandHalfOpenProbe(t *testing.T) {
	control, now := testController(t)
	late, first, second := control.admit(), control.admit(), control.admit()
	control.finish(first, false, MetricTags{StatusCode: 503})
	control.finish(second, false, MetricTags{StatusCode: 503})
	*now = control.snapshot().CooldownUntil
	probe := control.admit()
	control.finish(late, false, MetricTags{Other: true})
	control.finish(probe, true, MetricTags{})
	if status := control.snapshot(); status.State != "open" || status.EffectiveLimit != 0 {
		t.Fatal("late failure stranded or falsely recovered probe", status)
	}
	*now = control.snapshot().CooldownUntil
	probe = control.admit()
	if !probe.probe {
		t.Fatal("new probe could not be admitted")
	}
	control.finish(probe, true, MetricTags{})
	if status := control.snapshot(); status.State != "closed" || status.EffectiveLimit != 1 {
		t.Fatal(status)
	}
}

func TestStickyFerryDuringCooldownAndFreshTurnUsesModelHub(t *testing.T) {
	control, _ := testController(t)
	first := control.admitTurn("turn-1")
	if !first.primary {
		t.Fatal("initial turn should admit primary", first)
	}
	control.finish(first, false, MetricTags{StatusCode: 429})
	fallback := control.failover("turn-1")
	control.finish(fallback, true, MetricTags{})

	// Requests during cooldown stay on Ferry even though ModelHub has capacity.
	second := control.admitTurn("turn-1")
	if second.primary || second.reason != "sticky_ferry" {
		t.Fatalf("expected sticky_ferry for turn-1, got %+v", second)
	}
	control.finish(second, true, MetricTags{})

	// A brand-new turn picks up ModelHub cleanly.
	fresh := control.admitTurn("turn-2")
	if !fresh.primary || fresh.reason != "primary" {
		t.Fatalf("expected fresh turn-2 to use primary, got %+v", fresh)
	}
	control.finish(fresh, true, MetricTags{})

	// Releasing turn-1 cleans up its sticky latch.
	control.releaseTurn("turn-1")
	if _, exists := control.stickyFerry["turn-1"]; exists {
		t.Fatal("sticky latch not cleaned up after releaseTurn")
	}
}

// A long Turn used to remain on Ferry forever; one successful return now clears its latch.
func TestStickyCooldownReturnIsSingleFlightAndClearsOnSuccess(t *testing.T) {
	control, now := testController(t)
	control.finish(control.failover("turn"), true, MetricTags{})
	*now = now.Add(3*time.Minute - time.Nanosecond)
	early := control.admitTurn("turn")
	if early.primary || early.reason != "sticky_ferry" {
		t.Fatal("returned before cooldown", early)
	}
	control.finish(early, true, MetricTags{})
	*now = now.Add(time.Nanosecond)
	returning := control.admitTurn("turn")
	if !returning.primary || returning.reason != "primary_return" || returning.turnID != "turn" {
		t.Fatal(returning)
	}
	var workers sync.WaitGroup
	for range 20 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			ticket := control.admitTurn("turn")
			if ticket.primary || ticket.reason != "sticky_ferry" {
				t.Error("parallel return escaped single-flight", ticket)
			}
			control.finish(ticket, true, MetricTags{})
		}()
	}
	workers.Wait()
	control.finish(returning, true, MetricTags{})
	if _, exists := control.stickyFerry["turn"]; exists {
		t.Fatal("successful return retained sticky entry")
	}
	ticket := control.admitTurn("turn")
	if !ticket.primary || ticket.reason != "primary" {
		t.Fatal(ticket)
	}
	control.finish(ticket, true, MetricTags{})
	if status := control.snapshot(); status.InFlightModelHub != 0 || status.InFlightFerry != 0 {
		t.Fatal(status)
	}
}

// Expired Turn cooldown cannot bypass global open/half-open state or consume a full primary slot.
func TestStickyReturnRequiresClosedBreakerAndCapacity(t *testing.T) {
	for _, state := range []string{"open", "half_open", "full"} {
		t.Run(state, func(t *testing.T) {
			control, now := testController(t)
			control.finish(control.failover("turn"), true, MetricTags{})
			*now = now.Add(3 * time.Minute)
			if state == "full" {
				control.status.InFlightModelHub = control.status.EffectiveLimit
			} else {
				control.status.State = state
			}
			ticket := control.admitTurn("turn")
			if ticket.primary || ticket.reason != "sticky_ferry" {
				t.Fatal("return bypassed global state", ticket)
			}
			control.finish(ticket, true, MetricTags{})
			control.status.State, control.status.InFlightModelHub = "closed", 0
			ticket = control.admitTurn("turn")
			if ticket.reason != "primary_return" {
				t.Fatal("eligible return was stranded", ticket)
			}
			control.finish(ticket, true, MetricTags{})
		})
	}
}

// A failed return must back off once, whether failure is followed by failover or streaming already began.
func TestStickyReturnFailureBackoffAndCap(t *testing.T) {
	for _, failover := range []bool{false, true} {
		t.Run(fmt.Sprint(failover), func(t *testing.T) {
			control, now := testController(t)
			control.finish(control.failover("turn"), true, MetricTags{})
			for attempt, cooldown := range []time.Duration{6 * time.Minute, 12 * time.Minute, 12 * time.Minute} {
				*now = control.stickyFerry["turn"].until
				ticket := control.admitTurn("turn")
				if ticket.reason != "primary_return" {
					t.Fatal(ticket)
				}
				control.finish(ticket, false, MetricTags{})
				if failover {
					control.finish(control.failover("turn"), true, MetricTags{})
				}
				entry := control.stickyFerry["turn"]
				if entry.attempts != attempt+1 || !entry.until.Equal(now.Add(cooldown)) || entry.returning {
					t.Fatal("incorrect backoff", entry, cooldown)
				}
				early := control.admitTurn("turn")
				if early.primary {
					t.Fatal("failed return immediately retried")
				}
				control.finish(early, true, MetricTags{})
			}
		})
	}
}

// Cancellation and late completion after release must not leave or recreate a stuck return latch.
func TestStickyReturnCancellationAndRelease(t *testing.T) {
	control, now := testController(t)
	control.config.StickyCooldown = 80 * time.Millisecond
	control.finish(control.failover("turn"), true, MetricTags{})
	*now = now.Add(80 * time.Millisecond)
	ticket := control.admitTurn("turn")
	control.finish(ticket, false, MetricTags{Cancelled: true})
	if entry := control.stickyFerry["turn"]; entry.returning || entry.attempts != 0 {
		t.Fatal(entry)
	}
	ticket = control.admitTurn("turn")
	if ticket.reason != "primary_return" {
		t.Fatal(ticket)
	}
	control.releaseTurn("turn")
	control.finish(ticket, false, MetricTags{})
	if _, exists := control.stickyFerry["turn"]; exists {
		t.Fatal("late failure resurrected a released Turn")
	}
}

// Failover may invalidate a return before its late completion; backoff must happen only once.
func TestStickyFailoverInvalidatesPendingReturn(t *testing.T) {
	control, now := testController(t)
	control.finish(control.failover("turn"), true, MetricTags{})
	*now = now.Add(3 * time.Minute)
	ticket := control.admitTurn("turn")
	control.finish(control.failover("turn"), true, MetricTags{})
	control.finish(ticket, false, MetricTags{})
	entry := control.stickyFerry["turn"]
	if entry.attempts != 1 || !entry.until.Equal(now.Add(6*time.Minute)) || entry.returning {
		t.Fatal(entry)
	}
}

// A late success from an invalidated return must not clear a newer return's single-flight lock.
func TestStickyLateReturnCannotReleaseNewAttempt(t *testing.T) {
	control, now := testController(t)
	control.finish(control.failover("turn"), true, MetricTags{})
	*now = now.Add(3 * time.Minute)
	old := control.admitTurn("turn")
	control.finish(control.failover("turn"), true, MetricTags{})
	*now = control.stickyFerry["turn"].until
	current := control.admitTurn("turn")
	if current.reason != "primary_return" {
		t.Fatal(current)
	}
	control.finish(old, true, MetricTags{})
	if entry := control.stickyFerry["turn"]; entry == nil || !entry.returning {
		t.Fatal("late success cleared the new return")
	}
	control.finish(current, false, MetricTags{})
	if entry := control.stickyFerry["turn"]; entry.attempts != 2 || !entry.until.Equal(now.Add(12*time.Minute)) {
		t.Fatal(entry)
	}
}

func TestPerRoomCeilingDecrementsMonotonicallyOnLimitTrip(t *testing.T) {
	control, now := testController(t)
	// Room A starts with 4 workers on ModelHub.
	for i := 1; i <= 4; i++ {
		control.registerTurn(fmt.Sprintf("a-%d", i), "room-a", fmt.Sprintf("worker-exec-%d", i))
	}
	var tickets []admission
	for i := 1; i <= 4; i++ {
		ticket := control.admitTurn(fmt.Sprintf("a-%d", i))
		if !ticket.primary {
			t.Fatalf("worker %d should start on primary: %+v", i, ticket)
		}
		tickets = append(tickets, ticket)
	}
	// Rate limit trip: 4 -> 3 permanent ceiling for room-a.
	control.finish(tickets[0], false, MetricTags{HTTP: true, StatusCode: 503, FairShare: true})
	control.finish(tickets[1], false, MetricTags{HTTP: true, StatusCode: 503, FairShare: true})
	control.finish(tickets[2], true, MetricTags{})
	control.finish(tickets[3], true, MetricTags{})
	if control.rooms["room-a"].ceiling != 3 || !control.rooms["room-a"].limited {
		t.Fatalf("expected room-a ceiling 3, got %+v", control.rooms["room-a"])
	}
	// Even after global breaker fully recovers to EffectiveLimit=5, room-a can only put 3 workers on ModelHub.
	control.status.State = "closed"
	control.status.EffectiveLimit = 5
	*now = now.Add(20 * time.Minute)
	admittedPrimary := 0
	var round2 []admission
	for i := 1; i <= 4; i++ {
		ticket := control.admitTurn(fmt.Sprintf("a-%d", i))
		if ticket.primary {
			admittedPrimary++
		} else if ticket.reason != "room_ceiling" {
			t.Fatalf("4th worker should stay on ferry via room_ceiling, got %+v", ticket)
		}
		round2 = append(round2, ticket)
	}
	if admittedPrimary != 3 {
		t.Fatalf("expected at most 3 workers on ModelHub after decrement, got %d", admittedPrimary)
	}
	// Another limit trip decrements room-a ceiling 3 -> 2; a fresh room-b is unaffected.
	control.finish(round2[0], false, MetricTags{HTTP: true, StatusCode: 429, Quota: true})
	control.finish(round2[1], false, MetricTags{HTTP: true, StatusCode: 429, Quota: true})
	control.finish(round2[2], true, MetricTags{})
	control.finish(round2[3], true, MetricTags{})
	if control.rooms["room-a"].ceiling != 2 {
		t.Fatalf("expected room-a ceiling 2, got %+v", control.rooms["room-a"])
	}
	control.status.State = "closed"
	control.status.EffectiveLimit = 5
	control.registerTurn("b-1", "room-b", "worker-exec-1")
	if bTicket := control.admitTurn("b-1"); !bTicket.primary {
		t.Fatalf("fresh room-b must not inherit room-a ceiling: %+v", bTicket)
	}
}
