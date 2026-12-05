package gptrouter

import (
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
		{"fair_share", MetricTags{FairShare: true}, 3, 60 * time.Second},
		{"429", MetricTags{HTTP: true, StatusCode: 429}, 2, 30 * time.Second},
		{"503", MetricTags{HTTP: true, StatusCode: 503}, 2, 30 * time.Second},
		{"timeout", MetricTags{Timeout: true, FirstByteTimeout: true}, 2, 60 * time.Second},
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

func TestOneWayStickyFerryWithinTurnAndFreshTurnUsesModelHub(t *testing.T) {
	control, _ := testController(t)
	first := control.admitTurn("turn-1")
	if !first.primary {
		t.Fatal("initial turn should admit primary", first)
	}
	control.finish(first, false, MetricTags{StatusCode: 429})
	fallback := control.failover("turn-1")
	control.finish(fallback, true, MetricTags{})

	// Subsequent requests in the same turn stay one-way on Ferry even though ModelHub has capacity.
	second := control.admitTurn("turn-1")
	if second.primary || second.reason != "sticky_ferry" {
		t.Fatalf("expected one-way sticky_ferry for turn-1, got %+v", second)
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
