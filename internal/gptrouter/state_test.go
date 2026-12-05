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

func TestTurnBindingIsStableAndFailoverCallsBackOnce(t *testing.T) {
	control, now := testController(t)
	callbacks := 0
	binding := control.assignTurn("turn", "room", "worker", false, func() {
		callbacks++
		control.snapshot()
	})
	if !binding.Primary || binding.Provider != "model_hub" || binding.Model != "gpt-6-astra" {
		t.Fatal(binding)
	}
	if again := control.assignTurn("turn", "other-room", "other-role", false, nil); again != binding || len(control.turns) != 1 {
		t.Fatal(again, control.turns)
	}
	control.finish(control.admitTurn("turn", false), false, MetricTags{StatusCode: 429})
	if !control.triggerFailover("turn", "congestion") || control.triggerFailover("turn", "congestion") || callbacks != 1 {
		t.Fatal("failover not delivered exactly once", callbacks)
	}
	if ticket := control.admitTurn("turn", false); !ticket.abortFailover || !ticket.primary {
		t.Fatal("primary process was sent to Ferry", ticket)
	}
	if triggered, reason := control.takeFailover("turn"); !triggered || reason != "congestion" {
		t.Fatal(triggered, reason)
	}
	if forced := control.assignTurn("turn", "room", "worker", true, nil); forced != binding {
		t.Fatal("existing route was rewritten", forced)
	}
	control.releaseTurn("turn")
	binding = control.assignTurn("turn-ferry", "room", "worker", true, nil)
	if binding.Primary || binding.Provider != "ferry" || binding.Model != "ferry-gpt-6-astra-ap" {
		t.Fatal(binding)
	}
	*now = now.Add(24 * time.Hour)
	for range 3 {
		ticket := control.admitTurn("turn-ferry", false)
		if ticket.primary {
			t.Fatal("Ferry process bounced back to ModelHub")
		}
		control.finish(ticket, true, MetricTags{})
	}
	if !control.assignTurn("next-turn", "room", "worker", false, nil).Primary {
		t.Fatal("new turn did not readmit primary")
	}
	control.releaseTurn("turn-ferry")
	if !control.rooms["room"].modelHubRoles["worker"] {
		t.Fatal("release removed another active primary turn")
	}
	control.releaseTurn("next-turn")
	if len(control.rooms["room"].modelHubRoles) != 0 || len(control.turns) != 0 {
		t.Fatal("turn reservations leaked")
	}
}

func TestAssignmentReservesIdleTurnsAndProbe(t *testing.T) {
	control, now := testController(t)
	for index := range 6 {
		binding := control.assignTurn(fmt.Sprint(index), "room", fmt.Sprint(index), false, nil)
		if binding.Primary != (index < 5) {
			t.Fatal(index, binding)
		}
	}
	if status := control.snapshot(); status.TotalOverflow != 1 || status.InFlightModelHub != 0 {
		t.Fatal(status)
	}
	for id := range control.turns {
		control.releaseTurn(id)
	}
	control.status.State, control.status.CooldownUntil = "open", *now
	if binding := control.assignTurn("probe", "room", "probe", false, nil); !binding.Primary || binding.Reason != "half_open_probe" {
		t.Fatal(binding)
	}
	if binding := control.assignTurn("overflow", "room", "other", false, nil); binding.Primary {
		t.Fatal("concurrent probe admitted")
	}
	control.releaseTurn("probe")
	if !control.assignTurn("replacement", "room", "probe", false, nil).Primary {
		t.Fatal("cancelled idle probe stranded breaker")
	}
	control.triggerFailover("replacement", "compact")
	control.releaseTurn("replacement")
	control.assignTurn("replacement-ferry", "room", "probe", true, nil)
	if !control.assignTurn("compact-replacement", "room", "probe", false, nil).Primary {
		t.Fatal("compact handoff stranded half-open probe")
	}
	control.finish(control.admitTurn("compact-replacement", false), true, MetricTags{})
	if control.turns["compact-replacement"].probe {
		t.Fatal("successful probe remained marked as a probe")
	}
	control.finish(control.admitTurn("compact-replacement", false), false, MetricTags{Other: true})
	if control.status.State != "closed" {
		t.Fatal("later ordinary failure was mistaken for probe failure")
	}
}

func TestPerRoomCeilingDecrementsMonotonicallyOnLimitTrip(t *testing.T) {
	control, now := testController(t)
	for current := 4; current > 0; current-- {
		control.status.State, control.status.EffectiveLimit = "closed", 5
		*now = now.Add(time.Hour)
		control.httpEvents = nil
		for index := range current {
			id := fmt.Sprintf("worker-%d", index)
			if binding := control.assignTurn(id, "room-a", id, false, nil); !binding.Primary {
				t.Fatal(current, binding)
			}
		}
		first, second := control.admitTurn("worker-0", false), control.admitTurn("worker-0", false)
		control.finish(first, false, MetricTags{StatusCode: 503})
		control.finish(second, false, MetricTags{StatusCode: 503})
		room := control.rooms["room-a"]
		if room.ceiling != current-1 || len(room.modelHubRoles) != current {
			t.Fatal("ceiling not decremented or active roles lost", current, room)
		}
		if ticket := control.admitTurn("worker-0", false); !ticket.abortFailover {
			t.Fatal("open breaker did not abort locked primary", ticket)
		}
		control.status.State, control.status.EffectiveLimit = "closed", 5
		last := fmt.Sprintf("worker-%d", current-1)
		if ticket := control.admitTurn(last, false); !ticket.abortFailover {
			t.Fatal("turn above reduced ceiling was not stopped", ticket)
		}
		for index := range current {
			control.releaseTurn(fmt.Sprintf("worker-%d", index))
		}
	}
	if binding := control.assignTurn("zero", "room-a", "worker", false, nil); binding.Primary || binding.Reason != "room_ceiling" {
		t.Fatal(binding)
	}
	if !control.assignTurn("fresh", "room-b", "worker", false, nil).Primary {
		t.Fatal("fresh room inherited another room's ceiling")
	}
	if ceilings := control.roomCeilings(); ceilings["room-a"] != 0 || len(ceilings) != 1 {
		t.Fatal(ceilings)
	}
}

func TestRestoreRoomCeilingAndSameRoleTurns(t *testing.T) {
	control, _ := testController(t)
	control.restoreRoomCeiling("room", 3)
	control.restoreRoomCeiling("room", 4)
	control.restoreRoomCeiling("room", 2)
	if control.roomCeilings()["room"] != 2 {
		t.Fatal(control.roomCeilings())
	}
	for index := range 3 {
		binding := control.assignTurn(fmt.Sprint(index), "room", "same-role", false, nil)
		if binding.Primary != (index < 2) {
			t.Fatal("per-room turn count ignored", index, binding)
		}
	}
	control.triggerFailover("0", "congestion")
	if !control.rooms["room"].modelHubRoles["same-role"] {
		t.Fatal("failover removed a still-running primary role")
	}
	control.releaseTurn("1")
	control.assignTurn("1-ferry", "room", "same-role", true, nil)
	if len(control.rooms["room"].modelHubRoles) != 0 {
		t.Fatal("forced Ferry retained primary role")
	}
	control.restoreRoomCeiling("room", 0)
	control.restoreRoomCeiling("room", 3)
	if control.roomCeilings()["room"] != 0 {
		t.Fatal("zero ceiling rebounded")
	}
}
