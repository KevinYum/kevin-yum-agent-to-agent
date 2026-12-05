package console

import (
	"context"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestTenMinuteAndDailyWindowsPreserveModelsAndUnionRates(t *testing.T) {
	view, database := setup(t, "")
	now := time.Date(2026, 12, 5, 10, 35, 15, 0, time.UTC)
	view.config.Now = func() time.Time { return now }
	agent := model.Agent{Node: "mac", Runner: "codex", Provider: "model_hub", Model: "hub-model"}
	err := database.Write(context.Background(), func(transaction *store.Tx) error {
		if _, err := transaction.Exec("DELETE FROM model_health"); err != nil {
			return err
		}
		for _, sample := range []struct {
			age    time.Duration
			health model.ModelHealthSample
		}{
			{25 * time.Hour, model.ModelHealthSample{Error: true}},
			{11 * time.Minute, model.ModelHealthSample{SignalVersion: 1, Error: true}},
			{10 * time.Minute, model.ModelHealthSample{SignalVersion: 1}},
			{9 * time.Minute, model.ModelHealthSample{SignalVersion: 1, Signals: model.HealthSignals{Quota: 2, Queue: 1, HTTP: 1}}},
			{0, model.ModelHealthSample{SignalVersion: 1}},
			{0, model.ModelHealthSample{SignalVersion: 1, Interrupted: true, Error: true}},
			{-2 * time.Minute, model.ModelHealthSample{SignalVersion: 1, Error: true}},
		} {
			if err := transaction.AddHealth(agent, sample.health, now.Add(-sample.age)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	state, err := view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(state.Models, state.Models10m) {
		t.Fatal("default is not 10m")
	}
	for _, window := range []struct {
		models          []ModelHealth
		turns, affected int64
		from            int64
	}{
		{state.Models10m, 3, 1, (now.Unix() - 600) / 60 * 60},
		{state.Models24h, 5, 3, (now.Unix() - 86400) / 3600 * 3600},
	} {
		if len(window.models) != 2 {
			t.Fatal("configured zero-sample model missing", window.models)
		}
		for _, health := range window.models {
			if health.Provider == "model_hub" {
				if health.Turns != window.turns || health.AffectedTurns != window.affected || health.ClassifiedTurns != window.turns ||
					health.ErrorRate == nil || math.Abs(*health.ErrorRate-100*float64(window.affected)/float64(window.turns)) > 0.001 || health.From != window.from {
					t.Fatal("incorrect window union", health)
				}
			} else if health.Turns != 0 || health.Status != "no_samples" {
				t.Fatal("zero-sample model not explicit", health)
			}
		}
	}
	now = now.Add(20 * time.Minute)
	state, err = view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state.Health.Turns != 0 || state.Health.Errors != 0 {
		t.Fatal("old errors did not expire", state.Health)
	}
}
