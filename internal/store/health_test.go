package store

import (
	"context"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestAvailabilityCountsUnionOnceAndExcludesInterruptedTurns(t *testing.T) {
	database := testStore(t)
	now := time.Now()
	agent := model.Agent{Node: "mac", Runner: "codex", Provider: "model_hub"}
	samples := []model.ModelHealthSample{
		{SignalVersion: 1, Error: true, Signals: model.HealthSignals{Quota: 4, HTTP: 3, Queue: 2}},
		{SignalVersion: 1, Signals: model.HealthSignals{FairShare: 4, Reconnect: 2}},
		{SignalVersion: 1, Signals: model.HealthSignals{Timeout: 1}},
		{SignalVersion: 1, MaxWait: 500, SlowWaitCount: 1},
		{SignalVersion: 1, Interrupted: true, Error: true, Signals: model.HealthSignals{Quota: 1}},
	}
	err := database.Write(context.Background(), func(transaction *Tx) error {
		for _, sample := range samples {
			if err := transaction.AddHealth(agent, sample, now); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var turns, failures, affected, classified, interrupted, quota int
	var name string
	err = database.ReadDB.QueryRow(`SELECT turns,errors,affected_turns,classified_turns,interrupted,quota,model FROM model_health`).
		Scan(&turns, &failures, &affected, &classified, &interrupted, &quota, &name)
	if err != nil || turns != 4 || failures != 1 || affected != 3 || classified != 4 || interrupted != 1 || quota != 5 || name != "default" {
		t.Fatal(turns, failures, affected, classified, interrupted, quota, name, err)
	}
	revision, err := database.Meta(context.Background(), "health_error_revision")
	if err != nil || revision != "3" {
		t.Fatal("new diagnostic events not wakeable", revision, err)
	}
	if err := database.Write(context.Background(), func(transaction *Tx) error {
		return transaction.AddHealth(agent, model.ModelHealthSample{}, now)
	}); err != nil {
		t.Fatal(err)
	}
	if err := database.ReadDB.QueryRow(`SELECT turns,classified_turns FROM model_health`).Scan(&turns, &classified); err != nil || turns != 5 || classified != 4 {
		t.Fatal("old node sample misclassified as complete", turns, classified, err)
	}
}
