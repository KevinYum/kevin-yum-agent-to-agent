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

func TestMinuteBucketsMirrorHealthAndExpireAtomically(t *testing.T) {
	database := testStore(t)
	now := time.Date(2026, 12, 5, 10, 35, 15, 0, time.UTC)
	agent := model.Agent{Node: "mac", Runner: "codex", Provider: "model_hub"}
	err := database.Write(context.Background(), func(transaction *Tx) error {
		for _, at := range []time.Time{now.Add(-121 * time.Minute), now.Add(-120 * time.Minute), now, now.Add(time.Second)} {
			if err := transaction.AddHealth(agent, model.ModelHealthSample{SignalVersion: 1, Error: true,
				Signals: model.HealthSignals{Quota: 2, Queue: 1}}, at); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var count, turns, affected, classified int
	if err := database.ReadDB.QueryRow("SELECT COUNT(*),SUM(turns),SUM(affected_turns),SUM(classified_turns) FROM model_health_1m").
		Scan(&count, &turns, &affected, &classified); err != nil || count != 2 || turns != 3 || affected != 3 || classified != 3 {
		t.Fatal(count, turns, affected, classified, err)
	}
	var minute int64
	var quota int
	if err := database.ReadDB.QueryRow("SELECT minute,turns,quota FROM model_health_1m ORDER BY minute DESC LIMIT 1").
		Scan(&minute, &turns, &quota); err != nil || minute != now.Unix()/60*60 || turns != 2 || quota != 4 {
		t.Fatal(minute, turns, quota, err)
	}
	if err := database.ReadDB.QueryRow("SELECT SUM(turns) FROM model_health").Scan(&turns); err != nil || turns != 4 {
		t.Fatal(turns, err)
	}
	if _, err := database.WriteDB.Exec(`CREATE TRIGGER fail_minute BEFORE INSERT ON model_health_1m BEGIN SELECT RAISE(ABORT,'minute insert failed'); END`); err != nil {
		t.Fatal(err)
	}
	if err := database.Write(context.Background(), func(transaction *Tx) error {
		return transaction.AddHealth(agent, model.ModelHealthSample{Error: true}, now)
	}); err == nil {
		t.Fatal("minute failure was ignored")
	}
	if err := database.ReadDB.QueryRow("SELECT SUM(turns) FROM model_health").Scan(&turns); err != nil || turns != 4 {
		t.Fatal("hour write not rolled back", turns, err)
	}
}
