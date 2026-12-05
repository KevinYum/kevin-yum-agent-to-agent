package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/node"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestLiveRequestMetricsReachConsoleBeforeTurnSettlementAndReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	control, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if err := control.Store.Write(ctx, func(tx *store.Tx) error {
		return tx.AddHealth(model.Agent{Node: "mac", Runner: "codex", Provider: "ferry", Model: "live"},
			model.ModelHealthSample{SignalVersion: 1}, time.Now())
	}); err != nil {
		t.Fatal(err)
	}
	handle := control.Broker.Handle
	var reports atomic.Int32
	control.Broker.Handle = func(ctx context.Context, name string, envelope model.Envelope) error {
		if envelope.Type != model.HealthReport {
			return nil
		}
		if err := handle(ctx, name, envelope); err != nil {
			return err
		}
		if envelope.Type == model.HealthReport && reports.Add(1) == 1 {
			return errors.New("injected lost health ack after commit")
		}
		return nil
	}
	server := httptest.NewServer(control.Broker)
	defer server.Close()
	executor, err := node.Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	executor.HubURL, executor.Token = "ws"+strings.TrimPrefix(server.URL, "http"), "test-mac"
	executor.PingEvery, executor.Reconnect = 20*time.Millisecond, 10*time.Millisecond
	executor.Runner.HealthEvery, executor.Runner.Grace = 20*time.Millisecond, 10*time.Millisecond
	release := filepath.Join(t.TempDir(), "release")
	script := filepath.Join(t.TempDir(), "cli")
	if err := os.WriteFile(script, []byte(`#!/bin/sh
printf '%s\n' '{"type":"item.completed","item":{"id":"a","type":"agent_message","text":"working"}}'
printf '%s\n' '{"type":"error","attempt":1,"message":"HTTP 429 fair_share queued"}'
printf '%s\n' '{"type":"stream_error","attempt":2,"message":"HTTP 503 quota"}'
while [ ! -f '`+release+`' ]; do sleep 0.02; done
printf '%s\n' '{"type":"turn.completed"}'
`), 0700); err != nil {
		t.Fatal(err)
	}
	executor.Runner.Executables = map[string]string{"codex": script}
	done := make(chan error, 1)
	go func() { done <- executor.Run(ctx) }()
	defer func() { cancel(); <-done }()
	await(t, func() bool { return control.Broker.Status("mac").State == model.Ready })
	start := model.Start{TurnID: "live", Agent: model.Agent{Node: "mac", Runner: "codex", Provider: "ferry", Model: "live"}}
	if err := executor.Start(ctx, start); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		var ok, failures int
		err := control.Store.ReadDB.QueryRow("SELECT SUM(ok),SUM(err) FROM model_request_metrics_1m").Scan(&ok, &failures)
		return err == nil && ok == 1 && failures == 2 && reports.Load() >= 2
	})
	if len(executor.Inventory().RunningTurns) != 1 {
		t.Fatal("no live turn while metrics reported")
	}
	view := console.New(console.Config{ReadDB: control.Store.ReadDB, States: control.Broker.States, Connected: func() bool { return false }})
	state, err := view.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Models10m) != 1 {
		t.Fatal(state.Models10m)
	}
	health := state.Models10m[0]
	if health.Requests != 3 || health.OK != 1 || health.Errors != 2 || health.Legacy != nil ||
		health.ErrorRate == nil || *health.ErrorRate < 66 || *health.ErrorRate > 67 || health.HTTP != 2 || health.FairShare != 1 {
		t.Fatal("running request rate not visible or mixed with old turn", health)
	}
	if state.ErrorRevision == 0 {
		t.Fatal("live error did not trigger urgent card revision")
	}
	revision := state.ErrorRevision
	control.Broker.Disconnect("mac")
	await(t, func() bool { return reports.Load() >= 3 && control.Broker.Status("mac").State == model.Ready })
	state, err = view.Snapshot(ctx)
	if err != nil || state.ErrorRevision != revision || state.Models10m[0].Requests != 3 {
		t.Fatal("replayed data inflated counts or revision", state.ErrorRevision, err)
	}
	// A terminal bucket must be delivered even if the periodic timer has not fired.
	if err := os.WriteFile(release, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool { return len(executor.Inventory().RunningTurns) == 0 })
}

func TestHubRequestReportPersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	config := faultConfig(t)
	control, err := Open(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	s := model.RequestMetricSnapshot{Node: "mac", RunEpoch: "one", TurnID: "turn", Runner: "agy",
		Model: "live", Minute: time.Now().Unix() / 60 * 60, OK: 2, Err: 1}
	report := model.Wrap(model.HealthReport, "", 0, []model.RequestMetricSnapshot{s})
	if err := control.Broker.Handle(ctx, "mac", report); err != nil {
		t.Fatal(err)
	}
	control.Close()
	control, err = Open(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if err := control.Broker.Handle(ctx, "mac", report); err != nil {
		t.Fatal(err)
	}
	s.OK, s.Err = 1, 0
	if err := control.Broker.Handle(ctx, "mac", model.Wrap(model.HealthReport, "", 0, []model.RequestMetricSnapshot{s})); err != nil {
		t.Fatal(err)
	}
	s.RunEpoch = "two"
	if err := control.Broker.Handle(ctx, "mac", model.Wrap(model.HealthReport, "", 0, []model.RequestMetricSnapshot{s})); err != nil {
		t.Fatal(err)
	}
	var ok, failures int
	if err := control.Store.ReadDB.QueryRow("SELECT SUM(ok),SUM(err) FROM model_request_metrics_1m").Scan(&ok, &failures); err != nil || ok != 3 || failures != 1 {
		t.Fatal(ok, failures, err)
	}
	report.Payload = json.RawMessage(`invalid`)
	if err := control.Broker.Handle(ctx, "mac", report); err == nil {
		t.Fatal("invalid report accepted")
	}
}
