package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func eventually(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition did not become true")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func testScript(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cli")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDedupCancelRaceAndDurableOutbox(t *testing.T) {
	directory := t.TempDir()
	executor, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	defer executor.Shutdown()
	counter := filepath.Join(t.TempDir(), "count")
	executor.Runner.Executables = map[string]string{"agy": testScript(t, "echo once >> '"+counter+"'\nsleep 0.2\nprintf '%s\\n' '{\"event\":\"result\",\"result\":{\"response\":\"done\"}}'")}
	executor.Runner.Grace = 10 * time.Millisecond
	start := model.Start{TurnID: "unique", SessionEpoch: 7, Agent: model.Agent{Node: "mac", Runner: "agy", SessionEpoch: 7, StepIndex: -1}}
	var workers sync.WaitGroup
	for range 20 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := executor.Start(context.Background(), start); err != nil {
				t.Error(err)
			}
		}()
	}
	workers.Wait()
	eventually(t, func() bool { data, _ := os.ReadFile(counter); return string(data) == "once\n" })
	for range 20 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := executor.Cancel(start.TurnID, 7); err != nil {
				t.Error(err)
			}
		}()
	}
	workers.Wait()
	eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
	executor.Shutdown()
	restored, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(restored.Inventory().Results) != 1 {
		t.Fatal("lost unacknowledged result")
	}
	if err := restored.Ack("unique", 6); err == nil {
		t.Fatal("accepted stale ACK")
	}
	if err := restored.Ack("unique", 7); err != nil {
		t.Fatal(err)
	}
	restored, err = Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	restored.Runner = executor.Runner
	if err := restored.Start(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	if len(restored.Inventory().Results) != 0 || len(restored.Inventory().RunningTurns) != 0 {
		t.Fatal("restarted acknowledged turn")
	}
	data, _ := os.ReadFile(counter)
	if string(data) != "once\n" {
		t.Fatalf("duplicate CLI %q", data)
	}
	if err := restored.Cancel("before-start", 9); err != nil {
		t.Fatal(err)
	}
	start.TurnID, start.SessionEpoch, start.Agent.SessionEpoch = "before-start", 9, 9
	if err := restored.Start(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	if len(restored.Inventory().RunningTurns) != 0 {
		t.Fatal("cancel-before-start race")
	}
}

func TestOrphanCleanupPIDReuseAndCrashReport(t *testing.T) {
	command := exec.Command("/bin/sh", "-c", "while :; do sleep 1; done")
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL); _ = command.Wait() }()
	pgid, started, err := ProcessIdentity(command.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	record := RunRecord{TurnID: "orphan", PID: command.Process.Pid, PGID: pgid, StartTime: started, State: "running", SessionEpoch: 3}
	reused := record
	reused.StartTime = "different-process"
	if CleanupOrphan(reused) {
		t.Fatal("killed reused PID")
	}
	if err := syscall.Kill(command.Process.Pid, 0); err != nil {
		t.Fatal("original process died", err)
	}
	directory := t.TempDir()
	executor, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	if err := executor.appendRecord(record); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Wait(); err == nil {
		t.Fatal("orphan not interrupted")
	}
	results := restored.Inventory().Results
	if len(results) != 1 || results[0].Reason != "node_crashed" || results[0].InputEvidence != "Unknown" {
		t.Fatal(results)
	}
}

func TestJournalTornTail(t *testing.T) {
	directory := t.TempDir()
	executor, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	if err := executor.appendRecord(RunRecord{TurnID: "accepted", State: "accepted"}); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(directory, "runs.jsonl"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(`{"turn_id":"torn`)
	file.Close()
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(restored.Inventory().Results) != 1 {
		t.Fatal(restored.Inventory())
	}
	if _, err := Open("mac", directory); err != nil {
		t.Fatal("journal still torn", err)
	}
}

func TestBrokerReconnectKeepsCLIAndReplaysResults(t *testing.T) {
	transport, _ := broker.New([]model.NodeConfig{{Name: "mac", Token: "secret"}})
	var allowCommit atomic.Bool
	var committed atomic.Int32
	var hellos atomic.Int32
	transport.Handle = func(_ context.Context, _ string, envelope model.Envelope) error {
		var results []model.Result
		if envelope.Type == model.Hello {
			hellos.Add(1)
			var inventory model.NodeHello
			if err := json.Unmarshal(envelope.Payload, &inventory); err != nil {
				return err
			}
			results = inventory.Results
		} else if envelope.Type == model.TurnResult {
			var result model.Result
			if err := json.Unmarshal(envelope.Payload, &result); err != nil {
				return err
			}
			results = []model.Result{result}
		}
		if len(results) > 0 {
			if !allowCommit.Load() {
				return errors.New("hub database unavailable")
			}
			committed.Add(1)
		}
		return nil
	}
	server := httptest.NewServer(transport)
	defer server.Close()
	defer transport.Close()
	executor, err := Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	counter := filepath.Join(t.TempDir(), "count")
	release := filepath.Join(t.TempDir(), "release")
	executor.Runner.Executables = map[string]string{"agy": testScript(t, "echo once >> '"+counter+"'\nwhile [ ! -f '"+release+"' ]; do sleep 0.02; done\nprintf '%s\\n' '{\"event\":\"result\",\"result\":{\"response\":\"done\"}}'")}
	executor.HubURL = "ws" + strings.TrimPrefix(server.URL, "http")
	executor.Token = "secret"
	executor.Reconnect = 20 * time.Millisecond
	executor.PingEvery = 30 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- executor.Run(ctx) }()
	defer func() { cancel(); <-done }()
	eventually(t, func() bool { return transport.Status("mac").State == model.Ready })
	start := model.Start{TurnID: "survive", Agent: model.Agent{Node: "mac", Runner: "agy", StepIndex: -1}}
	if err := transport.Start(ctx, start); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { data, _ := os.ReadFile(counter); return string(data) == "once\n" })
	transport.Disconnect("mac")
	eventually(t, func() bool { return hellos.Load() >= 2 && transport.Status("mac").State == model.Ready })
	if len(executor.Inventory().RunningTurns) != 1 {
		t.Fatal("Hub disconnect killed CLI")
	}
	if err := transport.Start(ctx, start); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(release, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
	allowCommit.Store(true)
	eventually(t, func() bool { return committed.Load() > 0 && len(executor.Inventory().Results) == 0 })
	data, _ := os.ReadFile(counter)
	if string(data) != "once\n" {
		t.Fatal("reconnection restarted CLI", string(data))
	}
}

func TestPinnedTLSAndExplicitNoProxy(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusNoContent) }))
	defer server.Close()
	digest := sha256.Sum256(server.Certificate().Raw)
	client, err := HTTPClient(hex.EncodeToString(digest[:]))
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	if client.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("proxy must be explicitly nil")
	}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatal(response.Status)
	}
	wrong, err := HTTPClient(strings.Repeat("00", 32))
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.CloseIdleConnections()
	if response, err := wrong.Get(server.URL); err == nil {
		response.Body.Close()
		t.Fatal("wrong pin accepted")
	}
	if _, err := HTTPClient("invalid"); err == nil {
		t.Fatal("invalid pin accepted")
	}
}
