package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestReconnectLogRateLimitAndRecovery(t *testing.T) {
	var output bytes.Buffer
	state := reconnectLog{logger: slog.New(slog.NewJSONHandler(&output, nil))}
	start := time.Unix(1800000000, 0)
	for second := range 121 {
		state.failed(start.Add(time.Duration(second)*time.Second), "mac", errors.New("offline"))
	}
	state.recovered("mac")
	state.recovered("mac")
	state.failed(start.Add(121*time.Second), "mac", errors.New("offline again"))
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 4 {
		t.Fatal(output.String())
	}
	for index, wantCount := range []float64{1, 61, 121, 121} {
		var record map[string]any
		if err := json.Unmarshal([]byte(lines[index]), &record); err != nil {
			t.Fatal(err)
		}
		wantLevel := "WARN"
		if index == 3 {
			wantLevel = "INFO"
		}
		if record["node"] != "mac" || record["consecutive_failures"] != wantCount || record["level"] != wantLevel {
			t.Fatal(record)
		}
	}
}

// A transient Pong used to reset lastWarn and produce a WARN for every reconnect cycle.
func TestReconnectFlappingPreservesWarnWindow(t *testing.T) {
	var output bytes.Buffer
	state := reconnectLog{logger: slog.New(slog.NewJSONHandler(&output, nil))}
	start := time.Unix(1800000000, 0)
	for second := range 121 {
		state.failed(start.Add(time.Duration(second)*time.Second), "mac", errors.New("disconnected"))
		state.recovered("mac")
	}
	if warnings := strings.Count(output.String(), `"level":"WARN"`); warnings != 3 {
		t.Fatalf("flapping bypassed the 60s limit: %d warnings", warnings)
	}
	if recoveries := strings.Count(output.String(), `"level":"INFO"`); recoveries != 121 {
		t.Fatalf("missing recovery logs: %d", recoveries)
	}
}

type logChannel chan string

func (logs logChannel) Write(data []byte) (int, error) {
	logs <- string(data)
	return len(data), nil
}

// Run previously discarded connect errors and never reported a successful reconnect.
func TestRunLogsConnectionFailureAndPongRecovery(t *testing.T) {
	transport, err := broker.New([]model.NodeConfig{{Name: "mac", Token: "test"}})
	if err != nil {
		t.Fatal(err)
	}
	transport.Handle = func(context.Context, string, model.Envelope) error { return nil }
	defer transport.Close()
	var attempts atomic.Int32
	var online atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if !online.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		transport.ServeHTTP(w, r)
	}))
	defer server.Close()
	executor, err := Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	logs := make(logChannel, 10)
	executor.reconnectLog.logger = slog.New(slog.NewJSONHandler(logs, nil))
	executor.HubURL, executor.Token = "ws"+strings.TrimPrefix(server.URL, "http"), "test"
	executor.Reconnect, executor.PingEvery = 5*time.Millisecond, 10*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- executor.Run(ctx) }()
	defer func() { cancel(); <-done }()
	eventually(t, func() bool { return attempts.Load() >= 3 })
	select {
	case log := <-logs:
		if !strings.Contains(log, `"level":"WARN"`) || !strings.Contains(log, `"consecutive_failures":1`) {
			t.Fatal(log)
		}
	default:
		t.Fatal("first error was not logged")
	}
	select {
	case log := <-logs:
		t.Fatal("repeated failure spam", log)
	default:
	}
	online.Store(true)
	select {
	case log := <-logs:
		if !strings.Contains(log, `"level":"INFO"`) || !strings.Contains(log, "connection recovered") {
			t.Fatal(log)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Pong did not log recovery")
	}
	cancel()
	// Cancellation must not start a new outage.
	select {
	case log := <-logs:
		t.Fatal("unexpected connection log", log)
	default:
	}
}
