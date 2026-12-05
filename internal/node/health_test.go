package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestHealthBufferAckRacesRetentionAndReconnect(t *testing.T) {
	var buffer healthBuffer
	now := time.Now()
	s := model.RequestMetricSnapshot{TurnID: "turn", Runner: "codex", Minute: now.Unix() / 60 * 60, OK: 1}
	buffer.add([]model.RequestMetricSnapshot{s}, "mac", "epoch")
	first := buffer.pending(now, false)
	if len(first) != 1 || first[0].RunEpoch != "epoch" || first[0].Node != "mac" {
		t.Fatal(first)
	}
	s.Err = 1
	buffer.add([]model.RequestMetricSnapshot{s}, "mac", "epoch")
	buffer.ack(first)
	latest := buffer.pending(now, false)
	if len(latest) != 1 || latest[0].Err != 1 {
		t.Fatal("stale ack erased newer update", latest)
	}
	buffer.ack(latest)
	if len(buffer.pending(now, false)) != 0 {
		t.Fatal("acked bucket still dirty")
	}
	if len(buffer.pending(now, true)) != 1 {
		t.Fatal("reconnect did not replay recent acked data")
	}
	if len(buffer.pending(now.Add(time.Hour), false)) != 1 {
		t.Fatal("unacked data was evicted")
	}
	buffer.ack(latest)
	if len(buffer.pending(now.Add(time.Hour), true)) != 0 || len(buffer.buckets) != 0 {
		t.Fatal("acked old bucket was not evicted")
	}
}

func TestNodeEpochChangesOnlyOnProcessStart(t *testing.T) {
	t.Setenv("CODEX_HOME", t.TempDir())
	first, err := Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a, b := first.Inventory(), first.Inventory()
	second, err := Open("mac", first.Directory)
	if err != nil {
		t.Fatal(err)
	}
	if a.RunEpoch == "" || a.RunEpoch != b.RunEpoch || a.RunEpoch == second.Inventory().RunEpoch ||
		len(a.Caps) != 1 || a.Caps[0] != model.HealthRequestV1 {
		t.Fatal("invalid process identity or capabilities", a, b)
	}
}

func TestNewNodeDoesNotSendReportsToLegacyHubOrDisconnectOnExtension(t *testing.T) {
	var pings, reports, connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer connection.CloseNow()
		connections.Add(1)
		var envelope model.Envelope
		if wsjson.Read(r.Context(), connection, &envelope) != nil || envelope.Type != model.Hello {
			return
		}
		if wsjson.Write(r.Context(), connection, model.Wrap("future_extension", "", 0, nil)) != nil {
			return
		}
		for wsjson.Read(r.Context(), connection, &envelope) == nil {
			if envelope.Type == model.HealthReport {
				reports.Add(1)
			}
			if envelope.Type == model.Ping {
				pings.Add(1)
				if wsjson.Write(r.Context(), connection, model.Wrap(model.Pong, "", 0, nil)) != nil {
					return
				}
			}
		}
	}))
	defer server.Close()
	executor, err := Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	executor.HubURL, executor.Token = "ws"+strings.TrimPrefix(server.URL, "http"), "test"
	executor.PingEvery, executor.Reconnect = 20*time.Millisecond, 10*time.Millisecond
	executor.health.add([]model.RequestMetricSnapshot{{TurnID: "test", Err: 1}}, executor.Name, executor.RunEpoch)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- executor.Run(ctx) }()
	defer func() { cancel(); <-done }()
	eventually(t, func() bool { return pings.Load() >= 4 })
	if reports.Load() != 0 || connections.Load() != 1 {
		t.Fatal("legacy Hub compatibility broken", reports.Load(), connections.Load())
	}
}
