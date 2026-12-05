package broker

import (
	"context"
	"encoding/json"
	"errors"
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

func TestAuthLeaseAndResultCommitACK(t *testing.T) {
	transport, err := New([]model.NodeConfig{{Name: "mac", Token: "mac-secret"}, {Name: "boe-cn", Token: "boe-secret"}})
	if err != nil {
		t.Fatal(err)
	}
	transport.Timeout = 250 * time.Millisecond
	var commits atomic.Int32
	transport.Handle = func(_ context.Context, _ string, envelope model.Envelope) error {
		if envelope.Type == model.TurnResult {
			commits.Add(1)
		}
		return nil
	}
	server := httptest.NewServer(transport)
	defer server.Close()
	defer transport.Close()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "?node=mac"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, token := range []string{"", "boe-secret"} {
		connection, response, err := websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}}})
		if err == nil {
			connection.CloseNow()
			t.Fatal("unauthorized connection")
		}
		if response == nil || response.StatusCode != http.StatusUnauthorized {
			t.Fatal(response, err)
		}
		response.Body.Close()
	}
	connection, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer mac-secret"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer connection.CloseNow()
	if err := wsjson.Write(ctx, connection, model.Wrap(model.Hello, "", 0, model.NodeHello{})); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Write(ctx, connection, model.Wrap(model.Ping, "", 0, nil)); err != nil {
		t.Fatal(err)
	}
	var received model.Envelope
	if err := wsjson.Read(ctx, connection, &received); err != nil || received.Type != model.Pong {
		t.Fatal(received, err)
	}
	status := transport.Status("mac")
	if status.State != model.Ready || time.Since(status.LastLeaseMono) > time.Second || status.StateChangedAt.IsZero() {
		t.Fatal(status)
	}
	if err := wsjson.Write(ctx, connection, model.Wrap(model.TurnResult, "turn", 2, model.Result{TurnID: "turn", SessionEpoch: 2})); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Read(ctx, connection, &received); err != nil || received.Type != model.ResultAck || commits.Load() != 1 {
		t.Fatal(received, err)
	}
	heartbeat := transport.Status("mac")
	if heartbeat.StateChangedAt != status.StateChangedAt || !heartbeat.LastLeaseMono.After(status.LastLeaseMono) {
		t.Fatal("lease refresh changed state timestamp", heartbeat)
	}
	time.Sleep(350 * time.Millisecond)
	expired := transport.Status("mac")
	if expired.State != model.NotReady || !expired.StateChangedAt.After(status.StateChangedAt) {
		t.Fatal("lease did not expire")
	}
	if again := transport.Status("mac"); again.StateChangedAt != expired.StateChangedAt {
		t.Fatal("unchanged NotReady advanced timestamp")
	}
	if err := transport.Cancel(ctx, "mac", "turn", 2); err == nil {
		t.Fatal("sent to expired node")
	}
}

func TestHealthCapabilityIdentityAndCommitAck(t *testing.T) {
	for _, test := range []struct {
		name, node, epoch string
		failCommit        bool
	}{
		{"valid", "mac", "epoch", false},
		{"other-node", "boe-cn", "epoch", false},
		{"other-epoch", "mac", "old-epoch", false},
		{"failed-commit", "mac", "epoch", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport, _ := New([]model.NodeConfig{{Name: "mac", Token: "secret"}})
			var committed atomic.Int32
			transport.Handle = func(_ context.Context, _ string, envelope model.Envelope) error {
				if envelope.Type == model.HealthReport {
					if test.failCommit {
						return errors.New("disk full")
					}
					committed.Add(1)
				}
				return nil
			}
			server := httptest.NewServer(transport)
			defer server.Close()
			defer transport.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			connection, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"?node=mac", &websocket.DialOptions{
				HTTPHeader: http.Header{"Authorization": []string{"Bearer secret"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer connection.CloseNow()
			hello := model.NodeHello{RunEpoch: "epoch", Caps: []string{model.HealthRequestV1, "future_cap"}}
			if err := wsjson.Write(ctx, connection, model.Wrap(model.Hello, "", 0, hello)); err != nil {
				t.Fatal(err)
			}
			var response model.Envelope
			if err := wsjson.Read(ctx, connection, &response); err != nil || response.Type != model.Pong {
				t.Fatal(response, err)
			}
			status := transport.Status("mac")
			if status.RunEpoch != "epoch" || len(status.Caps) != 2 {
				t.Fatal(status)
			}
			status.Caps[0] = "mutated"
			if transport.Status("mac").Caps[0] != model.HealthRequestV1 {
				t.Fatal("caller can mutate broker capabilities")
			}
			report := model.Wrap(model.HealthReport, "", 0, []model.RequestMetricSnapshot{{Node: test.node, RunEpoch: test.epoch}})
			if err := wsjson.Write(ctx, connection, report); err != nil {
				t.Fatal(err)
			}
			err = wsjson.Read(ctx, connection, &response)
			if test.name != "valid" {
				if err == nil || committed.Load() != 0 {
					t.Fatal("invalid report committed or acknowledged", response, err)
				}
				return
			}
			var ack string
			if err != nil || response.Type != model.HealthAck || json.Unmarshal(response.Payload, &ack) != nil || ack != report.ID || committed.Load() != 1 {
				t.Fatal(response, err)
			}
		})
	}
}

func TestNoACKOnFailedCommitAndDistinctTokens(t *testing.T) {
	if _, err := New([]model.NodeConfig{{Name: "mac", Token: "same"}, {Name: "boe-cn", Token: "same"}}); err == nil {
		t.Fatal("shared token accepted")
	}
	transport, _ := New([]model.NodeConfig{{Name: "mac", Token: "secret"}})
	transport.Handle = func(_ context.Context, _ string, envelope model.Envelope) error {
		if envelope.Type == model.TurnResult {
			return errors.New("disk full")
		}
		return nil
	}
	server := httptest.NewServer(transport)
	defer server.Close()
	defer transport.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	connection, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"?node=mac", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer secret"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer connection.CloseNow()
	for _, envelope := range []model.Envelope{model.Wrap(model.Hello, "", 0, model.NodeHello{}), model.Wrap(model.TurnResult, "turn", 0, nil)} {
		if err := wsjson.Write(ctx, connection, envelope); err != nil {
			t.Fatal(err)
		}
	}
	var envelope model.Envelope
	if err := wsjson.Read(ctx, connection, &envelope); err == nil {
		t.Fatal("ACK despite failed commit", envelope)
	}
}
