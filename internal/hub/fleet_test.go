package hub

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/node"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/release"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func fleetRelease(t *testing.T, hub *Hub) release.Manifest {
	t.Helper()
	manifest := release.Manifest{SchemaVersion: 1, Version: "v-next", Commit: "test-commit", BuiltAt: "2026-12-05T00:00:00Z"}
	for _, platform := range []string{"linux-amd64", "darwin-arm64"} {
		system, arch, _ := strings.Cut(platform, "-")
		for _, name := range []string{"a2a", "a2a-guardian"} {
			data := []byte(platform + "/" + name + " test binary")
			path := filepath.Join(hub.Config.ReleasesDir, manifest.Version, platform, name)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, data, 0755); err != nil {
				t.Fatal(err)
			}
			manifest.Artifacts = append(manifest.Artifacts, release.Artifact{OS: system, Arch: arch, Name: name, Path: platform + "/" + name, Size: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))})
		}
	}
	if err := release.WriteManifest(filepath.Join(hub.Config.ReleasesDir, manifest.Version, "manifest.json"), manifest); err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestReleaseServerPinnedTLSAuthRangeAndTraversal(t *testing.T) {
	hub, err := Open(context.Background(), faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	manifest := fleetRelease(t, hub)
	server := httptest.NewTLSServer(http.HandlerFunc(hub.serveRelease))
	defer server.Close()
	client, err := node.HTTPClient(fmt.Sprintf("%x", sha256.Sum256(server.Certificate().Raw)))
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	for _, test := range []struct {
		path, token, rangeHeader string
		status                   int
	}{
		{"/releases/v-next/linux-amd64/a2a", "Bearer test-mac", "", 200},
		{"/releases/v-next/linux-amd64/a2a", "Bearer test-mac", "bytes=5-", 206},
		{"/releases/v-next/manifest.json", "Bearer test-mac", "", 200},
		{"/releases/v-next/linux-amd64/a2a", "", "", 403},
		{"/releases/v-next/linux-amd64/a2a", "Bearer wrong", "", 403},
		{"/releases/v-next/../a2a.db", "Bearer test-mac", "", 404},
		{"/releases/v-next/linux-amd64//a2a", "Bearer test-mac", "", 404},
		{"/releases/%2e%2e/manifest.json", "Bearer test-mac", "", 404},
	} {
		req, _ := http.NewRequest("GET", server.URL+test.path, nil)
		req.Header.Set("Authorization", test.token)
		req.Header.Set("Range", test.rangeHeader)
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != test.status {
			t.Fatal(test, response.StatusCode, string(body))
		}
		if test.status == 206 && int64(len(body)) != manifest.Artifacts[0].Size-5 {
			t.Fatal("range not honored")
		}
	}
	outside := filepath.Join(t.TempDir(), "secret")
	os.WriteFile(outside, []byte("do not serve"), 0600)
	path := filepath.Join(hub.Config.ReleasesDir, "v-next", "linux-amd64", "a2a")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, path); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest("GET", server.URL+"/releases/v-next/linux-amd64/a2a", nil)
	req.Header.Set("Authorization", "Bearer test-mac")
	response, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 404 {
		t.Fatal("symlink escaped release root", response.StatusCode)
	}
}

func fleetPeer(t *testing.T, ctx context.Context, server string, hello model.NodeHello) *websocket.Conn {
	t.Helper()
	conn, response, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server, "http")+"/node?node=mac", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer test-mac"}}})
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	if err := wsjson.Write(ctx, conn, model.Wrap(model.Hello, "", 0, hello)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func nextFleet(t *testing.T, ctx context.Context, conn *websocket.Conn, kind model.MessageType) model.Envelope {
	t.Helper()
	for {
		var envelope model.Envelope
		if err := wsjson.Read(ctx, conn, &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope.Type == kind {
			return envelope
		}
	}
}

func TestFleetIntentReplaysAcrossHubRestartAndLatchesFailures(t *testing.T) {
	config := faultConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	hub, err := Open(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	manifest := fleetRelease(t, hub)
	if _, err := hub.Execute(ctx, Command{Operation: "fleet upgrade", Version: manifest.Version, Nodes: "mac"}); err != nil {
		t.Fatal(err)
	}
	status, err := hub.fleetStatus(ctx)
	if err != nil || status.Converged || status.Nodes[0].State != model.NotReady || status.Nodes[0].ManualBootstrapRequired {
		t.Fatal(status, err)
	}
	op := status.Desired.OperationID
	if err := hub.Close(); err != nil {
		t.Fatal(err)
	}
	hub, err = Open(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- hub.Reconciler.Run(runCtx) }()
	defer func() { stop(); <-done }()
	server := httptest.NewServer(hub.Broker)
	defer server.Close()
	hello := model.NodeHello{Version: "old", OS: "darwin", Arch: "arm64", RunEpoch: "one", Caps: []string{model.UpgradeV1}}
	conn := fleetPeer(t, ctx, server.URL, hello)
	pong := nextFleet(t, ctx, conn, model.Pong)
	if !strings.Contains(string(pong.Payload), model.UpgradeV1) {
		t.Fatal("missing capability echo")
	}
	var request model.UpgradeRequest
	if err := json.Unmarshal(nextFleet(t, ctx, conn, model.UpgradeNode).Payload, &request); err != nil || request.OperationID != op || request.Path != "v-next/darwin-arm64/a2a" {
		t.Fatal(request, err)
	}
	if err := wsjson.Write(ctx, conn, model.Wrap(model.UpgradeStatus, "", 0, model.UpgradeReport{OperationID: op, Version: manifest.Version, Phase: "failed", Error: "preflight failed"})); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		s, _ := hub.fleetStatus(ctx)
		return s.Nodes[0].LastUpgradeErr == "preflight failed" && !s.Nodes[0].Draining
	})
	conn.CloseNow()
	hello.UpgradeOperationID = op
	hello.LastUpgradeErr = "preflight failed"
	conn = fleetPeer(t, ctx, server.URL, hello)
	nextFleet(t, ctx, conn, model.Pong)
	if err := wsjson.Write(ctx, conn, model.Wrap(model.Ping, "", 0, nil)); err != nil {
		t.Fatal(err)
	}
	var envelope model.Envelope
	if err := wsjson.Read(ctx, conn, &envelope); err != nil || envelope.Type != model.Pong {
		t.Fatal("latched failure replayed", envelope, err)
	}
	conn.CloseNow()
	hello.Version = manifest.Version
	hello.LastUpgradeErr = ""
	hello.Draining = false
	conn = fleetPeer(t, ctx, server.URL, hello)
	nextFleet(t, ctx, conn, model.Pong)
	await(t, func() bool {
		s, _ := hub.fleetStatus(ctx)
		return s.Converged && s.Nodes[0].LastUpgradeErr == "" && !s.Nodes[0].Draining
	})
	// A late report from the replaced connection must not re-arm drain after convergence.
	if err := wsjson.Write(ctx, conn, model.Wrap(model.UpgradeStatus, "", 0, model.UpgradeReport{OperationID: op, Version: manifest.Version, Phase: "restarting"})); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Write(ctx, conn, model.Wrap(model.Ping, "", 0, nil)); err != nil {
		t.Fatal(err)
	}
	nextFleet(t, ctx, conn, model.Pong)
	if live := hub.Broker.Status("mac"); live.Draining || live.LastUpgradeErr != "" {
		t.Fatal("stale report restored drain", live)
	}
	value, err := hub.Execute(ctx, Command{Operation: "fleet upgrade", Version: manifest.Version, Nodes: "mac"})
	if err != nil {
		t.Fatal(err)
	}
	converged := value.(FleetStatus).Nodes[0]
	if !converged.Converged || converged.Phase != "converged" || converged.TargetVersion != "" {
		t.Fatal(converged)
	}
	conn.CloseNow()
}

func TestFleetLegacyRemainsOperationalAndValidationIsAtomic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	hub, err := Open(ctx, faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	manifest := fleetRelease(t, hub)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- hub.Reconciler.Run(runCtx) }()
	defer func() { stop(); <-done }()
	server := httptest.NewServer(hub.Broker)
	defer server.Close()
	conn := fleetPeer(t, ctx, server.URL, model.NodeHello{Version: "old", OS: "darwin", Arch: "arm64"})
	if err := wsjson.Write(ctx, conn, model.Wrap(model.Ping, "", 0, nil)); err != nil {
		t.Fatal(err)
	}
	nextFleet(t, ctx, conn, model.Pong)
	value, err := hub.Execute(ctx, Command{Operation: "fleet upgrade", Version: manifest.Version, Hub: true})
	if err != nil {
		t.Fatal(err)
	}
	status := value.(FleetStatus)
	select {
	case <-hub.Reconciler.RestartReady:
	case <-time.After(time.Second):
		t.Fatal("fleet --hub did not request smooth restart")
	}
	if pending, err := hub.Store.Meta(ctx, "pending_restart"); err != nil || pending != "ready" {
		t.Fatal(pending, err)
	}
	if !status.Nodes[0].ManualBootstrapRequired || status.Nodes[0].UpgradeCapable || status.Nodes[0].Draining {
		t.Fatal(status)
	}
	start := model.Start{TurnID: "legacy-work", Agent: model.Agent{Node: "mac"}}
	if err := hub.Broker.Start(ctx, start); err != nil {
		t.Fatal(err)
	}
	nextFleet(t, ctx, conn, model.StartTurn)
	previous := status.Desired.OperationID
	if err := os.WriteFile(filepath.Join(hub.Config.ReleasesDir, manifest.Version, manifest.Artifacts[0].Path), []byte("corrupt"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Execute(ctx, Command{Operation: "fleet upgrade", Version: manifest.Version}); err == nil {
		t.Fatal("corrupt release accepted")
	}
	desired, err := hub.readFleet(ctx)
	if err != nil || desired.OperationID != previous {
		t.Fatal("validation modified intent", desired, err)
	}
	conn.CloseNow()
}
