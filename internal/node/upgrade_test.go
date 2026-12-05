package node

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/broker"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
)

func upgradeFixture(t *testing.T, target string) ([]byte, model.UpgradeRequest) {
	t.Helper()
	data := []byte(fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' '{\"version\":\"%s\",\"os\":\"%s\",\"arch\":\"%s\"}'\n", target, runtime.GOOS, runtime.GOARCH))
	return data, model.UpgradeRequest{OperationID: "op-" + target, Version: target, OS: runtime.GOOS, Arch: runtime.GOARCH,
		Path: target + "/" + runtime.GOOS + "-" + runtime.GOARCH + "/a2a", Size: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
}

func TestUpgradeDownloadResumeAndVerification(t *testing.T) {
	data, request := upgradeFixture(t, "new")
	var resumed atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" || r.URL.Path != "/releases/"+request.Path {
			t.Error("download credentials/path mismatch")
			w.WriteHeader(403)
			return
		}
		resumed.Store(r.Header.Get("Range") == "bytes=17-")
		http.ServeContent(w, r, "a2a", time.Time{}, strings.NewReader(string(data)))
	}))
	defer server.Close()
	for _, test := range []string{"valid", "sha", "preflight", "size", "arch", "path"} {
		t.Run(test, func(t *testing.T) {
			n, err := Open("mac", t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			n.BinDir = t.TempDir()
			n.HubURL = "wss" + strings.TrimPrefix(server.URL, "https") + "/node"
			n.Token = "test-token"
			n.Client, err = HTTPClient(fmt.Sprintf("%x", sha256.Sum256(server.Certificate().Raw)))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(n.BinDir, ".partial-new"), data[:17], 0600); err != nil {
				t.Fatal(err)
			}
			req := request
			switch test {
			case "sha":
				req.SHA256 = strings.Repeat("0", 64)
			case "preflight":
				// Full verified artifact with a false expected build identity.
				req.Version = "wrong"
				req.Path = "wrong/" + req.OS + "-" + req.Arch + "/a2a"
				if err := os.WriteFile(filepath.Join(n.BinDir, ".partial-wrong"), data, 0600); err != nil {
					t.Fatal(err)
				}
			case "size":
				req.Size--
			case "arch":
				req.Arch = "invalid"
			case "path":
				req.Path = "../new/" + req.OS + "-" + req.Arch + "/a2a"
			}
			path, err := n.download(context.Background(), req)
			if test == "valid" {
				if err != nil || !resumed.Load() {
					t.Fatal(path, err, "resume", resumed.Load())
				}
				info, _ := os.Stat(path)
				if info.Mode().Perm() != 0755 {
					t.Fatal(info.Mode())
				}
			} else if err == nil {
				t.Fatal("invalid candidate accepted", test)
			}
			if _, err := os.Lstat(filepath.Join(n.BinDir, "current")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("download changed current", err)
			}
		})
	}
}

func TestDrainSurvivesDisconnectFlushesAndHandsOff(t *testing.T) {
	data, request := upgradeFixture(t, "next")
	transport, _ := broker.New([]model.NodeConfig{{Name: "mac", Token: "secret"}})
	var offline atomic.Bool
	var healthReports, results atomic.Int32
	transport.Handle = func(_ context.Context, _ string, envelope model.Envelope) error {
		if envelope.Type == model.Hello && offline.Load() {
			return errors.New("offline test")
		}
		if envelope.Type == model.HealthReport {
			healthReports.Add(1)
		}
		if envelope.Type == model.TurnResult {
			results.Add(1)
		}
		if envelope.Type == model.UpgradeStatus {
			var report model.UpgradeReport
			if err := json.Unmarshal(envelope.Payload, &report); err != nil {
				return err
			}
			transport.SetUpgrade("mac", report.OperationID, report.Version, report.Phase != "failed", report.Error)
		}
		return nil
	}
	mux := http.NewServeMux()
	mux.Handle("/node", transport)
	mux.HandleFunc("/releases/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "a2a", time.Time{}, strings.NewReader(string(data)))
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	defer transport.Close()
	n, err := Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	n.BinDir = t.TempDir()
	n.ReadyFile = filepath.Join(n.Directory, "ready.json")
	n.HubURL = "ws" + strings.TrimPrefix(server.URL, "http") + "/node"
	n.Token = "secret"
	n.PingEvery = 20 * time.Millisecond
	n.Reconnect = 20 * time.Millisecond
	gate := filepath.Join(t.TempDir(), "finish")
	started := filepath.Join(t.TempDir(), "started")
	n.Runner.Executables = map[string]string{"agy": testScript(t, "echo once >> '"+started+"'\nwhile [ ! -f '"+gate+"' ]; do sleep 0.02; done\nprintf '%s\\n' '{\"event\":\"result\",\"result\":{\"response\":\"done\"}}'")}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	waited := false
	defer func() {
		cancel()
		if !waited {
			<-done
		}
	}()
	eventually(t, func() bool { return transport.Status("mac").State == model.Ready })
	start := model.Start{TurnID: "running", Agent: model.Agent{Node: "mac", Runner: "agy", StepIndex: -1}}
	if err := transport.Start(ctx, start); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { _, err := os.Stat(started); return err == nil })
	if err := transport.SendUpgrade(ctx, "mac", request); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return n.Inventory().Draining && transport.Status("mac").Draining })
	start.TurnID = "queued"
	if err := n.Start(ctx, start); !errors.Is(err, ErrDraining) {
		t.Fatal("drain accepted work", err)
	}
	if err := transport.Start(ctx, start); !errors.Is(err, broker.ErrNotReady) {
		t.Fatal("broker did not fence drain", err)
	}
	offline.Store(true)
	transport.Disconnect("mac")
	eventually(t, func() bool { n.mu.Lock(); defer n.mu.Unlock(); return !n.connected })
	if inv := n.Inventory(); len(inv.RunningTurns) != 1 || !inv.Draining {
		t.Fatal("disconnect cancelled turn/drain", inv)
	}
	n.health.add([]model.RequestMetricSnapshot{{TurnID: "running", Minute: time.Now().Unix() / 60 * 60, OK: 1}}, n.Name, n.RunEpoch)
	if err := os.WriteFile(gate, []byte("go"), 0600); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(n.Inventory().Results) == 1 })
	if n.Inventory().Results[0].Phase != model.Succeeded {
		t.Fatal(n.Inventory())
	}
	if _, err := os.Lstat(filepath.Join(n.BinDir, "current")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("restarted before flush", err)
	}
	offline.Store(false)
	select {
	case err := <-done:
		waited = true
		if !errors.Is(err, ErrUpgradeRestart) {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("upgrade did not hand off")
	}
	if len(n.Inventory().Results) != 0 || healthReports.Load() == 0 {
		t.Fatal("pending results/health lost", results.Load(), healthReports.Load())
	}
	if link, _ := os.Readlink(filepath.Join(n.BinDir, "current")); link != "a2a-next" {
		t.Fatal(link)
	}
	var ready struct {
		PID       int  `json:"pid"`
		Connected bool `json:"connected"`
	}
	raw, _ := os.ReadFile(n.ReadyFile)
	if json.Unmarshal(raw, &ready) != nil || ready.PID != os.Getpid() || ready.Connected {
		t.Fatal(string(raw))
	}
	count, _ := os.ReadFile(started)
	if string(count) != "once\n" {
		t.Fatal("turn restarted", string(count))
	}
}

func TestRollbackLatchSurvivesSuccessfulCandidateStartup(t *testing.T) {
	directory := t.TempDir()
	n, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	_, req := upgradeFixture(t, "candidate")
	if err := n.saveUpgradeLocked(upgradeState{Request: req, Phase: "attempting"}); err != nil {
		t.Fatal(err)
	}
	old := version.Version
	version.Version = req.Version
	defer func() { version.Version = old }()
	candidate, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.Inventory().Draining || candidate.upgrade.Phase != "candidate" {
		t.Fatal(candidate.Inventory())
	}
	version.Version = old
	rolled, err := Open("mac", directory)
	if err != nil {
		t.Fatal(err)
	}
	rolled.BinDir = t.TempDir()
	rolled.beginUpgrade(context.Background(), req)
	if rolled.upgradeBusy || rolled.upgrade.Phase != "failed" || rolled.Inventory().LastUpgradeErr == "" {
		t.Fatal("rollback retry loop", rolled.Inventory())
	}
	reopened, err := Open("mac", directory)
	if err != nil || reopened.upgrade.FailedOperations[req.OperationID] == "" {
		t.Fatal("failure latch not durable", err)
	}
}

func TestLegacyNodeCapabilityAndDuplicateUpgrade(t *testing.T) {
	n, err := Open("mac", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, cap := range n.Inventory().Caps {
		if cap == model.UpgradeV1 {
			t.Fatal("legacy node advertised upgrade")
		}
	}
	_, req := upgradeFixture(t, "new")
	n.beginUpgrade(context.Background(), req)
	if n.upgradeBusy {
		t.Fatal("legacy node began upgrade")
	}
	n.BinDir = t.TempDir()
	n.upgrade = upgradeState{Request: req, Phase: "failed", Error: "test"}
	n.beginUpgrade(context.Background(), req)
	if n.upgradeBusy {
		t.Fatal("failed operation retried")
	}
}
