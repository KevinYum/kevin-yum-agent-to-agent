package node

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/gptrouter"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestNodeRouterEndToEndAndRuntimeSecrecy(t *testing.T) {
	var calls atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if calls.Add(1) == 1 {
			writer.WriteHeader(503)
			return
		}
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: {\"type\":\"response.completed\"}\n\n")
	}))
	defer primary.Close()
	fallback := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(writer, "data: {\"type\":\"response.completed\"}\n\n")
	}))
	defer fallback.Close()
	directory := t.TempDir()
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, []byte(fmt.Sprintf(`
[model_providers.model_hub]
base_url = %q
http_headers = { Authorization = "Bearer fixture-primary" }
[model_providers.ferry]
base_url = %q
http_headers = { Authorization = "Bearer fixture-fallback" }
`, primary.URL, fallback.URL)), 0600); err != nil {
		t.Fatal(err)
	}
	executor, err := Open("boe-cn", directory)
	if err != nil {
		t.Fatal(err)
	}
	defer executor.Shutdown()
	executor.CodexConfigPath = config
	executor.Runner.Executables = map[string]string{"codex": testScript(t, `
python3 - "$@" <<'PY'
import json, os, subprocess, sys, urllib.request
base = next(json.loads(arg.split("=", 1)[1]) for arg in sys.argv if arg.startswith("model_providers.a2a_gpt.base_url="))
child = '''
import os, sys, urllib.request
request = urllib.request.Request(sys.argv[1]+"/responses", data=b'{"model":"original","store":false,"previous_response_id":null}', headers={"Authorization":"Bearer "+os.environ["A2A_GPT_ROUTER_KEY"]})
with urllib.request.urlopen(request, timeout=5) as response:
    assert b"response.completed" in response.read()
'''
for index in range(3):
    subprocess.run([sys.executable, "-c", child, base], check=True)
print('{"type":"item.completed","item":{"id":"one","type":"agent_message","text":"done"}}')
print('{"type":"turn.completed"}')
PY
`)}
	start := model.Start{TurnID: "exact-turn", Agent: model.Agent{Node: "boe-cn", Runner: "codex", Provider: "auto"}}
	if err := executor.Start(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
	if result := executor.Inventory().Results[0]; result.Phase != model.Succeeded {
		t.Fatal(result)
	}
	snapshots := executor.health.pending(time.Now(), false)
	var primaryOK, primaryErr, ferryOK int64
	for _, snapshot := range snapshots {
		if snapshot.TurnID != start.TurnID || snapshot.Node != executor.Name || snapshot.RunEpoch != executor.RunEpoch {
			t.Fatal(snapshot)
		}
		switch snapshot.Provider {
		case "model_hub":
			primaryOK += snapshot.OK
			primaryErr += snapshot.Err
			if snapshot.Model != "gpt-6-astra" || snapshot.HTTP != 1 {
				t.Fatal(snapshot)
			}
		case "ferry":
			ferryOK += snapshot.OK
			if snapshot.Model != "ferry-gpt-6-astra-ap" {
				t.Fatal(snapshot)
			}
		default:
			t.Fatal("estimated provider in exact metrics", snapshot)
		}
	}
	if primaryOK != 0 || primaryErr != 1 || ferryOK != 3 {
		t.Fatal("expected sticky ferry during turn failover cooldown", snapshots)
	}
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "metrics.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	for range 2 {
		if err := database.UpsertRequestMetrics(context.Background(), snapshots); err != nil {
			t.Fatal(err)
		}
	}
	var storedOK, storedErr int64
	if err := database.ReadDB.QueryRow("SELECT SUM(ok),SUM(err) FROM model_request_metrics_1m").Scan(&storedOK, &storedErr); err != nil ||
		storedOK != 3 || storedErr != 1 {
		t.Fatal("exact metrics lost or duplicated in SQLite", storedOK, storedErr, err)
	}
	status, enabled := executor.RouterStatus()
	if !enabled || status.TotalPrimary != 1 || status.TotalFailover != 1 {
		t.Fatal(status, enabled)
	}
	secret := executor.router.Token()
	if err := filepath.WalkDir(directory, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if strings.Contains(string(data), secret) || strings.Contains(string(data), executor.router.BaseURL(start.TurnID)) {
			t.Error("runtime router credential or endpoint persisted")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	executor.Shutdown()
	if _, enabled := executor.RouterStatus(); enabled {
		t.Fatal("router survived shutdown")
	}
}

func TestNodeRouterMissingConfigAndExplicitProvider(t *testing.T) {
	for _, provider := range []string{"auto", "", "ferry", "model_hub"} {
		t.Run(provider, func(t *testing.T) {
			executor, err := Open("mac", t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer executor.Shutdown()
			executor.CodexConfigPath = filepath.Join(t.TempDir(), "missing-config")
			executor.Runner.Executables = map[string]string{"codex": testScript(t, `printf '%s\n' '{"type":"turn.completed"}'`)}
			if err := executor.Start(context.Background(), model.Start{TurnID: "turn",
				Agent: model.Agent{Node: "mac", Runner: "codex", Provider: provider}}); err != nil {
				t.Fatal(err)
			}
			eventually(t, func() bool { return len(executor.Inventory().Results) == 1 })
			if result := executor.Inventory().Results[0]; result.Phase != model.Succeeded {
				t.Fatal(result)
			}
			if _, enabled := executor.RouterStatus(); enabled || (provider != "" && provider != "auto" && executor.routerChecked) {
				t.Fatal("explicit provider started router or missing config failed open")
			}
		})
	}
}

func TestRouterMetricCumulativeBucketsAndReplay(t *testing.T) {
	executor := &Node{Name: "boe-cn", RunEpoch: "epoch", notify: make(chan struct{}, 1)}
	now := time.Now()
	var workers sync.WaitGroup
	for range 100 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			executor.routerMetric("turn", "model_hub", "gpt-6-astra", true, gptrouter.MetricTags{}, now)
		}()
	}
	workers.Wait()
	initial := executor.health.pending(now, false)
	if len(initial) != 1 || initial[0].OK != 100 {
		t.Fatal(initial)
	}
	executor.routerMetric("turn", "model_hub", "gpt-6-astra", false, gptrouter.MetricTags{Queue: true}, now)
	executor.health.ack(initial)
	updated := executor.health.pending(now, false)
	if len(updated) != 1 || updated[0].OK != 100 || updated[0].Err != 1 || updated[0].Queue != 1 {
		t.Fatal(updated)
	}
	executor.health.ack(updated)
	if len(executor.health.pending(now, false)) != 0 || len(executor.health.pending(now, true)) != 1 {
		t.Fatal("ACK/replay failed")
	}
	executor.routerMetric("cancelled", "ferry", "fallback", false, gptrouter.MetricTags{Cancelled: true}, now)
	if len(executor.health.pending(now, true)) != 1 {
		t.Fatal("cancellation counted as model error")
	}
}
