package console

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestRequestMetricsPreferSamplesAndReportNodeCapabilityHonestly(t *testing.T) {
	view, database := setup(t, "")
	ctx := context.Background()
	if err := database.Write(ctx, func(tx *store.Tx) error {
		if err := tx.PutAgent(model.Agent{RoomID: "paused", RoleID: "coordinator", RoleType: "coordinator", Node: "boe-cn",
			Runner: "agy", Model: "empty", Enabled: true}); err != nil {
			return err
		}
		return tx.AddHealth(model.Agent{Node: "mac", Runner: "codex", Provider: "test-provider", Model: "test-model"},
			model.ModelHealthSample{SignalVersion: 1, Error: true}, time.Now())
	}); err != nil {
		t.Fatal(err)
	}
	view.config.States = func() map[string]model.NodeStatus {
		return map[string]model.NodeStatus{
			"mac":    {State: model.Ready},
			"boe-cn": {State: model.Ready, Caps: []string{model.HealthRequestV1}},
		}
	}
	check := func(withRequests bool) {
		t.Helper()
		state, err := view.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, window := range [][]ModelHealth{state.Models10m, state.Models24h} {
			for _, health := range window {
				if health.Model == "empty" && (health.Status != "no_samples" || ModelMetrics(health) != "暂无样本 (0)") {
					t.Fatal("upgraded idle node shown as old", health)
				}
				if health.Provider != "test-provider" {
					continue
				}
				if withRequests {
					if health.Legacy != nil || health.Turns != 4 || health.Requests != 4 || health.Errors != 1 ||
						health.ErrorRate == nil || *health.ErrorRate != 25 || health.HTTP != 1 ||
						!strings.Contains(ModelMetrics(health), "25.0%") || !strings.Contains(ModelMetrics(health), "fair_share 1") {
						t.Fatal("request formula amplified labels or mixed history", health)
					}
				} else if health.Status != "upgrade_required" || health.Requests != 0 || health.ErrorRate != nil ||
					!strings.Contains(ModelMetrics(health), "待升级 node 探针") {
					t.Fatal("old node masqueraded as live probe", health)
				}
			}
		}
		if !withRequests {
			for _, health := range state.Models24h {
				if health.Provider == "test-provider" && !strings.Contains(ModelMetrics(health), "旧turn口径 100.0% (1/1)") {
					t.Fatal("old 24h history not labelled", health)
				}
			}
		}
	}
	check(false)
	s := model.RequestMetricSnapshot{Node: "mac", RunEpoch: "epoch", TurnID: "live", Runner: "codex",
		Provider: "test-provider", Model: "test-model", Minute: time.Now().Unix() / 60 * 60,
		OK: 3, Err: 1, FairShare: 1, Queue: 1, HTTP: 1, Timeout: 1, Quota: 1, Reconnect: 1, Other: 1}
	if err := database.UpsertRequestMetrics(ctx, []model.RequestMetricSnapshot{s}); err != nil {
		t.Fatal(err)
	}
	check(true)
}

// Request aggregation must keep wait measurements without adding them to request errors.
func TestRequestMetricsPreserveSlowWaits(t *testing.T) {
	view, database := setup(t, "")
	ctx := context.Background()
	now := time.Now()
	for _, provider := range []string{"auto", "model_hub"} {
		modelName := "gpt-6-astra"
		if provider == "auto" {
			modelName = "auto"
		}
		if err := database.Write(ctx, func(tx *store.Tx) error {
			return tx.AddHealth(model.Agent{Node: "mac", Runner: "codex", Provider: provider, Model: modelName},
				model.ModelHealthSample{SignalVersion: 1, MaxWait: 275, SlowWaitCount: 38}, now)
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := database.UpsertRequestMetrics(ctx, []model.RequestMetricSnapshot{{Node: "mac", RunEpoch: "epoch", TurnID: "live", Runner: "codex",
		Provider: "model_hub", Model: "gpt-6-astra", Minute: now.Unix() / 60 * 60, OK: 100}}); err != nil {
		t.Fatal(err)
	}
	state, err := view.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, window := range [][]ModelHealth{state.Models10m, state.Models24h} {
		for _, health := range window {
			if health.Runner != "codex" || (health.Provider != "auto" && health.Provider != "model_hub") {
				continue
			}
			if health.PeakWait != 275 || health.SlowWaitCount != 38 {
				t.Fatalf("slow waits lost: %+v", health)
			}
			if health.Provider == "model_hub" && (health.ErrorRate == nil || *health.ErrorRate != 0 || health.Errors != 0 || health.Requests != 100 ||
				!strings.Contains(ModelMetrics(health), "偏慢(峰值 275s · >45s×38)")) {
				t.Fatalf("slow success misrepresented: %+v / %s", health, ModelMetrics(health))
			}
		}
	}
}
