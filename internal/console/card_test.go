package console

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestDefaultModelAndConfiguredZeroSamplesDoNotDisappear(t *testing.T) {
	view, database := setup(t, "")
	err := database.Write(context.Background(), func(transaction *store.Tx) error {
		if err := transaction.PutAgent(model.Agent{RoomID: "paused", RoleID: "coordinator", RoleType: "coordinator",
			Node: "mac", Runner: "claude", Enabled: true}); err != nil {
			return err
		}
		if err := transaction.SetMeta("chat_name:active", "真实任务群名"); err != nil {
			return err
		}
		for _, name := range []string{"", "default"} {
			if _, err := transaction.Exec(`INSERT INTO model_health
(hour,node,runner,model,turns,errors,interrupted,fair_share,queue,reconnect,http,timeout,max_wait,slow_wait_count)
VALUES(?,'mac','claude',?,1,0,0,0,0,0,0,0,0,0)`, time.Now().Unix()/3600*3600, name); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	state, err := view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state.Rooms[0].Name != "真实任务群名" || state.Tasks[0].Name != "真实任务群名" || state.Workers[0].TaskName != "真实任务群名" ||
		state.Rooms[1].Name != "room-paused" {
		t.Fatal("cached name or slug fallback missing", state.Rooms)
	}
	foundDefault, foundEmpty := 0, 0
	for _, health := range state.Models {
		if health.Model == "" {
			t.Fatal("empty model row", health)
		}
		if health.Runner == "claude" {
			foundDefault++
			if health.Model != "default" || health.Turns != 2 || health.ErrorRate == nil || *health.ErrorRate != 0 {
				t.Fatal("default buckets not coalesced", health)
			}
		}
		if health.Provider == "test-provider" {
			foundEmpty++
			if health.Turns != 0 || !strings.Contains(ModelMetrics(health), "0 turns (暂无样本)") {
				t.Fatal("configured model lost", health)
			}
		}
	}
	if foundDefault != 1 || foundEmpty != 1 {
		t.Fatal(foundDefault, foundEmpty)
	}
}

func TestErrorRateBandsAndIncompleteModelHubCoverage(t *testing.T) {
	for _, test := range []struct {
		errors int64
		status string
	}{{0, "healthy"}, {4, "healthy"}, {5, "degraded"}, {15, "degraded"}, {16, "alert"}} {
		for _, provider := range []string{"ferry", "model_hub"} {
			health := ModelHealth{Provider: provider, Health: Health{Turns: 100, Errors: test.errors, AffectedTurns: test.errors,
				ClassifiedTurns: 100, PeakWait: 500, SlowWaitCount: 100}}
			health.classify()
			if health.Status != test.status || health.ErrorRate == nil || *health.ErrorRate != float64(test.errors) {
				t.Fatal("wait time changed error rate", health)
			}
		}
	}
	health := ModelHealth{Provider: "model_hub", Health: Health{Turns: 20, ClassifiedTurns: 10}}
	health.classify()
	if health.ErrorRate != nil || health.Status != "incomplete" || !strings.Contains(ModelMetrics(health), "采集口径不足") ||
		!strings.Contains(ModelMetrics(health), "err/turns N/A/20") {
		t.Fatal("legacy missing signals represented as zero error rate", health)
	}
}

func TestCardGroupsRolesByRealRoomNameAndOmitsVolatileFields(t *testing.T) {
	view, _ := setup(t, "")
	state, err := view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	state.Rooms[0].Name = "总控 <test> *name*"
	state.Rooms[1].Name = "真实任务群"
	state.Rooms[1].Roles = []Role{{ID: "worker-other", Node: "boe-cn", Model: "default", Runner: "agy", Enabled: true}}
	card := RenderCard(state, "active", "http://console.test")
	first, err := json.Marshal(card)
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []string{"collapsible_panel", "总控", "真实任务群 · P3 ⏸️ paused · 0 running",
		"worker-other", "coordinator", "error_rate", "open_url", "console_refresh"} {
		if !strings.Contains(string(first), required) {
			t.Fatal("missing card field", required)
		}
	}
	for _, forbidden := range []string{"slow", "拥挤", "快模型", "慢", "session-pref", "room-closed", "<test>"} {
		if strings.Contains(string(first), forbidden) {
			t.Fatal("unexpected content", forbidden)
		}
	}
	elements := card["body"].(map[string]any)["elements"].([]any)
	groups := elements[1].(map[string]any)["elements"].([]any)
	if len(groups) != 2 || !strings.Contains(groups[0].(map[string]any)["elements"].([]any)[0].(map[string]any)["content"].(string), "coordinator") ||
		strings.Contains(groups[1].(map[string]any)["elements"].([]any)[0].(map[string]any)["content"].(string), "coordinator") {
		t.Fatal("roles escaped their room grouping")
	}
	state.At = state.At.Add(time.Hour)
	state.Hub.Uptime += 3600
	heartbeat := time.Now().Add(time.Minute)
	state.Nodes[1].LastHeartbeat = &heartbeat
	second, _ := json.Marshal(RenderCard(state, "active", "http://console.test"))
	if string(first) != string(second) {
		t.Fatal("volatile heartbeat/time leaked into business content")
	}
	if len(first) >= 20000 {
		t.Fatal("sample card exceeds limit", len(first))
	}
}
