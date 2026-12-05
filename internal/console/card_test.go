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

func TestCompactNodeConnectivity(t *testing.T) {
	at := time.Date(2026, 12, 5, 4, 30, 0, 0, time.UTC)
	for _, test := range []struct {
		state model.Readiness
		at    *time.Time
		want  string
	}{
		{model.Ready, nil, "mac 🟢 在线 (2 running)"},
		{model.NotReady, &at, "mac 🔴 离线 (12:30)"},
		{model.NotReady, nil, "mac 🔴 离线 (未连接)"},
	} {
		state := Snapshot{Nodes: []Node{{Name: "mac", State: test.state, StateChangedAt: test.at, ActiveTurns: 2}}}
		data, err := json.Marshal(RenderCard(state, "", ""))
		if err != nil || !strings.Contains(string(data), test.want) || strings.Contains(string(data), "NotReady") {
			t.Fatal(string(data), err)
		}
	}
}

func TestProgressSnapshotReadAndCardSummary(t *testing.T) {
	view, database := setup(t, "")
	at := time.Date(2026, 12, 5, 4, 30, 0, 0, time.UTC).UnixMilli()
	progress := model.ProgressSnapshot{UpdatedAt: at, Title: "Progress", Summary: "Tests passed <at id=owner></at>", State: "ACTIVE", Silent: true}
	raw, _ := json.Marshal(progress)
	if err := database.Write(context.Background(), func(tx *store.Tx) error {
		if _, err := tx.Exec("UPDATE rooms SET kind='task' WHERE room_id='active'"); err != nil {
			return err
		}
		return tx.SetMeta("room_progress:active", string(raw))
	}); err != nil {
		t.Fatal(err)
	}
	state, err := view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, room := range state.Rooms {
		if room.ID == "active" {
			found = room.Progress != nil && *room.Progress == progress
		}
	}
	data, err := json.Marshal(RenderCard(state, "active", ""))
	if !found || err != nil || !strings.Contains(string(data), "最新进展：Tests passed") ||
		!strings.Contains(string(data), "(12:30)") || strings.Contains(string(data), "<at id=owner>") {
		t.Fatal(state.Rooms, string(data), err)
	}
	for index := range state.Rooms {
		state.Rooms[index].Kind = "concierge"
	}
	data, _ = json.Marshal(RenderCard(state, "active", ""))
	if strings.Contains(string(data), "最新进展") {
		t.Fatal("task summary leaked onto global console")
	}
}

func TestConsoleCardRendersEachNodeOnOwnLine(t *testing.T) {
	at := time.Date(2026, 12, 5, 4, 30, 0, 0, time.UTC)
	state := Snapshot{
		Rooms: []Room{{ID: "concierge", Name: "总控台", Kind: "concierge", Status: "active"}},
		Nodes: []Node{
			{Name: "boe-cn", State: model.Ready, ActiveTurns: 2},
			{Name: "mac", State: model.NotReady, StateChangedAt: &at},
		},
	}
	data, err := json.Marshal(RenderCard(state, "concierge", ""))
	if err != nil {
		t.Fatal(err)
	}
	want := `boe-cn 🟢 在线 (2 running)\nmac 🔴 离线 (12:30)`
	if !strings.Contains(string(data), want) {
		t.Fatalf("nodes not rendered on separate lines: %s", string(data))
	}
}

// One invalid projection used to prevent every room from loading on the global console.
func TestCorruptProgressIsIsolatedPerRoom(t *testing.T) {
	for _, raw := range []string{"{", `{"updated_at":"bad"}`, `{"summary":["bad"]}`} {
		t.Run(raw, func(t *testing.T) {
			view, database := setup(t, "")
			if err := database.Write(context.Background(), func(tx *store.Tx) error {
				if err := tx.SetMeta("room_progress:active", raw); err != nil {
					return err
				}
				return tx.SetMeta("room_progress:paused", `{"updated_at":123,"summary":"healthy"}`)
			}); err != nil {
				t.Fatal(err)
			}
			state, err := view.Snapshot(context.Background())
			if err != nil || len(state.Rooms) != 3 {
				t.Fatal("corrupt room blocked the console", state.Rooms, err)
			}
			for _, room := range state.Rooms {
				switch room.ID {
				case "active":
					if room.Progress != nil {
						t.Fatal("partially decoded progress retained", room.Progress)
					}
				case "paused":
					if room.Progress == nil || room.Progress.Summary != "healthy" || room.Progress.UpdatedAt != 123 {
						t.Fatal("healthy projection lost", room.Progress)
					}
				}
			}
		})
	}
}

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
	for _, health := range state.Models24h {
		if health.Model == "" {
			t.Fatal("empty model row", health)
		}
		if health.Runner == "claude" {
			foundDefault++
			if health.Model != "default" || health.Turns != 0 || health.ErrorRate != nil || health.Legacy == nil ||
				health.Legacy.Turns != 2 || health.Legacy.ErrorRate == nil || *health.Legacy.ErrorRate != 0 ||
				!strings.Contains(ModelMetrics(health), "旧turn口径 0.0% (0/2)") {
				t.Fatal("default buckets not coalesced", health)
			}
		}
		if health.Provider == "test-provider" {
			foundEmpty++
			if health.Turns != 0 || ModelMetrics(health) != "待升级 node 探针" {
				t.Fatal("configured model lost", health)
			}
		}
	}
	if foundDefault != 1 || foundEmpty != 1 {
		t.Fatal(foundDefault, foundEmpty)
	}
}

func TestFleetTagsAreQuietAndReadyOnly(t *testing.T) {
	for _, test := range []struct {
		hub, node       string
		ready, draining bool
		want            string
	}{
		{"v2", "v1", true, false, "版本待同步"},
		{"v2", "v1", true, true, "升级排空中"},
		{"v2", "v1", false, true, ""},
		{"dev", "v1", true, false, ""},
		{"v2", "", true, false, ""},
		{"v2", "v2", true, false, ""},
	} {
		state := Snapshot{Hub: HubState{Version: test.hub}, Nodes: []Node{{Name: "mac", Version: test.node, Draining: test.draining, State: model.NotReady}}}
		if test.ready {
			state.Nodes[0].State = model.Ready
		}
		data, _ := json.Marshal(RenderCard(state, "", ""))
		for _, tag := range []string{"版本待同步", "升级排空中"} {
			if strings.Contains(string(data), tag) != (test.want == tag) {
				t.Fatal(test, string(data))
			}
		}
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
	if health.ErrorRate != nil || health.Status != "incomplete" || !strings.Contains(ModelMetrics(health), "缺排队探针") {
		t.Fatal("legacy missing signals represented as zero error rate", health, ModelMetrics(health))
	}
	if got := modelLabel(ModelHealth{Runner: "agy", Model: "gemini-4-neon-high"}); got != "Gemini (gemini-4-neon-high)" {
		t.Fatal("unexpected gemini label", got)
	}
	if got := modelLabel(ModelHealth{Runner: "codex", Provider: "ferry", Model: "ferry-gpt-6-astra-ap"}); got != "Ferry-GPT (gpt-6-astra)" {
		t.Fatal("unexpected ferry label", got)
	}
	if got := modelLabel(ModelHealth{Runner: "codex", Provider: "auto", Model: "gpt-6-astra"}); got != "ModelHub GPT (gpt-6-astra)" {
		t.Fatal("unexpected auto gpt label", got)
	}
	if got := modelLabel(ModelHealth{Runner: "codex", Provider: "model_hub", Model: "gpt-6-astra"}); got != "ModelHub GPT (gpt-6-astra)" {
		t.Fatal("unexpected model_hub label", got)
	}
	if got := modelLabel(ModelHealth{Runner: "claude", Model: "default"}); got != "Claude" {
		t.Fatal("unexpected claude label", got)
	}
	if got := modelLabel(ModelHealth{Runner: "claude", Model: "claude-opus-4-6"}); got != "Claude (claude-opus-4-6)" {
		t.Fatal("unexpected claude explicit model label", got)
	}
	// Fair-share / queue signals count uniformly as error_rate for ALL providers, without max_wait clutter.
	queued := ModelHealth{Provider: "ferry", Model: "ferry-gpt-6-astra-ap", Health: Health{Turns: 10, AffectedTurns: 2, ClassifiedTurns: 10, FairShare: 2, PeakWait: 99}}
	queued.classify()
	if queued.ErrorRate == nil || *queued.ErrorRate != 20 || strings.Contains(ModelMetrics(queued), "max_wait") || !strings.Contains(ModelMetrics(queued), "fair_share 2") {
		t.Fatal("fair_share not counted or max_wait leaked", queued, ModelMetrics(queued))
	}
}

// Slow successes remain 0% errors, and mixed-route waits must not be blamed on ModelHub.
func TestModelSlowWaitHintsAndCodexGroupNote(t *testing.T) {
	for _, test := range []struct {
		peak  float64
		count int64
		shown bool
	}{
		{0, 0, false}, {89, 0, false}, {90, 0, true}, {46, 1, true}, {275, 38, true},
	} {
		health := ModelHealth{Runner: "codex", Provider: "model_hub", Model: "gpt-6-astra", MetricBasis: "request",
			OK: 100, Requests: 100, Health: Health{Turns: 100, PeakWait: test.peak, SlowWaitCount: test.count}}
		health.classify()
		got := ModelMetrics(health)
		if !strings.Contains(got, "0.0%") || strings.Contains(got, "偏慢") != test.shown || *health.ErrorRate != 0 {
			t.Fatal(got, health)
		}
	}
	zero := 0.0
	models := []ModelHealth{
		{Runner: "codex", Provider: "auto", Model: "auto", Health: Health{PeakWait: 275, SlowWaitCount: 38}},
		{Runner: "codex", Provider: "auto", Model: "gpt-6-astra", Health: Health{PeakWait: 100, SlowWaitCount: 2}},
		{Runner: "codex", Provider: "model_hub", Model: "gpt-6-astra", ErrorRate: &zero, Health: Health{Turns: 100}, Requests: 100},
		{Runner: "codex", Provider: "ferry", Model: "gpt-6-astra", ErrorRate: &zero, Health: Health{Turns: 10}, Requests: 10},
	}
	card := RenderCard(Snapshot{Models10m: models}, "", "")
	lines := card["body"].(map[string]any)["elements"].([]any)[2].(map[string]any)["elements"].([]any)[1].(map[string]any)["content"].(string)
	if !strings.Contains(lines, "Codex 慢步：偏慢(峰值 275s · >45s×40)") || strings.Count(lines, "偏慢") != 1 || strings.Contains(lines, "(auto)") {
		t.Fatal("mixed-route waits attributed to a provider or counted twice", lines)
	}
}

func TestAutoRoleLabelUsesObservedProvider(t *testing.T) {
	for _, test := range []struct{ provider, model, want string }{
		{"", "", "ModelHub GPT (gpt-6-astra)"},
		{"model_hub", "gpt-6-astra", "ModelHub GPT (gpt-6-astra)"},
		{"ferry", "ferry-gpt-6-astra-ap", "Ferry-GPT (gpt-6-astra)"},
	} {
		state := Snapshot{Rooms: []Room{{ID: "room", Name: "Task", Status: "active", Roles: []Role{{
			ID: "worker", Enabled: true, Runner: "codex", Provider: "auto", Model: "gpt-6-astra",
			ActiveProvider: test.provider, ActiveModel: test.model, Turns: []Turn{{Phase: "Running"}},
		}}}}}
		encoded, err := json.Marshal(RenderCard(state, "room", "http://console.test"))
		if err != nil || !strings.Contains(string(encoded), test.want) || strings.Contains(string(encoded), "ModelHub/Ferry") {
			t.Fatalf("auto provider label = %s, want %s: %v", encoded, test.want, err)
		}
	}
}

func TestCardGroupsRolesByRealRoomNameAndOmitsVolatileFields(t *testing.T) {
	view, _ := setup(t, "")
	state, err := view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	state.Rooms[0].Name = "总控 <test> *name*"
	state.Rooms[0].Roles = append(state.Rooms[0].Roles, Role{ID: "worker-disabled", Enabled: false, LastOutcome: "Failed"})
	state.Rooms[1].Name = "真实任务群"
	state.Rooms[1].Status = "active"
	state.Rooms[1].Roles = []Role{
		{ID: "worker-active", Node: "boe-cn", Model: "default", Runner: "agy", Enabled: true, Turns: []Turn{{Phase: "Running"}}},
		{ID: "worker-patrol", Node: "boe-cn", Model: "gemini-4-neon-high", Runner: "agy", Enabled: true, ActiveTimers: 1, TimerInterval: 900},
		{ID: "worker-idle", Node: "boe-cn", Model: "default", Runner: "agy", Enabled: true},
	}
	card := RenderCard(state, "active", "http://console.test")
	first, err := json.Marshal(card)
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []string{"collapsible_panel", "down-small-ccm_outlined", "🟢 **真实任务群** · 1 running · 1 定时",
		"worker-active", "worker-patrol · 定时 15m · Gemini (gemini-4-neon-high)", "open_url", "console_refresh"} {
		if !strings.Contains(string(first), required) {
			t.Fatal("missing card field", required)
		}
	}
	for _, forbidden := range []string{"slow", "拥挤", "快模型", "慢", "session-pref", "room-closed", "<test>", "worker-idle", "worker-disabled", "Hub PID", "display_limit", "max_wait", "🟢 active", "🙋 need_input", "⏸️ paused"} {
		if strings.Contains(string(first), forbidden) {
			t.Fatal("unexpected content", forbidden)
		}
	}
	elements := card["body"].(map[string]any)["elements"].([]any)
	groups := elements[1].(map[string]any)["elements"].([]any)
	if len(groups) != 1 || groups[0].(map[string]any)["tag"] != "markdown" ||
		!strings.Contains(groups[0].(map[string]any)["content"].(string), "worker-active") ||
		!strings.Contains(groups[0].(map[string]any)["content"].(string), "总控") {
		t.Fatal("expected flat uniform room list without nested box, keeping concierge visible and omitting idle roles", groups)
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

func TestRetryRunningPrecedesHistoricalFailureAndMixedCounts(t *testing.T) {
	retry := Role{ID: "worker-retry", LastOutcome: "Failed", Turns: []Turn{{Phase: "Running"}}, Enabled: true}
	room := Room{ID: "room", Name: "任务群", Kind: "task", Status: "active", Roles: []Role{retry}}
	if retry.State() != "Running" || room.State() != "active" {
		t.Fatal("retry falsely marked error", retry.State(), room.State())
	}
	for _, test := range []struct {
		errors, running int
		want            string
	}{
		{0, 0, ""}, {2, 0, "2 error"}, {0, 1, "1 running"}, {2, 1, "2 error · 1 running"},
	} {
		room.Roles = nil
		for range test.errors {
			room.Roles = append(room.Roles, Role{ID: "failed", LastOutcome: "Failed", Enabled: true})
		}
		for range test.running {
			room.Roles = append(room.Roles, retry)
		}
		if room.RoleCounts() != test.want {
			t.Fatal(room.RoleCounts(), test.want)
		}
		card, err := json.Marshal(RenderCard(Snapshot{Rooms: []Room{room}}, "room", ""))
		if err != nil {
			t.Fatal(err)
		}
		text := string(card)
		if test.want != "" && !strings.Contains(text, " · "+test.want) {
			t.Fatal("missing room counts", text)
		}
		for _, forbidden := range []string{"P0", "P1", "P2", "P3"} {
			if strings.Contains(text, forbidden) {
				t.Fatal("priority prefix leaked", text)
			}
		}
		if test.running > 0 && strings.Contains(text, "重试中") {
			t.Fatal("normal running role must not show misleading retry tag", text)
		}
	}
}

func TestCardModelBucketAndLoadingActions(t *testing.T) {
	state := Snapshot{Rooms: []Room{{ID: "room", Status: "active"}},
		Models10m: []ModelHealth{{Model: "only-10m"}}, Models24h: []ModelHealth{{Model: "only-24h"}}}
	for _, bucket := range []string{"10m", "24h"} {
		for _, loading := range []bool{false, true} {
			card := RenderCardView(state, "room", "", bucket, loading)
			raw, _ := json.Marshal(card)
			if !strings.Contains(string(raw), "only-"+bucket) {
				t.Fatal("wrong models selected", string(raw))
			}
			elements := card["body"].(map[string]any)["elements"].([]any)
			// Model sub-tabs live inside the Models panel (elements[2]), not the bottom global action bar.
			modelPanel := elements[2].(map[string]any)["elements"].([]any)
			tabs := modelPanel[0].(map[string]any)["columns"].([]any)
			if len(tabs) != 2 {
				t.Fatal("expected 2 model sub-tab buttons", tabs)
			}
			for _, col := range tabs {
				btn := col.(map[string]any)["elements"].([]any)[0].(map[string]any)
				val := btn["behaviors"].([]any)[0].(map[string]any)["value"].(map[string]string)
				if btn["disabled"] != loading {
					t.Fatalf("tab %s disabled=%v want %v", val["bucket"], btn["disabled"], loading)
				}
				wantType := "default"
				if val["bucket"] == bucket {
					wantType = "primary_filled"
				}
				if btn["type"] != wantType {
					t.Fatalf("tab %s type=%v want %s", val["bucket"], btn["type"], wantType)
				}
			}
			actions := elements[len(elements)-1].(map[string]any)["columns"].([]any)[0].(map[string]any)["elements"].([]any)
			if len(actions) != 1 {
				t.Fatal("bottom bar should only contain global refresh action when no consoleURL", actions)
			}
			for _, action := range actions {
				if action.(map[string]any)["disabled"] != loading {
					t.Fatal("action enabled during refresh", action)
				}
			}
			if strings.Contains(string(raw), "⏳ 正在刷新全部状态…") != loading {
				t.Fatal("loading indicator missing")
			}
		}
	}
}

func TestCardRefreshKeepsEveryPanelCollapsed(t *testing.T) {
	state := Snapshot{Rooms: []Room{
		{ID: "concierge", Kind: "concierge", Status: "active"},
		{ID: "error", Kind: "task", Status: "active", Roles: []Role{{ID: "worker-error", Enabled: true, LastOutcome: "Failed"}}},
		{ID: "waiting", Kind: "task", Status: "active", RoomState: "NEED_INPUT"},
		{ID: "running", Kind: "task", Status: "paused", RoomState: "NEED_INPUT",
			Roles: []Role{{ID: "worker-run", Enabled: true, Turns: []Turn{{Phase: "Running"}}}}},
		{ID: "done", Kind: "task", Status: "paused", RoomState: "DONE_PAUSED"},
	}}
	for _, roomID := range []string{"concierge", "running"} {
		for _, bucket := range []string{"10m", "24h"} {
			for _, refreshing := range []bool{false, true} {
				card := RenderCardView(state, roomID, "", bucket, refreshing)
				panels := 0
				var check func(any)
				check = func(value any) {
					switch value := value.(type) {
					case map[string]any:
						if value["tag"] == "collapsible_panel" {
							panels++
							if value["expanded"] != false {
								t.Fatalf("refresh or bucket rendering reopened a collapsed panel: room=%s bucket=%s refreshing=%t panel=%v", roomID, bucket, refreshing, value["header"])
							}
						}
						for _, child := range value {
							check(child)
						}
					case []any:
						for _, child := range value {
							check(child)
						}
					}
				}
				check(card)
				if panels != 3 {
					t.Fatal("expected exactly 3 top-level collapsible panels without nested room boxes", panels)
				}
				elements := card["body"].(map[string]any)["elements"].([]any)
				modelTitle := elements[2].(map[string]any)["header"].(map[string]any)["title"].(map[string]string)["content"]
				wantTitle := "模型 · 最近 10 分钟"
				if bucket == "24h" {
					wantTitle = "模型 · 最近 24h（分钟桶）"
				}
				if modelTitle != wantTitle {
					t.Fatal("collapsed model panel lost its window label", modelTitle)
				}
			}
		}
	}
}
