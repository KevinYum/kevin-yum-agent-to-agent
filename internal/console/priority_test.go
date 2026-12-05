package console

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func TestRoomDisplayStatePrecedence(t *testing.T) {
	for _, test := range []struct {
		kind, status, meta, outcome string
		running                     bool
		timers                      int
		want                        string
	}{
		{"concierge", "active", "", "", false, 0, "active"},
		{"task", "active", "", "", true, 0, "active"},
		{"task", "active", "", "", false, 1, "active"},
		{"task", "paused", "NEED_INPUT", "", true, 0, "active"},
		{"task", "paused", "", "", true, 0, "active"},
		{"task", "active", "", "", false, 0, "need_input"},
		{"task", "paused", "", "", false, 0, "paused"},
		{"task", "paused", "NEED_INPUT", "", false, 0, "need_input"},
		{"task", "active", "NEED_INPUT", "", false, 0, "need_input"},
		{"task", "paused", "DONE_PAUSED", "", false, 0, "done"},
		{"task", "active", "DONE_PAUSED", "", false, 0, "done"},
		{"task", "active", "NEED_INPUT", "Failed", false, 0, "error"},
		{"task", "paused", "DONE_PAUSED", "Failed", false, 0, "error"},
		{"task", "paused", "PAUSED", "Failed", false, 0, "error"},
		{"task", "closed", "NEED_INPUT", "Failed", false, 0, "closed"},
	} {
		role := Role{LastOutcome: test.outcome, Enabled: true}
		if test.running {
			role.Turns = []Turn{{Phase: "Running"}}
		}
		room := Room{Kind: test.kind, Status: test.status, RoomState: test.meta, ActiveTimers: test.timers, Roles: []Role{role}}
		if room.State() != test.want {
			t.Fatalf("%+v: got %s", test, room.State())
		}
	}
	// Disabled role with historical failure must not flag room as error.
	disabledErr := Room{Kind: "task", Status: "active", Roles: []Role{{LastOutcome: "Failed", Enabled: false}}}
	if disabledErr.State() != "need_input" {
		t.Fatalf("disabled failed role dragged room to %s", disabledErr.State())
	}
}

func TestRoomAndRolePriorityBeforeRecency(t *testing.T) {
	rooms := []Room{
		{ID: "paused", Status: "paused", LastActivityAt: 500},
		{ID: "waiting-old", Status: "active", LastActivityAt: 100},
		{ID: "active-work", Status: "active", LastActivityAt: 80, Roles: []Role{{ID: "r1", Enabled: true, Turns: []Turn{{Phase: "Running"}}}}},
		{ID: "done", Status: "paused", RoomState: "DONE_PAUSED", LastActivityAt: 600},
		{ID: "waiting-new", Status: "active", LastActivityAt: 200},
		{ID: "need-input", Status: "paused", RoomState: "NEED_INPUT", LastActivityAt: 50},
		{ID: "error", Status: "paused", LastActivityAt: 1, Roles: []Role{
			{ID: "idle-new", Enabled: true, LastActivityAt: 900},
			{ID: "running-old", Enabled: true, LastActivityAt: 400, Turns: []Turn{{Phase: "Running"}}},
			{ID: "error-old", Enabled: true, LastActivityAt: 1, LastOutcome: "Failed"},
			{ID: "error-new", Enabled: true, LastActivityAt: 2, LastOutcome: "Failed"},
			{ID: "running-new", Enabled: true, LastActivityAt: 500, Turns: []Turn{{Phase: "Running"}}},
			{ID: "idle-b", Enabled: true, LastActivityAt: 800},
			{ID: "idle-a", Enabled: true, LastActivityAt: 800},
		}},
	}
	ordered := PrioritizeRooms(rooms)
	var ids []string
	for _, room := range ordered {
		ids = append(ids, room.ID)
		if room.DisplayState != room.State() {
			t.Fatal("missing display state", room)
		}
	}
	if !slices.Equal(ids, []string{"error", "waiting-new", "waiting-old", "need-input", "active-work", "done", "paused"}) {
		t.Fatal("priority must precede recency", ids)
	}
	ids = nil
	for _, role := range ordered[0].Roles {
		ids = append(ids, role.ID)
		if role.DisplayState != role.State() {
			t.Fatal("missing role state", role)
		}
	}
	if !slices.Equal(ids, []string{"error-new", "error-old", "running-new", "running-old", "idle-new", "idle-a", "idle-b"}) {
		t.Fatal(ids)
	}
	if rooms[0].ID != "paused" || rooms[6].Roles[0].ID != "idle-new" {
		t.Fatal("mutated source snapshot")
	}
}

func TestElasticLimitNeverTruncatesHighPriorityRooms(t *testing.T) {
	for _, activeCount := range []int{0, 3, 8, 12} {
		for _, limit := range []int{-1, 0, 2, 8, 16} {
			t.Run(fmt.Sprintf("active-%d-limit-%d", activeCount, limit), func(t *testing.T) {
				rooms := []Room{{ID: "closed", Status: "closed", LastActivityAt: 1000}}
				for index := range activeCount {
					room := Room{ID: fmt.Sprintf("active-%02d", index), Status: "active", LastActivityAt: int64(index)}
					if index%3 == 0 {
						room.Roles = []Role{{LastOutcome: "Failed", Enabled: true}}
					}
					if index%3 == 1 {
						room.Status, room.RoomState = "paused", "NEED_INPUT"
					}
					rooms = append(rooms, room)
				}
				for index := range 10 {
					room := Room{ID: fmt.Sprintf("inactive-%02d", index), Status: "paused", LastActivityAt: int64(index)}
					if index%2 == 0 {
						room.RoomState = "DONE_PAUSED"
					}
					rooms = append(rooms, room)
				}
				visible, hidden := VisibleRooms(rooms, limit)
				effective := limit
				if effective <= 0 {
					effective = DefaultDisplayLimit
				}
				inactive := min(10, max(0, effective-activeCount))
				if len(visible) != activeCount+inactive || hidden != 10-inactive {
					t.Fatal(len(visible), hidden)
				}
				for index, room := range visible {
					if index < activeCount && room.Priority() >= 3 {
						t.Fatal("active/need_input room lost", room)
					}
					if index >= activeCount && room.ID != fmt.Sprintf("inactive-%02d", 9-(index-activeCount)) {
						t.Fatal("inactive recency", room)
					}
				}
			})
		}
	}
}

func TestSnapshotUnresolvedFailurePersistsUntilSameRoleSuccess(t *testing.T) {
	view, database := setup(t, "")
	if err := database.Write(context.Background(), func(transaction *store.Tx) error {
		if _, err := transaction.Exec("DELETE FROM events; DELETE FROM turns"); err != nil {
			return err
		}
		return transaction.SetMeta("room_state:active", "NEED_INPUT")
	}); err != nil {
		t.Fatal(err)
	}
	for index, step := range []struct {
		role  string
		phase model.Phase
		alert bool
		want  string
	}{
		{"worker-test", model.Failed, false, "error"},
		{"worker-test", model.Running, false, "active"},
		{"worker-test", model.Interrupted, false, "error"},
		{"coordinator", model.Succeeded, false, "error"},
		{"worker-test", model.Succeeded, false, "need_input"},
		{"worker-test", model.Interrupted, false, "need_input"},
		{"worker-test", model.Interrupted, true, "error"},
		{"worker-test", model.Succeeded, false, "need_input"},
	} {
		if err := database.Write(context.Background(), func(transaction *store.Tx) error {
			if _, err := transaction.Exec("UPDATE turns SET phase='Interrupted' WHERE phase='Running'"); err != nil {
				return err
			}
			turnID := fmt.Sprint(index)
			if err := transaction.PutTurn(model.Turn{TurnID: turnID, RoomID: "active", RoleID: step.role, Phase: step.phase,
				Trigger: "human", CreatedAt: int64(1000+index) * 1000}); err != nil {
				return err
			}
			if step.alert {
				if _, err := transaction.Exec(`INSERT INTO outbox(outbox_id,room_id,turn_id,kind,feishu_uuid,payload_json,state,attempts,next_retry_at)
VALUES('alert','active',?,'alert','alert','{"tag":"ROLE_ERROR"}','sent',0,0)`, turnID); err != nil {
					return err
				}
			}
			return transaction.AddEvent(model.Event{ID: turnID, RoomID: "active", TurnID: turnID,
				Kind: "Turn" + string(step.phase), Payload: json.RawMessage(`{}`), CreatedAt: int64(1000 + index)})
		}); err != nil {
			t.Fatal(err)
		}
		state, err := view.Snapshot(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if state.Rooms[0].DisplayState != step.want || state.Tasks[0].DisplayState != step.want || state.Rooms[0].LastActivityAt != int64(1000+index)*1000 {
			t.Fatalf("step %d: %+v", index, state.Rooms[0])
		}
		if step.want == "error" && state.Rooms[0].Roles[0].ID != "worker-test" {
			t.Fatal("error role not first")
		}
	}
}

func TestSnapshotOutcomeUsesCompletionOrderAndFullActivityHistory(t *testing.T) {
	view, database := setup(t, "")
	if err := database.Write(context.Background(), func(transaction *store.Tx) error {
		if _, err := transaction.Exec("DELETE FROM turns"); err != nil {
			return err
		}
		for _, turn := range []model.Turn{
			{TurnID: "older", Phase: model.Succeeded, CreatedAt: 1000},
			{TurnID: "newer", Phase: model.Failed, CreatedAt: 2000},
		} {
			turn.RoomID, turn.RoleID, turn.Trigger = "active", "worker-test", "human"
			if err := transaction.PutTurn(turn); err != nil {
				return err
			}
		}
		for _, event := range []model.Event{
			{ID: "failed", TurnID: "newer", Kind: "TurnFailed", CreatedAt: 3},
			{ID: "recovered", TurnID: "older", Kind: "TurnSucceeded", CreatedAt: 3},
		} {
			event.RoomID, event.Payload = "active", json.RawMessage(`{}`)
			if err := transaction.AddEvent(event); err != nil {
				return err
			}
		}
		_, err := transaction.Exec(`INSERT INTO inbox_events(message_id,room_id,sender_open_id,source,target_role,body,state,committed_by_turn_id,created_at)
VALUES('input','active','','human','worker-test','reply','pending','',4500)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	state, err := view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	worker := state.Workers[0]
	if worker.LastOutcome != "Succeeded" || worker.DisplayState != "Idle" || worker.LastActivityAt != 4500 {
		t.Fatal("completion order or inbox activity ignored", worker)
	}
	if len(state.Events) != 50 || state.Events[49].ID == "recovered" {
		t.Fatal("history fixture fits in timeline")
	}
	if err := database.Write(context.Background(), func(transaction *store.Tx) error {
		_, err := transaction.Exec("UPDATE events SET created_at=4 WHERE id='failed'")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	state, err = view.Snapshot(context.Background())
	if err != nil || state.Rooms[0].DisplayState != "error" {
		t.Fatal("terminal time ignored", state, err)
	}
}

func TestCardLimitFooterAndWebRetainsFullSnapshot(t *testing.T) {
	view, _ := setup(t, "")
	view.config.DisplayLimit = 1
	state, err := view.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Rooms) != 3 || len(state.Tasks) != 3 || state.DisplayLimit != 1 {
		t.Fatal("web snapshot truncated", state)
	}
	state.Rooms = append(state.Rooms, Room{ID: "extra-active", Name: "运行中任务", Kind: "task", Status: "active",
		Roles: []Role{{ID: "worker-run", Enabled: true, Turns: []Turn{{Phase: "Running"}}}}})
	card, err := json.Marshal(RenderCard(state, "active", "http://console.test"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(card), "另有 1 个已完工/暂停任务，见 Web 控制台") || strings.Contains(string(card), "room-paused") {
		t.Fatal("missing elastic footer", string(card))
	}
	local, _ := json.Marshal(RenderCard(state, "paused", "http://console.test"))
	if !strings.Contains(string(local), "**room-paused** · ⏸️ paused") || strings.Contains(string(local), "另有") {
		t.Fatal("local room hidden by global quota", string(local))
	}
	view.config.DisplayLimit = 0
	defaultView := New(view.config)
	if defaultView.config.DisplayLimit != 8 {
		t.Fatal("default limit changed")
	}
}

func TestCardRendersEveryActiveRoomBeyondDefaultQuota(t *testing.T) {
	state := Snapshot{Rooms: []Room{{ID: "concierge", Name: "总控", Kind: "concierge", Status: "active"}}}
	for index := range 12 {
		room := Room{ID: fmt.Sprintf("task-%02d", index), Name: fmt.Sprintf("真实群名-%02d", index), Kind: "task", Status: "active"}
		if index == 0 {
			room.Roles = []Role{{ID: "worker-error", LastOutcome: "Failed", Enabled: true}}
		}
		if index == 1 {
			room.Status, room.RoomState = "paused", "NEED_INPUT"
		}
		if index == 2 {
			room.Roles = []Role{{ID: "worker-run", Enabled: true, Turns: []Turn{{Phase: "Running"}}}}
		}
		state.Rooms = append(state.Rooms, room)
	}
	state.Rooms = append(state.Rooms, Room{ID: "done", Name: "已完成任务", Kind: "task", Status: "paused", RoomState: "DONE_PAUSED"})
	card := RenderCard(state, "concierge", "http://console.test")
	groups := card["body"].(map[string]any)["elements"].([]any)[1].(map[string]any)["elements"].([]any)
	// 12 task rooms (concierge itself omitted since it has no active worker) + 1 omitted footer = 13.
	if len(groups) != 13 {
		t.Fatal("active/idle groups truncated", len(groups))
	}
	errGroup := groups[0].(map[string]any)
	if errGroup["tag"] != "collapsible_panel" || errGroup["expanded"] != false ||
		!strings.HasPrefix(errGroup["header"].(map[string]any)["title"].(map[string]string)["content"], "真实群名-00 · 🚨 error · 1 error") {
		t.Fatal("error room panel wrong", errGroup)
	}
	// Need-input rooms (both explicit NEED_INPUT and idle-waiting task rooms) precede active running room.
	if groups[1].(map[string]any)["tag"] != "markdown" || !strings.Contains(groups[1].(map[string]any)["content"].(string), "🙋 need_input") {
		t.Fatal("need_input compact line wrong", groups[1])
	}
	// Active running room (index 2 in fixture) comes after all need_input rooms (1 error + 10 need_input = index 11).
	runGroup := groups[11].(map[string]any)
	if runGroup["tag"] != "collapsible_panel" || runGroup["expanded"] != false ||
		!strings.HasPrefix(runGroup["header"].(map[string]any)["title"].(map[string]string)["content"], "真实群名-02 · 🟢 active · 1 running") {
		t.Fatal("active running panel wrong", runGroup)
	}
	if groups[12].(map[string]any)["content"] != "另有 1 个已完工/暂停任务，见 Web 控制台" {
		t.Fatal("wrong omission count")
	}
}

func TestCollapsedRoomHeaderSummarizesPriorityWithoutCountingHiddenConcierge(t *testing.T) {
	concierge := Room{ID: "concierge", Kind: "concierge", Status: "active"}
	for _, test := range []struct {
		name  string
		rooms []Room
		want  string
	}{
		{"empty", nil, "任务房间 · 0 活跃"},
		{"inactive", []Room{
			{ID: "paused", Status: "paused"},
			{ID: "done", Status: "paused", RoomState: "DONE_PAUSED"},
			{ID: "closed", Status: "closed", Roles: []Role{{Enabled: true, LastOutcome: "Failed"}}},
		}, "任务房间 · 0 活跃"},
		{"mixed", []Room{
			{ID: "waiting", Kind: "task", Status: "active"},
			{ID: "active", Kind: "task", Status: "paused", RoomState: "NEED_INPUT",
				Roles: []Role{{Enabled: true, Turns: []Turn{{Phase: "Running"}}}}},
			{ID: "paused", Status: "paused"},
		}, "任务房间 · 1 need_input · 1 active"},
		{"error", []Room{
			{ID: "error", Status: "active", Roles: []Role{{Enabled: true, LastOutcome: "Failed"}}},
			{ID: "waiting", Status: "active", RoomState: "NEED_INPUT"},
			{ID: "active", Status: "active", ActiveTimers: 1},
		}, "任务房间 · 1 error · 1 need_input · 1 active"},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := Snapshot{DisplayLimit: 1, Rooms: append([]Room{concierge}, test.rooms...)}
			card := RenderCard(state, "concierge", "")
			roomPanel := card["body"].(map[string]any)["elements"].([]any)[1].(map[string]any)
			title := roomPanel["header"].(map[string]any)["title"].(map[string]string)["content"]
			if title != test.want || roomPanel["expanded"] != false {
				t.Fatal("collapsed header must expose the full prioritized task summary", title, test.want, roomPanel["expanded"])
			}
		})
	}
}
