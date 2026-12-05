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
		status, meta, outcome, want string
	}{
		{"active", "", "", "active"},
		{"paused", "", "", "paused"},
		{"paused", "NEED_INPUT", "", "need_input"},
		{"active", "NEED_INPUT", "", "need_input"},
		{"paused", "DONE_PAUSED", "", "done"},
		{"active", "DONE_PAUSED", "", "done"},
		{"active", "NEED_INPUT", "Failed", "error"},
		{"paused", "DONE_PAUSED", "Failed", "error"},
		{"paused", "PAUSED", "Failed", "error"},
		{"closed", "NEED_INPUT", "Failed", "closed"},
	} {
		room := Room{Status: test.status, RoomState: test.meta, Roles: []Role{{LastOutcome: test.outcome}}}
		if room.State() != test.want {
			t.Fatalf("%+v: got %s", test, room.State())
		}
	}
}

func TestRoomAndRolePriorityBeforeRecency(t *testing.T) {
	rooms := []Room{
		{ID: "paused", Status: "paused", LastActivityAt: 500},
		{ID: "active-old", Status: "active", LastActivityAt: 100},
		{ID: "done", Status: "paused", RoomState: "DONE_PAUSED", LastActivityAt: 600},
		{ID: "active-new", Status: "active", LastActivityAt: 200},
		{ID: "need-input", Status: "paused", RoomState: "NEED_INPUT", LastActivityAt: 50},
		{ID: "error", Status: "paused", LastActivityAt: 1, Roles: []Role{
			{ID: "idle-new", LastActivityAt: 900},
			{ID: "running-old", LastActivityAt: 400, Turns: []Turn{{Phase: "Running"}}},
			{ID: "error-old", LastActivityAt: 1, LastOutcome: "Failed"},
			{ID: "error-new", LastActivityAt: 2, LastOutcome: "Failed"},
			{ID: "running-new", LastActivityAt: 500, Turns: []Turn{{Phase: "Running"}}},
			{ID: "idle-b", LastActivityAt: 800},
			{ID: "idle-a", LastActivityAt: 800},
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
	if !slices.Equal(ids, []string{"error", "need-input", "active-new", "active-old", "done", "paused"}) {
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
	if rooms[0].ID != "paused" || rooms[5].Roles[0].ID != "idle-new" {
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
						room.Roles = []Role{{LastOutcome: "Failed"}}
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
						t.Fatal("active room lost", room)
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
		{"worker-test", model.Running, false, "need_input"},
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
	card, err := json.Marshal(RenderCard(state, "active", "http://console.test"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(card), "另有 1 个已完工/暂停任务，见 Web 控制台") || strings.Contains(string(card), "room-paused ·") {
		t.Fatal("missing elastic footer", string(card))
	}
	local, _ := json.Marshal(RenderCard(state, "paused", "http://console.test"))
	if !strings.Contains(string(local), "room-paused · ⏸️ paused") || strings.Contains(string(local), "另有") {
		t.Fatal("local room hidden by global quota")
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
		room := Room{ID: fmt.Sprintf("task-%02d", index), Name: fmt.Sprintf("真实群名-%02d", index), Status: "active"}
		if index == 0 {
			room.Roles = []Role{{ID: "worker-error", LastOutcome: "Failed"}}
		}
		if index == 1 {
			room.Status, room.RoomState = "paused", "NEED_INPUT"
		}
		state.Rooms = append(state.Rooms, room)
	}
	state.Rooms = append(state.Rooms, Room{ID: "done", Name: "已完成任务", Status: "paused", RoomState: "DONE_PAUSED"})
	card := RenderCard(state, "concierge", "http://console.test")
	groups := card["body"].(map[string]any)["elements"].([]any)[1].(map[string]any)["elements"].([]any)
	if len(groups) != 14 {
		t.Fatal("active groups truncated", len(groups))
	}
	for index, label := range []string{"真实群名-00 · 🚨 error", "真实群名-01 · 🙋 need_input"} {
		group := groups[index].(map[string]any)
		title := group["header"].(map[string]any)["title"].(map[string]string)["content"]
		if !strings.HasPrefix(title, label) || group["expanded"] != true {
			t.Fatal("priority or expansion lost", group)
		}
	}
	if groups[13].(map[string]any)["content"] != "另有 1 个已完工/暂停任务，见 Web 控制台" {
		t.Fatal("wrong omission count")
	}
}
