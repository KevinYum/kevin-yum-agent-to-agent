package hub

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

func refreshState() console.Snapshot {
	return console.Snapshot{
		Nodes: []console.Node{{Name: "mac", State: model.Ready}},
		Rooms: []console.Room{{ID: "room", Name: "真实群", Status: "active",
			Progress: &model.ProgressSnapshot{UpdatedAt: 123, Summary: "progress"},
			Roles:    []console.Role{{ID: "worker", Enabled: true}}}},
		Models10m: []console.ModelHealth{{Model: "model", Status: "healthy", Health: console.Health{Turns: 100}}},
	}
}

func TestWorkflowFingerprintTracksOnlyCardChanges(t *testing.T) {
	wf := model.Workflow{WorkflowID: "flow", UpdatedAt: 123, State: model.WorkflowState{Revision: 1}}
	room := console.Room{ID: "task", Slug: "task", Status: "active", Roles: []console.Role{
		{ID: "worker", Runner: "codex", Provider: "auto", Model: "auto", Enabled: true,
			Turns: []console.Turn{{ID: "turn", Phase: "Running", WorkflowNodeID: "build", StartedAt: 100}}},
		{ID: "coordinator", Runner: "agy", Enabled: true},
	}}
	before := workflowFingerprint(room, wf, false)
	for name, change := range map[string]func(*console.Room, *model.Workflow){
		"workflow": func(_ *console.Room, wf *model.Workflow) { wf.WorkflowID = "next" },
		"update":   func(_ *console.Room, wf *model.Workflow) { wf.UpdatedAt++ },
		"revision": func(_ *console.Room, wf *model.Workflow) { wf.State.Revision++ },
		"pause":    func(room *console.Room, _ *model.Workflow) { room.Status = "paused" },
		"enable":   func(room *console.Room, _ *model.Workflow) { room.Roles[0].Enabled = false },
		"model":    func(room *console.Room, _ *model.Workflow) { room.Roles[0].Model = "new" },
		"turn":     func(room *console.Room, _ *model.Workflow) { room.Roles[0].Turns[0].ID = "next" },
		"phase":    func(room *console.Room, _ *model.Workflow) { room.Roles[0].Turns[0].Phase = "Queued" },
		"node":     func(room *console.Room, _ *model.Workflow) { room.Roles[0].Turns[0].WorkflowNodeID = "review" },
		"started":  func(room *console.Room, _ *model.Workflow) { room.Roles[0].Turns[0].StartedAt++ },
	} {
		t.Run(name, func(t *testing.T) {
			data, _ := json.Marshal(room)
			var changed console.Room
			_ = json.Unmarshal(data, &changed)
			flow := wf
			change(&changed, &flow)
			if workflowFingerprint(changed, flow, false) == before {
				t.Fatal("card change skipped")
			}
		})
	}
	room.Roles[0], room.Roles[1] = room.Roles[1], room.Roles[0]
	room.LastActivityAt++
	room.Roles[0].LastActivityAt++
	if workflowFingerprint(room, wf, false) != before {
		t.Fatal("activity-only reordering triggered redraw")
	}
	if workflowFingerprint(room, wf, true) == before {
		t.Fatal("resurface ignored")
	}
}

// A five-second poll must stop before card construction when its discrete signature is unchanged.
func TestSnapshotsSkipUnchangedWorkflowCards(t *testing.T) {
	hub, err := Open(context.Background(), faultConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wf, err := workflow.New("task", model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "build", Role: "worker"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		if err := tx.PutRoom(model.Room{RoomID: "task", Slug: "task", ChatID: "task-chat", Kind: "task", Status: "active"}); err != nil {
			return err
		}
		return tx.PutWorkflow(wf)
	}); err != nil {
		t.Fatal(err)
	}
	wf, err = hub.Store.Workflow(ctx, "task")
	if err != nil {
		t.Fatal(err)
	}
	room := console.Room{ID: "task", Slug: "task", Kind: "task", Status: "active"}
	hub.consoleView("task").WorkflowSignature = workflowFingerprint(room, wf, false)
	// No card service is needed on an unchanged snapshot.
	hub.Cards = nil
	reads := 0
	hub.consoleRead = func(context.Context) (console.Snapshot, error) {
		reads++
		if reads == 2 {
			cancel()
			return console.Snapshot{}, ctx.Err()
		}
		hub.wakeSnapshots()
		return console.Snapshot{At: time.Now().Add(5 * time.Minute), Rooms: []console.Room{room}}, nil
	}
	if err := hub.snapshots(ctx); err != nil {
		t.Fatal(err)
	}
	if reads != 2 {
		t.Fatal("workflow snapshot did not complete", reads)
	}
}

func TestRefreshClassOneDiscreteTransitionsAndExceptions(t *testing.T) {
	changes := map[string]func(*console.Snapshot){
		"node":        func(state *console.Snapshot) { state.Nodes[0].State = model.NotReady },
		"room":        func(state *console.Snapshot) { state.Rooms[0].Status = "paused" },
		"need-input":  func(state *console.Snapshot) { state.Rooms[0].RoomState = "NEED_INPUT" },
		"done":        func(state *console.Snapshot) { state.Rooms[0].RoomState = "DONE_PAUSED" },
		"role-error":  func(state *console.Snapshot) { state.Rooms[0].Roles[0].LastOutcome = "Failed" },
		"limit":       func(state *console.Snapshot) { state.DisplayLimit = 4 },
		"name":        func(state *console.Snapshot) { state.Rooms[0].Name = "新群名" },
		"running":     func(state *console.Snapshot) { state.Rooms[0].Roles[0].Turns = []console.Turn{{Phase: "Running"}} },
		"failed":      func(state *console.Snapshot) { state.FailureRevision++ },
		"model-error": func(state *console.Snapshot) { state.ErrorRevision++ },
		"progress": func(state *console.Snapshot) {
			state.Rooms[0].Progress.UpdatedAt++
		},
		"progress-same-ms": func(state *console.Snapshot) {
			state.Rooms[0].Progress.Summary = "new progress"
		},
		"band-5":  func(state *console.Snapshot) { state.Models10m[0].Status = "degraded" },
		"band-15": func(state *console.Snapshot) { state.Models10m[0].Status = "alert" },
	}
	now := time.Now()
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			before := refreshState()
			var contract refreshContract
			if !contract.request(before, now) {
				t.Fatal("initial snapshot missing")
			}
			data, _ := json.Marshal(before)
			var after console.Snapshot
			if err := json.Unmarshal(data, &after); err != nil {
				t.Fatal(err)
			}
			change(&after)
			if !contract.request(after, now.Add(time.Second)) {
				t.Fatal("discrete transition not immediate")
			}
			if contract.request(after, now.Add(2*time.Second)) {
				t.Fatal("same transition repeatedly requested")
			}
			if name != "failed" && name != "model-error" && !contract.request(before, now.Add(3*time.Second)) {
				t.Fatal("reverse transition missing")
			}
		})
	}
}

func TestRefreshActivitySortingDoesNotTriggerClassOne(t *testing.T) {
	state := refreshState()
	state.Rooms = append(state.Rooms, console.Room{ID: "other", Status: "active"})
	state.Rooms[0].Roles = append(state.Rooms[0].Roles, console.Role{ID: "worker-new", Enabled: true})
	now := time.Now()
	var contract refreshContract
	contract.request(state, now)
	state.Rooms[1].LastActivityAt = now.UnixMilli()
	state.Rooms[0].Roles[1].LastActivityAt = now.UnixMilli()
	state.Rooms = console.PrioritizeRooms(state.Rooms)
	if state.Rooms[0].ID != "other" || state.Rooms[1].Roles[0].ID != "worker-new" {
		t.Fatal("fixture did not reorder")
	}
	if contract.request(state, now.Add(time.Second)) {
		t.Fatal("activity-only sorting triggered Class 1")
	}
	state.Rooms[1].Roles[0].LastOutcome = "Failed"
	state.Rooms = console.PrioritizeRooms(state.Rooms)
	if !contract.request(state, now.Add(2*time.Second)) {
		t.Fatal("unresolved error did not trigger")
	}
	state.Rooms[0].Roles[0].Turns = []console.Turn{{Phase: "Running"}}
	if !contract.request(state, now.Add(3*time.Second)) {
		t.Fatal("Error masked Running transition")
	}
	state.Rooms[0].Roles[0].LastOutcome = "Succeeded"
	if !contract.request(state, now.Add(4*time.Second)) {
		t.Fatal("recovery did not trigger")
	}
}

func TestRefreshClassTwoCoalescesSuccessAndTimelineForTwoMinutes(t *testing.T) {
	now := time.Now()
	state := refreshState()
	var contract refreshContract
	contract.request(state, now)
	for second := 1; second < 120; second++ {
		state.At = now.Add(time.Duration(second) * time.Second)
		state.Hub.Uptime++
		state.Nodes[0].LastHeartbeat = &state.At
		state.Models10m[0].Turns++
		rate := 100 / float64(state.Models10m[0].Turns)
		state.Models10m[0].ErrorRate = &rate
		state.Events = append(state.Events, console.Event{Kind: "TurnSucceeded", CreatedAt: state.At.Unix()})
		if contract.request(state, state.At) {
			t.Fatal("normal metric change requested PATCH", second)
		}
	}
	if !contract.request(state, now.Add(2*time.Minute)) {
		t.Fatal("two minute window missed")
	}
	if contract.request(state, now.Add(2*time.Minute+time.Second)) {
		t.Fatal("window repeatedly requested")
	}
}

func TestDiscreteHealthUsesTenMinuteWindowOnly(t *testing.T) {
	state := refreshState()
	before := discreteFingerprint(state)
	state.Models24h = []console.ModelHealth{{Model: "old", Status: "alert"}}
	state.Models = state.Models24h
	if discreteFingerprint(state) != before {
		t.Fatal("legacy/daily model status triggered Class 1")
	}
	state.Models10m[0].Status = "alert"
	if discreteFingerprint(state) == before {
		t.Fatal("10m alert ignored")
	}
	var contract refreshContract
	now := time.Now()
	contract.request(state, now)
	state.Models10m[0].Status = "healthy"
	if !contract.request(state, now.Add(time.Minute)) {
		t.Fatal("expired error band not refreshed")
	}
}

func TestConciergeResurfacePolicyGuardrails(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	concierge := console.Room{ID: "c", Kind: "concierge", Status: "active", Roles: []console.Role{{ID: "coordinator", Enabled: true}}}
	task := console.Room{ID: "t", Kind: "task", Status: "active"}
	view := &consoleView{Bucket: "10m"}

	if shouldResurfaceConcierge(concierge, view, now) {
		t.Fatal("resurfaced with zero replies")
	}
	view.LastReplyAt, view.RepliesSinceResurface = now.Add(-10*time.Second), 4
	if shouldResurfaceConcierge(task, view, now) {
		t.Fatal("task room resurfaced")
	}
	busy := concierge
	busy.Roles = []console.Role{{ID: "coordinator", Enabled: true, Turns: []console.Turn{{Phase: "Running"}}}}
	if shouldResurfaceConcierge(busy, view, now) {
		t.Fatal("resurfaced while coordinator busy")
	}
	view.LastReplyAt = now.Add(-2 * time.Second)
	if shouldResurfaceConcierge(concierge, view, now) {
		t.Fatal("resurfaced before quiet debounce")
	}
	view.LastReplyAt = now.Add(-6 * time.Second)
	if !shouldResurfaceConcierge(concierge, view, now) {
		t.Fatal("first resurface blocked after quiet debounce")
	}
	for _, room := range []console.Room{concierge, task} {
		for _, scenario := range []struct {
			name         string
			resurfaceAgo time.Duration
			replyAgo     time.Duration
			replies      int
			want         bool
		}{
			{name: "restart-one-reply", replyAgo: 6 * time.Second, replies: 1},
			{name: "restart-three-replies", replyAgo: 6 * time.Second, replies: 3},
			{name: "restart-four-replies", replyAgo: 6 * time.Second, replies: 4, want: true},
			{name: "no-new-reply", resurfaceAgo: 11 * time.Minute, replyAgo: 12 * time.Minute},
			{name: "one-reply", resurfaceAgo: time.Minute, replyAgo: 6 * time.Second, replies: 1},
			{name: "three-replies", resurfaceAgo: time.Minute, replyAgo: 6 * time.Second, replies: 3},
			{name: "four-replies", resurfaceAgo: time.Minute, replyAgo: 6 * time.Second, replies: 4, want: true},
			{name: "old-two-minute-cooldown", resurfaceAgo: 2*time.Minute + 10*time.Second, replyAgo: 6 * time.Second, replies: 1},
			{name: "before-ten-minutes", resurfaceAgo: 10*time.Minute - time.Nanosecond, replyAgo: 6 * time.Second, replies: 1},
			{name: "ten-minutes", resurfaceAgo: 10 * time.Minute, replyAgo: 6 * time.Second, replies: 1, want: true},
		} {
			t.Run(room.Kind+"/"+scenario.name, func(t *testing.T) {
				view := &consoleView{LastReplyAt: now.Add(-scenario.replyAgo), RepliesSinceResurface: scenario.replies}
				if scenario.resurfaceAgo != 0 {
					view.LastResurfaceAt = now.Add(-scenario.resurfaceAgo)
				}
				policy := shouldResurfaceBottom
				if room.Kind == "concierge" {
					policy = shouldResurfaceConcierge
				}
				if got := policy(room, view, now); got != scenario.want {
					t.Fatalf("resurface=%t; want %t", got, scenario.want)
				}
			})
		}
	}
	if got := formatBriefRole("worker-hardener", "codex", "ferry", "ferry-gpt-6-astra-ap"); got != "- `worker-hardener` · Ferry-GPT (gpt-6-astra)" {
		t.Fatalf("unexpected brief role line: %s", got)
	}
	if got := formatBriefRole("worker-exec", "codex", "model_hub", "gpt-6-astra"); got != "- `worker-exec` · ModelHub GPT (gpt-6-astra)" {
		t.Fatalf("unexpected brief role line: %s", got)
	}
	if got := formatBriefRole("coordinator", "agy", "", "gemini-4-neon-high"); got != "- `coordinator` · Gemini (gemini-4-neon-high)" {
		t.Fatalf("unexpected brief role line: %s", got)
	}
	if got := formatBriefRole("worker-claude", "claude", "", ""); got != "- `worker-claude` · Claude" {
		t.Fatalf("unexpected brief role line: %s", got)
	}
}
