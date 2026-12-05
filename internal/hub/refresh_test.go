package hub

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func refreshState() console.Snapshot {
	return console.Snapshot{
		Nodes: []console.Node{{Name: "mac", State: model.Ready}},
		Rooms: []console.Room{{ID: "room", Name: "真实群", Status: "active",
			Roles: []console.Role{{ID: "worker", Enabled: true}}}},
		Models: []console.ModelHealth{{Model: "model", Status: "healthy", Health: console.Health{Turns: 100}}},
	}
}

func TestRefreshClassOneDiscreteTransitionsAndExceptions(t *testing.T) {
	changes := map[string]func(*console.Snapshot){
		"node":        func(state *console.Snapshot) { state.Nodes[0].State = model.NotReady },
		"room":        func(state *console.Snapshot) { state.Rooms[0].Status = "paused" },
		"name":        func(state *console.Snapshot) { state.Rooms[0].Name = "新群名" },
		"running":     func(state *console.Snapshot) { state.Rooms[0].Roles[0].Turns = []console.Turn{{Phase: "Running"}} },
		"failed":      func(state *console.Snapshot) { state.FailureRevision++ },
		"model-error": func(state *console.Snapshot) { state.ErrorRevision++ },
		"band-5":      func(state *console.Snapshot) { state.Models[0].Status = "degraded" },
		"band-15":     func(state *console.Snapshot) { state.Models[0].Status = "alert" },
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

func TestRefreshClassTwoCoalescesSuccessAndTimelineForFiveMinutes(t *testing.T) {
	now := time.Now()
	state := refreshState()
	var contract refreshContract
	contract.request(state, now)
	for second := 1; second < 300; second++ {
		state.At = now.Add(time.Duration(second) * time.Second)
		state.Hub.Uptime++
		state.Nodes[0].LastHeartbeat = &state.At
		state.Models[0].Turns++
		rate := 100 / float64(state.Models[0].Turns)
		state.Models[0].ErrorRate = &rate
		state.Events = append(state.Events, console.Event{Kind: "TurnSucceeded", CreatedAt: state.At.Unix()})
		if contract.request(state, state.At) {
			t.Fatal("normal metric change requested PATCH", second)
		}
	}
	if !contract.request(state, now.Add(5*time.Minute)) {
		t.Fatal("five minute window missed")
	}
	if contract.request(state, now.Add(5*time.Minute+time.Second)) {
		t.Fatal("window repeatedly requested")
	}
}
