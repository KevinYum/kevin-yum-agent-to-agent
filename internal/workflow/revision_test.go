package workflow

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func copySpec(spec model.WorkflowSpec) model.WorkflowSpec {
	data, _ := json.Marshal(spec)
	var copy model.WorkflowSpec
	_ = json.Unmarshal(data, &copy)
	return copy
}

func TestRevisionFrozenDefinitions(t *testing.T) {
	changes := map[string]func(*model.WorkflowNode){
		"id":       func(n *model.WorkflowNode) { n.ID = "replacement" },
		"title":    func(n *model.WorkflowNode) { n.Title = "new" },
		"role":     func(n *model.WorkflowNode) { n.Role = "worker-2" },
		"parents":  func(n *model.WorkflowNode) { n.DependsOn = append(n.DependsOn, "other") },
		"retry_to": func(n *model.WorkflowNode) { n.RetryTo = []string{"root"} },
		"bounces":  func(n *model.WorkflowNode) { n.MaxBounces++ },
		"retries":  func(n *model.WorkflowNode) { n.MaxRetries++ },
		"notify":   func(n *model.WorkflowNode) { n.Notify = model.NotifyMilestone },
		"gate":     func(n *model.WorkflowNode) { n.HumanGate = true },
		"prompt":   func(n *model.WorkflowNode) { n.Prompt = "new" },
	}
	for _, status := range []model.WorkflowNodeStatus{model.NodeDone, model.NodeRunning, model.NodeFailed, model.NodeSkipped, model.NodeWaitingGate, model.NodePending} {
		for field, change := range changes {
			t.Run(string(status)+"/"+field, func(t *testing.T) {
				wf, err := New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{
					{ID: "root", Role: "worker"}, {ID: "other", Role: "worker"},
					{ID: "frozen", Role: "worker", DependsOn: []string{"root"}},
				}})
				if err != nil {
					t.Fatal(err)
				}
				wf.State.Nodes["frozen"].Status = status
				if status == model.NodePending {
					wf.State.Nodes["frozen"].ActiveTurnID = "live"
				}
				spec := copySpec(wf.Spec)
				if _, err := ValidateRevision(wf, &spec, ""); err != nil {
					t.Fatal("unchanged frozen node rejected", err)
				}
				change(&spec.Nodes[2])
				if _, err := ValidateRevision(wf, &spec, ""); err == nil || !strings.Contains(err.Error(), "unchanged") {
					t.Fatal("frozen definition accepted", field, err)
				}
				spec.Nodes = spec.Nodes[:2]
				if _, err := ValidateRevision(wf, &spec, ""); err == nil {
					t.Fatal("frozen node removed")
				}
			})
		}
	}
}

func TestRevisionMutableFrontierAndHolds(t *testing.T) {
	wf, err := New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{
		{ID: "gate", Role: "coordinator", HumanGate: true},
		{ID: "edit", Role: "worker", DependsOn: []string{"gate"}},
		{ID: "down", Role: "worker", DependsOn: []string{"edit"}},
		{ID: "remove", Role: "worker"},
		{ID: "lane", Role: "worker"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	wf.State.Nodes["gate"].Status = model.NodeWaitingGate
	spec := copySpec(wf.Spec)
	spec.Nodes[1].Prompt = "changed"
	spec.Nodes = append(spec.Nodes[:3], spec.Nodes[4], model.WorkflowNode{ID: "new", Role: "worker"})
	got, err := ValidateRevision(wf, &spec, "gate")
	if err != nil || !reflect.DeepEqual(got, RevisionChanges{
		Added: []string{"new"}, Edited: []string{"edit"}, Removed: []string{"remove"}, HeldNodes: []string{"edit", "down", "remove"},
	}) {
		t.Fatal(got, err)
	}
	spec.Nodes[2].DependsOn = []string{"new"}
	got, err = ValidateRevision(wf, &spec, "gate")
	if err != nil || !reflect.DeepEqual(got.Edited, []string{"edit", "down"}) {
		t.Fatal("pending rewire rejected", got, err)
	}
	if _, err := ValidateRevision(wf, &spec, "edit"); err == nil {
		t.Fatal("non-waiting approve gate accepted")
	}
	spec.Nodes[4].RetryTo = []string{"gate"}
	if _, err := ValidateRevision(wf, &spec, ""); err == nil {
		t.Fatal("non-ancestor retry accepted")
	}
	spec.Nodes[4].RetryTo = nil
	spec.Nodes[4].DependsOn = []string{"down"}
	if _, err := ValidateRevision(wf, &spec, ""); err == nil {
		t.Fatal("cycle accepted")
	}
}

func TestLiveSummaryIncludesAdhocAndPendingRevision(t *testing.T) {
	wf, _ := New("room", model.WorkflowSpec{Nodes: []model.WorkflowNode{{ID: "step", Role: "worker"}}})
	wf.State.Revision, wf.State.PendingRevision = 3, &model.PendingRevision{}
	text := LiveSummary(model.Room{RoomID: "room"}, wf, []model.Turn{
		{RoomID: "room", RoleID: "worker-research", Trigger: "dispatch", Phase: model.Running},
		{RoomID: "room", RoleID: "worker-review", Trigger: "dispatch", Phase: model.Queued},
		{RoomID: "room", RoleID: "worker-timer", Trigger: "timer", Phase: model.Running},
		{RoomID: "room", RoleID: "worker-done", Trigger: "dispatch", Phase: model.Succeeded},
		{RoomID: "other", RoleID: "worker-other", Trigger: "dispatch", Phase: model.Running},
		{RoomID: "room", RoleID: "coordinator", Trigger: "dispatch", Phase: model.Running},
	})
	if !strings.Contains(text, "图外运行中：worker-research, worker-review") ||
		!strings.Contains(text, "待确认修订 v4（/approve 生效）") ||
		strings.Contains(text, "worker-timer") || strings.Contains(text, "worker-done") || strings.Contains(text, "worker-other") {
		t.Fatal(text)
	}
}
