package workflow

import (
	"fmt"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestValidationAndTopology(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*model.WorkflowSpec)
	}{
		{"empty", func(spec *model.WorkflowSpec) { spec.Nodes = nil }},
		{"too_many", func(spec *model.WorkflowSpec) { spec.Nodes = make([]model.WorkflowNode, 129) }},
		{"id", func(spec *model.WorkflowSpec) { spec.Nodes[0].ID = "Bad" }},
		{"duplicate", func(spec *model.WorkflowSpec) { spec.Nodes[1].ID = "design" }},
		{"cycle", func(spec *model.WorkflowSpec) { spec.Nodes[0].DependsOn = []string{"verify"} }},
		{"missing_dependency", func(spec *model.WorkflowSpec) { spec.Nodes[1].DependsOn = []string{"absent"} }},
		{"duplicate_dependency", func(spec *model.WorkflowSpec) { spec.Nodes[1].DependsOn = []string{"design", "design"} }},
		{"title", func(spec *model.WorkflowSpec) { spec.Nodes[0].Title = strings.Repeat("字", 41) }},
		{"role", func(spec *model.WorkflowSpec) { spec.Nodes[0].Role = "auditor" }},
		{"empty_worker", func(spec *model.WorkflowSpec) { spec.Nodes[0].Role = "worker-" }},
		{"negative_retries", func(spec *model.WorkflowSpec) { spec.Nodes[0].MaxRetries = -1 }},
		{"retries", func(spec *model.WorkflowSpec) { spec.Nodes[0].MaxRetries = 11 }},
		{"notify", func(spec *model.WorkflowSpec) { spec.Nodes[0].Notify = "gate" }},
		{"bounces", func(spec *model.WorkflowSpec) { spec.MaxBounces = -1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec, _ := Template("dev-ship")
			test.edit(&spec)
			if err := ValidateSpec(&spec); err == nil {
				t.Fatal("invalid spec accepted")
			}
		})
	}
	spec := model.WorkflowSpec{Nodes: []model.WorkflowNode{
		{ID: "end", Role: "coordinator", DependsOn: []string{"right", "left"}},
		{ID: "left", Role: "worker", DependsOn: []string{"root"}},
		{ID: "root", Role: "coordinator", Title: strings.Repeat("字", 40)},
		{ID: "right", Role: "worker-1", DependsOn: []string{"root"}, MaxRetries: 10},
	}}
	if err := ValidateSpec(&spec); err != nil {
		t.Fatal(err)
	}
	if spec.MaxBounces != 3 || spec.Nodes[0].Title != "end" || spec.Nodes[0].Notify != model.NotifyMilestone || spec.Nodes[1].Notify != model.NotifySilent {
		t.Fatal(spec)
	}
	order, err := TopoOrder(spec)
	if err != nil || order[0].ID != "root" || order[3].ID != "end" {
		t.Fatal(order, err)
	}
	ancestors, descendants := StrictAncestors(spec, "end"), Descendants(spec, "root")
	if len(ancestors) != 3 || ancestors["end"] || len(descendants) != 3 || descendants["root"] {
		t.Fatal(ancestors, descendants)
	}
}

func TestTemplatesAndDerivedStatus(t *testing.T) {
	for _, name := range []string{"dev-ship", "batch-case", "quick-fix", "none"} {
		spec, err := Template(name)
		if err != nil || spec.Template != name {
			t.Fatal(spec, err)
		}
		if name == "none" {
			if len(spec.Nodes) != 0 {
				t.Fatal(spec)
			}
			continue
		}
		wf, err := New("room", spec)
		if err != nil || DeriveStatus(spec, wf.State) != model.WorkflowDraft {
			t.Fatal(wf, err)
		}
		wf.State.Activated = true
		if DeriveStatus(spec, wf.State) != model.WorkflowActive {
			t.Fatal(wf)
		}
		first := wf.State.Nodes[spec.Nodes[0].ID]
		first.Status = model.NodeWaitingGate
		if DeriveStatus(spec, wf.State) != model.WorkflowWaitingGate {
			t.Fatal(wf)
		}
		first.Status = model.NodeFailed
		if DeriveStatus(spec, wf.State) != model.WorkflowFailed {
			t.Fatal(wf)
		}
		for _, state := range wf.State.Nodes {
			state.Status = model.NodeDone
		}
		first.Status = model.NodeSkipped
		if DeriveStatus(spec, wf.State) != model.WorkflowDone {
			t.Fatal(wf)
		}
	}
	if _, err := Template("invalid"); err == nil {
		t.Fatal("unknown template accepted")
	}
}

func TestBoardLivePhaseFoldingAndColors(t *testing.T) {
	spec, _ := Template("dev-ship")
	wf, _ := New("room", spec)
	wf.State.Activated = true
	wf.State.Nodes["design"].Status = model.NodeDone
	state := wf.State.Nodes["implement"]
	state.Status, state.ActiveTurnID, state.Attempts = model.NodeRunning, "turn", 2
	board := RenderBoard(model.Room{Status: "paused"}, wf, []model.Turn{{TurnID: "turn", Phase: model.Queued}})
	for _, text := range []string{"手动暂停", "排队中", "重试 2/2", "← design", "1/3"} {
		if !strings.Contains(board, text) {
			t.Fatalf("missing %s: %s", text, board)
		}
	}
	if !strings.Contains(RenderBoard(model.Room{}, wf, []model.Turn{{TurnID: "turn", Phase: model.Running}}), "🔄") {
		t.Fatal("running not distinguished")
	}
	for _, test := range []struct {
		status model.WorkflowNodeStatus
		color  string
		icon   string
	}{{model.NodeWaitingGate, "purple", "🙋"}, {model.NodeFailed, "red", "❌"}, {model.NodeSkipped, "blue", "⏭️"}} {
		state.Status = test.status
		if BoardColor(model.Room{}, wf) != test.color || !strings.Contains(RenderBoard(model.Room{}, wf, nil), test.icon) {
			t.Fatal(test)
		}
	}
	if BoardColor(model.Room{Status: "paused"}, wf) != "grey" {
		t.Fatal("manual pause color")
	}
	spec.Nodes = nil
	for index := range 12 {
		spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: fmt.Sprintf("step-%d", index), Role: "worker"})
	}
	wf, _ = New("room", spec)
	for index := range 10 {
		wf.State.Nodes[fmt.Sprintf("step-%d", index)].Status = model.NodeDone
	}
	wf.State.Nodes["step-10"].LastError = "waiting_role: worker"
	board = RenderBoard(model.Room{}, wf, nil)
	if !strings.Contains(board, "✅ 10 已完成") || strings.Contains(board, "`step-0`") || !strings.Contains(board, "waiting_role: worker") {
		t.Fatal(board)
	}
	if len([]rune(Truncate(strings.Repeat("界", 2001), 2000))) != 2000 {
		t.Fatal("unicode truncation")
	}
}
