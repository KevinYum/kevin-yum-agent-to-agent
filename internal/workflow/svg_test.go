package workflow

import (
	"encoding/json"
	"encoding/xml"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func TestSVGParallelStructureAndLiveStates(t *testing.T) {
	spec := model.WorkflowSpec{Title: "Test <&>", Nodes: []model.WorkflowNode{
		{ID: "root", Role: "coordinator"}, {ID: "left", Title: "Left <&>", Role: "worker-1", DependsOn: []string{"root"}},
		{ID: "right", Role: "worker-2", DependsOn: []string{"root"}},
		{ID: "review", Role: "worker-reviewer", DependsOn: []string{"left", "right"}, RetryTo: []string{"left"}},
	}}
	wf, err := New("room", spec)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	draft := RenderSVG(wf, false, nil, now)
	for _, part := range []string{`fill="#f8fafc"`, `rx="8"`, `stroke-width="1.5"`, `stroke-dasharray:5 4`, `class="bounce"`, `fill="#fff7ed"`, "Left &lt;&amp;&gt;"} {
		if !strings.Contains(draft, part) {
			t.Fatal("missing SVG style", part, draft)
		}
	}
	var drawing struct {
		Groups []struct {
			ID   string `xml:"id,attr"`
			Rect struct {
				Left int `xml:"x,attr"`
				Top  int `xml:"y,attr"`
			} `xml:"rect"`
		} `xml:"g"`
	}
	if err := xml.Unmarshal([]byte(draft), &drawing); err != nil || len(drawing.Groups) != 4 {
		t.Fatal(err, draft)
	}
	if drawing.Groups[1].Rect.Top != drawing.Groups[2].Rect.Top || drawing.Groups[1].Rect.Left >= drawing.Groups[2].Rect.Left || MaxParallel(wf.Spec) != 2 {
		t.Fatal("parallel layers not side-by-side", drawing)
	}
	wf.State.Activated = true
	wf.State.Nodes["root"].Status = model.NodeDone
	wf.State.Nodes["root"].Attempts = 1
	wf.State.Nodes["left"].Status, wf.State.Nodes["left"].ActiveTurnID = model.NodeRunning, "turn"
	wf.State.Nodes["left"].Attempts = 1
	wf.State.Nodes["review"].Status, wf.State.Nodes["review"].Bounces = model.NodeWaitingGate, 2
	turns := []model.Turn{{TurnID: "turn", RoomID: "room", WorkflowNodeID: "left", Phase: model.Running, CreatedAt: now.Add(-5 * time.Minute).UnixMilli()}}
	live := RenderSVG(wf, true, turns, now)
	for _, part := range []string{"✓ root", "● left", "◆ review", "○ right", "5m", "重试1/", "打回2/3", `stroke="#16a34a"`} {
		if !strings.Contains(live, part) {
			t.Fatal("missing live state", part, live)
		}
	}
	if strings.Contains(live, "重试0/") || strings.Contains(RenderBoard(model.Room{}, wf, turns), "重试 0/") {
		t.Fatal("zero retry noise")
	}
	if RenderSVG(wf, false, turns, now.Add(time.Hour)) != draft || RenderSVG(wf, true, turns, now) != live {
		t.Fatal("render is not deterministic or static image depends on state")
	}
	wf.State.Nodes["right"].Status = model.NodeFailed
	if !strings.Contains(RenderSVG(wf, true, turns, now), "× right") {
		t.Fatal("missing failure")
	}
	turns[0].Phase = model.Queued
	if queued := RenderSVG(wf, true, turns, now); !strings.Contains(queued, "排队中") || strings.Contains(queued, "● left") {
		t.Fatal(queued)
	}
}

func TestExternalSpecAndRetryToValidation(t *testing.T) {
	data, err := os.ReadFile("../../skills/agent-to-agent/skill-playbooks/rl-case-creator.workflow.json")
	if err != nil {
		t.Fatal(err)
	}
	var spec model.WorkflowSpec
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatal(err)
	}
	if err := ValidateSpec(&spec); err != nil || MaxParallel(spec) != 3 || len(spec.Nodes) != 35 {
		t.Fatal(spec, err)
	}
	if _, err := Template(spec.Template); err == nil {
		t.Fatal("domain template hardcoded into Go")
	}
	for _, target := range []string{"missing", "case1_s2r", "case2_s12"} {
		copySpec := spec
		copySpec.Nodes = append([]model.WorkflowNode(nil), spec.Nodes...)
		for index := range copySpec.Nodes {
			if copySpec.Nodes[index].ID == "case1_s2r" {
				copySpec.Nodes[index].RetryTo = []string{target}
			}
		}
		if err := ValidateSpec(&copySpec); err == nil {
			t.Fatal("accepted non-ancestor", target)
		}
	}
}
