package workflow

import (
	"encoding/xml"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func Test128NodesValidationAndBoundedWideSVG(t *testing.T) {
	var spec model.WorkflowSpec
	for index := range 128 {
		node := model.WorkflowNode{ID: fmt.Sprintf("node-%d", index), Role: "worker", Title: strings.Repeat("界", 20)}
		if index >= 64 {
			node.DependsOn = []string{fmt.Sprintf("node-%d", index-64)}
		}
		spec.Nodes = append(spec.Nodes, node)
	}
	wf, err := New("room", spec)
	if err != nil {
		t.Fatal(err)
	}
	svg := RenderSVG(wf, false, nil, time.Time{})
	var document struct {
		Width  int `xml:"width,attr"`
		Height int `xml:"height,attr"`
	}
	if err := xml.Unmarshal([]byte(svg), &document); err != nil || document.Width > 1900 || document.Height > 1300 {
		t.Fatal(document, err)
	}
	if strings.Count(svg, `<g id=`) != 128 || strings.Count(svg, `class="edge"`) != 64 || !strings.Contains(svg, `width="204" height="46"`) {
		t.Fatal("nodes compressed or incorrect compact geometry")
	}
	if strings.Contains(svg, strings.Repeat("界", 13)) {
		t.Fatal("compact title not truncated")
	}
	spec.Nodes = append(spec.Nodes, model.WorkflowNode{ID: "overflow", Role: "worker"})
	if ValidateSpec(&spec) == nil {
		t.Fatal("129 nodes accepted")
	}
	spec.Nodes = spec.Nodes[:128]
	spec.Nodes[0].Prompt = strings.Repeat("x", MaxNodePromptBytes)
	if err := ValidateSpec(&spec); err != nil {
		t.Fatal(err)
	}
	spec.Nodes[0].Prompt += "x"
	if ValidateSpec(&spec) == nil {
		t.Fatal("oversized node prompt accepted")
	}
	spec.Nodes[0].Prompt = ""
	spec.Title = strings.Repeat("x", MaxSpecBytes)
	if ValidateSpec(&spec) == nil {
		t.Fatal("oversized spec accepted")
	}
}

func TestFrontierBoardSummaryAndStageStrip(t *testing.T) {
	var spec model.WorkflowSpec
	for index := range 30 {
		node := model.WorkflowNode{ID: fmt.Sprintf("step-%d", index), Role: "worker"}
		if index > 0 {
			node.DependsOn = []string{fmt.Sprintf("step-%d", index-1)}
		}
		spec.Nodes = append(spec.Nodes, node)
	}
	wf, _ := New("room", spec)
	wf.State.Nodes["step-0"].Status = model.NodeDone
	board := RenderBoard(model.Room{}, wf, nil)
	if !strings.Contains(board, "✅ 1 已完成") || !strings.Contains(board, "`step-1`") ||
		!strings.Contains(board, "另有 28 项后续待执行") || strings.Contains(board, "`step-29`") {
		t.Fatal(board)
	}
	for index := range 7 {
		state := wf.State.Nodes[fmt.Sprintf("step-%d", index)]
		state.Status = model.NodeWaitingGate
		state.LastError = "waiting_role: worker"
	}
	summary := LiveSummary(model.Room{}, wf, nil)
	if !strings.Contains(summary, "等 7 项") || strings.Contains(summary, "step-5") ||
		strings.Count(summary, "worker") != 1 {
		t.Fatal(summary)
	}
	var stages []model.Workflow
	for index := range 6 {
		stages = append(stages, model.Workflow{WorkflowID: fmt.Sprintf("stage-%d", index), Status: model.WorkflowDone, Spec: wf.Spec, State: wf.State})
	}
	strip := StageStrip(stages)
	if !strings.Contains(strip, "共 6 阶段") || strings.Contains(strip, "stage-1") || !strings.Contains(strip, "stage-2") {
		t.Fatal(strip)
	}
}
