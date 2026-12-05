package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

type RevisionChanges struct {
	Added, Edited, Removed, HeldNodes []string
}

func (changes RevisionChanges) Summary() string {
	var lines []string
	for _, group := range []struct {
		label string
		nodes []string
	}{{"新增", changes.Added}, {"调整", changes.Edited}, {"移除", changes.Removed}} {
		if len(group.nodes) > 0 {
			lines = append(lines, group.label+"："+strings.Join(group.nodes, "、"))
		}
	}
	if len(lines) == 0 {
		return "节点不变，仅调整阶段说明。"
	}
	return strings.Join(lines, "\n")
}

// ValidateRevision also runs at approval, against the live node states.
func ValidateRevision(wf model.Workflow, spec *model.WorkflowSpec, approveGate string) (RevisionChanges, error) {
	var changes RevisionChanges
	if err := ValidateSpec(spec); err != nil {
		return changes, err
	}
	if approveGate != "" {
		state := wf.State.Nodes[approveGate]
		if state == nil || state.Status != model.NodeWaitingGate {
			return changes, fmt.Errorf("approval gate %q is not waiting_gate", approveGate)
		}
	}
	candidate := make(map[string]model.WorkflowNode, len(spec.Nodes))
	for _, node := range spec.Nodes {
		candidate[node.ID] = node
		if wf.State.Nodes[node.ID] == nil {
			changes.Added = append(changes.Added, node.ID)
		}
	}
	affected := make(map[string]bool)
	for _, node := range wf.Spec.Nodes {
		next, exists := candidate[node.ID]
		before, _ := json.Marshal(node)
		after, _ := json.Marshal(next)
		if exists && bytes.Equal(before, after) {
			continue
		}
		state := wf.State.Nodes[node.ID]
		if state.Status != model.NodePending || state.ActiveTurnID != "" {
			return changes, fmt.Errorf("step %q is %s or has an active turn; its definition must remain unchanged", node.ID, state.Status)
		}
		if exists {
			changes.Edited = append(changes.Edited, node.ID)
		} else {
			changes.Removed = append(changes.Removed, node.ID)
		}
		affected[node.ID] = true
		for id := range Descendants(wf.Spec, node.ID) {
			affected[id] = true
		}
		for id := range Descendants(*spec, node.ID) {
			affected[id] = true
		}
	}
	for _, node := range wf.Spec.Nodes {
		if affected[node.ID] && wf.State.Nodes[node.ID].Status == model.NodePending {
			changes.HeldNodes = append(changes.HeldNodes, node.ID)
		}
	}
	return changes, nil
}
