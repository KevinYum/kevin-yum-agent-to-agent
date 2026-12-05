package workflow

import (
	"fmt"
	"strings"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func Progress(wf model.Workflow) (int, int) {
	done := 0
	for _, node := range wf.Spec.Nodes {
		if Complete(wf.State.Nodes[node.ID]) {
			done++
		}
	}
	return done, len(wf.Spec.Nodes)
}

func BoardColor(room model.Room, wf model.Workflow) string {
	if room.Status == "paused" || room.Status == "closed" {
		return "grey"
	}
	switch DeriveStatus(wf.Spec, wf.State) {
	case model.WorkflowDraft, model.WorkflowWaitingGate:
		return "purple"
	case model.WorkflowDone:
		return "green"
	case model.WorkflowFailed:
		return "red"
	default:
		return "blue"
	}
}

func BoardSummary(wf model.Workflow) string {
	done, total := Progress(wf)
	status := string(DeriveStatus(wf.Spec, wf.State))
	for _, node := range wf.Spec.Nodes {
		if state := wf.State.Nodes[node.ID]; state != nil && state.Status == model.NodeRunning {
			status = node.Title
			break
		}
	}
	return fmt.Sprintf("任务看板 · %s (%d/%d)", status, done, total)
}

func RenderBoard(room model.Room, wf model.Workflow, activeTurns []model.Turn) string {
	var body strings.Builder
	if room.Status == "paused" {
		body.WriteString("⏸️ **手动暂停** · /resume 恢复\n\n")
	}
	done, total := Progress(wf)
	fmt.Fprintf(&body, "**状态**：%s · `%s`（%d/%d 已完成）\n", DeriveStatus(wf.Spec, wf.State), wf.Template, done, total)
	phases := make(map[string]model.Phase)
	for _, turn := range activeTurns {
		phases[turn.TurnID] = turn.Phase
	}
	order, _ := TopoOrder(wf.Spec)
	folded := 0
	for _, node := range order {
		if state := wf.State.Nodes[node.ID]; total > 10 && state != nil && state.Status == model.NodeDone {
			folded++
		}
	}
	if folded > 0 {
		fmt.Fprintf(&body, "\n✅ %d 已完成\n", folded)
	}
	for _, node := range order {
		state := wf.State.Nodes[node.ID]
		if state == nil {
			state = &model.WorkflowNodeState{Status: model.NodePending}
		}
		if total > 10 && state.Status == model.NodeDone {
			continue
		}
		icon, label := "⏳", "待执行"
		switch state.Status {
		case model.NodeDone:
			icon, label = "✅", "已完成"
		case model.NodeRunning:
			icon, label = "⏳", "排队中"
			if phases[state.ActiveTurnID] == model.Running {
				icon, label = "🔄", "运行中"
			}
		case model.NodeWaitingGate:
			icon, label = "🙋", "待确认"
		case model.NodeFailed:
			icon, label = "❌", "失败"
		case model.NodeSkipped:
			icon, label = "⏭️", "已跳过"
		}
		fmt.Fprintf(&body, "\n%s **%s** `%s` · %s · %s", icon, node.Title, node.ID, node.Role, label)
		if state.Attempts > 0 {
			retries := max(0, state.Attempts-1)
			if state.Status == model.NodeRunning || state.Status == model.NodePending {
				retries = state.Attempts
			}
			fmt.Fprintf(&body, " · 重试 %d/%d", retries, node.MaxRetries+state.ExtraRetries)
		}
		if len(node.DependsOn) > 0 {
			fmt.Fprintf(&body, " ← %s", strings.Join(node.DependsOn, ", "))
		}
		if state.LastError != "" {
			fmt.Fprintf(&body, "\n  %s", Truncate(state.LastError, 100))
		}
	}
	return body.String()
}
