package workflow

import (
	"fmt"
	"strings"
	"time"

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
	folded, distant := 0, 0
	hidden := make(map[string]bool)
	for _, node := range order {
		state := wf.State.Nodes[node.ID]
		if total > 10 && Complete(state) {
			folded++
			hidden[node.ID] = true
		} else if total > 20 && (state == nil || state.Status == model.NodePending) {
			for _, parent := range node.DependsOn {
				if !Complete(wf.State.Nodes[parent]) {
					distant++
					hidden[node.ID] = true
					break
				}
			}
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
		if hidden[node.ID] {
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
			if retries > 0 {
				fmt.Fprintf(&body, " · 重试 %d/%d", retries, node.MaxRetries+state.ExtraRetries)
			}
		}
		if state.Bounces > 0 {
			limit := node.MaxBounces
			if limit == 0 {
				limit = 3
			}
			fmt.Fprintf(&body, " · 打回 %d/%d", state.Bounces, limit)
		}
		if len(node.DependsOn) > 0 {
			fmt.Fprintf(&body, " ← %s", strings.Join(node.DependsOn, ", "))
		}
		if state.LastError != "" {
			fmt.Fprintf(&body, "\n  %s", Truncate(state.LastError, 100))
		}
	}
	if distant > 0 {
		fmt.Fprintf(&body, "\n\n⏳ 另有 %d 项后续待执行", distant)
	}
	return body.String()
}

const BoardCommands = "/approve · /retry <step> · /skip <step> · /cancel <role> · /solved"

func LiveSummary(room model.Room, wf model.Workflow, turns []model.Turn) string {
	done, total := Progress(wf)
	running := 0
	var started []string
	for _, turn := range turns {
		if turn.RoomID == room.RoomID && turn.WorkflowID == wf.WorkflowID && turn.WorkflowNodeID != "" && turn.Phase == model.Running {
			running++
			if turn.CreatedAt > 0 {
				started = append(started, fmt.Sprintf("%s (%s起)", turn.WorkflowNodeID,
					time.UnixMilli(turn.CreatedAt).In(time.FixedZone("CST", 8*3600)).Format("15:04")))
			}
		}
	}
	text := fmt.Sprintf("进度 %d/%d · 运行中 %d", done, total, running)
	if room.Status == "paused" {
		text += " · ⏸️ 已手动暂停"
	}
	if len(started) > 0 {
		text += "\n运行中：" + strings.Join(started, ", ")
	}
	var gates, failed, waiting []string
	waitingRoles := make(map[string]bool)
	for _, node := range wf.Spec.Nodes {
		state := wf.State.Nodes[node.ID]
		if state == nil {
			continue
		}
		switch state.Status {
		case model.NodeWaitingGate:
			gates = append(gates, node.ID)
		case model.NodeFailed:
			failed = append(failed, node.ID)
		}
		if strings.HasPrefix(state.LastError, "waiting_role:") && !waitingRoles[node.Role] {
			waiting = append(waiting, node.Role)
			waitingRoles[node.Role] = true
		}
	}
	for _, group := range []struct {
		label string
		steps []string
	}{{"🙋 待拍板", gates}, {"❌ 失败", failed}, {"⏳ 待角色", waiting}} {
		if len(group.steps) > 0 {
			text += " · " + group.label + ": " + strings.Join(group.steps[:min(5, len(group.steps))], ", ")
			if len(group.steps) > 5 {
				text += fmt.Sprintf(" 等 %d 项", len(group.steps))
			}
		}
	}
	if roles := AdhocRoles(room.RoomID, turns); len(roles) > 0 {
		text += "\n图外运行中：" + strings.Join(roles, ", ")
	}
	if wf.State.PendingRevision != nil {
		text += fmt.Sprintf("\n待确认修订 v%d（/approve 生效）", wf.State.Revision+1)
	}
	return text + "\n" + BoardCommands
}

func AdhocRoles(roomID string, turns []model.Turn) []string {
	var roles []string
	seen := make(map[string]bool)
	for _, turn := range turns {
		if turn.RoomID == roomID && turn.RoleID != "coordinator" && turn.WorkflowNodeID == "" &&
			turn.Trigger == "dispatch" && (turn.Phase == model.Running || turn.Phase == model.Queued) && !seen[turn.RoleID] {
			seen[turn.RoleID] = true
			roles = append(roles, turn.RoleID)
		}
	}
	return roles
}

func StageStrip(stages []model.Workflow) string {
	var parts []string
	if len(stages) > 4 {
		parts = append(parts, fmt.Sprintf("共 %d 阶段", len(stages)))
		stages = stages[len(stages)-4:]
	}
	for _, stage := range stages {
		icon := "⏳"
		switch stage.Status {
		case model.WorkflowDone:
			icon = "✅"
		case model.WorkflowActive:
			icon = "🔄"
		case model.WorkflowWaitingGate:
			icon = "🙋"
		case model.WorkflowFailed:
			icon = "❌"
		}
		done, total := Progress(stage)
		parts = append(parts, fmt.Sprintf("%s %s(%d/%d)", icon, stage.WorkflowID, done, total))
	}
	return strings.Join(parts, " → ")
}
