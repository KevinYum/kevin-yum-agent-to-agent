package hub

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/console"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

func formatBriefRole(roleID, runner, provider, modelName string) string {
	return fmt.Sprintf("- `%s` · %s", roleID, console.FormatModelLabel(runner, provider, modelName))
}

func (hub *Hub) workflowCards(ctx context.Context, snapshot console.Room, wf model.Workflow, resurfaceProgress bool) error {
	room := model.Room{RoomID: snapshot.ID, Slug: snapshot.Slug, Status: snapshot.Status}
	agents := slices.Clone(snapshot.Roles)
	slices.SortFunc(agents, func(a, b console.Role) int {
		if a.ID == "coordinator" && b.ID != "coordinator" {
			return -1
		}
		if b.ID == "coordinator" && a.ID != "coordinator" {
			return 1
		}
		return cmp.Compare(a.ID, b.ID)
	})
	var roles []string
	var turns []model.Turn
	for _, role := range agents {
		if role.Enabled {
			roles = append(roles, formatBriefRole(role.ID, role.Runner, role.Provider, role.Model))
		}
		for _, turn := range role.Turns {
			started := turn.CreatedAt
			if turn.Phase == string(model.Running) && turn.StartedAt > 0 {
				started = turn.StartedAt
			}
			turns = append(turns, model.Turn{TurnID: turn.ID, RoomID: room.RoomID, RoleID: role.ID,
				Phase: model.Phase(turn.Phase), WorkflowID: turn.WorkflowID, WorkflowNodeID: turn.WorkflowNodeID,
				Trigger: turn.Trigger, CreatedAt: started})
		}
	}
	now := time.Now()
	template := wf.Template
	if wf.Spec.Title != "" {
		template = wf.Spec.Title
	}
	brief := fmt.Sprintf("**模板**：`%s` · %d 节点 · 最大并发 %d", template, len(wf.Spec.Nodes), workflow.MaxParallel(wf.Spec))
	brief += fmt.Sprintf("\n**当前阶段**：%s · v%d", wf.WorkflowID, wf.State.Revision)
	if len(roles) > 0 {
		brief += "\n**角色**：\n" + strings.Join(roles, "\n")
	}
	stages, err := hub.Store.RoomWorkflows(ctx, room.RoomID)
	if err != nil {
		return err
	}
	if len(stages) > 1 {
		brief = workflow.StageStrip(stages) + "\n" + brief
	}
	hub.Cards.RequestSlot(room.RoomID, "brief", feishu.PinnedContent{
		Title: "📌 任务档案 · " + room.Slug, Text: brief, Color: "blue", ImageAfterText: true,
		ImageSVG: workflow.RenderSVG(wf, false, nil, now),
	}, now)
	progress := feishu.PinnedContent{
		Title: "📋 实时进度 · " + room.Slug, Text: workflow.LiveSummary(room, wf, turns), Color: workflow.BoardColor(room, wf),
		ImageSVG: workflow.RenderSVG(wf, true, turns, now), Fallback: workflow.RenderBoard(room, wf, turns) + "\n" + workflow.BoardCommands,
	}
	if len(stages) > 1 {
		progress.Text = "[" + wf.WorkflowID + "] " + progress.Text
		progress.Fallback = "[" + wf.WorkflowID + "] " + progress.Fallback
	}
	if resurfaceProgress {
		hub.Cards.RequestResurfaceSlot(room.RoomID, "", progress, now)
	} else {
		hub.Cards.RequestSlot(room.RoomID, "", progress, now)
	}
	return nil
}
