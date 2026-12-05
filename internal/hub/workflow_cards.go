package hub

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/feishu"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

func formatBriefRole(roleID, runner, provider, modelName string) string {
	r := runner
	switch r {
	case "agy":
		r = "AGY"
	case "claude":
		r = "Claude"
	case "codex":
		r = "Codex"
	}
	p := provider
	switch p {
	case "ferry":
		p = "Ferry"
	case "model_hub":
		p = "ModelHub"
	case "default":
		p = ""
	}
	engine := r
	if p != "" {
		if engine != "" {
			engine += "/" + p
		} else {
			engine = p
		}
	}
	m := strings.TrimSpace(modelName)
	if provider == "ferry" {
		m = strings.TrimPrefix(m, "ferry-")
	}
	if m == "" || m == "default" {
		return fmt.Sprintf("- `%s` · %s", roleID, engine)
	}
	return fmt.Sprintf("- `%s` · %s（`%s`）", roleID, engine, m)
}

func (hub *Hub) workflowCards(ctx context.Context, room model.Room, wf model.Workflow, turns []model.Turn, resurfaceProgress bool) error {
	rows, err := hub.Store.ReadDB.QueryContext(ctx,
		`SELECT role_id,runner,provider,model FROM agents WHERE room_id=? AND enabled=1
ORDER BY CASE WHEN role_type='coordinator' THEN 0 ELSE 1 END, role_id`, room.RoomID)
	if err != nil {
		return err
	}
	var roles []string
	for rows.Next() {
		var role, runner, provider, modelName string
		if err := rows.Scan(&role, &runner, &provider, &modelName); err != nil {
			rows.Close()
			return err
		}
		roles = append(roles, formatBriefRole(role, runner, provider, modelName))
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	now := time.Now()
	liveTurns := append([]model.Turn(nil), turns...)
	for index := range liveTurns {
		turn := &liveTurns[index]
		if turn.RoomID != room.RoomID || turn.Phase != model.Running {
			continue
		}
		var started sql.NullInt64
		if err := hub.Store.ReadDB.QueryRowContext(ctx, "SELECT MAX(created_at) FROM events WHERE turn_id=? AND kind='TurnStarted'", turn.TurnID).Scan(&started); err != nil {
			return err
		}
		if started.Valid {
			turn.CreatedAt = started.Int64 * 1000
		}
	}
	template := wf.Template
	if wf.Spec.Title != "" {
		template = wf.Spec.Title
	}
	brief := fmt.Sprintf("**模板**：`%s` · %d 节点 · 最大并发 %d", template, len(wf.Spec.Nodes), workflow.MaxParallel(wf.Spec))
	if len(roles) > 0 {
		brief += "\n**角色**：\n" + strings.Join(roles, "\n")
	}
	hub.Cards.RequestSlot(room.RoomID, "brief", feishu.PinnedContent{
		Title: "📌 任务档案 · " + room.Slug, Text: brief, Color: "blue", ImageAfterText: true,
		ImageSVG: workflow.RenderSVG(wf, false, nil, now),
	}, now)
	progress := feishu.PinnedContent{
		Title: "📋 实时进度 · " + room.Slug, Text: workflow.LiveSummary(room, wf, turns), Color: workflow.BoardColor(room, wf),
		ImageSVG: workflow.RenderSVG(wf, true, liveTurns, now), Fallback: workflow.RenderBoard(room, wf, turns) + "\n" + workflow.BoardCommands,
	}
	if resurfaceProgress {
		hub.Cards.RequestResurfaceSlot(room.RoomID, "", progress, now)
	} else {
		hub.Cards.RequestSlot(room.RoomID, "", progress, now)
	}
	return nil
}
