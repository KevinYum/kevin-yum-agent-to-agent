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

func (hub *Hub) workflowCards(ctx context.Context, room model.Room, wf model.Workflow, turns []model.Turn) error {
	rows, err := hub.Store.ReadDB.QueryContext(ctx, "SELECT role_id,runner,provider FROM agents WHERE room_id=? AND enabled=1 ORDER BY role_id", room.RoomID)
	if err != nil {
		return err
	}
	var roles []string
	for rows.Next() {
		var role, runner, provider string
		if err := rows.Scan(&role, &runner, &provider); err != nil {
			rows.Close()
			return err
		}
		if provider != "" {
			runner += "/" + provider
		}
		roles = append(roles, role+"("+runner+")")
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
	brief := fmt.Sprintf("模板：%s · %d 节点 · 最大并发 %d\n角色：%s", template, len(wf.Spec.Nodes), workflow.MaxParallel(wf.Spec), strings.Join(roles, " · "))
	hub.Cards.RequestSlot(room.RoomID, "brief", feishu.PinnedContent{
		Title: "📌 任务档案 · " + room.Slug, Text: brief, Color: "blue", ImageAfterText: true,
		ImageSVG: workflow.RenderSVG(wf, false, nil, now),
	}, now)
	hub.Cards.RequestSlot(room.RoomID, "", feishu.PinnedContent{
		Title: "📋 实时进度 · " + room.Slug, Text: workflow.LiveSummary(room, wf, turns), Color: workflow.BoardColor(room, wf),
		ImageSVG: workflow.RenderSVG(wf, true, liveTurns, now), Fallback: workflow.RenderBoard(room, wf, turns) + "\n" + workflow.BoardCommands,
	}, now)
	return nil
}
