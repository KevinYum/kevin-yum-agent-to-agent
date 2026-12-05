package console

import (
	"fmt"
	"html"
	"strings"
	"time"
)

func cardText(content string) map[string]any {
	return map[string]any{"tag": "markdown", "content": content}
}

func plain(content string) map[string]string {
	return map[string]string{"tag": "plain_text", "content": content}
}

func escaped(content string) string {
	content = html.EscapeString(content)
	return strings.NewReplacer("*", "&#42;", "_", "&#95;", "[", "&#91;", "]", "&#93;", "`", "&#96;", "~", "&#126;").Replace(content)
}

func panel(title string, expanded bool, elements []any) map[string]any {
	return map[string]any{"tag": "collapsible_panel", "expanded": expanded,
		"header": map[string]any{"title": plain(title)}, "elements": elements,
		"padding": "8px", "border": map[string]string{"color": "grey", "corner_radius": "4px"}}
}

func ModelMetrics(health ModelHealth) string {
	rate := "N/A"
	if health.ErrorRate != nil {
		rate = fmt.Sprintf("%.1f%%", *health.ErrorRate)
	}
	if health.Turns == 0 {
		return "error_rate N/A · 0 turns (暂无样本)"
	}
	numerator := fmt.Sprint(health.ErrorTurns)
	if health.ErrorRate == nil {
		numerator = "N/A"
	}
	summary := fmt.Sprintf("error_rate **%s** · err/turns %s/%d · http %d · timeout %d · max_wait(s) %.1f",
		rate, numerator, health.Turns, health.HTTP, health.Timeouts, health.PeakWait)
	if health.Provider == "model_hub" {
		summary += fmt.Sprintf("\n(errors %d · quota %d · fair_share %d · queue %d · reconnect %d；异常轮次去重)",
			health.Errors, health.Quota, health.FairShare, health.Queue, health.Reconnect)
		if health.ClassifiedTurns < health.Turns {
			summary += fmt.Sprintf("\n旧采集口径不足：完整采集 %d/%d；不可将未采集信号视为 0%%", health.ClassifiedTurns, health.Turns)
		}
	}
	return summary
}

func RenderCard(state Snapshot, roomID, consoleURL string) map[string]any {
	return RenderCardView(state, roomID, consoleURL, "10m", false)
}

func RenderCardView(state Snapshot, roomID, consoleURL, bucket string, refreshing bool) map[string]any {
	models, health, modelTitle := state.Models10m, state.Health, "模型 · 最近 10 分钟"
	if bucket == "24h" {
		models, health, modelTitle = state.Models24h, state.Health24h, "模型 · 最近 24h（小时桶）"
	} else {
		bucket = "10m"
	}
	var selected Room
	for _, room := range state.Rooms {
		if room.ID == roomID {
			selected = room
			break
		}
	}
	title := "A2A " + selected.Name
	if selected.Kind == "concierge" {
		title = "🌐 A2A 全局控制台"
	}
	running := 0
	for _, node := range state.Nodes {
		running += node.ActiveTurns
	}
	summary := fmt.Sprintf("**%s** · %s\n**%d running** · turns %d · errors %d\nHub PID %d · WS %t",
		escaped(selected.Name), selected.Label(), running, health.Turns, health.Errors, state.Hub.PID, state.Hub.WSConnected)
	summary += " · " + bucket
	if refreshing {
		summary = "**⏳ 正在刷新全部状态…**\n" + summary
	}
	if !state.Hub.StartedAt.IsZero() {
		summary += " · started " + state.Hub.StartedAt.In(time.FixedZone("CST", 8*3600)).Format("01-02 15:04")
	}
	for _, node := range state.Nodes {
		summary += fmt.Sprintf("\n%s · %s · %d running", escaped(node.Name), node.State, node.ActiveTurns)
		if node.StateChangedAt != nil {
			summary += " · since " + node.StateChangedAt.In(time.FixedZone("CST", 8*3600)).Format("01-02 15:04")
		}
	}
	limit := state.DisplayLimit
	if limit <= 0 {
		limit = DefaultDisplayLimit
	}
	rooms, hidden := VisibleRooms(state.Rooms, limit)
	if selected.Kind == "concierge" {
		counts := [4]int{}
		for _, room := range state.Rooms {
			if priority := room.Priority(); priority < len(counts) {
				counts[priority]++
			}
		}
		summary += fmt.Sprintf("\n🚨 error %d · 🙋 need_input %d · 🟢 active %d · ✅ done / ⏸️ paused %d\ndisplay_limit %d · 活跃项全部展示",
			counts[0], counts[1], counts[2], counts[3], limit)
	} else {
		rooms, hidden = PrioritizeRooms([]Room{selected}), 0
	}
	elements := []any{map[string]any{"tag": "column_set", "flex_mode": "none", "columns": []any{
		map[string]any{"tag": "column", "width": "weighted", "weight": 1,
			"background_style": "blue-50", "padding": "8px", "elements": []any{cardText(summary)}}}}}
	roomPanels := []any{}
	for _, room := range rooms {
		if room.Status == "closed" {
			continue
		}
		var lines []string
		for _, role := range room.Roles {
			provider := role.Provider
			if provider == "" {
				provider = "default"
			}
			status := role.State()
			if role.Running() && role.LastOutcome == "Failed" {
				status = "Running（上轮失败重试中）"
			}
			if !role.Enabled {
				status += " · Disabled"
			}
			for _, turn := range role.Turns {
				if turn.Phase == "Queued" {
					status += " · Queued"
					break
				}
			}
			lines = append(lines, fmt.Sprintf("**%s** · %s\n%s · %s/%s · %s",
				escaped(role.ID), status, escaped(role.Node), escaped(role.Runner), escaped(provider), escaped(role.Model)))
		}
		if len(lines) == 0 {
			lines = append(lines, "暂无挂载角色")
		}
		roomPanels = append(roomPanels, panel(fmt.Sprintf("%s · %s · %s", room.Name, room.Label(), room.RoleCounts()),
			room.Priority() < 3, []any{cardText(strings.Join(lines, "\n\n"))}))
	}
	if hidden > 0 {
		roomPanels = append(roomPanels, cardText(fmt.Sprintf("另有 %d 个已完工/暂停任务，见 Web 控制台", hidden)))
	}
	elements = append(elements, panel("房间与协作者", true, roomPanels))
	modelLines := []string{}
	for _, health := range models {
		provider := health.Provider
		if provider == "" {
			provider = "default"
		}
		modelLines = append(modelLines, fmt.Sprintf("**%s** · %s/%s\n%s", escaped(health.Model),
			escaped(health.Runner), escaped(provider), ModelMetrics(health)))
	}
	if len(modelLines) == 0 {
		modelLines = append(modelLines, "0 turns (暂无样本)")
	}
	modelLines = append(modelLines, "普通模型：errors/turns；model_hub：出现 errors 或额度/限流/排队/重连/HTTP/timeout 信号的去重轮次/turns。仅统计已结算轮次，Running 诊断尚未入库；主动中断不计，仅等待时长不计错误。")
	tabButton := func(label, target string) map[string]any {
		active := bucket == target
		style := "default"
		if active {
			style = "primary_filled"
		}
		return map[string]any{
			"tag": "button", "type": style, "size": "small", "width": "fill",
			"text": plain(label), "disabled": refreshing,
			"behaviors": []any{map[string]any{"type": "callback",
				"value": map[string]string{"action": "console_bucket", "room_id": roomID, "bucket": target}}},
		}
	}
	modelTabs := map[string]any{
		"tag": "column_set", "flex_mode": "bisect", "horizontal_spacing": "8px",
		"columns": []any{
			map[string]any{"tag": "column", "width": "weighted", "weight": 1, "elements": []any{tabButton("10m（近10分钟）", "10m")}},
			map[string]any{"tag": "column", "width": "weighted", "weight": 1, "elements": []any{tabButton("24h（近24小时）", "24h")}},
		},
	}
	elements = append(elements, panel(modelTitle, true, []any{modelTabs, cardText(strings.Join(modelLines, "\n\n"))}))
	eventLines := []string{}
	names := make(map[string]string)
	for _, room := range state.Rooms {
		names[room.ID] = room.Name
	}
	for _, event := range state.Events {
		if selected.Kind != "concierge" && event.RoomID != roomID {
			continue
		}
		name := names[event.RoomID]
		if name == "" {
			name = "Global"
		}
		eventLines = append(eventLines, fmt.Sprintf("%s · %s · %s",
			time.Unix(event.CreatedAt, 0).In(time.FixedZone("CST", 8*3600)).Format("01-02 15:04"),
			escaped(event.Kind), escaped(name)))
		if len(eventLines) == 8 {
			break
		}
	}
	if len(eventLines) == 0 {
		eventLines = append(eventLines, "暂无事件")
	}
	elements = append(elements, panel("Recent Events · 最近 8 条", false, []any{cardText(strings.Join(eventLines, "\n"))}))
	actions := []any{}
	if selected.Kind == "concierge" && consoleURL != "" {
		actions = append(actions, map[string]any{"tag": "button", "type": "primary_filled",
			"text":      plain("🖥️ 打开 Web 控制台（内网）"),
			"behaviors": []any{map[string]string{"type": "open_url", "default_url": consoleURL}}})
	}
	refreshText := "🔄 刷新"
	if refreshing {
		refreshText = "⏳ 刷新中…"
	}
	actions = append(actions, map[string]any{"tag": "button", "type": "default", "text": plain(refreshText),
		"disabled":  refreshing,
		"behaviors": []any{map[string]any{"type": "callback", "value": map[string]string{"action": "console_refresh", "room_id": roomID}}}})
	elements = append(elements, map[string]any{"tag": "column_set", "flex_mode": "none", "columns": []any{
		map[string]any{"tag": "column", "width": "weighted", "weight": 1, "elements": actions}}})
	return map[string]any{"schema": "2.0", "config": map[string]any{"update_multi": true, "width_mode": "default"},
		"header": map[string]any{"title": plain(title), "template": "blue"},
		"body":   map[string]any{"direction": "vertical", "vertical_spacing": "8px", "elements": elements}}
}
