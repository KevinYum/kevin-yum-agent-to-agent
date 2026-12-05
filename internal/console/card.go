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
		"header": map[string]any{
			"title": plain(title),
			"icon": map[string]string{
				"tag":   "standard_icon",
				"token": "down-small-ccm_outlined",
				"size":  "16px 16px",
			},
			"icon_position":       "right",
			"icon_expanded_angle": -180,
		},
		"elements": elements,
		"padding":  "8px", "border": map[string]string{"color": "grey", "corner_radius": "4px"}}
}

// FormatModelLabel returns the unified compact display label for a runner/provider/model tuple:
//   - agy               -> Gemini (<model>)
//   - claude            -> Claude (<model>)
//   - codex + ferry     -> Ferry-GPT (<model>)
//   - codex + model_hub -> ModelHub GPT (<model>)
//
// Routing prefixes ("ferry-") and region suffixes ("-ap") are stripped from the model ID.
func FormatModelLabel(runner, provider, modelName string) string {
	r := strings.ToLower(strings.TrimSpace(runner))
	p := strings.ToLower(strings.TrimSpace(provider))
	raw := strings.TrimSpace(modelName)
	lowerRaw := strings.ToLower(raw)

	family := ""
	switch {
	case p == "ferry" || strings.HasPrefix(lowerRaw, "ferry-"):
		family = "Ferry-GPT"
	case p == "model_hub" || p == "auto":
		family = "ModelHub GPT"
	case r == "agy" || strings.HasPrefix(lowerRaw, "gemini"):
		family = "Gemini"
	case r == "claude" || strings.HasPrefix(lowerRaw, "claude"):
		family = "Claude"
	default:
		if p != "" && p != "default" {
			family = strings.TrimSpace(provider)
		} else if r != "" {
			family = strings.TrimSpace(runner)
		}
	}

	name := raw
	if (p == "ferry" || strings.HasPrefix(lowerRaw, "ferry-")) &&
		len(name) >= len("ferry-") && strings.EqualFold(name[:len("ferry-")], "ferry-") {
		name = name[len("ferry-"):]
	}
	if len(name) > len("-ap") && strings.EqualFold(name[len(name)-len("-ap"):], "-ap") {
		name = name[:len(name)-len("-ap")]
	}

	if name == "" || strings.EqualFold(name, "default") {
		if family != "" {
			return family
		}
		return "default"
	}
	if family == "" {
		return name
	}
	return fmt.Sprintf("%s (%s)", family, name)
}

func modelLabel(health ModelHealth) string {
	return FormatModelLabel(health.Runner, health.Provider, health.Model)
}

func ModelMetrics(health ModelHealth) string {
	slow := ""
	if hint := SlowWaitHint(health.Health); hint != "" {
		slow = " · " + hint
	}
	if health.Status == "upgrade_required" {
		summary := "待升级 node 探针"
		if old := health.Legacy; old != nil && old.Turns > 0 {
			if old.ErrorRate != nil {
				summary += fmt.Sprintf(" · 旧turn口径 %.1f%% (%d/%d)", *old.ErrorRate, old.ErrorTurns, old.Turns)
			} else {
				summary += fmt.Sprintf(" · 旧turn口径 N/A (%d turns · 缺诊断)", old.Turns)
			}
		}
		return summary + slow
	}
	if health.Turns == 0 {
		return "暂无样本 (0)" + slow
	}
	if health.ErrorRate == nil {
		if health.Errors > 0 {
			rate := 100 * float64(health.Errors) / float64(health.Turns)
			return fmt.Sprintf("错误率 **%.1f%%** (%d/%d · 缺排队探针)", rate, health.Errors, health.Turns) + slow
		}
		return fmt.Sprintf("错误率 N/A (0/%d · 缺排队探针)", health.Turns) + slow
	}
	summary := fmt.Sprintf("错误率 **%.1f%%** (%d/%d)", *health.ErrorRate, health.ErrorTurns, health.Turns)
	var signals []string
	for _, item := range []struct {
		name  string
		count int64
	}{
		{"fair_share", health.FairShare},
		{"queue", health.Queue},
		{"http", health.HTTP},
		{"timeout", health.Timeouts},
		{"quota", health.Quota},
		{"reconnect", health.Reconnect},
		{"other", health.Other},
	} {
		if item.count > 0 {
			signals = append(signals, fmt.Sprintf("%s %d", item.name, item.count))
		}
	}
	if len(signals) > 0 {
		summary += " · " + strings.Join(signals, " · ")
	}
	return summary + slow
}

func SlowWaitHint(health Health) string {
	if health.SlowWaitCount > 0 || health.PeakWait >= 90 {
		return fmt.Sprintf("偏慢(峰值 %.0fs · >45s×%d)", health.PeakWait, health.SlowWaitCount)
	}
	return ""
}

func CodexSlowWait(models []ModelHealth) string {
	var waits Health
	for _, health := range models {
		if health.Runner == "codex" && health.Provider == "auto" {
			waits.PeakWait = max(waits.PeakWait, health.PeakWait)
			waits.SlowWaitCount += health.SlowWaitCount
		}
	}
	if hint := SlowWaitHint(waits); hint != "" {
		return "Codex 慢步：" + hint + "（跨来源回合，不归因单一上游）"
	}
	return ""
}

func formatTimerInterval(seconds int64) string {
	if seconds <= 0 {
		return ""
	}
	if seconds%3600 == 0 {
		return fmt.Sprintf("%dh", seconds/3600)
	}
	if seconds%60 == 0 {
		return fmt.Sprintf("%dm", seconds/60)
	}
	return fmt.Sprintf("%ds", seconds)
}

func RenderCard(state Snapshot, roomID, consoleURL string) map[string]any {
	return RenderCardView(state, roomID, consoleURL, "10m", false)
}

func RenderCardView(state Snapshot, roomID, consoleURL, bucket string, refreshing bool) map[string]any {
	models, modelTitle := state.Models10m, "模型 · 最近 10 分钟"
	if bucket == "24h" {
		models, modelTitle = state.Models24h, "模型 · 最近 24h（分钟桶）"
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
	limit := state.DisplayLimit
	if limit <= 0 {
		limit = DefaultDisplayLimit
	}
	var displaySource []Room
	if selected.Kind == "concierge" {
		displaySource = state.Rooms
	} else {
		displaySource = []Room{selected}
	}
	rooms, hidden := VisibleRooms(displaySource, limit)
	if selected.Kind != "concierge" {
		rooms, hidden = PrioritizeRooms([]Room{selected}), 0
	}
	var summaryLines []string
	counts := [4]int{}
	for _, room := range displaySource {
		if priority := room.Priority(); priority < len(counts) {
			counts[priority]++
		}
	}
	if refreshing {
		summaryLines = append(summaryLines, "**⏳ 正在刷新全部状态…**")
	}
	if selected.Kind == "concierge" {
		summaryLines = append(summaryLines, fmt.Sprintf("🚨 %d · 🙋 %d · 🟢 %d · ⏸️ %d",
			counts[0], counts[1], counts[2], counts[3]))
	} else {
		line := fmt.Sprintf("%s **%s**", selected.Icon(), escaped(selected.Name))
		if rc := selected.RoleCounts(); rc != "" {
			line += " · " + rc
		}
		summaryLines = append(summaryLines, line)
		if selected.Progress != nil && selected.Progress.Summary != "" {
			at := time.UnixMilli(selected.Progress.UpdatedAt).In(time.FixedZone("CST", 8*3600)).Format("15:04")
			summaryLines = append(summaryLines, "最新进展："+escaped(selected.Progress.Summary)+" ("+at+")")
		}
	}
	if len(state.Nodes) > 0 {
		nodeParts := make([]string, 0, len(state.Nodes))
		for _, node := range state.Nodes {
			if node.State == "Ready" {
				part := fmt.Sprintf("%s 🟢 在线 (%d running)", escaped(node.Name), node.ActiveTurns)
				if node.Draining {
					part += " <font color='grey'>升级排空中</font>"
				} else if node.Version != "" && state.Hub.Version != "" && state.Hub.Version != "dev" && node.Version != state.Hub.Version {
					part += " <font color='grey'>版本待同步</font>"
				}
				nodeParts = append(nodeParts, part)
			} else {
				since := "未连接"
				if node.StateChangedAt != nil {
					since = node.StateChangedAt.In(time.FixedZone("CST", 8*3600)).Format("15:04")
				}
				part := fmt.Sprintf("%s 🔴 离线 (%s)", escaped(node.Name), since)
				nodeParts = append(nodeParts, part)
			}
		}
		summaryLines = append(summaryLines, nodeParts...)
	}
	if !state.Hub.WSConnected && state.Hub.PID > 0 {
		summaryLines = append(summaryLines, "⚠️ 飞书 WS 未连接")
	}
	summary := strings.Join(summaryLines, "\n")
	elements := []any{map[string]any{"tag": "column_set", "flex_mode": "none", "columns": []any{
		map[string]any{"tag": "column", "width": "weighted", "weight": 1,
			"background_style": "blue-50", "padding": "8px", "elements": []any{cardText(summary)}}}}}
	roomLines := []string{}
	for _, room := range rooms {
		if room.Status == "closed" {
			continue
		}
		var activeLines []string
		for _, role := range room.Roles {
			status := role.State()
			if status == "Idle" && !role.Queued() && !role.Scheduled() {
				continue
			}
			var tags []string
			queuedCount := 0
			for _, turn := range role.Turns {
				if turn.Phase == "Queued" {
					queuedCount++
				}
			}
			if status == "Error" {
				tags = append(tags, "Error")
			} else if status == "Idle" && queuedCount > 0 {
				tags = append(tags, fmt.Sprintf("排队 +%d", queuedCount))
			} else if role.Running() && queuedCount > 0 {
				tags = append(tags, fmt.Sprintf("运行中 · 排队 +%d", queuedCount))
			}
			if role.Scheduled() {
				if iv := formatTimerInterval(role.TimerInterval); iv != "" {
					tags = append(tags, "定时 "+iv)
				} else {
					tags = append(tags, "定时")
				}
			}
			tag := ""
			if len(tags) > 0 {
				tag = strings.Join(tags, " · ") + " · "
			}
			provider, modelName := role.Provider, role.Model
			if role.ActiveProvider != "" {
				provider = role.ActiveProvider
				if role.ActiveModel != "" {
					modelName = role.ActiveModel
				}
			}
			activeLines = append(activeLines, fmt.Sprintf("<font color='grey'>　└ %s · %s%s</font>",
				escaped(role.ID), tag, escaped(FormatModelLabel(role.Runner, provider, modelName))))
		}
		rc := room.RoleCounts()
		var line string
		if room.Priority() >= 3 {
			line = fmt.Sprintf("<font color='grey'>%s %s</font>", room.Icon(), escaped(room.Name))
		} else {
			line = fmt.Sprintf("%s **%s**", room.Icon(), escaped(room.Name))
		}
		if rc != "" {
			line += " · " + rc
		}
		if len(activeLines) > 0 {
			line += "\n" + strings.Join(activeLines, "\n")
		}
		roomLines = append(roomLines, line)
	}
	roomPanels := []any{}
	if len(roomLines) == 0 {
		roomPanels = append(roomPanels, cardText("暂无活跃任务"))
	} else {
		roomPanels = append(roomPanels, cardText(strings.Join(roomLines, "\n")))
	}
	if hidden > 0 {
		roomPanels = append(roomPanels, cardText(fmt.Sprintf("<font color='grey'>另有 %d 个已完工/暂停任务，见 Web 控制台</font>", hidden)))
	}
	roomSummary := []string{}
	for priority, icon := range []string{"🚨", "🙋", "🟢"} {
		if counts[priority] > 0 {
			roomSummary = append(roomSummary, fmt.Sprintf("%s %d", icon, counts[priority]))
		}
	}
	if len(roomSummary) == 0 {
		roomSummary = append(roomSummary, "0 活跃")
	}
	elements = append(elements, panel("任务房间 · "+strings.Join(roomSummary, " · "), false, roomPanels))
	modelLines := []string{}
	for _, health := range models {
		if health.Runner == "codex" && health.Provider == "auto" && health.Requests == 0 && SlowWaitHint(health.Health) != "" {
			continue
		}
		modelLines = append(modelLines, fmt.Sprintf("**%s** · %s", escaped(modelLabel(health)), ModelMetrics(health)))
	}
	if note := CodexSlowWait(models); note != "" {
		modelLines = append(modelLines, note)
	}
	if len(modelLines) == 0 {
		modelLines = append(modelLines, "— (0/0)")
	}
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
	elements = append(elements, panel(modelTitle, false, []any{modelTabs, cardText(strings.Join(modelLines, "\n"))}))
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
