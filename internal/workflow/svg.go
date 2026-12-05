package workflow

import (
	"fmt"
	"html"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func Layers(spec model.WorkflowSpec) [][]model.WorkflowNode {
	order, err := TopoOrder(spec)
	if err != nil {
		return nil
	}
	depths := make(map[string]int)
	var layers [][]model.WorkflowNode
	for _, node := range order {
		for _, parent := range node.DependsOn {
			depths[node.ID] = max(depths[node.ID], depths[parent]+1)
		}
		for len(layers) <= depths[node.ID] {
			layers = append(layers, nil)
		}
	}
	for _, node := range spec.Nodes {
		layers[depths[node.ID]] = append(layers[depths[node.ID]], node)
	}
	return layers
}

func MaxParallel(spec model.WorkflowSpec) int {
	width := 0
	for _, layer := range Layers(spec) {
		width = max(width, len(layer))
	}
	return width
}

func RenderSVG(wf model.Workflow, live bool, turns []model.Turn, now time.Time) string {
	layers := Layers(wf.Spec)
	if len(layers) == 0 {
		return ""
	}
	boxWidth, boxHeight, gapX, gapY, titleLimit := 236, 56, 36, 44, 16
	if len(wf.Spec.Nodes) > 32 {
		boxWidth, boxHeight, gapX, gapY, titleLimit = 204, 46, 20, 24, 12
	}
	const maxColsPerRow = 8
	var rows [][]model.WorkflowNode
	for _, layer := range layers {
		for len(layer) > 0 {
			count := min(len(layer), maxColsPerRow)
			rows = append(rows, layer[:count])
			layer = layer[count:]
		}
	}
	layers = rows
	width := max(580, min(maxColsPerRow, MaxParallel(wf.Spec))*(boxWidth+gapX)-gapX+88)
	height := 32 + len(layers)*(boxHeight+gapY) - gapY + 36
	type point struct{ left, top int }
	positions := make(map[string]point)
	for depth, layer := range layers {
		left := (width - (len(layer)*(boxWidth+gapX) - gapX)) / 2
		for index, node := range layer {
			positions[node.ID] = point{left + index*(boxWidth+gapX), 32 + depth*(boxHeight+gapY)}
		}
	}
	active := make(map[string]model.Turn)
	for _, turn := range turns {
		active[turn.TurnID] = turn
	}
	var svg strings.Builder
	fmt.Fprintf(&svg, `<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d">`, width, height, width, height)
	svg.WriteString(`<defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto"><path d="M0 1L9 5L0 9Z" fill="#64748b"/></marker><marker id="bounce" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto"><path d="M0 1L9 5L0 9Z" fill="#d97706"/></marker></defs>`)
	svg.WriteString(`<style>text{font-family:"Noto Sans CJK SC",system-ui,sans-serif;fill:#1e293b}.head{font-size:13px;font-weight:700}.meta{font-size:11px;fill:#475569}.edge{fill:none;stroke:#94a3b8;stroke-width:1.5;marker-end:url(#arr)}.bounce{fill:none;stroke:#d97706;stroke-width:1.5;stroke-dasharray:5 4;marker-end:url(#bounce)}</style>`)
	fmt.Fprintf(&svg, `<rect width="%d" height="%d" fill="#f8fafc"/>`, width, height)
	for _, node := range wf.Spec.Nodes {
		target := positions[node.ID]
		for _, parent := range node.DependsOn {
			source := positions[parent]
			if target.top-source.top > boxHeight+gapY {
				fmt.Fprintf(&svg, `<path class="edge" d="M%d %dV%dH%dV%dH%dV%d"/>`,
					source.left+boxWidth/2, source.top+boxHeight, source.top+boxHeight+gapY/2,
					source.left+boxWidth+gapX/2, target.top-gapY/2, target.left+boxWidth/2, target.top-2)
			} else {
				fmt.Fprintf(&svg, `<path class="edge" d="M%d %dV%dH%dV%d"/>`, source.left+boxWidth/2, source.top+boxHeight,
					target.top-gapY/2, target.left+boxWidth/2, target.top-2)
			}
		}
		for index, parent := range node.RetryTo {
			source := positions[parent]
			offset := 14 + index*10
			if source.left == target.left {
				fmt.Fprintf(&svg, `<path class="bounce" d="M%d %dH%dV%dH%d"/>`, target.left+boxWidth, target.top+boxHeight/2,
					target.left+boxWidth+offset, source.top+boxHeight/2, source.left+boxWidth+2)
			} else {
				fmt.Fprintf(&svg, `<path class="bounce" d="M%d %dH%dV%dH%d"/>`, target.left, target.top+boxHeight/2,
					min(source.left, target.left)-offset, source.top+boxHeight/2, source.left-2)
			}
		}
	}
	for _, node := range wf.Spec.Nodes {
		position := positions[node.ID]
		fill, stroke, icon := "#e0f2fe", "#94a3b8", ""
		if node.Role == "coordinator" || node.HumanGate {
			fill = "#ede9fe"
		} else if strings.Contains(node.Role, "review") || strings.Contains(node.Role, "audit") {
			fill, stroke = "#fff7ed", "#d97706"
		}
		metadata := node.Role
		state := wf.State.Nodes[node.ID]
		if live {
			if state == nil {
				state = &model.WorkflowNodeState{Status: model.NodePending}
			}
			fill, stroke, icon = "#ffffff", "#cbd5e1", "○ "
			switch state.Status {
			case model.NodeDone:
				fill, stroke, icon = "#dcfce7", "#16a34a", "✓ "
			case model.NodeRunning:
				if turn := active[state.ActiveTurnID]; turn.Phase == model.Running {
					fill, stroke, icon = "#dbeafe", "#2563eb", "● "
					metadata += fmt.Sprintf(" · %dm", max(0, int(now.Sub(time.UnixMilli(turn.CreatedAt)).Minutes())))
				} else {
					metadata += " · 排队中"
				}
			case model.NodeWaitingGate:
				fill, stroke, icon = "#ede9fe", "#7c3aed", "◆ "
			case model.NodeFailed:
				fill, stroke, icon = "#fee2e2", "#dc2626", "× "
			case model.NodeSkipped:
				fill, stroke, icon = "#f1f5f9", "#94a3b8", "↷ "
			}
			retries := max(0, state.Attempts-1)
			if state.Status == model.NodeRunning || state.Status == model.NodePending {
				retries = state.Attempts
			}
			if retries > 0 {
				metadata += fmt.Sprintf(" · 重试%d/%d", retries, node.MaxRetries+state.ExtraRetries)
			}
			if state.Bounces > 0 {
				limit := node.MaxBounces
				if limit == 0 {
					limit = 3
				}
				metadata += fmt.Sprintf(" · 打回%d/%d", state.Bounces, limit)
			}
		}
		title := node.Title
		if title == "" {
			title = node.ID
		}
		label := icon + node.ID
		if len(wf.Spec.Nodes) > 32 {
			label = icon + Truncate(title, titleLimit)
		} else if title != node.ID {
			label += " · " + Truncate(title, titleLimit)
		}
		fmt.Fprintf(&svg, `<g id="%s"><rect x="%d" y="%d" width="%d" height="%d" rx="8" fill="%s" stroke="%s" stroke-width="1.5"/><text x="%d" y="%d" text-anchor="middle" class="head">%s</text><text x="%d" y="%d" text-anchor="middle" class="meta">%s</text></g>`,
			html.EscapeString(node.ID), position.left, position.top, boxWidth, boxHeight, fill, stroke,
			position.left+boxWidth/2, position.top+boxHeight/2-5, html.EscapeString(label),
			position.left+boxWidth/2, position.top+boxHeight-10, html.EscapeString(metadata))
	}
	svg.WriteString("</svg>\n")
	return svg.String()
}
