#!/usr/bin/env python3
"""Deterministic flat-style SVG/PNG renderer for any A2A WorkflowSpec JSON.

Style matches procurement-mock-service/docs/project/architecture.svg:
flat light canvas, subtle pastel role fills, 1.5px slate borders, orthogonal lines,
no drop shadows, no PPT bullet lists. Automatically lays out parallel nodes
side-by-side by topological layer so worker concurrency is immediately visible.
"""

from __future__ import annotations

import argparse
from collections import defaultdict, deque
import html
import json
from pathlib import Path
import subprocess
import sys


STATE_STYLE = {
    "done":         ("#dcfce7", "#16a34a", 1.8, "✓", "#166534"),
    "skipped":      ("#f1f5f9", "#94a3b8", 1.4, "↷", "#64748b"),
    "running":      ("#dbeafe", "#2563eb", 2.4, "●", "#1d4ed8"),
    "waiting_gate": ("#ede9fe", "#7c3aed", 2.2, "◆", "#6d28d9"),
    "failed":       ("#fee2e2", "#dc2626", 2.2, "×", "#b91c1c"),
    "pending":      ("#ffffff", "#cbd5e1", 1.3, "○", "#64748b"),
}


def node_visual(node: dict, nstate: dict | None) -> tuple[str, str, float, str, str]:
    if nstate is not None:
        st = nstate.get("status") or "pending"
        return STATE_STYLE.get(st, STATE_STYLE["pending"])
    fill, stroke = role_style(node["role"], bool(node.get("human_gate")))
    return fill, stroke, 1.5, "", "#1e293b"


ROLE_FILL = {
    "coordinator": "#ede9fe",  # soft purple
    "reviewer": "#fff7ed",     # soft amber
    "worker": "#e0f2fe",       # soft sky blue
}


def role_style(role: str, human_gate: bool) -> tuple[str, str]:
    if human_gate:
        return "#ede9fe", "#7c3aed"
    if role == "coordinator":
        return ROLE_FILL["coordinator"], "#94a3b8"
    if "review" in role or "audit" in role:
        return ROLE_FILL["reviewer"], "#d97706"
    return ROLE_FILL["worker"], "#94a3b8"


def compute_layers(nodes: list[dict]) -> tuple[list[list[dict]], dict[str, int]]:
    by_id = {n["id"]: n for n in nodes}
    indeg = {n["id"]: 0 for n in nodes}
    children: dict[str, list[str]] = defaultdict(list)
    for n in nodes:
        for dep in n.get("depends_on") or []:
            if dep not in by_id:
                raise ValueError(f"unknown dependency {dep!r} on node {n['id']!r}")
            indeg[n["id"]] += 1
            children[dep].append(n["id"])

    # Kahn topological sort + longest-path layer assignment
    q = deque([n["id"] for n in nodes if indeg[n["id"]] == 0])
    order: list[str] = []
    layer: dict[str, int] = {nid: 0 for nid in q}
    while q:
        nid = q.popleft()
        order.append(nid)
        for ch in children[nid]:
            layer[ch] = max(layer.get(ch, 0), layer[nid] + 1)
            indeg[ch] -= 1
            if indeg[ch] == 0:
                q.append(ch)
    if len(order) != len(nodes):
        raise ValueError("workflow spec contains a cycle")

    # Preserve input lane order within each layer (keeps parallel lanes aligned vertically!)
    max_layer = max(layer.values(), default=0)
    layers: list[list[dict]] = [[] for _ in range(max_layer + 1)]
    input_idx = {n["id"]: i for i, n in enumerate(nodes)}
    for nid in sorted(order, key=lambda x: (layer[x], input_idx[x])):
        layers[layer[nid]].append(by_id[nid])
    return layers, layer


def render_svg(data: dict) -> str:
    # Accept either bare WorkflowSpec ({nodes: [...]}) or full Workflow ({spec: {...}, state: {...}})
    if "spec" in data and isinstance(data["spec"], dict):
        spec = data["spec"]
        state = data.get("state") or {}
        state_nodes = state.get("nodes") or {}
        has_state = bool(state.get("activated"))
    else:
        spec = data
        state_nodes = {}
        has_state = False

    nodes = spec.get("nodes") or []
    if not nodes:
        raise ValueError("spec has no nodes")
    layers, layer_of = compute_layers(nodes)

    box_w = 236
    box_h = 56
    gap_x = 36
    gap_y = 44
    pad_x = 44
    pad_top = 68
    pad_bottom = 36

    max_cols = max(len(row) for row in layers)
    content_w = max_cols * box_w + max(0, max_cols - 1) * gap_x
    width = max(580, content_w + pad_x * 2)
    height = pad_top + len(layers) * box_h + max(0, len(layers) - 1) * gap_y + pad_bottom

    pos: dict[str, tuple[float, float]] = {}
    for row_idx, row in enumerate(layers):
        row_w = len(row) * box_w + max(0, len(row) - 1) * gap_x
        start_x = (width - row_w) / 2.0
        y = pad_top + row_idx * (box_h + gap_y)
        for col_idx, node in enumerate(row):
            x = start_x + col_idx * (box_w + gap_x)
            pos[node["id"]] = (x, y)

    title = spec.get("title") or f"Workflow DAG · {spec.get('template', 'custom')}"
    max_par = max(len(row) for row in layers)
    if has_state:
        done_cnt = sum(1 for n in nodes if (state_nodes.get(n["id"]) or {}).get("status") in ("done", "skipped"))
        run_cnt = sum(1 for n in nodes if (state_nodes.get(n["id"]) or {}).get("status") == "running")
        subtitle = f"进度 {done_cnt}/{len(nodes)} · 运行中 {run_cnt} · 最大并发度 {max_par}   |   ✓完成  ●运行中  ◆待拍板  ×失败  ○待执行"
    else:
        subtitle = f"{len(nodes)} 节点 · 最大并发度 {max_par} · 规划草案"

    parts: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{int(width)}" height="{int(height)}" '
        f'viewBox="0 0 {int(width)} {int(height)}">',
        '<defs>'
        '<marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto">'
        '<path d="M0 1L9 5L0 9Z" fill="#64748b"/>'
        '</marker>'
        '<marker id="arr-ok" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto">'
        '<path d="M0 1L9 5L0 9Z" fill="#16a34a"/>'
        '</marker>'
        '<marker id="arr-b" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto">'
        '<path d="M0 1L9 5L0 9Z" fill="#d97706"/>'
        '</marker>'
        '</defs>',
        '<style>'
        'text{font-family:"Noto Sans CJK SC",system-ui,sans-serif;fill:#1e293b}'
        '.t{font-size:18px;font-weight:700}'
        '.s{font-size:12px;fill:#64748b}'
        '.nh{font-size:13px;font-weight:700}'
        '.nr{font-size:11px;fill:#475569}'
        '.line{fill:none;stroke:#94a3b8;stroke-width:1.5;marker-end:url(#arr)}'
        '.line-ok{fill:none;stroke:#16a34a;stroke-width:1.8;marker-end:url(#arr-ok)}'
        '.bounce{fill:none;stroke:#d97706;stroke-width:1.3;stroke-dasharray:5 4;marker-end:url(#arr-b)}'
        '</style>',
        f'<rect width="{int(width)}" height="{int(height)}" fill="#f8fafc"/>',
        f'<text x="{pad_x}" y="30" class="t">{html.escape(title)}</text>',
        f'<text x="{pad_x}" y="49" class="s">{html.escape(subtitle)}</text>',
    ]

    # Forward dependency edges (green if source completed)
    for node in nodes:
        tx, ty = pos[node["id"]]
        tcx = tx + box_w / 2.0
        for dep in node.get("depends_on") or []:
            sx, sy = pos[dep]
            scx = sx + box_w / 2.0
            sy_bot = sy + box_h
            dep_done = has_state and (state_nodes.get(dep) or {}).get("status") in ("done", "skipped")
            cls = "line-ok" if dep_done else "line"
            if abs(scx - tcx) < 1.0 and layer_of[node["id"]] == layer_of[dep] + 1:
                parts.append(f'<path class="{cls}" d="M{scx:.1f} {sy_bot:.1f}V{ty - 2:.1f}"/>')
            else:
                mid_y = ty - gap_y / 2.0
                parts.append(
                    f'<path class="{cls}" d="M{scx:.1f} {sy_bot:.1f}V{mid_y:.1f}H{tcx:.1f}V{ty - 2:.1f}"/>'
                )

    # Optional review bounce-back edges
    for node in nodes:
        targets = node.get("retry_to") or []
        if isinstance(targets, str):
            targets = [targets]
        if not targets:
            continue
        sx, sy = pos[node["id"]]
        for idx, tid in enumerate(targets):
            if tid not in pos:
                continue
            tx, ty = pos[tid]
            offset = 14 + idx * 10
            if abs(sx - tx) < 1.0:
                rx = sx + box_w + offset
                parts.append(
                    f'<path class="bounce" d="M{sx + box_w:.1f} {sy + box_h/2:.1f}'
                    f'H{rx:.1f}V{ty + box_h/2:.1f}H{tx + box_w + 2:.1f}"/>'
                )
            else:
                lx = min(sx, tx) - offset
                parts.append(
                    f'<path class="bounce" d="M{sx:.1f} {sy + box_h/2:.1f}'
                    f'H{lx:.1f}V{ty + box_h/2:.1f}H{tx - 2:.1f}"/>'
                )

    # Nodes (flat panels colored by live state when active, or role when draft)
    for node in nodes:
        x, y = pos[node["id"]]
        nstate = state_nodes.get(node["id"]) if has_state else None
        fill, stroke, sw, icon, head_color = node_visual(node, nstate)
        label = node.get("title") or node["id"]
        if len(label) > 16:
            label = label[:15] + "…"
        head_text = f"{icon} {node['id']} · {label}" if icon else f"{node['id']} · {label}"

        meta_parts = [node["role"]]
        if nstate:
            st = nstate.get("status", "pending")
            if st == "running":
                meta_parts.append(nstate.get("elapsed") or "运行中")
            elif st == "waiting_gate":
                meta_parts.append("待拍板")
            elif st == "failed":
                meta_parts.append("失败")
            attempts = nstate.get("attempts", 0)
            retries = max(0, attempts - 1) if st == "done" else attempts
            if retries > 0 and node.get("max_retries", 0) > 0:
                meta_parts.append(f"重试{retries}/{node['max_retries']}")
            bounces = nstate.get("bounces", 0)
            if bounces > 0 and node.get("max_bounces", 0) > 0:
                meta_parts.append(f"打回{bounces}/{node['max_bounces']}")
        else:
            if node.get("human_gate"):
                meta_parts.append("human_gate")
            elif node.get("notify") == "milestone":
                meta_parts.append("milestone")
            if node.get("max_bounces"):
                meta_parts.append(f"打回≤{node['max_bounces']}")
        meta = " · ".join(meta_parts)

        parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{box_w}" height="{box_h}" rx="8" '
            f'fill="{fill}" stroke="{stroke}" stroke-width="{sw}"/>'
        )
        parts.append(
            f'<text x="{x + box_w/2:.1f}" y="{y + 23:.1f}" text-anchor="middle" class="nh" '
            f'fill="{head_color}">{html.escape(head_text)}</text>'
        )
        parts.append(
            f'<text x="{x + box_w/2:.1f}" y="{y + 42:.1f}" text-anchor="middle" class="nr">'
            f'{html.escape(meta)}</text>'
        )

    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def render_png(svg_text: str, out_png: Path) -> None:
    out_png = out_png.resolve()
    tmp_svg = out_png.with_suffix(".svg")
    tmp_svg.write_text(svg_text, encoding="utf-8")
    code = (
        "import resvg_py, pathlib, sys; "
        "p = pathlib.Path(sys.argv[1]); o = pathlib.Path(sys.argv[2]); "
        "o.write_bytes(resvg_py.svg_to_bytes(p.read_text(encoding='utf-8'), zoom=2, font_files=["
        "'/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc',"
        "'/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc']))"
    )
    subprocess.run(
        [
            "uv", "run", "--no-project",
            "--index-url", "https://bytedpypi.byted.org/simple",
            "--with", "resvg-py",
            "python3", "-c", code, str(tmp_svg), str(out_png),
        ],
        cwd="/tmp",
        check=True,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Render WorkflowSpec JSON to flat SVG/PNG")
    parser.add_argument("--spec", required=True, help="Path to WorkflowSpec JSON")
    parser.add_argument("--out", required=True, help="Output PNG path")
    args = parser.parse_args()
    spec = json.loads(Path(args.spec).read_text(encoding="utf-8"))
    svg_text = render_svg(spec)
    render_png(svg_text, Path(args.out))
    print(f"OK: {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
