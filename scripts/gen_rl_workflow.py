#!/usr/bin/env python3
"""Generate deterministic RL WorkflowSpec JSON using only the standard library."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys


HUB_MAX_NODES = 128
CASE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,15}\Z")
GOLDEN_RULE = (
    "Never set rubric-count, type-ratio, pass/fail-count or add/delete quotas; "
    "derive atomic checks only from real business requirements. "
)
READONLY = (
    "Read all worktrees without writes; use PYTHONDONTWRITEBYTECODE=1 python3 -B "
    "and keep caches and outputs in your own write scope. "
)


def generate_workflow(cases: list[str], mode: str = "release", lanes: int = 3) -> dict:
    """Return a complete WorkflowSpec before optional case-group splitting."""
    if not cases or any(not isinstance(case, str) or not CASE_ID.fullmatch(case) for case in cases):
        raise ValueError("cases must contain 1..N IDs of 1..16 ASCII letters, digits, '_' or '-'")
    if len({case.casefold() for case in cases}) != len(cases):
        raise ValueError("case IDs must be unique (case-insensitive)")
    if mode not in ("release", "explore"):
        raise ValueError("mode must be release or explore")
    if type(lanes) is not int or lanes < 1:
        raise ValueError("lanes must be a positive integer")
    lanes = min(lanes, len(cases))
    nodes: list[dict] = []

    def add(
        node_id: str,
        title: str,
        role: str,
        dependencies: list[str],
        prompt: str,
        *,
        retry_to: tuple[str, ...] = (),
        human_gate: bool = False,
        retries: int = 2,
        milestone: bool = False,
    ) -> None:
        node = {
            "id": node_id,
            "title": title,
            "role": role,
            "depends_on": dependencies,
            "max_retries": retries,
            "max_bounces": 3,
            "notify": "milestone" if milestone else "silent",
            "human_gate": human_gate,
            "prompt": prompt,
        }
        if retry_to:
            node["retry_to"] = list(retry_to)
        nodes.append(node)

    add(
        "plan", "范围、写域与轨道确认", "coordinator", [],
        GOLDEN_RULE + f"Mode={mode}; cases={','.join(cases)}; executor lanes={lanes}. "
        "Load the business skill and A2A playbook. Bind real case paths, isolated "
        "worktrees, evidence versions and exclusive write scopes before dispatch. "
        "Keep worker-auditor active for code checks and reverse review of decisions. "
        "Do not mark missing gates as done or skip them. "
        + ("Record explicit user authorization for 1-roll exploration and deferred QC; "
           "this track cannot merge or enter the case pool."
           if mode == "explore" else "Use all release gates and independent non-GPT review."),
        retries=1, milestone=True, human_gate=mode == "explore",
    )
    lane_tail: dict[int, str] = {}
    final_nodes: list[str] = []
    for index, case in enumerate(cases, 1):
        prefix = f"case{index}"
        lane = (index - 1) % lanes + 1
        executor = f"worker-exec-{lane}"
        context = f"Case {case}, lane {lane}. " + GOLDEN_RULE
        review = context + READONLY + (
            "Write only review/round-N/; return reports, rewrites/ and "
            "rewrites-sha256.json plus independently validated schema 2.0 QC evidence "
            "to Coordinator. Never modify executor worktrees or approve your own drafts. "
            "Coordinator verifies validate_scope_result.py exit=0 before authorizing copy-back. "
            "Return the case, stage, snapshot and QC paths in your result; the DAG "
            "schedules Coordinator verification separately. DAG completion is not approval. "
        )
        dependencies = ["plan"]
        if lane in lane_tail:
            dependencies.append(lane_tail[lane])
        add(
            f"{prefix}_s12", f"{case} S1/S2 立项与题面初态", executor, dependencies,
            context + "Scope real system writes and construct task, materials and initial state. "
            "Validate the case, then freeze this case snapshot for independent review. "
            "Do not implement S3 before its dependencies pass.",
        )
        previous = f"{prefix}_s12"
        if mode == "release":
            add(
                f"{prefix}_s2r", f"{case} S2R 题面审改与QC", "worker-reviewer", [previous],
                review + f"Perform S2R leakage checks, non-GPT rewriting and question QC. "
                f"On rejection emit NODE_RETRY: {prefix}_s12 with file-level evidence.",
                retry_to=(previous,), retries=1,
            )
            previous = f"{prefix}_s2r"
            add(
                f"{prefix}_s2_decide", f"{case} S2R 总控核验", "coordinator", [previous],
                context + "Run validate_scope_result.py on the exact S2R snapshot and QC evidence; "
                "require exit=0 and record the version-bound copy-back decision in decisions.md. "
                f"On invalid review emit NODE_RETRY: {prefix}_s2r; "
                f"on source defects emit NODE_RETRY: {prefix}_s12. Never wait in place.",
                retry_to=(previous, f"{prefix}_s12"), retries=1,
            )
            previous = f"{prefix}_s2_decide"
        add(
            f"{prefix}_s3", f"{case} S3 判据与S2锁版", executor, [previous],
            context + (
                "First copy every approved S2 rewrite byte-for-byte, verify rewrites-sha256.json "
                "and rerun native --validate-case/tests; missing approval or mismatched hashes block S3. "
                if mode == "release" else "S2R is explicitly deferred; retain that fact in all evidence. "
            ) + "Implement equal-weight atomic rubrics and sources in task-view/, then freeze "
            "the case. Do not run S4 or S5 in this node.",
        )
        previous = f"{prefix}_s3"
        if mode == "release":
            add(
                f"{prefix}_s3r", f"{case} S3R 判据审改与QC", "worker-reviewer", [previous],
                review + f"Perform non-GPT rubric rewriting, rubrics QC and readability review. "
                f"On rejection emit NODE_RETRY: {prefix}_s3; do not modify S2.",
                retry_to=(previous,), retries=1,
            )
            add(
                f"{prefix}_s3_decide", f"{case} S3R 总控核验", "coordinator", [f"{prefix}_s3r"],
                context + "Run validate_scope_result.py on the exact S3R snapshot and QC evidence; "
                "require exit=0 and record the version-bound copy-back decision in decisions.md. "
                f"On invalid review emit NODE_RETRY: {prefix}_s3r; "
                f"on source defects emit NODE_RETRY: {prefix}_s3. Never wait in place.",
                retry_to=(f"{prefix}_s3r", f"{prefix}_s3"), retries=1,
            )
            add(
                f"{prefix}_s3_lock", f"{case} S3R 定稿回写核验", executor, [f"{prefix}_s3_decide"],
                context + "After Coordinator approval, copy all S3R rewrites byte-for-byte, "
                "verify rewrites-sha256.json and run native --validate-case/tests. "
                "Record the exact snapshot digest for Auditor; no S4 execution yet. "
                f"On mismatch stop and return NODE_RETRY: {prefix}_s3 with evidence.",
                retry_to=(f"{prefix}_s3",),
            )
            previous = f"{prefix}_s3_lock"
        add(
            f"{prefix}_codecheck", f"{case} S4前代码快检门禁", "worker-auditor", [previous],
            context + READONLY + "Write only audit/. Independently inspect the actual "
            "post-copy-back code/initial state for leakage, defensive false positives, AF-01..AF-08 "
            "and reverse-audit Coordinator decisions against the Golden Rule. "
            "Return per-case PASS/REJECT with snapshot digest (typically 3-5 minutes). "
            "This gate is mandatory even in explore mode and never substitutes for S3R. "
            "Include case, snapshot, severity and audit path in the result; never dispatch other roles. "
            f"On rejection emit NODE_RETRY: {prefix}_s3. Any later material change invalidates PASS.",
            retry_to=(f"{prefix}_s3",), retries=1,
        )
        add(
            f"{prefix}_s4", f"{case} S4 原生双控硬门", executor, [f"{prefix}_codecheck"],
            context + "Require Auditor PASS for this exact snapshot and approved S3R copy-back "
            "(S3R may only be deferred in authorized explore mode). Package the immutable image, "
            "run native Oracle=1.0 / Noop=0.0 with zero missing evaluations and no value=null. "
            "Record image, case/rubric digests, control evidence and expected chains. "
            "Do not complete this node on failed controls and never run paid S5 here. "
            "Code/initial-state changes, including solve.py fixes, invalidate prior audit: "
            f"emit NODE_RETRY: {prefix}_codecheck and rerun controls.",
            retry_to=(f"{prefix}_codecheck",),
        )
        rolls = "at least 2 independent fresh rolls per model" if mode == "release" else "1 roll per model"
        add(
            f"{prefix}_s5", f"{case} S5 模型实测与归因", executor, [f"{prefix}_s4"],
            context + f"Verify exact-version S4 evidence before model calls. Run {rolls}. "
            "Never use skip-completed as a second roll, mix images or count infrastructure "
            "failures as zero scores. Record original scores, attribution and source-grounded "
            "diagnosis for inverted gaps or unexpectedly low strong-model scores. "
            f"If S4 evidence is stale emit NODE_RETRY: {prefix}_s4, not a successful result. "
            + ("Label every result '1-roll 摸底期（非正式准出）'; no release or case-pool update."
               if mode == "explore" else "Return the complete frozen evidence to independent S5R."),
            retry_to=(f"{prefix}_s4",),
        )
        final = f"{prefix}_s5"
        if mode == "release":
            add(
                f"{prefix}_s5r", f"{case} S5R 盲审与质量准出", "worker-reviewer", [final],
                review + "Blind-review all card fields and original reward evidence; apply the "
                "business skill's case-level <=5% misjudgment rule and same-version release criteria. "
                "Quality-passing high weak-model scores remain in table one with hardening advice; "
                "table two is only real defects or pending decisions. Draft catalog updates only "
                f"in review/. Attribution defects: NODE_RETRY: {prefix}_s5; "
                f"rubric defects: NODE_RETRY: {prefix}_s3.",
                retry_to=(final, f"{prefix}_s3"), retries=1, milestone=True,
            )
            final = f"{prefix}_s5r"
        lane_tail[lane] = final
        final_nodes.append(final)
    add(
        "release" if mode == "release" else "explore_summary",
        "正式准出与人工验收" if mode == "release" else "摸底汇总（非正式准出）",
        "coordinator", final_nodes,
        GOLDEN_RULE + "Publish actual evidence links and use the mobile reporting contract. "
        + ("Verify all independent gates, then request human release approval; do not self-approve, "
           "merge or update the case pool without authorization."
           if mode == "release" else
           "Report only 1-roll exploratory findings and missing gates. No merge or case-pool update. "
           "Release requires S2R/S3R copy-back, renewed audit/S4, >=2 fresh rolls and S5R."),
        retries=0, milestone=True, human_gate=mode == "release",
    )
    return {
        "template": f"rl-case-creator-{mode}",
        "title": f"出题流水线：{len(cases)}题 / {lanes}路 / {mode}",
        "max_bounces": 3,
        "nodes": nodes,
    }


def generate_stages(
    cases: list[str], mode: str = "release", lanes: int = 3,
    split_stages: str = "auto", max_nodes: int = HUB_MAX_NODES,
) -> list[dict]:
    spec = generate_workflow(cases, mode, lanes)
    if split_stages not in ("auto", "none") or not 1 <= max_nodes <= HUB_MAX_NODES:
        raise ValueError("split-stages must be auto/none; max-nodes-per-stage must be 1..128")
    if len(spec["nodes"]) <= max_nodes:
        return [spec]
    if split_stages == "none":
        raise ValueError(f"{len(spec['nodes'])} nodes exceed the stage limit ({max_nodes})")
    cases_per_stage = (max_nodes - 2) // (11 if mode == "release" else 5)
    if cases_per_stage < min(lanes, len(cases)):
        raise ValueError("stage limit is too small to preserve all parallel lanes")
    count = (len(cases) + cases_per_stage - 1) // cases_per_stage
    if count > 16:
        raise ValueError("workflow requires more than 16 stages")
    size, extra = divmod(len(cases), count)
    if size < min(lanes, len(cases)):
        raise ValueError("stage limit cannot preserve all parallel lanes")
    stages, offset = [], 0
    for index in range(count):
        length = size + (index >= count - extra)
        stage = generate_workflow(cases[offset:offset + length], mode, lanes)
        stage["checkpoint"] = index < count - 1
        stages.append(stage)
        offset += length
    return stages


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", required=True, help="Comma-separated real case IDs")
    parser.add_argument("--mode", choices=("release", "explore"), default="release")
    parser.add_argument("--lanes", type=int, default=3, help="Concurrent executor worktrees (K)")
    parser.add_argument("--out", type=Path, help="Output JSON file; default: stdout")
    parser.add_argument("--split-stages", choices=("auto", "none"), default="auto")
    parser.add_argument("--max-nodes-per-stage", type=int, default=HUB_MAX_NODES)
    args = parser.parse_args(argv)
    try:
        stages = generate_stages(
            [case.strip() for case in args.cases.split(",")], args.mode, args.lanes,
            args.split_stages, args.max_nodes_per_stage,
        )
    except ValueError as error:
        parser.error(str(error))
    output = stages[0] if len(stages) == 1 else {
        "stages": [{"workflow_id": f"stage-{index}", "spec": stage}
                   for index, stage in enumerate(stages, 1)]
    }
    text = json.dumps(output, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        if len(stages) == 1 and not args.out.is_dir():
            args.out.write_text(text, encoding="utf-8")
        else:
            directory = args.out.is_dir() or not args.out.suffix
            if directory:
                args.out.mkdir(parents=True, exist_ok=True)
            for index, stage in enumerate(stages, 1):
                path = (args.out / f"stage-{index}.json" if directory else
                        args.out.with_name(f"{args.out.stem}-stage-{index}.json"))
                path.write_text(json.dumps(stage, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    else:
        print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
