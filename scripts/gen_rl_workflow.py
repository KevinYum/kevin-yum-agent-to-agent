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
    "Never merge rubric criteria (AF-03) or deliberately split them into padded checks "
    "based on model scores or metrics, including during rework. "
)
READONLY = (
    "Read all worktrees without writes; use PYTHONDONTWRITEBYTECODE=1 python3 -B "
    "and keep caches and outputs in your own write scope. "
)


def generate_workflow(
    cases: list[str], mode: str = "release", lanes: int = 3,
    reviewers: int = 2, auditors: int = 2, entry: str = "s2", ship_gate: str = "per-case",
) -> dict:
    """Return a complete WorkflowSpec before optional case-group splitting."""
    if not cases or any(not isinstance(case, str) or not CASE_ID.fullmatch(case) for case in cases):
        raise ValueError("cases must contain 1..N IDs of 1..16 ASCII letters, digits, '_' or '-'")
    if len({case.casefold() for case in cases}) != len(cases):
        raise ValueError("case IDs must be unique (case-insensitive)")
    if mode not in ("release", "explore", "rework"):
        raise ValueError("mode must be release, explore or rework")
    if entry not in ("s2", "s3", "s4", "s5") or (mode != "rework" and entry != "s2"):
        raise ValueError("entry must be s2/s3/s4/s5; only rework may start after s2")
    if ship_gate not in ("per-case", "preapproved"):
        raise ValueError("ship-gate must be per-case or preapproved")
    for name, count in (("lanes", lanes), ("reviewers", reviewers), ("auditors", auditors)):
        if type(count) is not int or count < 1:
            raise ValueError(f"{name} must be a positive integer")
    lanes = min(lanes, len(cases))
    actual_reviewers = min(reviewers, len(cases))
    actual_auditors = min(auditors, len(cases))
    shipping = mode != "explore"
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
        GOLDEN_RULE + f"Mode={mode}; entry={entry}; cases={','.join(cases)}; executor lanes={lanes}; "
        + (f"reviewers={actual_reviewers}; auditors={actual_auditors}; ship-gate={ship_gate}. "
           if shipping else f"auditors={actual_auditors}. ")
        + "Load the business skill and A2A playbook. Attach executors to lightweight lanes/exec-N/ "
        "control directories, not a shared lane worktree. Bind each case's own worktree, branch "
        "and frozen S2/S3/S5 commits; keep one writer per case, hand off a frozen commit before "
        "changing tracks. Bind existing approved evidence for stages before the rework entry. "
        "Keep release/rework/explore in separate rooms or explicitly partitioned executor pools. "
        + ("Attach worker-reviewer-1..R to review/rev-N/ and worker-auditor-1..A to audit/aud-N/. "
           if shipping else "Attach worker-auditor-1..A to audit/aud-N/. ")
        + "Keep worker-auditor-patrol in audit/patrol/ on a separate 15m slot. "
        "Do not mark missing gates as done or skip them. "
        + ("Record explicit user authorization for 1-roll exploration and deferred QC; "
           "this track cannot merge or enter the case pool."
           if not shipping else
           "Attach worker-shipper to ship/ for serial per-case delivery, not an executor slot. "
           "Use all release gates and independent non-GPT review. "
           + ("Record explicit user preauthorization to auto-merge each S5R-qualified case "
              "and update the case pool, without waiting for the batch."
              if ship_gate == "preapproved" else "Request separate human shipping approval per case.")),
        retries=1, milestone=True, human_gate=not shipping or ship_gate == "preapproved",
    )
    final_nodes: list[str] = []
    for index, case in enumerate(cases, 1):
        prefix = f"c_{case.lower()}"
        lane = (index - 1) % lanes + 1
        executor = f"worker-exec-{lane}"
        reviewer_number = (index - 1) % actual_reviewers + 1
        auditor_number = (index - 1) % actual_auditors + 1
        reviewer = f"worker-reviewer-{reviewer_number}"
        auditor = f"worker-auditor-{auditor_number}"
        review_root = f"review/rev-{reviewer_number}/case-{case}"
        context = (
            f"Case {case}, lane {lane}; executor control directory lanes/exec-{lane}/; "
            f"exclusive case worktree worktrees/case-{case}, branch rl/{mode}/case-{case}. "
            "Executor writes only this case; freeze S2/S3/S5 commits for read-only review, "
            "then release the lane to other cases. NODE_RETRY resets this case's subtree only; "
            "never edit, reset or mix another case's git changes. " + GOLDEN_RULE
        )
        review = context + READONLY + (
            "Return reports, rewrites/ and "
            "rewrites-sha256.json plus independently validated schema 2.0 QC evidence "
            "to Coordinator. Never modify executor worktrees or approve your own drafts. "
            "Coordinator verifies validate_scope_result.py exit=0 before authorizing copy-back. "
            "Return the case, stage, snapshot and QC paths in your result; the DAG "
            "schedules Coordinator verification separately. DAG completion is not approval. "
        )
        previous = "plan"
        if entry == "s2":
            add(
                f"{prefix}_s12", f"{case} S1/S2 立项与题面初态", executor, [previous],
                context + "Scope real system writes and construct task, materials and initial state. "
                "Corpus Enrich is mandatory for authoring and hardening: use real local "
                "external_corpus_mining/ material to build rich-format enterprise procurement "
                "originals (.xlsx/.docx/.pdf/.eml) and multi-entity system-state interactions. "
                "Never substitute thin cards or a few hand-written lines for business originals. "
                "Validate the case, then freeze this case snapshot for independent review. "
                "Do not implement S3 before its dependencies pass.",
            )
            previous = f"{prefix}_s12"
            if shipping:
                add(
                    f"{prefix}_s2r", f"{case} S2R 题面审改与QC", reviewer, [previous],
                    review + f"Write only {review_root}/s2r/round-N/. "
                    "Perform S2R leakage checks, non-GPT rewriting and question QC. "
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
        if entry in ("s2", "s3"):
            add(
                f"{prefix}_s3", f"{case} S3 判据与S2锁版", executor, [previous],
                context + (
                    "First copy every approved S2 rewrite byte-for-byte, verify rewrites-sha256.json "
                    "and rerun native --validate-case/tests; missing approval or mismatched hashes block S3. "
                    if shipping else "S2R is explicitly deferred; retain that fact in all evidence. "
                ) + "For rework entry=s3 use the approved frozen S2 handoff; task changes require "
                "returning to entry=s2. Ground each business check in the approved rich-format "
                "originals (.xlsx/.docx/.pdf/.eml) sourced from external_corpus_mining/, not thin cards "
                "or a few hand-written lines. Implement equal-weight atomic rubrics and sources in task-view/, "
                "then freeze the case. Do not run S4 or S5 in this node.",
            )
            previous = f"{prefix}_s3"
        if shipping and entry in ("s2", "s3"):
            add(
                f"{prefix}_s3r", f"{case} S3R 判据审改与QC", reviewer, [previous],
                review + f"Write only {review_root}/s3r/round-N/. "
                "Perform non-GPT rubric rewriting, rubrics QC and readability review. "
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
        if entry == "s4":
            add(
                f"{prefix}_s4_fix", f"{case} S4 环境与代码返修", executor, [previous],
                context + "Fix packaging, environment or code against the approved frozen S2/S3 "
                "handoff, then freeze for a renewed audit and native controls. If rubrics or task "
                "text must change, stop with TASK_STATE: NEED_INPUT and return to entry=s3 or "
                "entry=s2 respectively; never hide these changes in an S4 repair.",
            )
            previous = f"{prefix}_s4_fix"
        if entry != "s5":
            repair = f"{prefix}_s4_fix" if entry == "s4" else f"{prefix}_s3"
            add(
                f"{prefix}_codecheck", f"{case} S4前代码与方向审查", auditor, [previous],
                context + READONLY + f"Write only audit/aud-{auditor_number}/case-{case}/round-N/. "
                "Independently inspect actual post-copy-back code/initial state for leakage, "
                "defensive false positives, AF-01..AF-08 and reverse-audit Coordinator decisions "
                "against the Golden Rule. Before expensive S4/S5, verify actual rich-format "
                "originals (.xlsx/.docx/.pdf/.eml) against real local external_corpus_mining/ material "
                "and inspect the resulting multi-entity system writes; reject thin cards or a few "
                "hand-written lines substituted for business originals. Inspect actual rubric edits "
                "for score/metric-driven merging (AF-03) or deliberate splitting into padded checks, "
                "including rework; reject either. Substantively check hardening against "
                "rl-case-creator/references/lite-weaknesses.md Part I: real multi-entity system-state "
                "interactions (LW-01/02/04/06/07/09), not Part II's decayed single-layer subtraction "
                "or text-only/static-table filtering. Flag shallow business depth yellow/red before "
                "expensive S4/S5; never suggest rubric tuning, merging or quota gating. "
                "Return per-case PASS/REJECT with snapshot digest (typically 3-5 minutes). "
                "This gate is mandatory even in explore mode and never substitutes for S3R. "
                "Include case, snapshot, severity and audit path; never dispatch other roles. "
                f"On rejection emit NODE_RETRY: {repair}. Any later material change invalidates PASS. "
                "For entry=s4, rubric/task changes require returning to entry=s3/s2.",
                retry_to=(repair,), retries=1,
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
            rolls = "at least 2 independent fresh rolls per model" if shipping else "1 roll per model"
            add(
                f"{prefix}_s5", f"{case} S5 模型实测与归因", executor, [f"{prefix}_s4"],
                context + f"Verify exact-version S4 evidence before model calls. Run {rolls}. "
                "Never use skip-completed as a second roll, mix images or count infrastructure "
                "failures as zero scores. Record original scores, attribution and source-grounded "
                "diagnosis for inverted gaps or unexpectedly low strong-model scores. "
                f"If S4 evidence is stale emit NODE_RETRY: {prefix}_s4, not a successful result. "
                + ("Label every result '1-roll 摸底期（非正式准出）'; no release or case-pool update."
                   if not shipping else "Return the complete frozen evidence to independent S5R."),
                retry_to=(f"{prefix}_s4",),
            )
            previous = f"{prefix}_s5"
        else:
            add(
                f"{prefix}_s5_fix", f"{case} S5 补卡归因与补卷", executor, [previous],
                context + "Only complete cards, attribution or missing fresh rolls on the frozen "
                "approved version, with exact-version audit/S4 evidence and at least 2 independent "
                "fresh rolls per model. Never include unreviewed code or rubric changes. "
                "If code, rubric or task changes are needed, stop with TASK_STATE: NEED_INPUT "
                "and return to entry=s4, entry=s3 or entry=s2 respectively. Freeze the complete S5 evidence for S5R.",
            )
            previous = f"{prefix}_s5_fix"
        if shipping:
            review_retries = (previous,)
            rubric_feedback = "Rubric/task defects: request entry=s3/s2 with TASK_STATE: NEED_INPUT."
            if entry in ("s2", "s3"):
                review_retries += (f"{prefix}_s3",)
                rubric_feedback = f"Rubric defects: NODE_RETRY: {prefix}_s3."
            add(
                f"{prefix}_s5r", f"{case} S5R 盲审与质量准出", reviewer, [previous],
                review + f"Write only {review_root}/s5r/round-N/. "
                "Blind-review all card fields and original reward evidence; apply the "
                "business skill's case-level <=5% misjudgment rule and same-version release criteria. "
                "Quality-passing high weak-model scores remain in table one with hardening advice; "
                "table two is only real defects or pending decisions. Draft catalog updates "
                f"in your own review scope. Attribution defects: NODE_RETRY: {previous}. "
                + rubric_feedback,
                retry_to=review_retries, retries=1, milestone=True,
            )
            add(
                f"{prefix}_ship_decide", f"{case} 单题准出与发布确认", "coordinator", [f"{prefix}_s5r"],
                context + "Verify exact-version S5R blind review and <=5% case-level misjudgment. "
                "Publish this case's complete report as a cloud document with a real link. "
                "Record quality defects in table two without blocking other cases; "
                "if this case is unqualified or belongs in table two, emit TASK_STATE: NEED_INPUT "
                f"to hold shipping and never allow it into {prefix}_ship. "
                f"On invalid evidence emit NODE_RETRY: {prefix}_s5r. "
                + ("Use the user's explicit plan preauthorization to release this case."
                   if ship_gate == "preapproved" else "Request human approval to merge this case and update the case pool."),
                retry_to=(f"{prefix}_s5r",), retries=1, milestone=True,
                human_gate=ship_gate == "per-case",
            )
            add(
                f"{prefix}_ship", f"{case} 单题合入与题池更新", "worker-shipper", [f"{prefix}_ship_decide"],
                context + "Work in ship/; use only this case's independent branch and approved commit. "
                "Within the recorded authorization, create/merge its MR, update the online case pool "
                "and read back to verify. Report MR opened, MR merged and case pool updated separately "
                "with real links; never claim completion before it happens. Handle cases serially "
                "without taking executor slots or waiting for unqualified cases or batch_summary.",
                retries=1, milestone=True,
            )
            previous = f"{prefix}_ship"
        final_nodes.append(previous)
    add(
        "batch_summary" if shipping else "explore_summary",
        "全批交付对账与档案沉淀" if shipping else "摸底汇总（非正式准出）",
        "coordinator", final_nodes,
        GOLDEN_RULE + "Publish actual evidence links and use the mobile reporting contract. "
        + ("Reconcile every case: merged list, table two/suspended list and fourth-gate archive. "
           "This is only batch accounting, never a prerequisite for per-case shipping."
           if shipping else
           "Report only 1-roll exploratory findings and missing gates. No merge or case-pool update. "
           "Release requires S2R/S3R copy-back, renewed audit/S4, >=2 fresh rolls and S5R."),
        retries=0, milestone=True, human_gate=False,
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
    reviewers: int = 2, auditors: int = 2, entry: str = "s2", ship_gate: str = "per-case",
) -> list[dict]:
    spec = generate_workflow(cases, mode, lanes, reviewers, auditors, entry, ship_gate)
    if split_stages not in ("auto", "none") or not 1 <= max_nodes <= HUB_MAX_NODES:
        raise ValueError("split-stages must be auto/none; max-nodes-per-stage must be 1..128")
    if len(spec["nodes"]) <= max_nodes:
        return [spec]
    if split_stages == "none":
        raise ValueError(f"{len(spec['nodes'])} nodes exceed the stage limit ({max_nodes})")
    nodes_per_case = (len(spec["nodes"]) - 2) // len(cases)
    cases_per_stage = (max_nodes - 2) // nodes_per_case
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
        stage = generate_workflow(cases[offset:offset + length], mode, lanes, reviewers, auditors, entry, ship_gate)
        stage["checkpoint"] = index < count - 1
        stages.append(stage)
        offset += length
    return stages


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", required=True, help="Comma-separated real case IDs")
    parser.add_argument("--mode", choices=("release", "explore", "rework"), default="release")
    parser.add_argument("--lanes", type=int, default=3, help="Concurrent executor slots (K)")
    parser.add_argument("--reviewers", type=int, default=2, help="Read-only reviewer slots (R)")
    parser.add_argument("--auditors", type=int, default=2, help="Read-only code-auditor slots (A)")
    parser.add_argument("--entry", choices=("s2", "s3", "s4", "s5"), default="s2")
    parser.add_argument("--ship-gate", choices=("per-case", "preapproved"), default="per-case")
    parser.add_argument("--out", type=Path, help="Output JSON file; default: stdout")
    parser.add_argument("--split-stages", choices=("auto", "none"), default="auto")
    parser.add_argument("--max-nodes-per-stage", type=int, default=HUB_MAX_NODES)
    args = parser.parse_args(argv)
    try:
        stages = generate_stages(
            [case.strip() for case in args.cases.split(",")], args.mode, args.lanes,
            args.split_stages, args.max_nodes_per_stage,
            args.reviewers, args.auditors, args.entry, args.ship_gate,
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
