"""Offline contracts for the generated RL workflow and its published sample."""

import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/gen_rl_workflow.py"
MODULE_SPEC = importlib.util.spec_from_file_location("gen_rl_workflow", SCRIPT)
GENERATOR = importlib.util.module_from_spec(MODULE_SPEC)
MODULE_SPEC.loader.exec_module(GENERATOR)


class WorkflowGeneratorTests(unittest.TestCase):
    def assert_graph(self, spec):
        nodes = spec["nodes"]
        ancestors = {}
        self.assertEqual(len(nodes), len({node["id"] for node in nodes}))
        for node in nodes:
            self.assertRegex(node["id"], r"^[a-z0-9][a-z0-9_-]{0,31}$")
            self.assertLessEqual(len(node["title"]), 40)
            self.assertRegex(node["role"], r"^(coordinator|worker-[a-z0-9_-]+)$")
            self.assertEqual(node["max_bounces"], 3)
            self.assertTrue(node["prompt"])
            self.assertIn(node["notify"], ("silent", "milestone"))
            self.assertEqual(len(node["depends_on"]), len(set(node["depends_on"])))
            upstream = set()
            for parent in node["depends_on"]:
                self.assertIn(parent, ancestors, "graph must be in topological order")
                upstream.update(ancestors[parent] | {parent})
            ancestors[node["id"]] = upstream
            self.assertTrue(set(node.get("retry_to", [])) <= upstream)
            targets = re.findall(r"NODE_RETRY: ([a-z0-9_-]+)", node["prompt"])
            self.assertTrue(set(targets) <= set(node.get("retry_to", [])))
        return {node["id"]: node for node in nodes}, ancestors

    def assert_independent_cases(self, spec, cases):
        nodes, ancestors = self.assert_graph(spec)
        for case in cases:
            prefix = f"c_{case.lower()}_"
            branch = {node_id for node_id in nodes if node_id.startswith(prefix)}
            self.assertTrue(branch)
            roots = [node_id for node_id in branch if nodes[node_id]["depends_on"] == ["plan"]]
            self.assertEqual(len(roots), 1)
            for node_id in branch:
                self.assertTrue(ancestors[node_id] <= branch | {"plan"})
                self.assertTrue(set(nodes[node_id].get("retry_to", [])) <= branch)
                self.assertIn(f"worktrees/case-{case}", nodes[node_id]["prompt"])
                for descendant, parents in ancestors.items():
                    if node_id in parents and descendant.startswith("c_"):
                        self.assertIn(descendant, branch, "retry must not reset another case")
        return nodes

    def test_release_gates_and_exact_version_copyback(self):
        """S4 and S5 remain separate, with independent reviewed copy-back gates."""
        nodes, ancestors = self.assert_graph(GENERATOR.generate_workflow(["56", "NM06"], lanes=2))
        self.assertEqual(len(nodes), 28)
        for index, case in enumerate(("56", "NM06"), 1):
            prefix = f"c_{case.lower()}"
            self.assertEqual(nodes[f"{prefix}_s4"]["depends_on"], [f"{prefix}_codecheck"])
            self.assertEqual(nodes[f"{prefix}_s5"]["depends_on"], [f"{prefix}_s4"])
            self.assertEqual(nodes[f"{prefix}_codecheck"]["depends_on"], [f"{prefix}_s3_lock"])
            self.assertEqual(nodes[f"{prefix}_codecheck"]["role"], f"worker-auditor-{index}")
            for stage in ("s2r", "s3r", "s5r"):
                self.assertEqual(nodes[f"{prefix}_{stage}"]["role"], f"worker-reviewer-{index}")
                self.assertNotIn("ctl dispatch", nodes[f"{prefix}_{stage}"]["prompt"])
                self.assertNotIn("Wait for the version-bound", nodes[f"{prefix}_{stage}"]["prompt"])
            for stage, review, source in (("s2_decide", "s2r", "s12"), ("s3_decide", "s3r", "s3")):
                decide = nodes[f"{prefix}_{stage}"]
                self.assertEqual(decide["role"], "coordinator")
                self.assertEqual(decide["depends_on"], [f"{prefix}_{review}"])
                self.assertEqual(decide["retry_to"], [f"{prefix}_{review}", f"{prefix}_{source}"])
                self.assertIn("validate_scope_result.py", decide["prompt"])
                self.assertIn("decisions.md", decide["prompt"])
            self.assertIn(f"{prefix}_s3r", ancestors[f"{prefix}_s4"])
            self.assertIn("rewrites-sha256.json", nodes[f"{prefix}_s3_lock"]["prompt"])
            self.assertIn("Oracle=1.0 / Noop=0.0", nodes[f"{prefix}_s4"]["prompt"])
            self.assertIn("at least 2", nodes[f"{prefix}_s5"]["prompt"])
            self.assertNotIn(f"{prefix}_s45", nodes)
        self.assertNotIn("release", nodes)
        self.assertFalse(nodes["batch_summary"]["human_gate"])
        self.assertEqual(nodes["batch_summary"]["depends_on"], ["c_56_ship", "c_nm06_ship"])

    def test_explore_keeps_auditor_controls_and_no_release(self):
        nodes, ancestors = self.assert_graph(GENERATOR.generate_workflow(["NM01"], "explore", 1))
        self.assertEqual(len(nodes), 7)
        self.assertTrue(nodes["plan"]["human_gate"])
        self.assertNotIn("release", nodes)
        self.assertNotIn("batch_summary", nodes)
        for stage in ("s2r", "s3r", "s5r", "ship_decide", "ship"):
            self.assertNotIn(f"c_nm01_{stage}", nodes)
        self.assertEqual(nodes["c_nm01_codecheck"]["depends_on"], ["c_nm01_s3"])
        self.assertEqual(nodes["c_nm01_s4"]["depends_on"], ["c_nm01_codecheck"])
        self.assertIn("c_nm01_codecheck", ancestors["c_nm01_s5"])
        self.assertIn("1-roll", nodes["c_nm01_s5"]["prompt"])
        self.assertIn("No merge", nodes["explore_summary"]["prompt"])
        self.assertIn(">=2 fresh rolls", nodes["explore_summary"]["prompt"])
        self.assertIn("Never set rubric-count", nodes["plan"]["prompt"])
        self.assertNotIn("Attach worker-shipper", nodes["plan"]["prompt"])

    def test_any_case_count_and_lane_ownership(self):
        for mode in ("release", "explore"):
            for size in (1, 3, 4, 21, 100):
                for lanes in (1, 2, 4, size + 1):
                    with self.subTest(mode=mode, size=size, lanes=lanes):
                        cases = [f"NM{index}" for index in range(size)]
                        nodes, ancestors = self.assert_graph(GENERATOR.generate_workflow(cases, mode, lanes))
                        actual_lanes = min(lanes, size)
                        for index, case in enumerate(cases):
                            prefix = f"c_{case.lower()}"
                            lane = index % actual_lanes + 1
                            for stage in ("s12", "s3", "s4", "s5"):
                                node = nodes[f"{prefix}_{stage}"]
                                self.assertEqual(node["role"], f"worker-exec-{lane}")
                                self.assertIn(f"lanes/exec-{lane}/", node["prompt"])
                                self.assertIn(f"worktrees/case-{case}", node["prompt"])
                                self.assertIn(f"rl/{mode}/case-{case}", node["prompt"])
                                self.assertTrue(all(parent == "plan" or parent.startswith(prefix + "_")
                                                    for parent in ancestors[node["id"]]))
                            self.assertEqual(nodes[f"{prefix}_s12"]["depends_on"], ["plan"])

    def test_stable_ids_independent_branches_and_retry_scopes(self):
        cases = ["NM11", "A_b-02", "ABCDEFGHIJKLMNOP"]
        for mode, entry in (("release", "s2"), ("explore", "s2"),
                            ("rework", "s2"), ("rework", "s3"), ("rework", "s4"), ("rework", "s5")):
            with self.subTest(mode=mode, entry=entry):
                spec = GENERATOR.generate_workflow(cases, mode, lanes=1, entry=entry)
                nodes = self.assert_independent_cases(spec, cases)
                reordered = GENERATOR.generate_workflow(list(reversed(cases)), mode, lanes=1, entry=entry)
                self.assertEqual(set(nodes), {node["id"] for node in reordered["nodes"]})
                if mode != "explore":
                    self.assertIn("c_nm11_ship_decide", nodes)
                    self.assertEqual(len("c_abcdefghijklmnop_ship_decide"), 30)

    def test_review_and_audit_pools_have_case_stage_write_scopes(self):
        cases = ["NM11", "NM12", "NM13", "NM14", "NM15"]
        for reviewers, auditors in ((1, 1), (2, 3), (8, 9)):
            with self.subTest(reviewers=reviewers, auditors=auditors):
                spec = GENERATOR.generate_workflow(cases, reviewers=reviewers, auditors=auditors)
                nodes, _ = self.assert_graph(spec)
                for index, case in enumerate(cases):
                    reviewer = index % min(reviewers, len(cases)) + 1
                    auditor = index % min(auditors, len(cases)) + 1
                    for stage in ("s2r", "s3r", "s5r"):
                        node = nodes[f"c_{case.lower()}_{stage}"]
                        self.assertEqual(node["role"], f"worker-reviewer-{reviewer}")
                        self.assertIn(f"review/rev-{reviewer}/case-{case}/{stage}/round-N/", node["prompt"])
                        self.assertIn("Read all worktrees without writes", node["prompt"])
                    audit = nodes[f"c_{case.lower()}_codecheck"]
                    self.assertEqual(audit["role"], f"worker-auditor-{auditor}")
                    for text in (f"audit/aud-{auditor}/case-{case}/round-N/", "Read all worktrees without writes",
                                 "leakage", "defensive false positives", "AF-01..AF-08", "Golden Rule",
                                 "lite-weaknesses.md Part I", "multi-entity", "Part II", "yellow/red"):
                        self.assertIn(text, audit["prompt"])
                self.assertIn("worker-auditor-patrol in audit/patrol/", nodes["plan"]["prompt"])
                self.assertIn("worker-shipper to ship/", nodes["plan"]["prompt"])

    def test_corpus_enrichment_and_rubric_integrity_prompts(self):
        for mode, entry in (("release", "s2"), ("explore", "s2"),
                            ("rework", "s2"), ("rework", "s3"), ("rework", "s4"), ("rework", "s5")):
            with self.subTest(mode=mode, entry=entry):
                nodes, _ = self.assert_graph(GENERATOR.generate_workflow(["NM11"], mode, entry=entry))
                for node in nodes.values():
                    self.assertIn("Never merge rubric criteria (AF-03)", node["prompt"])
                    self.assertIn("deliberately split them into padded checks", node["prompt"])
                    self.assertIn("based on model scores or metrics, including during rework", node["prompt"])
                for stage in ("s12", "s3", "codecheck"):
                    node = nodes.get(f"c_nm11_{stage}")
                    if node is None:
                        continue
                    for required in ("external_corpus_mining/", ".xlsx", ".docx", ".pdf", ".eml",
                                     "rich-format", "thin cards", "hand-written lines"):
                        self.assertIn(required, node["prompt"])
                if "c_nm11_s12" in nodes:
                    self.assertIn("Corpus Enrich is mandatory for authoring and hardening", nodes["c_nm11_s12"]["prompt"])
                if "c_nm11_codecheck" in nodes:
                    audit = nodes["c_nm11_codecheck"]["prompt"]
                    for required in ("Before expensive S4/S5", "multi-entity system writes", "Inspect actual rubric edits",
                                     "merging (AF-03)", "deliberate splitting into padded checks",
                                     "reject either", "Part II", "single-layer subtraction", "static-table filtering"):
                        self.assertIn(required, audit)

    def test_rework_entries_have_only_the_required_chain(self):
        chains = {
            "s2": "s12 s2r s2_decide s3 s3r s3_decide s3_lock codecheck s4 s5 s5r ship_decide ship",
            "s3": "s3 s3r s3_decide s3_lock codecheck s4 s5 s5r ship_decide ship",
            "s4": "s4_fix codecheck s4 s5 s5r ship_decide ship",
            "s5": "s5_fix s5r ship_decide ship",
        }
        for entry, chain in chains.items():
            with self.subTest(entry=entry):
                spec = GENERATOR.generate_workflow(["NM11"], mode="rework", entry=entry)
                nodes, _ = self.assert_graph(spec)
                expected = [f"c_nm11_{stage}" for stage in chain.split()]
                self.assertEqual(list(nodes), ["plan", *expected, "batch_summary"])
                previous = "plan"
                for node_id in expected:
                    self.assertEqual(nodes[node_id]["depends_on"], [previous])
                    previous = node_id
                if entry in ("s4", "s5"):
                    fix = nodes[f"c_nm11_{entry}_fix"]
                    self.assertEqual(fix["role"], "worker-exec-1")
                    self.assertIn("entry=s3", fix["prompt"])
                    self.assertIn("TASK_STATE: NEED_INPUT", fix["prompt"])
                if entry == "s4":
                    self.assertEqual(nodes["c_nm11_codecheck"]["retry_to"], ["c_nm11_s4_fix"])
                if entry == "s5":
                    self.assertEqual(nodes["c_nm11_s5r"]["retry_to"], ["c_nm11_s5_fix"])
                    self.assertIn("Never include unreviewed code or rubric changes", fix["prompt"])

    def test_per_case_shipping_and_plan_preauthorization(self):
        for mode in ("release", "rework"):
            for ship_gate in ("per-case", "preapproved"):
                with self.subTest(mode=mode, ship_gate=ship_gate):
                    spec = GENERATOR.generate_workflow(["NM11", "NM12"], mode, ship_gate=ship_gate)
                    nodes, ancestors = self.assert_graph(spec)
                    self.assertEqual(nodes["plan"]["human_gate"], ship_gate == "preapproved")
                    for case in ("nm11", "nm12"):
                        prefix = f"c_{case}"
                        decide = nodes[f"{prefix}_ship_decide"]
                        ship = nodes[f"{prefix}_ship"]
                        self.assertEqual(decide["role"], "coordinator")
                        self.assertEqual(decide["human_gate"], ship_gate == "per-case")
                        self.assertEqual(decide["depends_on"], [f"{prefix}_s5r"])
                        self.assertEqual(decide["retry_to"], [f"{prefix}_s5r"])
                        self.assertIn("<=5%", decide["prompt"])
                        self.assertIn("cloud document", decide["prompt"])
                        self.assertEqual(ship["role"], "worker-shipper")
                        self.assertEqual(ship["depends_on"], [decide["id"]])
                        self.assertFalse(ship["human_gate"])
                        for node in (decide, ship):
                            self.assertEqual(node["max_retries"], 1)
                            self.assertEqual(node["notify"], "milestone")
                        self.assertNotIn("batch_summary", ancestors[ship["id"]])
                    summary = nodes["batch_summary"]
                    self.assertEqual(summary["role"], "coordinator")
                    self.assertEqual(summary["depends_on"], ["c_nm11_ship", "c_nm12_ship"])
                    self.assertEqual(summary["max_retries"], 0)
                    self.assertEqual(summary["notify"], "milestone")
                    self.assertFalse(summary["human_gate"])
        explore, _ = self.assert_graph(GENERATOR.generate_workflow(["1"], "explore", ship_gate="preapproved"))
        self.assertTrue(explore["plan"]["human_gate"])
        self.assertNotIn("c_1_ship", explore)

    def test_invalid_inputs(self):
        for cases in ([], [""], ["1", ""], ["NM1", "nm1"], ["has space"], ["x" * 17],
                      ["../case"], ["a,b"], [None], ["1\n"]):
            with self.subTest(cases=cases), self.assertRaises(ValueError):
                GENERATOR.generate_workflow(cases)
        for name in ("lanes", "reviewers", "auditors"):
            for value in (0, -1, 1.5, True):
                with self.subTest(name=name, value=value), self.assertRaises(ValueError):
                    GENERATOR.generate_workflow(["1"], **{name: value})
        for options in ({"mode": "fast"}, {"entry": "s1"}, {"entry": "s3"},
                        {"mode": "explore", "entry": "s5"}, {"mode": "rework", "entry": "s6"},
                        {"ship_gate": "automatic"}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                GENERATOR.generate_workflow(["1"], **options)

    def test_sample_is_generated_and_loadable(self):
        sample = ROOT / "skills/agent-to-agent/skill-playbooks/rl-case-creator.workflow.json"
        actual = json.loads(sample.read_text(encoding="utf-8"))
        expected = GENERATOR.generate_workflow(["1", "2", "3"], "release", 3, 2, 2)
        self.assertEqual(actual, expected)
        self.assertLessEqual(len(actual["nodes"]), GENERATOR.HUB_MAX_NODES)
        self.assert_graph(actual)

    def test_cli_stdout_file_and_errors(self):
        command = [sys.executable, str(SCRIPT)]
        result = subprocess.run(command + ["--cases", "56, NM06"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), GENERATOR.generate_workflow(["56", "NM06"]))
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "workflow.json"
            result = subprocess.run(
                command + ["--cases", "1,2,3,4", "--lanes", "2", "--out", str(output)],
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "")
            self.assertEqual(result.stderr, "")
            self.assertEqual(json.loads(output.read_text()), GENERATOR.generate_workflow(["1", "2", "3", "4"], lanes=2))
        result = subprocess.run(command + ["--cases", "NM11,NM12", "--mode", "rework", "--entry", "s4",
                                           "--reviewers", "1", "--auditors", "1", "--ship-gate", "preapproved"],
                                capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(result.stdout), GENERATOR.generate_workflow(
            ["NM11", "NM12"], "rework", reviewers=1, auditors=1, entry="s4", ship_gate="preapproved"))
        for args in ([], ["--cases", "1,,2"], ["--cases", "1", "--lanes", "0"],
                     ["--cases", "1", "--mode", "invalid"], ["--cases", "1", "--reviewers", "0"],
                     ["--cases", "1", "--auditors", "-1"], ["--cases", "1", "--entry", "s3"],
                     ["--cases", "1", "--mode", "explore", "--entry", "s4"],
                     ["--cases", "1", "--ship-gate", "invalid"]):
            result = subprocess.run(command + args, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")

    def test_multistage_case_groups_preserve_lanes(self):
        """Stage limits preserve complete independent cases and executor capacity."""
        cases = [f"NM{index}" for index in range(21)]
        explore = GENERATOR.generate_stages(cases, "explore", 4)
        self.assertEqual(len(explore), 1)
        self.assertEqual(len(explore[0]["nodes"]), 107)
        stages = GENERATOR.generate_stages(cases, "release", 4)
        self.assertEqual([len(stage["nodes"]) for stage in stages], [93, 93, 93])
        self.assertEqual([stage["checkpoint"] for stage in stages], [True, True, False])
        smaller = GENERATOR.generate_stages(cases, "release", 4, max_nodes=96)
        self.assertEqual([len(stage["nodes"]) for stage in smaller], [93, 93, 93])
        for stage in stages + smaller:
            nodes, _ = self.assert_graph(stage)
            roots = [node for node in nodes.values() if node["depends_on"] == ["plan"]]
            self.assertEqual(len(roots), 7)
            self.assertEqual({node["role"] for node in roots}, {f"worker-exec-{lane}" for lane in range(1, 5)})
            for node in nodes.values():
                self.assertNotIn("ctl dispatch", node["prompt"])
        root_ids = [node["id"] for stage in stages for node in stage["nodes"] if node["depends_on"] == ["plan"]]
        self.assertEqual(root_ids, [f"c_{case.lower()}_s12" for case in cases])
        with self.assertRaises(ValueError):
            GENERATOR.generate_stages(cases, "release", 4, "none")
        with self.assertRaises(ValueError):
            GENERATOR.generate_stages(cases, "release", 4, max_nodes=40)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "batch.json"
            command = [sys.executable, str(SCRIPT), "--cases", ",".join(cases), "--lanes", "4"]
            result = subprocess.run(command, capture_output=True, text=True, check=True)
            self.assertEqual(len(json.loads(result.stdout)["stages"]), 3)
            subprocess.run(command + ["--out", str(output)], check=True)
            self.assertFalse(output.exists())
            for index, stage in enumerate(stages, 1):
                self.assertEqual(json.loads(output.with_name(f"batch-stage-{index}.json").read_text()), stage)

    def test_stage_capacity_follows_mode_and_entry(self):
        for mode, entry, per_case in (("release", "s2", 13), ("explore", "s2", 5),
                                     ("rework", "s2", 13), ("rework", "s3", 10),
                                     ("rework", "s4", 7), ("rework", "s5", 4)):
            with self.subTest(mode=mode, entry=entry):
                capacity = (GENERATOR.HUB_MAX_NODES - 2) // per_case
                cases = [f"NM{index}" for index in range(capacity + 1)]
                full = GENERATOR.generate_stages(cases[:-1], mode, entry=entry)
                self.assertEqual(len(full), 1)
                self.assertEqual(len(full[0]["nodes"]), capacity * per_case + 2)
                stages = GENERATOR.generate_stages(cases, mode, reviewers=3, auditors=4,
                                                  entry=entry, ship_gate="preapproved")
                self.assertEqual(len(stages), 2)
                self.assertEqual([stage["checkpoint"] for stage in stages], [True, False])
                offset = 0
                for stage in stages:
                    self.assertLessEqual(len(stage["nodes"]), GENERATOR.HUB_MAX_NODES)
                    size = (len(stage["nodes"]) - 2) // per_case
                    expected = GENERATOR.generate_workflow(cases[offset:offset + size], mode, reviewers=3,
                                                           auditors=4, entry=entry, ship_gate="preapproved")
                    self.assertEqual(stage["nodes"], expected["nodes"])
                    self.assert_independent_cases(stage, cases[offset:offset + size])
                    offset += size
                self.assertEqual(offset, len(cases))

    def test_playbook_reporting_and_endpoint_separation(self):
        """Progress score buckets must not redefine the business release tables."""
        base = ROOT / "skills/agent-to-agent/skill-playbooks"
        text = (base / "rl-case-creator.md").read_text(encoding="utf-8")
        readme = (base / "README.md").read_text(encoding="utf-8")
        for obsolete in ("botmux", "a2a.py", "a2a_botmux.py", "NEXT_TARGET", "manifest.json", "claude@mac"):
            self.assertNotIn(obsolete, text + readme)
        sample = re.search(r"```markdown\n(.*?)```", text, re.S).group(1)
        self.assertNotIn("`", sample)
        self.assertEqual(sum(line.startswith(">") for line in sample.splitlines()), 3)
        self.assertIn("| 题号 | A/L | Δ | 状态 |", sample)
        self.assertIn("| 题号 | 阶段 | 当前推进 |", sample)
        self.assertIn("一、已出分摸底", sample)
        self.assertIn("二、推进中待出分", sample)
        self.assertNotIn("Batch", sample)
        self.assertNotIn("表一", sample)
        for identifier in ("oc_497223", "ou_0d4e7", "YAmkb8zq", "tblfxi8"):
            self.assertNotIn(identifier, text)
            self.assertIn(identifier, (base / "references/procurement-delivery-targets.md").read_text())

    def test_playbook_parallel_shipping_and_full_reporting_contract(self):
        text = (ROOT / "skills/agent-to-agent/skill-playbooks/rl-case-creator.md").read_text(encoding="utf-8")
        for required in ("worker-reviewer-1..R", "worker-auditor-1..A", "worker-auditor-patrol",
                         "worker-shipper", "worktrees/case-<id>", "rl/<track>/case-<id>",
                         "review/rev-<r>/case-<id>/<stage>/round-N/", "audit/aud-<a>/case-<id>/round-N/",
                         "audit/patrol/", "release: 2 / rework: 1 / explore: 2", "同题同刻单写",
                         "--entry s2|s3|s4|s5", "--ship-gate per-case", "--ship-gate preapproved",
                         "batch_summary", "MR 已开 / 已合入 / 题池已更新", "100%", "全部题号",
                         "用户要求 > 本 Playbook 全量逐题契约 > A2A 默认简洁风格",
                         "LW-01", "LW-02", "LW-04", "LW-06", "LW-07", "LW-09", "黄/红牌"):
            self.assertIn(required, text)
        first_rule = text.split("格式铁律：", 1)[1].strip().splitlines()[0]
        self.assertIn("优先级", first_rule)

    def test_playbook_claude_guidance_and_substantive_audit(self):
        text = (ROOT / "skills/agent-to-agent/skill-playbooks/rl-case-creator.md").read_text(encoding="utf-8")
        guidance = text.split("### 欢迎使用 Claude 与敏感词规避说明", 1)[1].split("###", 1)[0]
        for required in ("执行角色可自由使用 Codex", "独立非 GPT", "Reviewer", "Auditor",
                         "mac / claude / opus", "boe-cn / agy / gemini-4-neon-high", "用户反馈", "Opus 5.5",
                         "frontier LLM", "大模型对抗", "弱模型攻防", "红队", "刷分博弈",
                         "claude_safeguard_refusal", "企业采购业务质量核验与单据数据审计",
                         "不代表 Claude 全局不可用", "新开干净的 Claude 会话重试", "绝不长期拉黑 Claude"):
            self.assertIn(required, guidance)
        for section in (text.split("## 2.", 1)[1].split("## 3.", 1)[0],
                        text.split("## 4.", 1)[1].split("## 5.", 1)[0]):
            for required in ("external_corpus_mining/", ".xlsx", ".docx", ".pdf", ".eml",
                             "多实体系统写态", "AF-03", "拆碎注水", "单层额度减法", "静态筛选表", "S4/S5"):
                self.assertIn(required, section)
        self.assertIn("强制资料库丰富化（Corpus Enrich）", text)
        patrol = re.search(r"a2a ctl timer set[^\n]+", text).group(0)
        for required in ("--interval 15m", "external_corpus_mining/", "AF-03", "故意拆碎注水",
                         "最终指标只作问题探针", "单向回 Coordinator 纠偏 Worker"):
            self.assertIn(required, patrol)

    def test_core_reporting_guides_preserve_full_details_within_budget(self):
        source = (ROOT / "internal/reconciler/reconciler.go").read_text(encoding="utf-8")
        guide = re.search(r"const coordinatorGuide = `(.*?)`", source, re.S).group(1)
        guardrail = re.search(r"const codexGuardrail = `(.*?)`", source, re.S).group(1)
        self.assertLessEqual(len(guide.splitlines()), 9)
        for text in (guide, (ROOT / "skills/agent-to-agent/SKILL.md").read_text(encoding="utf-8"),
                     (ROOT / "skills/agent-to-agent/references/role-prompts.md").read_text(encoding="utf-8")):
            self.assertIn("用户要求 > 业务 Playbook > 默认简短", text)
            self.assertIn("全量逐题表", text)
            self.assertIn("必报字段", text)
            self.assertIn("其余略/详见文档", text)
        self.assertIn("全量题号、指标与明细表必须完整保留", guardrail)


if __name__ == "__main__":
    unittest.main()
