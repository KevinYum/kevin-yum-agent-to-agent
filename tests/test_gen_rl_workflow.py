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
        return {node["id"]: node for node in nodes}, ancestors

    def test_release_gates_and_exact_version_copyback(self):
        """S4 and S5 used to share a node and had no audited copy-back gate."""
        nodes, ancestors = self.assert_graph(GENERATOR.generate_workflow(["56", "NM06"], lanes=2))
        self.assertEqual(len(nodes), 24)
        for case in (1, 2):
            prefix = f"case{case}"
            self.assertEqual(nodes[f"{prefix}_s4"]["depends_on"], [f"{prefix}_codecheck"])
            self.assertEqual(nodes[f"{prefix}_s5"]["depends_on"], [f"{prefix}_s4"])
            self.assertEqual(nodes[f"{prefix}_codecheck"]["depends_on"], [f"{prefix}_s3_lock"])
            self.assertEqual(nodes[f"{prefix}_codecheck"]["role"], "worker-auditor")
            for stage in ("s2r", "s3r", "s5r"):
                self.assertEqual(nodes[f"{prefix}_{stage}"]["role"], "worker-reviewer")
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
        self.assertTrue(nodes["release"]["human_gate"])
        self.assertEqual(nodes["release"]["depends_on"], ["case1_s5r", "case2_s5r"])

    def test_explore_keeps_auditor_controls_and_no_release(self):
        nodes, ancestors = self.assert_graph(GENERATOR.generate_workflow(["NM01"], "explore", 1))
        self.assertEqual(len(nodes), 7)
        self.assertTrue(nodes["plan"]["human_gate"])
        self.assertNotIn("release", nodes)
        for stage in ("s2r", "s3r", "s5r"):
            self.assertNotIn(f"case1_{stage}", nodes)
        self.assertEqual(nodes["case1_codecheck"]["depends_on"], ["case1_s3"])
        self.assertEqual(nodes["case1_s4"]["depends_on"], ["case1_codecheck"])
        self.assertIn("case1_codecheck", ancestors["case1_s5"])
        self.assertIn("1-roll", nodes["case1_s5"]["prompt"])
        self.assertIn("No merge", nodes["explore_summary"]["prompt"])
        self.assertIn(">=2 fresh rolls", nodes["explore_summary"]["prompt"])
        self.assertIn("Never set rubric-count", nodes["plan"]["prompt"])

    def test_any_case_count_and_lane_ownership(self):
        for mode in ("release", "explore"):
            for size in (1, 3, 4, 21, 100):
                for lanes in (1, 2, 4, size + 1):
                    with self.subTest(mode=mode, size=size, lanes=lanes):
                        nodes, _ = self.assert_graph(
                            GENERATOR.generate_workflow([f"NM{i}" for i in range(size)], mode, lanes)
                        )
                        actual_lanes = min(size, lanes)
                        for i in range(1, size + 1):
                            lane = (i - 1) % actual_lanes + 1
                            for stage in ("s12", "s3", "s4", "s5"):
                                self.assertEqual(nodes[f"case{i}_{stage}"]["role"], f"worker-exec-{lane}")
                            expected = ["plan"]
                            if i > actual_lanes:
                                tail = "s5r" if mode == "release" else "s5"
                                expected.append(f"case{i - actual_lanes}_{tail}")
                            self.assertEqual(nodes[f"case{i}_s12"]["depends_on"], expected)

    def test_invalid_inputs(self):
        for cases in ([], [""], ["1", ""], ["NM1", "nm1"], ["has space"], ["x" * 17],
                      ["../case"], ["a,b"], [None], ["1\n"]):
            with self.subTest(cases=cases), self.assertRaises(ValueError):
                GENERATOR.generate_workflow(cases)
        for lanes in (0, -1, 1.5, True):
            with self.subTest(lanes=lanes), self.assertRaises(ValueError):
                GENERATOR.generate_workflow(["1"], lanes=lanes)
        with self.assertRaises(ValueError):
            GENERATOR.generate_workflow(["1"], mode="fast")

    def test_sample_is_generated_and_loadable(self):
        sample = ROOT / "skills/agent-to-agent/skill-playbooks/rl-case-creator.workflow.json"
        actual = json.loads(sample.read_text(encoding="utf-8"))
        expected = GENERATOR.generate_workflow(["1", "2", "3"], "release", 3)
        self.assertEqual(actual, expected)
        self.assertLessEqual(len(actual["nodes"]), GENERATOR.HUB_MAX_NODES)
        self.assert_graph(actual)

    def test_cli_stdout_file_errors_and_large_graph_warning(self):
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
        for args in ([], ["--cases", "1,,2"], ["--cases", "1", "--lanes", "0"],
                     ["--cases", "1", "--mode", "invalid"]):
            result = subprocess.run(command + args, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")

    def test_multistage_case_groups_preserve_lanes(self):
        """Large release DAGs must split without letting the next case outrun S5R."""
        cases = [f"NM{index}" for index in range(21)]
        explore = GENERATOR.generate_stages(cases, "explore", 4)
        self.assertEqual(len(explore), 1)
        self.assertEqual(len(explore[0]["nodes"]), 107)
        stages = GENERATOR.generate_stages(cases, "release", 4)
        self.assertEqual([len(stage["nodes"]) for stage in stages], [112, 123])
        self.assertEqual([stage["checkpoint"] for stage in stages], [True, False])
        smaller = GENERATOR.generate_stages(cases, "release", 4, max_nodes=96)
        self.assertEqual([len(stage["nodes"]) for stage in smaller], [79, 79, 79])
        for stage in stages + smaller:
            nodes, _ = self.assert_graph(stage)
            roots = [node for node in nodes.values() if node["depends_on"] == ["plan"]]
            self.assertEqual(len(roots), 4)
            for node in nodes.values():
                self.assertNotIn("ctl dispatch", node["prompt"])
            self.assertIn("case1_s5r", nodes["case5_s12"]["depends_on"])
        with self.assertRaises(ValueError):
            GENERATOR.generate_stages(cases, "release", 4, "none")
        with self.assertRaises(ValueError):
            GENERATOR.generate_stages(cases, "release", 4, max_nodes=40)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "batch.json"
            command = [sys.executable, str(SCRIPT), "--cases", ",".join(cases), "--lanes", "4"]
            result = subprocess.run(command, capture_output=True, text=True, check=True)
            self.assertEqual(len(json.loads(result.stdout)["stages"]), 2)
            subprocess.run(command + ["--out", str(output)], check=True)
            self.assertFalse(output.exists())
            for index, stage in enumerate(stages, 1):
                self.assertEqual(json.loads(output.with_name(f"batch-stage-{index}.json").read_text()), stage)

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


if __name__ == "__main__":
    unittest.main()
