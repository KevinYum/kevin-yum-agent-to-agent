#!/usr/bin/env python3
"""Offline unit tests for agent-to-agent-botmux protocol, placement rules, and manifest safety."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
SKILL_SCRIPTS_DIR = REPO_ROOT / "skills/agent-to-agent/scripts"
SCRIPT_DIR = SKILL_SCRIPTS_DIR
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from a2a import botmux as core  # noqa: E402
from a2a import bridge  # noqa: E402
from a2a import hub as hub_mod  # noqa: E402
from a2a import sync_skills as sync_mod  # noqa: E402
from a2a import voice as fvoice  # noqa: E402


class TestA2ABotmux(unittest.TestCase):
    def test_claude_code_forbidden_on_devbox(self) -> None:
        with self.assertRaises(ValueError):
            core.validate_role_spec("auditor", "claude-code", "BOE-CN", "claude-proxy", "t_12345678")

    def test_antigravity_allowed_on_devbox_via_agy_cli(self) -> None:
        spec = core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", "t_12345678")
        self.assertEqual(spec["host"], "BOE-CN")
        self.assertEqual(spec["model_route"], "agy-cli:gemini-4-neon-high")
        self.assertEqual(spec["tmux_session"], "a2a_t_12345678_coord")

    def test_default_setup_routes_and_aliases(self) -> None:
        worker_default = core.validate_role_spec("worker", "codex", "BOE-CN", "", "t_12345678")
        self.assertEqual(worker_default["model_route"], "codex-modelhub")
        self.assertEqual(worker_default["codex_provider"], "model_hub")
        self.assertEqual(worker_default["codex_model"], "gpt-6-astra")

        worker_alias = core.validate_role_spec("worker", "codex", "BOE-CN", "astra6.1-modelhub", "t_12345678")
        self.assertEqual(worker_alias["codex_provider"], "model_hub")
        self.assertEqual(worker_alias["codex_model"], "gpt-6-astra")

        auditor_default = core.validate_role_spec("auditor", "claude-code", "mac", "", "t_12345678")
        self.assertEqual(auditor_default["model_route"], "claude-proxy:opus")

        auditor_explicit = core.validate_role_spec("auditor", "claude-code", "mac", "claude-proxy:opus", "t_12345678")
        self.assertEqual(auditor_explicit["model_route"], "claude-proxy:opus")

    def test_codex_ferry_allowed_and_subscription_forbidden_on_devbox(self) -> None:
        spec = core.validate_role_spec("worker", "codex", "BOE-CN", "ferry-astra", "t_12345678")
        self.assertEqual(spec["codex_provider"], "ferry")
        self.assertEqual(spec["codex_model"], "ferry-gpt-6-astra-ap")
        with self.assertRaises(ValueError):
            core.validate_role_spec("worker", "codex", "BOE-CN", "subscription", "t_12345678")

    def test_standalone_devbox_codex_topology_valid(self) -> None:
        coord = core.validate_role_spec("coordinator", "codex", "BOE-CN", "tcc-sol", "t_abcd1234")
        worker = core.validate_role_spec("worker", "codex", "BOE-CN", "seed-astra", "t_abcd1234")
        auditor = core.validate_role_spec("auditor", "none", "mac", "", "t_abcd1234")
        self.assertEqual(coord["tmux_session"], "a2a_t_abcd1234_coord")
        self.assertEqual(worker["tmux_session"], "a2a_t_abcd1234_worker")
        self.assertEqual(worker["codex_provider"], "ark_lujq")
        self.assertFalse(auditor["enabled"])

    def test_protocol_anti_echo_and_authority_boundary(self) -> None:
        tid = "t_99887766"
        # 1. Worker message must NOT echo back to worker, MUST deliver to coordinator
        w_text = core.format_protocol_message("worker", "codex(seed-astra)@BOE-CN", "coordinator", tid, "MR ready")
        w_msg = {"message_id": "om_1", "msg_type": "post", "sender": {"sender_type": "app"}, "content": w_text}
        self.assertIsNone(core.classify_incoming_message(w_msg, task_id=tid, for_role="worker"))
        hit = core.classify_incoming_message(w_msg, task_id=tid, for_role="coordinator")
        self.assertIsNotNone(hit)
        self.assertEqual(hit["from_role"], "worker")

        # 2. Auditor trying to address @worker MUST be rejected for worker (single-direction authority)
        a_text = core.format_protocol_message("auditor", "claude-code@mac", "worker", tid, "Fix file X")
        a_msg = {"message_id": "om_2", "msg_type": "post", "sender": {"sender_type": "app"}, "content": a_text}
        self.assertIsNone(core.classify_incoming_message(a_msg, task_id=tid, for_role="worker"))

        # 3. Coordinator addressing @worker with D-002 IS accepted by worker
        c_text = core.format_protocol_message("coordinator", "antigravity@mac", "worker", tid, "Execute D-002", tag="D-002")
        c_msg = {"message_id": "om_3", "msg_type": "post", "sender": {"sender_type": "app"}, "content": c_text}
        hit_w = core.classify_incoming_message(c_msg, task_id=tid, for_role="worker")
        self.assertIsNotNone(hit_w)
        self.assertEqual(hit_w["tag"], "D-002")

        # 4. Human message without prefix defaults to coordinator; with @worker routes to worker
        h_default = {"message_id": "om_4", "msg_type": "text", "sender": {"id": "ou_user", "name": "俞文康"}, "content": "现在进度如何？"}
        self.assertIsNotNone(core.classify_incoming_message(h_default, task_id=tid, for_role="coordinator"))
        self.assertIsNone(core.classify_incoming_message(h_default, task_id=tid, for_role="worker"))

        h_worker = {"message_id": "om_5", "msg_type": "text", "sender": {"id": "ou_user", "name": "俞文康"}, "content": "@worker 先跑单测"}
        hit_hw = core.classify_incoming_message(h_worker, task_id=tid, for_role="worker")
        self.assertIsNotNone(hit_hw)
        self.assertEqual(hit_hw["body"], "先跑单测")

    def test_rename_resilience_and_codex_anti_defensive_decision(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261202_1430_demo"
            manifest = {
                "schema_version": 2,
                "mode": "feishu_single_bot",
                "task_id": "t_demo0001",
                "initial_slug": "20261202_1430_demo",
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "demo",
                "feishu": {"chat_id": "oc_test123", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "mac", "current-gui", "t_demo0001"),
                    "worker": core.validate_role_spec("worker", "codex", "BOE-CN", "seed-astra", "t_demo0001"),
                    "auditor": core.validate_role_spec("auditor", "none", "mac", "", "t_demo0001"),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            core.init_task_files_locally(tdir, manifest)
            detail = core.ensure_decision_detail(manifest, "Run unit tests")
            self.assertIn("反过度防御提醒", detail)
            self.assertIn("Codex 双重硬闸门", detail)
            self.assertIn("强制说人话", detail)
            self.assertIn("现象、影响、体验变化", detail)
            self.assertEqual(core.ensure_decision_detail(manifest, detail), detail)
            core.append_decision_row(tdir / "decisions.md", "D-001", "Init", detail)

            # Rename folder manually -> resolve by task_id and chat_id still works
            renamed = root / "P0_20261202_1430_demo_renamed"
            tdir.rename(renamed)
            found = core.find_task(root, "t_demo0001")
            self.assertTrue(found["renamed"])
            self.assertEqual(Path(found["paths"]["dir"]), renamed.resolve())
            found_by_chat = core.find_task(root, "oc_test123")
            self.assertEqual(found_by_chat["task_id"], "t_demo0001")

    def test_summon_refuses_without_confirmation_flag(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(SKILL_SCRIPTS_DIR / "a2a.py"), "summon", "unconfirmed-test"],
            text=True,
            capture_output=True,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("--yes-user-confirmed", proc.stderr)

    def test_skill_profile_has_no_overlap(self) -> None:
        prof = sync_mod.load_profile(sync_mod.DEFAULT_PROFILE)
        self.assertIn("agent-to-agent-botmux", prof["portable_skills"])
        self.assertIn("clash-verge-proxy", prof["mac_only_exclude"])

    def test_patrol_schedule_and_feishu_post_self_judgment(self) -> None:
        self.assertEqual(bridge.default_patrol_minutes("coordinator"), 15.0)
        self.assertEqual(bridge.default_patrol_minutes("auditor"), 15.0)
        self.assertEqual(bridge.default_patrol_minutes("worker"), 0.0)
        # Auditor runs 3 minutes earlier than Coordinator
        self.assertEqual(bridge.initial_patrol_delay_seconds("auditor", 15.0), 12.0 * 60.0)
        self.assertEqual(bridge.initial_patrol_delay_seconds("coordinator", 15.0), 15.0 * 60.0)

        # Patrol with FEISHU_POST: SKIP -> suppressed
        ok, to, body = bridge.parse_bridge_directives(
            "FEISHU_POST: SKIP\n无增量风险，已记录本地日志。", role="auditor", is_patrol_only=True, has_human_msg=False
        )
        self.assertFalse(ok)
        self.assertEqual(body, "无增量风险，已记录本地日志。")

        # Patrol with FEISHU_POST: SEND -> posted & NEXT_TARGET stripped from body
        ok2, to2, body2 = bridge.parse_bridge_directives(
            "FEISHU_POST: SEND\nNEXT_TARGET: @worker\n发现并行锁退化，下发 D-003 拆锁。",
            role="coordinator",
            is_patrol_only=True,
            has_human_msg=False,
        )
        self.assertTrue(ok2)
        self.assertEqual(to2, "worker")
        self.assertEqual(body2, "发现并行锁退化，下发 D-003 拆锁。")

        # Even when model omits newline after NEXT_TARGET, strip cleanly
        ok2b, to2b, body2b = bridge.parse_bridge_directives(
            "FEISHU_POST: SEND\nNEXT_TARGET: @user### 标题",
            role="coordinator",
            is_patrol_only=False,
            has_human_msg=True,
        )
        self.assertTrue(ok2b)
        self.assertEqual(to2b, "user")
        self.assertEqual(body2b, "### 标题")

        # Human message ALWAYS gets a reply even if model mistakenly wrote SKIP
        ok3, _, _ = bridge.parse_bridge_directives(
            "FEISHU_POST: SKIP\n当前进展正常。", role="coordinator", is_patrol_only=False, has_human_msg=True
        )
        self.assertTrue(ok3)

    def test_colored_card_roundtrip_slash_commands_and_auditor_shadow_observe(self) -> None:
        tid = "t_card0001"
        card_json = core.build_role_card_json("worker", "codex(seed-astra)@BOE-CN", "coordinator", tid, "MR ready", tag="D-001")
        parsed_card = json.loads(card_json)
        self.assertEqual(parsed_card["schema"], "2.0")
        self.assertEqual(parsed_card["header"]["template"], "green")

        msg = {"message_id": "om_card1", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": card_json}
        # Worker must NOT echo its own card
        self.assertIsNone(core.classify_incoming_message(msg, task_id=tid, for_role="worker"))
        # Coordinator receives it directly
        hit_c = core.classify_incoming_message(msg, task_id=tid, for_role="coordinator")
        self.assertIsNotNone(hit_c)
        self.assertEqual(hit_c["source"], "agent")
        self.assertEqual(hit_c["body"], "MR ready")
        # Auditor does NOT wake on Worker or Coordinator chatter (one-way independent patrol; zero Coord<->Auditor ping-pong)
        self.assertIsNone(core.classify_incoming_message(msg, task_id=tid, for_role="auditor"))
        coord_to_auditor = {
            "message_id": "om_c2a",
            "msg_type": "interactive",
            "sender": {"sender_type": "app"},
            "content": core.build_role_card_json("coordinator", "antigravity@BOE-CN", "auditor", tid, "Please double-check", tag="TURN_REPLY"),
        }
        self.assertIsNone(core.classify_incoming_message(coord_to_auditor, task_id=tid, for_role="auditor"))
        # Human `/auditor` direct message STILL wakes Auditor
        m_ha = {"message_id": "om_ha", "msg_type": "text", "sender": {"id": "ou_u"}, "content": "/auditor 查一下B1归因"}
        hit_ha = core.classify_incoming_message(m_ha, task_id=tid, for_role="auditor")
        self.assertIsNotNone(hit_ha)
        self.assertEqual(hit_ha["body"], "查一下B1归因")

        # Human slash commands (/worker, /auditor, /stop, /pause)
        m_w = {"message_id": "om_s1", "msg_type": "text", "sender": {"id": "ou_u"}, "content": "/worker 先跑单测"}
        hw = core.classify_incoming_message(m_w, task_id=tid, for_role="worker")
        self.assertIsNotNone(hw)
        self.assertEqual(hw["body"], "先跑单测")

        m_stop = {"message_id": "om_s2", "msg_type": "text", "sender": {"id": "ou_u"}, "content": "/stop 归档结束"}
        hs = core.classify_incoming_message(m_stop, task_id=tid, for_role="coordinator")
        self.assertIsNotNone(hs)
        self.assertEqual(hs["control_cmd"], "stop")

        m_help = {"message_id": "om_s3", "msg_type": "text", "sender": {"id": "ou_u"}, "content": "/help"}
        hh = core.classify_incoming_message(m_help, task_id=tid, for_role="coordinator")
        self.assertIsNotNone(hh)
        self.assertEqual(hh["control_cmd"], "help")
        self.assertIsNone(core.classify_incoming_message(m_help, task_id=tid, for_role="worker"))

        m_status = {"message_id": "om_s4", "msg_type": "text", "sender": {"id": "ou_u"}, "content": "/status"}
        hst = core.classify_incoming_message(m_status, task_id=tid, for_role="coordinator")
        self.assertIsNotNone(hst)
        self.assertEqual(hst["control_cmd"], "status")

        # lark-cli rendered `<card title="..." subtitle="...">...</card>` XML format (with literal `->` inside quotes!)
        xml_d001 = (
            f'<card title="🧭 COORDINATOR · antigravity@BOE-CN" '
            f'subtitle="🧭 [COORDINATOR | antigravity@BOE-CN] -> @worker | task={tid} | D-001">\n'
            '「COORDINATOR」 「D-001」\n'
            '**D-001** 启动执行\n'
            '</card>'
        )
        m_xml = {"message_id": "om_xml1", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_d001}
        hw_xml = core.classify_incoming_message(m_xml, task_id=tid, for_role="worker")
        self.assertIsNotNone(hw_xml)
        self.assertEqual(hw_xml["from_role"], "coordinator")
        self.assertEqual(hw_xml["to_role"], "worker")
        self.assertEqual(hw_xml["tag"], "D-001")
        self.assertEqual(hw_xml["body"], "**D-001** 启动执行")
        self.assertIsNone(core.classify_incoming_message(m_xml, task_id=tid, for_role="coordinator"))
        # Auditor ignores Coordinator->Worker D-xxx cards (runs on independent patrol only)
        self.assertIsNone(core.classify_incoming_message(m_xml, task_id=tid, for_role="auditor"))


    def test_coordinator_buffers_auditor_opinions_for_next_turn(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdir = Path(td)
            auditor_msg = {"message_id": "om_a1", "from_role": "auditor", "to_role": "coordinator", "body": "P1 finding"}
            human_msg = {"message_id": "om_h1", "from_role": "human", "to_role": "coordinator", "body": "进度如何"}

            # Auditor-only batch is buffered and does NOT trigger an immediate turn
            trig, cnt = bridge.buffer_auditor_notes_for_coordinator(tdir, [auditor_msg])
            self.assertEqual(cnt, 1)
            self.assertEqual(trig, [])

            # On Coordinator's next natural turn (e.g. patrol or human/worker event), buffered notes drain cleanly
            drained = bridge.drain_buffered_auditor_notes(tdir)
            self.assertEqual(len(drained), 1)
            self.assertEqual(drained[0]["body"], "P1 finding")
            self.assertEqual(bridge.drain_buffered_auditor_notes(tdir), [])

            # Mixed batch preserves human trigger while buffering auditor note
            trig2, cnt2 = bridge.buffer_auditor_notes_for_coordinator(tdir, [auditor_msg, human_msg])
            self.assertEqual(cnt2, 1)
            self.assertEqual(len(trig2), 1)
            self.assertEqual(trig2[0]["message_id"], "om_h1")

    def test_local_worker_signal_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdir = Path(td)
            seq, item = bridge.poll_local_worker_signal(tdir, 0)
            self.assertEqual(seq, 0)
            self.assertIsNone(item)
            wrote = bridge.write_local_worker_signal(tdir, "D-001 done on BOE-CN", "sid-123")
            self.assertEqual(wrote, 1)
            seq2, item2 = bridge.poll_local_worker_signal(tdir, 0)
            self.assertEqual(seq2, 1)
            self.assertIsNotNone(item2)
            self.assertEqual(item2["source"], "local_worker_signal")
            seq3, item3 = bridge.poll_local_worker_signal(tdir, seq2)
            self.assertEqual(seq3, 1)
            self.assertIsNone(item3)

    def test_clean_card_header_and_cross_host_pause_resume_sync(self) -> None:
        tid = "t_sync1234"
        card_json = core.build_role_card_json(
            "coordinator", "antigravity(agy-cli)@BOE-CN", "all", tid, "任务已暂停", tag="PAUSED"
        )
        card_obj = json.loads(card_json)
        self.assertEqual(card_obj["header"]["title"]["content"], "🧭 Coordinator")
        self.assertEqual(card_obj["header"]["subtitle"]["content"], "COORDINATOR → ALL")
        self.assertEqual(len(card_obj["header"]["text_tag_list"]), 1)
        self.assertEqual(card_obj["header"]["text_tag_list"][0]["text"]["content"], "PAUSED")

        # Verify both JSON card and lark-cli XML `<card>` parse PAUSED/RESUMED for Mac Auditor
        xml_paused = '<card title="🧭 Coordinator" subtitle="COORDINATOR → ALL">\n「PAUSED」\n已暂停\n</card>'
        m_pause = {"message_id": "om_p1", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_paused}
        parsed_p = core.classify_incoming_message(m_pause, task_id=tid, for_role="auditor")
        self.assertIsNotNone(parsed_p)
        self.assertEqual(parsed_p["from_role"], "coordinator")
        self.assertEqual(parsed_p["to_role"], "all")
        self.assertEqual(parsed_p["tag"], "PAUSED")

        xml_resumed = '<card title="🧭 Coordinator" subtitle="COORDINATOR → ALL">\n「RESUMED」\n已恢复\n</card>'
        m_resume = {"message_id": "om_r1", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_resumed}
        parsed_r = core.classify_incoming_message(m_resume, task_id=tid, for_role="auditor")
        self.assertIsNotNone(parsed_r)
        self.assertEqual(parsed_r["tag"], "RESUMED")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261202_1900_sync-test"
            tdir.mkdir()
            roles = {
                "coordinator": {"enabled": True, "agent": "antigravity", "host": "BOE-CN", "model_route": "agy-cli"},
                "worker": {"enabled": True, "agent": "codex", "host": "BOE-CN", "model_route": "codex-modelhub"},
                "auditor": {"enabled": True, "agent": "claude-code", "host": "mac", "model_route": "claude-proxy"},
            }
            manifest = {
                "schema_version": 2,
                "task_id": tid,
                "initial_slug": tdir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "feishu": {"chat_id": "oc_test"},
                "roles": roles,
                "files": dict(core.DEFAULT_FILES),
            }
            (tdir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            task = core.find_task(root, tid)

            # PAUSED card switches local Mac status to paused and consumes card without waking LLM
            st1, rem1 = bridge.apply_lifecycle_sync_from_batch(task, "auditor", [parsed_p])
            self.assertEqual(st1, "paused")
            self.assertEqual(rem1, [])
            self.assertEqual(core.find_task(root, tid)["status"], "paused")

            # RESUMED card switches local Mac status back to active without wasting an LLM turn
            task2 = core.find_task(root, tid)
            st2, rem2 = bridge.apply_lifecycle_sync_from_batch(task2, "auditor", [parsed_r])
            self.assertEqual(st2, "active")
            self.assertEqual(rem2, [])
            self.assertEqual(core.find_task(root, tid)["status"], "active")

            # Purple NEED_INPUT card rendering + auto-pause sync + human pass-through + implicit wake on worker dispatch
            purple_json = core.build_role_card_json(
                "coordinator", "antigravity(agy-cli)@BOE-CN", "all", tid, "请确认方案 A/B", tag="NEED_INPUT"
            )
            purple_obj = json.loads(purple_json)
            self.assertEqual(purple_obj["header"]["template"], "purple")
            self.assertEqual(purple_obj["header"]["title"]["content"], "🟣 Coordinator")
            self.assertEqual(purple_obj["header"]["subtitle"]["content"], "COORDINATOR → ALL")
            self.assertEqual(purple_obj["header"]["text_tag_list"][0]["color"], "purple")

            ts, stripped = bridge.extract_task_state_directive("TASK_STATE: NEED_INPUT\n请拍板")
            self.assertEqual(ts, "NEED_INPUT")
            self.assertEqual(stripped, "请拍板")
            ts_done, stripped_done = bridge.extract_task_state_directive("TASK_STATE: DONE_PAUSED\n全部完成")
            self.assertEqual(ts_done, "DONE_PAUSED")
            self.assertEqual(stripped_done, "全部完成")

            xml_need = '<card title="🟣 Coordinator" subtitle="COORDINATOR → ALL">\n「NEED_INPUT」\n请拍板\n</card>'
            parsed_need = core.classify_incoming_message(
                {"message_id": "om_n1", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_need},
                task_id=tid,
                for_role="auditor",
            )
            self.assertIsNotNone(parsed_need)
            self.assertEqual(parsed_need["tag"], "NEED_INPUT")

            task3 = core.find_task(root, tid)
            st3, rem3 = bridge.apply_lifecycle_sync_from_batch(task3, "auditor", [parsed_need])
            self.assertEqual(st3, "paused")
            self.assertEqual(rem3, [])
            self.assertEqual(core.find_task(root, tid)["status"], "paused")

            # Direct human /auditor message still passes through while paused; Coordinator->Worker dispatch auto-resumes!
            human_msg = core.classify_incoming_message(
                {"message_id": "om_h1", "msg_type": "text", "sender": {"sender_type": "user"}, "content": "/auditor 查一下"},
                task_id=tid,
                for_role="auditor",
            )
            task4 = core.find_task(root, tid)
            st4, rem4 = bridge.apply_lifecycle_sync_from_batch(task4, "auditor", [human_msg])
            self.assertEqual(st4, "paused")
            self.assertEqual(len(rem4), 1)

            xml_dispatch = '<card title="🧭 Coordinator" subtitle="COORDINATOR → WORKER">\n「RESUMED」\n继续执行 D-028\n</card>'
            parsed_disp_aud = core.classify_incoming_message(
                {"message_id": "om_d28", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_dispatch},
                task_id=tid,
                for_role="auditor",
            )
            self.assertIsNotNone(parsed_disp_aud)
            task5 = core.find_task(root, tid)
            st5, rem5 = bridge.apply_lifecycle_sync_from_batch(task5, "auditor", [parsed_disp_aud])
            self.assertEqual(st5, "active")
            self.assertEqual(rem5, [])
            self.assertEqual(core.find_task(root, tid)["status"], "active")

            # And Worker executes the body of a RESUMED @worker dispatch card!
            parsed_disp_w = core.classify_incoming_message(
                {"message_id": "om_d28", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_dispatch},
                task_id=tid,
                for_role="worker",
            )
            task6 = core.find_task(root, tid)
            task6["_manifest"]["status"] = "paused"
            task6["status"] = "paused"
            core.save_manifest(task6)
            st6, rem6 = bridge.apply_lifecycle_sync_from_batch(task6, "worker", [parsed_disp_w])
            self.assertEqual(st6, "active")
            self.assertEqual(len(rem6), 1)

    def test_sideband_user_card_routing_pause_passthrough_and_chinese_lookup(self) -> None:
        tid = "t_side0001"
        # 1. Sideband Card 2.0 renders turquoise header & parses identically to human message (JSON + lark-cli XML)
        card_json = core.build_role_card_json("user", "Agent 旁路", "coordinator", tid, "现在进度如何？", tag="SIDEBAND")
        obj = json.loads(card_json)
        self.assertEqual(obj["header"]["template"], "turquoise")
        self.assertEqual(obj["header"]["title"]["content"], "💬 User (Agent 旁路)")
        self.assertEqual(obj["header"]["subtitle"]["content"], "USER → COORDINATOR")

        m_json = {"message_id": "om_sb1", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": card_json}
        hit_c = core.classify_incoming_message(m_json, task_id=tid, for_role="coordinator")
        self.assertIsNotNone(hit_c)
        self.assertEqual(hit_c["source"], "human")
        self.assertEqual(hit_c["via"], "sideband")
        self.assertEqual(hit_c["from_role"], "human")
        self.assertEqual(hit_c["body"], "现在进度如何？")
        self.assertIsNone(core.classify_incoming_message(m_json, task_id=tid, for_role="worker"))

        # XML format targeting worker & auditor & slash control command
        xml_w = '<card title="💬 User (Agent 旁路)" subtitle="USER → WORKER">\n「SIDEBAND」\n先跑单测再开 MR\n</card>'
        hit_w = core.classify_incoming_message(
            {"message_id": "om_sb2", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_w},
            task_id=tid, for_role="worker",
        )
        self.assertIsNotNone(hit_w)
        self.assertEqual(hit_w["source"], "human")
        self.assertEqual(hit_w["body"], "先跑单测再开 MR")

        xml_a = '<card title="💬 User (Agent 旁路)" subtitle="USER → AUDITOR">\n「SIDEBAND」\n复核下 NM05\n</card>'
        hit_a = core.classify_incoming_message(
            {"message_id": "om_sb3", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_a},
            task_id=tid, for_role="auditor",
        )
        self.assertIsNotNone(hit_a)
        self.assertEqual(hit_a["source"], "human")
        self.assertEqual(hit_a["body"], "复核下 NM05")

        xml_cmd = '<card title="💬 User (Agent 旁路)" subtitle="USER → COORDINATOR">\n「CMD:/pause」\n/pause\n</card>'
        hit_cmd = core.classify_incoming_message(
            {"message_id": "om_sb4", "msg_type": "interactive", "sender": {"sender_type": "app"}, "content": xml_cmd},
            task_id=tid, for_role="coordinator",
        )
        self.assertIsNotNone(hit_cmd)
        self.assertEqual(hit_cmd["control_cmd"], "pause")

        # 2. Reply matcher for `say --wait`
        msgs = [
            {"message_id": "om_0", "from_role": "coordinator", "body": "old"},
            {"message_id": "om_sb1", "from_role": "user", "body": "问进度"},
            {"message_id": "om_r1", "from_role": "coordinator", "body": "最新进展"},
        ]
        replies = core.find_sideband_replies(msgs, after_message_id="om_sb1", expected_roles={"coordinator"})
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies[0]["message_id"], "om_r1")

        # 3. find_task matches Chinese feishu.chat_name & description + local inspect CLI works
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261203_1400_sideband-demo"
            manifest = {
                "schema_version": 2,
                "mode": "feishu_single_bot",
                "task_id": tid,
                "initial_slug": tdir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "采购系统旁路通道验证",
                "feishu": {"chat_id": "oc_sb", "chat_name": "[A2A] 采购旁路测试群", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "mac", "current-gui", tid),
                    "worker": core.validate_role_spec("worker", "codex", "mac", "codex-modelhub", tid),
                    "auditor": core.validate_role_spec("auditor", "none", "mac", "", tid),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            core.init_task_files_locally(tdir, manifest)
            self.assertEqual(core.find_task(root, "采购旁路")["task_id"], tid)
            self.assertEqual(core.find_task(root, "通道验证")["task_id"], tid)

            proc = subprocess.run(
                [sys.executable, str(SCRIPT_DIR / "a2a_botmux.py"), "--root", str(root), "inspect", "采购旁路", "--no-remote", "--messages", "0", "--json"],
                text=True, capture_output=True, check=True,
            )
            snap = json.loads(proc.stdout)
            self.assertEqual(snap["task_id"], tid)
            self.assertEqual(snap["feishu"]["chat_name"], "[A2A] 采购旁路测试群")

    def test_feishu_card_markdown_newline_normalization(self) -> None:
        glued = (
            "> - **并行在途**：6 路满载### 28 题实时进度| 状态 | 题数 |\n"
            "|---|---|\n"
            "| 进 S3 | 2 |- **模型可用性**：`0% err`"
        )
        fixed = core.normalize_feishu_card_markdown(glued)
        self.assertIn("6 路满载\n\n### 28 题实时进度\n\n| 状态 | 题数 |", fixed)
        self.assertIn("| 进 S3 | 2 |\n\n- **模型可用性**", fixed)

    def test_summon_validates_inputs_before_creating_feishu_group(self):
        import argparse
        from unittest import mock

        with tempfile.TemporaryDirectory() as td:
            base = dict(
                root=Path(td),
                name="demo-task",
                prefix="",
                task_id="",
                yes_user_confirmed=True,
                chat_name="演示任务",
                chat_id="",
                desc="desc",
                repo=[],
                protect=[],
                autonomy="local_only",
                coord_agent="antigravity",
                coord_host="mac",
                coord_model="current-gui",
                worker_agent="claude-code",
                worker_host="mac",
                worker_model="claude-proxy:opus",
                auditor_agent="none",
                auditor_host="mac",
                auditor_model="",
                allow_devbox_ferry=False,
                bot_app_id=core.DEFAULT_BOT_APP_ID,
                owner_open_id=core.DEFAULT_OWNER_OPEN_ID,
                d001_title="init",
                d001_detail="line1\nline2",
                skip_skill_sync=False,
                no_start_tmux=True,
            )
            with mock.patch.object(core, "create_feishu_task_group") as mock_create, \
                 mock.patch.object(core.subprocess, "run") as mock_subproc:
                with self.assertRaises(ValueError):
                    core.cmd_summon(argparse.Namespace(**base))
                mock_create.assert_not_called()
                mock_subproc.assert_not_called()

            with mock.patch.object(core, "create_feishu_task_group") as mock_create:
                with self.assertRaises(ValueError):
                    core.cmd_summon(argparse.Namespace(**{**base, "d001_detail": "a | b"}))
                mock_create.assert_not_called()

    def test_recursive_cleanup_respects_playbook_patterns_and_skips_worktrees(self):
        with tempfile.TemporaryDirectory() as td:
            task_dir = Path(td) / "20261203_1700_demo"
            deep_host_tmp = task_dir / "outputs/exp/run1/case1/r0/a1/host/tmp"
            deep_staging = task_dir / "outputs/exp/run1/case1/r0/a1/runs/c1/staging"
            deep_wire = task_dir / "outputs/exp/run1/case1/r0/a1/result/judge/wire_tree.json"
            viewer_tmp = task_dir / "outputs/exp/reports/d095-models-viewer"
            evoale_build = task_dir / "outputs/exp/runtime-d067/evoale/build"
            normal_build = task_dir / "outputs/keep/build"
            keep_report = task_dir / "outputs/exp/reports/summary.md"
            wt_tmp = task_dir / "worktrees/repo-a/tmp"
            wt_staging = task_dir / "worktrees/repo-a/staging"

            for d in (deep_host_tmp, deep_staging, viewer_tmp, evoale_build, normal_build, wt_tmp, wt_staging):
                d.mkdir(parents=True, exist_ok=True)
                (d / "dummy.txt").write_text("x", encoding="utf-8")
            deep_wire.parent.mkdir(parents=True, exist_ok=True)
            deep_wire.write_text("{}", encoding="utf-8")
            keep_report.parent.mkdir(parents=True, exist_ok=True)
            keep_report.write_text("# ok\n", encoding="utf-8")

            # 1) Core default only cleans generic tmp/cache (recursively), not skill-specific staging/wire_tree.json
            removed_core = core.clean_task_runtime_junk(task_dir)
            self.assertIn("outputs/exp/run1/case1/r0/a1/host/tmp", removed_core)
            self.assertFalse(deep_host_tmp.exists())
            self.assertTrue(deep_staging.exists())
            self.assertTrue(deep_wire.exists())
            self.assertTrue(wt_tmp.exists())

            # 2) Playbook-declared patterns remove nested skill junk while sparing normal_build & worktrees/
            patterns = core.effective_cleanup_patterns(
                {"cleanup_patterns": ["staging", "wire_tree.json", "*-models-viewer"]},
                extra_patterns=["evoale/build"],
            )
            removed_skill = core.clean_task_runtime_junk(task_dir, extra_patterns=patterns)
            self.assertFalse(deep_staging.exists())
            self.assertFalse(deep_wire.exists())
            self.assertFalse(viewer_tmp.exists())
            self.assertFalse(evoale_build.exists())
            self.assertIn("outputs/exp/runtime-d067/evoale/build", removed_skill)
            self.assertTrue(normal_build.exists())
            self.assertTrue(keep_report.exists())
            self.assertTrue(wt_tmp.exists())
            self.assertTrue(wt_staging.exists())

    def test_prune_task_worktrees_removes_clean_and_preserves_dirty(self):
        import subprocess

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo = root / "origin-repo"
            repo.mkdir()
            subprocess.run(["git", "-C", str(repo), "init", "-b", "main"], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
            (repo / "README.md").write_text("hello\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "README.md"], check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)

            task_dir = root / "task"
            wt_clean = task_dir / "worktrees/repo-clean"
            wt_dirty = task_dir / "worktrees/repo-dirty"
            wt_clean.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "-C", str(repo), "worktree", "add", "-b", "b-clean", str(wt_clean)], check=True, capture_output=True)
            subprocess.run(["git", "-C", str(repo), "worktree", "add", "-b", "b-dirty", str(wt_dirty)], check=True, capture_output=True)
            (wt_dirty / "uncommitted.txt").write_text("wip\n", encoding="utf-8")

            removed, skipped = core.prune_task_worktrees(task_dir)
            self.assertEqual(removed, ["worktrees/repo-clean"])
            self.assertFalse(wt_clean.exists())
            self.assertTrue(wt_dirty.exists())
            self.assertEqual(len(skipped), 1)
            self.assertEqual(skipped[0]["path"], "worktrees/repo-dirty")
            self.assertEqual(skipped[0]["reason"], "dirty_uncommitted_changes")

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_local_mode_plan_and_summon_skip_feishu_and_default_current_gui(self, _mock_host):
        import io
        from contextlib import redirect_stdout

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # 1) plan --mode local defaults coordinator to antigravity(current-gui)@mac and skips Feishu
            plan_buf = io.StringIO()
            with (
                mock.patch.object(core, "create_feishu_task_group", side_effect=AssertionError("must not touch Feishu")),
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "a2a_botmux.py", "--root", str(root), "plan", "local-demo",
                        "--mode", "local",
                        "--worker-host", "mac",
                        "--auditor-agent", "claude-code",
                        "--skip-preflight", "--json",
                    ],
                ),
                redirect_stdout(plan_buf),
            ):
                core.main()
            plan_data = json.loads(plan_buf.getvalue())
            self.assertEqual(plan_data["mode"], "local")
            self.assertEqual(plan_data["roles"]["coordinator"]["host"], "mac")
            self.assertEqual(plan_data["roles"]["coordinator"]["model_route"], "current-gui")
            self.assertEqual(plan_data["roles"]["coordinator"]["tmux_session"], "")
            self.assertEqual(plan_data["roles"]["worker"]["host"], "mac")
            self.assertIn("`local`", plan_data["markdown"])

            # 2) summon --mode local creates task dir, writes D-001, enqueues inbox-worker.jsonl, zero Feishu calls
            sum_buf = io.StringIO()
            with (
                mock.patch.object(core, "create_feishu_task_group", side_effect=AssertionError("must not create group")),
                mock.patch.object(core, "send_role_feishu_message", side_effect=AssertionError("must not post feishu")),
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "a2a_botmux.py", "--root", str(root), "summon", "local-demo",
                        "--mode", "local",
                        "--yes-user-confirmed",
                        "--worker-host", "mac",
                        "--auditor-agent", "none",
                        "--no-start-tmux",
                        "--d001-title", "跑通本地模式",
                        "--d001-detail", "执行本地任务并写 state.md",
                    ],
                ),
                redirect_stdout(sum_buf),
            ):
                core.main()
            out = json.loads(sum_buf.getvalue())
            self.assertTrue(out["ok"])
            self.assertEqual(out["mode"], "local")
            self.assertEqual(out["chat_id"], "")
            task_dir = Path(out["local_task_dir"])
            manifest = json.loads((task_dir / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["mode"], "local_files")
            self.assertTrue(core.is_local_mode(manifest))
            self.assertFalse((task_dir / "feishu-chat.jsonl").exists())

            # Initial D-001 must be queued in worker inbox and cursor advances once read
            items = core.poll_local_inbox(task_dir, "worker")
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["tag"], "D-001")
            self.assertIn("跑通本地模式", items[0]["body"])
            self.assertEqual(core.poll_local_inbox(task_dir, "worker"), [])

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_local_mode_dispatch_and_append_decision_inbox_roundtrip(self, _mock_host):
        import io
        from contextlib import redirect_stdout

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "a2a_botmux.py", "--root", str(root), "summon", "disp-demo",
                        "--mode", "local", "--yes-user-confirmed",
                        "--worker-host", "mac", "--auditor-agent", "claude-code",
                        "--no-start-tmux", "--task-id", "t_disp0001",
                    ],
                ),
                redirect_stdout(io.StringIO()),
            ):
                core.main()
            task_dir = Path(core.find_task(root, "t_disp0001")["paths"]["dir"])
            core.poll_local_inbox(task_dir, "worker")  # drain D-001

            # append-decision --dispatch writes decisions.md + queues worker inbox with Codex anti-defensive prefix
            dec_buf = io.StringIO()
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "a2a_botmux.py", "--root", str(root), "append-decision", "t_disp0001",
                        "--id", "D-002", "--title", "修复缓存", "--detail", "修改缓存超时为 2s",
                        "--dispatch",
                    ],
                ),
                redirect_stdout(dec_buf),
            ):
                core.main()
            dec_res = json.loads(dec_buf.getvalue())
            self.assertTrue(dec_res["dispatched_message_id"].startswith("local_"))
            w_msgs = core.poll_local_inbox(task_dir, "worker")
            self.assertEqual(len(w_msgs), 1)
            self.assertEqual(w_msgs[0]["tag"], "D-002")
            self.assertIn("反过度防御提醒", w_msgs[0]["body"])

            # dispatch to auditor queues inbox-auditor.jsonl without touching Feishu
            aud_buf = io.StringIO()
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "a2a_botmux.py", "--root", str(root), "dispatch", "t_disp0001",
                        "--to", "auditor", "--tag", "AUDIT-1", "--body", "复核缓存边界条件",
                    ],
                ),
                redirect_stdout(aud_buf),
            ):
                core.main()
            aud_res = json.loads(aud_buf.getvalue())
            self.assertTrue(aud_res["ok"])
            self.assertEqual(aud_res["to"], "auditor")
            a_msgs = core.poll_local_inbox(task_dir, "auditor")
            self.assertEqual(len(a_msgs), 1)
            self.assertEqual(a_msgs[0]["tag"], "AUDIT-1")
            self.assertEqual(a_msgs[0]["body"], "复核缓存边界条件")

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_local_mode_execute_role_turn_reuses_session_id_and_rotates_on_reset(self, _mock_host):
        import io
        from contextlib import redirect_stdout

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "a2a_botmux.py", "--root", str(root), "summon", "resume-demo",
                        "--mode", "local", "--yes-user-confirmed",
                        "--worker-host", "mac", "--auditor-agent", "none",
                        "--no-start-tmux", "--task-id", "t_resm0001",
                    ],
                ),
                redirect_stdout(io.StringIO()),
            ):
                core.main()
            task_dir = Path(core.find_task(root, "t_resm0001")["paths"]["dir"])

            seen_sids: list[str] = []

            def fake_codex(_spec, _workdir, _prompt, sid):
                seen_sids.append(sid)
                if not sid:
                    return ("11111111-1111-1111-1111-111111111111" if len(seen_sids) == 1 else "22222222-2222-2222-2222-222222222222"), f"reply-{len(seen_sids)}"
                return sid, f"resumed-reply-{len(seen_sids)}"

            with (
                mock.patch.object(bridge, "run_codex_turn", side_effect=fake_codex),
                mock.patch.object(core, "send_role_feishu_message", side_effect=AssertionError("must not call Feishu")),
            ):
                # Turn 1: fresh session -> locks sid1
                r1 = bridge.execute_role_turn(
                    task_dir, "worker", [{"from_role": "coordinator", "tag": "D-001", "body": "step 1"}]
                )
                self.assertEqual(r1["session_id"], "11111111-1111-1111-1111-111111111111")
                self.assertFalse(r1["resumed"])

                # Turn 2: MUST pass sid1 into run_codex_turn (native --resume)
                r2 = bridge.execute_role_turn(
                    task_dir, "worker", [{"from_role": "coordinator", "tag": "D-002", "body": "step 2"}]
                )
                self.assertEqual(r2["session_id"], "11111111-1111-1111-1111-111111111111")
                self.assertTrue(r2["resumed"])

                # Turn 3: explicit reset_session rotates to sid2 and archives sid1
                r3 = bridge.execute_role_turn(
                    task_dir,
                    "worker",
                    [{"from_role": "coordinator", "tag": "D-003", "body": "fresh", "reset_session": True}],
                )
                self.assertEqual(r3["session_id"], "22222222-2222-2222-2222-222222222222")
                self.assertEqual(r3["previous_session_id"], "11111111-1111-1111-1111-111111111111")
                self.assertFalse(r3["resumed"])

            self.assertEqual(seen_sids, ["", "11111111-1111-1111-1111-111111111111", ""])
            manifest = json.loads((task_dir / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["roles"]["worker"]["cli_session_id"], "22222222-2222-2222-2222-222222222222")
            self.assertEqual(manifest["roles"]["worker"]["previous_session_ids"], ["11111111-1111-1111-1111-111111111111"])
            sig = core.read_local_role_signal(task_dir, "worker")
            self.assertEqual(sig["seq"], 3)
            self.assertEqual(sig["session_id"], "22222222-2222-2222-2222-222222222222")

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_local_mode_inspect_and_close_skip_feishu_and_devbox_when_mac_only(self, _mock_host):
        import io
        from contextlib import redirect_stdout

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "a2a_botmux.py", "--root", str(root), "summon", "close-local",
                        "--mode", "local", "--yes-user-confirmed",
                        "--worker-host", "mac", "--auditor-agent", "none",
                        "--no-start-tmux", "--task-id", "t_clos0001",
                    ],
                ),
                redirect_stdout(io.StringIO()),
            ):
                core.main()

            insp_buf = io.StringIO()
            with (
                mock.patch.object(core, "fetch_recent_feishu_messages", side_effect=AssertionError("no feishu in local")),
                mock.patch.object(
                    sys,
                    "argv",
                    ["a2a_botmux.py", "--root", str(root), "inspect", "t_clos0001", "--no-remote", "--json"],
                ),
                redirect_stdout(insp_buf),
            ):
                core.main()
            snap = json.loads(insp_buf.getvalue())
            self.assertEqual(snap["mode"], "local_files")
            self.assertEqual(snap["recent_messages"], [])

            close_buf = io.StringIO()
            with (
                mock.patch.object(core, "run_on_host", side_effect=AssertionError("mac-only local close must not SSH")),
                mock.patch.object(
                    sys,
                    "argv",
                    ["a2a_botmux.py", "--root", str(root), "close", "t_clos0001"],
                ),
                redirect_stdout(close_buf),
            ):
                core.main()
            cres = json.loads(close_buf.getvalue())
            self.assertEqual(cres["status"], "closed")
            self.assertEqual(cres["exported_messages"], 0)
            self.assertEqual(cres["merged_to"], "")

    def test_feishu_voice_metadata_chunking_and_cache(self) -> None:
        xml_msg = {
            "message_id": "om_v001",
            "msg_type": "audio",
            "sender": {"id": "ou_u1", "name": "俞文康"},
            "content": '<audio key="file_v3_abc123" duration="8s"/>',
        }
        meta = fvoice.extract_audio_metadata(xml_msg)
        self.assertIsNotNone(meta)
        self.assertEqual(meta["file_key"], "file_v3_abc123")
        self.assertEqual(meta["duration_label"], "8s")

        json_msg = {
            "message_id": "om_v002",
            "msg_type": "audio",
            "content": json.dumps({"file_key": "file_v3_xyz", "duration": 12400}),
        }
        meta2 = fvoice.extract_audio_metadata(json_msg)
        self.assertIsNotNone(meta2)
        self.assertEqual(meta2["file_key"], "file_v3_xyz")
        self.assertEqual(meta2["duration_label"], "12s")

        # Chunking: <=55s stays 1 chunk; 120s splits cleanly into 3 chunks (50s + 50s + 20s)
        short_pcm = b"\x00\x01" * (16000 * 10)
        self.assertEqual(len(fvoice.split_pcm_chunks(short_pcm)), 1)
        long_pcm = b"\x00\x01" * (16000 * 120)
        chunks = fvoice.split_pcm_chunks(long_pcm)
        self.assertEqual(len(chunks), 3)
        self.assertTrue(all(len(c) % 2 == 0 for c in chunks))

        calls: list[dict] = []

        def fake_lark(argv, *, stdin_text=None, cwd=None, env=None):
            if "+messages-resources-download" in argv:
                out_idx = argv.index("--output") + 1
                saved = Path(cwd) / argv[out_idx]
                saved.write_bytes(b"OggS_fake_opus")
                return {"ok": True, "data": {"saved_path": str(saved)}}
            if "/open-apis/speech_to_text/v1/speech/file_recognize" in argv:
                payload = json.loads(stdin_text)
                calls.append(payload)
                return {"ok": True, "data": {"recognition_text": "帮我看看进度，不要停掉任务。"}}
            raise AssertionError(f"unexpected lark call: {argv}")

        with tempfile.TemporaryDirectory() as td:
            tdir = Path(td)
            with mock.patch.object(fvoice, "decode_audio_to_pcm16k", return_value=short_pcm):
                r1 = fvoice.resolve_audio_message(xml_msg, tdir, run_lark_fn=fake_lark)
                self.assertTrue(r1["ok"])
                self.assertEqual(r1["text"], "帮我看看进度，不要停掉任务。")
                self.assertEqual(len(calls), 1)
                self.assertEqual(len(calls[0]["config"]["file_id"]), 16)

                # Second call MUST hit cache (0 additional ASR API calls)
                r2 = fvoice.resolve_audio_message(xml_msg, tdir, run_lark_fn=fake_lark)
                self.assertTrue(r2["ok"])
                self.assertEqual(r2["text"], r1["text"])
                self.assertEqual(len(calls), 1)

    def test_feishu_voice_routing_safety_and_coordinator_card_echo(self) -> None:
        tid = "t_voice01"
        audio_msg = {
            "message_id": "om_voice_99",
            "create_time": "2026-12-04T13:30:00+08:00",
            "msg_type": "audio",
            "sender": {"id": "ou_u1", "name": "俞文康"},
            "content": '<audio key="file_v3_test" duration="6s"/>',
        }
        # Even if ASR transcript starts with `/stop`, voice MUST NEVER fire destructive control_cmd
        vr_ok = {
            "ok": True,
            "duration_label": "6s",
            "duration_sec": 6.0,
            "text": "/stop 先别停，先看看进度",
            "audio_path": "/tmp/om_voice_99.opus",
            "engine": "feishu_speech_to_text",
            "chunks": 1,
        }
        # Worker & Auditor ignore audio completely
        self.assertIsNone(core.classify_incoming_message(audio_msg, task_id=tid, for_role="worker", voice_result=vr_ok))
        self.assertIsNone(core.classify_incoming_message(audio_msg, task_id=tid, for_role="auditor", voice_result=vr_ok))

        # Coordinator receives USER_VOICE with control_cmd=""
        hit = core.classify_incoming_message(audio_msg, task_id=tid, for_role="coordinator", voice_result=vr_ok)
        self.assertIsNotNone(hit)
        self.assertEqual(hit["tag"], "USER_VOICE")
        self.assertEqual(hit["control_cmd"], "")
        self.assertEqual(hit["via"], "feishu_voice")
        self.assertEqual(hit["voice_meta"]["transcript"], "/stop 先别停，先看看进度")

        # Fast-command cursor (`coordinator_cmd`) MUST skip voice ASR completely
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261204_1330_voice"
            manifest = {
                "schema_version": 2,
                "mode": "feishu_single_bot",
                "task_id": tid,
                "initial_slug": tdir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "voice test",
                "feishu": {"chat_id": "oc_vtest", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", tid),
                    "worker": core.validate_role_spec("worker", "codex", "BOE-CN", "", tid),
                    "auditor": core.validate_role_spec("auditor", "none", "mac", "", tid),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            core.init_task_files_locally(tdir, manifest)
            task = core.find_task(root, tid)

            with (
                mock.patch.object(core, "run_lark_json", return_value={"ok": True, "data": {"messages": [audio_msg]}}),
                mock.patch.object(fvoice, "resolve_audio_message", side_effect=AssertionError("fast-cmd must not run ASR")),
            ):
                fast_items = core.poll_task_messages(task, "coordinator", cursor_key="coordinator_cmd")
                self.assertEqual(len(fast_items), 1)
                self.assertEqual(fast_items[0]["control_cmd"], "")

            # Coordinator reply card automatically prepends `> 🎤 **语音转写（6s）**：...`
            sent_cards: list[dict] = []

            def fake_send(chat_id, **kwargs):
                sent_cards.append({"chat_id": chat_id, **kwargs})
                return {"ok": True}

            with (
                mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid_v1", "FEISHU_POST: SEND\nNEXT_TARGET: @user\n收到，已核查进度。")),
                mock.patch.object(core, "send_role_feishu_message", side_effect=fake_send),
            ):
                bridge.execute_role_turn(tdir, "coordinator", [hit])
            self.assertEqual(len(sent_cards), 1)
            self.assertIn("> 🎤 **语音转写（6s）**：/stop 先别停，先看看进度", sent_cards[0]["body"])
            self.assertIn("收到，已核查进度。", sent_cards[0]["body"])

            # Voice ASR error short-circuits WITHOUT calling LLM
            err_item = core.classify_incoming_message(
                audio_msg, task_id=tid, for_role="coordinator", voice_result={"ok": False, "error": "empty audio", "duration_label": "6s"}
            )
            sent_cards.clear()
            with (
                mock.patch.object(bridge, "run_agy_cli_turn", side_effect=AssertionError("LLM must not run on voice error")),
                mock.patch.object(core, "send_role_feishu_message", side_effect=fake_send),
            ):
                bridge.execute_role_turn(tdir, "coordinator", [err_item])
            self.assertEqual(len(sent_cards), 1)
            self.assertEqual(sent_cards[0]["tag"], "VOICE_ERR")
            self.assertIn("empty audio", sent_cards[0]["body"])

    def test_coordinator_interrupt_controller_and_confirm_header(self) -> None:
        ctrl = bridge.CoordinatorInterruptController()
        ctrl.begin_turn(["om_1"])
        # Self-message seen by main loop must NOT interrupt its own turn
        self.assertFalse(ctrl.notify_new_human_message("om_1"))
        self.assertFalse(ctrl.interrupt_event.is_set())
        # Newer human message DOES interrupt active turn
        self.assertTrue(ctrl.notify_new_human_message("om_2"))
        self.assertTrue(ctrl.interrupt_event.is_set())
        ctrl.end_turn()

        # Confirm header formatting: single plain text -> "", single voice -> single blockquote, 2+ -> numbered list
        m_txt = {"message_id": "om_t1", "source": "human", "body": "现在进度如何？"}
        m_v1 = {
            "message_id": "om_v1",
            "source": "human",
            "via": "feishu_voice",
            "body": "先查下进度",
            "voice_meta": {"ok": True, "duration_label": "6s", "transcript": "先查下进度"},
        }
        m_v2 = {
            "message_id": "om_v2",
            "source": "human",
            "via": "feishu_voice",
            "body": "顺便看看MR状态",
            "voice_meta": {"ok": True, "duration_label": "4s", "transcript": "顺便看看MR状态"},
        }
        self.assertEqual(bridge.build_human_confirm_header([m_txt]), "")
        self.assertEqual(bridge.build_human_confirm_header([m_v1]), "> 🎤 **语音转写（6s）**：先查下进度")
        multi_hdr = bridge.build_human_confirm_header([m_v1, m_v2], was_preempted=True)
        self.assertIn("已一并收到（2 条）", multi_hdr)
        self.assertIn("1. 🎤（6s）先查下进度", multi_hdr)
        self.assertIn("2. 🎤（4s）顺便看看MR状态", multi_hdr)

    def test_agy_stream_json_user_input_ack_and_preemption(self) -> None:
        import os
        import stat
        import threading

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            fake_bin = td_path / "bin"
            fake_bin.mkdir()
            fake_agy = fake_bin / "agy"
            fake_agy.write_text(
                f"#!{sys.executable}\n"
                "import json, os, pathlib, signal, sys, time\n"
                "mode = os.environ.get('FAKE_AGY_MODE', 'commit_then_sleep')\n"
                "ready = pathlib.Path(os.environ['FAKE_AGY_READY'])\n"
                "def _on_sig(signum, frame):\n"
                "    print(json.dumps({'event':'result','result':{'conversation_id':'sid_live_1','status':'ERROR','error':'interrupted'}}), flush=True)\n"
                "    sys.exit(1)\n"
                "signal.signal(signal.SIGINT, _on_sig)\n"
                "print(json.dumps({'event':'init','conversation_id':'sid_live_1'}), flush=True)\n"
                "if mode in ('commit_then_sleep', 'stale_step_then_sleep'):\n"
                "    print(json.dumps({'event':'step_update','step_update':{'conversation_id':'sid_live_1','step_index':12,'state':'DONE','step_type':'user_input'}}), flush=True)\n"
                "    ready.write_text('ready')\n"
                "    time.sleep(10)\n"
                "elif mode == 'cold_sleep':\n"
                "    ready.write_text('ready')\n"
                "    time.sleep(10)\n",
                encoding="utf-8",
            )
            fake_agy.chmod(fake_agy.stat().st_mode | stat.S_IEXEC)

            def _run_case(mode: str, last_idx: int) -> tuple[str, str, dict]:
                ready_file = td_path / f"ready_{mode}_{last_idx}.flag"
                if ready_file.exists():
                    ready_file.unlink()
                env = dict(os.environ)
                env["PATH"] = f"{fake_bin}:{env.get('PATH', '')}"
                env["FAKE_AGY_MODE"] = mode
                env["FAKE_AGY_READY"] = str(ready_file)
                evt = threading.Event()

                def _trigger_once_ready() -> None:
                    import time as _t
                    deadline = _t.monotonic() + 5.0
                    while _t.monotonic() < deadline and not ready_file.exists():
                        _t.sleep(0.02)
                    _t.sleep(0.15)
                    evt.set()

                trig = threading.Thread(target=_trigger_once_ready, daemon=True)
                trig.start()
                try:
                    with mock.patch.object(core, "enriched_env", return_value=env):
                        return bridge.run_agy_cli_turn(
                            td_path,
                            "hello",
                            "sid_live_1",
                            "agy-cli:gemini-4-neon-high",
                            interrupt_event=evt,
                            last_user_input_step_index=last_idx,
                        )
                finally:
                    trig.join(timeout=2.0)

            # Case A: user_input DONE with step_index=12 > -1 -> committed=True
            sid_a, reply_a, meta_a = _run_case("commit_then_sleep", -1)
            self.assertEqual(sid_a, "sid_live_1")
            self.assertEqual(reply_a, "")
            self.assertTrue(meta_a["interrupted"])
            self.assertTrue(meta_a["user_input_committed"])
            self.assertEqual(meta_a["last_user_input_step_index"], 12)
            self.assertIn("model_health", meta_a)
            self.assertEqual(meta_a["model_health"]["error_queue_events"]["total"], 0)

            # Case B: killed during cold startup before user_input DONE -> committed=False
            _, _, meta_b = _run_case("cold_sleep", -1)
            self.assertTrue(meta_b["interrupted"])
            self.assertFalse(meta_b["user_input_committed"])
            self.assertGreater(meta_b["model_health"]["max_model_wait_sec"], 0.0)

            # Case C: stale step_index <= last_user_input_step_index (12 <= 12) -> committed=False
            _, _, meta_c = _run_case("stale_step_then_sleep", 12)
            self.assertTrue(meta_c["interrupted"])
            self.assertFalse(meta_c["user_input_committed"])

    def test_execute_role_turn_preemption_suppresses_partial_and_confirms_both_on_followup(self) -> None:
        tid = "t_pre001"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261204_1400_preempt"
            manifest = {
                "schema_version": 2,
                "mode": "feishu_single_bot",
                "task_id": tid,
                "initial_slug": tdir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "preempt test",
                "feishu": {"chat_id": "oc_pre", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", tid),
                    "worker": core.validate_role_spec("worker", "codex", "BOE-CN", "", tid),
                    "auditor": core.validate_role_spec("auditor", "none", "mac", "", tid),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            core.init_task_files_locally(tdir, manifest)

            m1 = {
                "message_id": "om_p1",
                "source": "human",
                "via": "feishu_voice",
                "from_role": "human",
                "to_role": "coordinator",
                "tag": "USER_VOICE",
                "body": "先看下当前进度",
                "voice_meta": {"ok": True, "duration_label": "5s", "transcript": "先看下当前进度"},
            }
            m2 = {
                "message_id": "om_p2",
                "source": "human",
                "via": "feishu_voice",
                "from_role": "human",
                "to_role": "coordinator",
                "tag": "USER_VOICE",
                "body": "顺便把MR链接也发我",
                "voice_meta": {"ok": True, "duration_label": "4s", "transcript": "顺便把MR链接也发我"},
            }
            ctrl = bridge.CoordinatorInterruptController()
            sent_cards: list[dict] = []

            # Turn 1 interrupted after user_input committed -> MUST NOT post partial card, MUST save session_id
            with (
                mock.patch.object(
                    bridge,
                    "run_agy_cli_turn",
                    return_value=("sid_pre_1", "", {"interrupted": True, "user_input_committed": True, "last_user_input_step_index": 7}),
                ),
                mock.patch.object(core, "send_role_feishu_message", side_effect=lambda *a, **kw: sent_cards.append(kw)),
            ):
                r1 = bridge.execute_role_turn(tdir, "coordinator", [m1], interrupt_ctrl=ctrl)
            self.assertTrue(r1["interrupted"])
            self.assertTrue(r1["user_input_committed"])
            self.assertEqual(len(sent_cards), 0)
            self.assertEqual(ctrl.last_user_input_step_index, 7)

            # Turn 2 passes ONLY m2 to prompt (since m1 committed), with prior_unreplied_human_msgs=[m1] -> 1 final card confirms both
            seen_prompts: list[str] = []

            def fake_turn2(workdir, prompt, sid, route, **kwargs):
                seen_prompts.append(prompt)
                return ("sid_pre_1", "FEISHU_POST: SEND\nNEXT_TARGET: @user\n进度正常，MR链接如下。", {"interrupted": False, "user_input_committed": True, "last_user_input_step_index": 11})

            with (
                mock.patch.object(bridge, "run_agy_cli_turn", side_effect=fake_turn2),
                mock.patch.object(core, "send_role_feishu_message", side_effect=lambda chat_id, **kw: sent_cards.append(kw)),
            ):
                r2 = bridge.execute_role_turn(
                    tdir,
                    "coordinator",
                    [m2],
                    interrupt_ctrl=ctrl,
                    prior_unreplied_human_msgs=[m1],
                )
            self.assertFalse(r2["interrupted"])
            self.assertEqual(len(seen_prompts), 1)
            self.assertNotIn("先看下当前进度", seen_prompts[0])
            self.assertIn("顺便把MR链接也发我", seen_prompts[0])
            self.assertIn("上一轮处理用户前一条消息时被本条新消息打断", seen_prompts[0])
            self.assertEqual(len(sent_cards), 1)
            self.assertIn("已一并收到（2 条）", sent_cards[0]["body"])
            self.assertIn("1. 🎤（5s）先看下当前进度", sent_cards[0]["body"])
            self.assertIn("2. 🎤（4s）顺便把MR链接也发我", sent_cards[0]["body"])

    def test_zero_to_n_workers_persistent_guard_and_new_session_cmd(self) -> None:
        tid = "t_conc01"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261204_1430_a2a-concierge"
            manifest = {
                "schema_version": 2,
                "kind": "concierge",
                "persistent": True,
                "bus_driver": "hub",
                "mode": "feishu_single_bot",
                "task_id": tid,
                "initial_slug": tdir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "A2A 总控台",
                "feishu": {"chat_id": "oc_conc1", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", tid),
                    "worker": core.validate_role_spec("worker", "none", "BOE-CN", "", tid),
                    "auditor": core.validate_role_spec("auditor", "none", "mac", "", tid),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            manifest["roles"]["coordinator"]["cli_session_id"] = "sid_old_123"
            core.init_task_files_locally(tdir, manifest)

            # 0 workers -> coordinator default patrol is 0.0 (pure event-driven)
            self.assertEqual(core.list_active_workers(manifest), [])
            self.assertEqual(bridge.default_patrol_minutes("coordinator", manifest), 0.0)

            # Dynamically attach worker-1 and worker-fe (0..N workers) in hub mode without touching tmux
            import io
            from contextlib import redirect_stdout

            for wname in ("worker-1", "worker-fe"):
                buf = io.StringIO()
                with (
                    mock.patch.object(core, "current_host_kind", return_value="BOE-CN"),
                    mock.patch.object(
                        sys,
                        "argv",
                        ["a2a_botmux.py", "--root", str(root), "attach-role", tid, "--role", wname,
                         "--agent", "codex", "--host", "BOE-CN", "--model", "codex-modelhub", "--no-start-tmux"],
                    ),
                    redirect_stdout(buf),
                ):
                    core.main()
                res = json.loads(buf.getvalue())
                self.assertTrue(res["ok"])
                self.assertEqual(res["role"], wname)

            reloaded = core.find_task(root, tid)
            self.assertEqual(sorted(core.list_active_workers(reloaded["_manifest"])), ["worker-1", "worker-fe"])
            self.assertEqual(bridge.default_patrol_minutes("coordinator", reloaded["_manifest"]), 15.0)

            # Routing `/worker-fe` hits ONLY worker-fe
            msg_wfe = {"message_id": "om_wfe", "msg_type": "text", "sender": {"id": "ou_u1"}, "content": "/worker-fe 修下按钮样式"}
            self.assertIsNone(core.classify_incoming_message(msg_wfe, task_id=tid, for_role="worker-1"))
            hit_wfe = core.classify_incoming_message(msg_wfe, task_id=tid, for_role="worker-fe")
            self.assertIsNotNone(hit_wfe)
            self.assertEqual(hit_wfe["body"], "修下按钮样式")

            # `/new` archives old cli_session_id and resets without killing anything
            sent: list[dict] = []
            ctrl = bridge.CoordinatorInterruptController()
            ctrl.sync_step_tracker("sid_old_123", 19)
            with mock.patch.object(core, "send_role_feishu_message", side_effect=lambda *a, **kw: sent.append(kw)):
                ok_new = bridge.handle_fast_control_command(
                    tdir, root, reloaded["_manifest"], reloaded["_manifest"]["roles"]["coordinator"], "new", interrupt_ctrl=ctrl
                )
            self.assertTrue(ok_new)
            after_new = core.find_task(root, tid)["_manifest"]["roles"]["coordinator"]
            self.assertEqual(after_new["cli_session_id"], "")
            self.assertIn("sid_old_123", after_new["previous_session_ids"])
            self.assertEqual(ctrl.last_user_input_step_index, -1)
            self.assertEqual(sent[-1]["tag"], "NEW_SESSION")

            # Persistent room blocks `/stop` in chat
            sent.clear()
            with mock.patch.object(core, "send_role_feishu_message", side_effect=lambda *a, **kw: sent.append(kw)):
                ok_stop = bridge.handle_fast_control_command(
                    tdir, root, reloaded["_manifest"], reloaded["_manifest"]["roles"]["coordinator"], "stop"
                )
            self.assertTrue(ok_stop)
            self.assertEqual(sent[-1]["tag"], "PERSISTENT")
            self.assertEqual(core.find_task(root, tid)["status"], "active")

    def test_a2a_hub_ws_normalization_isolation_and_routing(self) -> None:
        # 1. Normalized WS event strips @_user_1 and handles flattened lark-cli schema
        ws_txt = {
            "chat_id": "oc_hub1",
            "message_id": "om_ws1",
            "message_type": "text",
            "content": "@_user_1 /status",
            "sender_id": "ou_u1",
            "sender_type": "user",
            "create_time": "1733290000000",
        }
        norm = hub_mod.normalize_ws_event_to_msg(ws_txt)
        self.assertIsNotNone(norm)
        self.assertEqual(norm["content"], "/status")
        self.assertEqual(norm["msg_type"], "text")

        ws_audio = {
            "chat_id": "oc_hub1",
            "message_id": "om_ws_aud",
            "message_type": "audio",
            "content": '<audio key="file_v3_ws" duration="7s"/>',
            "sender_id": "ou_u1",
            "sender_type": "user",
        }
        norm_a = hub_mod.normalize_ws_event_to_msg(ws_audio)
        self.assertIsNotNone(norm_a)
        self.assertIsNotNone(fvoice.extract_audio_metadata(norm_a))

        # 2. Hub isolates hub-managed rooms from legacy rooms and dedupes message_ids
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Legacy task (must be ignored by default Hub)
            leg_dir = root / "20261203_1000_legacy"
            leg_manifest = {
                "schema_version": 2,
                "mode": "feishu_single_bot",
                "task_id": "t_leg001",
                "initial_slug": leg_dir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "legacy",
                "feishu": {"chat_id": "oc_legacy", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", "t_leg001"),
                    "worker": core.validate_role_spec("worker", "codex", "BOE-CN", "", "t_leg001"),
                    "auditor": core.validate_role_spec("auditor", "none", "mac", "", "t_leg001"),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            core.init_task_files_locally(leg_dir, leg_manifest)

            # Hub-managed room
            hub_dir = root / "20261204_1430_hubroom"
            hub_manifest = dict(leg_manifest)
            hub_manifest["task_id"] = "t_hub001"
            hub_manifest["initial_slug"] = hub_dir.name
            hub_manifest["bus_driver"] = "hub"
            hub_manifest["persistent"] = True
            hub_manifest["feishu"] = {"chat_id": "oc_hub1", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID}
            hub_manifest["roles"] = {
                "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", "t_hub001"),
                "worker": core.validate_role_spec("worker", "none", "BOE-CN", "", "t_hub001"),
                "auditor": core.validate_role_spec("auditor", "none", "mac", "", "t_hub001"),
            }
            core.init_task_files_locally(hub_dir, hub_manifest)

            hub = hub_mod.A2AHub(root, host_kind="BOE-CN")
            hub.refresh_rooms()
            self.assertIn("t_hub001", hub._tasks_by_id)
            self.assertNotIn("t_leg001", hub._tasks_by_id)

            # Message to legacy room is ignored
            leg_msg = hub_mod.normalize_ws_event_to_msg({**ws_txt, "chat_id": "oc_legacy", "message_id": "om_leg_1"})
            self.assertEqual(hub.handle_incoming_msg(leg_msg), [])

            # `/status` to hub room executes fast-path and dedupes second delivery
            sent: list[dict] = []
            with mock.patch.object(core, "send_role_feishu_message", side_effect=lambda *a, **kw: sent.append(kw)):
                d1 = hub.handle_incoming_msg(norm)
                d2 = hub.handle_incoming_msg(norm)
            self.assertEqual(len(d1), 1)
            self.assertEqual(d1[0]["tag"], "CMD:/status")
            self.assertEqual(d2, [])
            self.assertEqual(len(sent), 1)

    def test_ack_reaction_lifecycle_and_fast_concierge_kickoff(self) -> None:
        tid = "t_react1"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261204_1450_concierge"
            manifest = {
                "schema_version": 2,
                "kind": "concierge",
                "persistent": True,
                "bus_driver": "hub",
                "mode": "feishu_single_bot",
                "task_id": tid,
                "initial_slug": tdir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "A2A 总控台",
                "feishu": {"chat_id": "oc_r1", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", tid),
                    "worker": core.validate_role_spec("worker", "none", "BOE-CN", "", tid),
                    "auditor": core.validate_role_spec("auditor", "none", "mac", "", tid),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            core.init_task_files_locally(tdir, manifest)

            # Fast concierge kickoff must NOT force reading SKILL.md on normal Turn 1
            kickoff = bridge.build_kickoff_preamble(manifest, "coordinator", tdir)
            self.assertIn("无需先读取任何技能文档", kickoff)
            self.assertNotIn("请先读取并严格遵循", kickoff)

            # Reaction lifecycle: preserved when Turn 1 is interrupted, cleared for BOTH msgs when Turn 2 completes
            m1 = {
                "message_id": "om_r1",
                "source": "human",
                "from_role": "human",
                "to_role": "coordinator",
                "tag": "USER",
                "body": "第一句",
                "_ack_reaction_id": "rid_1",
            }
            m2 = {
                "message_id": "om_r2",
                "source": "human",
                "from_role": "human",
                "to_role": "coordinator",
                "tag": "USER",
                "body": "第二句",
                "_ack_reaction_id": "rid_2",
            }
            deleted: list[tuple[str, str]] = []
            ctrl = bridge.CoordinatorInterruptController()

            with (
                mock.patch.object(
                    bridge,
                    "run_agy_cli_turn",
                    return_value=("sid_r1", "", {"interrupted": True, "user_input_committed": True, "last_user_input_step_index": 5}),
                ),
                mock.patch.object(core, "delete_message_reaction", side_effect=lambda mid, rid: deleted.append((mid, rid)) or True),
                mock.patch.object(core, "send_role_feishu_message"),
            ):
                bridge.execute_role_turn(tdir, "coordinator", [m1], interrupt_ctrl=ctrl)
            # Still working (interrupted) -> reaction NOT cleared yet
            self.assertEqual(deleted, [])

            with (
                mock.patch.object(
                    bridge,
                    "run_agy_cli_turn",
                    return_value=("sid_r1", "FEISHU_POST: SEND\nNEXT_TARGET: @user\n两条都处理完毕。", {"interrupted": False, "user_input_committed": True, "last_user_input_step_index": 9}),
                ),
                mock.patch.object(core, "delete_message_reaction", side_effect=lambda mid, rid: deleted.append((mid, rid)) or True),
                mock.patch.object(core, "send_role_feishu_message"),
            ):
                bridge.execute_role_turn(tdir, "coordinator", [m2], interrupt_ctrl=ctrl, prior_unreplied_human_msgs=[m1])
            self.assertEqual(deleted, [("om_r1", "rid_1"), ("om_r2", "rid_2")])
            health_rows = [json.loads(line) for line in (tdir / "model-health.jsonl").read_text().splitlines()]
            self.assertEqual(len(health_rows), 2)
            self.assertEqual([row["interrupted"] for row in health_rows], [True, False])
            self.assertEqual([row["ok"] for row in health_rows], [False, True])

    def test_detect_claude_safeguard_refusal(self) -> None:
        notices = (
            "Our safeguards flagged this session.",
            "Request refused: [frontier_llm]",
            "I can't respond to your last message.",
            "Try rephrasing the request in a new session.",
            "See https://anthropic.com/legal/aup for details.",
            "See https://support.claude.com/en/articles/8106465 for details.",
            "Our SAFEGUARDS\nFLAGGED\tTHIS SESSION.",
            "I can\u2019t respond to your last message.",
        )
        for notice in notices:
            with self.subTest(notice=notice):
                self.assertTrue(bridge.detect_claude_safeguard_refusal(notice))
        for reply in ("", "No new risks.", "The session safeguards passed.", "HTTP 429 rate limited"):
            with self.subTest(reply=reply):
                self.assertFalse(bridge.detect_claude_safeguard_refusal(reply))

    def test_model_health_signal_classification_ignores_tool_and_reply_text(self) -> None:
        health = bridge.ModelHealth()
        noise = "fair share fair_share Reconnecting stream_error queued rate limit 429 428 503 502 504 timeout"
        for event in (
            {"type": "item.completed", "item": {"type": "command_execution", "aggregated_output": noise}},
            {"type": "item.completed", "item": {"type": "agent_message", "text": noise}},
            {"type": "item.updated", "item": {"type": "reasoning", "text": noise}},
            {"event": "step_update", "step_update": {"step_type": "run_command", "state": "ERROR", "error": noise}},
            {"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": noise}},
            {"event": "result", "result": {"response": noise}},
            {"type": "turn.completed", "usage": {"input_tokens": 429, "output_tokens": 503}},
        ):
            health.observe_event(event)
        self.assertEqual(health.error_queue_events["total"], 0)
        self.assertEqual(health.error_queue_events["samples"], [])
        for event in (
            {"type": "status", "message": "fair share queued"},
            {"type": "error", "message": "fair_share rate limit HTTP 429"},
            {"type": "reconnecting", "message": "stream_error: HTTP 503"},
            {"type": "turn.failed", "error": {"message": "HTTP 504 timed out"}},
            {"event": "result", "result": {"error": "HTTP 502 timeout"}},
            {"event": "step_update", "step_update": {"step_type": "agent_response", "error": "HTTP 428 overloaded"}},
        ):
            health.observe_event(event)
        health.observe_signal("too many requests")
        counters = health.error_queue_events
        self.assertEqual(counters["fair_share"], 2)
        self.assertEqual(counters["queue"], 4)
        self.assertEqual(counters["reconnect"], 1)
        self.assertEqual(counters["http_4xx_5xx"], 5)
        self.assertEqual(counters["timeout"], 2)
        self.assertEqual(counters["total"], 7)
        self.assertEqual(len(counters["samples"]), 5)
        health.observe_signal("1429 5030 queues my_timeout timeout_helper")
        self.assertEqual(counters["total"], 7)

    def test_stream_runners_measure_model_wait_excluding_parallel_tools(self) -> None:
        import io

        for agent in ("codex", "agy"):
            with self.subTest(agent=agent), tempfile.TemporaryDirectory() as td:
                clock = [0.0]
                sid = "11111111-1111-1111-1111-111111111111"
                noise = "queued 429 timeout Reconnecting"
                if agent == "codex":
                    events = [
                        (0, {"type": "thread.started", "thread_id": sid}),
                        (10, {"type": "error", "message": "fair share queued 429"}),
                        (50, {"type": "item.started", "item": {"id": "tool1", "type": "command_execution"}}),
                        (70, {"type": "item.started", "item": {"id": "tool2", "type": "mcp_tool_call"}}),
                        (210, {"type": "item.completed", "item": {"id": "tool1", "type": "command_execution", "aggregated_output": noise}}),
                        (400, {"type": "item.completed", "item": {"id": "tool2", "type": "mcp_tool_call", "result": noise}}),
                        (401, {"type": "item.completed", "item": {"id": "reply", "type": "agent_message", "text": noise}}),
                        (460, {"type": "status", "message": "Reconnecting stream_error 503 timeout"}),
                        (470, {"type": "turn.completed"}),
                    ]
                else:
                    events = [
                        (0, {"event": "init", "conversation_id": sid}),
                        (0, {"event": "step_update", "step_update": {"step_index": 1, "step_type": "user_input", "state": "DONE"}}),
                        (10, {"event": "status", "message": "fair share queued 429"}),
                        (50, {"event": "step_update", "step_update": {"step_index": 2, "step_type": "run_command", "state": "RUNNING"}}),
                        (70, {"event": "step_update", "step_update": {"step_index": 3, "step_type": "tool_call", "state": "RUNNING"}}),
                        (210, {"event": "step_update", "step_update": {"step_index": 2, "step_type": "run_command", "state": "DONE", "text": noise}}),
                        (400, {"event": "step_update", "step_update": {"step_index": 3, "step_type": "tool_call", "state": "DONE", "text": noise}}),
                        (401, {"event": "step_update", "step_update": {"step_index": 4, "step_type": "agent_response", "state": "RUNNING", "text_delta": noise}}),
                        (460, {"event": "status", "message": "Reconnecting stream_error 503 timeout"}),
                        (470, {"event": "result", "result": {"response": noise}}),
                    ]

                class TimedOutput:
                    def __iter__(self):
                        for timestamp, event in events:
                            clock[0] = timestamp
                            yield json.dumps(event) + "\n"

                    def close(self):
                        pass

                def fake_popen(cmd, **kwargs):
                    self.assertEqual(kwargs["stderr"], subprocess.PIPE)
                    if agent == "codex":
                        Path(cmd[cmd.index("-o") + 1]).write_text(noise, encoding="utf-8")
                    return mock.Mock(
                        stdout=TimedOutput(),
                        stderr=io.StringIO("HTTP 428 too many requests\ncompleted\n"),
                        poll=mock.Mock(return_value=0),
                        wait=mock.Mock(return_value=0),
                    )

                def immediate_thread(*, target, args=(), daemon):
                    return mock.Mock(start=lambda: target(*args), join=lambda timeout: None)

                with (
                    mock.patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]),
                    mock.patch.object(bridge.subprocess, "Popen", side_effect=fake_popen),
                    mock.patch.object(bridge.threading, "Thread", side_effect=immediate_thread),
                ):
                    if agent == "codex":
                        result = bridge.run_codex_turn({}, Path(td), "hello", "")
                    else:
                        result = bridge.run_agy_cli_turn(Path(td), "hello", "")
                self.assertEqual(result[:2], (sid, noise))
                meta = result[2]
                self.assertEqual(meta["exit_code"], 0)
                self.assertEqual(meta["error"], "")
                health = meta["model_health"]
                self.assertEqual(health["duration_sec"], 470)
                self.assertEqual(health["max_model_wait_sec"], 70)
                self.assertEqual(health["slow_wait_count"], 2)
                self.assertEqual(health["slow_wait_threshold_sec"], 45.0)
                self.assertEqual(health["error_queue_events"], {
                    "fair_share": 1, "queue": 2, "reconnect": 1, "http_4xx_5xx": 3, "timeout": 1,
                    "total": 3, "samples": health["error_queue_events"]["samples"],
                })

    def test_model_wait_threshold_and_interruption_during_tool(self) -> None:
        with mock.patch.object(bridge.time, "monotonic") as clock:
            clock.return_value = 0.0
            health = bridge.ModelHealth()
            clock.return_value = 45.0
            health.observe_event({"type": "item.started", "item": {"id": "tool", "type": "command_execution"}})
            clock.return_value = 400.0
            result = health.finish()
        self.assertEqual(result["duration_sec"], 400.0)
        self.assertEqual(result["max_model_wait_sec"], 45.0)
        self.assertEqual(result["slow_wait_count"], 0)

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_claude_health_uses_whole_turn_and_only_error_output(self, _mock_host) -> None:
        for is_error in (False, True):
            with (
                self.subTest(is_error=is_error),
                mock.patch.object(bridge.time, "monotonic", side_effect=[0.0, 60.0]),
                mock.patch.object(bridge.subprocess, "run", return_value=subprocess.CompletedProcess(
                    [], 0, json.dumps({"result": "HTTP 503 queued", "is_error": is_error}), "fair_share"
                )),
            ):
                _, _, meta = bridge.run_claude_proxy_turn(Path.cwd(), "hello", "")
            health = meta["model_health"]
            self.assertEqual(health["duration_sec"], 60.0)
            self.assertEqual(health["max_model_wait_sec"], 60.0)
            self.assertEqual(health["slow_wait_count"], 1)
            self.assertEqual(health["error_queue_events"]["fair_share"], 1)
            self.assertEqual(health["error_queue_events"]["total"], 2 if is_error else 1)
            self.assertEqual(health["error_queue_events"]["http_4xx_5xx"], int(is_error))

    def test_model_health_jsonl_preserves_runner_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            health = bridge.ModelHealth()
            health.observe_signal("HTTP 429 fair_share")
            metrics = health.finish()
            metrics.update(duration_sec=300.0, max_model_wait_sec=60.0, slow_wait_count=2)
            meta = {"exit_code": 0, "error": "", "model_health": metrics}
            spec = {"agent": "codex", "model_route": "ferry-astra"}
            bridge.append_model_health(Path(td), {"task_id": "t_health"}, "worker-review", spec, meta, 0.0)
            bridge.append_model_health(
                Path(td), {"task_id": "t_health"}, "worker-review", spec,
                {**meta, "exit_code": -2, "interrupted": True}, 0.0,
            )
            rows = [json.loads(line) for line in (Path(td) / "model-health.jsonl").read_text().splitlines()]
        self.assertEqual(len(rows), 2)
        self.assertTrue(rows[0]["ok"])
        self.assertFalse(rows[1]["ok"])
        self.assertTrue(rows[1]["interrupted"])
        for row in rows:
            self.assertTrue(row["ts"])
            self.assertEqual(row["task_id"], "t_health")
            self.assertEqual(row["role"], "worker-review")
            self.assertEqual(row["agent"], "codex")
            self.assertEqual(row["model_route"], "ferry-astra")
            for key, value in metrics.items():
                self.assertEqual(row[key], value)

    def test_named_worker_signal_path(self) -> None:
        root = Path("/task")
        self.assertEqual(core.local_role_signal_path(root, "worker-review"), root / "worker-review-signal.json")
        for role in ("unknown", "../worker", "worker-"):
            with self.subTest(role=role), self.assertRaises(ValueError):
                core.local_role_signal_path(root, role)

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_claude_safeguard_refusal_despite_success_status(self, _mock_host) -> None:
        refusal = "Our safeguards flagged this session."
        cases = (
            (json.dumps({"session_id": "sid_refused", "result": refusal, "is_error": False}), "", 0),
            (json.dumps({"session_id": "sid_refused", "text": refusal, "is_error": False}), "", 0),
            (refusal, "", 0),
            ("", refusal, 0),
            (json.dumps({"result": refusal, "is_error": True}), "", 1),
        )
        for stdout, stderr, rc in cases:
            with self.subTest(stdout=stdout, stderr=stderr, rc=rc), mock.patch.object(
                bridge.subprocess, "run", return_value=subprocess.CompletedProcess([], rc, stdout, stderr)
            ) as run:
                sid, _reply, meta = bridge.run_claude_proxy_turn(Path.cwd(), "Review changes", "sid_refused")
                self.assertEqual(sid, "sid_refused")
                self.assertEqual(meta["error_kind"], "claude_safeguard_refusal")
                self.assertEqual(meta["exit_code"], rc)
                self.assertIn(refusal, meta["error_detail"])
                self.assertFalse(meta["interrupted"])
                run.assert_called_once()
                cmd = run.call_args.args[0]
                self.assertEqual(cmd[cmd.index("--resume") + 1], "sid_refused")

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_claude_success_and_other_errors_remain_unchanged(self, _mock_host) -> None:
        for field in ("result", "text"):
            with self.subTest(field=field), mock.patch.object(
                bridge.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(
                    [], 0, json.dumps({"session_id": "sid_ok", field: "No new risks.", "is_error": False}), ""
                ),
            ) as run:
                result = bridge.run_claude_proxy_turn(Path.cwd(), "Review changes", "", "claude-proxy:opus")
                self.assertEqual(result[:2], ("sid_ok", "No new risks."))
                self.assertEqual(result[2]["error"], "")
                self.assertEqual(result[2]["model_health"]["error_queue_events"]["total"], 0)
                self.assertNotIn("--resume", run.call_args.args[0])
        for rc, is_error, stderr in ((0, True, ""), (127, False, "proxy down")):
            with self.subTest(rc=rc), mock.patch.object(
                bridge.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(
                    [], rc, json.dumps({"result": "Upstream failed", "is_error": is_error}), stderr
                ),
            ):
                _sid, _reply, meta = bridge.run_claude_proxy_turn(Path.cwd(), "Review changes", "sid_old")
                self.assertTrue(meta["error"])
                self.assertEqual(meta["error_kind"], "")
                self.assertEqual(meta["exit_code"], rc)

    @mock.patch.object(core, "current_host_kind", return_value="BOE-CN")
    def test_claude_runner_still_forbidden_on_devbox(self, _mock_host) -> None:
        with mock.patch.object(bridge.subprocess, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "strictly forbidden outside mac"):
                bridge.run_claude_proxy_turn(Path.cwd(), "Review changes", "")
            run.assert_not_called()

    @mock.patch.object(core, "current_host_kind", return_value="mac")
    def test_claude_refusal_uses_error_channel_without_retry(self, _mock_host) -> None:
        for role in ("coordinator", "worker", "worker-review", "auditor"):
            for mode in ("feishu_single_bot", "local"):
                for old_sid in ("", "sid_refused", "sid_old"):
                    with self.subTest(role=role, mode=mode, resumed=bool(old_sid)), tempfile.TemporaryDirectory() as td:
                        tdir = Path(td) / "refusal"
                        tid = "t_refusal"
                        roles = {
                            name: core.validate_role_spec(name, "claude-code", "mac", "claude-proxy:opus", tid)
                            for name in ("coordinator", "worker", "worker-review", "auditor")
                        }
                        roles[role]["cli_session_id"] = old_sid
                        prior_sids = ["sid_refused", *[f"history_{index}" for index in range(19)]]
                        roles[role]["previous_session_ids"] = list(prior_sids)
                        roles[role]["flagged_session_ids"] = list(prior_sids)
                        manifest = {
                            "schema_version": 2,
                            "bus_driver": "hub",
                            "mode": mode,
                            "task_id": tid,
                            "initial_slug": tdir.name,
                            "status": "active",
                            "autonomy": "branch_and_mr",
                            "description": "refusal error handling",
                            "created_at": core.now_iso(),
                            "updated_at": core.now_iso(),
                            "feishu": {"chat_id": "oc_refusal"},
                            "roles": roles,
                            "repos": [],
                            "files": dict(core.DEFAULT_FILES),
                        }
                        core.init_task_files_locally(tdir, manifest)
                        audit_before = (tdir / "audit-reports.md").read_text(encoding="utf-8")
                        incoming = [] if role == "auditor" else [{
                            "source": "human" if role == "coordinator" else "agent",
                            "from_role": "human" if role == "coordinator" else "coordinator",
                            "body": "Review current changes",
                            "message_id": "om_refusal",
                            "_ack_reaction_id": "rid_refusal",
                        }]
                        response = json.dumps({
                            "session_id": "sid_refused",
                            "result": "FEISHU_POST: SKIP\nOur safeguards flagged this session.",
                            "is_error": False,
                        })
                        with (
                            mock.patch.object(
                                bridge.subprocess, "run",
                                return_value=subprocess.CompletedProcess([], 0, response, ""),
                            ) as run,
                            mock.patch.object(core, "send_role_feishu_message") as send,
                            mock.patch.object(core, "delete_message_reaction") as delete_ack,
                        ):
                            result = bridge.execute_role_turn(tdir, role, incoming, is_patrol=role == "auditor")
                        self.assertFalse(result["ok"])
                        self.assertEqual(result["error_kind"], "claude_safeguard_refusal")
                        self.assertEqual(result["exit_code"], 0)
                        self.assertEqual(result["resumed"], bool(old_sid))
                        updated = core.find_task(tdir.parent, tdir.name)["_manifest"]["roles"][role]
                        self.assertEqual(updated["cli_session_id"], "")
                        refused_sids = list(dict.fromkeys(sid for sid in (old_sid, "sid_refused") if sid))
                        expected_history = [sid for sid in prior_sids if sid not in refused_sids] + refused_sids
                        for key in ("previous_session_ids", "flagged_session_ids"):
                            self.assertEqual(updated[key], expected_history[-20:])
                        health_rows = [json.loads(line) for line in (tdir / "model-health.jsonl").read_text().splitlines()]
                        self.assertEqual(len(health_rows), 1)
                        self.assertFalse(health_rows[0]["ok"])
                        self.assertEqual(health_rows[0]["exit_code"], 0)
                        self.assertEqual(health_rows[0]["role"], role)
                        run.assert_called_once()
                        cmd = run.call_args.args[0]
                        self.assertEqual("--resume" in cmd, bool(old_sid))
                        if old_sid:
                            self.assertEqual(cmd[cmd.index("--resume") + 1], old_sid)
                        if mode == "local":
                            send.assert_not_called()
                        else:
                            send.assert_called_once()
                            card = send.call_args.kwargs
                            self.assertEqual(card["tag"], "ROLE_ERROR")
                            self.assertEqual(card["color_override"], "red")
                            self.assertEqual(card["to_role"], "user")
                            self.assertNotIn("/new", card["body"])
                            self.assertIn("已归档并清空失效会话", card["body"])
                        if role == "coordinator":
                            delete_ack.assert_called_once_with("om_refusal", "rid_refusal")
                        if mode == "local" or core.is_worker_role(role):
                            signal = core.read_local_role_signal(tdir, role)
                            self.assertIn(f"[{role.upper()} ERROR]", signal["summary"])
                        self.assertEqual((tdir / "audit-reports.md").read_text(encoding="utf-8"), audit_before)
                        with (
                            mock.patch.object(bridge.subprocess, "run", return_value=subprocess.CompletedProcess(
                                [], 0, json.dumps({"session_id": "sid_next", "result": "Review complete."}), ""
                            )) as next_run,
                            mock.patch.object(core, "send_role_feishu_message"),
                            mock.patch.object(core, "delete_message_reaction"),
                        ):
                            next_result = bridge.execute_role_turn(tdir, role, incoming, is_patrol=role == "auditor")
                        self.assertTrue(next_result["ok"])
                        self.assertFalse(next_result["resumed"])
                        next_run.assert_called_once()
                        self.assertNotIn("--resume", next_run.call_args.args[0])
                        self.assertEqual(core.find_task(tdir.parent, tdir.name)["_manifest"]["roles"][role]["cli_session_id"], "sid_next")
                        health_rows = [json.loads(line) for line in (tdir / "model-health.jsonl").read_text().splitlines()]
                        self.assertEqual(len(health_rows), 2)
                        self.assertTrue(health_rows[1]["ok"])

    def test_role_error_alert_sent_for_coordinator_worker_and_auditor(self) -> None:
        tid = "t_err001"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tdir = root / "20261204_1615_err_alert"
            manifest = {
                "schema_version": 2,
                "bus_driver": "hub",
                "mode": "feishu_single_bot",
                "task_id": tid,
                "initial_slug": tdir.name,
                "status": "active",
                "autonomy": "branch_and_mr",
                "description": "role error alert test",
                "feishu": {"chat_id": "oc_err", "bot_app_id": core.DEFAULT_BOT_APP_ID, "owner_open_id": core.DEFAULT_OWNER_OPEN_ID},
                "roles": {
                    "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", tid),
                    "worker": core.validate_role_spec("worker", "codex", "BOE-CN", "", tid),
                    "auditor": core.validate_role_spec("auditor", "claude-code", "mac", "claude-proxy:opus", tid),
                },
                "repos": [],
                "protected_paths": [],
                "files": dict(core.DEFAULT_FILES),
                "created_at": core.now_iso(),
                "updated_at": core.now_iso(),
            }
            core.init_task_files_locally(tdir, manifest)

            sent_cards: list[dict] = []
            deleted_acks: list[tuple[str, str]] = []

            def fake_send(chat_id, **kwargs):
                sent_cards.append({"chat_id": chat_id, **kwargs})
                return {"ok": True}

            # 1) Coordinator runner exception -> red ROLE_ERROR card + OnIt reaction cleared
            with (
                mock.patch.object(bridge, "run_agy_cli_turn", side_effect=RuntimeError("agy binary crashed")),
                mock.patch.object(core, "send_role_feishu_message", side_effect=fake_send),
                mock.patch.object(core, "delete_message_reaction", side_effect=lambda mid, rid: deleted_acks.append((mid, rid)) or True),
            ):
                res_c = bridge.execute_role_turn(
                    tdir,
                    "coordinator",
                    [{"message_id": "om_c1", "source": "human", "from_role": "human", "to_role": "coordinator", "tag": "USER", "body": "ping", "_ack_reaction_id": "rid_c1"}],
                )
            self.assertFalse(res_c["ok"])
            self.assertIn("agy binary crashed", res_c["error"])
            self.assertEqual(deleted_acks, [("om_c1", "rid_c1")])
            self.assertEqual(len(sent_cards), 1)
            self.assertEqual(sent_cards[0]["role"], "coordinator")
            self.assertEqual(sent_cards[0]["tag"], "ROLE_ERROR")
            self.assertEqual(sent_cards[0]["color_override"], "red")
            self.assertEqual(sent_cards[0]["to_role"], "user")

            # 2) Worker CLI non-zero exit during autonomous (non-human) turn -> MUST send red ROLE_ERROR card AND write worker-signal.json
            with (
                mock.patch.object(
                    bridge,
                    "run_codex_turn",
                    return_value=("sid_w1", "", {"interrupted": False, "user_input_committed": True, "last_user_input_step_index": -1, "exit_code": 1, "error": "HTTP 429 rate limited", "error_detail": "upstream 429"}),
                ),
                mock.patch.object(core, "send_role_feishu_message", side_effect=fake_send),
            ):
                res_w = bridge.execute_role_turn(
                    tdir,
                    "worker",
                    [{"message_id": "hub_1", "source": "agent", "from_role": "coordinator", "to_role": "worker", "tag": "DISPATCH", "body": "do work"}],
                )
            self.assertFalse(res_w["ok"])
            self.assertEqual(res_w["exit_code"], 1)
            self.assertEqual(len(sent_cards), 2)
            self.assertEqual(sent_cards[1]["role"], "worker")
            self.assertEqual(sent_cards[1]["tag"], "ROLE_ERROR")
            self.assertEqual(sent_cards[1]["color_override"], "red")
            self.assertEqual(sent_cards[1]["to_role"], "user")
            sig = core.read_local_role_signal(tdir, "worker")
            self.assertIn("WORKER ERROR", sig["summary"])

            # 3) Auditor CLI failure during scheduled patrol -> MUST send red ROLE_ERROR card (bypassing patrol skip)
            with (
                mock.patch.object(
                    bridge,
                    "run_claude_proxy_turn",
                    return_value=("sid_a1", "", {"interrupted": False, "user_input_committed": True, "last_user_input_step_index": -1, "exit_code": 127, "error": "claude-proxy exited with code 127", "error_detail": "proxy down"}),
                ),
                mock.patch.object(core, "send_role_feishu_message", side_effect=fake_send),
            ):
                res_a = bridge.execute_role_turn(tdir, "auditor", [], is_patrol=True)
            self.assertFalse(res_a["ok"])
            self.assertEqual(len(sent_cards), 3)
            self.assertEqual(sent_cards[2]["role"], "auditor")
            self.assertEqual(sent_cards[2]["tag"], "ROLE_ERROR")
            self.assertEqual(sent_cards[2]["color_override"], "red")
            self.assertEqual(sent_cards[2]["to_role"], "user")
            health_rows = [json.loads(line) for line in (tdir / "model-health.jsonl").read_text().splitlines()]
            self.assertEqual(len(health_rows), 3)
            self.assertEqual([row["role"] for row in health_rows], ["coordinator", "worker", "auditor"])
            self.assertEqual([row["exit_code"] for row in health_rows], [None, 1, 127])
            self.assertTrue(all(not row["ok"] for row in health_rows))

            # 4) ROLE_ERROR card (to_role="user") must NEVER bounce-loop back to coordinator/worker/auditor
            err_card_json = core.build_role_card_json(
                "worker", "codex@BOE-CN", "user", tid, sent_cards[1]["body"], tag="ROLE_ERROR", color_override="red"
            )
            fake_msg = {"message_id": "om_err_card", "msg_type": "interactive", "content": err_card_json, "sender": {"sender_type": "app", "id": core.DEFAULT_BOT_APP_ID}}
            for r in ("coordinator", "worker", "auditor"):
                self.assertIsNone(core.classify_incoming_message(fake_msg, task_id=tid, for_role=r, bot_app_id=core.DEFAULT_BOT_APP_ID))


class TestArtifactDeliveryAndHandoffs(unittest.TestCase):
    def make_task(self, root: Path, *, worker_enabled: bool = True) -> Path:
        task_dir = root / "20261204_1800_handoff"
        task_id = "t_handoff"
        manifest = {
            "schema_version": 2,
            "mode": "feishu_single_bot",
            "bus_driver": "hub",
            "task_id": task_id,
            "initial_slug": task_dir.name,
            "status": "active",
            "autonomy": "branch_and_mr",
            "description": "handoff test",
            "feishu": {"chat_id": "oc_handoff"},
            "roles": {
                "coordinator": core.validate_role_spec("coordinator", "codex", "BOE-CN", "tcc-sol", task_id),
                "worker": core.validate_role_spec("worker", "codex" if worker_enabled else "none", "BOE-CN", "", task_id),
                "auditor": core.validate_role_spec("auditor", "codex", "BOE-CN", "tcc-sol", task_id),
            },
            "repos": [],
            "protected_paths": [],
            "files": dict(core.DEFAULT_FILES),
            "created_at": core.now_iso(),
            "updated_at": core.now_iso(),
        }
        core.init_task_files_locally(task_dir, manifest)
        return task_dir

    def test_worker_human_reply_wakes_coordinator(self) -> None:
        """Human/say Worker replies used to miss handoff because bot cards have no WS echo."""
        for role in ("worker", "worker-research"):
            for source, reply_to, expected in (
                ("human", "coordinator", True),
                ("human", "COORDINATOR", True),
                ("human", "user", False),
                ("agent", "coordinator", True),
            ):
                with self.subTest(role=role, source=source, reply_to=reply_to), tempfile.TemporaryDirectory() as temp_dir:
                    root = Path(temp_dir)
                    self.make_task(root)
                    task = core.find_task(root, "t_handoff")
                    task["_manifest"]["roles"][role] = dict(task["_manifest"]["roles"]["worker"])
                    core.save_manifest(task)
                    hub = hub_mod.A2AHub(root, host_kind="BOE-CN")
                    runtime = hub_mod.RoleRuntime(hub, "t_handoff", role)
                    runtime.queue.append({"source": source, "body": "report progress"})
                    recipient = mock.Mock()
                    with (
                        mock.patch.object(bridge, "execute_role_turn", return_value={"ok": True, "reply": "ready", "reply_to": reply_to}),
                        mock.patch.object(hub, "get_runtime", return_value=recipient) as get_runtime,
                    ):
                        runtime._drain_loop()
                    if expected:
                        get_runtime.assert_called_once_with("t_handoff", "coordinator")
                        recipient.enqueue.assert_called_once()
                        body = recipient.enqueue.call_args.args[0]["body"]
                        self.assertIn("已在飞书群回复绿卡" if source == "human" else "未刷飞书群", body)
                    else:
                        recipient.enqueue.assert_not_called()

    def test_coordinator_handoff_uses_roles_attached_during_turn(self) -> None:
        """Same-turn attach-role used a stale manifest, dropping the first dispatch."""
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            self.make_task(root, worker_enabled=False)
            hub = hub_mod.A2AHub(root, host_kind="BOE-CN")
            runtime = hub_mod.RoleRuntime(hub, "t_handoff", "coordinator")
            runtime.queue.append({"source": "human", "body": "attach a worker and dispatch"})

            def attach_during_turn(*args, **kwargs):
                task = core.find_task(root, "t_handoff")
                task["_manifest"]["roles"]["worker-new"] = core.validate_role_spec("worker-new", "codex", "BOE-CN", "", "t_handoff")
                core.save_manifest(task)
                return {"ok": True, "reply": "D-001: do the work", "reply_to": "worker-new"}

            recipient = mock.Mock()
            with (
                mock.patch.object(bridge, "execute_role_turn", side_effect=attach_during_turn),
                mock.patch.object(hub, "get_runtime", return_value=recipient) as get_runtime,
            ):
                runtime._drain_loop()
            get_runtime.assert_called_once_with("t_handoff", "worker-new")
            recipient.enqueue.assert_called_once()
            self.assertEqual(recipient.enqueue.call_args.args[0]["body"], "D-001: do the work")

    def test_all_feishu_role_kickoffs_require_published_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            task_dir = self.make_task(root)
            manifest = core.find_task(root, "t_handoff")["_manifest"]
            for worker_enabled in (True, False):
                manifest["roles"]["worker"]["enabled"] = worker_enabled
                for role in ("coordinator", "worker", "worker-research", "auditor"):
                    with self.subTest(worker_enabled=worker_enabled, role=role):
                        prompt = bridge.build_kickoff_preamble(manifest, role, task_dir)
                        self.assertIn("publish-artifact", prompt)
                        self.assertIn("严禁只给本机路径", prompt)
                        manifest["mode"] = "local_files"
                        self.assertNotIn("publish-artifact", bridge.build_kickoff_preamble(manifest, role, task_dir))
                        manifest["mode"] = "feishu_single_bot"

    def test_resumed_roles_receive_artifact_delivery_rule(self) -> None:
        for role in ("coordinator", "worker", "auditor"):
            for mode in ("feishu_single_bot", "local_files"):
                with self.subTest(role=role, mode=mode), tempfile.TemporaryDirectory() as temp_dir:
                    root = Path(temp_dir)
                    task_dir = self.make_task(root)
                    task = core.find_task(root, "t_handoff")
                    task["_manifest"]["mode"] = mode
                    task["_manifest"]["roles"][role]["cli_session_id"] = "existing-session"
                    core.save_manifest(task)
                    with (
                        mock.patch.object(bridge, "run_codex_turn", return_value=("existing-session", "FEISHU_POST: SKIP\nDone")) as run,
                        mock.patch.object(core, "send_role_feishu_message"),
                    ):
                        bridge.execute_role_turn(task_dir, role, [{"source": "agent", "from_role": "coordinator", "body": "continue"}])
                    prompt = run.call_args.args[2]
                    self.assertEqual("publish-artifact" in prompt, mode == "feishu_single_bot")


class TestStatusBoardLifecycle(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.task_dir = self.root / "20261204_1700_status"
        self.tid = "t_status"
        self.manifest = {
            "schema_version": 2, "bus_driver": "hub", "mode": "feishu_single_bot",
            "task_id": self.tid, "initial_slug": self.task_dir.name,
            "status": "active", "autonomy": "branch_and_mr", "persistent": False,
            "feishu": {"chat_id": "oc_status", "chat_name": "[A2A] Status", "owner_open_id": "ou_owner"},
            "roles": {
                "coordinator": core.validate_role_spec("coordinator", "antigravity", "BOE-CN", "", self.tid),
                "worker": core.validate_role_spec("worker", "codex", "BOE-CN", "", self.tid),
                "worker-reviewer": core.validate_role_spec("worker-reviewer", "antigravity", "BOE-CN", "agy-cli:gemini-4-neon-high", self.tid),
                "auditor": core.validate_role_spec("auditor", "none", "mac", "", self.tid),
            },
            "repos": [], "files": dict(core.DEFAULT_FILES),
            "created_at": core.now_iso(), "updated_at": core.now_iso(),
        }
        core.init_task_files_locally(self.task_dir, self.manifest)
        self.lark = mock.patch.object(core, "run_lark_json", return_value={"ok": True, "data": {"message_id": "om_board"}}).start()
        self.addCleanup(mock.patch.stopall)

    def save(self) -> None:
        core.atomic_write_json(self.task_dir / "manifest.json", self.manifest)

    def load(self) -> dict:
        return core.find_task(self.root, self.tid)["_manifest"]

    def human(self, mid: str = "om_human") -> dict:
        return {"message_id": mid, "source": "human", "from_role": "human", "body": "progress?", "tag": "USER"}

    def test_board_enabled_roles_four_columns_short_cells_and_no_echo(self) -> None:
        self.manifest["roles"]["worker"]["runtime"] = {"running": True, "started_at": 100, "action": "交棒处理"}
        content = core.build_status_board_card_json(self.manifest, now=165)
        card = json.loads(content)
        self.assertEqual(card["schema"], "2.0")
        self.assertEqual(card["header"]["template"], "blue")
        self.assertIsNone(core.HEADER_RE.match(card["header"]["title"]["content"]))
        table = card["body"]["elements"][0]
        self.assertEqual(len(table["columns"]), 4)
        self.assertEqual([r["role"] for r in table["rows"]], ["coordinator", "worker", "worker-reviewer"])
        self.assertEqual(table["rows"][1]["detail"], "始于 " + core.datetime.fromtimestamp(100).strftime("%H:%M"))
        self.assertTrue(all(len(cell) <= 20 for row in table["rows"] for cell in row.values()))
        for payload in (content, '<card title="任务实时状态" subtitle="运行中">更新于 17:00:00</card>'):
            for role in self.manifest["roles"]:
                msg = {"message_id": "om_board", "msg_type": "interactive", "content": payload, "sender": {"sender_type": "app"}}
                self.assertIsNone(core.classify_incoming_message(msg, task_id=self.tid, for_role=role))

    def test_board_overall_status_colors(self) -> None:
        for status, reason, error, expected in (
            ("active", "", "", ("待命中", "turquoise")),
            ("paused", "need_input", "", ("待拍板", "purple")),
            ("paused", "done", "", ("待验收", "green")),
            ("paused", "", "", ("已暂停", "grey")),
            ("active", "", "runner crashed", ("异常", "red")),
        ):
            with self.subTest(status=status, reason=reason, error=error):
                self.manifest.update(status=status, pause_reason=reason)
                self.manifest["roles"]["worker"]["runtime"] = {"error": error}
                header = json.loads(core.build_status_board_card_json(self.manifest))["header"]
                self.assertEqual((header["subtitle"]["content"], header["template"]), expected)

    def test_board_create_pin_then_patch_preserves_manifest(self) -> None:
        def send(argv, **kwargs):
            if argv[:2] == ["im", "+messages-send"]:
                task = core.find_task(self.root, self.tid)
                task["_manifest"]["roles"]["worker"]["cli_session_id"] = "new-session"
                core.save_manifest(task)
            return {"ok": True, "data": {"message_id": "om_board"}}

        self.lark.side_effect = send
        core.ensure_and_update_status_card(self.task_dir, self.root)
        self.assertEqual([c.args[0][:3] for c in self.lark.call_args_list], [
            ["im", "+messages-send", "--chat-id"], ["im", "pins", "create"],
        ])
        self.assertEqual(self.load()["feishu"]["status_card_message_id"], "om_board")
        self.assertEqual(self.load()["roles"]["worker"]["cli_session_id"], "new-session")
        self.lark.reset_mock()
        core.ensure_and_update_status_card(self.task_dir, self.root)
        self.lark.assert_called_once()
        args = self.lark.call_args.args[0]
        self.assertEqual(args[:3], ["im", "messages", "patch"])
        self.assertEqual(json.loads(args[args.index("--params") + 1]), {"message_id": "om_board"})
        self.assertEqual(json.loads(json.loads(args[args.index("--data") + 1])["content"])["schema"], "2.0")

    def test_board_expired_rebuilds_but_transient_failure_does_not(self) -> None:
        self.manifest["feishu"]["status_card_message_id"] = "om_old"
        self.save()
        self.lark.side_effect = [
            {"ok": False, "error": {"message": "Message sent more than 14 days ago"}},
            {"ok": False, "error": {"message": "pin not found"}},
            {"ok": True, "data": {"message_id": "om_new"}}, {"ok": True},
        ]
        core.ensure_and_update_status_card(self.task_dir, self.root)
        self.assertEqual(self.load()["feishu"]["status_card_message_id"], "om_new")
        self.assertEqual([c.args[0][:3] for c in self.lark.call_args_list], [
            ["im", "messages", "patch"], ["im", "pins", "delete"],
            ["im", "+messages-send", "--chat-id"], ["im", "pins", "create"],
        ])
        self.assertIn("--yes", self.lark.call_args_list[1].args[0])
        self.lark.reset_mock()
        self.lark.side_effect = None
        self.lark.return_value = {"ok": False, "error": {"message": "rate limited"}}
        core.ensure_and_update_status_card(self.task_dir, self.root)
        self.lark.assert_called_once()
        self.assertEqual(self.load()["feishu"]["status_card_message_id"], "om_new")
        self.lark.side_effect = OSError("lark unavailable")
        core.ensure_and_update_status_card(self.task_dir, self.root)

    def test_hub_only_refreshes_on_events_even_during_long_running_turns(self) -> None:
        hub = hub_mod.A2AHub(self.root, host_kind="BOE-CN")
        with mock.patch.object(hub_mod.time, "monotonic", return_value=100):
            hub.mark_active_turn(self.tid, "worker", True, action="交棒处理")
            self.lark.assert_not_called()
            runtime = self.load()["roles"]["worker"]["runtime"]
            self.assertTrue(runtime["running"])
            self.assertEqual(runtime["action"], "交棒处理")
            hub.refresh_status_boards()
            self.assertEqual(self.lark.call_count, 2)
            self.lark.reset_mock()
            hub.refresh_status_boards()
            self.lark.assert_not_called()
        with mock.patch.object(hub_mod.time, "monotonic", return_value=131):
            hub.refresh_status_boards()
            self.lark.assert_not_called()
        with mock.patch.object(hub_mod.time, "monotonic", return_value=10000):
            hub.refresh_status_boards()
            self.lark.assert_not_called()
            hub.mark_active_turn(self.tid, "worker", False, error="runner failed")
            hub.refresh_status_boards()
            self.assertEqual(self.load()["roles"]["worker"]["runtime"]["error"], "runner failed")
            self.assertIn("last_finished_at", hub._role_states[(self.tid, "worker")])
            self.lark.assert_called_once()
        self.lark.reset_mock()
        with mock.patch.object(hub_mod.time, "monotonic", return_value=500):
            hub.refresh_status_boards()
            self.lark.assert_not_called()
        hub.mark_active_turn(self.tid, "worker", True)
        self.manifest = self.load()
        self.manifest.update(status="paused", pause_reason="need_input")
        self.save()
        hub.refresh_status_boards()
        self.lark.reset_mock()
        with mock.patch.object(hub_mod.time, "monotonic", return_value=1000):
            hub.refresh_status_boards()
            self.lark.assert_not_called()

    def test_remote_hub_forwards_state_without_publishing_second_card(self) -> None:
        self.manifest["roles"]["auditor"] = core.validate_role_spec("auditor", "claude-code", "mac", "claude-proxy:opus", self.tid)
        self.save()
        bridge.append_model_health(self.task_dir, self.manifest, "auditor", self.manifest["roles"]["auditor"], {
            "model_health": {"max_model_wait_sec": 62, "slow_wait_count": 1},
        }, 0)
        hub = hub_mod.A2AHub(self.root, host_kind="mac")
        hub.mark_active_turn(self.tid, "auditor", True, action="巡检")
        with mock.patch.object(core, "run_on_host", return_value=SimpleNamespace(returncode=0)) as remote:
            hub.refresh_status_boards()
        self.lark.assert_not_called()
        remote.assert_called_once()
        self.assertEqual(remote.call_args.args[0], "BOE-CN")
        payload = json.loads(remote.call_args.kwargs["input_text"])
        self.assertEqual(list(payload["states"]), ["auditor"])
        self.assertEqual(payload["states"]["auditor"]["health"]["turns"], 1)
        self.manifest["roles"]["auditor"]["runtime"] = payload["states"]["auditor"]
        card = json.loads(core.build_status_board_card_json(self.manifest))
        self.assertIn("Auditor 0% err (1/1)", card["body"]["elements"][1]["content"])
        self.assertIn("整轮峰值 62s", card["body"]["elements"][1]["content"])

    def test_status_command_requests_one_in_place_update_without_model_call(self) -> None:
        self.manifest["feishu"]["status_card_message_id"] = "om_existing"
        self.save()
        hub = hub_mod.A2AHub(self.root, host_kind="BOE-CN")
        msg = dict(self.human(), control_cmd="status")
        with mock.patch.object(core, "send_role_feishu_message") as reply, mock.patch.object(bridge, "run_agy_cli_turn") as runner:
            bridge.execute_role_turn(self.task_dir, "coordinator", [msg])
        runner.assert_not_called()
        self.assertEqual(reply.call_args.kwargs["tag"], "STATUS")
        self.lark.assert_not_called()
        hub.refresh_status_boards()
        self.lark.assert_called_once()
        self.assertEqual(self.lark.call_args.args[0][:3], ["im", "messages", "patch"])
        hub.refresh_status_boards()
        self.lark.assert_called_once()

    def test_board_reuses_model_health_log_and_optional_external_samples(self) -> None:
        card = json.loads(core.build_status_board_card_json(self.manifest, task_dir=self.task_dir))
        self.assertIn("Worker 待采集", card["body"]["elements"][1]["content"])
        spec = self.manifest["roles"]["worker"]
        bridge.append_model_health(self.task_dir, self.manifest, "worker", spec, {
            "exit_code": 0, "model_health": {
                "error_queue_events": {"fair_share": 1, "queue": 2, "reconnect": 1},
                "max_model_wait_sec": 62, "slow_wait_count": 1,
                "external": {"Solver": {"ok": True, "max_model_wait_sec": 12}},
            },
        }, 0)
        bridge.append_model_health(self.task_dir, self.manifest, "worker", spec, {
            "exit_code": 1, "error": "runner failed",
            "model_health": {"max_model_wait_sec": 20},
        }, 0)
        bridge.append_model_health(self.task_dir, self.manifest, "worker", spec, {
            "interrupted": True, "exit_code": -2, "model_health": {},
        }, 0)
        health = core.summarize_model_health(self.task_dir)
        self.assertEqual((health["worker"]["turns"], health["worker"]["errors"]), (2, 1))
        core.ensure_and_update_status_card(self.task_dir, self.root)
        argv = self.lark.call_args_list[0].args[0]
        card = json.loads(argv[argv.index("--content") + 1])
        text = card["body"]["elements"][1]["content"]
        self.assertIn("Worker 50% err (1/2) FS/排队/重连 1/2/1 慢步峰值 62s (>45s 1步)", text)
        self.assertIn("Solver 0% err (1/1)", text)
        self.assertIn("Coord 待采集", text)
        self.assertNotIn("Auditor", text)
        self.assertFalse((self.task_dir / "role-health.json").exists())
        del self.manifest["roles"]["worker"]
        text = json.loads(core.build_status_board_card_json(self.manifest, task_dir=self.task_dir))["body"]["elements"][1]["content"]
        self.assertNotIn("Worker 50%", text)
        self.assertIn("Solver 0%", text)

    def test_done_boundary_in_kickoff_patrol_and_resumed_prompt(self) -> None:
        prompts = [
            bridge.build_kickoff_preamble(self.manifest, "coordinator", self.task_dir),
            bridge.build_patrol_prompt("coordinator", 15),
        ]
        for workers_enabled in (True, False):
            for role in core.list_active_workers(self.manifest):
                self.manifest["roles"][role]["enabled"] = workers_enabled
            prompts.append(bridge.build_kickoff_preamble(self.manifest, "coordinator", self.task_dir))
            self.manifest["roles"]["coordinator"]["cli_session_id"] = "sid_existing"
            self.save()
            with mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid_existing", "Reviewing")) as runner, mock.patch.object(core, "send_role_feishu_message"):
                bridge.execute_role_turn(self.task_dir, "coordinator", [self.human()])
            prompts.append(runner.call_args.args[1])
        for prompt in prompts:
            self.assertIn("全部交付与合入已彻底完成，仅剩用户验收归档", prompt)
            self.assertIn("合入/推送/重启/方向或补充信息", prompt)
            self.assertIn("TASK_STATE: NEED_INPUT", prompt)
            self.assertIn("绝不可写 DONE_PAUSED", prompt)

    def test_need_input_does_not_mark_room_solved(self) -> None:
        with mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid", "TASK_STATE: NEED_INPUT\n等待确认合入")), mock.patch.object(core, "send_role_feishu_message") as reply:
            bridge.execute_role_turn(self.task_dir, "coordinator", [self.human()])
        self.assertEqual(self.load()["feishu"]["chat_name"], "[A2A] Status")
        self.assertEqual(self.load()["pause_reason"], "need_input")
        self.assertEqual(reply.call_args.kwargs["color_override"], "purple")
        self.lark.assert_not_called()

    def test_native_mentions_only_for_waiting_and_done_coordinator_cards(self) -> None:
        content = core.build_role_card_json("coordinator", "agy@BOE-CN", "all", self.tid, "done", mention_open_id="ou_owner")
        self.assertIn("<at id=ou_owner></at>", json.loads(content)["body"]["elements"][0]["content"])
        for directive, expected in (("NEED_INPUT", "ou_owner"), ("DONE_PAUSED", "ou_owner"), ("RESUME", ""), ("", "")):
            with self.subTest(directive=directive), mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid", f"TASK_STATE: {directive}\nReady")), mock.patch.object(core, "send_role_feishu_message") as sent:
                bridge.execute_role_turn(self.task_dir, "coordinator", [self.human()])
                self.assertEqual(sent.call_args.kwargs["mention_open_id"], expected)
        self.manifest = self.load()
        self.manifest["feishu"].pop("owner_open_id")
        self.save()
        with mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid", "TASK_STATE: NEED_INPUT\nChoose")), mock.patch.object(core, "send_role_feishu_message") as sent:
            bridge.execute_role_turn(self.task_dir, "coordinator", [self.human()])
            self.assertEqual(sent.call_args.kwargs["mention_open_id"], core.DEFAULT_OWNER_OPEN_ID)
        self.assertFalse(any("urgent_app" in c.args[0] for c in self.lark.call_args_list))
        self.lark.reset_mock()
        core.send_role_feishu_message("oc_status", role="coordinator", actor_label="agy@BOE-CN", to_role="all", task_id=self.tid, body="Choose", tag="NEED_INPUT", mention_open_id="ou_owner")
        argv = self.lark.call_args.args[0]
        self.assertIn("<at id=ou_owner></at>", argv[argv.index("--content") + 1])

    def test_protected_turn_queues_human_then_immediately_resumes_same_session(self) -> None:
        hub = hub_mod.A2AHub(self.root, host_kind="BOE-CN")
        rt = hub.get_runtime(self.tid, "coordinator")
        handoff = {"message_id": "om_done", "source": "agent", "from_role": "worker", "body": "review diff", "tag": "WORKER_DONE_LOCAL"}
        calls = []

        def runner(workdir, prompt, sid, route, **kwargs):
            calls.append((prompt, sid))
            if len(calls) == 1:
                rt.enqueue(self.human())
                self.assertFalse(rt.interrupt_ctrl.interrupt_event.is_set())
                self.assertTrue(rt.interrupt_ctrl.main_wake_event.is_set())
            return "sid_protected", "Reviewed"

        rt.queue.append(handoff)
        rt.running = True
        with mock.patch.object(bridge, "run_agy_cli_turn", side_effect=runner), mock.patch.object(core, "send_role_feishu_message"):
            rt._drain_loop()
        self.assertEqual(len(calls), 2)
        self.assertIn("review diff", calls[0][0])
        self.assertIn("progress?", calls[1][0])
        self.assertEqual(calls[1][1], "sid_protected")
        self.assertFalse(rt.running)

    def test_patrol_protection_and_controls_still_preempt(self) -> None:
        ctrl = bridge.CoordinatorInterruptController()

        def patrol_runner(*args, **kwargs):
            self.assertFalse(ctrl.notify_new_human_message("om_later"))
            self.assertFalse(ctrl.interrupt_event.is_set())
            return "sid", "FEISHU_POST: SKIP\nNo changes"

        with mock.patch.object(bridge, "run_agy_cli_turn", side_effect=patrol_runner):
            bridge.execute_role_turn(self.task_dir, "coordinator", [], is_patrol=True, interrupt_ctrl=ctrl)
        hub = hub_mod.A2AHub(self.root, host_kind="BOE-CN")
        hub.refresh_rooms()
        ctrl = hub.get_runtime(self.tid, "coordinator").interrupt_ctrl
        for cmd in ("new", "pause", "stop", "close"):
            ctrl.begin_turn([], human_turn=False)
            msg = {"chat_id": "oc_status", "message_id": f"om_{cmd}", "content": f"/{cmd}", "msg_type": "text", "sender": {"sender_type": "user"}}
            with mock.patch.object(bridge, "handle_fast_control_command"):
                hub.handle_incoming_msg(msg)
            self.assertTrue(ctrl.interrupt_event.is_set(), cmd)
            ctrl.end_turn()
        ctrl.begin_turn(["om_first"], human_turn=True)
        self.assertTrue(ctrl.notify_new_human_message("om_second"))

    def test_solved_name_format_idempotence_fallback_and_persistent_skip(self) -> None:
        self.assertEqual(core.format_solved_chat_name("[A2A] Task"), "[SOLVED] [A2A] Task")
        self.assertEqual(core.format_solved_chat_name("Task"), "[SOLVED] Task")
        self.assertEqual(core.format_solved_chat_name("[SOLVED] [A2A] Task"), "[SOLVED] [A2A] Task")
        self.assertEqual(core.format_solved_chat_name("[SOLVED] [A2A] Task", solved=False), "[A2A] Task")
        self.assertEqual(core.format_solved_chat_name("[solved] [a2a] Task"), "[solved] [a2a] Task")
        self.assertEqual(core.format_solved_chat_name("[solved]   [A2A] Task", solved=False), "[A2A] Task")
        self.assertEqual(core.format_solved_chat_name("Team [A2A] Task"), "Team [SOLVED] [A2A] Task")
        self.assertEqual(core.format_solved_chat_name("Team [solved] [a2a] Task"), "Team [solved] [a2a] Task")
        self.assertEqual(len(core.format_solved_chat_name("x" * 70)), 60)
        self.lark.side_effect = [{"ok": False}, {"ok": True}]
        self.assertTrue(core.sync_task_chat_name_solved(self.task_dir, self.root))
        self.assertEqual([c.args[0][-1] for c in self.lark.call_args_list], ["bot", "user"])
        self.assertEqual(self.load()["feishu"]["chat_name"], "[SOLVED] [A2A] Status")
        self.lark.reset_mock()
        self.assertFalse(core.sync_task_chat_name_solved(self.task_dir, self.root))
        self.lark.assert_not_called()
        self.manifest = self.load()
        self.manifest["persistent"] = True
        self.save()
        self.assertFalse(core.sync_task_chat_name_solved(self.task_dir, self.root, solved=False))
        self.lark.assert_not_called()

    def test_done_resume_close_name_and_board_lifecycle_hooks(self) -> None:
        with mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid", "TASK_STATE: DONE_PAUSED\nDone")), mock.patch.object(core, "send_role_feishu_message"):
            bridge.execute_role_turn(self.task_dir, "coordinator", [self.human()])
        self.assertEqual(self.load()["feishu"]["chat_name"], "[SOLVED] [A2A] Status")
        self.assertEqual(self.load()["pause_reason"], "done")
        self.assertTrue((self.task_dir / "status-card-dirty").exists())
        with mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid", "NEXT_TARGET: @worker-reviewer\nContinue review")), mock.patch.object(core, "send_role_feishu_message"):
            bridge.execute_role_turn(self.task_dir, "coordinator", [self.human()])
        self.assertEqual(self.load()["status"], "active")
        self.assertEqual(self.load()["feishu"]["chat_name"], "[A2A] Status")
        args = SimpleNamespace(root=self.root, query=self.tid, restart_tmux=False)
        with mock.patch.object(core, "current_host_kind", return_value="BOE-CN"):
            core.cmd_set_status(args, "paused")
            core.sync_task_chat_name_solved(self.task_dir, self.root)
            core.cmd_set_status(args, "active")
        self.assertEqual(self.load()["feishu"]["chat_name"], "[A2A] Status")
        close_args = SimpleNamespace(root=self.root, query=self.tid, keep_worktrees=True, kill_tmux=False, merge_to_devbox=False)
        with mock.patch.object(core, "export_full_chat_transcript", return_value=0):
            core.cmd_close(close_args)
        self.assertEqual(self.load()["status"], "closed")
        self.assertEqual(self.load()["feishu"]["chat_name"], "[SOLVED] [A2A] Status")

    def test_attach_detach_marks_board_dirty(self) -> None:
        args = SimpleNamespace(root=self.root, query=self.tid, role="worker-reviewer", agent="none", host="BOE-CN", model="", no_start_tmux=True)
        with mock.patch.object(core, "current_host_kind", return_value="BOE-CN"):
            core.cmd_attach_role(args)
        self.assertNotIn("worker-reviewer", self.load()["roles"])
        self.assertTrue((self.task_dir / "status-card-dirty").exists())

    def test_hub_consumes_remote_lifecycle_without_waking_auditor(self) -> None:
        self.manifest["roles"]["auditor"] = core.validate_role_spec("auditor", "claude-code", "mac", "claude-proxy:opus", self.tid)
        self.save()
        hub = hub_mod.A2AHub(self.root, host_kind="mac")
        hub.refresh_rooms()
        for tag, status, reason in (("NEED_INPUT", "paused", "need_input"), ("DONE_PAUSED", "paused", "done"), ("RESUMED", "active", "")):
            card = core.build_role_card_json("coordinator", "agy@BOE-CN", "all", self.tid, "Status changed", tag=tag)
            msg = {"chat_id": "oc_status", "message_id": f"om_{tag}", "msg_type": "interactive", "content": card, "sender": {"sender_type": "app"}}
            with mock.patch.object(hub, "get_runtime") as runtime:
                self.assertEqual(hub.handle_incoming_msg(msg), [])
                runtime.assert_not_called()
            self.assertEqual(self.load()["status"], status)
            self.assertEqual(self.load()["pause_reason"], reason)

    def test_hub_restart_restores_history_without_stale_running_refreshes(self) -> None:
        self.manifest["roles"]["worker"]["runtime"] = {"running": True, "started_at": 100, "last_finished_at": 90, "error": ""}
        self.save()
        hub = hub_mod.A2AHub(self.root, host_kind="BOE-CN")
        hub.restore_role_states()
        self.assertFalse(self.load()["roles"]["worker"]["runtime"]["running"])
        self.assertEqual(hub._role_states[(self.tid, "worker")]["last_finished_at"], 90)
        hub.refresh_status_boards()
        self.lark.reset_mock()
        with mock.patch.object(hub_mod.time, "monotonic", return_value=10**9):
            hub.refresh_status_boards()
        self.lark.assert_not_called()

    def test_hub_unhandled_worker_error_updates_board_and_signal(self) -> None:
        hub = hub_mod.A2AHub(self.root, host_kind="BOE-CN")
        rt = hub.get_runtime(self.tid, "worker-reviewer")
        rt.running = True
        rt.queue.append({"source": "agent", "from_role": "coordinator", "body": "review", "tag": "DISPATCH"})
        with mock.patch.object(bridge, "execute_role_turn", side_effect=RuntimeError("unexpected failure")), mock.patch.object(core, "send_role_feishu_message") as alert, mock.patch.object(hub, "dispatch_in_process_handoff") as handoff:
            rt._drain_loop()
        self.assertEqual(alert.call_args.kwargs["tag"], "ROLE_ERROR")
        self.assertEqual(handoff.call_args.kwargs["tag"], "WORKER_ERROR_LOCAL")
        self.assertIn("unexpected failure", self.load()["roles"]["worker-reviewer"]["runtime"]["error"])
        self.assertIn("unexpected failure", core.read_local_role_signal(self.task_dir, "worker-reviewer")["summary"])

    def test_reviewer_success_hands_off_and_writes_named_signal(self) -> None:
        hub = hub_mod.A2AHub(self.root, host_kind="BOE-CN")
        rt = hub.get_runtime(self.tid, "worker-reviewer")
        rt.running = True
        rt.queue.append({"source": "agent", "from_role": "coordinator", "body": "review", "tag": "DISPATCH"})
        with mock.patch.object(bridge, "run_agy_cli_turn", return_value=("sid_review", "Review passed")), mock.patch.object(hub, "dispatch_in_process_handoff") as handoff:
            rt._drain_loop()
        self.assertEqual(handoff.call_args.kwargs["tag"], "WORKER_DONE_LOCAL")
        self.assertEqual(core.read_local_role_signal(self.task_dir, "worker-reviewer")["summary"], "Review passed")
        self.assertFalse(self.load()["roles"]["worker-reviewer"]["runtime"]["running"])
        self.lark.assert_not_called()

    def test_summon_requests_board_and_cli_lifecycle_does_not_nest_locks(self) -> None:
        argv = ["a2a", "--root", str(self.root), "summon", "summon-status", "--yes-user-confirmed", "--chat-id", "oc_new", "--worker-agent", "none", "--auditor-agent", "none", "--no-start-tmux", "--skip-skill-sync"]
        with mock.patch.object(sys, "argv", argv), mock.patch.object(core, "current_host_kind", return_value="BOE-CN"):
            core.main()
        summoned = next(t for t in core.load_tasks(self.root) if t["task_id"] != self.tid)
        self.assertTrue((Path(summoned["paths"]["dir"]) / "status-card-dirty").exists())
        for cmd in ("pause", "resume", "close"):
            argv = ["a2a", "--root", str(self.root), cmd, self.tid]
            if cmd == "close":
                argv += ["--no-merge-to-devbox", "--keep-worktrees"]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(core, "current_host_kind", return_value="BOE-CN"), mock.patch.object(core, "export_full_chat_transcript", return_value=0):
                core.main()
        self.assertEqual(self.load()["status"], "closed")
        self.assertTrue(self.load()["feishu"]["chat_name"].startswith("[SOLVED]"))

    def test_status_and_name_api_failures_are_nonfatal(self) -> None:
        self.lark.return_value = {"ok": False, "error": {"message": "permission denied"}}
        core.ensure_and_update_status_card(self.task_dir, self.root)
        core.sync_task_chat_name_solved(self.task_dir, self.root)
        self.assertNotIn("status_card_message_id", self.load()["feishu"])
        self.assertEqual(self.load()["feishu"]["chat_name"], "[A2A] Status")
        self.lark.side_effect = [{"ok": True, "data": {"message_id": "om_unpinned"}}, {"ok": False}]
        core.ensure_and_update_status_card(self.task_dir, self.root)
        self.assertEqual(self.load()["feishu"]["status_card_message_id"], "om_unpinned")

    def test_local_mode_never_calls_feishu(self) -> None:
        self.manifest["mode"] = "local_files"
        self.save()
        core.ensure_and_update_status_card(self.task_dir, self.root)
        core.sync_task_chat_name_solved(self.task_dir, self.root)
        core.request_status_card_update(self.task_dir)
        hub_mod.A2AHub(self.root).refresh_status_boards()
        self.lark.assert_not_called()


if __name__ == "__main__":
    unittest.main()
