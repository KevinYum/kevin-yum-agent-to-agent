#!/usr/bin/env python3
"""Per-role persistent Feishu group watcher, 15-min proactive patrol, & single-session CLI driver.

Runs inside the foreground shell of `tmux` window `a2a_<task_id>_<role>:bridge.0`.
Guarantees:
1. `1 task × 1 role = 1 persistent cli_session_id` (resumed across all message & patrol turns).
2. Event-driven wake on Feishu messages PLUS default 15-minute proactive patrols for
   `coordinator` and `auditor` (Auditor offset 3 minutes earlier so fresh audits precede
   Coordinator's patrol; `worker` stays event-driven).
3. Self-judged Feishu noise gate: on scheduled patrols, the role LLM outputs
   `FEISHU_POST: SKIP` when there is no incremental risk/decision/completion (logging only
   to local markdown), and `FEISHU_POST: SEND` only when substantive findings/decisions
   should be posted to the Feishu group.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

from a2a import botmux as core

SKILL_NAME = core.SKILL_NAME
ARTIFACT_DELIVERY_RULE = (
    "【产物交付铁律】所有面向用户的报告/调研产物必须先用 "
    f"`python3 ~/.agents/skills/{SKILL_NAME}/scripts/a2a.py publish-artifact <文件>` "
    "发布到飞书云空间 `A2A 产物/<YYYY-MM-DD>/`（.md 转云文档，其他文件上传），"
    "并在回复卡片附真实可点击飞书链接，严禁只给本机路径。\n"
)
UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
POST_DIRECTIVE_RE = re.compile(r"^\s*FEISHU_POST:\s*(SEND|SKIP)\b[ \t]*\n?", re.IGNORECASE | re.MULTILINE)
NEXT_TARGET_RE = re.compile(
    r"^\s*NEXT_TARGET:\s*@(worker(?:-[a-z0-9][a-z0-9_-]{0,19})?|auditor|user)\b[ \t]*\n?",
    re.IGNORECASE | re.MULTILINE,
)
TASK_STATE_RE = re.compile(
    r"^\s*TASK_STATE:\s*(NEED_INPUT|WAIT_USER|DONE_PAUSED|WAIT_REVIEW|RESUME|ACTIVE)\b[ \t]*\n?",
    re.IGNORECASE | re.MULTILINE,
)
STOP_REQUESTED = False


def _handle_sig(_signum: int, _frame) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True


def default_patrol_minutes(role: str, manifest: dict | None = None) -> float:
    if role == "coordinator":
        if manifest is not None and not core.list_active_workers(manifest):
            return 0.0
        return 15.0
    if role == "auditor":
        return 15.0
    return 0.0


def initial_patrol_delay_seconds(role: str, patrol_minutes: float) -> float:
    if patrol_minutes <= 0:
        return 0.0
    # Auditor runs 3 minutes ahead of Coordinator so fresh audit findings are ready
    if role == "auditor" and patrol_minutes >= 5.0:
        return (patrol_minutes - 3.0) * 60.0
    return patrol_minutes * 60.0


def extract_task_state_directive(reply: str) -> tuple[str, str]:
    """Extract optional `TASK_STATE:` directive and return `(normalized_state, stripped_reply)`.

    Normalized states:
    - `NEED_INPUT`: waiting for user input/decision -> auto-pause + purple card
    - `DONE_PAUSED`: task judged complete pending user review -> auto-pause + blue card
    - `RESUME`: resume all roles back to active
    - `""`: no lifecycle transition requested
    """
    m = TASK_STATE_RE.search(reply)
    cleaned = TASK_STATE_RE.sub("", reply).strip()
    if not m:
        return "", cleaned
    raw = m.group(1).upper()
    if raw in ("NEED_INPUT", "WAIT_USER"):
        return "NEED_INPUT", cleaned
    if raw in ("DONE_PAUSED", "WAIT_REVIEW"):
        return "DONE_PAUSED", cleaned
    if raw in ("RESUME", "ACTIVE"):
        return "RESUME", cleaned
    return "", cleaned


def parse_bridge_directives(reply: str, *, role: str, is_patrol_only: bool, has_human_msg: bool) -> tuple[bool, str, str]:
    """Return `(should_post_feishu, reply_to_role, cleaned_reply_body)`.

    - Human messages ALWAYS receive a Feishu reply.
    - Worker replies ALWAYS post to `@coordinator`.
    - On scheduled patrols (`is_patrol_only=True`), if the model outputs `FEISHU_POST: SKIP`,
      nothing is sent to the Feishu group (preventing idle patrol spam).
    """
    post_match = POST_DIRECTIVE_RE.search(reply)
    explicit_directive = post_match.group(1).upper() if post_match else ""

    target_match = NEXT_TARGET_RE.search(reply)
    if role == "coordinator":
        reply_to = target_match.group(1).lower() if target_match else "user"
    else:
        reply_to = "coordinator"

    cleaned = POST_DIRECTIVE_RE.sub("", reply).strip()
    cleaned = NEXT_TARGET_RE.sub("", cleaned).strip()

    if has_human_msg or core.is_worker_role(role):
        return True, reply_to, cleaned
    if explicit_directive == "SKIP":
        return False, reply_to, cleaned
    if explicit_directive == "SEND":
        return True, reply_to, cleaned
    # Default: if patrol-only and model forgot directive, stay conservative unless dispatching @worker*
    if is_patrol_only and not core.is_worker_role(reply_to):
        return False, reply_to, cleaned
    return True, reply_to, cleaned


def build_kickoff_preamble(manifest: dict, role: str, task_dir: Path) -> str:
    tid = manifest["task_id"]
    slug = manifest.get("initial_slug", task_dir.name)
    local_bus = core.is_local_mode(manifest)
    artifact_rule = "" if local_bus else ARTIFACT_DELIVERY_RULE
    chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
    bus_ctx = "模式=local（本地/跨机文件总线，无飞书群）" if local_bus else f"飞书群 chat_id={chat_id}"
    repos = ", ".join(manifest.get("repos") or []) or str(task_dir)
    protected = ", ".join(manifest.get("protected_paths") or []) or "无额外指定"
    autonomy = manifest.get("autonomy", "branch_and_mr")
    worker_spec = (manifest.get("roles") or {}).get("worker") or {}
    worker_host = worker_spec.get("host", "BOE-CN")
    worker_tmux = worker_spec.get("tmux_session", "")

    if role == "auditor":
        cross_host_note = (
            f"Worker 运行在远端 `{worker_host}`（tmux=`{worker_tmux}`，远端任务目录=`/data00/home/wenkangyu/{core.REPO_REL_TASKS}/{slug}`）："
            f"请通过 `ssh {worker_host}` 只读检查远端仓库/worktree、Worker 会话 JSONL 尾部与进程状态。"
            if worker_host != core.current_host_kind()
            else f"Worker 运行在本机 `{worker_host}`（tmux=`{worker_tmux}`）：请直接只读检查本机仓库/worktree、Worker 会话 JSONL 尾部与进程状态。"
        )
        post_rule = (
            "- 【本地文件总线输出铁律】：每轮巡检把完整结论追加写入本机 `audit-reports.md`，并在回复中给出精炼结论摘要（桥接层会自动写入 `auditor-signal.json` 供 Coordinator 读取，无需发飞书群）。"
            if local_bus
            else (
                "- 【单向独立意见铁律（禁与 Coordinator 来回对话）】：\n"
                "  - 你只做每 15 分钟独立定时旁路巡检（以及回应人类 `/auditor` 直接提问），**不响应 Coordinator 或 Worker 的群聊消息**，不与 Coordinator 来回辩论、撤回寒暄或逐条互动；\n"
                "  - 若本轮例行巡检相比上轮**没有新增风险（P0/P1/P2）也没有新完成的里程碑核验结论**，首行必须写 `FEISHU_POST: SKIP`（静默只写 `audit-reports.md`）；\n"
                "  - 仅在发现增量实质风险或新里程碑核验结果时，首行写 `FEISHU_POST: SEND` 单向发表精炼意见卡即可，是否采纳由 Coordinator 自行核实决定。"
            )
        )
        return (
            f"请先读取并严格遵循 ~/.agents/skills/{SKILL_NAME}/SKILL.md、references/decision-standards.md，并查阅 skill-playbooks/README.md 按任务类型加载对应的工程 QA 适配手册。\n"
            f"本次你担任独立只读工程 QA 巡检（Auditor），全程复用本会话：task_id={tid}，{bus_ctx}。\n"
            f"- 审计对象：**Worker（Executor）的实时执行现场与工程产出**（你是独立旁路巡检员，不是等 Coordinator 派活的串行审批岗）。\n"
            f"- {cross_host_note}\n"
            f"- 核查目标仓库：{repos}（受保护不可改路径：{protected}）。\n"
            "- 每轮巡检必查（严禁用脚本替代你的语义判断，严禁写代码或改仓库）：\n"
            "  1. 读取 Worker 所在机 `manifest.json` 获取 `roles.worker.cli_session_id`，检查其会话日志尾部（如 `~/.codex/sessions/*/*/*/*<sid>*.jsonl`）与 `state.md`，确认 Worker 是否正常推进、有无卡死/空转/过度防御；\n"
            "  2. 只读核查目标仓库 `git status`、`git diff`、最新提交、活跃 MR 与 CI 日志、工程结果合理性、是否误碰 `protected_paths` 或白名单外上游仓；\n"
            "  3. 检测是否存在并行度退化（自创全局独占锁/单路串行压低并发）或冗余检查层（`decisions_sha256`/厚重 `owner·admission·pins` 包装）；若命中业务 `skill-playbooks/<skill>.md`，按其专属核查与清理清单检查；\n"
            "  4. 每次巡检将结果追加写入本机 `audit-reports.md`（无变化写单行，有发现按「1.实测核验 2.P0/P1/P2风险+文件行号+建议 3.下轮关注」三段写）。\n"
            f"{post_rule}"
            f"\n{artifact_rule}"
        )

    if core.is_worker_role(role):
        return (
            f"请先读取并严格遵循 ~/.agents/skills/{SKILL_NAME}/SKILL.md。\n"
            f"本次你担任 {role}（Executor），全程复用本会话（后续轮次走原生 --resume 续接同一上下文）：task_id={tid}，{bus_ctx}，"
            f"本机任务目录={task_dir}，目标仓库={repos}，受保护路径={protected}，autonomy={autonomy}。\n"
            "Coordinator 的 D-xxx 裁决与用户直接指令即正式持续授权（后续决策自然覆盖早期写域）；"
            "Auditor 是独立旁路巡检，你只执行 Coordinator 的 D-xxx 与用户的直接指令，无需停工等待 Auditor 审批；"
            "执行断点写入本机任务目录 state.md，完成阶段工作或遇真实阻塞时输出清晰结论与可点击资源 URL。"
            f"\n{artifact_rule}"
        )

    active_workers = core.list_active_workers(manifest)
    if not active_workers:
        return (
            f"本次你担任常驻 Devbox 总控 Coordinator（当前无挂载 Worker，非单一具体任务）：task_id={tid}，{bus_ctx}，"
            f"本机目录={task_dir}，默认工作区={repos}。\n"
            "- 核心职责与边界：\n"
            "  1. 日常问答、查代码或改简单文件/脚本**直接处理并简洁回复即可，无需先读取任何技能文档**；\n"
            "  2. 需要查阅或联动其他活跃 A2A 任务时，使用 `python3 ~/.agents/skills/"
            f"{SKILL_NAME}/scripts/a2a.py list --active --all-hosts` / `inspect` / `say`；\n"
            "  3. **角色挂载与建群边界**：在本群动态挂载/卸载 Worker（`attach-role`）**无需用户二次确认**，需要调研/并行委派时可直接挂载并派活；"
            "**只有新建独立 A2A 飞书任务群（`summon`）时**，才须先发极简 Step 0 确认单（拟建中文群名、拓扑、首条目标），"
            "待用户回复确认后再执行 `summon`，绝不私自建群；\n"
            "  4. 遵守飞书卡片精炼铁律：一屏扫清，表格 ≤ 4 列且单 cell ≤ 15–20 字；当前无 Worker 时不强塞 Worker/Solver/Judge 模型报错率台账；\n"
            "  5. 每轮回复首行写 `FEISHU_POST: SEND`、第二行写 `NEXT_TARGET: @user`（若后续本群动态挂载了 Worker 并需派活，再写 `NEXT_TARGET: @worker` 或 `@worker-<名>`）。"
            "\n仅当全部交付与合入已彻底完成，仅剩用户验收归档才写 `TASK_STATE: DONE_PAUSED`；"
            "待用户确认合入/推送/重启/方向或补充信息必须写 `TASK_STATE: NEED_INPUT`，绝不可写 DONE_PAUSED。"
            f"\n{artifact_rule}"
        )

    return (
        f"请先读取并严格遵循 ~/.agents/skills/{SKILL_NAME}/SKILL.md 与 references/decision-standards.md；"
        "**第一步先查阅 skill-playbooks/README.md 判断本任务是否对应特定业务 Skill，命中则必须同时加载对应 skill-playbooks/<skill>.md 与该业务 Skill 原文（SKILL.md 及相关 references/），严格遵守其特别要求（含汇报格式与阶段红线，优先于下方通用摘要）**。\n"
        f"本次你担任 Coordinator，全程复用本会话：task_id={tid}，飞书群 chat_id={chat_id}，本机任务目录={task_dir}，目标仓库={repos}。\n"
        "- 核心职责：直接指挥与验收 Worker（无需每步串行转交 Auditor 审批；Auditor 会独立每 15 分钟旁路巡检 Worker 并在有风险时发群给你）。\n"
        "- 每轮收到消息或 15 分钟主动巡检时：亲自打开读真实 `git diff`、报告正文、MR/CI 状态、Worker `state.md`/会话健康度及 Auditor 新报告（严禁脚本代写八股汇报）；\n"
        "  检查结果合理性、跨题/跨模块共因、白名单外上游仓红线、并行度退化（拆全局锁）与冗余门禁膨胀（删冗余层），命中写决策标准时追加 `decisions.md`（`D-xxx`）并向 `@worker` 下发。\n"
        "- 【一轮最多发 1 张卡片铁律（严禁同轮双发刷屏）】\n"
        "  - 调用 `a2a_botmux.py append-decision` 写入 `decisions.md` 时**禁止加 `--post-feishu`**——决策落盘后由你本轮最终回复统一发出**唯一 1 张**清晰卡片（严禁同轮既发 `COORDINATOR → WORKER` 又发 `COORDINATOR → USER` 两张长卡轰炸群聊！）；\n"
        "  - 发给 `@worker` 的唯一卡片按「加粗主题 → 反过度防御引用块 → 清晰分点编号（每条独立换行）」排版，清晰易读，绝不挤成一整块纯文本。\n"
        "- 【汇报可读性与精炼格式铁律（必守，反啰嗦、反刷屏）】：\n"
        "  - 严格遵守本任务所涉业务 Skill（及对应 `skill-playbooks/<skill>.md`）的 SOP 与汇报格式（如 `rl-case-creator` 的 3 行 `> **【Skill 状态】**` 引用块与 S5R 同口径双表）：凡业务 Skill 已明确规定闭环流程的事项（如 Mock/CLI 缺陷修完提 MR 过 CI 换不可变镜像 digest），直接决策推进，绝不把标准流程抛给用户裁定；\n"
        "  - **飞书卡片篇幅与单元格红线（用户不会点展开）**：整卡保持一屏可读，**表格 ≤ 4 列且单个 cell ≤ 15–20 字**，严禁在一个 cell 里塞长句或多条说明；需用户拍板的事项改用简短分点（每点 1–2 行、选项明确），明细放 `.md` 用短链接引用。\n"
        "  - 每次汇报保持极简可读：① 按对应 `skill-playbooks/<skill>.md` 与业务 Skill 原样输出 `【Skill 状态】` 声明块；② 紧凑进度表（S5R 准出期按同口径双表）；③ **必留 1 行模型健康摘要**：读取本任务 `model-health.jsonl`，区分显式失败与 fair-share/排队/重连，附纯模型慢步峰值与 >45s 步数（Claude 为整轮兜底），无数据写 N/A，不把被打断轮次算模型错误；如 `模型可用性：Worker 0% err · FS/排队/重连 1/2/1 · 慢步峰值 62s（>45s 1步）· Solver/Judge N/A`，不堆原始日志或无关任务；④ 待审 MR / 进行中 MR 两栏。\n"
        "- 【飞书群发送与路由规则（必守）】：\n"
        "  1. 第一行写 `FEISHU_POST: SEND` 或 `FEISHU_POST: SKIP`：若是 15 分钟定时巡检或收到 Auditor 单向意见卡，经核实无需立刻下发新 `D-xxx` 也无新阶段完成/待审 MR，只更本机 `coordinator-log.md` 一行并输出 `FEISHU_POST: SKIP`（**绝不专门发卡片回复、反驳或寒暄 Auditor**）；凡有实质新决策、阶段完成/Ready MR 或回复用户提问，写 `FEISHU_POST: SEND`。\n"
        "  2. 当 `FEISHU_POST: SEND` 时，第二行写明下一跳目标（仅限 `@worker` 或 `@user`，**不再 `@auditor` 对话**）：\n"
        "     - `NEXT_TARGET: @worker`（向 Worker 下发新指令 / `D-xxx`）\n"
        "     - `NEXT_TARGET: @user`（向用户汇报阶段完成 / 待审 Ready MR / 需拍板事项；严格拆分「待你审阅/合入 MR」与「进行中 Draft MR」，全资源带可点击 URL）\n"
        "  3. 【自动暂停与紫色卡片规则（必守，零空转）】：\n"
        "     - 仅当**全部交付与合入已彻底完成，仅剩用户验收归档**（不再有活跃 Worker 推进项）：追加一行 `TASK_STATE: DONE_PAUSED`（自动暂停巡检并标记群名 [SOLVED]，仍随时响应用户群内提问）；\n"
        "     - 凡仍待用户确认**合入/推送/重启/方向或补充信息**，必须追加 `TASK_STATE: NEED_INPUT`，绝不可写 DONE_PAUSED（自动暂停并发紫色卡片，不标 [SOLVED]；继续推进时下发 `@worker` 或写 `TASK_STATE: RESUME` 自动恢复）。"
        f"\n{artifact_rule}"
    )


def build_patrol_prompt(role: str, patrol_minutes: float) -> str:
    if role == "auditor":
        return (
            f"[定时主动巡检唤醒 · 每 {int(patrol_minutes)} 分钟] 请对 Worker 当前实时状态执行独立只读工程 QA 巡检：\n"
            "1. 检查 Worker 最新 `cli_session_id` 会话尾部、`state.md`、目标仓库 `git status`/`git diff`、MR/CI 及并发/冗余情况；\n"
            "2. 将本轮记录追加写入本机 `audit-reports.md`；\n"
            "3. 自判是否发群：无增量风险且无新里程碑变化则首行写 `FEISHU_POST: SKIP`；有增量风险（P0/P1/P2）或实质新结论则首行写 `FEISHU_POST: SEND` 并输出精炼报告。"
        )
    return (
        f"[定时主动巡检唤醒 · 每 {int(patrol_minutes)} 分钟] 请执行 Coordinator 主动巡检：\n"
        "1. 亲自检查 Worker 真实进展（`state.md`、真实 `diff`/产物、MR 与 CI 状态、会话是否卡死/空转/低并发）及任何未处理的审计问题；\n"
        "2. 读取本任务 `model-health.jsonl` 并核查 Worker / Solver / Judge 实际日志，**固定保留 1 行模型健康摘要**：显式错误率（排除 interrupted 轮次）+ fair-share/排队/重连次数 + 纯模型慢步峰值及 >45s 步数（Claude 整轮兜底），无数据写 N/A；成功轮次也可能排队或重连，慢步不直接等同限流，严禁只凭 exit=0 报全健康；仅异常时附 1 句处理建议，不堆日志或无关任务；\n"
        "3. 向本机 `coordinator-log.md` 追加一行巡检台账（含模型健康摘要）；\n"
        "4. 自判是否发群与暂停：若一切正常推进中、无增量风险、无模型高频报错、无需下发新 `D-xxx` 且无新完成里程碑/待审 MR，首行写 `FEISHU_POST: SKIP` 保持群静默；"
        "仅当**全部交付与合入已彻底完成，仅剩用户验收归档**才写 `FEISHU_POST: SEND` + `TASK_STATE: DONE_PAUSED`（自动暂停并标记 [SOLVED]）；"
        "凡仍待用户确认**合入/推送/重启/方向或补充信息**，必须写 `FEISHU_POST: SEND` + `TASK_STATE: NEED_INPUT`，绝不可写 DONE_PAUSED（紫色卡片，不标 [SOLVED]）；"
        "否则按需下发 `D-xxx`（`NEXT_TARGET: @worker`）或汇报里程碑（`NEXT_TARGET: @user`）。"
    )


def _terminate_process_group(proc: subprocess.Popen, *, grace_sec: float = 4.0) -> None:
    """Gracefully interrupt a child process group (SIGINT -> SIGTERM -> SIGKILL)."""
    if proc.poll() is not None:
        return
    for sig, wait_sec in ((signal.SIGINT, grace_sec), (signal.SIGTERM, 2.0), (signal.SIGKILL, 1.0)):
        if proc.poll() is not None:
            return
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            return
        except Exception:
            try:
                proc.send_signal(sig)
            except Exception:
                return
        try:
            proc.wait(timeout=wait_sec)
            return
        except subprocess.TimeoutExpired:
            continue


class CoordinatorInterruptController:
    """Thread-safe preemption coordinator between background Feishu watcher and Coordinator main loop."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.interrupt_event = threading.Event()
        self.main_wake_event = threading.Event()
        self._turn_in_progress = False
        self._human_turn = False
        self._seen_main_ids: set[str] = set()
        self._seen_main_order: list[str] = []
        self.last_user_input_step_index: int = -1
        self.last_session_id: str = ""

    def register_main_seen(self, message_ids: list[str] | tuple[str, ...]) -> None:
        with self._lock:
            for mid in message_ids:
                if mid and mid not in self._seen_main_ids:
                    self._seen_main_ids.add(mid)
                    self._seen_main_order.append(mid)
            if len(self._seen_main_order) > 1000:
                drop = self._seen_main_order[:-500]
                self._seen_main_order = self._seen_main_order[-500:]
                for old in drop:
                    self._seen_main_ids.discard(old)

    def begin_turn(self, message_ids: list[str], *, human_turn: bool = True) -> None:
        self.register_main_seen(message_ids)
        with self._lock:
            self._turn_in_progress = True
            self._human_turn = human_turn
            self.interrupt_event.clear()

    def end_turn(self) -> None:
        with self._lock:
            self._turn_in_progress = False

    def notify_new_human_message(self, message_id: str, *, is_stop_or_pause: bool = False) -> bool:
        """Notify main loop of a new human message; returns True if an active turn was interrupted."""
        with self._lock:
            if message_id and message_id in self._seen_main_ids and not is_stop_or_pause:
                return False
            self.main_wake_event.set()
            if self._turn_in_progress and (self._human_turn or is_stop_or_pause):
                self.interrupt_event.set()
                return True
            return False

    def sync_step_tracker(self, session_id: str, step_index: int) -> None:
        with self._lock:
            if session_id and session_id != self.last_session_id:
                self.last_session_id = session_id
                self.last_user_input_step_index = step_index
            elif step_index > self.last_user_input_step_index:
                self.last_user_input_step_index = step_index

    def reset_step_tracker(self) -> None:
        with self._lock:
            self.last_session_id = ""
            self.last_user_input_step_index = -1


def build_human_confirm_header(confirm_msgs: list[dict], *, was_preempted: bool = False) -> str:
    """Build compact Feishu card top-of-reply confirm blockquote (zero extra spam cards).

    - Single plain text message (no preemption): returns "" (no clutter).
    - Single voice message: returns `> 🎤 **语音转写（Xs）**：<snippet>`.
    - 2+ messages (or preempted multi-turn): returns numbered compact confirm list.
    """
    human_items = [m for m in confirm_msgs if m.get("source") == "human"]
    if not human_items:
        return ""

    def _snippet(m: dict, limit: int = 160) -> str:
        vm = m.get("voice_meta")
        if isinstance(vm, dict) and vm.get("ok") and vm.get("transcript"):
            raw = str(vm["transcript"])
        else:
            raw = str(m.get("body") or "")
        s = " ".join(raw.strip().splitlines()).strip()
        if len(s) > limit:
            s = s[: limit - 3] + "..."
        return s

    if len(human_items) == 1 and not was_preempted:
        m = human_items[0]
        vm = m.get("voice_meta")
        if isinstance(vm, dict) and vm.get("ok") and vm.get("transcript"):
            dur = vm.get("duration_label") or ""
            dur_tag = f"（{dur}）" if dur else ""
            return f"> 🎤 **语音转写{dur_tag}**：{_snippet(m, 180)}"
        return ""

    lines = [f"> ↩️ **已一并收到（{len(human_items)} 条）**："]
    for idx, m in enumerate(human_items[-6:], start=1):
        vm = m.get("voice_meta")
        if isinstance(vm, dict) and vm.get("ok") and vm.get("transcript"):
            dur = vm.get("duration_label") or ""
            prefix = f"🎤（{dur}）" if dur else "🎤 "
        elif m.get("tag") == "USER_VOICE_ERR":
            prefix = "🎤⚠️ "
        else:
            prefix = ""
        lines.append(f"> {idx}. {prefix}{_snippet(m, 120)}")
    return "\n".join(lines)


def _unpack_turn_result(raw_res: tuple) -> tuple[str, str, dict]:
    if len(raw_res) == 3:
        sid, reply, meta = raw_res
        return str(sid or ""), str(reply or ""), dict(meta or {})
    sid, reply = raw_res
    return str(sid or ""), str(reply or ""), {
        "interrupted": False,
        "user_input_committed": True,
        "last_user_input_step_index": -1,
        "exit_code": 0,
        "error": "",
    }


class ModelHealth:
    slow_wait_threshold_sec = 45.0

    def __init__(self) -> None:
        self.started_at = time.monotonic()
        self.wait_started_at: float | None = self.started_at
        self.active_tools: set[str] = set()
        self.max_model_wait_sec = 0.0
        self.slow_wait_count = 0
        self.error_queue_events = dict.fromkeys(
            ("fair_share", "queue", "reconnect", "http_4xx_5xx", "timeout", "total"), 0
        )
        self.error_queue_events["samples"] = []

    def observe_signal(self, text: str) -> None:
        patterns = {
            "fair_share": r"\bfair[ _-]share\b",
            "queue": r"\b(?:queue|queued|rate[ _-]limit(?:ed|ing)?|too many requests|overloaded)\b",
            "reconnect": r"\b(?:reconnecting|reconnect|stream_error)\b",
            "http_4xx_5xx": r"\b(?:429|428|503|502|504)\b",
            "timeout": r"\b(?:timed out|timeout)\b",
        }
        matched = [name for name, pattern in patterns.items() if re.search(pattern, text, re.IGNORECASE)]
        if not matched:
            return
        self.error_queue_events["total"] += 1
        for name in matched:
            self.error_queue_events[name] += 1
        samples = self.error_queue_events["samples"]
        if len(samples) < 5:
            samples.append(" ".join(text.split())[:300])

    def _end_wait(self, now: float) -> None:
        if self.wait_started_at is not None:
            elapsed = now - self.wait_started_at
            self.max_model_wait_sec = max(self.max_model_wait_sec, elapsed)
            self.slow_wait_count += int(elapsed > self.slow_wait_threshold_sec)
            self.wait_started_at = None

    def observe_event(self, event: dict) -> None:
        now = time.monotonic()
        event_type = str(event.get("type") or event.get("event") or "").lower()
        item = event.get("item") or {}
        step = event.get("step_update") or {}
        tool_id = ""
        tool_done = False
        if event_type in ("item.started", "item.updated", "item.completed") and item.get("type") in (
            "command_execution", "mcp_tool_call", "dynamic_tool_call", "web_search", "file_change",
        ):
            tool_id = str(item.get("id") or item["type"])
            tool_done = event_type == "item.completed"
        elif event_type == "step_update" and step.get("step_type") not in (None, "", "user_input", "agent_response"):
            tool_id = str(step.get("step_index", step["step_type"]))
            tool_done = str(step.get("state") or "").upper() in ("DONE", "ERROR", "FAILED", "CANCELLED")
        if tool_id:
            if tool_done:
                if tool_id in self.active_tools:
                    self.active_tools.remove(tool_id)
                    if not self.active_tools:
                        self.wait_started_at = now
            else:
                self._end_wait(now)
                self.active_tools.add(tool_id)
            return
        if event_type in ("turn.completed", "turn.failed", "result"):
            self._end_wait(now)
        elif event_type == "step_update" and step.get("step_type") == "agent_response" and step.get("state") == "DONE":
            self._end_wait(now)
            if not self.active_tools:
                self.wait_started_at = now
        signal_fields = ("message", "error", "status", "code", "status_code", "reason")
        if event_type in ("error", "stream_error", "status", "warning", "reconnect", "reconnecting", "turn.failed"):
            signal_text = {key: event[key] for key in signal_fields if key in event}
            self.observe_signal(event_type + " " + json.dumps(signal_text, ensure_ascii=False))
        elif event_type == "result":
            result = event.get("result") or {}
            if isinstance(result, dict) and result.get("error"):
                self.observe_signal(str(result["error"]))
        elif event_type == "step_update" and step.get("error"):
            self.observe_signal(str(step["error"]))

    def finish(self) -> dict:
        now = time.monotonic()
        self._end_wait(now)
        return {
            "duration_sec": round(now - self.started_at, 3),
            "error_queue_events": self.error_queue_events,
            "max_model_wait_sec": round(self.max_model_wait_sec, 3),
            "slow_wait_count": self.slow_wait_count,
            "slow_wait_threshold_sec": self.slow_wait_threshold_sec,
        }


def drain_stderr(proc: subprocess.Popen, lines: list[str]) -> None:
    assert proc.stderr is not None
    for line in proc.stderr:
        lines.append(line.rstrip())


def append_model_health(task_dir: Path, manifest: dict, role: str, spec: dict, meta: dict, started_at: float) -> None:
    health = meta.get("model_health")
    if health is None:
        fallback = ModelHealth()
        fallback.started_at = started_at
        fallback.wait_started_at = started_at if spec["agent"] == "claude-code" else None
        health = fallback.finish()
    record = {
        "ts": core.now_iso(),
        "task_id": manifest["task_id"],
        "role": role,
        "agent": spec["agent"],
        "model_route": spec.get("model_route", ""),
        "exit_code": meta.get("exit_code", 0),
        "ok": not (meta.get("error") or meta.get("interrupted") or meta.get("exit_code")),
        "interrupted": bool(meta.get("interrupted")),
        **health,
    }
    with (task_dir / "model-health.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")


def send_role_error_alert(
    chat_id: str,
    *,
    role: str,
    actor_label: str,
    task_id: str,
    error_summary: str,
    detail: str = "",
    session_id: str = "",
    exit_code: int | None = None,
    error_kind: str = "",
) -> dict | None:
    """Best-effort red Feishu alert card whenever any role (coordinator / worker-* / auditor) fails."""
    if not chat_id:
        return None
    role_upper = role.upper()
    rc_part = f" · exit `{exit_code}`" if exit_code is not None and exit_code != 0 else ""
    sid_part = f" · sid `{session_id[:12]}`" if session_id else ""
    summary_clean = " ".join(str(error_summary or "未知异常").strip().splitlines())[:300]
    lines = [
        f"⚠️ **{role_upper} 执行异常**（`{task_id}`）",
        f"- **角色 / 执行体**：`{actor_label}`{rc_part}{sid_part}",
        f"- **异常原因**：{summary_clean}",
    ]
    detail_clean = str(detail or "").strip()
    if detail_clean and detail_clean != summary_clean:
        lines.append(f"```\n{detail_clean[:900]}\n```")
    if error_kind == "claude_safeguard_refusal":
        lines.append("- **建议**：核查服务返回的拒答说明；已归档并清空失效会话，本轮不自动重试，下次自然调用将开启新会话。")
    else:
        lines.append("- **建议**：查看对应主机日志或重发指令/使用 `/new` 重置上下文。")
    try:
        return core.send_role_feishu_message(
            chat_id,
            role=role,
            actor_label=actor_label,
            to_role="user",
            task_id=task_id,
            body="\n".join(lines)[:6000],
            tag="ROLE_ERROR",
            color_override="red",
        )
    except Exception as exc:
        print(f"[bridge:{role}] failed to send ROLE_ERROR Feishu alert: {exc}", file=sys.stderr, flush=True)
        return None


def run_codex_turn(
    spec: dict,
    workdir: Path,
    prompt: str,
    session_id: str,
    *,
    interrupt_event: threading.Event | None = None,
) -> tuple[str, str, dict]:
    health = ModelHealth()
    with tempfile.NamedTemporaryFile(prefix="a2a-codex-last-", suffix=".txt", delete=False) as tf:
        last_msg_file = Path(tf.name)
    try:
        cfg_flags: list[str] = []
        if spec.get("codex_provider"):
            cfg_flags.extend(["-c", f"model_provider={spec['codex_provider']}"])
        if spec.get("codex_model"):
            cfg_flags.extend(["-c", f"model={spec['codex_model']}"])

        if session_id:
            cmd = [
                "codex", "exec", "resume", session_id,
                "--json",
                "--dangerously-bypass-approvals-and-sandbox",
                "--skip-git-repo-check",
                "-o", str(last_msg_file),
                *cfg_flags,
                prompt,
            ]
        else:
            cmd = [
                "codex", "exec",
                "--json",
                "--dangerously-bypass-approvals-and-sandbox",
                "--skip-git-repo-check",
                "-C", str(workdir),
                "-o", str(last_msg_file),
                *cfg_flags,
                prompt,
            ]

        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=core.enriched_env(),
            cwd=str(workdir),
            text=True,
            start_new_session=True,
        )
        state = {"sid": session_id, "tail": [], "error_msgs": []}

        def _drain() -> None:
            assert proc.stdout is not None
            for raw_line in proc.stdout:
                line = raw_line.strip()
                if not line:
                    continue
                state["tail"].append(line)
                state["tail"] = state["tail"][-40:]
                try:
                    evt = json.loads(line)
                except ValueError:
                    continue
                if isinstance(evt, dict):
                    health.observe_event(evt)
                    cand = evt.get("thread_id") or evt.get("session_id") or (evt.get("payload") or {}).get("id")
                    if isinstance(cand, str) and UUID_RE.fullmatch(cand.strip()):
                        state["sid"] = cand.strip()
                        print(f"[bridge] bound codex session_id={state['sid']}", flush=True)
                    ev_t = str(evt.get("type") or "").strip().lower()
                    if ev_t in ("error", "turn.failed"):
                        emsg = (
                            evt.get("message")
                            or ((evt.get("error") or {}).get("message") if isinstance(evt.get("error"), dict) else "")
                            or (evt.get("error") if isinstance(evt.get("error"), str) else "")
                        )
                        if isinstance(emsg, str) and emsg.strip():
                            state["error_msgs"].append(emsg.strip())

        reader = threading.Thread(target=_drain, daemon=True)
        stderr_lines: list[str] = []
        stderr_reader = threading.Thread(target=drain_stderr, args=(proc, stderr_lines), daemon=True)
        reader.start()
        stderr_reader.start()
        interrupted = False
        while proc.poll() is None:
            if (interrupt_event is not None and interrupt_event.is_set()) or STOP_REQUESTED:
                interrupted = True
                _terminate_process_group(proc)
                break
            time.sleep(0.15)
        rc = proc.wait()
        reader.join(timeout=3.0)
        stderr_reader.join(timeout=3.0)
        for line in stderr_lines:
            health.observe_signal(line)
        health_result = health.finish()
        if proc.stderr is not None:
            proc.stderr.close()
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except Exception:
                pass
        discovered_sid = state["sid"]
        if interrupted:
            meta = {
                "interrupted": True, "user_input_committed": False, "last_user_input_step_index": -1,
                "exit_code": rc, "model_health": health_result,
            }
            return discovered_sid, "", meta
        reply = last_msg_file.read_text(encoding="utf-8").strip() if last_msg_file.is_file() else ""
        err_msg = ""
        err_detail = ""
        if rc != 0:
            err_msg = (state["error_msgs"][-1] if state["error_msgs"] else f"codex exited with code {rc}")
            err_detail = "\n".join(stderr_lines[-10:] or state["tail"][-10:])[:1200]
        elif state["error_msgs"] and not reply:
            err_msg = state["error_msgs"][-1]
            err_detail = "\n".join(state["tail"][-10:])[:1200]
        if rc != 0 and not reply:
            reply = f"FEISHU_POST: SEND\n⚠️ Codex turn exited with code {rc}:\n```\n{err_detail}\n```"
        final_reply = reply or "(completed turn with empty text output)"
        meta = {
            "interrupted": False,
            "user_input_committed": True,
            "last_user_input_step_index": -1,
            "exit_code": rc,
            "error": err_msg,
            "error_detail": err_detail,
            "model_health": health_result,
        }
        return discovered_sid, final_reply, meta
    finally:
        if last_msg_file.exists():
            last_msg_file.unlink()


def detect_claude_safeguard_refusal(text: str) -> bool:
    """Recognize provider refusal notices even when the CLI reports success."""
    normalized = " ".join(text.casefold().replace("\u2019", "'").split())
    return any(marker in normalized for marker in (
        "safeguards flagged this session",
        "[frontier_llm]",
        "can't respond to your last message",
        "try rephrasing the request in a new session",
        "anthropic.com/legal/aup",
        "support.claude.com/en/articles/8106465",
    ))


def run_claude_proxy_turn(workdir: Path, prompt: str, session_id: str, model_route: str = "claude-proxy:opus") -> tuple[str, str, dict]:
    if core.current_host_kind() != "mac":
        raise RuntimeError("claude-code is strictly forbidden outside mac")
    claude_proxy = Path.home() / ".local/bin/claude-proxy"
    cmd = [
        str(claude_proxy),
        "-p",
        "--output-format", "json",
        "--dangerously-skip-permissions",
    ]
    if model_route.startswith("claude-proxy:") and model_route.split(":", 1)[1].strip():
        cmd.extend(["--model", model_route.split(":", 1)[1].strip()])
    if session_id:
        cmd.extend(["--resume", session_id])
    cmd.append(prompt)

    health = ModelHealth()
    proc = subprocess.run(
        cmd,
        stdin=subprocess.DEVNULL,
        env=core.enriched_env(),
        cwd=str(workdir),
        text=True,
        capture_output=True,
    )
    out = proc.stdout.strip()
    discovered_sid = session_id
    reply = ""
    is_json_error = False
    try:
        data = json.loads(out)
        if isinstance(data, dict):
            if isinstance(data.get("session_id"), str) and data["session_id"].strip():
                discovered_sid = data["session_id"].strip()
            reply = str(data.get("result") or data.get("text") or "").strip()
            is_json_error = bool(data.get("is_error"))
    except ValueError:
        reply = out
    err_msg = ""
    err_detail = ""
    error_kind = ""
    refusal_text = "\n".join(part for part in (reply, proc.stderr) if part)
    if detect_claude_safeguard_refusal(refusal_text):
        error_kind = "claude_safeguard_refusal"
        err_msg = "Claude safeguard refusal; turn not completed"
        err_detail = refusal_text[:1200]
    elif proc.returncode != 0 or is_json_error:
        err_detail = (proc.stderr or reply or out)[:1200]
        err_msg = (reply if is_json_error and reply else f"claude-proxy exited with code {proc.returncode}")
    for line in proc.stderr.splitlines():
        health.observe_signal(line)
    if is_json_error:
        health.observe_signal(reply)
    if proc.returncode != 0 and not reply:
        reply = f"FEISHU_POST: SEND\n⚠️ claude-proxy exited with code {proc.returncode}:\n```\n{err_detail}\n```"
    final_reply = reply or "(completed turn)"
    return discovered_sid, final_reply, {
        "interrupted": False,
        "user_input_committed": True,
        "last_user_input_step_index": -1,
        "exit_code": proc.returncode,
        "error": err_msg,
        "error_detail": err_detail,
        "error_kind": error_kind,
        "model_health": health.finish(),
    }


def run_agy_cli_turn(
    workdir: Path,
    prompt: str,
    session_id: str,
    model_route: str = "agy-cli",
    *,
    interrupt_event: threading.Event | None = None,
    last_user_input_step_index: int = -1,
) -> tuple[str, str, dict]:
    """Run one `agy -p` turn using `--output-format stream-json` with deterministic `user_input` ACK tracking.

    When `interrupt_event` is supplied, listens for preemption and interrupts via SIGINT on the
    process group, reporting exact `user_input_committed` (True iff `step_type=="user_input"`
    reached `state=="DONE"` with `step_index > last_user_input_step_index`).
    """
    health = ModelHealth()
    cmd = ["agy", "-p", prompt, "--output-format", "stream-json", "--dangerously-skip-permissions"]
    if model_route.startswith("agy-cli:") and model_route.split(":", 1)[1].strip():
        cmd.extend(["--model", model_route.split(":", 1)[1].strip()])
    if session_id:
        cmd.extend(["--resume", session_id])

    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=core.enriched_env(),
        cwd=str(workdir),
        text=True,
        bufsize=1,
        start_new_session=True,
    )
    state: dict = {
        "sid": session_id,
        "reply": "",
        "deltas": [],
        "raw_lines": [],
        "user_input_committed": False,
        "max_user_step_idx": last_user_input_step_index,
        "result_error": "",
    }

    def _drain_stdout() -> None:
        assert proc.stdout is not None
        for raw_line in proc.stdout:
            line = raw_line.strip()
            if not line:
                continue
            state["raw_lines"].append(line)
            state["raw_lines"] = state["raw_lines"][-40:]
            try:
                evt = json.loads(line)
            except ValueError:
                continue
            if not isinstance(evt, dict):
                continue
            health.observe_event(evt)
            cid = (
                evt.get("conversation_id")
                or evt.get("conversationId")
                or evt.get("session_id")
                or (evt.get("step_update") or {}).get("conversation_id")
                or (evt.get("result") or {}).get("conversation_id")
            )
            if isinstance(cid, str) and cid.strip():
                state["sid"] = cid.strip()

            ev_type = str(evt.get("event") or "").strip().lower()
            if ev_type == "step_update":
                su = evt.get("step_update") or {}
                stype = str(su.get("step_type") or "").strip().lower()
                sstate = str(su.get("state") or "").strip().upper()
                if stype == "user_input" and sstate == "DONE":
                    raw_idx = su.get("step_index")
                    idx = int(raw_idx) if isinstance(raw_idx, int) else (state["max_user_step_idx"] + 1)
                    if idx > last_user_input_step_index:
                        state["user_input_committed"] = True
                        state["max_user_step_idx"] = max(state["max_user_step_idx"], idx)
                elif stype == "agent_response" and isinstance(su.get("text_delta"), str):
                    state["deltas"].append(su["text_delta"])
            elif ev_type == "result":
                res = evt.get("result") or {}
                txt = str(res.get("response") or res.get("result") or res.get("text") or "").strip()
                if txt:
                    state["reply"] = txt
                if res.get("error"):
                    state["result_error"] = str(res["error"]).strip()
            elif not ev_type:
                # Backward-compatible single-JSON fallback if agy ever emits non-stream JSON
                txt = str(evt.get("response") or evt.get("result") or evt.get("text") or "").strip()
                if txt:
                    state["reply"] = txt

    reader = threading.Thread(target=_drain_stdout, daemon=True)
    stderr_lines: list[str] = []
    stderr_reader = threading.Thread(target=drain_stderr, args=(proc, stderr_lines), daemon=True)
    reader.start()
    stderr_reader.start()

    interrupted = False
    while proc.poll() is None:
        if (interrupt_event is not None and interrupt_event.is_set()) or STOP_REQUESTED:
            interrupted = True
            _terminate_process_group(proc)
            break
        time.sleep(0.15)

    rc = proc.wait()
    reader.join(timeout=3.0)
    stderr_reader.join(timeout=3.0)
    stderr_txt = "\n".join(stderr_lines).strip()
    for line in stderr_lines:
        health.observe_signal(line)
    health_result = health.finish()
    if proc.stderr is not None:
        proc.stderr.close()
    if proc.stdout is not None:
        try:
            proc.stdout.close()
        except Exception:
            pass

    discovered_sid = state["sid"]
    meta = {
        "interrupted": interrupted,
        "user_input_committed": bool(state["user_input_committed"]),
        "last_user_input_step_index": int(state["max_user_step_idx"]),
        "exit_code": rc,
        "model_health": health_result,
    }
    if interrupted:
        return discovered_sid, "", meta

    reply = state["reply"] or "".join(state["deltas"]).strip()
    if not reply and state["raw_lines"]:
        # Only fall back to raw lines if stdout wasn't valid JSON events
        try:
            json.loads(state["raw_lines"][-1])
        except ValueError:
            reply = "\n".join(state["raw_lines"]).strip()
    err_msg = ""
    err_detail = ""
    if rc != 0 or state["result_error"]:
        err_detail = (state["result_error"] or stderr_txt or "\n".join(state["raw_lines"][-5:]))[:1200]
        err_msg = state["result_error"] or f"agy exited with code {rc}"
    if rc != 0 and not reply:
        reply = f"FEISHU_POST: SEND\n⚠️ agy exited with code {rc}:\n```\n{err_detail}\n```"
    meta["exit_code"] = rc
    meta["error"] = err_msg
    meta["error_detail"] = err_detail
    final_reply = reply or "(completed turn)"
    return discovered_sid, final_reply, meta


def write_local_worker_signal(task_dir: Path, summary: str, session_id: str) -> int:
    return write_local_role_signal(task_dir, "worker", summary, session_id)


def write_local_role_signal(task_dir: Path, role: str, summary: str, session_id: str) -> int:
    sig_path = core.local_role_signal_path(task_dir, role)
    seq = 1
    if sig_path.is_file():
        try:
            seq = int(json.loads(sig_path.read_text(encoding="utf-8")).get("seq", 0)) + 1
        except (OSError, ValueError):
            seq = 1
    payload = {
        "seq": seq,
        "ts": core.now_iso(),
        "role": role,
        "session_id": session_id,
        "summary": summary[:2000],
    }
    if role == "worker":
        payload["worker_session_id"] = session_id
    core.atomic_write_json(sig_path, payload)
    return seq


def write_remote_worker_signal(remote_host: str, slug: str, summary: str, session_id: str) -> int:
    """Push worker-signal.json over SSH to a remote Coordinator host so cross-host Worker stays silent in Feishu."""
    payload = json.dumps({
        "ts": core.now_iso(),
        "worker_session_id": session_id,
        "summary": summary[:1200],
    }, ensure_ascii=False)
    py = (
        "import json, pathlib, sys; "
        f"d = pathlib.Path.home() / {core.REPO_REL_TASKS!r} / {slug!r}; "
        "d.mkdir(parents=True, exist_ok=True); "
        "p = d / 'worker-signal.json'; "
        "seq = 1\n"
        "try:\n"
        "    if p.is_file(): seq = int(json.loads(p.read_text()).get('seq', 0)) + 1\n"
        "except Exception: seq = 1\n"
        "data = json.loads(sys.stdin.read()); data['seq'] = seq; "
        "tmp = d / '.worker-signal.json.tmp'; tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2)); "
        "tmp.replace(p); print(seq)"
    )
    proc = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", remote_host, f"python3 -c {shlex.quote(py)}"],
        input=payload,
        text=True,
        capture_output=True,
        timeout=15,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or f"ssh {remote_host} exited {proc.returncode}")
    return int((proc.stdout or "1").strip().splitlines()[-1])


def buffer_auditor_notes_for_coordinator(task_dir: Path, batch: list[dict]) -> tuple[list[dict], int]:
    """Buffer incoming Auditor opinion cards instead of immediately waking Coordinator.
    Returns (non_auditor_trigger_batch, buffered_count). Buffered notes are drained into
    Coordinator's next natural turn (human msg, worker signal, or scheduled patrol)."""
    buf_path = task_dir / "pending-auditor-notes.json"
    auditor_items = [m for m in batch if m.get("from_role") == "auditor"]
    trigger_items = [m for m in batch if m.get("from_role") != "auditor"]
    if auditor_items:
        existing: list[dict] = []
        if buf_path.is_file():
            try:
                existing = json.loads(buf_path.read_text(encoding="utf-8"))
                if not isinstance(existing, list):
                    existing = []
            except (OSError, ValueError):
                existing = []
        existing.extend(auditor_items)
        core.atomic_write_json(buf_path, existing[-20:])
    return trigger_items, len(auditor_items)


def drain_buffered_auditor_notes(task_dir: Path) -> list[dict]:
    """Drain and clear buffered Auditor opinion cards when Coordinator begins its next turn."""
    buf_path = task_dir / "pending-auditor-notes.json"
    if not buf_path.is_file():
        return []
    try:
        items = json.loads(buf_path.read_text(encoding="utf-8"))
        buf_path.unlink(missing_ok=True)
        return items if isinstance(items, list) else []
    except (OSError, ValueError):
        return []


def poll_local_worker_signal(task_dir: Path, last_seq: int) -> tuple[int, dict | None]:
    sig_path = task_dir / "worker-signal.json"
    if not sig_path.is_file():
        return last_seq, None
    try:
        data = json.loads(sig_path.read_text(encoding="utf-8"))
        seq = int(data.get("seq", 0))
    except (OSError, ValueError):
        return last_seq, None
    if seq > last_seq:
        return seq, {
            "message_id": f"local_worker_sig_{seq}",
            "create_time": data.get("ts", ""),
            "source": "local_worker_signal",
            "from_role": "worker",
            "to_role": "coordinator",
            "tag": "WORKER_DONE_LOCAL",
            "body": (
                "[同机 Worker 已静默完成本轮执行（未刷飞书群），请亲读 state.md 与真实产物并由你统一发蓝卡同步精炼进展]\n\n"
                + str(data.get("summary") or "")
            ),
        }
    return last_seq, None


def build_help_card_body(manifest: dict) -> str:
    is_persistent = bool(manifest.get("persistent") or manifest.get("kind") == "concierge")
    stop_row = (
        "| `/new` | 归档当前上下文、开新会话（不断进程） |\n"
        "| `/pause` / `/resume` | 暂停 / 恢复巡检（常驻群禁群内 `/stop` 防误关） |"
        if is_persistent
        else (
            "| `/new` | 归档当前上下文、开新会话（不断进程） |\n"
            "| `/pause` / `/resume` | 暂停 / 恢复自动巡检 |\n"
            "| `/stop` / `/close` | 归档并结束当前任务 |"
        )
    )
    return (
        f"**指令速查**（`{manifest['task_id']}` · 零大模型直出）\n\n"
        "| 命令 | 作用 |\n"
        "| --- | --- |\n"
        "| 直接发文字 / 🎤 语音 | 发给 Coordinator（连发可实时打断前轮） |\n"
        "| `/worker` / `/worker-<名>` | 直接发给对应 Worker |\n"
        "| `/auditor <内容>` | 直接发给 Auditor 复核 |\n"
        "| `/all <内容>` | 广播给所有活跃角色 |\n"
        "| `/status` | 秒回状态与各角色会话 |\n"
        f"{stop_row}"
    )


LIFECYCLE_TAG_TO_STATUS = {
    "PAUSED": "paused",
    "DONE_PAUSED": "paused",
    "NEED_INPUT": "paused",
    "RESUMED": "active",
    "CLOSING": "closed",
}


def apply_lifecycle_sync_from_batch(task: dict, role: str, batch: list[dict]) -> tuple[str, list[dict]]:
    """Sync local manifest status from Coordinator's lifecycle broadcast cards
    (`PAUSED` / `DONE_PAUSED` / `NEED_INPUT` / `RESUMED` / `CLOSING`), plus implicit
    wake-to-active when Coordinator dispatches fresh work to `@worker`.
    While `paused`, direct human messages (`/worker ...` or `/auditor ...`) still pass through."""
    status = task["status"]
    remaining: list[dict] = []
    changed = False
    for m in batch:
        tag_u = (m.get("tag") or "").strip().upper()
        if m.get("from_role") == "coordinator" and tag_u in LIFECYCLE_TAG_TO_STATUS:
            new_st = LIFECYCLE_TAG_TO_STATUS[tag_u]
            reason = {"NEED_INPUT": "need_input", "DONE_PAUSED": "done"}.get(tag_u, "")
            if new_st != status or task["_manifest"].get("pause_reason", "") != reason:
                status = new_st
                task["_manifest"]["status"] = status
                task["_manifest"]["pause_reason"] = reason
                task["status"] = status
                changed = True
                print(f"[bridge:{role}] synced status={status} from coordinator {tag_u} card.", flush=True)
            # If Coordinator resumed via a direct `@worker` dispatch card (tag=RESUMED, to_role=worker),
            # Worker still executes the dispatch body; pure broadcast (`to_role=all`) and Auditor sync consume silently.
            if not (core.is_worker_role(role) and tag_u == "RESUMED" and m.get("to_role") == role):
                continue
        if status == "paused" and m.get("from_role") == "coordinator" and core.is_worker_role(m.get("to_role", "")):
            status = "active"
            task["_manifest"]["status"] = "active"
            task["_manifest"]["pause_reason"] = ""
            task["status"] = "active"
            changed = True
            print(f"[bridge:{role}] auto-resumed status=active on coordinator->worker dispatch.", flush=True)
        remaining.append(m)
    if changed:
        core.save_manifest(task)
        core.request_status_card_update(Path(task["paths"]["dir"]))
    if status == "closed":
        return status, []
    if status == "paused":
        human_only = [m for m in remaining if m.get("source") == "human" and not m.get("control_cmd")]
        return status, human_only
    return status, remaining


def clear_ack_reactions(items: list[dict]) -> int:
    """Remove any temporary bot ACK reactions (`OnIt`) attached to handled human messages."""
    cleared = 0
    seen_pairs: set[tuple[str, str]] = set()
    for m in items:
        if not isinstance(m, dict):
            continue
        mid = str(m.get("message_id") or "").strip()
        rid = str(m.get("_ack_reaction_id") or "").strip()
        if not mid or not rid or (mid, rid) in seen_pairs:
            continue
        seen_pairs.add((mid, rid))
        try:
            if core.delete_message_reaction(mid, rid):
                cleared += 1
        except Exception:
            pass
        m["_ack_reaction_id"] = ""
    return cleared


def handle_fast_control_command(
    task_dir: Path,
    root: Path,
    manifest: dict,
    spec: dict,
    cmd_name: str,
    *,
    interrupt_ctrl: CoordinatorInterruptController | None = None,
) -> bool:
    """Execute deterministic Coordinator slash commands without invoking any LLM."""
    script_path = core.SKILL_DIR / "scripts/a2a.py"
    actor = f"{spec['agent']}({spec.get('model_route', '')})@{spec.get('host', core.current_host_kind())}"
    chat_id = (manifest.get("feishu") or {}).get("chat_id", "")

    if cmd_name == "help":
        if chat_id:
            core.send_role_feishu_message(
                chat_id,
                role="coordinator",
                actor_label=actor,
                to_role="user",
                task_id=manifest["task_id"],
                body=build_help_card_body(manifest),
                tag="HELP",
            )
        return True

    if cmd_name == "new":
        old_sid = ""
        with core.registry_lock(root):
            t_cur = core.find_task(root, task_dir.name)
            c_spec = t_cur["_manifest"]["roles"]["coordinator"]
            old_sid = str(c_spec.get("cli_session_id") or "").strip()
            if old_sid:
                prev_list = list(c_spec.get("previous_session_ids") or [])
                if old_sid not in prev_list:
                    prev_list.append(old_sid)
                c_spec["previous_session_ids"] = prev_list[-20:]
                c_spec["cli_session_id"] = ""
                core.save_manifest(t_cur)
        if interrupt_ctrl is not None:
            interrupt_ctrl.reset_step_tracker()
        if chat_id:
            archived_note = f"（旧会话 `{old_sid}` 已归档）" if old_sid else "（当前尚无旧会话）"
            core.send_role_feishu_message(
                chat_id,
                role="coordinator",
                actor_label=actor,
                to_role="user",
                task_id=manifest["task_id"],
                body=f"已开启全新上下文{archived_note}，下条文字或语音消息将从干净会话启动，本群与监听进程保持在线。",
                tag="NEW_SESSION",
            )
        return True

    if cmd_name == "status":
        core.request_status_card_update(task_dir)
        roles = manifest.get("roles") or {}
        st_label = str(manifest.get("status") or "")
        if st_label == "paused" and manifest.get("pause_reason"):
            st_label = f"paused ({manifest['pause_reason']})"
        drv = manifest.get("bus_driver", "legacy")
        status_lines = [
            f"**实时状态**（`{manifest['task_id']}` · `{st_label}` · `driver={drv}`）\n"
        ]
        for rn, rs in roles.items():
            if not isinstance(rs, dict) or not rs.get("enabled"):
                continue
            sid = rs.get("cli_session_id") or "(尚未绑定)"
            status_lines.append(
                f"- **{rn}**：`{rs.get('agent')}({rs.get('model_route', '')})@{rs.get('host')}` · `session={sid}`"
            )
        state_path = task_dir / "state.md"
        if core.list_active_workers(manifest) and state_path.is_file():
            state_excerpt = state_path.read_text(encoding="utf-8").strip()[:1200]
            if state_excerpt:
                status_lines.append(f"\n**`state.md` 摘要**\n{state_excerpt}")
        if chat_id:
            core.send_role_feishu_message(
                chat_id,
                role="coordinator",
                actor_label=actor,
                to_role="user",
                task_id=manifest["task_id"],
                body="\n".join(status_lines),
                tag="STATUS",
            )
        return True

    if cmd_name == "pause":
        subprocess.run([sys.executable, str(script_path), "--root", str(root), "pause", manifest["task_id"]], check=False)
        if chat_id:
            core.send_role_feishu_message(
                chat_id,
                role="coordinator",
                actor_label=actor,
                to_role="all",
                task_id=manifest["task_id"],
                body=f"已暂停 `{manifest['task_id']}` 自动巡检（群内随时发消息或 `/resume` 即可恢复，原会话完整保留）。",
                tag="PAUSED",
            )
        return True

    if cmd_name == "resume":
        subprocess.run([sys.executable, str(script_path), "--root", str(root), "resume", manifest["task_id"]], check=False)
        if chat_id:
            core.send_role_feishu_message(
                chat_id,
                role="coordinator",
                actor_label=actor,
                to_role="all",
                task_id=manifest["task_id"],
                body=f"已恢复 `{manifest['task_id']}`（切回 `active`，按原会话继续）。",
                tag="RESUMED",
            )
        return True

    if cmd_name in ("stop", "close"):
        if manifest.get("persistent") or manifest.get("kind") == "concierge":
            if chat_id:
                core.send_role_feishu_message(
                    chat_id,
                    role="coordinator",
                    actor_label=actor,
                    to_role="user",
                    task_id=manifest["task_id"],
                    body=(
                        f"本群为**长期常驻群**（`{manifest['task_id']}`），闲置零消耗，已禁用群内 `/{cmd_name}` 防止误关失联。\n"
                        "- 换干净上下文：直接发 `/new`\n"
                        "- 若确需彻底归档销毁：请在终端执行 `a2a_botmux.py close "
                        f"{manifest['task_id']}`"
                    ),
                    tag="PERSISTENT",
                )
            return True
        if chat_id:
            core.send_role_feishu_message(
                chat_id,
                role="coordinator",
                actor_label=actor,
                to_role="all",
                task_id=manifest["task_id"],
                body=f"已收到 `/{cmd_name}` 终止指令：正在导出飞书群全量记录、合并归档至 `BOE-CN` 并结项。",
                tag="CLOSING",
            )
        subprocess.run(
            [sys.executable, str(script_path), "--root", str(root), "close", manifest["task_id"], "--merge-to-devbox", "--kill-tmux"],
            check=False,
        )
        return True

    return False


def execute_role_turn(
    task_dir: Path,
    role: str,
    incoming_batch: list[dict],
    *,
    is_patrol: bool = False,
    patrol_minutes: float = 15.0,
    reset_session: bool = False,
    interrupt_ctrl: CoordinatorInterruptController | None = None,
    prior_unreplied_human_msgs: list[dict] | None = None,
) -> dict | None:
    prior_unreplied = list(prior_unreplied_human_msgs or [])
    has_human_msg = any(m.get("source") == "human" for m in incoming_batch) or bool(prior_unreplied)
    should_reset = bool(reset_session or any(m.get("reset_session") for m in incoming_batch))

    root = task_dir.parent
    with core.registry_lock(root):
        task = core.find_task(root, task_dir.name)
        manifest = task["_manifest"]
        cur_status = manifest.get("status")
        if cur_status == "closed":
            return None
        if cur_status == "paused" and not has_human_msg:
            return None
        spec = manifest["roles"][role]
        session_id = spec.get("cli_session_id", "")
        prev_sid = session_id
        if should_reset and session_id:
            prev_list = list(spec.get("previous_session_ids") or [])
            if session_id not in prev_list:
                prev_list.append(session_id)
            spec["previous_session_ids"] = prev_list[-20:]
            spec["cli_session_id"] = ""
            core.save_manifest(task)
            session_id = ""
            if interrupt_ctrl is not None:
                interrupt_ctrl.reset_step_tracker()
        repos = manifest.get("repos") or []
        local_bus = core.is_local_mode(manifest)

    workdir = task_dir
    if repos:
        cand = Path(repos[0]).expanduser()
        if cand.is_dir():
            workdir = cand.resolve()

    is_observe_only = bool(incoming_batch) and all(m.get("source") == "agent_observe" for m in incoming_batch)
    is_auditor_notes_only = bool(incoming_batch) and all(m.get("from_role") == "auditor" for m in incoming_batch)
    is_patrol_only = (is_patrol and (not incoming_batch or is_auditor_notes_only)) or is_observe_only

    # Fast-path deterministic control commands from human (/help, /status, /new, /pause, /stop, /close)
    if not local_bus and role == "coordinator" and has_human_msg:
        ctrl_cmds = [m.get("control_cmd") for m in incoming_batch if m.get("control_cmd")]
        if ctrl_cmds and handle_fast_control_command(
            task_dir, root, manifest, spec, ctrl_cmds[-1], interrupt_ctrl=interrupt_ctrl
        ):
            return None

    # Fast-path deterministic voice ASR error reply when the entire batch failed transcription
    # (skip short-circuit if prior unreplied human messages are still waiting for a reply)
    if (
        not local_bus
        and role == "coordinator"
        and incoming_batch
        and not prior_unreplied
        and all(m.get("tag") == "USER_VOICE_ERR" for m in incoming_batch)
    ):
        chat_id_err = (manifest.get("feishu") or {}).get("chat_id", "")
        err_lines = "\n".join(f"- {m.get('body', '语音识别失败')}" for m in incoming_batch)
        if chat_id_err:
            actor_err = f"{spec['agent']}({spec.get('model_route', '')})@{spec.get('host', core.current_host_kind())}"
            core.send_role_feishu_message(
                chat_id_err,
                role="coordinator",
                actor_label=actor_err,
                to_role="user",
                task_id=manifest["task_id"],
                body=f"⚠️ 收到语音消息，但飞书语音转文字失败，请重发语音或改发文字：\n{err_lines}",
                tag="VOICE_ERR",
            )
        clear_ack_reactions(incoming_batch)
        return None

    def _fmt_item(m: dict) -> str:
        if role == "coordinator" and m.get("from_role") == "auditor":
            return (
                "[Auditor 旁路参考意见（仅作参考，严禁无脑照单采纳或原样转述给 Worker："
                "先亲查代码/日志实测甄别，仅属实且确有价值的才自主消化进决策，不属实/已过时/不值得的直接丢弃，绝不回复或争辩 Auditor）]\n"
                + str(m.get("body") or "")
            )
        if m.get("via") == "feishu_voice":
            vm = m.get("voice_meta") or {}
            dur = vm.get("duration_label") or ""
            dur_part = f" {dur}" if dur else ""
            sender_lbl = f"HUMAN (🎤 语音{dur_part} · 飞书 ASR)"
        elif m.get("via") == "sideband":
            sender_lbl = "HUMAN (Agent 旁路)"
        else:
            sender_lbl = m["from_role"].upper()
        return f"[来自 {sender_lbl} | tag={m.get('tag') or '-'}]\n{m['body']}"

    if incoming_batch and is_patrol and is_auditor_notes_only:
        body_block = build_patrol_prompt(role, patrol_minutes) + "\n\n---\n\n" + "\n\n---\n\n".join(
            _fmt_item(m) for m in incoming_batch
        )
    elif incoming_batch:
        body_block = "\n\n---\n\n".join(_fmt_item(m) for m in incoming_batch)
    else:
        body_block = build_patrol_prompt(role, patrol_minutes)

    preempt_hint = (
        "⑥ **上一轮处理用户前一条消息时被本条新消息打断、尚未发出飞书回复**："
        "请结合会话中上一条已收到的用户消息与本条新消息，在本次唯一一张回复卡中一并完整回应；"
        if (role == "coordinator" and prior_unreplied)
        else ""
    )

    if not session_id:
        prompt = build_kickoff_preamble(manifest, role, task_dir) + "\n\n=== 本轮触发输入 ===\n" + body_block
    else:
        if local_bus:
            header = (
                "收到定时主动巡检唤醒（local 文件总线模式，继续沿用本会话上下文）："
                if is_patrol_only
                else "收到来自 Coordinator / 用户的新指令（local 文件总线模式，沿用当前会话上下文继续推进）："
            )
        elif role == "coordinator" and not is_patrol_only and not core.list_active_workers(manifest):
            header = (
                "收到飞书群新消息，请在当前总控台上下文中直接处理"
                "（硬约束：① 飞书卡片保持一屏精炼可读，表格 ≤ 4 列且单 cell ≤ 15–20 字；"
                "② 可直接查代码、答问题、改简单文件/脚本，也可用 `a2a_botmux.py list/inspect/say` 查或联动其他活跃 A2A 任务；"
                "③ 本群热挂载 Worker（`attach-role`）无需二次确认，可直接挂载派活；仅新建独立 A2A 飞书任务群（`summon`）须先发极简确认单获批后再建；"
                "④ 仅当全部交付与合入已彻底完成，仅剩用户验收归档才写 `TASK_STATE: DONE_PAUSED`；"
                "待用户确认合入/推送/重启/方向或补充信息必须写 `TASK_STATE: NEED_INPUT`，绝不可写 DONE_PAUSED；"
                f"{preempt_hint}）："
            )
        elif role == "coordinator" and not is_patrol_only:
            human_hint = (
                "⑤ **本轮包含用户直接消息**：无论是否同时用 `NEXT_TARGET: @worker` 派发指令，"
                "卡片首段必须先清晰直接回应用户刚才的问题/指示，再列给 Worker 的执行项；"
                if has_human_msg
                else ""
            )
            header = (
                "收到飞书任务群新消息，请在当前任务上下文中继续处理"
                "（硬约束：① 一轮最多发 1 张清晰分点卡片，`append-decision` 禁加 `--post-feishu`；"
                "② 每张对外汇报卡片**绝不可丢掉模型可用性/错误率**，固定保留 1 行极简格式："
                "读取本任务 `model-health.jsonl`，报显式错误率（排除 interrupted）+ fair-share/排队/重连 + 慢步峰值及 >45s 步数（Claude 整轮兜底），Worker/Solver/Judge 无数据写 N/A，严禁只凭 exit=0 报全健康或堆无关任务日志；"
                "③ **控制卡片篇幅（用户不会点展开）**：表格 ≤ 4 列且单 cell ≤ 15–20 字，长说明/拍板项改用简短分点列表，详情落盘 `.md` 附短链接；"
                "④ 仅当全部交付与合入已彻底完成，仅剩用户验收归档，才写 `TASK_STATE: DONE_PAUSED` 自动暂停并标记 [SOLVED]；"
                "凡仍待用户确认合入/推送/重启/方向或补充信息，必须写 `TASK_STATE: NEED_INPUT`，绝不可写 DONE_PAUSED（紫卡，不标 [SOLVED]）；"
                f"{human_hint}{preempt_hint}）："
            )
        else:
            header = "收到定时主动巡检唤醒：" if is_patrol_only else "收到飞书任务群新消息，请在当前任务上下文中继续处理："
        artifact_rule = "" if local_bus else ARTIFACT_DELIVERY_RULE
        prompt = f"{header}\n\n{artifact_rule}\n{body_block}"

    agent = spec["agent"]
    trig = "PATROL" if is_patrol_only else f"MSG({len(incoming_batch)})"
    print(f"[bridge:{role}] starting turn ({trig}, agent={agent}, resume={session_id or 'NEW'})", flush=True)

    resumed_flag = bool(session_id)
    int_evt = interrupt_ctrl.interrupt_event if (interrupt_ctrl is not None and role == "coordinator") else None
    last_step_idx = interrupt_ctrl.last_user_input_step_index if (interrupt_ctrl is not None and role == "coordinator") else -1
    if interrupt_ctrl is not None and role == "coordinator":
        interrupt_ctrl.begin_turn(
            [str(m.get("message_id") or "") for m in incoming_batch if m.get("message_id")],
            human_turn=has_human_msg,
        )

    actor_label = f"{agent}({spec.get('model_route', '')})@{spec.get('host', core.current_host_kind())}"
    exec_exc: Exception | None = None
    raw_res: tuple | None = None
    turn_started_at = time.monotonic()
    try:
        if agent == "codex":
            if int_evt is not None:
                raw_res = run_codex_turn(spec, workdir, prompt, session_id, interrupt_event=int_evt)
            else:
                raw_res = run_codex_turn(spec, workdir, prompt, session_id)
        elif agent == "claude-code":
            raw_res = run_claude_proxy_turn(workdir, prompt, session_id, spec.get("model_route", "claude-proxy:opus"))
        elif agent == "antigravity" and (spec.get("model_route") == "agy-cli" or str(spec.get("model_route") or "").startswith("agy-cli:")):
            if int_evt is not None:
                raw_res = run_agy_cli_turn(
                    workdir,
                    prompt,
                    session_id,
                    str(spec.get("model_route") or "agy-cli"),
                    interrupt_event=int_evt,
                    last_user_input_step_index=last_step_idx,
                )
            else:
                raw_res = run_agy_cli_turn(workdir, prompt, session_id, str(spec.get("model_route") or "agy-cli"))
        else:
            print(f"[bridge:{role}] agent={agent} uses interactive GUI; skipping headless exec", flush=True)
            return None
    except Exception as exc:
        exec_exc = exc
        print(f"[bridge:{role}] runner exception: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
    finally:
        if interrupt_ctrl is not None and role == "coordinator":
            interrupt_ctrl.end_turn()

    if exec_exc is not None:
        new_sid = session_id
        reply = ""
        turn_meta = {
            "interrupted": False,
            "user_input_committed": False,
            "last_user_input_step_index": last_step_idx,
            "exit_code": None,
            "error": f"{type(exec_exc).__name__}: {exec_exc}",
            "error_detail": str(exec_exc),
        }
    else:
        assert raw_res is not None
        new_sid, reply, turn_meta = _unpack_turn_result(raw_res)

    append_model_health(task_dir, manifest, role, spec, turn_meta, turn_started_at)
    interrupted = bool(turn_meta.get("interrupted", False))
    user_input_committed = bool(turn_meta.get("user_input_committed", not interrupted))
    new_step_idx = int(turn_meta.get("last_user_input_step_index", -1))
    if interrupt_ctrl is not None and role == "coordinator" and new_step_idx >= 0:
        interrupt_ctrl.sync_step_tracker(new_sid or session_id, new_step_idx)

    with core.registry_lock(root):
        task = core.find_task(root, task_dir.name)
        saved_spec = task["_manifest"]["roles"][role]
        if turn_meta.get("error_kind") == "claude_safeguard_refusal":
            for key in ("previous_session_ids", "flagged_session_ids"):
                history = list(saved_spec.get(key) or [])
                for refused_sid in dict.fromkeys((session_id, new_sid)):
                    if refused_sid:
                        history = [old_sid for old_sid in history if old_sid != refused_sid]
                        history.append(refused_sid)
                saved_spec[key] = history[-20:]
            saved_spec["cli_session_id"] = ""
            core.save_manifest(task)
            if interrupt_ctrl is not None:
                interrupt_ctrl.reset_step_tracker()
        elif new_sid and new_sid != saved_spec.get("cli_session_id"):
            saved_spec["cli_session_id"] = new_sid
            core.save_manifest(task)
        chat_id = (task["_manifest"].get("feishu") or {}).get("chat_id", "")

    if interrupted:
        print(
            f"[bridge:{role}] turn interrupted by newer human message "
            f"(committed={user_input_committed}, sid={new_sid or session_id or '-'}, step_idx={new_step_idx}); "
            "suppressing partial Feishu reply.",
            flush=True,
        )
        return {
            "ok": False,
            "interrupted": True,
            "user_input_committed": user_input_committed and bool(new_sid or session_id),
            "last_user_input_step_index": new_step_idx,
            "task_id": manifest["task_id"],
            "role": role,
            "host": spec.get("host", core.current_host_kind()),
            "agent": agent,
            "session_id": new_sid or session_id,
            "previous_session_id": prev_sid if should_reset else "",
            "resumed": resumed_flag,
            "task_state": "",
            "reply": "",
        }

    turn_error = str(turn_meta.get("error") or "").strip()
    if turn_error:
        err_detail = str(turn_meta.get("error_detail") or "").strip()
        error_kind = str(turn_meta.get("error_kind") or "")
        exit_code = turn_meta.get("exit_code")
        if not local_bus and chat_id:
            send_role_error_alert(
                chat_id,
                role=role,
                actor_label=actor_label,
                task_id=manifest["task_id"],
                error_summary=turn_error,
                detail=err_detail,
                session_id=new_sid or session_id,
                exit_code=exit_code if isinstance(exit_code, int) else None,
                error_kind=error_kind,
            )
        if role == "coordinator":
            clear_ack_reactions([*prior_unreplied, *incoming_batch])
        err_signal_summary = f"[{role.upper()} ERROR] {turn_error}"
        if err_detail and err_detail != turn_error:
            err_signal_summary += f"\n{err_detail[:600]}"
        sig_seq = None
        if local_bus or core.is_worker_role(role):
            sig_seq = write_local_role_signal(task_dir, role, err_signal_summary, new_sid or session_id)
            if core.is_worker_role(role):
                coord_host = ((manifest.get("roles") or {}).get("coordinator") or {}).get("host", "")
                worker_host = spec.get("host", core.current_host_kind())
                if coord_host and worker_host == "mac" and coord_host != "mac":
                    try:
                        slug = manifest.get("initial_slug") or task_dir.name
                        write_remote_worker_signal(coord_host, slug, err_signal_summary, new_sid or session_id)
                    except Exception as exc:
                        print(f"[bridge:{role}] remote error signal push failed ({exc}).", flush=True)
        err_res = {
            "ok": False,
            "interrupted": False,
            "user_input_committed": user_input_committed,
            "last_user_input_step_index": new_step_idx,
            "task_id": manifest["task_id"],
            "role": role,
            "host": spec.get("host", core.current_host_kind()),
            "agent": agent,
            "session_id": new_sid or session_id,
            "previous_session_id": prev_sid if should_reset else "",
            "resumed": resumed_flag,
            "task_state": "",
            "reply_to": "user",
            "should_post": True,
            "error": turn_error,
            "error_kind": error_kind,
            "exit_code": exit_code,
            "reply": err_signal_summary,
        }
        if sig_seq is not None:
            err_res["signal_seq"] = sig_seq
        return err_res

    should_post, reply_to, cleaned_reply = parse_bridge_directives(
        reply, role=role, is_patrol_only=is_patrol_only, has_human_msg=has_human_msg
    )
    task_state, cleaned_reply = extract_task_state_directive(cleaned_reply)
    if role == "coordinator" and task_state in ("NEED_INPUT", "DONE_PAUSED"):
        should_post = True

    turn_result = {
        "ok": True,
        "interrupted": False,
        "user_input_committed": True,
        "last_user_input_step_index": new_step_idx,
        "task_id": manifest["task_id"],
        "role": role,
        "host": spec.get("host", core.current_host_kind()),
        "agent": agent,
        "session_id": new_sid or session_id,
        "previous_session_id": prev_sid if should_reset else "",
        "resumed": resumed_flag,
        "task_state": task_state,
        "reply_to": reply_to,
        "should_post": should_post,
        "reply": cleaned_reply,
    }

    if local_bus or not chat_id:
        seq = write_local_role_signal(task_dir, role, cleaned_reply or "(empty reply)", new_sid or session_id)
        turn_result["signal_seq"] = seq
        if role == "worker":
            coord_host = ((manifest.get("roles") or {}).get("coordinator") or {}).get("host", "")
            worker_host = spec.get("host", core.current_host_kind())
            if coord_host and worker_host == "mac" and coord_host != "mac":
                try:
                    slug = manifest.get("initial_slug") or task_dir.name
                    write_remote_worker_signal(coord_host, slug, cleaned_reply, new_sid or session_id)
                except Exception as exc:
                    print(f"[bridge:worker] remote signal push failed ({exc}).", flush=True)
        print(f"[bridge:{role}] local mode turn complete (seq={seq}, sid={new_sid or session_id or '-'}).", flush=True)
        return turn_result

    if not should_post:
        print(f"[bridge:{role}] patrol judged no incremental risk/completion (FEISHU_POST: SKIP); staying silent.", flush=True)
        return turn_result

    if chat_id and cleaned_reply:
        # Silence noisy worker logs in Feishu group:
        # - Direct `/worker` human chat ALWAYS gets a green card reply.
        # - Same-host worker->coordinator handoff writes local `worker-signal.json` (0 Feishu spam).
        # - Cross-host mac worker->BOE-CN coordinator handoff pushes `worker-signal.json` over SSH (0 Feishu spam).
        if core.is_worker_role(role) and not has_human_msg:
            coord_host = ((manifest.get("roles") or {}).get("coordinator") or {}).get("host", "")
            worker_host = spec.get("host", core.current_host_kind())
            if coord_host and coord_host == worker_host:
                seq = write_local_role_signal(task_dir, role, cleaned_reply, new_sid or session_id)
                turn_result["signal_seq"] = seq
                print(f"[bridge:{role}] wrote local {role} signal seq={seq} for same-host coordinator (silent in Feishu).", flush=True)
                return turn_result
            if coord_host and worker_host == "mac" and coord_host != "mac":
                try:
                    slug = manifest.get("initial_slug") or task_dir.name
                    seq = write_remote_worker_signal(coord_host, slug, cleaned_reply, new_sid or session_id)
                    print(f"[bridge:worker] pushed remote worker-signal.json seq={seq} to {coord_host} (silent in Feishu).", flush=True)
                    return turn_result
                except Exception as exc:
                    print(f"[bridge:worker] remote signal push failed ({exc}); staying silent in Feishu.", flush=True)
                    return turn_result
            print("[bridge:worker] autonomous turn finished; staying silent in Feishu (progress reported by Coordinator).", flush=True)
            return turn_result

        tag = "PATROL_ALERT" if is_patrol_only else ("USER_REPLY+DISPATCH" if (role == "coordinator" and has_human_msg and reply_to == "worker") else "TURN_REPLY")
        color_override = ""
        if role == "coordinator":
            if task_state == "NEED_INPUT":
                with core.registry_lock(root):
                    t_st = core.find_task(root, task_dir.name)
                    t_st["_manifest"]["status"] = "paused"
                    t_st["_manifest"]["pause_reason"] = "need_input"
                    core.save_manifest(t_st)
                tag = "NEED_INPUT"
                reply_to = "all"
                color_override = "purple"
                core.request_status_card_update(task_dir)
                print("[bridge:coordinator] TASK_STATE=NEED_INPUT -> paused all roles & sending purple card.", flush=True)
            elif task_state == "DONE_PAUSED":
                with core.registry_lock(root):
                    t_st = core.find_task(root, task_dir.name)
                    t_st["_manifest"]["status"] = "paused"
                    t_st["_manifest"]["pause_reason"] = "done"
                    core.save_manifest(t_st)
                tag = "DONE_PAUSED"
                reply_to = "all"
                core.request_status_card_update(task_dir)
                core.sync_task_chat_name_solved(task_dir, root)
                print("[bridge:coordinator] TASK_STATE=DONE_PAUSED -> paused all roles pending user review.", flush=True)
            elif cur_status == "paused" and (task_state == "RESUME" or core.is_worker_role(reply_to)):
                with core.registry_lock(root):
                    t_st = core.find_task(root, task_dir.name)
                    t_st["_manifest"]["status"] = "active"
                    t_st["_manifest"]["pause_reason"] = ""
                    core.save_manifest(t_st)
                tag = "RESUMED"
                if task_state == "RESUME" and not core.is_worker_role(reply_to):
                    reply_to = "all"
                core.request_status_card_update(task_dir)
                core.sync_task_chat_name_solved(task_dir, root, solved=False)
                print("[bridge:coordinator] auto-resumed status=active on human follow-up dispatch.", flush=True)

        actor = f"{agent}({spec.get('model_route', '')})@{spec.get('host', core.current_host_kind())}"
        final_card_body = cleaned_reply
        if role == "coordinator":
            confirm_msgs: list[dict] = []
            seen_confirm_ids: set[str] = set()
            for m in [*prior_unreplied, *incoming_batch]:
                if m.get("source") != "human":
                    continue
                mid = str(m.get("message_id") or "")
                if mid and mid in seen_confirm_ids:
                    continue
                if mid:
                    seen_confirm_ids.add(mid)
                confirm_msgs.append(m)
            confirm_header = build_human_confirm_header(confirm_msgs, was_preempted=bool(prior_unreplied))
            if confirm_header:
                final_card_body = confirm_header + "\n\n" + cleaned_reply
        core.send_role_feishu_message(
            chat_id,
            role=role,
            actor_label=actor,
            to_role=reply_to,
            task_id=manifest["task_id"],
            body=final_card_body[:6000],
            tag=tag,
            color_override=color_override,
            mention_open_id=(
                (manifest.get("feishu") or {}).get("owner_open_id") or core.DEFAULT_OWNER_OPEN_ID
            ) if role == "coordinator" and task_state in ("NEED_INPUT", "DONE_PAUSED") else "",
        )
    if role == "coordinator":
        clear_ack_reactions([*prior_unreplied, *incoming_batch])
    return turn_result


def run_websocket_wakeup_thread(chat_id: str, wake_event: threading.Event) -> None:
    """Optional Feishu WebSocket push accelerator via `lark-cli event consume im.message.receive_v1 --as bot`.
    Sets `wake_event` immediately when any event arrives; gracefully backs off if unavailable."""
    if not chat_id:
        return
    lark_bin = shutil.which("lark-cli") or str(Path.home() / ".local/bin/lark-cli")
    if not Path(lark_bin).exists() and not shutil.which(lark_bin):
        return
    while not STOP_REQUESTED:
        proc = None
        try:
            proc = subprocess.Popen(
                [lark_bin, "event", "consume", "im.message.receive_v1", "--as", "bot"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                bufsize=1,
            )
            assert proc.stdout is not None
            for line in proc.stdout:
                if STOP_REQUESTED:
                    break
                if not line.strip():
                    continue
                if chat_id in line:
                    wake_event.set()
        except Exception:
            pass
        finally:
            if proc is not None and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=3)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass
        if not STOP_REQUESTED:
            time.sleep(10.0)


def run_fast_command_listener(
    task_dir: Path,
    root: Path,
    interval: float = 1.5,
    wake_event: threading.Event | None = None,
    interrupt_ctrl: CoordinatorInterruptController | None = None,
) -> None:
    """Background daemon thread for Coordinator:
    1. Answers /help, /status, /pause, /stop in <=1.5s (or <200ms on WebSocket push).
    2. Preempts human turns immediately; ordinary messages queue behind patrols and handoffs.
       Control commands can interrupt either kind of turn."""
    while not STOP_REQUESTED:
        try:
            with core.registry_lock(root):
                task = core.find_task(root, task_dir.name)
                if task["status"] == "closed":
                    return
                manifest = task["_manifest"]
                spec = manifest["roles"]["coordinator"]
                items = core.poll_task_messages(task, "coordinator", cursor_key="coordinator_cmd")
            ctrl_items = [m for m in items if m.get("source") == "human" and m.get("control_cmd")]
            human_non_ctrl = [m for m in items if m.get("source") == "human" and not m.get("control_cmd")]
            for m in ctrl_items:
                cmd_name = m["control_cmd"]
                # Mark same message_id seen for coordinator main loop too so it won't re-trigger LLM
                with core.registry_lock(root):
                    cpath = Path(task["paths"]["chat_cursor"])
                    cur = json.loads(cpath.read_text(encoding="utf-8")) if cpath.is_file() else {"seen_by_role": {}}
                    seen = list((cur.get("seen_by_role") or {}).get("coordinator", []))
                    if m["message_id"] and m["message_id"] not in seen:
                        seen.append(m["message_id"])
                        cur.setdefault("seen_by_role", {})["coordinator"] = seen[-500:]
                        core.atomic_write_json(cpath, cur)
                if interrupt_ctrl is not None and cmd_name in ("new", "pause", "stop", "close"):
                    interrupt_ctrl.notify_new_human_message(str(m.get("message_id") or ""), is_stop_or_pause=True)
                handle_fast_control_command(task_dir, root, manifest, spec, cmd_name, interrupt_ctrl=interrupt_ctrl)
            if interrupt_ctrl is not None and human_non_ctrl:
                for m in human_non_ctrl:
                    mid = str(m.get("message_id") or "")
                    did_preempt = interrupt_ctrl.notify_new_human_message(mid)
                    if did_preempt:
                        print(
                            f"[bridge:cmd-fast] new human message {mid or '-'} arrived during active Coordinator turn -> preempting.",
                            flush=True,
                        )
        except Exception as exc:
            print(f"[bridge:cmd-fast] error: {exc}", file=sys.stderr, flush=True)
        if wake_event is not None:
            wake_event.wait(timeout=interval)
            wake_event.clear()
        else:
            time.sleep(interval)


def main() -> None:
    parser = argparse.ArgumentParser(description="Persistent Feishu/local-bus CLI bridge & proactive patrol driver.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run")
    p_run.add_argument("--task-dir", type=Path, required=True)
    p_run.add_argument("--role", required=True, choices=core.VALID_ROLES)
    p_run.add_argument("--interval", type=float, default=6.0, help="Poll interval in seconds (auto-tightened to 2.0s in local mode when left at default).")
    p_run.add_argument(
        "--patrol-minutes",
        type=float,
        default=-1.0,
        help="Proactive patrol interval in minutes (-1 = auto: 15m for coordinator/auditor, 0 for worker).",
    )
    p_run.add_argument("--once", action="store_true", help="Poll and process at most one cycle, then exit.")

    p_turn = sub.add_parser("turn", help="Execute one direct role turn reusing persistent cli_session_id (--resume) and emit JSON.")
    p_turn.add_argument("--task-dir", type=Path, required=True)
    p_turn.add_argument("--role", required=True, choices=core.VALID_ROLES)
    p_turn.add_argument("--from-role", default="coordinator")
    p_turn.add_argument("--tag", default="DISPATCH")
    p_turn.add_argument("--body", default="")
    p_turn.add_argument("--body-stdin", action="store_true")
    p_turn.add_argument("--reset-session", action="store_true")

    args = parser.parse_args()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    task_dir = args.task_dir.expanduser().resolve()
    root = task_dir.parent

    if args.cmd == "turn":
        body = sys.stdin.read().strip() if args.body_stdin else args.body.strip()
        if not body:
            raise SystemExit("turn requires --body or --body-stdin")
        item = {
            "message_id": f"sync_{int(time.time() * 1000)}",
            "create_time": core.now_iso(),
            "source": "human" if args.from_role == "user" else "agent",
            "from_role": args.from_role,
            "to_role": args.role,
            "tag": args.tag,
            "body": body,
            "reset_session": bool(args.reset_session),
        }
        res = execute_role_turn(task_dir, args.role, [item], is_patrol=False, reset_session=bool(args.reset_session))
        print(json.dumps(res or {"ok": False, "reason": "skipped"}, ensure_ascii=False, indent=2))
        return

    local_bus = False
    try:
        with core.registry_lock(root):
            t_init = core.find_task(root, task_dir.name)
            local_bus = core.is_local_mode(t_init["_manifest"])
    except Exception:
        local_bus = False

    poll_interval = 2.0 if (local_bus and args.interval == 6.0) else args.interval
    patrol_min = default_patrol_minutes(args.role) if args.patrol_minutes < 0 else args.patrol_minutes
    patrol_sec = patrol_min * 60.0
    next_patrol_at = (time.monotonic() + initial_patrol_delay_seconds(args.role, patrol_min)) if patrol_sec > 0 else 0.0

    print(
        f"[bridge:{args.role}] watching {task_dir} (mode={'local' if local_bus else 'feishu'}, poll={poll_interval}s, patrol={patrol_min}m)",
        flush=True,
    )

    last_worker_seq = 0
    interrupt_ctrl: CoordinatorInterruptController | None = None
    unreplied_human_msgs: list[dict] = []
    uncommitted_human_msgs: list[dict] = []

    if args.role == "coordinator":
        last_worker_seq, _ = poll_local_worker_signal(task_dir, -1)
        if last_worker_seq < 0:
            last_worker_seq = 0
        if not args.once and not local_bus:
            interrupt_ctrl = CoordinatorInterruptController()
            chat_id_ws = ""
            try:
                with core.registry_lock(root):
                    t0 = core.find_task(root, task_dir.name)
                    chat_id_ws = (t0["_manifest"].get("feishu") or {}).get("chat_id", "")
                    cpath = Path(t0["paths"]["chat_cursor"])
                    if cpath.is_file():
                        cur = json.loads(cpath.read_text(encoding="utf-8"))
                        sbr = cur.setdefault("seen_by_role", {})
                        existing_main = list(sbr.get("coordinator") or [])
                        if existing_main:
                            interrupt_ctrl.register_main_seen(existing_main)
                        if "coordinator_cmd" not in sbr and existing_main:
                            sbr["coordinator_cmd"] = existing_main[-500:]
                            core.atomic_write_json(cpath, cur)
            except Exception:
                pass
            wake_event = threading.Event()
            if chat_id_ws:
                t_ws = threading.Thread(
                    target=run_websocket_wakeup_thread,
                    args=(chat_id_ws, wake_event),
                    daemon=True,
                )
                t_ws.start()
            t_fast = threading.Thread(
                target=run_fast_command_listener,
                args=(task_dir, root, 1.5, wake_event, interrupt_ctrl),
                daemon=True,
            )
            t_fast.start()

    while not STOP_REQUESTED:
        immediate_reloop = False
        try:
            with core.registry_lock(root):
                task = core.find_task(root, task_dir.name)
                status = task["status"]
                local_bus = core.is_local_mode(task["_manifest"])
                if status in ("active", "paused"):
                    if local_bus:
                        inbox_items = core.poll_local_inbox(task_dir, args.role)
                        if status == "active":
                            batch = inbox_items
                        else:
                            batch = [m for m in inbox_items if m.get("source") == "human"]
                    else:
                        raw_batch = core.poll_task_messages(task, args.role)
                        if args.role != "coordinator":
                            status, batch = apply_lifecycle_sync_from_batch(task, args.role, raw_batch)
                        elif status == "active":
                            batch = raw_batch
                        else:
                            # While paused: zero patrols & zero inter-agent churn, but Coordinator ALWAYS answers human replies!
                            batch = [m for m in raw_batch if m.get("source") == "human" and not m.get("control_cmd")]
                else:
                    batch = []
                if status == "active" and args.role == "coordinator":
                    last_worker_seq, sig_item = poll_local_worker_signal(task_dir, last_worker_seq)
                    if sig_item is not None:
                        batch.append(sig_item)
            if status == "closed":
                print(f"[bridge:{args.role}] task closed; exiting cleanly.", flush=True)
                break
            if args.role == "coordinator" and batch:
                if interrupt_ctrl is not None:
                    interrupt_ctrl.register_main_seen([str(m.get("message_id") or "") for m in batch if m.get("message_id")])
                batch, buffered_cnt = buffer_auditor_notes_for_coordinator(task_dir, batch)
                if buffered_cnt:
                    print(
                        f"[bridge:coordinator] buffered {buffered_cnt} auditor opinion(s) for next turn (no immediate reply).",
                        flush=True,
                    )
            if args.role == "coordinator" and uncommitted_human_msgs:
                existing_ids = {str(m.get("message_id") or "") for m in batch if m.get("message_id")}
                carry = [m for m in uncommitted_human_msgs if not m.get("message_id") or str(m["message_id"]) not in existing_ids]
                batch = carry + batch
            now_m = time.monotonic()
            patrol_due = status == "active" and patrol_sec > 0 and now_m >= next_patrol_at
            if batch or patrol_due:
                if args.role == "coordinator":
                    pending_notes = drain_buffered_auditor_notes(task_dir)
                    if pending_notes:
                        batch = pending_notes + batch
                res = execute_role_turn(
                    task_dir,
                    args.role,
                    batch,
                    is_patrol=patrol_due,
                    patrol_minutes=patrol_min,
                    interrupt_ctrl=interrupt_ctrl,
                    prior_unreplied_human_msgs=unreplied_human_msgs if args.role == "coordinator" else None,
                )
                if args.role == "coordinator" and isinstance(res, dict) and res.get("interrupted"):
                    # Keep track of any human messages from the interrupted turn:
                    # - ALWAYS preserve in `unreplied_human_msgs` for the final card confirm header.
                    # - ONLY preserve in `uncommitted_human_msgs` if `user_input_committed` is False
                    #   (meaning the previous turn was killed before agy persisted user_input).
                    turn_humans = [m for m in batch if m.get("source") == "human" and not m.get("control_cmd")]
                    seen_u = {str(m.get("message_id") or "") for m in unreplied_human_msgs if m.get("message_id")}
                    for hm in turn_humans:
                        hmid = str(hm.get("message_id") or "")
                        if not hmid or hmid not in seen_u:
                            unreplied_human_msgs.append(hm)
                            if hmid:
                                seen_u.add(hmid)
                    if res.get("user_input_committed"):
                        uncommitted_human_msgs = []
                    else:
                        uncommitted_human_msgs = list(turn_humans)
                    immediate_reloop = True
                else:
                    if args.role == "coordinator":
                        unreplied_human_msgs = []
                        uncommitted_human_msgs = []
                    if patrol_sec > 0:
                        next_patrol_at = time.monotonic() + patrol_sec
        except Exception as exc:
            print(f"[bridge:{args.role}] poll/turn error: {exc}", file=sys.stderr, flush=True)
            if not local_bus:
                try:
                    with core.registry_lock(root):
                        t_err = core.find_task(root, task_dir.name)
                        m_err = t_err["_manifest"]
                    chat_id_err = (m_err.get("feishu") or {}).get("chat_id", "")
                    sp_err = (m_err.get("roles") or {}).get(args.role) or {}
                    actor_err = f"{sp_err.get('agent', args.role)}({sp_err.get('model_route', '')})@{sp_err.get('host', core.current_host_kind())}"
                    if chat_id_err:
                        send_role_error_alert(
                            chat_id_err,
                            role=args.role,
                            actor_label=actor_err,
                            task_id=m_err.get("task_id", task_dir.name),
                            error_summary=f"{type(exc).__name__}: {exc}",
                            session_id=str(sp_err.get("cli_session_id") or ""),
                        )
                except Exception:
                    pass
        if args.once:
            break
        if immediate_reloop:
            continue
        if interrupt_ctrl is not None:
            interrupt_ctrl.main_wake_event.wait(timeout=poll_interval)
            interrupt_ctrl.main_wake_event.clear()
        else:
            time.sleep(poll_interval)


if __name__ == "__main__":
    main()
