#!/usr/bin/env python3
"""Single host-wide A2A Feishu WebSocket Hub daemon (0 per-room polling, 0 per-role tmux sprawl).

One lightweight `a2a_hub.py` process per host:
1. Holds ONE shared `lark-cli event consume im.message.receive_v1 --as bot` WebSocket connection
   (auto-reconnecting with exponential backoff + one-shot catch-up sync on reconnect).
2. Dynamically discovers all tasks under `--root` with `bus_driver == "hub"` (zero restart needed
   when creating new rooms or hot-attaching/detaching `0..N` Workers / `0..1` Auditor).
3. Idle / paused / historical rooms consume ZERO threads, ZERO polling QPS, and ZERO tokens, yet
   wake on demand (<200ms) whenever a message or voice note arrives in their Feishu group.
4. Supports Feishu voice ASR (`feishu_voice.py`), zero-debounce Coordinator preemption with
   deterministic `agy` `stream-json` `user_input` ACK, single-card Confirm echo, `/new` context
   reset, and in-process same-host Coordinator <-> Worker handoff.
"""
from __future__ import annotations

import argparse
from collections import deque
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time

from a2a import botmux as core
from a2a import bridge
from a2a import voice as feishu_voice

MENTION_PLACEHOLDER_RE = re.compile(r"@_user_\d+\s*")


def normalize_ws_event_to_msg(evt: dict) -> dict | None:
    """Convert a `lark-cli event consume im.message.receive_v1` NDJSON event into a standard msg dict."""
    if not isinstance(evt, dict):
        return None
    # Support both lark-cli flattened output schema and raw Feishu v2 envelope
    if isinstance(evt.get("event"), dict) and isinstance(evt["event"].get("message"), dict):
        ev = evt["event"]
        msg_obj = ev["message"]
        sender_obj = ev.get("sender") or {}
        sender_id_obj = sender_obj.get("sender_id") or {}
        chat_id = str(msg_obj.get("chat_id") or "").strip()
        message_id = str(msg_obj.get("message_id") or "").strip()
        msg_type = str(msg_obj.get("message_type") or msg_obj.get("msg_type") or "").strip().lower()
        content = str(msg_obj.get("content") or "")
        sender_id = str(sender_id_obj.get("open_id") or sender_id_obj.get("user_id") or "").strip()
        sender_type = str(sender_obj.get("sender_type") or "user").strip().lower()
        create_time = str(msg_obj.get("create_time") or "")
    else:
        chat_id = str(evt.get("chat_id") or "").strip()
        message_id = str(evt.get("message_id") or evt.get("id") or "").strip()
        msg_type = str(evt.get("message_type") or evt.get("msg_type") or "").strip().lower()
        content = str(evt.get("content") or "")
        sender_id = str(evt.get("sender_id") or "").strip()
        sender_type = str(evt.get("sender_type") or "user").strip().lower()
        create_time = str(evt.get("create_time") or evt.get("timestamp") or "")

    if not chat_id or not message_id:
        return None

    # Clean Feishu `@_user_1` placeholder from plain text messages so `/status` or normal text parses cleanly
    if msg_type == "text" and content:
        if content.strip().startswith("{"):
            try:
                obj = json.loads(content)
                if isinstance(obj, dict) and isinstance(obj.get("text"), str):
                    content = obj["text"]
            except ValueError:
                pass
        content = MENTION_PLACEHOLDER_RE.sub("", content).strip()

    norm_sender_type = "app" if sender_type in ("bot", "app") else sender_type
    return {
        "chat_id": chat_id,
        "message_id": message_id,
        "create_time": create_time,
        "msg_type": msg_type,
        "content": content,
        "deleted": False,
        "sender": {
            "id": sender_id,
            "open_id": sender_id if sender_id.startswith("ou_") else "",
            "sender_type": norm_sender_type,
            "name": sender_id,
        },
    }


def _mark_message_seen(task: dict, role_key: str, message_id: str) -> bool:
    """Atomically record `message_id` in `feishu-cursor.json`. Returns True if newly seen, False if duplicate."""
    if not message_id:
        return True
    cpath = Path(task["paths"]["chat_cursor"])
    cur = {"seen_by_role": {}}
    if cpath.is_file():
        try:
            cur = json.loads(cpath.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            cur = {"seen_by_role": {}}
    seen = list((cur.get("seen_by_role") or {}).get(role_key, []))
    if message_id in seen:
        return False
    seen.append(message_id)
    cur.setdefault("seen_by_role", {})[role_key] = seen[-500:]
    core.atomic_write_json(cpath, cur)
    return True


class RoleRuntime:
    """Lazy per-(task, role) execution queue & optional preemption controller.

    Spawns a worker thread only while work is queued; exits immediately when drained so
    idle rooms hold zero background threads.
    """

    def __init__(self, hub: "A2AHub", task_id: str, role: str) -> None:
        self.hub = hub
        self.task_id = task_id
        self.role = role
        self.lock = threading.Lock()
        self.queue: deque[dict] = deque()
        self.running = False
        self.patrol_pending = False
        self.interrupt_ctrl = bridge.CoordinatorInterruptController() if role == "coordinator" else None
        self.unreplied_human_msgs: list[dict] = []
        self.uncommitted_human_msgs: list[dict] = []
        self.next_patrol_at: float = 0.0

    def enqueue(self, item: dict, *, preempt_if_human: bool = True) -> None:
        mid = str(item.get("message_id") or "")
        with self.lock:
            self.queue.append(item)
            should_start = not self.running
            if should_start:
                self.running = True
        if preempt_if_human and self.interrupt_ctrl is not None and item.get("source") == "human":
            did_preempt = self.interrupt_ctrl.notify_new_human_message(mid)
            if did_preempt:
                print(
                    f"[hub:{self.task_id}:{self.role}] new human msg {mid or '-'} arrived during active turn -> preempting.",
                    flush=True,
                )
        if should_start:
            t = threading.Thread(target=self._drain_loop, daemon=True)
            t.start()

    def trigger_patrol(self) -> None:
        with self.lock:
            if self.running:
                return
            self.patrol_pending = True
            self.running = True
        t = threading.Thread(target=self._drain_loop, daemon=True)
        t.start()

    def preempt_for_control(self, message_id: str) -> None:
        if self.interrupt_ctrl is not None:
            self.interrupt_ctrl.notify_new_human_message(message_id, is_stop_or_pause=True)

    def _drain_loop(self) -> None:
        try:
            while not self.hub.stop_event.is_set():
                with self.lock:
                    batch: list[dict] = []
                    while self.queue:
                        batch.append(self.queue.popleft())
                    is_patrol = self.patrol_pending
                    self.patrol_pending = False
                    if not batch and not is_patrol and not self.uncommitted_human_msgs:
                        self.running = False
                        return

                task = self.hub.resolve_task_by_id(self.task_id)
                if task is None or task["status"] == "closed":
                    bridge.clear_ack_reactions([*self.unreplied_human_msgs, *self.uncommitted_human_msgs, *batch])
                    with self.lock:
                        self.queue.clear()
                        self.unreplied_human_msgs.clear()
                        self.uncommitted_human_msgs.clear()
                        self.running = False
                    return

                task_dir = Path(task["paths"]["dir"])
                manifest = task["_manifest"]
                spec = (manifest.get("roles") or {}).get(self.role) or {}
                if not spec.get("enabled"):
                    with self.lock:
                        self.running = False
                    return

                if self.role == "coordinator" and batch:
                    if self.interrupt_ctrl is not None:
                        self.interrupt_ctrl.register_main_seen(
                            [str(m.get("message_id") or "") for m in batch if m.get("message_id")]
                        )
                    batch, buffered_cnt = bridge.buffer_auditor_notes_for_coordinator(task_dir, batch)
                    if buffered_cnt:
                        print(f"[hub:{self.task_id}:coordinator] buffered {buffered_cnt} auditor note(s).", flush=True)

                if self.role == "coordinator" and self.uncommitted_human_msgs:
                    existing_ids = {str(m.get("message_id") or "") for m in batch if m.get("message_id")}
                    carry = [
                        m for m in self.uncommitted_human_msgs
                        if not m.get("message_id") or str(m["message_id"]) not in existing_ids
                    ]
                    batch = carry + batch

                if not batch and not is_patrol:
                    continue

                if self.role == "coordinator":
                    pending_notes = bridge.drain_buffered_auditor_notes(task_dir)
                    if pending_notes:
                        batch = pending_notes + batch

                patrol_min = bridge.default_patrol_minutes(self.role, manifest)
                action = "回复用户" if any(m.get("source") == "human" for m in batch) else ("巡检" if is_patrol else "交棒处理")
                self.hub.mark_active_turn(self.task_id, self.role, True, action=action)
                turn_error = ""
                try:
                    res = bridge.execute_role_turn(
                        task_dir,
                        self.role,
                        batch,
                        is_patrol=is_patrol,
                        patrol_minutes=patrol_min,
                        interrupt_ctrl=self.interrupt_ctrl,
                        prior_unreplied_human_msgs=self.unreplied_human_msgs if self.role == "coordinator" else None,
                    )
                    if isinstance(res, dict):
                        turn_error = str(res.get("error") or "")
                except Exception as exc:
                    turn_error = f"{type(exc).__name__}: {exc}"
                    print(f"[hub:{self.task_id}:{self.role}] turn error: {exc}", file=sys.stderr, flush=True)
                    chat_id_err = (manifest.get("feishu") or {}).get("chat_id", "")
                    sp_err = (manifest.get("roles") or {}).get(self.role) or {}
                    actor_err = f"{sp_err.get('agent', self.role)}({sp_err.get('model_route', '')})@{sp_err.get('host', self.hub.host_kind)}"
                    if chat_id_err:
                        bridge.send_role_error_alert(
                            chat_id_err,
                            role=self.role,
                            actor_label=actor_err,
                            task_id=self.task_id,
                            error_summary=f"{type(exc).__name__}: {exc}",
                            session_id=str(sp_err.get("cli_session_id") or ""),
                        )
                    if self.role == "coordinator":
                        bridge.clear_ack_reactions([*self.unreplied_human_msgs, *self.uncommitted_human_msgs, *batch])
                    if core.is_worker_role(self.role):
                        bridge.write_local_role_signal(task_dir, self.role, turn_error, str(sp_err.get("cli_session_id") or ""))
                    res = {"ok": False, "error": turn_error}
                finally:
                    self.hub.mark_active_turn(self.task_id, self.role, False, error=turn_error)

                task = self.hub.resolve_task_by_id(self.task_id) or task

                if self.role == "coordinator" and isinstance(res, dict) and res.get("interrupted"):
                    turn_humans = [m for m in batch if m.get("source") == "human" and not m.get("control_cmd")]
                    seen_u = {str(m.get("message_id") or "") for m in self.unreplied_human_msgs if m.get("message_id")}
                    for hm in turn_humans:
                        hmid = str(hm.get("message_id") or "")
                        if not hmid or hmid not in seen_u:
                            self.unreplied_human_msgs.append(hm)
                            if hmid:
                                seen_u.add(hmid)
                    if res.get("user_input_committed"):
                        self.uncommitted_human_msgs = []
                    else:
                        self.uncommitted_human_msgs = list(turn_humans)
                    # Immediately loop to drain the newly arrived message that triggered preemption
                    continue

                if self.role == "coordinator":
                    self.unreplied_human_msgs = []
                    self.uncommitted_human_msgs = []
                    # Same-host in-process dispatch when Coordinator targeted an enabled worker role!
                    if isinstance(res, dict) and res.get("ok") and res.get("reply"):
                        target_r = str(res.get("reply_to") or "").lower()
                        if core.is_worker_role(target_r):
                            self.hub.dispatch_in_process_handoff(
                                task,
                                from_role="coordinator",
                                to_role=target_r,
                                body=str(res["reply"]),
                                tag="DISPATCH",
                            )
                elif core.is_worker_role(self.role) and isinstance(res, dict) and res.get("ok") and res.get("reply"):
                    # Same-host worker finished autonomous turn -> wake Coordinator in-process (0 Feishu spam!)
                    has_human = any(m.get("source") == "human" for m in batch)
                    if (not has_human) or (str(res.get("reply_to") or "").lower() == "coordinator"):
                        delivery = "已在飞书群回复绿卡" if has_human else "已静默完成本轮执行（未刷飞书群）"
                        self.hub.dispatch_in_process_handoff(
                            task,
                            from_role=self.role,
                            to_role="coordinator",
                            body=(
                                f"[同机 {self.role} {delivery}，请亲读 state.md 与真实产物并由你统一发蓝卡同步精炼进展]\n\n"
                                + str(res["reply"])
                            ),
                            tag="WORKER_DONE_LOCAL",
                        )
                elif core.is_worker_role(self.role) and isinstance(res, dict) and res.get("error"):
                    self.hub.dispatch_in_process_handoff(
                        task,
                        from_role=self.role,
                        to_role="coordinator",
                        body=(
                            f"[同机 {self.role} 本轮执行异常（已在飞书群发红卡 `ROLE_ERROR` 告警），请核查原因决定恢复、调整指令或等待用户处理]\n\n"
                            + str(res.get("reply") or res.get("error") or "")
                        ),
                        tag="WORKER_ERROR_LOCAL",
                    )

                if patrol_min > 0:
                    self.next_patrol_at = time.monotonic() + patrol_min * 60.0
        finally:
            with self.lock:
                self.running = False


class A2AHub:
    """Single host-wide WebSocket event router & lazy multi-room role orchestrator."""

    def __init__(
        self,
        root: Path,
        *,
        include_all: bool = False,
        host_kind: str = "",
    ) -> None:
        self.root = root.expanduser().resolve()
        self.include_all = include_all
        self.host_kind = host_kind or core.current_host_kind()
        self.stop_event = threading.Event()
        self._lock = threading.Lock()
        self._chat_to_task_id: dict[str, str] = {}
        self._tasks_by_id: dict[str, dict] = {}
        self._runtimes: dict[tuple[str, str], RoleRuntime] = {}
        self._room_ingress_locks: dict[str, threading.Lock] = {}
        self._active_turns: set[str] = set()
        self._role_states: dict[tuple[str, str], dict] = {}
        self.ws_connected = False
        self.ws_connects = 0
        self.events_received = 0
        self.started_at = core.now_iso()

    def status_file_path(self) -> Path:
        return self.root / f".hub_status_{core.SKILL_NAME}.json"

    def write_status_snapshot(self) -> None:
        with self._lock:
            snap = {
                "pid": os.getpid(),
                "host": self.host_kind,
                "skill": core.SKILL_NAME,
                "started_at": self.started_at,
                "updated_at": core.now_iso(),
                "ws_connected": self.ws_connected,
                "ws_connects": self.ws_connects,
                "events_received": self.events_received,
                "managed_rooms": [
                    {
                        "task_id": tid,
                        "slug": t["slug"],
                        "chat_id": (t["_manifest"].get("feishu") or {}).get("chat_id", ""),
                        "status": t["status"],
                        "kind": t["_manifest"].get("kind", "task"),
                        "persistent": bool(t["_manifest"].get("persistent", False)),
                        "active_workers": core.list_active_workers(t["_manifest"]),
                    }
                    for tid, t in sorted(self._tasks_by_id.items())
                ],
                "active_turns": sorted(self._active_turns),
                "role_states": {f"{tid}:{role}": dict(st) for (tid, role), st in self._role_states.items()},
            }
        try:
            core.atomic_write_json(self.status_file_path(), snap)
        except OSError:
            pass

    def mark_active_turn(self, task_id: str, role: str, active: bool, *, action: str = "", error: str = "") -> None:
        key = f"{task_id}:{role}"
        with self._lock:
            if active:
                self._active_turns.add(key)
            else:
                self._active_turns.discard(key)
            state = self._role_states.setdefault((task_id, role), {})
            state.update(running=active, error=error)
            if active:
                state.update(started_at=time.time(), action=action)
            else:
                state["last_finished_at"] = time.time()
            state = dict(state)
        with core.registry_lock(self.root):
            task = core.find_task(self.root, task_id)
            spec = task["_manifest"]["roles"].get(role)
            if spec is not None:
                spec["runtime"] = state
                core.save_manifest(task)
        core.request_status_card_update(Path(task["paths"]["dir"]))
        self.write_status_snapshot()

    def refresh_status_boards(self) -> None:
        """Consume state-change requests; elapsed time alone never triggers an API call."""
        for task in core.load_tasks(self.root):
            manifest = task["_manifest"]
            if core.is_local_mode(manifest) or (not self.include_all and not core.is_hub_driver(manifest)):
                continue
            task_dir = Path(task["paths"]["dir"])
            dirty = task_dir / "status-card-dirty"
            coord_host = manifest["roles"]["coordinator"].get("host")
            is_publisher = coord_host == self.host_kind
            if not dirty.exists():
                continue
            dirty.unlink(missing_ok=True)
            if is_publisher:
                core.ensure_and_update_status_card(task_dir, self.root)
            else:
                # Remote roles publish their state to the Coordinator host, never a second card.
                states = {
                    rn: sp["runtime"] for rn, sp in manifest["roles"].items()
                    if sp.get("host") == self.host_kind and "runtime" in sp
                }
                if not states:
                    continue
                health = core.summarize_model_health(task_dir)
                for rn, state in states.items():
                    state["health"] = health.get(rn, {})
                payload = json.dumps({"task_id": task["task_id"], "states": states})
                script = (
                    "import json, pathlib, sys\n"
                    f"sys.path.insert(0, str(pathlib.Path.home() / '.agents/skills/{core.SKILL_NAME}/scripts'))\n"
                    "import a2a_botmux as core\n"
                    "d = json.loads(sys.stdin.read())\n"
                    "root = core.default_tasks_root()\n"
                    "with core.registry_lock(root):\n"
                    "    task = core.find_task(root, d['task_id'])\n"
                    "    for role, state in d['states'].items():\n"
                    "        if role in task['_manifest']['roles']:\n"
                    "            task['_manifest']['roles'][role]['runtime'] = state\n"
                    "    core.save_manifest(task)\n"
                    "core.request_status_card_update(pathlib.Path(task['paths']['dir']))\n"
                )
                result = core.run_on_host(coord_host, f"python3 -c {shlex.quote(script)}", input_text=payload)
                if result.returncode:
                    print(f"[hub:status-board] remote state sync failed: {result.stderr}", file=sys.stderr, flush=True)

    def _run_status_board_loop(self) -> None:
        while not self.stop_event.wait(timeout=1.0):
            try:
                self.refresh_status_boards()
            except Exception as exc:
                print(f"[hub:status-board] update failed: {exc}", file=sys.stderr, flush=True)

    def refresh_rooms(self) -> None:
        tasks = core.load_tasks(self.root)
        by_id: dict[str, dict] = {}
        by_chat: dict[str, str] = {}
        for t in tasks:
            manifest = t["_manifest"]
            if core.is_local_mode(manifest):
                continue
            if not self.include_all and not core.is_hub_driver(manifest):
                continue
            if t["status"] == "closed":
                continue
            chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
            if not chat_id:
                continue
            by_id[t["task_id"]] = t
            by_chat[chat_id] = t["task_id"]
        with self._lock:
            self._tasks_by_id = by_id
            self._chat_to_task_id = by_chat
        self.write_status_snapshot()

    def restore_role_states(self) -> None:
        """Restore history without treating a previous Hub's turns as still running."""
        with core.registry_lock(self.root):
            for task in core.load_tasks(self.root):
                manifest = task["_manifest"]
                if core.is_local_mode(manifest) or (not self.include_all and not core.is_hub_driver(manifest)):
                    continue
                changed = False
                for role, spec in manifest["roles"].items():
                    if spec.get("host") != self.host_kind or "runtime" not in spec:
                        continue
                    state = spec["runtime"]
                    if state.get("running"):
                        state["running"] = False
                        changed = True
                    self._role_states[(task["task_id"], role)] = dict(state)
                if changed:
                    core.save_manifest(task)
                    core.request_status_card_update(Path(task["paths"]["dir"]))

    def resolve_task_by_id(self, task_id: str) -> dict | None:
        try:
            with core.registry_lock(self.root):
                t = core.find_task(self.root, task_id)
                with self._lock:
                    self._tasks_by_id[task_id] = t
                return t
        except SystemExit:
            return None

    def resolve_task_by_chat(self, chat_id: str) -> dict | None:
        with self._lock:
            tid = self._chat_to_task_id.get(chat_id)
        if not tid:
            self.refresh_rooms()
            with self._lock:
                tid = self._chat_to_task_id.get(chat_id)
        if not tid:
            return None
        return self.resolve_task_by_id(tid)

    def get_runtime(self, task_id: str, role: str) -> RoleRuntime:
        key = (task_id, role)
        with self._lock:
            rt = self._runtimes.get(key)
            if rt is None:
                rt = RoleRuntime(self, task_id, role)
                self._runtimes[key] = rt
            return rt

    def _get_room_ingress_lock(self, task_id: str) -> threading.Lock:
        with self._lock:
            lk = self._room_ingress_locks.get(task_id)
            if lk is None:
                lk = threading.Lock()
                self._room_ingress_locks[task_id] = lk
            return lk

    def dispatch_in_process_handoff(
        self,
        task: dict,
        *,
        from_role: str,
        to_role: str,
        body: str,
        tag: str,
    ) -> bool:
        manifest = task["_manifest"]
        spec = (manifest.get("roles") or {}).get(to_role) or {}
        if not spec.get("enabled") or spec.get("host") != self.host_kind:
            return False
        item = {
            "message_id": f"hub_{from_role}_{to_role}_{int(time.time() * 1000)}",
            "create_time": core.now_iso(),
            "source": "local_worker_signal" if tag == "WORKER_DONE_LOCAL" else "agent",
            "from_role": from_role,
            "to_role": to_role,
            "tag": tag,
            "body": body,
        }
        self.get_runtime(task["task_id"], to_role).enqueue(item, preempt_if_human=False)
        return True

    def handle_incoming_msg(self, raw_msg: dict) -> list[dict]:
        """Process one normalized Feishu message dict (from WS event or reconnect catch-up)."""
        chat_id = str(raw_msg.get("chat_id") or "").strip()
        if not chat_id:
            return []
        task = self.resolve_task_by_chat(chat_id)
        if task is None:
            return []
        manifest = task["_manifest"]
        if task["status"] == "closed":
            return []

        task_id = task["task_id"]
        task_dir = Path(task["paths"]["dir"])
        bot_app_id = (manifest.get("feishu") or {}).get("bot_app_id") or core.DEFAULT_BOT_APP_ID
        mid = str(raw_msg.get("message_id") or "").strip()
        roles_cfg = manifest.get("roles") or {}
        local_roles = [
            rn for rn, sp in roles_cfg.items()
            if isinstance(sp, dict) and sp.get("enabled") and sp.get("host") == self.host_kind
        ]
        if not local_roles:
            return []

        dispatched: list[dict] = []
        # Serialize ingress per room so back-to-back voice/text messages keep strict chronological order
        # (and never block the global WebSocket reader when transcribing audio).
        with self._get_room_ingress_lock(task_id):
            voice_res: dict | None = None
            is_audio = feishu_voice.extract_audio_metadata(raw_msg) is not None
            sender = raw_msg.get("sender") or {}
            sender_type = (sender.get("sender_type") or sender.get("id_type") or "").lower()
            sender_id = sender.get("id") or sender.get("open_id") or ""
            is_bot = sender_type == "app" or sender_id == bot_app_id or bool(sender.get("open_bot_id"))

            if is_audio and not is_bot and "coordinator" in local_roles:
                # Dedupe before running ASR!
                with core.registry_lock(self.root):
                    is_new_coord = _mark_message_seen(task, "coordinator", mid)
                if not is_new_coord:
                    return []
                # Instant (<300ms) emoji reaction ACK before downloading/transcribing audio!
                ack_rid = core.add_message_reaction(mid)
                voice_res = feishu_voice.resolve_audio_message(raw_msg, task_dir, env=core.enriched_env())
                parsed = core.classify_incoming_message(
                    raw_msg,
                    task_id=task_id,
                    for_role="coordinator",
                    bot_app_id=bot_app_id,
                    voice_result=voice_res,
                )
                if parsed is not None:
                    if ack_rid:
                        parsed["_ack_reaction_id"] = ack_rid
                    self.get_runtime(task_id, "coordinator").enqueue(parsed, preempt_if_human=True)
                    dispatched.append({"task_id": task_id, "role": "coordinator", "message_id": mid, "tag": parsed["tag"]})
                elif ack_rid:
                    core.delete_message_reaction(mid, ack_rid)
                return dispatched

            for rname in local_roles:
                parsed = core.classify_incoming_message(
                    raw_msg,
                    task_id=task_id,
                    for_role=rname,
                    bot_app_id=bot_app_id,
                )
                if parsed is None:
                    continue
                with core.registry_lock(self.root):
                    if not _mark_message_seen(task, rname, mid):
                        continue
                    if rname != "coordinator":
                        _, remaining = bridge.apply_lifecycle_sync_from_batch(task, rname, [parsed])
                        if not remaining:
                            continue

                # Respect paused state: only human messages pass through while paused
                if task["status"] == "paused" and parsed.get("source") != "human":
                    continue

                if rname == "coordinator" and parsed.get("source") == "human" and parsed.get("control_cmd"):
                    cmd_name = parsed["control_cmd"]
                    rt = self.get_runtime(task_id, "coordinator")
                    if cmd_name in ("new", "pause", "stop", "close"):
                        rt.preempt_for_control(mid)
                    bridge.handle_fast_control_command(
                        task_dir,
                        self.root,
                        manifest,
                        roles_cfg["coordinator"],
                        cmd_name,
                        interrupt_ctrl=rt.interrupt_ctrl,
                    )
                    dispatched.append({"task_id": task_id, "role": "coordinator", "message_id": mid, "tag": f"CMD:/{cmd_name}"})
                    continue

                if rname == "coordinator" and parsed.get("source") == "human":
                    ack_rid = core.add_message_reaction(mid)
                    if ack_rid:
                        parsed["_ack_reaction_id"] = ack_rid

                self.get_runtime(task_id, rname).enqueue(parsed, preempt_if_human=(rname == "coordinator"))
                dispatched.append({"task_id": task_id, "role": rname, "message_id": mid, "tag": parsed.get("tag", "")})
        return dispatched

    def catchup_active_rooms(self) -> None:
        """One-shot catch-up sync after WebSocket (re)connect so zero messages are lost during downtime."""
        self.refresh_rooms()
        with self._lock:
            rooms = list(self._tasks_by_id.values())
        for t in rooms:
            if t["status"] == "closed":
                continue
            chat_id = (t["_manifest"].get("feishu") or {}).get("chat_id", "")
            if not chat_id:
                continue
            resp = core.run_lark_json(
                ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "desc",
                 "--page-size", "15", "--no-reactions", "--as", "bot"],
                check=False,
            )
            if not resp.get("ok"):
                resp = core.run_lark_json(
                    ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "desc",
                     "--page-size", "15", "--no-reactions", "--as", "user"],
                    check=False,
                )
            if not resp.get("ok"):
                continue
            msgs = list(reversed((resp.get("data") or {}).get("messages") or []))
            for m in msgs:
                m_copy = dict(m)
                m_copy.setdefault("chat_id", chat_id)
                self.handle_incoming_msg(m_copy)

    def _run_patrol_and_heartbeat_loop(self) -> None:
        last_refresh = 0.0
        while not self.stop_event.wait(timeout=15.0):
            now = time.monotonic()
            if now - last_refresh >= 30.0:
                try:
                    self.refresh_rooms()
                except Exception as exc:
                    print(f"[hub:refresh] error: {exc}", file=sys.stderr, flush=True)
                last_refresh = now

            with self._lock:
                rooms = list(self._tasks_by_id.values())

            for t in rooms:
                if t["status"] != "active":
                    continue
                manifest = t["_manifest"]
                for rname, sp in (manifest.get("roles") or {}).items():
                    if not isinstance(sp, dict) or not sp.get("enabled") or sp.get("host") != self.host_kind:
                        continue
                    patrol_min = bridge.default_patrol_minutes(rname, manifest)
                    if patrol_min <= 0:
                        continue
                    rt = self.get_runtime(t["task_id"], rname)
                    if rt.next_patrol_at <= 0:
                        rt.next_patrol_at = now + bridge.initial_patrol_delay_seconds(rname, patrol_min)
                    elif now >= rt.next_patrol_at:
                        rt.next_patrol_at = now + patrol_min * 60.0
                        rt.trigger_patrol()

    def run_forever(self) -> None:
        self.restore_role_states()
        self.refresh_rooms()
        print(
            f"[hub] starting A2A WebSocket Hub (host={self.host_kind}, skill={core.SKILL_NAME}, "
            f"root={self.root}, rooms={len(self._tasks_by_id)})",
            flush=True,
        )
        t_patrol = threading.Thread(target=self._run_patrol_and_heartbeat_loop, daemon=True)
        t_patrol.start()
        threading.Thread(target=self._run_status_board_loop, daemon=True).start()

        lark_bin = shutil.which("lark-cli", path=core.enriched_env().get("PATH")) or str(Path.home() / ".local/bin/lark-cli")
        backoff = 1.0

        while not self.stop_event.is_set():
            proc: subprocess.Popen | None = None
            try:
                proc = subprocess.Popen(
                    [lark_bin, "event", "consume", "im.message.receive_v1", "--as", "bot"],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=core.enriched_env(),
                    text=True,
                    bufsize=1,
                )

                def _watch_stderr() -> None:
                    assert proc is not None and proc.stderr is not None
                    for err_line in proc.stderr:
                        s = err_line.strip()
                        if not s:
                            continue
                        if "ready event_key=" in s:
                            with self._lock:
                                self.ws_connected = True
                                self.ws_connects += 1
                            self.write_status_snapshot()
                            print(f"[hub:ws] connected ({s})", flush=True)
                            threading.Thread(target=self.catchup_active_rooms, daemon=True).start()
                        elif "error" in s.lower() or "drop" in s.lower():
                            print(f"[hub:ws] {s}", file=sys.stderr, flush=True)

                t_err = threading.Thread(target=_watch_stderr, daemon=True)
                t_err.start()

                assert proc.stdout is not None
                for raw_line in proc.stdout:
                    if self.stop_event.is_set():
                        break
                    line = raw_line.strip()
                    if not line:
                        continue
                    try:
                        evt = json.loads(line)
                    except ValueError:
                        continue
                    msg = normalize_ws_event_to_msg(evt)
                    if msg is None:
                        continue
                    with self._lock:
                        self.events_received += 1
                    backoff = 1.0
                    # Dispatch asynchronously so WS reader NEVER blocks on audio download/ASR!
                    threading.Thread(target=self.handle_incoming_msg, args=(msg,), daemon=True).start()
            except Exception as exc:
                print(f"[hub:ws] consumer exception: {exc}", file=sys.stderr, flush=True)
            finally:
                with self._lock:
                    self.ws_connected = False
                self.write_status_snapshot()
                if proc is not None and proc.poll() is None:
                    try:
                        proc.terminate()
                        proc.wait(timeout=4)
                    except Exception:
                        try:
                            proc.kill()
                        except Exception:
                            pass
            if not self.stop_event.is_set():
                print(f"[hub:ws] disconnected; reconnecting in {backoff:.1f}s...", flush=True)
                self.stop_event.wait(timeout=backoff)
                backoff = min(backoff * 2.0, 15.0)


def main() -> None:
    parser = argparse.ArgumentParser(description="Single host-wide A2A Feishu WebSocket Hub daemon.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_run = sub.add_parser("run", help="Run the persistent WebSocket Hub daemon in foreground.")
    p_run.add_argument("--root", type=Path, default=core.default_tasks_root())
    p_run.add_argument("--include-all", action="store_true", help="Also manage legacy Feishu tasks without bus_driver='hub'.")
    args = parser.parse_args()

    hub = A2AHub(args.root, include_all=bool(args.include_all))

    def _sig(_signum: int, _frame) -> None:
        print("[hub] shutdown requested; stopping gracefully...", flush=True)
        hub.stop_event.set()

    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    hub.run_forever()


if __name__ == "__main__":
    main()
