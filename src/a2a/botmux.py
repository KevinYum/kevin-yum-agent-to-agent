#!/usr/bin/env python3
"""Multi-host Agent-to-Agent coordination over a single-bot Feishu group per task.

Supports symmetric execution across `mac` and `BOE-CN` (zero MacBook-alive dependency
when Coordinator + Worker run on `BOE-CN`), persistent per-role tmux sessions
(`a2a_<task_id>_<role>`), single `cli_session_id` reuse per role, and final archive
consolidation onto `BOE-CN`.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import date, datetime
import fcntl
import fnmatch
import html
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from a2a import voice as feishu_voice

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILL_DIR = REPO_ROOT / "skills/agent-to-agent"
SKILL_NAME = "agent-to-agent"
REPO_REL_TASKS = "workspace/kevin-yum-agent-to-agent/tasks"
DEFAULT_ACK_EMOJI = os.environ.get("A2A_ACK_EMOJI", "OnIt")

DEFAULT_BOT_APP_ID = os.environ.get("A2A_BOT_APP_ID", "cli_a97c5685d978dbd6")
DEFAULT_OWNER_OPEN_ID = os.environ.get("A2A_OWNER_OPEN_ID", "ou_26dc2dcda39c8de0bac7a138c57ce6bd")
VALID_HOSTS = ("mac", "BOE-CN")
VALID_AGENTS = ("antigravity", "codex", "claude-code", "none")
VALID_STATUSES = ("active", "paused", "closed")
VALID_AUTONOMY = ("branch_and_mr", "local_only")
VALID_ROLES = ("coordinator", "worker", "auditor")
VALID_MODES = ("feishu", "local")
WORKER_ROLE_RE = re.compile(r"^worker(?:-[a-z0-9][a-z0-9_-]{0,19})?$")


def is_worker_role(role_name: str) -> bool:
    return bool(WORKER_ROLE_RE.fullmatch((role_name or "").strip().lower()))


def is_valid_role_name(role_name: str) -> bool:
    rn = (role_name or "").strip().lower()
    return rn in ("coordinator", "auditor") or is_worker_role(rn)


def list_active_workers(manifest: dict | None) -> list[str]:
    if not isinstance(manifest, dict):
        return []
    roles = manifest.get("roles") or {}
    return [
        rn for rn, spec in roles.items()
        if is_worker_role(rn) and isinstance(spec, dict) and spec.get("enabled")
    ]


def hub_tmux_session_name() -> str:
    return "a2a_hub_pending" if SKILL_NAME.endswith("-pending") else "a2a_hub"


def is_hub_driver(manifest: dict | None) -> bool:
    if not isinstance(manifest, dict):
        return False
    return str(manifest.get("bus_driver") or "").strip().lower() == "hub"


def normalize_mode(mode: str | None) -> str:
    raw = (mode or "feishu").strip().lower()
    if raw in ("feishu", "feishu_single_bot"):
        return "feishu"
    if raw in ("local", "local_files"):
        return "local"
    raise ValueError(f"Unsupported mode '{mode}' (valid: {VALID_MODES})")


def manifest_mode_value(mode: str) -> str:
    return "local_files" if normalize_mode(mode) == "local" else "feishu_single_bot"


def is_local_mode(manifest: dict | None) -> bool:
    if not isinstance(manifest, dict):
        return False
    raw = manifest.get("mode")
    if raw:
        return normalize_mode(str(raw)) == "local"
    return not bool((manifest.get("feishu") or {}).get("chat_id"))
ROLE_EMOJI = {"coordinator": "🧭", "worker": "🛠", "auditor": "🔍", "user": "💬"}
ROLE_CARD_COLOR = {"coordinator": "blue", "worker": "green", "auditor": "orange", "user": "turquoise"}
CODEX_ANTI_DEFENSIVE_PREFIX = (
    "【Codex 双重硬闸门（必读）】"
    "1. 反过度防御提醒：你存在明显的 overdefensive 倾向；"
    "执行任务时严禁添加明确指令之外的任何额外防御机制、锁、校验包装或冗余仪式层；"
    "凡被指出 defensive 行为，必须以最高优先级第一时间彻底拆除。"
    "2. 强制说人话：凡面向人类阅读的结论、方案、选项、报告或汇报，"
    "必须用大白话讲清“现象、影响、体验变化”，"
    "严禁堆砌内部命令、字段名、状态机黑话或无关工程细节。"
)

# Maps user-facing route alias -> (codex_provider, codex_model, registry_resource_id, devbox_allowed)
CODEX_ROUTES: dict[str, tuple[str, str, str, bool]] = {
    "seed-astra": ("ark_lujq", "ep-20261026132531-9nsvh", "astra-ark-cn", True),
    "astra": ("ark_lujq", "ep-20261026132531-9nsvh", "astra-ark-cn", True),
    "astra-ark-cn": ("ark_lujq", "ep-20261026132531-9nsvh", "astra-ark-cn", True),
    "seed-sol": ("ark_lujq", "ep-20261026132534-zl5rz", "sol-ark-cn", True),
    "sol-ark-cn": ("ark_lujq", "ep-20261026132534-zl5rz", "sol-ark-cn", True),
    "tcc-sol": ("ark_tcc", "ep-20261113152036-dvt26", "sol-tcc-ark", True),
    "sol": ("ark_tcc", "ep-20261113152036-dvt26", "sol-tcc-ark", True),
    "sol-tcc-ark": ("ark_tcc", "ep-20261113152036-dvt26", "sol-tcc-ark", True),
    "seed-lite": ("ark_lite", "ep-20261029223338-9rfkg", "seed-lite-gymhub-ark", True),
    "lite": ("ark_lite", "ep-20261029223338-9rfkg", "seed-lite-gymhub-ark", True),
    "seed-lite-gymhub-ark": ("ark_lite", "ep-20261029223338-9rfkg", "seed-lite-gymhub-ark", True),
    "model-hub": ("model_hub", "gpt-6-astra", "astra-ida-modelhub", True),
    "codex-modelhub": ("model_hub", "gpt-6-astra", "astra-ida-modelhub", True),
    "astra6.1-modelhub": ("model_hub", "gpt-6-astra", "astra-ida-modelhub", True),
    "astra-ida-modelhub": ("model_hub", "gpt-6-astra", "astra-ida-modelhub", True),
    "ferry-astra": ("ferry", "ferry-gpt-6-astra-ap", "astra-ferry", True),
    "astra-ferry": ("ferry", "ferry-gpt-6-astra-ap", "astra-ferry", True),
    "ferry-sol": ("ferry", "ferry-gpt-6-1-sol", "sol-ferry", True),
    "sol-ferry": ("ferry", "ferry-gpt-6-1-sol", "sol-ferry", True),
    "subscription": ("", "", "subscription", False),
}

DEFAULT_FILES = {
    "decisions": "decisions.md",
    "state": "state.md",
    "audit": "audit-reports.md",
    "coordinator_log": "coordinator-log.md",
    "chat_cursor": "feishu-cursor.json",
    "chat_transcript": "feishu-chat.jsonl",
}

HEADER_RE = re.compile(
    r"^(?:🧭|🛠|🔍|💬)?\s*(?:"
    r"\[(?P<from_role>COORDINATOR|WORKER(?:-[A-Z0-9][A-Z0-9_-]{0,19})?|AUDITOR|USER)\s*\|\s*(?P<actor>[^\]]+)\]\s*(?:->|→)"
    r"|(?P<from_role2>COORDINATOR|WORKER(?:-[A-Z0-9][A-Z0-9_-]{0,19})?|AUDITOR|USER)(?:\s*·\s*(?P<actor2>[^→\n]+?))?\s*(?:->|→)"
    r")\s*@?(?P<to_role>coordinator|worker(?:-[a-z0-9][a-z0-9_-]{0,19})?|auditor|user|all)"
    r"(?:\s*(?:\||·)\s*task=(?P<task_id>t_[A-Za-z0-9_-]+))?"
    r"(?:\s*(?:\||·)\s*(?P<tag>[^\n]+))?",
    re.IGNORECASE,
)
HUMAN_TARGET_RE = re.compile(
    r"^\s*(?:/|@)(?P<target>coord(?:inator)?|worker(?:-[a-z0-9][a-z0-9_-]{0,19})?|executor|auditor|all|help|status|pause|resume|stop|close|new)\b[:：\s]*(?P<rest>.*)$",
    re.IGNORECASE | re.DOTALL,
)
CARD_XML_OPEN_RE = re.compile(
    r"""^\s*<card\b(?P<attrs>(?:"[^"]*"|'[^']*'|[^>"'])*)>""",
    re.IGNORECASE,
)
CARD_XML_SUBTITLE_RE = re.compile(r"""\bsubtitle\s*=\s*(?:"(?P<dq>[^"]*)"|'(?P<sq>[^']*)')""", re.IGNORECASE)
CARD_BADGE_LINE_RE = re.compile(r"^\s*「[^」]+」(?:\s*「[^」]+」)*\s*\n?")


def enriched_env() -> dict[str, str]:
    env = dict(os.environ)
    home = str(Path.home().resolve())
    extra = [
        "/opt/homebrew/bin",
        "/usr/local/bin",
        f"{home}/.local/bin",
        f"{home}/.npm-global/bin",
    ]
    cur = env.get("PATH", "")
    env["PATH"] = ":".join(extra + ([cur] if cur else []))
    return env


def current_host_kind() -> str:
    if sys.platform == "darwin":
        return "mac"
    return "BOE-CN"


def default_tasks_root() -> Path:
    override = os.environ.get("A2A_TASKS_ROOT", "").strip()
    if override:
        return Path(override).expanduser().resolve()
    return (REPO_ROOT / "tasks").resolve()


def single_line(value: str, label: str, *, empty: bool = False) -> str:
    if not isinstance(value, str) or any(ord(c) < 32 or ord(c) == 127 or c in "|\u2028\u2029" for c in value):
        raise ValueError(f"{label} must be one line without control characters or '|'")
    value = value.strip()
    if not value and not empty:
        raise ValueError(f"{label} must not be empty")
    return value


def filename(value: str, label: str) -> str:
    value = single_line(value, label)
    if value.startswith(".") or "/" in value or "\\" in value:
        raise ValueError(f"{label} must be a single non-hidden filename")
    return value


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def slug_prefix() -> str:
    return datetime.now().astimezone().strftime("%Y%m%d_%H%M")


def sanitize_name(raw: str) -> str:
    filename(raw, "Task name")
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", raw.strip()).strip("._-")
    if not cleaned:
        raise ValueError("Task name must contain at least one alphanumeric character")
    return cleaned


@contextmanager
def registry_lock(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    lock = root / ".a2a.lock"
    fd = os.open(str(lock), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a+") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def atomic_write_json(path: Path, payload: dict) -> None:
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}-", suffix=".tmp", dir=str(path.parent))
    try:
        if path.exists():
            os.fchmod(fd, path.stat().st_mode & 0o777)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def validate_role_spec(
    role_name: str,
    agent: str,
    host: str,
    model_route: str,
    task_id: str,
    *,
    allow_devbox_ferry: bool = False,
) -> dict:
    role_name = (role_name or "").strip().lower()
    if not is_valid_role_name(role_name):
        raise ValueError(f"Unknown role: {role_name} (expected coordinator, auditor, worker, or worker-<name>)")
    if agent not in VALID_AGENTS:
        raise ValueError(f"{role_name}: unsupported agent '{agent}' (valid: {VALID_AGENTS})")
    if agent == "none":
        if role_name == "coordinator":
            raise ValueError("coordinator is mandatory and cannot be 'none'")
        return {
            "enabled": False,
            "agent": "none",
            "host": "",
            "model_route": "",
            "codex_provider": "",
            "codex_model": "",
            "tmux_session": "",
            "cli_session_id": "",
        }
    if host not in VALID_HOSTS:
        raise ValueError(f"{role_name}: unsupported host '{host}' (valid: {VALID_HOSTS})")

    # Hard security & network placement rules
    if agent == "claude-code":
        if host != "mac":
            raise ValueError(
                f"{role_name}: claude-code is strictly forbidden on '{host}' (account ban & network risk); "
                "must run on 'mac' via claude-proxy"
            )
        route = model_route or "claude-proxy:opus"
        if route != "claude-proxy" and not route.startswith("claude-proxy:"):
            raise ValueError(
                f"{role_name}: claude-code must use model_route='claude-proxy' or 'claude-proxy:<model>' (got '{route}')"
            )
        return {
            "enabled": True,
            "agent": "claude-code",
            "host": "mac",
            "model_route": route,
            "codex_provider": "",
            "codex_model": "",
            "tmux_session": f"a2a_{task_id}_{'coord' if role_name == 'coordinator' else role_name}",
            "cli_session_id": "",
        }

    if agent == "antigravity":
        route = model_route or ("current-gui" if (role_name == "coordinator" and host == "mac") else "agy-cli:gemini-4-neon-high")
        if host != "mac" and route == "current-gui":
            route = "agy-cli:gemini-4-neon-high"
        if route != "current-gui" and route != "agy-cli" and not route.startswith("agy-cli:"):
            raise ValueError(f"{role_name}: antigravity route must be 'current-gui', 'agy-cli', or 'agy-cli:<model>' (got '{route}')")
        tmux_sess = "" if route == "current-gui" else f"a2a_{task_id}_{'coord' if role_name == 'coordinator' else role_name}"
        return {
            "enabled": True,
            "agent": "antigravity",
            "host": host,
            "model_route": route,
            "codex_provider": "",
            "codex_model": "",
            "tmux_session": tmux_sess,
            "cli_session_id": "",
        }

    # codex
    default_codex_route = "tcc-sol" if role_name in ("coordinator", "auditor") else "codex-modelhub"
    route = model_route or default_codex_route
    if route not in CODEX_ROUTES:
        raise ValueError(
            f"{role_name}: unknown codex model_route '{route}'. "
            f"Valid routes: {sorted(CODEX_ROUTES)}"
        )
    provider, model_id, _res_id, devbox_ok = CODEX_ROUTES[route]
    if host == "BOE-CN" and not devbox_ok and not allow_devbox_ferry:
        raise ValueError(
            f"{role_name}: codex route '{route}' is not standalone-reachable on BOE-CN; "
            "choose an Ark route ('seed-astra', 'seed-sol', 'tcc-sol', 'seed-lite')"
        )
    short = "coord" if role_name == "coordinator" else role_name
    return {
        "enabled": True,
        "agent": "codex",
        "host": host,
        "model_route": route,
        "codex_provider": provider,
        "codex_model": model_id,
        "tmux_session": f"a2a_{task_id}_{short}",
        "cli_session_id": "",
    }


def validate_manifest(manifest: dict, directory: Path) -> dict:
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 2:
        raise ValueError(f"Unsupported manifest schema in {directory}")
    task_id = single_line(manifest.get("task_id"), "task_id")
    if not re.fullmatch(r"t_[A-Za-z0-9][A-Za-z0-9_-]*", task_id):
        raise ValueError(f"Invalid task_id: {task_id}")
    filename(manifest.get("initial_slug", directory.name), "initial_slug")
    if manifest.get("status") not in VALID_STATUSES or manifest.get("autonomy") not in VALID_AUTONOMY:
        raise ValueError(f"Invalid status/autonomy in {directory}")
    feishu = manifest.get("feishu") or {}
    if not isinstance(feishu, dict):
        raise ValueError("feishu must be an object")
    single_line(feishu.get("chat_id", ""), "feishu.chat_id", empty=True)
    roles = manifest.get("roles") or {}
    if not isinstance(roles, dict) or "coordinator" not in roles or not all(is_valid_role_name(k) for k in roles):
        raise ValueError("roles must contain coordinator and valid worker/auditor role names")
    supplied_files = manifest.get("files") or {}
    files = dict(DEFAULT_FILES, **supplied_files)
    for key, val in files.items():
        filename(val, f"files.{key}")
        if val == "manifest.json" or (directory / val).is_symlink():
            raise ValueError(f"Unsafe file entry: {val}")
    return files


def load_tasks(root: Path) -> list[dict]:
    if not root.exists():
        return []
    tasks: list[dict] = []
    seen_ids: set[str] = set()
    for entry in sorted(root.iterdir()):
        if not entry.is_dir() or entry.is_symlink():
            continue
        manifest_path = entry / "manifest.json"
        if not manifest_path.is_file() or manifest_path.is_symlink():
            continue
        try:
            raw = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if raw.get("schema_version") != 2:
            continue
        files = validate_manifest(raw, entry)
        tid = raw["task_id"]
        if tid in seen_ids:
            raise ValueError(f"Duplicate task_id: {tid}")
        seen_ids.add(tid)
        tasks.append({
            "task_id": tid,
            "slug": entry.name,
            "initial_slug": raw.get("initial_slug", entry.name),
            "renamed": entry.name != raw.get("initial_slug", entry.name),
            "status": raw.get("status", "active"),
            "autonomy": raw.get("autonomy", "branch_and_mr"),
            "description": raw.get("description", ""),
            "feishu": raw.get("feishu", {}),
            "roles": raw.get("roles", {}),
            "repos": raw.get("repos", []),
            "protected_paths": raw.get("protected_paths", []),
            "created_at": raw.get("created_at", ""),
            "updated_at": raw.get("updated_at", ""),
            "paths": {
                "dir": str(entry.resolve()),
                "manifest": str(manifest_path.resolve()),
                **{k: str((entry / v).resolve()) for k, v in files.items()},
            },
            "_manifest": raw,
            "_manifest_path": manifest_path,
        })
    return tasks


def find_task(root: Path, query: str) -> dict:
    tasks = load_tasks(root)
    q = single_line(query, "Task query")
    exact = [
        t for t in tasks
        if q in {t["task_id"], t["slug"], t["initial_slug"], (t.get("feishu") or {}).get("chat_id", "")}
    ]
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        raise SystemExit(f"Ambiguous task query '{query}'")
    ql = q.lower()
    partial = [
        t for t in tasks
        if ql in t["slug"].lower()
        or ql in t["task_id"].lower()
        or ql in str((t.get("feishu") or {}).get("chat_name") or "").lower()
        or ql in str(t.get("description") or "").lower()
    ]
    if len(partial) == 1:
        return partial[0]
    if len(partial) > 1:
        names = ", ".join(f"{t['task_id']} ({t['slug']})" for t in partial)
        raise SystemExit(f"Ambiguous task query '{query}': {names}")
    raise SystemExit(f"Task not found for '{query}' under {root}")


def public_view(task: dict) -> dict:
    return {k: v for k, v in task.items() if not k.startswith("_")}


def save_manifest(task: dict) -> None:
    manifest = task["_manifest"]
    manifest["updated_at"] = now_iso()
    validate_manifest(manifest, task["_manifest_path"].parent)
    atomic_write_json(task["_manifest_path"], manifest)


def format_protocol_message(
    role: str,
    actor_label: str,
    to_role: str,
    task_id: str,
    body: str,
    tag: str = "",
) -> str:
    role_norm = role.lower()
    emoji = ROLE_EMOJI.get(role_norm, "🤖")
    tag_suffix = f" | {single_line(tag, 'tag')}" if tag else ""
    header = f"{emoji} [{role_norm.upper()} | {actor_label}] -> @{to_role.lower()} | task={task_id}{tag_suffix}"
    clean_body = body.strip()
    m = HEADER_RE.match(clean_body)
    if m:
        clean_body = clean_body[m.end():].strip()
    return f"{header}\n\n{clean_body}"


PURPLE_TAGS = {"NEED_INPUT", "WAIT_USER", "BLOCKED_USER"}


def normalize_feishu_card_markdown(text: str) -> str:
    """Repair missing newlines before Markdown headings/tables/lists (e.g. from agy CLI output) so Feishu Card 2.0 renders cleanly."""
    if not text:
        return text
    # Insert blank line when `### Heading` is glued directly after previous text on the same line
    out = re.sub(r"([^\n])(#{2,6}\s+)", r"\1\n\n\2", text)
    # Insert blank line when a Markdown table header `| col |` is glued directly after heading/text (followed by `|---` on next line)
    out = re.sub(r"([^\n|])(\|[^\n]+\|\n\|[\s:-]+\|)", r"\1\n\n\2", out)
    # Insert blank line when `- **...` or `> **` is glued right after a table closing pipe `|`
    out = re.sub(r"(\|)(-\s+\*\*|>\s+)", r"\1\n\n\2", out)
    return out


def build_role_card_json(
    role: str,
    actor_label: str,
    to_role: str,
    task_id: str,
    body: str,
    tag: str = "",
    color_override: str = "",
    mention_open_id: str = "",
) -> str:
    """Build a clean Feishu Card 2.0 JSON payload with role-colored header (blue/green/orange/purple)."""
    role_norm = role.lower()
    base_role = "worker" if is_worker_role(role_norm) else role_norm
    clean_body = body.strip()
    m = HEADER_RE.match(clean_body)
    if m:
        clean_body = clean_body[m.end():].strip()
    clean_body = normalize_feishu_card_markdown(clean_body)
    if mention_open_id:
        clean_body = f"<at id={mention_open_id}></at>\n\n{clean_body}"
    tag_clean = single_line(tag, "tag") if tag else ""
    is_purple = color_override == "purple" or (not color_override and tag_clean.upper() in PURPLE_TAGS)
    color = color_override or ("purple" if is_purple else ROLE_CARD_COLOR.get(base_role, "blue"))
    emoji = "🟣" if is_purple else ROLE_EMOJI.get(base_role, "🤖")
    subtitle = f"{role_norm.upper()} → {to_role.upper()}"
    tags = []
    if tag_clean:
        tags.append({"tag": "text_tag", "text": {"tag": "plain_text", "content": tag_clean[:24]}, "color": color})
    title_text = (
        f"{emoji} User (Agent 旁路)"
        if role_norm == "user"
        else (f"{emoji} {role_norm.upper()}" if is_worker_role(role_norm) and role_norm != "worker" else f"{emoji} {base_role.capitalize()}")
    )
    header_obj: dict = {
        "template": color,
        "title": {"tag": "plain_text", "content": title_text},
        "subtitle": {"tag": "plain_text", "content": subtitle},
    }
    if tags:
        header_obj["text_tag_list"] = tags
    summary_text = f"{subtitle}" + (f" · {tag_clean}" if tag_clean else "")
    card = {
        "schema": "2.0",
        "config": {
            "update_multi": True,
            "width_mode": "default",
            "summary": {"content": summary_text[:120]},
        },
        "header": header_obj,
        "body": {
            "direction": "vertical",
            "padding": "12px 14px 16px 14px",
            "elements": [
                {"tag": "markdown", "content": clean_body or "(empty)"},
            ],
        },
    }
    return json.dumps(card, ensure_ascii=False)


def send_role_feishu_message(
    chat_id: str,
    *,
    role: str,
    actor_label: str,
    to_role: str,
    task_id: str,
    body: str,
    tag: str = "",
    color_override: str = "",
    mention_open_id: str = "",
) -> dict:
    """Send role-colored Card 2.0 message to Feishu group (fallback to markdown post if card fails)."""
    card_json = build_role_card_json(
        role, actor_label, to_role, task_id, body, tag=tag, color_override=color_override,
        mention_open_id=mention_open_id,
    )
    res = run_lark_json(
        ["im", "+messages-send", "--chat-id", chat_id, "--msg-type", "interactive", "--content", card_json, "--as", "bot"],
        check=False,
    )
    if res.get("ok"):
        return res
    fallback = format_protocol_message(role, actor_label, to_role, task_id, body, tag=tag)
    return run_lark_json(["im", "+messages-send", "--chat-id", chat_id, "--markdown", fallback, "--as", "bot"])


def summarize_model_health(task_dir: Path) -> dict[str, dict]:
    """Aggregate the existing turn log; optional external entries use the same sample schema."""
    path = task_dir / "model-health.jsonl"
    summaries: dict[str, dict] = {}
    if not path.is_file():
        return summaries
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                # A concurrent writer may not have finished its last line yet.
                continue
            samples = dict(record.get("external") or {})
            if record.get("role"):
                samples[record["role"]] = record
            for role, sample in samples.items():
                stats = summaries.setdefault(role, {
                    "turns": 0, "errors": 0, "fair_share": 0, "queue": 0, "reconnect": 0,
                    "max_model_wait_sec": 0, "slow_wait_count": 0, "whole_turn_fallback": False,
                })
                if not sample.get("interrupted"):
                    stats["turns"] += 1
                    stats["errors"] += int(not sample.get("ok", False))
                events = sample.get("error_queue_events") or {}
                for key in ("fair_share", "queue", "reconnect"):
                    stats[key] += events.get(key, 0)
                stats["max_model_wait_sec"] = max(stats["max_model_wait_sec"], sample.get("max_model_wait_sec", 0))
                stats["slow_wait_count"] += sample.get("slow_wait_count", 0)
                stats["whole_turn_fallback"] |= sample.get("agent") == "claude-code"
    return summaries


def build_status_board_card_json(
    manifest: dict, *, task_dir: Path | None = None, now: float | None = None,
) -> str:
    """Build a non-protocol, read-only board for all enabled roles."""
    now = time.time() if now is None else now
    roles = {rn: sp for rn, sp in manifest["roles"].items() if sp.get("enabled")}
    states = [sp.get("runtime") or {} for sp in roles.values()]
    paused = manifest.get("status") in ("paused", "closed")
    reason = manifest.get("pause_reason", "")
    if any(st.get("error") for st in states):
        label, color = "异常", "red"
    elif paused and reason == "need_input":
        label, color = "待拍板", "purple"
    elif paused and reason == "done":
        label, color = "待验收", "green"
    elif paused:
        label, color = "已暂停", "grey"
    elif any(st.get("running") for st in states):
        label, color = "运行中", "blue"
    else:
        label, color = "待命中", "turquoise"

    def compact(value: str, limit: int = 20) -> str:
        value = " ".join(value.split())
        return value if len(value) <= limit else value[:limit - 1] + "…"

    rows = []
    for rn, sp in roles.items():
        st = sp.get("runtime") or {}
        status = label if paused else "待命中"
        detail = ""
        if st.get("error"):
            status, detail = "异常", str(st["error"])
        elif st.get("running"):
            status = "运行中"
            detail = "始于 " + datetime.fromtimestamp(st["started_at"]).strftime("%H:%M")
        elif st.get("last_finished_at"):
            detail = "完成 " + datetime.fromtimestamp(st["last_finished_at"]).strftime("%H:%M:%S")
        model = str(sp.get("codex_model") or sp.get("model_route") or sp.get("agent", ""))
        model = model.removeprefix("agy-cli:").removeprefix("claude-proxy:")
        host = str(sp.get("host") or "-")
        rows.append({
            "role": compact(rn),
            "model": f"{compact(model, 19 - len(host))}@{host}",
            "status": status,
            "detail": compact(detail or "等待事件"),
        })
    health = summarize_model_health(task_dir) if task_dir is not None else {}
    health_parts = []
    for rn in [*roles, *(rn for rn in health if not is_valid_role_name(rn))]:
        stats = health.get(rn) or (roles.get(rn, {}).get("runtime") or {}).get("health") or {}
        name = {"coordinator": "Coord", "worker": "Worker", "auditor": "Auditor"}.get(rn, rn)
        turns = stats.get("turns", 0)
        if not turns:
            health_parts.append(f"{name} 待采集")
            continue
        errors = stats["errors"]
        text = f"{name} {errors / turns:.0%} err ({turns - errors}/{turns})"
        text += f" FS/排队/重连 {stats['fair_share']}/{stats['queue']}/{stats['reconnect']}"
        peak_label = "整轮峰值" if stats["whole_turn_fallback"] else "慢步峰值"
        text += f" {peak_label} {stats['max_model_wait_sec']:.0f}s (>45s {stats['slow_wait_count']}步)"
        health_parts.append(text)
    return json.dumps({
        "schema": "2.0",
        "config": {"update_multi": True, "width_mode": "fill", "summary": {"content": f"任务实时状态 · {label}"}},
        "header": {
            "template": color,
            "title": {"tag": "plain_text", "content": "任务实时状态"},
            "subtitle": {"tag": "plain_text", "content": label},
        },
        "body": {"elements": [
            {"tag": "table", "page_size": 10, "row_height": "low",
             "header_style": {"bold": True, "lines": 1},
             "columns": [
                 {"name": key, "display_name": title, "data_type": "text"}
                 for key, title in (("role", "角色"), ("model", "模型@主机"), ("status", "状态"), ("detail", "详情"))
             ], "rows": rows},
            {"tag": "markdown", "text_size": "notation",
             "content": "模型健康：" + " · ".join(health_parts)},
            {"tag": "markdown", "text_size": "notation",
             "content": f"<font color='grey'>更新于 {datetime.fromtimestamp(now).strftime('%H:%M:%S')}</font>"},
        ]},
    }, ensure_ascii=False)


def ensure_and_update_status_card(task_dir: Path, root: Path) -> None:
    """Publish from the room's single Hub writer; failures never stop role execution."""
    try:
        with registry_lock(root):
            manifest = find_task(root, task_dir.name)["_manifest"]
        if is_local_mode(manifest):
            return
        feishu = manifest.get("feishu") or {}
        chat_id = feishu.get("chat_id")
        if not chat_id:
            return
        content = build_status_board_card_json(manifest, task_dir=task_dir)
        message_id = feishu.get("status_card_message_id", "")
        if message_id:
            result = run_lark_json([
                "im", "messages", "patch", "--params", json.dumps({"message_id": message_id}),
                "--data", json.dumps({"content": content}), "--as", "bot",
            ], check=False)
            if result.get("ok"):
                return
            error = json.dumps(result, ensure_ascii=False)
            print(f"[status-board] patch failed: {error}", file=sys.stderr, flush=True)
            if not any(term in error.lower() for term in (
                "14 day", "14天", "expired", "deleted", "recalled", "not found", "not exist", "invalid message",
            )):
                return
            unpin = run_lark_json([
                "im", "pins", "delete", "--params", json.dumps({"message_id": message_id}), "--yes", "--as", "bot",
            ], check=False)
            if not unpin.get("ok"):
                print(f"[status-board] unpin failed: {unpin}", file=sys.stderr, flush=True)
        result = run_lark_json([
            "im", "+messages-send", "--chat-id", chat_id,
            "--msg-type", "interactive", "--content", content, "--as", "bot",
        ], check=False)
        message_id = (result.get("data") or {}).get("message_id", "")
        if not result.get("ok") or not message_id:
            print(f"[status-board] send failed: {result}", file=sys.stderr, flush=True)
            return
        with registry_lock(root):
            task = find_task(root, task_dir.name)
            task["_manifest"].setdefault("feishu", {})["status_card_message_id"] = message_id
            save_manifest(task)
        result = run_lark_json([
            "im", "pins", "create", "--data", json.dumps({"message_id": message_id}), "--as", "bot",
        ], check=False)
        if not result.get("ok"):
            print(f"[status-board] pin failed: {result}", file=sys.stderr, flush=True)
    except Exception as exc:
        print(f"[status-board] update failed: {exc}", file=sys.stderr, flush=True)


def request_status_card_update(task_dir: Path) -> None:
    """Wake the Hub's board writer without blocking a role or command on IM APIs."""
    try:
        (task_dir / "status-card-dirty").touch()
    except OSError as exc:
        print(f"[status-board] refresh request failed: {exc}", file=sys.stderr, flush=True)


def format_solved_chat_name(name: str, *, solved: bool = True) -> str:
    name = name.strip()
    if not solved:
        return re.sub(r"^\[SOLVED\]\s*", "", name, flags=re.IGNORECASE)[:60]
    if re.search(r"^\[SOLVED\]|\[SOLVED\]\s*(?=\[A2A\])", name, re.IGNORECASE):
        return name[:60]
    a2a = re.search(r"\[A2A\]", name, re.IGNORECASE)
    pos = a2a.start() if a2a else 0
    return (name[:pos] + "[SOLVED] " + name[pos:])[:60]


def sync_task_chat_name_solved(task_dir: Path, root: Path, *, solved: bool = True) -> bool:
    """Idempotently mark one-shot rooms solved, or remove the mark when resumed."""
    try:
        with registry_lock(root):
            manifest = find_task(root, task_dir.name)["_manifest"]
        if manifest.get("persistent") or is_local_mode(manifest):
            return False
        feishu = manifest.get("feishu") or {}
        name = feishu.get("chat_name", "")
        new_name = format_solved_chat_name(name, solved=solved)
        if not feishu.get("chat_id") or not name or name == new_name:
            return False
        argv = ["im", "+chat-update", "--chat-id", feishu["chat_id"], "--name", new_name]
        result = run_lark_json([*argv, "--as", "bot"], check=False)
        if not result.get("ok"):
            result = run_lark_json([*argv, "--as", "user"], check=False)
        if not result.get("ok"):
            print(f"[chat-name] update failed: {result}", file=sys.stderr, flush=True)
            return False
        with registry_lock(root):
            task = find_task(root, task_dir.name)
            task["_manifest"]["feishu"]["chat_name"] = new_name
            save_manifest(task)
        return True
    except Exception as exc:
        print(f"[chat-name] update failed: {exc}", file=sys.stderr, flush=True)
        return False


def add_message_reaction(message_id: str, emoji_type: str = "") -> str:
    """Best-effort add an emoji reaction (default `OnIt`) to acknowledge receipt (<300ms)."""
    mid = (message_id or "").strip()
    if not mid:
        return ""
    emoji = (emoji_type or DEFAULT_ACK_EMOJI or "OnIt").strip()
    resp = run_lark_json(
        [
            "im",
            "reactions",
            "create",
            "--params",
            json.dumps({"message_id": mid}, ensure_ascii=False),
            "--data",
            json.dumps({"reaction_type": {"emoji_type": emoji}}, ensure_ascii=False),
            "--as",
            "bot",
        ],
        check=False,
    )
    if not resp.get("ok"):
        return ""
    data = resp.get("data") or {}
    return str(data.get("reaction_id") or "").strip()


def delete_message_reaction(message_id: str, reaction_id: str) -> bool:
    """Best-effort delete a previously added bot reaction after the turn finishes."""
    mid = (message_id or "").strip()
    rid = (reaction_id or "").strip()
    if not mid or not rid:
        return False
    resp = run_lark_json(
        [
            "im",
            "reactions",
            "delete",
            "--params",
            json.dumps({"message_id": mid, "reaction_id": rid}, ensure_ascii=False),
            "--as",
            "bot",
        ],
        check=False,
    )
    return bool(resp.get("ok"))


def extract_message_text_for_routing(msg: dict) -> tuple[str, str]:
    """Return `(header_candidate, full_body_text)` handling interactive Card 2.0 (JSON or lark-cli `<card>` XML) and post/text."""
    raw_content = (msg.get("content") or "").strip()
    if not raw_content:
        return "", ""
    # lark-cli `im +chat-messages-list` renders interactive Card 2.0 as `<card title="..." subtitle="...">...</card>` XML
    xml_m = CARD_XML_OPEN_RE.match(raw_content)
    if xml_m:
        attrs = xml_m.group("attrs") or ""
        sub_m = CARD_XML_SUBTITLE_RE.search(attrs)
        subtitle = html.unescape((sub_m.group("dq") if sub_m and sub_m.group("dq") is not None else (sub_m.group("sq") if sub_m else "")) or "").strip()
        inner = raw_content[xml_m.end():].strip()
        if inner.lower().endswith("</card>"):
            inner = inner[:-7].strip()
        badge_m = CARD_BADGE_LINE_RE.match(inner)
        badge_tag = ""
        if badge_m:
            badges = re.findall(r"「([^」]+)」", badge_m.group(0))
            if badges:
                badge_tag = badges[-1].strip()
        inner = CARD_BADGE_LINE_RE.sub("", inner, count=1).strip()
        body_text = html.unescape(inner)
        if subtitle and HEADER_RE.match(subtitle):
            if badge_tag and "·" not in subtitle and "|" not in subtitle:
                return f"{subtitle} · {badge_tag}", body_text
            return subtitle, body_text
        if body_text:
            return body_text, body_text
    if msg.get("msg_type") == "interactive" or raw_content.startswith("{"):
        try:
            obj = json.loads(raw_content)
        except ValueError:
            obj = None
        if isinstance(obj, dict):
            header = obj.get("header") or {}
            subtitle = ""
            if isinstance(header.get("subtitle"), dict):
                subtitle = str(header["subtitle"].get("content") or "")
            elif isinstance(header.get("subtitle"), str):
                subtitle = header["subtitle"]
            tag_list = header.get("text_tag_list") or []
            badge_tag = ""
            if isinstance(tag_list, list) and tag_list:
                last_t = tag_list[-1]
                if isinstance(last_t, dict) and isinstance(last_t.get("text"), dict):
                    badge_tag = str(last_t["text"].get("content") or "").strip()
            elements = ((obj.get("body") or {}).get("elements")) or obj.get("elements") or []
            parts: list[str] = []
            for el in elements:
                if isinstance(el, dict):
                    if isinstance(el.get("content"), str):
                        parts.append(el["content"])
                    elif isinstance(el.get("text"), dict) and isinstance(el["text"].get("content"), str):
                        parts.append(el["text"]["content"])
            body_text = "\n\n".join(p.strip() for p in parts if p and p.strip())
            if subtitle and HEADER_RE.match(subtitle.strip()):
                sub_s = subtitle.strip()
                if badge_tag and "·" not in sub_s and "|" not in sub_s:
                    return f"{sub_s} · {badge_tag}", body_text
                return sub_s, body_text
            if body_text:
                return body_text, body_text
    return raw_content, raw_content


def classify_incoming_message(
    msg: dict,
    *,
    task_id: str,
    for_role: str,
    bot_app_id: str = DEFAULT_BOT_APP_ID,
    voice_result: dict | None = None,
) -> dict | None:
    """Parse a Feishu message (Card 2.0, audio, or text/post) and decide if `for_role` should act on it.

    Enforces:
    1. Deleted/system messages ignored.
    2. Agent protocol messages: anti-echo (`from_role == for_role` dropped), task_id matched,
       single-direction authority (`auditor` CANNOT dispatch `worker`), and shadow-copy
       observation so `auditor` proactively audits when `worker` or `coordinator` posts new actions.
    3. Human messages: `/coord`, `/worker`, `/auditor`, `/all`, `/pause`, `/stop`, `/close`, `/resume`
       (and `@...` fallback); unprefixed human messages default to `coordinator`.
    4. Human voice (`msg_type == "audio"`): routed exclusively to `coordinator` (never auto-fires
       destructive slash commands; prevents duplicate ASR across hosts).
    """
    if msg.get("deleted") or msg.get("msg_type") == "system":
        return None
    sender = msg.get("sender") or {}
    sender_type = (sender.get("sender_type") or sender.get("id_type") or "").lower()
    sender_id = sender.get("id") or sender.get("open_id") or ""
    is_bot_sender = sender_type == "app" or sender_id == bot_app_id or bool(sender.get("open_bot_id"))

    # Handle human Feishu voice messages (`msg_type == "audio"`)
    audio_meta = feishu_voice.extract_audio_metadata(msg)
    if audio_meta is not None:
        if is_bot_sender:
            return None
        # Voice messages always route to Coordinator (never Worker/Auditor directly, and never fire destructive control_cmd)
        if for_role != "coordinator":
            return None
        vr = voice_result if voice_result is not None else msg.get("_voice_result")
        dur_label = (vr.get("duration_label") if isinstance(vr, dict) else "") or audio_meta.get("duration_label") or ""
        if isinstance(vr, dict) and vr.get("ok") and str(vr.get("text") or "").strip():
            transcript = str(vr["text"]).strip()
            return {
                "message_id": msg.get("message_id", ""),
                "create_time": msg.get("create_time", ""),
                "source": "human",
                "via": "feishu_voice",
                "control_cmd": "",
                "from_role": "human",
                "sender_name": sender.get("name", sender_id),
                "to_role": "coordinator",
                "tag": "USER_VOICE",
                "body": transcript,
                "raw": msg.get("content", ""),
                "voice_meta": {
                    "ok": True,
                    "duration_label": dur_label,
                    "duration_sec": vr.get("duration_sec"),
                    "transcript": transcript,
                    "audio_path": vr.get("audio_path", ""),
                    "engine": vr.get("engine", "feishu_speech_to_text"),
                    "chunks": vr.get("chunks", 1),
                },
            }
        err_reason = str((vr or {}).get("error") if isinstance(vr, dict) else "voice ASR not executed").strip()
        return {
            "message_id": msg.get("message_id", ""),
            "create_time": msg.get("create_time", ""),
            "source": "human",
            "via": "feishu_voice",
            "control_cmd": "",
            "from_role": "human",
            "sender_name": sender.get("name", sender_id),
            "to_role": "coordinator",
            "tag": "USER_VOICE_ERR",
            "body": f"[🎤 语音消息转写失败{f' ({dur_label})' if dur_label else ''}] {err_reason}",
            "raw": msg.get("content", ""),
            "voice_meta": {
                "ok": False,
                "duration_label": dur_label,
                "error": err_reason,
                "engine": (vr.get("engine", "feishu_speech_to_text") if isinstance(vr, dict) else "feishu_speech_to_text"),
            },
        }

    header_src, body_src = extract_message_text_for_routing(msg)
    if not header_src:
        return None

    m = HEADER_RE.match(header_src)
    if m:
        msg_tid = m.group("task_id")
        if msg_tid and msg_tid != task_id:
            return None
        from_role = (m.group("from_role") or m.group("from_role2") or "").lower()
        to_role = m.group("to_role").lower()
        tag = (m.group("tag") or "").strip()
        body = body_src if header_src != body_src else header_src[m.end():].strip()

        # User sideband card sent from an external Agent session: treat identically to a human Feishu message.
        if from_role == "user":
            control_cmd = ""
            target = to_role
            clean_body = body
            hm = HUMAN_TARGET_RE.match(body)
            if hm:
                raw_target = hm.group("target").lower()
                rest = hm.group("rest").strip()
                if raw_target in ("help", "status", "pause", "stop", "close", "resume", "new"):
                    control_cmd = raw_target
                    target = "coordinator"
                    clean_body = f"[USER_CONTROL_COMMAND: /{raw_target}] {rest}".strip()
                elif raw_target.startswith("coord"):
                    target = "coordinator"
                    clean_body = rest or body
                elif raw_target in ("worker", "executor"):
                    target = "worker"
                    clean_body = rest or body
                else:
                    target = raw_target
                    clean_body = rest or body
            elif tag.upper().startswith("CMD:/"):
                cand_cmd = tag.split(":/", 1)[1].strip().lower()
                if cand_cmd in ("help", "status", "pause", "stop", "close", "resume", "new"):
                    control_cmd = cand_cmd
                    target = "coordinator"
            if target not in (for_role, "all"):
                return None
            return {
                "message_id": msg.get("message_id", ""),
                "create_time": msg.get("create_time", ""),
                "source": "human",
                "via": "sideband",
                "control_cmd": control_cmd,
                "from_role": "human",
                "sender_name": "User (Agent 旁路)",
                "to_role": target,
                "tag": f"CMD:/{control_cmd}" if control_cmd else (tag or "SIDEBAND"),
                "body": clean_body,
                "raw": body_src,
            }

        if from_role == for_role:
            return None  # Anti-echo
        if is_worker_role(for_role) and from_role == "auditor":
            return None  # Strict authority boundary: Auditor never commands Worker directly

        # Auditor is strictly one-way independent patrol + human-only Q&A:
        # NEVER wake Auditor on Coordinator/Worker agent messages (eliminates Coord <-> Auditor ping-pong).
        # Only Coordinator lifecycle signals pass through for deterministic status sync.
        is_auditor_lifecycle = (
            for_role == "auditor"
            and from_role == "coordinator"
            and tag.upper() in ("PAUSED", "DONE_PAUSED", "NEED_INPUT", "RESUMED", "CLOSING")
        )
        if for_role == "auditor" and not is_auditor_lifecycle:
            return None

        direct_match = to_role in (for_role, "all") or is_auditor_lifecycle
        if not direct_match:
            return None

        return {
            "message_id": msg.get("message_id", ""),
            "create_time": msg.get("create_time", ""),
            "source": "agent",
            "from_role": from_role,
            "to_role": to_role,
            "tag": tag,
            "body": body,
            "raw": body_src,
        }

    # Unframed bot messages are ignored
    if is_bot_sender:
        return None

    # Human message: support /coord, /worker, /auditor, /all, /help, /status, /pause, /stop, /close, /resume (and @ fallback)
    hm = HUMAN_TARGET_RE.match(header_src)
    control_cmd = ""
    if hm:
        raw_target = hm.group("target").lower()
        rest = hm.group("rest").strip()
        if raw_target in ("help", "status", "pause", "stop", "close", "resume", "new"):
            control_cmd = raw_target
            target = "coordinator"
            body = f"[USER_CONTROL_COMMAND: /{raw_target}] {rest}".strip()
        elif raw_target.startswith("coord"):
            target = "coordinator"
            body = rest or header_src
        elif raw_target in ("worker", "executor"):
            target = "worker"
            body = rest or header_src
        else:
            target = raw_target
            body = rest or header_src
    else:
        target = "coordinator"
        body = header_src

    if target not in (for_role, "all"):
        return None
    return {
        "message_id": msg.get("message_id", ""),
        "create_time": msg.get("create_time", ""),
        "source": "human",
        "control_cmd": control_cmd,
        "from_role": "human",
        "sender_name": sender.get("name", sender_id),
        "to_role": target,
        "tag": f"CMD:/{control_cmd}" if control_cmd else "USER",
        "body": body,
        "raw": header_src,
    }


def run_lark_json(argv: list[str], *, check: bool = True, cwd: Path | None = None) -> dict:
    proc = subprocess.run(
        ["lark-cli", *argv],
        env=enriched_env(),
        text=True,
        capture_output=True,
        cwd=cwd,
    )
    out = proc.stdout.strip() or proc.stderr.strip()
    try:
        payload = json.loads(out)
    except ValueError as exc:
        if check:
            raise RuntimeError(f"lark-cli {' '.join(argv)} failed (rc={proc.returncode}): {out[:400]}") from exc
        return {"ok": False, "raw": out, "returncode": proc.returncode}
    if check and (proc.returncode != 0 or not payload.get("ok", False)):
        raise RuntimeError(f"lark-cli {' '.join(argv)} error: {json.dumps(payload, ensure_ascii=False)[:500]}")
    return payload


def run_on_host(host: str, shell_cmd: str, *, input_text: str | None = None, timeout: int = 25) -> subprocess.CompletedProcess[str]:
    if host == current_host_kind():
        return subprocess.run(
            ["/bin/bash", "-lc", shell_cmd],
            input=input_text,
            env=enriched_env(),
            text=True,
            capture_output=True,
            timeout=timeout,
        )
    ssh_flags = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=8"]
    if input_text is None:
        ssh_flags.insert(0, "-n")
    remote_wrapped = 'export PATH="$HOME/.local/bin:$HOME/.npm-global/bin:/usr/local/bin:$PATH"; ' + shell_cmd
    return subprocess.run(
        ["ssh", *ssh_flags, host, remote_wrapped],
        input=input_text,
        env=enriched_env(),
        text=True,
        capture_output=True,
        timeout=timeout,
    )


def preflight_host_role(role_name: str, spec: dict, *, mode: str = "feishu") -> dict:
    if not spec["enabled"]:
        return {"role": role_name, "ok": True, "detail": "disabled (none)"}
    need_feishu = normalize_mode(mode) == "feishu"
    host = spec["host"]
    agent = spec["agent"]
    checks: list[str] = []
    ok = True

    # Check CLI & tmux (and lark-cli only when mode == feishu) on target host
    if agent == "claude-code":
        probe = "claude-proxy --version && lark-cli auth status" if need_feishu else "claude-proxy --version && tmux -V"
        res = run_on_host("mac", probe)
        if res.returncode != 0:
            ok = False
            checks.append(f"claude-proxy probe failed: {(res.stderr or res.stdout).strip()[:200]}")
        else:
            lines = res.stdout.strip().splitlines()
            checks.append(f"claude-proxy={lines[0] if lines else 'ok'}")
            if need_feishu:
                try:
                    st = json.loads("\n".join(lines[1:]))
                    bot_ready = (((st.get("identities") or {}).get("bot") or {}).get("available")) is True
                    checks.append(f"lark_bot={'ready' if bot_ready else 'NOT_READY'}")
                    if not bot_ready:
                        ok = False
                except ValueError:
                    pass
    elif agent == "antigravity":
        if spec["model_route"] == "current-gui" and not need_feishu:
            checks.append(f"antigravity(current-gui)@{host} (frontend coordinator, local bus)")
        else:
            if spec["model_route"] == "agy-cli" or spec["model_route"].startswith("agy-cli:"):
                probe = "agy models && tmux -V && lark-cli auth status" if need_feishu else "agy models && tmux -V"
                res = run_on_host(host, probe, timeout=20)
            else:
                res = run_on_host(host, "lark-cli auth status", timeout=15)
            if res.returncode != 0:
                ok = False
                checks.append(f"agy probe failed on {host}: {(res.stderr or res.stdout).strip()[:220]}")
            else:
                suffix = " + lark-cli ready" if need_feishu else " ready"
                checks.append(f"antigravity({spec['model_route']})@{host}{suffix}")
    elif agent == "codex":
        _, _, res_id, _ = CODEX_ROUTES[spec["model_route"]]
        probe_cmd = "codex --version && tmux -V && lark-cli --version" if need_feishu else "codex --version && tmux -V"
        if res_id == "astra-ida-modelhub":
            probe_cmd += (
                ' && curl -fsS -m 6 https://dataagent-dev-llm.bytedance.net/v1/models '
                '-H "Authorization: Bearer $(cat ~/.config/codex-model-hub/token)" >/dev/null'
            )
        elif res_id != "subscription":
            probe_cmd += (
                f" && python3 ~/.agents/skills/model-resource-registry/scripts/resolve_model.py --probe --id {shlex.quote(res_id)}"
            )
        res = run_on_host(host, probe_cmd, timeout=30)
        if res.returncode != 0:
            ok = False
            checks.append(f"codex/model probe failed on {host}: {(res.stderr or res.stdout).strip()[:240]}")
        else:
            checks.append(f"codex + tmux + model({res_id}=200 OK) on {host}")
        if need_feishu:
            lark_res = run_on_host(host, "lark-cli auth status", timeout=15)
            try:
                st = json.loads(lark_res.stdout.strip())
                bot_ready = (((st.get("identities") or {}).get("bot") or {}).get("available")) is True
            except ValueError:
                bot_ready = False
            if bot_ready:
                checks.append(f"lark_bot@{host}=ready")
            else:
                ok = False
                checks.append(
                    f"lark_bot@{host}=NEEDS_INIT (run `lark-cli config init --app-id {DEFAULT_BOT_APP_ID} --app-secret-stdin` on {host})"
                )

    return {"role": role_name, "host": host, "agent": agent, "ok": ok, "detail": "; ".join(checks)}


def local_inbox_path(task_dir: Path, role: str) -> Path:
    if role not in VALID_ROLES:
        raise ValueError(f"Unknown role: {role}")
    return task_dir / f"inbox-{role}.jsonl"


def local_inbox_cursor_path(task_dir: Path, role: str) -> Path:
    if role not in VALID_ROLES:
        raise ValueError(f"Unknown role: {role}")
    return task_dir / f"inbox-{role}.cursor.json"


def local_role_signal_path(task_dir: Path, role: str) -> Path:
    if not is_valid_role_name(role):
        raise ValueError(f"Unknown role: {role}")
    return task_dir / ("worker-signal.json" if role == "worker" else f"{role}-signal.json")


def read_local_role_signal(task_dir: Path, role: str) -> dict:
    p = local_role_signal_path(task_dir, role)
    if not p.is_file():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def enqueue_local_inbox(
    task_dir: Path,
    to_role: str,
    *,
    from_role: str,
    body: str,
    tag: str = "",
    source: str = "agent",
    reset_session: bool = False,
) -> dict:
    if to_role not in VALID_ROLES:
        raise ValueError(f"Unknown target role: {to_role}")
    task_dir.mkdir(parents=True, exist_ok=True)
    entry = {
        "message_id": f"local_{uuid.uuid4().hex[:12]}",
        "create_time": now_iso(),
        "source": source,
        "from_role": from_role,
        "to_role": to_role,
        "tag": single_line(tag, "tag", empty=True),
        "body": body.strip(),
        "reset_session": bool(reset_session),
    }
    p = local_inbox_path(task_dir, to_role)
    with p.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    return entry


def poll_local_inbox(task_dir: Path, role: str, *, mark_seen: bool = True) -> list[dict]:
    p = local_inbox_path(task_dir, role)
    if not p.is_file():
        return []
    cpath = local_inbox_cursor_path(task_dir, role)
    seen_list: list[str] = []
    if cpath.is_file():
        try:
            seen_list = list((json.loads(cpath.read_text(encoding="utf-8")) or {}).get("seen", []))
        except (OSError, ValueError):
            seen_list = []
    seen_set = set(seen_list)
    items: list[dict] = []
    for raw in p.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line:
            continue
        try:
            evt = json.loads(line)
        except ValueError:
            continue
        if not isinstance(evt, dict):
            continue
        mid = str(evt.get("message_id") or "")
        if not mid or mid in seen_set:
            continue
        seen_list.append(mid)
        seen_set.add(mid)
        items.append(evt)
    if mark_seen and items:
        atomic_write_json(cpath, {"seen": seen_list[-500:]})
    return items


def enqueue_role_inbox_any_host(
    task: dict,
    to_role: str,
    *,
    from_role: str,
    body: str,
    tag: str = "",
    source: str = "agent",
    reset_session: bool = False,
) -> dict:
    manifest = task.get("_manifest") or task
    spec = (manifest.get("roles") or {}).get(to_role) or {}
    if not spec.get("enabled"):
        raise ValueError(f"Role '{to_role}' is disabled in task {task['task_id']}")
    target_host = spec.get("host") or current_host_kind()
    slug = task.get("slug") or manifest.get("initial_slug") or ""

    local_entry: dict | None = None
    if not task.get("_remote_only") and "paths" in task and "dir" in task["paths"]:
        local_entry = enqueue_local_inbox(
            Path(task["paths"]["dir"]),
            to_role,
            from_role=from_role,
            body=body,
            tag=tag,
            source=source,
            reset_session=reset_session,
        )

    if target_host == current_host_kind():
        assert local_entry is not None
        return local_entry

    payload = json.dumps({
        "task_id": task["task_id"],
        "slug": slug,
        "to_role": to_role,
        "from_role": from_role,
        "body": body,
        "tag": tag,
        "source": source,
        "reset_session": bool(reset_session),
    }, ensure_ascii=False)
    py = (
        "import json, pathlib, sys\n"
        f"sys.path.insert(0, str(pathlib.Path.home().resolve() / '.agents/skills/{SKILL_NAME}/scripts'))\n"
        "import a2a_botmux as m\n"
        "d = json.loads(sys.stdin.read())\n"
        "root = m.default_tasks_root()\n"
        "try:\n"
        "    t = m.find_task(root, d['task_id'])\n"
        "    tdir = pathlib.Path(t['paths']['dir'])\n"
        "except SystemExit:\n"
        "    tdir = root / d['slug']\n"
        "entry = m.enqueue_local_inbox(\n"
        "    tdir, d['to_role'], from_role=d['from_role'], body=d['body'],\n"
        "    tag=d['tag'], source=d['source'], reset_session=d['reset_session'],\n"
        ")\n"
        "print(json.dumps(entry, ensure_ascii=False))\n"
    )
    res = run_on_host(target_host, f"python3 -c {shlex.quote(py)}", input_text=payload, timeout=15)
    if res.returncode != 0:
        raise RuntimeError(f"Failed enqueueing inbox on {target_host}: {res.stderr or res.stdout}")
    return json.loads(res.stdout.strip().splitlines()[-1])


def fetch_remote_role_signal(host: str, task_id: str, slug: str, role: str) -> dict:
    py = (
        "import json, pathlib, sys\n"
        "tid, slug, role = sys.argv[1], sys.argv[2], sys.argv[3]\n"
        f"sys.path.insert(0, str(pathlib.Path.home().resolve() / '.agents/skills/{SKILL_NAME}/scripts'))\n"
        "import a2a_botmux as m\n"
        "root = m.default_tasks_root()\n"
        "try:\n"
        "    t = m.find_task(root, tid)\n"
        "    tdir = pathlib.Path(t['paths']['dir'])\n"
        "    sid = ((t['_manifest'].get('roles') or {}).get(role) or {}).get('cli_session_id', '')\n"
        "except SystemExit:\n"
        "    tdir = root / slug\n"
        "    sid = ''\n"
        "sig = m.read_local_role_signal(tdir, role)\n"
        "if sid and not sig.get('session_id'):\n"
        "    sig['session_id'] = sid\n"
        "print(json.dumps(sig, ensure_ascii=False))\n"
    )
    res = run_on_host(host, f"python3 -c {shlex.quote(py)} {shlex.quote(task_id)} {shlex.quote(slug)} {shlex.quote(role)}", timeout=15)
    if res.returncode != 0 or not res.stdout.strip():
        return {}
    try:
        return json.loads(res.stdout.strip().splitlines()[-1])
    except ValueError:
        return {}


def init_task_files_locally(task_dir: Path, manifest: dict) -> None:
    task_dir.mkdir(parents=True, exist_ok=True)
    slug = task_dir.name
    tid = manifest["task_id"]
    created = manifest["created_at"]
    autonomy = manifest["autonomy"]
    local_bus = is_local_mode(manifest)
    bus_label = "模式：`local`（文件总线）" if local_bus else f"飞书群：`{manifest['feishu'].get('chat_id', '')}`"
    if not (task_dir / "decisions.md").exists():
        (task_dir / "decisions.md").write_text(
            f"# 决策记录 · {slug}\n\n"
            f"> `task_id`: `{tid}` ｜ 创建时间：{created} ｜ 授权级别：`{autonomy}` ｜ {bus_label}\n"
            f"> 严格 append-only：仅追加新行，历史行绝不改写。\n\n"
            "| 编号 | 决策主题 | 裁决与验收标准 |\n"
            "| --- | --- | --- |\n",
            encoding="utf-8",
        )
    if not (task_dir / "state.md").exists():
        mode_line = "- `mode`: `local_files`\n" if local_bus else f"- `chat_id`: `{manifest['feishu'].get('chat_id', '')}`\n"
        (task_dir / "state.md").write_text(
            f"# 执行状态检查点 · {slug}\n\n"
            f"- `task_id`: `{tid}`\n"
            f"{mode_line}"
            f"- 最近处理决策：无\n"
            f"- 当前状态：初始化待启动\n",
            encoding="utf-8",
        )
    if not (task_dir / "audit-reports.md").exists():
        (task_dir / "audit-reports.md").write_text(
            f"# 独立审计记录 · {slug}\n\n> `task_id`: `{tid}`\n",
            encoding="utf-8",
        )
    if not (task_dir / "coordinator-log.md").exists():
        (task_dir / "coordinator-log.md").write_text(
            f"# Coordinator 巡检台账 · {slug}\n\n"
            "| 时间 | 执行方 | 本轮核验与风险 | 活跃 MR / CI | 摘要 | 状态 | 新决策 |\n"
            "| --- | --- | --- | --- | --- | --- | --- |\n",
            encoding="utf-8",
        )
    if not local_bus:
        if not (task_dir / "feishu-cursor.json").exists():
            atomic_write_json(task_dir / "feishu-cursor.json", {"seen_by_role": {"coordinator": [], "worker": [], "auditor": []}})
        if not (task_dir / "feishu-chat.jsonl").exists():
            (task_dir / "feishu-chat.jsonl").write_text("", encoding="utf-8")
    atomic_write_json(task_dir / "manifest.json", manifest)


def build_role_specs_from_args(args: argparse.Namespace, task_id: str) -> dict[str, dict]:
    mode = normalize_mode(getattr(args, "mode", "feishu"))
    coord_agent = args.coord_agent
    coord_host = args.coord_host or ("mac" if mode == "local" else "BOE-CN")
    if args.coord_model:
        coord_model = args.coord_model
    elif coord_agent == "antigravity":
        coord_model = "current-gui" if (mode == "local" and coord_host == "mac") else "agy-cli:gemini-4-neon-high"
    else:
        coord_model = ""
    return {
        "coordinator": validate_role_spec(
            "coordinator", coord_agent, coord_host, coord_model, task_id,
            allow_devbox_ferry=args.allow_devbox_ferry,
        ),
        "worker": validate_role_spec(
            "worker", args.worker_agent, args.worker_host, args.worker_model, task_id,
            allow_devbox_ferry=args.allow_devbox_ferry,
        ),
        "auditor": validate_role_spec(
            "auditor", args.auditor_agent, args.auditor_host or "mac", args.auditor_model, task_id,
            allow_devbox_ferry=args.allow_devbox_ferry,
        ),
    }


def render_summon_plan_md(
    name: str,
    task_id: str,
    autonomy: str,
    repos: list[str],
    protected: list[str],
    roles: dict[str, dict],
    preflights: list[dict],
    chat_name: str = "",
    desc: str = "",
    mode: str = "feishu",
) -> str:
    norm_mode = normalize_mode(mode)
    display_chat = chat_name or f"[A2A] {name}"
    bus_desc = (
        "- **协同模式**：`local`（本地/跨机文件总线，不建飞书群；各 CLI 角色全程复用同一 `cli_session_id` `--resume`）"
        if norm_mode == "local"
        else f"- **协同模式**：`feishu`（新建专属私密群 `{display_chat}`，成员：你 `{DEFAULT_OWNER_OPEN_ID}` + `feishucli` bot `{DEFAULT_BOT_APP_ID}`）"
    )
    lines = [
        f"### Task Summon 确认单：`{name}`（预分配 `task_id`: `{task_id}`）",
        bus_desc,
        f"- **任务目录 Slug**：`{name}`",
        f"- **授权级别**：`{autonomy}`",
        f"- **目标仓库**：{', '.join(f'`{r}`' for r in repos) if repos else '（未指定）'}",
        f"- **受保护路径**：{', '.join(f'`{p}`' for p in protected) if protected else '无额外指定'}",
        "- **角色召唤拓扑**：",
    ]
    for idx, rname in enumerate(VALID_ROLES, start=1):
        spec = roles[rname]
        if not spec["enabled"]:
            lines.append(f"  {idx}. **{rname.capitalize()}**：`none`（本次不启用）")
        else:
            sess = f"`tmux {spec['tmux_session']}`" if spec["tmux_session"] else "`current-gui`（当前前端会话）"
            lines.append(
                f"  {idx}. **{rname.capitalize()}**：`{spec['agent']}` @ `{spec['host']}` "
                f"| 路由：`{spec['model_route']}` | 会话：{sess}"
            )
    lines.append("- **开机 Prompt 摘要（开机前供确认）**：")
    coord_spec = roles["coordinator"]
    worker_spec = roles["worker"]
    auditor_spec = roles["auditor"]
    if norm_mode == "local":
        coord_tail = (
            "前端会话直接作为 Coordinator，通过 `append-decision --dispatch` / `dispatch` 驱动并复用 Worker/Auditor 原生 `--resume` 会话"
            if coord_spec.get("model_route") == "current-gui"
            else "15m 静默文件巡检，全程复用单一 `cli_session_id`"
        )
        lines.append(
            f"  - **Coordinator**：加载 `{SKILL_NAME}`（`local` 模式）+ `decision-standards.md` + 对应 `skill-playbooks/<skill>.md`（{coord_tail}）"
        )
    elif not worker_spec.get("enabled"):
        lines.append(
            f"  - **Coordinator（长期常驻总控台模式）**：加载 `{SKILL_NAME}`（飞书语音 ASR + 新消息抢占打断 + `/new` 换新上下文）；"
            "patrol=0m 纯事件驱动，负责文字/语音问答、通过 `list`/`inspect`/`say` 查/联动其他活跃 A2A 任务、"
            "按 Step 0 确认门禁拉起新 A2A 任务，并支持按需 `attach-role` 在本群动态挂载 Worker/Auditor"
        )
    else:
        lines.append(
            f"  - **Coordinator**：加载 `{SKILL_NAME}` + `decision-standards.md` + 对应 `skill-playbooks/<skill>.md`"
            "（沿用业务 Skill 汇报格式，一轮至多 1 张卡片，15m 静默巡检，待拍板/完成自动暂停）"
        )
    if worker_spec.get("enabled"):
        codex_note = "；Codex 决策首句自动注入反过度防御提醒" if worker_spec.get("agent") == "codex" else ""
        lines.append(
            f"  - **Worker**：加载 `{SKILL_NAME}`，仅注入永久不可变红线（`protected_paths` + 6 类不可逆操作，不写死阶段 1 写域），"
            f"全程复用单一 `cli_session_id`（`--resume`），静默写 `state.md` + `worker-signal.json` 交棒{codex_note}"
        )
    if auditor_spec.get("enabled"):
        qa_note = "；统一工程 QA 话术避误拦" if auditor_spec.get("agent") == "claude-code" else ""
        auditor_bus = "写 `audit-reports.md` + `auditor-signal.json`" if norm_mode == "local" else "仅单向发橙卡不与 Coordinator 对话"
        lines.append(
            f"  - **Auditor**：每 15m（首轮 12m）独立只读旁路巡检 Worker 现场与仓库 diff，全程复用单一 `cli_session_id`（`--resume`），"
            f"加载对应 `skill-playbooks/` 巡检清单，{auditor_bus}{qa_note}"
        )
    if worker_spec.get("enabled"):
        lines.append(f"  - **首条 `D-001` 摘要**：{desc or '（请向用户补充本任务拟加载的业务 Skill / playbook 与 D-001 首批执行范围）'}")
    else:
        lines.append(f"  - **群定位摘要**：{desc or '长期常驻 Devbox 总控台（文字/语音随时交互、查询与联动其他 A2A 任务、按确认门禁新建 A2A 任务）'}")
    lines.append("- **Preflight 实时检查**：")
    for pf in preflights:
        badge = "PASS" if pf["ok"] else "WARN/BLOCK"
        lines.append(f"  - `{pf['role']}` [{badge}]: {pf['detail']}")
    return "\n".join(lines)


def cmd_plan(args: argparse.Namespace) -> None:
    mode = normalize_mode(getattr(args, "mode", "feishu"))
    name = sanitize_name(args.name)
    tid = args.task_id or f"t_{uuid.uuid4().hex[:8]}"
    roles = build_role_specs_from_args(args, tid)
    preflights = [] if args.skip_preflight else [preflight_host_role(r, roles[r], mode=mode) for r in VALID_ROLES]
    chat_name = ""
    if mode == "feishu":
        chat_name = single_line(args.chat_name, "chat_name") if getattr(args, "chat_name", "") else f"[A2A] {name}"
        if chat_name and not (chat_name.startswith("[A2A]") or chat_name.upper().startswith("A2A ")):
            chat_name = f"[A2A] {chat_name}"
    md = render_summon_plan_md(
        name, tid, args.autonomy, args.repo, args.protect, roles, preflights, chat_name=chat_name, desc=args.desc, mode=mode
    )
    if args.json:
        print(json.dumps({
            "mode": mode,
            "task_id": tid,
            "name": name,
            "autonomy": args.autonomy,
            "roles": roles,
            "preflights": preflights,
            "markdown": md,
        }, ensure_ascii=False, indent=2))
    else:
        print(md)
    if preflights and not all(p["ok"] for p in preflights) and args.strict_preflight:
        raise SystemExit(2)


def ensure_decision_detail(manifest: dict, detail: str) -> str:
    detail_clean = single_line(detail, "detail")
    worker = (manifest.get("roles") or {}).get("worker") or {}
    if worker.get("agent") == "codex" and not detail_clean.startswith(CODEX_ANTI_DEFENSIVE_PREFIX):
        return f"{CODEX_ANTI_DEFENSIVE_PREFIX} {detail_clean}"
    return detail_clean


def append_decision_row(dec_path: Path, did: str, title: str, detail: str) -> None:
    did_clean = single_line(did, "decision id")
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", did_clean):
        raise ValueError(f"Invalid decision id: {did_clean}")
    title_clean = single_line(title, "title")
    detail_clean = single_line(detail, "detail")
    existing = dec_path.read_text(encoding="utf-8") if dec_path.is_file() else ""
    if re.search(r"^\s*\|\s*" + re.escape(did_clean) + r"\s*\|", existing, re.M):
        raise ValueError(f"Decision ID '{did_clean}' already exists in {dec_path}")
    row = f"| {did_clean} | {title_clean} | {detail_clean} |\n"
    with dec_path.open("a", encoding="utf-8") as fh:
        if existing and not existing.endswith("\n"):
            fh.write("\n")
        fh.write(row)
        fh.flush()
        os.fsync(fh.fileno())


def create_feishu_task_group(chat_name: str, owner_open_id: str, bot_app_id: str) -> dict:
    # Prefer bot creation so it works identically on standalone BOE-CN without user OAuth!
    res = run_lark_json(
        ["im", "+chat-create", "--name", chat_name[:60], "--users", owner_open_id, "--set-bot-manager", "--as", "bot"],
        check=False,
    )
    if res.get("ok") and (res.get("data") or {}).get("chat_id"):
        return res["data"]
    # Fallback to user identity on Mac if bot visibility hit 232043
    res_user = run_lark_json(
        ["im", "+chat-create", "--name", chat_name[:60], "--bots", bot_app_id, "--owner", owner_open_id, "--as", "user"],
        check=True,
    )
    return res_user["data"]


def cmd_summon(args: argparse.Namespace) -> None:
    if not args.yes_user_confirmed:
        raise SystemExit(
            "Refusing to summon without --yes-user-confirmed. Run `plan` first, show the Summon 确认单 to the user, "
            "and pass --yes-user-confirmed only after explicit user approval."
        )
    mode = normalize_mode(getattr(args, "mode", "feishu"))
    local_bus = mode == "local"
    name = sanitize_name(args.name)
    prefix = args.prefix or slug_prefix()
    if not re.fullmatch(r"\d{8}_\d{4}", prefix):
        raise ValueError("Prefix must be YYYYMMDD_HHMM")
    slug = f"{prefix}_{name}" if not name.startswith(prefix + "_") else name
    tid = args.task_id or f"t_{uuid.uuid4().hex[:8]}"
    roles = build_role_specs_from_args(args, tid)

    # Validate all user-supplied fields BEFORE any external side effects
    # (skill sync, Feishu group creation, or remote directory initialization).
    chat_name = ""
    preset_chat_id = ""
    if not local_bus:
        raw_chat_name = single_line(args.chat_name, "chat_name") if getattr(args, "chat_name", "") else ""
        if raw_chat_name:
            chat_name = raw_chat_name if (raw_chat_name.startswith("[A2A]") or raw_chat_name.upper().startswith("A2A ")) else f"[A2A] {raw_chat_name}"
        else:
            chat_name = f"[A2A] {name}"
        preset_chat_id = single_line(args.chat_id, "chat_id") if args.chat_id else ""
    description = single_line(args.desc or name, "description")
    repos = [single_line(r, "repo") for r in (args.repo or [])]
    protected_paths = [single_line(p, "protect") for p in (args.protect or [])]
    cleanup_patterns = list(dict.fromkeys(single_line(p, "cleanup_pattern") for p in (getattr(args, "cleanup_pattern", None) or []) if p.strip()))
    worker_enabled = bool((roles.get("worker") or {}).get("enabled"))
    raw_kind = str(getattr(args, "kind", "") or "").strip().lower()
    task_kind = raw_kind or ("concierge" if (not worker_enabled and not (roles.get("auditor") or {}).get("enabled")) else "task")
    is_persistent = bool(getattr(args, "persistent", False) or task_kind == "concierge")
    raw_driver = str(getattr(args, "bus_driver", "") or "").strip().lower()
    bus_driver = raw_driver or ("legacy" if local_bus else "hub")
    d001_title = single_line(args.d001_title or ("初始化总控台" if task_kind == "concierge" else "初始化任务与阶段 1 执行"), "d001_title")
    d001_detail = ensure_decision_detail({"roles": roles}, args.d001_detail or args.desc or name)

    involved_hosts = {spec["host"] for spec in roles.values() if spec["enabled"] and spec["host"]}
    if "BOE-CN" in involved_hosts and current_host_kind() == "mac" and not args.skip_skill_sync:
        sync_script = SKILL_DIR / "scripts/sync_devbox_skills.py"
        if sync_script.is_file():
            subprocess.run(
                [sys.executable, str(sync_script), "--host", "BOE-CN", "--only", SKILL_NAME, "--only", "model-resource-registry"],
                check=False,
            )

    chat_id = ""
    share_link = ""
    if not local_bus:
        if preset_chat_id:
            chat_id = preset_chat_id
        else:
            chat_data = create_feishu_task_group(chat_name, args.owner_open_id, args.bot_app_id)
            chat_id = chat_data["chat_id"]
            share_link = chat_data.get("share_link", "")

    created = now_iso()
    manifest = {
        "schema_version": 2,
        "kind": task_kind,
        "persistent": is_persistent,
        "bus_driver": bus_driver,
        "mode": manifest_mode_value(mode),
        "task_id": tid,
        "initial_slug": slug,
        "status": "active",
        "autonomy": args.autonomy,
        "description": description,
        "feishu": {
            "chat_id": chat_id,
            "chat_name": chat_name,
            "share_link": share_link,
            "bot_app_id": "" if local_bus else args.bot_app_id,
            "owner_open_id": "" if local_bus else args.owner_open_id,
        },
        "roles": roles,
        "repos": repos,
        "protected_paths": protected_paths,
        "cleanup_patterns": cleanup_patterns,
        "files": dict(DEFAULT_FILES),
        "created_at": created,
        "updated_at": created,
    }

    # Initialize local task directory on current host AND any remote involved host
    local_task_dir = args.root / slug
    init_task_files_locally(local_task_dir, manifest)
    if worker_enabled or args.d001_title or args.d001_detail:
        append_decision_row(local_task_dir / "decisions.md", "D-001", d001_title, d001_detail)

    for host in sorted(involved_hosts):
        if host == current_host_kind():
            continue
        payload = json.dumps({
            "slug": slug,
            "manifest": manifest,
            "write_d001": bool(worker_enabled or args.d001_title or args.d001_detail),
            "d001_title": d001_title,
            "d001_detail": d001_detail,
        })
        remote_init = (
            "import json, pathlib, sys\n"
            f"sys.path.insert(0, str(pathlib.Path.home().resolve() / '.agents/skills/{SKILL_NAME}/scripts'))\n"
            "import a2a_botmux as m\n"
            "d = json.loads(sys.stdin.read())\n"
            "root = m.default_tasks_root()\n"
            "tdir = root / d['slug']\n"
            "m.init_task_files_locally(tdir, d['manifest'])\n"
            "if not m.is_local_mode(d['manifest']):\n"
            "    m.request_status_card_update(tdir)\n"
            "if d.get('write_d001'):\n"
            "    m.append_decision_row(tdir / 'decisions.md', 'D-001', d['d001_title'], d['d001_detail'])\n"
            "print(str(tdir))\n"
        )
        r = run_on_host(host, f"python3 -c {shlex.quote(remote_init)}", input_text=payload, timeout=20)
        if r.returncode != 0:
            raise RuntimeError(f"Failed initializing task dir on {host}: {r.stderr or r.stdout}")

    coord = roles["coordinator"]
    coord_actor = f"{coord['agent']}@{coord['host']}"
    if worker_enabled:
        banner_body = (
            f"**Task Manifest 已建立** (`{tid}` | `{slug}`)\n"
            f"- **模式**：`{manifest['mode']}`\n"
            f"- **授权级别**：`{args.autonomy}`\n"
            f"- **Coordinator**：`{coord['agent']}({coord['model_route']})@{coord['host']}`\n"
            f"- **Worker**：`{roles['worker']['agent']}({roles['worker']['model_route']})@{roles['worker']['host']}` (`{roles['worker']['tmux_session']}`)\n"
            f"- **Auditor**：`{roles['auditor']['agent']}@{roles['auditor']['host'] or '-'}`\n"
            f"- **D-001（{d001_title}）**：{d001_detail}"
        )
    else:
        banner_body = (
            f"**A2A 总控台已就绪** (`{tid}` | `{slug}`)\n"
            f"- **Coordinator**：`{coord['agent']}({coord['model_route']})@{coord['host']}`（常驻事件驱动，`patrol=0m`）\n"
            f"- **支持输入**：直接发文字或**飞书语音**（自动转写并回显，连发新消息可实时打断前轮）\n"
            f"- **常用指令**：`/new` 换新上下文 · `/status` 查状态 · `/help` 查命令；需要时支持按需起新 A2A 任务或在本群动态 `attach-role` 挂载 Worker/Auditor"
        )

    msg_id = ""
    if local_bus:
        if worker_enabled:
            task_ref = find_task(args.root, tid)
            enqueued = enqueue_role_inbox_any_host(
                task_ref,
                "worker",
                from_role="coordinator",
                body=banner_body,
                tag="D-001",
                source="agent",
            )
            msg_id = enqueued.get("message_id", "")
    else:
        sent = send_role_feishu_message(
            chat_id,
            role="coordinator",
            actor_label=coord_actor,
            to_role="worker" if worker_enabled else "user",
            task_id=tid,
            body=banner_body,
            tag="D-001" if worker_enabled else "READY",
        )
        msg_id = (sent.get("data") or {}).get("message_id", "")
        request_status_card_update(local_task_dir)

    # Summon runtime listener:
    # - In `hub` mode: ensure ONE single host-wide `a2a_hub` tmux daemon per involved host (zero per-task tmux sprawl!).
    # - In `legacy` / `local` mode: start per-role tmux sessions as before.
    summoned_tmux: list[dict] = []
    if not args.no_start_tmux:
        if bus_driver == "hub" and not local_bus:
            for host in sorted(involved_hosts):
                if host == "mac" and current_host_kind() != "mac":
                    continue
                info = ensure_hub_running(host)
                summoned_tmux.append({"role": "hub", "host": host, "tmux_session": info["tmux_session"]})
        else:
            for rname, spec in roles.items():
                if not spec.get("enabled") or not spec.get("tmux_session"):
                    continue
                host = spec["host"]
                sess = spec["tmux_session"]
                repo_hint = (args.repo[0] if args.repo else "~")
                tmux_boot = (
                    "set -euo pipefail\n"
                    "HOME_REAL=$(cd ~ && pwd -P)\n"
                    f"TASK_DIR=\"$HOME_REAL/{REPO_REL_TASKS}/{slug}\"\n"
                    f"REPO_RAW={shlex.quote(repo_hint)}\n"
                    "if [ -d \"$REPO_RAW\" ]; then WORK_CWD=$(cd \"$REPO_RAW\" && pwd -P); else WORK_CWD=\"$TASK_DIR\"; fi\n"
                    f"if ! tmux has-session -t {shlex.quote(sess)} 2>/dev/null; then\n"
                    f"  tmux new-session -d -s {shlex.quote(sess)} -n cli -c \"$WORK_CWD\"\n"
                    f"  tmux new-window -t {shlex.quote(sess)} -n bridge -c \"$TASK_DIR\"\n"
                    "fi\n"
                    f"BRIDGE_CMD=\"python3 $HOME_REAL/.agents/skills/{SKILL_NAME}/scripts/role_bridge.py run --task-dir $TASK_DIR --role {rname}\"\n"
                    f"tmux send-keys -t {shlex.quote(sess)}:bridge.0 \"$BRIDGE_CMD\" C-m\n"
                )
                tr = run_on_host(host, tmux_boot, timeout=20)
                if tr.returncode != 0:
                    raise RuntimeError(f"Failed starting tmux session {sess} on {host}: {tr.stderr or tr.stdout}")
                summoned_tmux.append({"role": rname, "host": host, "tmux_session": sess})

    print(json.dumps({
        "ok": True,
        "mode": mode,
        "kind": task_kind,
        "persistent": is_persistent,
        "bus_driver": bus_driver,
        "task_id": tid,
        "slug": slug,
        "chat_id": chat_id,
        "share_link": share_link,
        "initial_message_id": msg_id,
        "summoned_tmux": summoned_tmux,
        "local_task_dir": str(local_task_dir.resolve()),
    }, ensure_ascii=False, indent=2))


def cmd_post(args: argparse.Namespace) -> None:
    task = find_task(args.root, args.query)
    manifest = task["_manifest"]
    chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
    if not chat_id:
        raise SystemExit(f"Task {task['task_id']} has no bound feishu.chat_id")
    role = args.role.lower()
    spec = (manifest.get("roles") or {}).get(role) or {}
    actor = args.actor or f"{spec.get('agent', role)}({spec.get('model_route', '')})@{spec.get('host', current_host_kind())}"

    # Silence noisy worker & worker-sidecar posts in Feishu group when worker & coordinator share the same host
    coord_host = ((manifest.get("roles") or {}).get("coordinator") or {}).get("host", "")
    worker_host = ((manifest.get("roles") or {}).get("worker") or {}).get("host", "")
    if role == "worker" and not args.force_feishu and coord_host and coord_host == worker_host:
        task_dir = Path(task["paths"]["dir"])
        sig_path = task_dir / "worker-signal.json"
        seq = 1
        if sig_path.is_file():
            try:
                seq = int(json.loads(sig_path.read_text(encoding="utf-8")).get("seq", 0)) + 1
            except (OSError, ValueError):
                seq = 1
        # Only wake coordinator via worker-signal when addressed to coordinator (sidecar->worker stays in local log only)
        if args.to in ("coordinator", "all"):
            atomic_write_json(sig_path, {
                "seq": seq,
                "ts": now_iso(),
                "worker_session_id": spec.get("cli_session_id", ""),
                "actor": actor,
                "tag": args.tag or "",
                "summary": args.body[:1200],
            })
        with (task_dir / "worker-turns.log").open("a", encoding="utf-8") as wf:
            wf.write(f"[{now_iso()}] [{actor} -> @{args.to} | {args.tag or '-'}] {args.body}\n")
        print(json.dumps({"ok": True, "suppressed_feishu": True, "local_signal_seq": seq if args.to in ("coordinator", "all") else 0}, ensure_ascii=False))
        return

    sent = send_role_feishu_message(
        chat_id,
        role=role,
        actor_label=actor,
        to_role=args.to,
        task_id=task["task_id"],
        body=args.body,
        tag=args.tag or "",
    )
    msg_id = (sent.get("data") or {}).get("message_id", "")
    entry = {
        "ts": now_iso(),
        "message_id": msg_id,
        "role": role,
        "to": args.to,
        "tag": args.tag or "",
        "text": format_protocol_message(role, actor, args.to, task["task_id"], args.body, tag=args.tag or ""),
    }
    with Path(task["paths"]["chat_transcript"]).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    print(json.dumps({"ok": True, "message_id": msg_id, "chat_id": chat_id}, ensure_ascii=False))


def poll_task_messages(task: dict, for_role: str, *, page_size: int = 20, mark_seen: bool = True, cursor_key: str = "") -> list[dict]:
    manifest = task["_manifest"]
    chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
    bot_app_id = (manifest.get("feishu") or {}).get("bot_app_id", DEFAULT_BOT_APP_ID)
    if not chat_id:
        return []
    ckey = cursor_key or for_role
    cursor_path = Path(task["paths"]["chat_cursor"])
    cursor = {"seen_by_role": {}}
    if cursor_path.is_file():
        try:
            cursor = json.loads(cursor_path.read_text(encoding="utf-8"))
        except ValueError:
            cursor = {"seen_by_role": {}}
    seen_list: list[str] = list((cursor.get("seen_by_role") or {}).get(ckey, []))
    seen_set = set(seen_list)

    resp = run_lark_json(
        ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "desc",
         "--page-size", str(page_size), "--no-reactions", "--as", "user"],
        check=False,
    )
    if not resp.get("ok"):
        resp = run_lark_json(
            ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "desc",
             "--page-size", str(page_size), "--no-reactions", "--as", "bot"]
        )
    raw_msgs = list(reversed((resp.get("data") or {}).get("messages") or []))
    task_dir = Path(task["paths"]["dir"])
    allow_voice_asr = for_role == "coordinator" and ckey != "coordinator_cmd"
    actionable: list[dict] = []
    for m in raw_msgs:
        mid = m.get("message_id", "")
        if not mid or mid in seen_set:
            continue
        seen_list.append(mid)
        seen_set.add(mid)
        voice_res = None
        if allow_voice_asr and not m.get("deleted") and feishu_voice.extract_audio_metadata(m) is not None:
            sender = m.get("sender") or {}
            sender_type = (sender.get("sender_type") or sender.get("id_type") or "").lower()
            sender_id = sender.get("id") or sender.get("open_id") or ""
            is_bot = sender_type == "app" or sender_id == bot_app_id or bool(sender.get("open_bot_id"))
            if not is_bot:
                voice_res = feishu_voice.resolve_audio_message(m, task_dir, env=enriched_env())
        parsed = classify_incoming_message(
            m,
            task_id=task["task_id"],
            for_role=for_role,
            bot_app_id=bot_app_id,
            voice_result=voice_res,
        )
        if parsed is not None:
            actionable.append(parsed)

    if mark_seen:
        cursor.setdefault("seen_by_role", {})[ckey] = seen_list[-500:]
        atomic_write_json(cursor_path, cursor)
    return actionable


def cmd_poll(args: argparse.Namespace) -> None:
    task = find_task(args.root, args.query)
    items = poll_task_messages(task, args.for_role, page_size=args.page_size, mark_seen=not args.peek)
    print(json.dumps(items, ensure_ascii=False, indent=2))


def cmd_append_decision(args: argparse.Namespace) -> None:
    task = find_task(args.root, args.query)
    manifest = task["_manifest"]
    dec_path = Path(task["paths"]["decisions"])
    title_clean = single_line(args.title, "title")
    detail = ensure_decision_detail(manifest, args.detail)
    append_decision_row(dec_path, args.id, title_clean, detail)

    # Mirror decisions.md append to BOE-CN if a remote role lives there
    involved_hosts = {
        (spec or {}).get("host", "")
        for spec in (manifest.get("roles") or {}).values()
        if (spec or {}).get("enabled") and (spec or {}).get("host", "") not in ("", current_host_kind())
    }
    for host in sorted(involved_hosts):
        if host == "mac" and current_host_kind() != "mac":
            continue
        payload = json.dumps({"task_id": task["task_id"], "slug": task["slug"], "id": args.id, "title": title_clean, "detail": detail}, ensure_ascii=False)
        py = (
            "import json, pathlib, sys\n"
            f"sys.path.insert(0, str(pathlib.Path.home().resolve() / '.agents/skills/{SKILL_NAME}/scripts'))\n"
            "import a2a_botmux as m\n"
            "d = json.loads(sys.stdin.read())\n"
            "root = m.default_tasks_root()\n"
            "try:\n"
            "    t = m.find_task(root, d['task_id'])\n"
            "    p = pathlib.Path(t['paths']['decisions'])\n"
            "except SystemExit:\n"
            "    p = root / d['slug'] / 'decisions.md'\n"
            "try:\n"
            "    m.append_decision_row(p, d['id'], d['title'], d['detail'])\n"
            "except ValueError:\n"
            "    pass\n"
        )
        run_on_host(host, f"python3 -c {shlex.quote(py)}", input_text=payload, timeout=15)

    posted_msg_id = ""
    dispatched_msg_id = ""
    body = f"**{args.id} · {title_clean}**\n\n{detail}"
    if args.post_feishu:
        chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
        if chat_id:
            coord = (manifest.get("roles") or {}).get("coordinator") or {}
            actor = f"{coord.get('agent', 'coordinator')}@{coord.get('host', current_host_kind())}"
            sent = send_role_feishu_message(
                chat_id,
                role="coordinator",
                actor_label=actor,
                to_role="worker",
                task_id=task["task_id"],
                body=body,
                tag=args.id,
            )
            posted_msg_id = (sent.get("data") or {}).get("message_id", "")
    if getattr(args, "dispatch", False):
        enqueued = enqueue_role_inbox_any_host(
            task,
            "worker",
            from_role="coordinator",
            body=body,
            tag=args.id,
            source="agent",
            reset_session=bool(getattr(args, "reset_session", False)),
        )
        dispatched_msg_id = enqueued.get("message_id", "")
    print(json.dumps({
        "ok": True,
        "decision_id": args.id,
        "decisions_path": str(dec_path),
        "message_id": posted_msg_id,
        "dispatched_message_id": dispatched_msg_id,
    }, ensure_ascii=False))


def cmd_dispatch(args: argparse.Namespace) -> None:
    """Dispatch a directive/prompt to Worker or Auditor in local (or cross-host) mode, reusing `cli_session_id` (`--resume`)."""
    task = resolve_task_any_host(args.root, args.query, allow_remote=not args.no_remote)
    manifest = task.get("_manifest") or task
    to_role = args.to.lower()
    spec = (manifest.get("roles") or {}).get(to_role) or {}
    if not spec.get("enabled"):
        raise SystemExit(f"Role '{to_role}' is disabled in task {task['task_id']}")

    body = args.body.strip()
    if not body:
        raise ValueError("--body must not be empty")
    if to_role == "worker" and spec.get("agent") == "codex" and args.tag and not body.startswith(CODEX_ANTI_DEFENSIVE_PREFIX):
        # Only prepend the dual guardrail when dispatching formal D-xxx decisions.
        if re.fullmatch(r"D-\d+[A-Za-z0-9_-]*", args.tag.strip()):
            body = f"{CODEX_ANTI_DEFENSIVE_PREFIX} {body}"

    target_host = spec.get("host") or current_host_kind()
    slug = task.get("slug") or manifest.get("initial_slug") or ""

    if args.sync:
        bridge_script = Path(__file__).resolve().parent / "role_bridge.py"
        if target_host == current_host_kind():
            task_dir = Path(task["paths"]["dir"])
            cmd = [
                sys.executable,
                str(bridge_script),
                "turn",
                "--task-dir",
                str(task_dir),
                "--role",
                to_role,
                "--from-role",
                args.from_role,
                "--tag",
                args.tag or "DISPATCH",
                "--body-stdin",
            ]
            if args.reset_session:
                cmd.append("--reset-session")
            proc = subprocess.run(cmd, input=body, text=True, capture_output=True, env=enriched_env(), check=False)
            if proc.returncode != 0:
                raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or f"role_bridge turn exited {proc.returncode}")
            print(proc.stdout.strip())
            return

        reset_flag = " --reset-session" if args.reset_session else ""
        remote_cmd = (
            "set -euo pipefail\n"
            "HOME_REAL=$(cd ~ && pwd -P)\n"
            f"TASK_DIR=\"$HOME_REAL/{REPO_REL_TASKS}/{slug}\"\n"
            f"python3 \"$HOME_REAL/.agents/skills/{SKILL_NAME}/scripts/role_bridge.py\" turn "
            f"--task-dir \"$TASK_DIR\" --role {shlex.quote(to_role)} "
            f"--from-role {shlex.quote(args.from_role)} --tag {shlex.quote(args.tag or 'DISPATCH')} "
            f"--body-stdin{reset_flag}\n"
        )
        proc = run_on_host(target_host, remote_cmd, input_text=body, timeout=max(int(args.timeout or 900), 60))
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or f"remote role_bridge turn exited {proc.returncode}")
        print(proc.stdout.strip())
        return

    # Async dispatch via local/remote file inbox (consumed by persistent tmux role_bridge.py)
    pre_seq = 0
    if args.wait > 0:
        if target_host == current_host_kind() and not task.get("_remote_only"):
            pre_seq = int(read_local_role_signal(Path(task["paths"]["dir"]), to_role).get("seq") or 0)
        else:
            pre_seq = int(fetch_remote_role_signal(target_host, task["task_id"], slug, to_role).get("seq") or 0)

    enqueued = enqueue_role_inbox_any_host(
        task,
        to_role,
        from_role=args.from_role,
        body=body,
        tag=args.tag or "DISPATCH",
        source="human" if args.from_role == "user" else "agent",
        reset_session=bool(args.reset_session),
    )

    result: dict = {
        "ok": True,
        "mode": "local",
        "task_id": task["task_id"],
        "slug": slug,
        "to": to_role,
        "host": target_host,
        "tag": enqueued["tag"],
        "message_id": enqueued["message_id"],
        "reset_session": bool(args.reset_session),
        "existing_session_id": spec.get("cli_session_id", ""),
    }

    if args.wait > 0:
        deadline = time.monotonic() + args.wait
        sig: dict = {}
        while time.monotonic() < deadline:
            time.sleep(2.0)
            if target_host == current_host_kind() and not task.get("_remote_only"):
                cur_sig = read_local_role_signal(Path(task["paths"]["dir"]), to_role)
            else:
                cur_sig = fetch_remote_role_signal(target_host, task["task_id"], slug, to_role)
            if int(cur_sig.get("seq") or 0) > pre_seq:
                sig = cur_sig
                break
        result["waited_seconds"] = args.wait
        result["timed_out"] = not bool(sig)
        result["signal"] = sig

    print(json.dumps(result, ensure_ascii=False, indent=2))


def ensure_hub_running(host: str, *, restart: bool = False) -> dict:
    """Start (or restart) the single host-wide `a2a_hub.py` tmux session on `host`."""
    sess = hub_tmux_session_name()
    stop_block = (
        f"if tmux has-session -t {shlex.quote(sess)} 2>/dev/null; then\n"
        f"  tmux send-keys -t {shlex.quote(sess)}:hub.0 C-c 2>/dev/null || true\n"
        "  sleep 1\n"
        f"  tmux kill-session -t {shlex.quote(sess)} 2>/dev/null || true\n"
        "fi\n"
        if restart
        else ""
    )
    boot = (
        "set -euo pipefail\n"
        "HOME_REAL=$(cd ~ && pwd -P)\n"
        f"TASKS_ROOT=\"$HOME_REAL/{REPO_REL_TASKS}\"\n"
        "mkdir -p \"$TASKS_ROOT\"\n"
        f"{stop_block}"
        f"if ! tmux has-session -t {shlex.quote(sess)} 2>/dev/null; then\n"
        f"  tmux new-session -d -s {shlex.quote(sess)} -n hub -c \"$TASKS_ROOT\"\n"
        f"  HUB_CMD=\"python3 $HOME_REAL/.agents/skills/{SKILL_NAME}/scripts/a2a_hub.py run --root $TASKS_ROOT\"\n"
        f"  tmux send-keys -t {shlex.quote(sess)}:hub.0 \"$HUB_CMD\" C-m\n"
        "  echo STARTED\n"
        "else\n"
        "  echo ALREADY_RUNNING\n"
        "fi\n"
    )
    tr = run_on_host(host, boot, timeout=20)
    if tr.returncode != 0:
        raise RuntimeError(f"Failed starting {sess} on {host}: {tr.stderr or tr.stdout}")
    state_lbl = tr.stdout.strip().splitlines()[-1] if tr.stdout.strip() else "STARTED"
    return {"ok": True, "host": host, "tmux_session": sess, "state": state_lbl}


def cmd_hub(args: argparse.Namespace) -> None:
    host = args.host or current_host_kind()
    sess = hub_tmux_session_name()
    action = args.hub_action
    if action == "start":
        print(json.dumps(ensure_hub_running(host, restart=False), ensure_ascii=False, indent=2))
        return
    if action == "restart":
        print(json.dumps(ensure_hub_running(host, restart=True), ensure_ascii=False, indent=2))
        return
    if action == "stop":
        stop_cmd = (
            f"if tmux has-session -t {shlex.quote(sess)} 2>/dev/null; then "
            f"tmux send-keys -t {shlex.quote(sess)}:hub.0 C-c 2>/dev/null || true; sleep 1; "
            f"tmux kill-session -t {shlex.quote(sess)} 2>/dev/null || true; echo STOPPED; else echo NOT_RUNNING; fi"
        )
        tr = run_on_host(host, stop_cmd, timeout=15)
        st = tr.stdout.strip().splitlines()[-1] if tr.stdout.strip() else "STOPPED"
        print(json.dumps({"ok": True, "host": host, "tmux_session": sess, "state": st}, ensure_ascii=False, indent=2))
        return
    # status
    py = (
        "import json, pathlib, subprocess, sys\n"
        f"sess = {sess!r}\n"
        f"skill = {SKILL_NAME!r}\n"
        "alive = subprocess.run(['tmux', 'has-session', '-t', sess], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0\n"
        "p = pathlib.Path.home().resolve() / "
        f"{REPO_REL_TASKS!r} / f'.hub_status_{{skill}}.json'\n"
        "snap = json.loads(p.read_text(encoding='utf-8')) if p.is_file() else {}\n"
        "print(json.dumps({'ok': True, 'tmux_session': sess, 'tmux_alive': alive, 'status': snap}, ensure_ascii=False))\n"
    )
    tr = run_on_host(host, f"python3 -c {shlex.quote(py)}", timeout=15)
    if tr.returncode != 0:
        raise RuntimeError(f"hub status failed on {host}: {tr.stderr or tr.stdout}")
    data = json.loads(tr.stdout.strip().splitlines()[-1])
    data["host"] = host
    print(json.dumps(data, ensure_ascii=False, indent=2))


def cmd_attach_role(args: argparse.Namespace) -> None:
    """Dynamically attach or detach `worker` / `worker-<name>` / `auditor` on an existing A2A group."""
    task = find_task(args.root, args.query)
    manifest = task["_manifest"]
    rname = args.role.strip().lower()
    if rname == "coordinator" or not is_valid_role_name(rname):
        raise ValueError("attach-role supports --role worker, worker-<name>, or auditor")

    new_spec = validate_role_spec(
        rname,
        args.agent,
        args.host,
        args.model,
        task["task_id"],
        allow_devbox_ferry=bool(getattr(args, "allow_devbox_ferry", False)),
    )
    old_spec = (manifest.get("roles") or {}).get(rname) or {}
    if not new_spec["enabled"] and rname not in VALID_ROLES:
        # Cleanly remove detached dynamic worker-<name> slot
        manifest.setdefault("roles", {}).pop(rname, None)
    else:
        manifest.setdefault("roles", {})[rname] = new_spec
    save_manifest(task)
    if not is_local_mode(manifest):
        request_status_card_update(Path(task["paths"]["dir"]))

    # Mirror updated role spec to BOE-CN when invoked on Mac and BOE-CN holds a task dir
    involved_hosts = {
        (sp or {}).get("host", "")
        for sp in (manifest.get("roles") or {}).values()
        if (sp or {}).get("enabled") and (sp or {}).get("host", "") not in ("", current_host_kind())
    }
    if old_spec.get("host") and old_spec["host"] != current_host_kind():
        involved_hosts.add(old_spec["host"])
    for host in sorted(involved_hosts):
        if host == "mac" and current_host_kind() != "mac":
            continue
        payload = json.dumps({"slug": task["slug"], "manifest": manifest, "role": rname, "spec": new_spec}, ensure_ascii=False)
        py = (
            "import json, pathlib, sys\n"
            f"sys.path.insert(0, str(pathlib.Path.home().resolve() / '.agents/skills/{SKILL_NAME}/scripts'))\n"
            "import a2a_botmux as m\n"
            "d = json.loads(sys.stdin.read())\n"
            "root = m.default_tasks_root()\n"
            "tdir = root / d['slug']\n"
            "if not (tdir / 'manifest.json').is_file():\n"
            "    m.init_task_files_locally(tdir, d['manifest'])\n"
            "else:\n"
            "    cur = json.loads((tdir / 'manifest.json').read_text(encoding='utf-8'))\n"
            "    if not d['spec'].get('enabled') and d['role'] not in m.VALID_ROLES:\n"
            "        cur.setdefault('roles', {}).pop(d['role'], None)\n"
            "    else:\n"
            "        cur.setdefault('roles', {})[d['role']] = d['spec']\n"
            "    m.atomic_write_json(tdir / 'manifest.json', cur)\n"
            "if not m.is_local_mode(d['manifest']):\n"
            "    m.request_status_card_update(tdir)\n"
        )
        run_on_host(host, f"python3 -c {shlex.quote(py)}", input_text=payload, timeout=15)

    started: list[dict] = []
    if is_hub_driver(manifest):
        # Hub mode: zero per-role tmux sessions; just ensure host Hub is alive if enabling
        if new_spec["enabled"] and not args.no_start_tmux and not (new_spec["host"] == "mac" and current_host_kind() != "mac"):
            info = ensure_hub_running(new_spec["host"])
            started.append({"role": "hub", "host": new_spec["host"], "tmux_session": info["tmux_session"]})
    elif not new_spec["enabled"]:
        old_sess = old_spec.get("tmux_session", "")
        old_host = old_spec.get("host", "")
        if old_sess and old_host and not (old_host == "mac" and current_host_kind() != "mac"):
            run_on_host(old_host, f"tmux kill-session -t {shlex.quote(old_sess)} 2>/dev/null || true", timeout=15)
    elif not args.no_start_tmux and new_spec.get("tmux_session"):
        if new_spec["host"] == "mac" and current_host_kind() != "mac":
            raise RuntimeError("Cannot start mac tmux session from BOE-CN; run attach-role on Mac for mac-hosted roles.")
        sub_manifest = dict(manifest)
        sub_manifest["roles"] = {rname: new_spec}
        started = start_role_tmux_sessions(sub_manifest, task["slug"], manifest.get("repos") or [])

    chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
    if chat_id and getattr(args, "post_feishu", False):
        coord = (manifest.get("roles") or {}).get("coordinator") or {}
        actor = f"{coord.get('agent', 'coordinator')}@{coord.get('host', current_host_kind())}"
        body = (
            f"已动态挂载 **{rname}**：`{new_spec['agent']}({new_spec['model_route']})@{new_spec['host']}`"
            if new_spec["enabled"]
            else f"已卸载 **{rname}**（已停用并移出活跃角色）"
        )
        send_role_feishu_message(chat_id, role="coordinator", actor_label=actor, to_role="user", task_id=task["task_id"], body=body, tag="ROLE_UPDATE")

    print(json.dumps({
        "ok": True,
        "task_id": task["task_id"],
        "role": rname,
        "bus_driver": manifest.get("bus_driver", "legacy"),
        "spec": new_spec,
        "started_tmux": started,
    }, ensure_ascii=False, indent=2))


def cmd_bind_session(args: argparse.Namespace) -> None:
    task = find_task(args.root, args.query)
    role = args.role.lower()
    task["_manifest"]["roles"][role]["cli_session_id"] = single_line(args.session_id, "session_id")
    save_manifest(task)
    print(json.dumps(public_view(find_task(args.root, task["task_id"])), ensure_ascii=False, indent=2))


def fetch_remote_tasks(host: str = "BOE-CN") -> list[dict]:
    """Read-only fetch of task public views from a remote host (best-effort)."""
    if host == current_host_kind():
        return []
    py = (
        "import json, pathlib, sys\n"
        f"sys.path.insert(0, str(pathlib.Path.home().resolve() / '.agents/skills/{SKILL_NAME}/scripts'))\n"
        "import a2a_botmux as m\n"
        "print(json.dumps([m.public_view(t) for t in m.load_tasks(m.default_tasks_root())], ensure_ascii=False))\n"
    )
    res = run_on_host(host, f"python3 -c {shlex.quote(py)}", timeout=12)
    if res.returncode != 0 or not res.stdout.strip():
        return []
    try:
        data = json.loads(res.stdout.strip().splitlines()[-1])
        return data if isinstance(data, list) else []
    except ValueError:
        return []


def resolve_task_any_host(root: Path, query: str, *, allow_remote: bool = True) -> dict:
    """Resolve task locally first; if on mac with default root and not found locally, fall back to BOE-CN."""
    try:
        return find_task(root, query)
    except SystemExit as exc:
        if not allow_remote or current_host_kind() != "mac" or root != default_tasks_root():
            raise
        remote_tasks = fetch_remote_tasks("BOE-CN")
        if not remote_tasks:
            raise exc
        q = single_line(query, "Task query")
        exact = [
            t for t in remote_tasks
            if q in {t["task_id"], t["slug"], t["initial_slug"], (t.get("feishu") or {}).get("chat_id", "")}
        ]
        if len(exact) == 1:
            t = exact[0]
            t["_remote_only"] = True
            return t
        ql = q.lower()
        partial = [
            t for t in remote_tasks
            if ql in t["slug"].lower()
            or ql in t["task_id"].lower()
            or ql in str((t.get("feishu") or {}).get("chat_name") or "").lower()
            or ql in str(t.get("description") or "").lower()
        ]
        if len(partial) == 1:
            t = partial[0]
            t["_remote_only"] = True
            return t
        if len(partial) > 1:
            names = ", ".join(f"{t['task_id']} ({t['slug']})" for t in partial)
            raise SystemExit(f"Ambiguous remote task query '{query}': {names}")
        raise exc


def fetch_recent_feishu_messages(chat_id: str, limit: int = 8) -> list[dict]:
    """Fetch and parse latest `limit` messages from the task's Feishu group (chronological)."""
    if not chat_id or limit <= 0:
        return []
    resp = run_lark_json(
        ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "desc",
         "--page-size", str(limit), "--no-reactions", "--as", "user"],
        check=False,
    )
    if not resp.get("ok"):
        resp = run_lark_json(
            ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "desc",
             "--page-size", str(limit), "--no-reactions", "--as", "bot"],
            check=False,
        )
    raw_msgs = list(reversed((resp.get("data") or {}).get("messages") or []))
    parsed: list[dict] = []
    for msg in raw_msgs:
        if msg.get("deleted") or msg.get("msg_type") == "system":
            continue
        header_src, body_src = extract_message_text_for_routing(msg)
        sender = msg.get("sender") or {}
        m = HEADER_RE.match(header_src)
        if m:
            from_role = (m.group("from_role") or m.group("from_role2") or "").lower()
            to_role = m.group("to_role").lower()
            tag = (m.group("tag") or "").strip()
            body = body_src if header_src != body_src else header_src[m.end():].strip()
        else:
            from_role = "human"
            to_role = ""
            tag = ""
            body = body_src or header_src
        parsed.append({
            "message_id": msg.get("message_id", ""),
            "create_time": msg.get("create_time", ""),
            "from_role": from_role,
            "to_role": to_role,
            "tag": tag,
            "sender": sender.get("name") or sender.get("id") or from_role,
            "body": body,
        })
    return parsed


def _tail_text(path: Path, max_lines: int) -> str:
    if max_lines <= 0 or not path.is_file():
        return ""
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    return "\n".join(lines[-max_lines:]).strip()


def _tmux_alive_local(sess: str) -> bool:
    if not sess:
        return False
    return subprocess.run(
        ["tmux", "has-session", "-t", sess],
        env=enriched_env(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    ).returncode == 0


def fetch_remote_inspect_bundle(host: str, task_id: str, slug: str, tail_lines: int) -> dict:
    """Single batched SSH read of authoritative manifest, tmux liveness, and markdown tails on remote host."""
    py = (
        "import json, pathlib, subprocess, sys\n"
        "tid, slug, n = sys.argv[1], sys.argv[2], int(sys.argv[3])\n"
        f"sys.path.insert(0, str(pathlib.Path.home().resolve() / '.agents/skills/{SKILL_NAME}/scripts'))\n"
        "import a2a_botmux as m\n"
        "root = m.default_tasks_root()\n"
        "try:\n"
        "    t = m.find_task(root, tid)\n"
        "except SystemExit:\n"
        "    t = m.find_task(root, slug)\n"
        "tdir = pathlib.Path(t['paths']['dir'])\n"
        "manifest = t['_manifest']\n"
        "tmux_alive = {}\n"
        "for r, spec in (manifest.get('roles') or {}).items():\n"
        "    if (spec or {}).get('enabled') and (spec or {}).get('host') == m.current_host_kind():\n"
        "        sess = spec.get('tmux_session', '')\n"
        "        tmux_alive[r] = m._tmux_alive_local(sess) if sess else None\n"
        "files = {}\n"
        "for k in ('decisions', 'state', 'coordinator_log', 'audit'):\n"
        "    p = pathlib.Path(t['paths'][k])\n"
        "    files[k] = m._tail_text(p, n)\n"
        "print(json.dumps({'manifest': manifest, 'tmux_alive': tmux_alive, 'files': files, 'dir': str(tdir)}, ensure_ascii=False))\n"
    )
    res = run_on_host(host, f"python3 -c {shlex.quote(py)} {shlex.quote(task_id)} {shlex.quote(slug)} {int(tail_lines)}", timeout=15)
    if res.returncode != 0 or not res.stdout.strip():
        return {}
    try:
        return json.loads(res.stdout.strip().splitlines()[-1])
    except ValueError:
        return {}


def cmd_list(args: argparse.Namespace) -> None:
    tasks = load_tasks(args.root)
    if getattr(args, "all_hosts", False) and current_host_kind() == "mac":
        by_id = {t["task_id"]: public_view(t) for t in tasks}
        for rt in fetch_remote_tasks("BOE-CN"):
            tid = rt["task_id"]
            if tid not in by_id:
                rt["remote_only"] = True
                by_id[tid] = rt
            else:
                coord_host = ((rt.get("roles") or {}).get("coordinator") or {}).get("host", "")
                if coord_host == "BOE-CN":
                    by_id[tid]["status"] = rt.get("status", by_id[tid]["status"])
        merged = sorted(by_id.values(), key=lambda x: x.get("slug", ""))
    else:
        merged = [public_view(t) for t in tasks]

    if args.active:
        merged = [t for t in merged if t["status"] == "active"]
    elif args.paused:
        merged = [t for t in merged if t["status"] == "paused"]
    elif args.closed:
        merged = [t for t in merged if t["status"] == "closed"]
    if args.json:
        print(json.dumps(merged, ensure_ascii=False, indent=2))
        return
    if not merged:
        print(f"No matching a2a-botmux tasks under {args.root}")
        return
    for t in merged:
        feishu = t.get("feishu") or {}
        cid = feishu.get("chat_id", "")
        cname = feishu.get("chat_name", "")
        w = (t.get("roles") or {}).get("worker") or {}
        remote_mark = " [BOE-CN only]" if t.get("remote_only") else ""
        bus_col = f"chat={cid[:16]:16s}" if cid else f"mode={'local':16s}"
        title_part = f"  {cname}" if cname else (f"  {t.get('description', '')}" if not cid and t.get("description") else "")
        print(f"{t['task_id']}  [{t['status']:6s}]  {bus_col}  worker={w.get('agent','?')}@{w.get('host','?')}  {t['slug']}{remote_mark}{title_part}")


def cmd_inspect(args: argparse.Namespace) -> None:
    """Zero-LLM sideband progress snapshot across local host, BOE-CN, and recent Feishu messages."""
    task = resolve_task_any_host(args.root, args.query, allow_remote=not args.no_remote)
    manifest = task.get("_manifest") or task
    tid = task["task_id"]
    slug = task["slug"]
    roles = manifest.get("roles") or {}
    local_host = current_host_kind()
    remote_hosts = {
        (spec or {}).get("host", "")
        for spec in roles.values()
        if (spec or {}).get("enabled") and (spec or {}).get("host", "") not in ("", local_host)
    }

    remote_bundle: dict = {}
    if not args.no_remote and "BOE-CN" in remote_hosts and local_host == "mac":
        remote_bundle = fetch_remote_inspect_bundle("BOE-CN", tid, slug, args.lines)

    rem_manifest = remote_bundle.get("manifest") or {}
    coord_host = (roles.get("coordinator") or {}).get("host", local_host)
    worker_host = (roles.get("worker") or {}).get("host", local_host)
    auditor_host = (roles.get("auditor") or {}).get("host", local_host)

    # Merge authoritative status & role cli_session_id / tmux liveness per role's actual host
    eff_status = (rem_manifest.get("status") if coord_host == "BOE-CN" and rem_manifest else manifest.get("status")) or ""
    eff_pause_reason = (rem_manifest.get("pause_reason") if coord_host == "BOE-CN" and rem_manifest else manifest.get("pause_reason")) or ""

    role_views: dict[str, dict] = {}
    for rname in VALID_ROLES:
        spec = dict((roles.get(rname) or {}))
        if not spec.get("enabled"):
            role_views[rname] = {"enabled": False}
            continue
        rhost = spec.get("host", "")
        if rhost == "BOE-CN" and rem_manifest:
            rem_spec = (rem_manifest.get("roles") or {}).get(rname) or {}
            if rem_spec.get("cli_session_id"):
                spec["cli_session_id"] = rem_spec["cli_session_id"]
            tmux_alive = (remote_bundle.get("tmux_alive") or {}).get(rname)
        elif rhost == local_host:
            tmux_alive = _tmux_alive_local(spec.get("tmux_session", "")) if spec.get("tmux_session") else None
        else:
            tmux_alive = None
        role_views[rname] = {
            "enabled": True,
            "agent": spec.get("agent", ""),
            "host": rhost,
            "model_route": spec.get("model_route", ""),
            "tmux_session": spec.get("tmux_session", ""),
            "tmux_alive": tmux_alive,
            "cli_session_id": spec.get("cli_session_id", ""),
        }

    def _pick_file(key: str, owner_host: str) -> str:
        if owner_host == "BOE-CN" and remote_bundle:
            return (remote_bundle.get("files") or {}).get(key, "")
        if not task.get("_remote_only") and "paths" in task and key in task["paths"]:
            return _tail_text(Path(task["paths"][key]), args.lines)
        return (remote_bundle.get("files") or {}).get(key, "")

    files_view = {
        "decisions": _pick_file("decisions", coord_host),
        "state": _pick_file("state", worker_host),
        "coordinator_log": _pick_file("coordinator_log", coord_host),
        "audit": _pick_file("audit", auditor_host) if (roles.get("auditor") or {}).get("enabled") else "",
    }

    feishu = manifest.get("feishu") or {}
    chat_id = feishu.get("chat_id", "")
    local_bus = is_local_mode(manifest)
    recent_msgs = fetch_recent_feishu_messages(chat_id, args.messages) if (chat_id and args.messages > 0) else []
    signals_view: dict[str, dict] = {}
    for rname in ("worker", "auditor"):
        rhost = (roles.get(rname) or {}).get("host", "")
        if not (roles.get(rname) or {}).get("enabled"):
            continue
        if rhost == local_host and not task.get("_remote_only") and "paths" in task:
            sig = read_local_role_signal(Path(task["paths"]["dir"]), rname)
        elif rhost == "BOE-CN" and not args.no_remote and local_host == "mac":
            sig = fetch_remote_role_signal("BOE-CN", tid, slug, rname)
        else:
            sig = {}
        if sig:
            signals_view[rname] = sig

    snapshot = {
        "mode": manifest.get("mode") or ("local_files" if local_bus else "feishu_single_bot"),
        "task_id": tid,
        "slug": slug,
        "status": eff_status,
        "pause_reason": eff_pause_reason,
        "description": manifest.get("description", ""),
        "feishu": {
            "chat_id": chat_id,
            "chat_name": feishu.get("chat_name", ""),
            "share_link": feishu.get("share_link", ""),
        },
        "repos": manifest.get("repos") or [],
        "roles": role_views,
        "files": files_view,
        "signals": signals_view,
        "recent_messages": recent_msgs,
    }
    if args.json:
        print(json.dumps(snapshot, ensure_ascii=False, indent=2))
        return

    st_str = f"{eff_status} ({eff_pause_reason})" if eff_status == "paused" and eff_pause_reason else eff_status
    bus_str = (
        "**Mode**: `local` (file bus, no Feishu group)"
        if local_bus
        else f"**Group**: {feishu.get('chat_name') or '-'} (`{chat_id}`)"
    )
    lines = [
        f"## A2A Task Snapshot: `{tid}` (`{slug}`)",
        f"- **Status**: `{st_str}` | {bus_str}",
    ]
    if manifest.get("description"):
        lines.append(f"- **Description**: {manifest['description']}")
    if manifest.get("repos"):
        lines.append(f"- **Repos**: {', '.join(manifest['repos'])}")
    lines.append("- **Roles**:")
    for rname in VALID_ROLES:
        rv = role_views[rname]
        if not rv.get("enabled"):
            lines.append(f"  - `{rname}`: disabled")
            continue
        alive_s = "alive" if rv["tmux_alive"] is True else ("DOWN" if rv["tmux_alive"] is False else "-")
        lines.append(
            f"  - `{rname}`: `{rv['agent']}({rv['model_route']})@{rv['host']}` | tmux=`{rv['tmux_session'] or '-'}` ({alive_s}) | sid=`{rv['cli_session_id'] or '-'}`"
        )

    for label, key in (
        ("state.md (Worker)", "state"),
        ("decisions.md (Coordinator)", "decisions"),
        ("coordinator-log.md", "coordinator_log"),
        ("audit-reports.md (Auditor)", "audit"),
    ):
        txt = files_view.get(key) or ""
        if txt:
            lines.append(f"\n### {label}\n{txt}")

    if recent_msgs:
        lines.append(f"\n### Recent Feishu Messages (last {len(recent_msgs)})")
        for m in recent_msgs:
            hdr = f"`{m['create_time']}` **{m['from_role'].upper()}**"
            if m["to_role"]:
                hdr += f" → @{m['to_role']}"
            if m["tag"]:
                hdr += f" [{m['tag']}]"
            snippet = m["body"].strip()
            if len(snippet) > 600:
                snippet = snippet[:600] + " ... (truncated)"
            lines.append(f"- {hdr}:\n  {snippet.replace(chr(10), chr(10) + '  ')}")

    print("\n".join(lines))


def find_sideband_replies(messages: list[dict], *, after_message_id: str, expected_roles: set[str], seen_before: set[str] | None = None) -> list[dict]:
    """Extract reply messages posted after `after_message_id` from any role in `expected_roles`."""
    after_msgs: list[dict] = []
    if after_message_id:
        idx = next((i for i, m in enumerate(messages) if m.get("message_id") == after_message_id), -1)
        if idx >= 0:
            after_msgs = messages[idx + 1:]
        elif seen_before is not None:
            after_msgs = [m for m in messages if m.get("message_id") and m.get("message_id") not in seen_before]
    elif seen_before is not None:
        after_msgs = [m for m in messages if m.get("message_id") and m.get("message_id") not in seen_before]
    return [m for m in after_msgs if m.get("from_role") in expected_roles]


def cmd_say(args: argparse.Namespace) -> None:
    """Sideband channel: send a user message/directive/slash-command into a task's Feishu group (or local inbox in local mode)."""
    task = resolve_task_any_host(args.root, args.query, allow_remote=not args.no_remote)
    manifest = task.get("_manifest") or task
    chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
    if not chat_id:
        if is_local_mode(manifest):
            target = args.to
            if target == "all":
                targets = [r for r in ("worker", "auditor") if ((manifest.get("roles") or {}).get(r) or {}).get("enabled")]
            elif target in VALID_ROLES:
                spec = (manifest.get("roles") or {}).get(target) or {}
                if target == "coordinator" and spec.get("model_route") == "current-gui":
                    raise SystemExit(
                        f"Task {task['task_id']} runs in local mode with a frontend current-gui Coordinator; "
                        "use `dispatch --to worker|auditor` or reply directly in the Coordinator window."
                    )
                targets = [target]
            else:
                raise SystemExit(f"Unsupported target '{target}' in local mode")
            sent_entries = [
                enqueue_role_inbox_any_host(
                    task,
                    r,
                    from_role="user",
                    body=args.body.strip(),
                    tag=args.tag.strip() if args.tag else "SIDEBAND",
                    source="human",
                )
                for r in targets
            ]
            print(json.dumps({
                "ok": True,
                "mode": "local",
                "task_id": task["task_id"],
                "slug": task["slug"],
                "targets": targets,
                "enqueued": sent_entries,
            }, ensure_ascii=False, indent=2))
            return
        raise SystemExit(f"Task {task['task_id']} has no bound feishu.chat_id")

    body = args.body.strip()
    if not body:
        raise ValueError("--body must not be empty")

    target = args.to
    tag = args.tag.strip() if args.tag else "SIDEBAND"
    # Auto-recognize slash commands when user writes e.g. `--body "/status"` or `--body "/pause"`
    hm = HUMAN_TARGET_RE.match(body)
    if hm and hm.group("target").lower() in ("help", "status", "pause", "stop", "close", "resume"):
        cmd_name = hm.group("target").lower()
        target = "coordinator"
        tag = f"CMD:/{cmd_name}"

    pre_ids: set[str] = set()
    if args.wait > 0:
        pre_ids = {m["message_id"] for m in fetch_recent_feishu_messages(chat_id, 10) if m.get("message_id")}

    sent = send_role_feishu_message(
        chat_id,
        role="user",
        actor_label="Agent 旁路",
        to_role=target,
        task_id=task["task_id"],
        body=body,
        tag=tag,
    )
    sent_mid = (sent.get("data") or {}).get("message_id", "")

    result: dict = {
        "ok": True,
        "task_id": task["task_id"],
        "slug": task["slug"],
        "chat_id": chat_id,
        "to": target,
        "tag": tag,
        "message_id": sent_mid,
    }

    if args.wait > 0:
        expected_roles = set(VALID_ROLES) if target == "all" else {target}
        deadline = time.monotonic() + args.wait
        replies: list[dict] = []
        while time.monotonic() < deadline:
            time.sleep(3.0)
            recent = fetch_recent_feishu_messages(chat_id, 15)
            replies = find_sideband_replies(
                recent, after_message_id=sent_mid, expected_roles=expected_roles, seen_before=pre_ids
            )
            if replies:
                break
        result["waited_seconds"] = args.wait
        result["timed_out"] = not bool(replies)
        result["replies"] = replies

    print(json.dumps(result, ensure_ascii=False, indent=2))


def cmd_resolve(args: argparse.Namespace) -> None:
    task = find_task(args.root, args.query)
    if args.field:
        val = task["paths"].get(args.field) if args.field in task["paths"] else task.get(args.field)
        if val is None:
            raise SystemExit(f"Unknown field: {args.field}")
        print(val if isinstance(val, str) else json.dumps(val, ensure_ascii=False))
        return
    print(json.dumps(public_view(task), ensure_ascii=False, indent=2))


def start_role_tmux_sessions(manifest: dict, slug: str, repos: list[str]) -> list[dict]:
    summoned_tmux: list[dict] = []
    roles = manifest.get("roles") or {}
    repo_hint = repos[0] if repos else "~"
    for rname in VALID_ROLES:
        spec = roles.get(rname) or {}
        if not spec.get("enabled") or not spec.get("tmux_session"):
            continue
        host = spec["host"]
        sess = spec["tmux_session"]
        tmux_boot = (
            "set -euo pipefail\n"
            "HOME_REAL=$(cd ~ && pwd -P)\n"
            f"TASK_DIR=\"$HOME_REAL/{REPO_REL_TASKS}/{slug}\"\n"
            f"REPO_RAW={shlex.quote(repo_hint)}\n"
            "if [ -d \"$REPO_RAW\" ]; then WORK_CWD=$(cd \"$REPO_RAW\" && pwd -P); else WORK_CWD=\"$TASK_DIR\"; fi\n"
            f"if ! tmux has-session -t {shlex.quote(sess)} 2>/dev/null; then\n"
            f"  tmux new-session -d -s {shlex.quote(sess)} -n cli -c \"$WORK_CWD\"\n"
            f"  tmux new-window -t {shlex.quote(sess)} -n bridge -c \"$TASK_DIR\"\n"
            "fi\n"
            f"BRIDGE_CMD=\"python3 $HOME_REAL/.agents/skills/{SKILL_NAME}/scripts/role_bridge.py run --task-dir $TASK_DIR --role {rname}\"\n"
            f"tmux send-keys -t {shlex.quote(sess)}:bridge.0 C-c 2>/dev/null || true\n"
            "sleep 0.5\n"
            f"tmux send-keys -t {shlex.quote(sess)}:bridge.0 \"$BRIDGE_CMD\" C-m\n"
        )
        tr = run_on_host(host, tmux_boot, timeout=20)
        if tr.returncode != 0:
            raise RuntimeError(f"Failed starting tmux session {sess} on {host}: {tr.stderr or tr.stdout}")
        summoned_tmux.append({"role": rname, "host": host, "tmux_session": sess})
    return summoned_tmux


def cmd_set_status(args: argparse.Namespace, status: str) -> None:
    with registry_lock(args.root):
        task = find_task(args.root, args.query)
        manifest = task["_manifest"]
        manifest["status"] = status
        manifest["pause_reason"] = ""
        save_manifest(task)
    if not is_local_mode(manifest):
        task_dir = Path(task["paths"]["dir"])
        request_status_card_update(task_dir)
        if status == "active":
            sync_task_chat_name_solved(task_dir, args.root, solved=False)
    # Mirror status to reachable remote hosts (mac -> BOE-CN via SSH; BOE-CN -> mac syncs via Feishu PAUSED/RESUMED card)
    for rname, spec in (manifest.get("roles") or {}).items():
        host = (spec or {}).get("host", "")
        if host and host != current_host_kind() and host != "mac":
            sync_st = (
                "import json, pathlib, sys\n"
                f"p = pathlib.Path.home().resolve() / {REPO_REL_TASKS!r} / sys.argv[1] / 'manifest.json'\n"
                "if p.is_file():\n"
                "    d = json.loads(p.read_text(encoding='utf-8'))\n"
                "    d['status'] = sys.argv[2]\n"
                "    d['pause_reason'] = ''\n"
                "    p.write_text(json.dumps(d, ensure_ascii=False, indent=2) + '\\n', encoding='utf-8')\n"
                "    (p.parent / 'status-card-dirty').touch()\n"
            )
            run_on_host(host, f"python3 -c {shlex.quote(sync_st)} {shlex.quote(task['slug'])} {shlex.quote(status)}", timeout=15)
    restarted: list[dict] = []
    if status == "active" and getattr(args, "restart_tmux", False):
        restarted = start_role_tmux_sessions(manifest, task["slug"], manifest.get("repos") or [])
    print(json.dumps({"ok": True, "task_id": task["task_id"], "status": status, "restarted_tmux": restarted}, ensure_ascii=False, indent=2))


def export_full_chat_transcript(task_dir: Path, chat_id: str) -> int:
    if not chat_id:
        return 0
    resp = run_lark_json(
        ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "asc", "--page-all", "--page-limit", "20", "--no-reactions", "--as", "user"],
        check=False,
    )
    if not resp.get("ok"):
        resp = run_lark_json(
            ["im", "+chat-messages-list", "--chat-id", chat_id, "--order", "asc", "--page-all", "--page-limit", "20", "--no-reactions", "--as", "bot"],
            check=False,
        )
    msgs = ((resp.get("data") or {}).get("messages")) or []
    jsonl_path = task_dir / "feishu-chat.jsonl"
    md_path = task_dir / "feishu-chat.md"
    with jsonl_path.open("w", encoding="utf-8") as jf, md_path.open("w", encoding="utf-8") as mf:
        mf.write(f"# Feishu Chat Transcript · `{chat_id}`\n\n")
        for m in msgs:
            mid = m.get("message_id", "")
            content_md = m.get("content", "")
            if feishu_voice.extract_audio_metadata(m) is not None and mid:
                cached_vr = feishu_voice.load_cached_transcript(task_dir, mid)
                if cached_vr and cached_vr.get("ok") and cached_vr.get("text"):
                    m = dict(m)
                    m["voice_transcript"] = cached_vr["text"]
                    dur_lbl = cached_vr.get("duration_label") or ""
                    dur_suffix = f" ({dur_lbl})" if dur_lbl else ""
                    content_md = f"{content_md}\n\n> 🎤 语音转写{dur_suffix}：{cached_vr['text']}"
            jf.write(json.dumps(m, ensure_ascii=False) + "\n")
            sender = (m.get("sender") or {}).get("name") or (m.get("sender") or {}).get("id") or "unknown"
            mf.write(f"### `{m.get('create_time', '')}` · {sender} (`{mid}`)\n\n{content_md}\n\n---\n\n")
    return len(msgs)


GENERIC_JUNK_PATTERNS = ("tmp", "cache")
SKIP_JUNK_WALK_DIRS = (".git", "worktrees")


def _matches_junk_pattern(name: str, rel_posix: str, patterns: tuple[str, ...]) -> bool:
    for pat in patterns:
        clean = pat.strip().strip("/")
        if not clean:
            continue
        if "/" in clean:
            if fnmatch.fnmatch(rel_posix, clean) or fnmatch.fnmatch(rel_posix, f"*/{clean}"):
                return True
        elif fnmatch.fnmatch(name, clean):
            return True
    return False


def effective_cleanup_patterns(manifest: dict | None, extra_patterns: list[str] | tuple[str, ...] = ()) -> tuple[str, ...]:
    merged: list[str] = list(GENERIC_JUNK_PATTERNS)
    if manifest:
        for pat in manifest.get("cleanup_patterns") or []:
            if isinstance(pat, str) and pat.strip():
                merged.append(pat.strip())
    for pat in extra_patterns or ():
        if isinstance(pat, str) and pat.strip():
            merged.append(pat.strip())
    return tuple(dict.fromkeys(merged))


def _rmtree_force(path: Path) -> None:
    """Remove a directory tree even when Go/tool caches leave read-only files/dirs."""
    import stat

    def _on_error(func, p, exc_info):
        try:
            os.chmod(os.path.dirname(p), stat.S_IRWXU)
        except OSError:
            pass
        try:
            os.chmod(p, stat.S_IRWXU)
        except OSError:
            pass
        func(p)

    shutil.rmtree(path, onerror=_on_error)


def clean_task_runtime_junk(task_dir: Path, extra_patterns: list[str] | tuple[str, ...] = ()) -> list[str]:
    """Recursively remove generic + playbook-declared ephemeral junk inside a task dir.

    Skips `.git` and `worktrees` subtrees so source checkouts are never mutated.
    """
    patterns = tuple(dict.fromkeys([*GENERIC_JUNK_PATTERNS, *(p.strip() for p in (extra_patterns or ()) if p and p.strip())]))
    removed: list[str] = []
    if not task_dir.is_dir():
        return removed
    for dirpath, dirnames, filenames in os.walk(task_dir, topdown=True, followlinks=False):
        cur = Path(dirpath)
        kept_dirs: list[str] = []
        for dname in list(dirnames):
            if dname in SKIP_JUNK_WALK_DIRS:
                continue
            p = cur / dname
            rel_posix = p.relative_to(task_dir).as_posix()
            if _matches_junk_pattern(dname, rel_posix, patterns):
                if p.is_symlink():
                    p.unlink()
                elif p.is_dir():
                    _rmtree_force(p)
                removed.append(rel_posix)
                continue
            if not p.is_symlink():
                kept_dirs.append(dname)
        dirnames[:] = kept_dirs

        for fname in filenames:
            p = cur / fname
            rel_posix = p.relative_to(task_dir).as_posix()
            if _matches_junk_pattern(fname, rel_posix, patterns):
                if p.is_file() or p.is_symlink():
                    p.unlink()
                    removed.append(rel_posix)
    return removed


def prune_task_worktrees(task_dir: Path, *, force: bool = False) -> tuple[list[str], list[dict[str, str]]]:
    """Safely remove clean linked git worktrees inside `<task_dir>/worktrees/`."""
    wt_root = task_dir / "worktrees"
    removed: list[str] = []
    skipped: list[dict[str, str]] = []
    if not wt_root.is_dir() or wt_root.is_symlink():
        return removed, skipped

    for child in sorted(wt_root.iterdir()):
        rel = child.relative_to(task_dir).as_posix()
        if child.is_symlink() or not child.is_dir():
            continue
        dot_git = child / ".git"
        if not dot_git.is_file():
            skipped.append({"path": rel, "reason": "not_linked_git_worktree"})
            continue
        status_proc = subprocess.run(
            ["git", "-C", str(child), "status", "--porcelain"],
            capture_output=True,
            text=True,
        )
        if status_proc.returncode != 0:
            skipped.append({"path": rel, "reason": "git_status_failed"})
            continue
        if status_proc.stdout.strip() and not force:
            skipped.append({"path": rel, "reason": "dirty_uncommitted_changes"})
            continue
        common_proc = subprocess.run(
            ["git", "-C", str(child), "rev-parse", "--git-common-dir"],
            capture_output=True,
            text=True,
        )
        if common_proc.returncode != 0:
            skipped.append({"path": rel, "reason": "git_common_dir_failed"})
            continue
        common_dir = Path(common_proc.stdout.strip())
        if not common_dir.is_absolute():
            common_dir = (child / common_dir).resolve()
        rm_cmd = ["git", f"--git-dir={common_dir}", "worktree", "remove"]
        if force:
            rm_cmd.append("--force")
        rm_cmd.append(str(child))
        rm_proc = subprocess.run(rm_cmd, capture_output=True, text=True)
        if rm_proc.returncode == 0:
            removed.append(rel)
        else:
            skipped.append({"path": rel, "reason": (rm_proc.stderr or rm_proc.stdout or "worktree_remove_failed").strip()[:160]})

    try:
        if wt_root.is_dir() and not any(wt_root.iterdir()):
            wt_root.rmdir()
    except OSError:
        pass
    return removed, skipped


def clear_safe_caches() -> list[str]:
    home = Path.home()
    host = current_host_kind()
    if host == "mac":
        candidates = (
            "Library/Caches/go-build",
            "Library/Caches/goimports",
            "Library/Caches/com.microsoft.VSCode.ShipIt",
            "Library/Caches/Codex",
            ".cache/pip",
            ".cache/uv",
        )
    else:
        candidates = (
            ".cache/pip",
            ".cache/uv",
            ".cache/go-build",
        )
    cleaned: list[str] = []
    for rel in candidates:
        cp = home / rel
        if cp.is_dir() and not cp.is_symlink():
            shutil.rmtree(cp, ignore_errors=True)
            cleaned.append(rel)
    return cleaned


def _run_remote_devbox_cleanup(task_id: str, patterns: tuple[str, ...], *, prune_worktrees: bool, safe_caches: bool) -> dict | None:
    if current_host_kind() != "mac":
        return None
    cmd_parts = [
        "python3",
        f"~/.agents/skills/{SKILL_NAME}/scripts/a2a_botmux.py",
        "cleanup",
        shlex.quote(task_id),
    ]
    for pat in patterns:
        if pat not in GENERIC_JUNK_PATTERNS:
            cmd_parts.extend(["--extra-pattern", shlex.quote(pat)])
    if prune_worktrees:
        cmd_parts.append("--prune-worktrees")
    if safe_caches:
        cmd_parts.append("--safe-caches")
    proc = run_on_host("BOE-CN", " ".join(cmd_parts), timeout=120)
    if proc.returncode != 0:
        return {"ok": False, "error": (proc.stderr or proc.stdout).strip()[:300]}
    try:
        return json.loads(proc.stdout.strip())
    except json.JSONDecodeError:
        return {"ok": True, "raw": proc.stdout.strip()[:300]}


def cmd_cleanup(args: argparse.Namespace) -> None:
    task = find_task(args.root, args.query)
    task_dir = Path(task["paths"]["dir"])
    manifest = task["_manifest"]
    patterns = effective_cleanup_patterns(manifest, getattr(args, "extra_pattern", None) or ())
    removed = clean_task_runtime_junk(task_dir, extra_patterns=patterns)
    removed_worktrees: list[str] = []
    skipped_worktrees: list[dict[str, str]] = []
    if getattr(args, "prune_worktrees", False):
        removed_worktrees, skipped_worktrees = prune_task_worktrees(task_dir)
    safe_cleaned: list[str] = clear_safe_caches() if args.safe_caches else []
    remote_result: dict | None = None
    if getattr(args, "all_hosts", False) and current_host_kind() == "mac":
        remote_result = _run_remote_devbox_cleanup(
            task["task_id"],
            patterns,
            prune_worktrees=bool(getattr(args, "prune_worktrees", False)),
            safe_caches=bool(args.safe_caches),
        )
    if removed or removed_worktrees or safe_cleaned:
        state_path = Path(task["paths"]["state"])
        receipt = (
            f"- [{now_iso()}] cleanup: removed={len(removed)} items, "
            f"worktrees={len(removed_worktrees)}, safe_caches={len(safe_cleaned)}\n"
        )
        with state_path.open("a", encoding="utf-8") as fh:
            fh.write(receipt)
    payload = {
        "ok": True,
        "task_id": task["task_id"],
        "patterns": list(patterns),
        "removed": removed,
        "removed_worktrees": removed_worktrees,
        "skipped_worktrees": skipped_worktrees,
        "safe_caches": safe_cleaned,
    }
    if remote_result is not None:
        payload["remote_boe_cn"] = remote_result
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def cmd_close(args: argparse.Namespace) -> None:
    task = find_task(args.root, args.query)
    task_dir = Path(task["paths"]["dir"])
    manifest = task["_manifest"]
    chat_id = (manifest.get("feishu") or {}).get("chat_id", "")
    patterns = effective_cleanup_patterns(manifest, getattr(args, "extra_pattern", None) or ())
    keep_worktrees = bool(getattr(args, "keep_worktrees", False))

    # 1. Clean generic + playbook-declared ephemeral junk and clean task worktrees locally
    removed_junk = clean_task_runtime_junk(task_dir, extra_patterns=patterns)
    removed_worktrees: list[str] = []
    skipped_worktrees: list[dict[str, str]] = []
    if not keep_worktrees:
        removed_worktrees, skipped_worktrees = prune_task_worktrees(task_dir)

    # 2. Export Feishu group chat history before closing
    exported_count = export_full_chat_transcript(task_dir, chat_id)

    # 3. Mark closed locally
    with registry_lock(args.root):
        task = find_task(args.root, args.query)
        manifest = task["_manifest"]
        manifest["status"] = "closed"
        manifest["pause_reason"] = ""
        save_manifest(task)
    if not is_local_mode(manifest):
        request_status_card_update(task_dir)
        sync_task_chat_name_solved(task_dir, args.root)
        manifest = find_task(args.root, args.query)["_manifest"]

    # 4. Stop role tmux sessions cleanly across hosts if requested
    stopped_tmux: list[str] = []
    if args.kill_tmux:
        for rname, spec in (manifest.get("roles") or {}).items():
            sess = (spec or {}).get("tmux_session", "")
            host = (spec or {}).get("host", "")
            if sess and host:
                if host == "mac" and current_host_kind() != "mac":
                    # BOE-CN cannot reverse-SSH to mac; Mac exits cleanly via Feishu CLOSING broadcast card
                    continue
                stop_cmd = (
                    f"if tmux has-session -t {shlex.quote(sess)} 2>/dev/null; then "
                    f"tmux send-keys -t {shlex.quote(sess)}:bridge.0 C-c 2>/dev/null || true; "
                    f"tmux send-keys -t {shlex.quote(sess)}:cli.0 C-c 2>/dev/null || true; "
                    f"sleep 1; tmux kill-session -t {shlex.quote(sess)} 2>/dev/null || true; fi"
                )
                run_on_host(host, stop_cmd, timeout=15)
                stopped_tmux.append(f"{sess}@{host}")

    # 5. Run remote cleanup + worktree pruning on BOE-CN and consolidate Mac task dir into BOE-CN archive
    remote_cleanup: dict | None = None
    merged_to = ""
    involved_hosts = {
        (spec or {}).get("host", "")
        for spec in (manifest.get("roles") or {}).values()
        if (spec or {}).get("enabled") and (spec or {}).get("host", "")
    }
    should_merge_devbox = args.merge_to_devbox and (not is_local_mode(manifest) or "BOE-CN" in involved_hosts)
    if should_merge_devbox and current_host_kind() == "mac":
        probe = run_on_host("BOE-CN", "pwd -P")
        if probe.returncode == 0:
            remote_home = probe.stdout.strip().splitlines()[-1]
            remote_target = f"{remote_home}/{REPO_REL_TASKS}/{task['slug']}/"
            run_on_host("BOE-CN", f"mkdir -p {shlex.quote(remote_target)}")
            remote_cleanup = _run_remote_devbox_cleanup(
                task["task_id"],
                patterns,
                prune_worktrees=not keep_worktrees,
                safe_caches=False,
            )
            # Exclude stubs for roles that actually ran on BOE-CN so BOE-CN's authoritative files win, plus --update (-u)
            rsync_excludes = [
                "--exclude=.git",
                "--exclude=worktrees",
                "--exclude=feishu-cursor.json",
                *(f"--exclude={pat.strip().strip('/')}" for pat in patterns if pat.strip()),
            ]
            roles_cfg = manifest.get("roles") or {}
            if (roles_cfg.get("coordinator") or {}).get("host") == "BOE-CN":
                rsync_excludes.extend(["--exclude=decisions.md", "--exclude=coordinator-log.md"])
            if (roles_cfg.get("worker") or {}).get("host") == "BOE-CN":
                rsync_excludes.append("--exclude=state.md")
            if (roles_cfg.get("auditor") or {}).get("host") == "BOE-CN":
                rsync_excludes.append("--exclude=audit-reports.md")
            # Merge cli_session_id + closed status onto BOE-CN manifest atomically instead of blind overwrite
            rsync_excludes.append("--exclude=manifest.json")
            subprocess.run(
                ["rsync", "-azu", *rsync_excludes, f"{task_dir}/", f"BOE-CN:{remote_target}"],
                env=enriched_env(),
                check=True,
            )
            remote_close_py = (
                "import json, pathlib, sys\n"
                "p = pathlib.Path(sys.argv[1]) / 'manifest.json'\n"
                "mac_m = json.loads(sys.stdin.read())\n"
                "if p.is_file():\n"
                "    rem_m = json.loads(p.read_text(encoding='utf-8'))\n"
                "    rem_m['status'] = 'closed'\n"
                "    rem_m['updated_at'] = mac_m['updated_at']\n"
                "    for r, spec in mac_m.get('roles', {}).items():\n"
                "        if spec.get('cli_session_id') and not rem_m.get('roles', {}).get(r, {}).get('cli_session_id'):\n"
                "            rem_m['roles'][r]['cli_session_id'] = spec['cli_session_id']\n"
                "    p.write_text(json.dumps(rem_m, ensure_ascii=False, indent=2) + '\\n', encoding='utf-8')\n"
                "else:\n"
                "    p.write_text(json.dumps(mac_m, ensure_ascii=False, indent=2) + '\\n', encoding='utf-8')\n"
            )
            run_on_host(
                "BOE-CN",
                f"python3 -c {shlex.quote(remote_close_py)} {shlex.quote(remote_target)}",
                input_text=json.dumps(manifest, ensure_ascii=False),
            )
            merged_to = f"BOE-CN:{remote_target}"

    print(json.dumps({
        "ok": True,
        "task_id": task["task_id"],
        "status": "closed",
        "patterns": list(patterns),
        "removed_junk": removed_junk,
        "removed_worktrees": removed_worktrees,
        "skipped_worktrees": skipped_worktrees,
        "remote_cleanup": remote_cleanup,
        "exported_messages": exported_count,
        "stopped_tmux": stopped_tmux,
        "merged_to": merged_to,
    }, ensure_ascii=False, indent=2))


def add_topology_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument("--mode", choices=VALID_MODES, default="feishu", help="Coordination mode: feishu (default, dedicated Feishu group) or local (file bus + frontend Coordinator, no Feishu group).")
    p.add_argument("--kind", choices=("", "task", "concierge"), default="", help="Optional room kind ('concierge' auto-selected when worker=none & auditor=none).")
    p.add_argument("--persistent", action="store_true", help="Mark room as long-lived persistent (disables in-chat /stop accidental shutdown).")
    p.add_argument("--bus-driver", choices=("", "hub", "legacy"), default="", help="Feishu listener driver: 'hub' (default: single host-wide WebSocket Hub) or 'legacy' (per-role tmux bridge).")
    p.add_argument("--repo", action="append", default=[], help="Target repo/worktree path (repeatable).")
    p.add_argument("--protect", action="append", default=[], help="Protected path (repeatable).")
    p.add_argument("--cleanup-pattern", action="append", default=[], help="Skill-specific ephemeral junk pattern stored in manifest.json for recursive cleanup/close (repeatable).")
    p.add_argument("--autonomy", choices=VALID_AUTONOMY, default="branch_and_mr")
    p.add_argument("--desc", default="", help="One-line task summary.")
    p.add_argument("--task-id", default="", help="Optional explicit task_id (t_...).")
    p.add_argument("--coord-agent", default="antigravity", choices=("antigravity", "codex", "claude-code"))
    p.add_argument("--coord-host", default="", choices=("", *VALID_HOSTS), help="Coordinator host (default: BOE-CN in feishu mode, mac in local mode).")
    p.add_argument("--coord-model", default="", help="Model route for coordinator (default: agy-cli:gemini-4-neon-high in feishu mode, current-gui in local mode).")
    p.add_argument("--worker-agent", default="codex", choices=VALID_AGENTS)
    p.add_argument("--worker-host", default="BOE-CN", choices=VALID_HOSTS)
    p.add_argument("--worker-model", default="codex-modelhub", help="Model route for worker (default: codex-modelhub; e.g. seed-astra, ferry-astra).")
    p.add_argument("--auditor-agent", default="claude-code", choices=VALID_AGENTS)
    p.add_argument("--auditor-host", default="mac", choices=VALID_HOSTS)
    p.add_argument("--auditor-model", default="claude-proxy:opus", help="Model route for auditor (default: claude-proxy:opus).")
    p.add_argument("--allow-devbox-ferry", action="store_true", help="Allow ferry route on BOE-CN when local ferry runs there.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage Feishu-group Agent-to-Agent tasks across Mac and BOE-CN.")
    parser.add_argument("--root", type=Path, default=default_tasks_root(), help="Local tasks root directory.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_artifact = sub.add_parser("publish-artifact", help="Publish a report/file to Feishu Drive A2A artifacts/YYYY-MM-DD and return its URL.")
    p_artifact.add_argument("file", type=Path, help="Local artifact (.md imports as a cloud document; other files upload as-is).")
    p_artifact.add_argument("--name", default="", help="Cloud document title or uploaded filename.")
    p_artifact.add_argument("--date", type=date.fromisoformat, default=None, help="Archive date YYYY-MM-DD (default: local date).")

    p_plan = sub.add_parser("plan", help="Step 0 pre-summon topology validation & preflight confirmation card (read-only).")
    p_plan.add_argument("name", help="Task short slug.")
    p_plan.add_argument("--chat-name", default="", help="Chinese Feishu group title (auto-prefixed with '[A2A] ').")
    add_topology_flags(p_plan)
    p_plan.add_argument("--skip-preflight", action="store_true", help="Skip live SSH/model preflight probes.")
    p_plan.add_argument("--strict-preflight", action="store_true", help="Exit non-zero if any preflight check warns/fails.")
    p_plan.add_argument("--json", action="store_true")

    p_sum = sub.add_parser("summon", help="Create Feishu group, initialize local/remote task dirs, and launch role tmux sessions.")
    p_sum.add_argument("name", help="Task short slug.")
    p_sum.add_argument("--chat-name", default="", help="Chinese Feishu group title (auto-prefixed with '[A2A] ').")
    add_topology_flags(p_sum)
    p_sum.add_argument("--prefix", default="", help="Optional YYYYMMDD_HHMM override.")
    p_sum.add_argument("--yes-user-confirmed", action="store_true", help="Required confirmation gate after user approves `plan`.")
    p_sum.add_argument("--chat-id", default="", help="Bind an existing Feishu chat_id instead of creating a new group.")
    p_sum.add_argument("--bot-app-id", default=DEFAULT_BOT_APP_ID)
    p_sum.add_argument("--owner-open-id", default=DEFAULT_OWNER_OPEN_ID)
    p_sum.add_argument("--d001-title", default="")
    p_sum.add_argument("--d001-detail", default="")
    p_sum.add_argument("--skip-skill-sync", action="store_true")
    p_sum.add_argument("--no-start-tmux", action="store_true")

    p_post = sub.add_parser("post", help="Send a structured role message to the task's Feishu group.")
    p_post.add_argument("query", help="task_id, slug, or chat_id.")
    p_post.add_argument("--role", required=True, choices=VALID_ROLES)
    p_post.add_argument("--to", required=True, choices=("coordinator", "worker", "auditor", "user", "all"))
    p_post.add_argument("--tag", default="", help="Optional tag such as D-002 or BLOCKED.")
    p_post.add_argument("--actor", default="", help="Optional actor label override.")
    p_post.add_argument("--body", required=True, help="Markdown message body.")
    p_post.add_argument("--force-feishu", action="store_true", help="Force posting to Feishu even for same-host worker.")

    p_poll = sub.add_parser("poll", help="Poll unread actionable Feishu group messages for a specific role.")
    p_poll.add_argument("query", help="task_id, slug, or chat_id.")
    p_poll.add_argument("--for-role", required=True, choices=VALID_ROLES)
    p_poll.add_argument("--page-size", type=int, default=20)
    p_poll.add_argument("--peek", action="store_true", help="Do not advance seen cursor.")

    p_dec = sub.add_parser("append-decision", help="Append a decision to decisions.md and optionally post to Feishu or dispatch to local inbox.")
    p_dec.add_argument("query")
    p_dec.add_argument("--id", required=True)
    p_dec.add_argument("--title", required=True)
    p_dec.add_argument("--detail", required=True)
    p_dec.add_argument("--post-feishu", action="store_true")
    p_dec.add_argument("--dispatch", action="store_true", help="Enqueue this decision directly to worker's local/remote file inbox (for local mode).")
    p_dec.add_argument("--reset-session", action="store_true", help="When used with --dispatch, archive worker's previous cli_session_id and start fresh.")

    p_disp = sub.add_parser("dispatch", help="Send a prompt/directive to Worker or Auditor via local/cross-host bus, reusing `cli_session_id` (`--resume`).")
    p_disp.add_argument("query", help="task_id, slug, or description keyword.")
    p_disp.add_argument("--to", default="worker", choices=VALID_ROLES, help="Target role (default: worker).")
    p_disp.add_argument("--from-role", default="coordinator", choices=("coordinator", "user"), help="Sender label (default: coordinator).")
    p_disp.add_argument("--tag", default="DISPATCH", help="Optional tag such as D-002 or AUDIT.")
    p_disp.add_argument("--body", required=True, help="Directive or follow-up prompt body.")
    p_disp.add_argument("--reset-session", action="store_true", help="Archive the role's current cli_session_id and start a fresh session instead of --resume.")
    p_disp.add_argument("--sync", action="store_true", help="Execute one turn directly on the target host (reusing cli_session_id via --resume) and return JSON reply.")
    p_disp.add_argument("--timeout", type=int, default=900, help="Timeout in seconds for remote --sync execution (default: 900).")
    p_disp.add_argument("--wait", nargs="?", const=90, type=int, default=0, help="In async mode, wait up to N seconds for target role's signal file seq to advance.")
    p_disp.add_argument("--no-remote", action="store_true", help="Skip BOE-CN task lookup fallback.")

    p_bind = sub.add_parser("bind-session", help="Record or update persistent cli_session_id for a role.")
    p_bind.add_argument("query")
    p_bind.add_argument("--role", required=True, choices=VALID_ROLES)
    p_bind.add_argument("session_id")

    p_att = sub.add_parser("attach-role", help="Dynamically attach or detach worker / worker-<name> / auditor on an existing A2A group.")
    p_att.add_argument("query")
    p_att.add_argument("--role", required=True, help="Role ID: worker, worker-<name> (e.g. worker-1, worker-fe), or auditor.")
    p_att.add_argument("--agent", required=True, choices=VALID_AGENTS)
    p_att.add_argument("--host", default="BOE-CN", choices=VALID_HOSTS)
    p_att.add_argument("--model", default="")
    p_att.add_argument("--allow-devbox-ferry", action="store_true")
    p_att.add_argument("--no-start-tmux", action="store_true")
    p_att.add_argument("--post-feishu", action="store_true")

    p_hub = sub.add_parser("hub", help="Manage the single host-wide A2A WebSocket Hub daemon (start/status/restart/stop).")
    p_hub.add_argument("hub_action", choices=("start", "status", "restart", "stop"))
    p_hub.add_argument("--host", default="", choices=("", *VALID_HOSTS), help="Target host (default: current host).")

    p_list = sub.add_parser("list", help="List tasks under local root (or across Mac + BOE-CN with --all-hosts).")
    g = p_list.add_mutually_exclusive_group()
    g.add_argument("--active", action="store_true")
    g.add_argument("--paused", action="store_true")
    g.add_argument("--closed", action="store_true")
    p_list.add_argument("--all-hosts", action="store_true", help="Merge tasks from BOE-CN when running on Mac.")
    p_list.add_argument("--json", action="store_true")

    p_insp = sub.add_parser("inspect", help="Read-only cross-host progress snapshot (manifest, state/decisions/logs, recent Feishu messages).")
    p_insp.add_argument("query", help="task_id, slug, chat_id, or Chinese group title / description keyword.")
    p_insp.add_argument("--messages", type=int, default=8, help="Number of recent Feishu group messages to include (0 to skip).")
    p_insp.add_argument("--lines", type=int, default=30, help="Tail lines per task markdown file.")
    p_insp.add_argument("--no-remote", action="store_true", help="Skip SSH reads to BOE-CN.")
    p_insp.add_argument("--json", action="store_true")

    p_say = sub.add_parser("say", aliases=["send"], help="Sideband channel: send a user question/directive/slash-command into the task's Feishu group.")
    p_say.add_argument("query", help="task_id, slug, chat_id, or Chinese group title / description keyword.")
    p_say.add_argument("--to", default="coordinator", choices=("coordinator", "worker", "auditor", "all"), help="Target role (default: coordinator).")
    p_say.add_argument("--body", required=True, help="Message, directive, or slash command (e.g. /status, /pause).")
    p_say.add_argument("--tag", default="SIDEBAND", help="Optional card badge tag (default: SIDEBAND).")
    p_say.add_argument("--wait", nargs="?", const=90, type=int, default=0, help="Wait up to N seconds for the target role's Feishu reply card (default 90s when flag given).")
    p_say.add_argument("--no-remote", action="store_true", help="Skip BOE-CN task lookup fallback.")

    p_res = sub.add_parser("resolve", help="Resolve task metadata/paths dynamically (rename-safe).")
    p_res.add_argument("query")
    p_res.add_argument("--field", default="")

    p_pause = sub.add_parser("pause", help="Pause task polling/patrols across hosts.")
    p_pause.add_argument("query")

    p_resume = sub.add_parser("resume", help="Resume a paused or closed task (preserving saved cli_session_id).")
    p_resume.add_argument("query")
    p_resume.add_argument("--restart-tmux", action="store_true", help="Also recreate/restart role tmux sessions on their hosts.")

    p_clean = sub.add_parser("cleanup", help="Recursively remove generic + playbook-declared ephemeral junk (and optional clean worktrees / safe caches).")
    p_clean.add_argument("query")
    p_clean.add_argument("--extra-pattern", action="append", default=[], help="Extra junk dir/file glob pattern from active skill playbook (repeatable).")
    p_clean.add_argument("--prune-worktrees", action="store_true", help="Remove clean linked git worktrees under `<task_dir>/worktrees/`.")
    p_clean.add_argument("--safe-caches", action="store_true", help="Also clear whitelisted rebuildable host caches (Mac or BOE-CN).")
    p_clean.add_argument("--all-hosts", action="store_true", help="When run on Mac, also run the same cleanup on BOE-CN.")

    p_close = sub.add_parser("close", help="Clean ephemeral junk & clean worktrees, export chat transcript, consolidate archive onto BOE-CN, and close task.")
    p_close.add_argument("query")
    p_close.add_argument("--extra-pattern", action="append", default=[], help="Extra junk dir/file glob pattern from active skill playbook (repeatable).")
    p_close.add_argument("--keep-worktrees", action="store_true", help="Do not prune clean linked git worktrees under `<task_dir>/worktrees/`.")
    p_close.add_argument("--merge-to-devbox", action="store_true", default=True)
    p_close.add_argument("--no-merge-to-devbox", dest="merge_to_devbox", action="store_false")
    p_close.add_argument("--kill-tmux", action="store_true")

    p_vp = sub.add_parser("voice-probe", help="Probe ffmpeg/Opus decoder and live Feishu speech_to_text API readiness.")
    p_vp.add_argument("--all-hosts", action="store_true", help="Also run probe on BOE-CN when invoked on Mac.")

    p_ta = sub.add_parser("transcribe-audio", help="Decode and transcribe a local audio file or Feishu audio message via Feishu speech_to_text.")
    p_ta.add_argument("audio_file", nargs="?", default="", help="Local audio file path (opus/ogg/mp3/wav/m4a/aiff).")
    p_ta.add_argument("--message-id", default="", help="Feishu message_id (om_xxx) to download and transcribe.")
    p_ta.add_argument("--file-key", default="", help="Feishu audio file_key (file_xxx), required with --message-id.")
    p_ta.add_argument("--engine-type", default="16k_auto", help="Feishu ASR engine_type (default: 16k_auto).")

    args = parser.parse_args()
    args.root = args.root.expanduser().resolve()
    try:
        if args.cmd == "publish-artifact":
            from a2a.artifacts import publish_artifact

            result = publish_artifact(args.file, root=args.root, name=args.name, archive_date=args.date)
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return
        if args.cmd == "hub":
            cmd_hub(args)
            return
        if args.cmd == "voice-probe":
            res = {"host": current_host_kind(), **feishu_voice.probe_feishu_voice(env=enriched_env())}
            if args.all_hosts and current_host_kind() == "mac":
                remote_cmd = f"python3 ~/.agents/skills/{SKILL_NAME}/scripts/a2a_botmux.py voice-probe"
                r = run_on_host("BOE-CN", remote_cmd, timeout=45)
                try:
                    remote_res = json.loads(r.stdout.strip())
                except ValueError:
                    remote_res = {"ok": False, "host": "BOE-CN", "error": (r.stderr or r.stdout).strip()[:400]}
                out = {"ok": bool(res.get("ok") and remote_res.get("ok")), "hosts": {"mac": res, "BOE-CN": remote_res}}
                print(json.dumps(out, ensure_ascii=False, indent=2))
                if not out["ok"]:
                    raise SystemExit(1)
                return
            print(json.dumps(res, ensure_ascii=False, indent=2))
            if not res.get("ok"):
                raise SystemExit(1)
            return
        if args.cmd == "transcribe-audio":
            if args.message_id:
                if not args.file_key:
                    raise ValueError("--file-key is required when --message-id is set")
                with tempfile.TemporaryDirectory(prefix="a2a-voice-") as td:
                    audio_p = feishu_voice.download_feishu_audio(args.message_id, args.file_key, Path(td), env=enriched_env())
                    res = feishu_voice.transcribe_audio_file(
                        audio_p, file_id_seed=args.message_id, engine_type=args.engine_type, env=enriched_env()
                    )
            elif args.audio_file:
                res = feishu_voice.transcribe_audio_file(
                    Path(args.audio_file).expanduser().resolve(), engine_type=args.engine_type, env=enriched_env()
                )
            else:
                raise ValueError("Provide an audio_file path or --message-id + --file-key")
            print(json.dumps(res, ensure_ascii=False, indent=2))
            if not res.get("ok"):
                raise SystemExit(1)
            return
        if args.cmd == "plan":
            cmd_plan(args)
            return
        if args.cmd == "inspect":
            cmd_inspect(args)
            return
        if args.cmd in ("say", "send"):
            cmd_say(args)
            return
        if args.cmd == "list":
            cmd_list(args)
            return
        if args.cmd == "dispatch":
            cmd_dispatch(args)
            return
        if args.cmd in ("pause", "resume"):
            cmd_set_status(args, "paused" if args.cmd == "pause" else "active")
            return
        if args.cmd == "close":
            cmd_close(args)
            return
        with registry_lock(args.root):
            if args.cmd == "summon":
                cmd_summon(args)
            elif args.cmd == "post":
                cmd_post(args)
            elif args.cmd == "poll":
                cmd_poll(args)
            elif args.cmd == "append-decision":
                cmd_append_decision(args)
            elif args.cmd == "bind-session":
                cmd_bind_session(args)
            elif args.cmd == "attach-role":
                cmd_attach_role(args)
            elif args.cmd == "resolve":
                cmd_resolve(args)
            elif args.cmd == "cleanup":
                cmd_cleanup(args)
    except (OSError, ValueError, RuntimeError) as exc:
        raise SystemExit(f"a2a-botmux: {exc}") from exc


if __name__ == "__main__":
    main()
