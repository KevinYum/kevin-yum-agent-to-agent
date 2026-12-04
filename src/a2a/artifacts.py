"""Publish user-facing artifacts into dated Feishu Drive folders."""
from __future__ import annotations

from datetime import date
import json
from pathlib import Path

from a2a import botmux as core


def find_or_create_folder(name: str, parent_token: str = "") -> str:
    args = ["drive", "files", "list", "--as", "user", "--page-size", "200"]
    if parent_token:
        args.extend(["--folder-token", parent_token])
    page_token = ""
    while True:
        page_args = args + (["--page-token", page_token] if page_token else [])
        data = core.run_lark_json(page_args)["data"]
        for item in data.get("files", []):
            if item["type"] == "folder" and item["name"] == name:
                return item["token"]
        if not data.get("has_more"):
            break
        page_token = data["next_page_token"]

    args = ["drive", "+create-folder", "--as", "user", "--name", name]
    if parent_token:
        args.extend(["--folder-token", parent_token])
    return core.run_lark_json(args)["data"]["folder_token"]


def publish_artifact(
    source: Path,
    *,
    root: Path,
    name: str = "",
    archive_date: date | None = None,
) -> dict:
    source = source.expanduser().resolve()
    if not source.is_file():
        raise FileNotFoundError(source)
    day = (archive_date or date.today()).isoformat()
    cache_path = root / ".artifact-folders.json"
    cache = json.loads(cache_path.read_text(encoding="utf-8")) if cache_path.exists() else {}
    if not cache.get("folder_token"):
        cache["folder_token"] = find_or_create_folder("A2A 产物")
        core.atomic_write_json(cache_path, cache)
    folders = cache.setdefault("dates", {})
    if day not in folders:
        folders[day] = find_or_create_folder(day, cache["folder_token"])
        core.atomic_write_json(cache_path, cache)

    is_markdown = source.suffix.lower() == ".md"
    title = name or (source.stem if is_markdown else source.name)
    args = [
        "drive", "+import" if is_markdown else "+upload",
        "--as", "user", "--file", f"./{source.name}",
        "--folder-token", folders[day], "--name", title,
    ]
    if is_markdown:
        args.extend(["--type", "docx"])
    data = core.run_lark_json(args, cwd=source.parent)["data"]
    if data.get("ready") is False:
        raise RuntimeError(
            f"Artifact import is still pending (ticket={data.get('ticket', '')}); "
            f"continue with: {data.get('next_command', '')}"
        )
    result = data.get("result") or data
    token = result.get("token") or result.get("file_token")
    artifact_type = "docx" if is_markdown else "file"
    url = result.get("url") or (f"https://www.feishu.cn/{artifact_type}/{token}" if token else "")
    if not url:
        raise RuntimeError(f"Artifact publication returned no URL: {json.dumps(data, ensure_ascii=False)}")
    return {
        "ok": True,
        "name": title,
        "type": artifact_type,
        "url": url,
        "token": token,
        "folder_token": folders[day],
        "archive_path": f"A2A 产物/{day}/",
    }
