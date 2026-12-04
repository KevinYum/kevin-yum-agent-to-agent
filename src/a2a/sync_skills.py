#!/usr/bin/env python3
"""Sync portable global skills from Mac ~/.agents/skills to BOE-CN Devbox.

- Copies only `portable_skills` (excluding `mac_only_exclude` and broken Mac symlinks).
- Rebuilds `repo_linked_skills` symlinks on BOE-CN pointing to real /data00/home/... repo paths.
- Wires relative symlinks (`../../.agents/skills/<name>`) inside BOE-CN ~/.codex/skills/.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shlex
import subprocess
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILL_ROOT = REPO_ROOT / "skills/agent-to-agent"
DEFAULT_PROFILE = SKILL_ROOT / "references/devbox-skill-profile.json"
DEFAULT_SRC = Path.home() / ".agents/skills"


def run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, text=True, capture_output=True, check=check)


def load_profile(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    overlap = set(data.get("portable_skills", [])) & set(data.get("mac_only_exclude", []))
    if overlap:
        raise ValueError(f"Skills present in both portable_skills and mac_only_exclude: {sorted(overlap)}")
    return data


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync portable skills from Mac to BOE-CN Devbox.")
    parser.add_argument("--host", default="BOE-CN", help="SSH host alias for Devbox (default: BOE-CN).")
    parser.add_argument("--profile", type=Path, default=DEFAULT_PROFILE, help="Skill profile JSON.")
    parser.add_argument("--src", type=Path, default=DEFAULT_SRC, help="Local source ~/.agents/skills directory.")
    parser.add_argument("--only", action="append", default=[], help="Sync only specific skill(s) (repeatable).")
    parser.add_argument("--include-credentials", action="store_true",
                        help="Also sync model-resource-registry/credentials.local.json (chmod 600).")
    parser.add_argument("--dry-run", action="store_true", help="Print actions without mutating remote host.")
    args = parser.parse_args()

    profile = load_profile(args.profile)
    mac_only = set(profile.get("mac_only_exclude", []))
    portable = list(profile.get("portable_skills", []))
    repo_linked: dict[str, list[str]] = profile.get("repo_linked_skills", {})

    if args.only:
        requested = set(args.only)
        blocked = requested & mac_only
        if blocked:
            raise SystemExit(f"Refusing to sync mac-only skill(s) to {args.host}: {sorted(blocked)}")
        portable = [s for s in portable if s in requested]
        repo_linked = {k: v for k, v in repo_linked.items() if k in requested}

    src_root = args.src.expanduser().resolve()
    to_sync: list[Path] = []
    skipped_missing: list[str] = []
    for name in portable:
        candidate = src_root / name
        if candidate.is_symlink():
            # Never copy Mac host symlinks verbatim; resolve only if inside src_root, else treat as repo-linked.
            target = candidate.resolve()
            if not target.exists():
                skipped_missing.append(name)
                continue
        if not candidate.is_dir():
            skipped_missing.append(name)
            continue
        to_sync.append(candidate)

    summary = {
        "host": args.host,
        "dry_run": args.dry_run,
        "portable_count": len(to_sync),
        "portable": [p.name for p in to_sync],
        "repo_linked_candidates": sorted(repo_linked),
        "excluded_mac_only": sorted(mac_only),
        "skipped_missing_locally": skipped_missing,
    }
    if args.dry_run:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return

    # 1. Ensure remote base directories exist on realpath home
    probe = run(["ssh", "-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", args.host,
                 "mkdir -p ~/.agents/skills ~/.codex/skills && pwd -P"])
    remote_home = probe.stdout.strip().splitlines()[-1]

    # 2. Rsync portable skill directories in one batch (excluding local secrets unless requested, and pycache/.DS_Store)
    if to_sync:
        rsync_cmd = [
            "rsync", "-az", "--delete",
            "--exclude=.DS_Store",
            "--exclude=__pycache__",
            "--exclude=*.pyc",
        ]
        if not args.include_credentials:
            rsync_cmd.append("--exclude=credentials.local.json")
        rsync_cmd.extend(str(p) for p in to_sync)
        rsync_cmd.append(f"{args.host}:{remote_home}/.agents/skills/")
        run(rsync_cmd)

    # 3. Remote cleanup of mac-only exclusions, rebuild repo_linked symlinks, and wire ~/.codex/skills symlinks
    remote_payload = json.dumps({
        "remote_home": remote_home,
        "mac_only": sorted(mac_only),
        "repo_linked": repo_linked,
        "include_credentials": args.include_credentials,
    })
    remote_py = (
        "import json, os, pathlib, shutil, sys\n"
        "cfg = json.loads(sys.stdin.read())\n"
        "home = pathlib.Path(cfg['remote_home'])\n"
        "agents_dir = home / '.agents/skills'\n"
        "codex_dir = home / '.codex/skills'\n"
        "for bad in cfg['mac_only']:\n"
        "    for base in (agents_dir, codex_dir):\n"
        "        p = base / bad\n"
        "        if p.is_symlink() or p.is_file(): p.unlink()\n"
        "        elif p.is_dir(): shutil.rmtree(p)\n"
        "linked = {}\n"
        "for name, rel_candidates in cfg['repo_linked'].items():\n"
        "    dest = agents_dir / name\n"
        "    chosen = None\n"
        "    for rel in rel_candidates:\n"
        "        cand = (home / rel).resolve()\n"
        "        if (cand / 'SKILL.md').is_file():\n"
        "            chosen = cand\n"
        "            break\n"
        "    if chosen is not None:\n"
        "        if dest.is_symlink() or dest.is_file(): dest.unlink()\n"
        "        elif dest.is_dir(): shutil.rmtree(dest)\n"
        "        dest.symlink_to(chosen)\n"
        "        linked[name] = str(chosen)\n"
        "cred = agents_dir / 'model-resource-registry/credentials.local.json'\n"
        "if cred.is_file():\n"
        "    cred.chmod(0o600)\n"
        "wired = []\n"
        "for entry in sorted(agents_dir.iterdir()):\n"
        "    if entry.name.startswith('.'): continue\n"
        "    if not (entry / 'SKILL.md').is_file(): continue\n"
        "    link = codex_dir / entry.name\n"
        "    rel_target = pathlib.Path('../../.agents/skills') / entry.name\n"
        "    if link.is_symlink():\n"
        "        if os.readlink(link) != str(rel_target):\n"
        "            link.unlink()\n"
        "            link.symlink_to(rel_target)\n"
        "    elif not link.exists():\n"
        "        link.symlink_to(rel_target)\n"
        "    wired.append(entry.name)\n"
        "print(json.dumps({'remote_home': str(home), 'repo_linked_active': linked, 'codex_wired_count': len(wired)}, ensure_ascii=False))\n"
    )
    res = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", args.host, f"python3 -c {shlex.quote(remote_py)}"],
        input=remote_payload,
        text=True,
        capture_output=True,
        check=True,
    )
    remote_info = json.loads(res.stdout.strip().splitlines()[-1])
    summary["remote_result"] = remote_info
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
