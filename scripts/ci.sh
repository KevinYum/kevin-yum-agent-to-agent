#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$REPO_ROOT"

echo "[CI 1/5] Python syntax compile check"
python3 -m py_compile src/a2a/*.py skills/agent-to-agent/scripts/*.py tests/*.py

echo "[CI 2/5] Skill metadata & thin-shim integrity"
python3 - <<'PY'
import json
from pathlib import Path

root = Path(".")
skill_md = (root / "skills/agent-to-agent/SKILL.md").read_text(encoding="utf-8")
assert "name: agent-to-agent\n" in skill_md, "SKILL.md must declare `name: agent-to-agent`"

prof = json.loads((root / "skills/agent-to-agent/references/devbox-skill-profile.json").read_text(encoding="utf-8"))
overlap = set(prof.get("portable_skills", [])) & set(prof.get("mac_only_exclude", []))
assert not overlap, f"Skill profile overlap: {overlap}"
assert "agent-to-agent" in (prof.get("repo_linked_skills") or {}), "agent-to-agent missing from repo_linked_skills"

for shim in sorted((root / "skills/agent-to-agent/scripts").glob("*.py")):
    lines = shim.read_text(encoding="utf-8").splitlines()
    assert len(lines) <= 30, f"Skill script {shim} is not a thin shim ({len(lines)} lines)"
print("skill integrity OK")
PY

echo "[CI 3/5] Secret & runtime hygiene check"
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  TRACKED_TASKS="$(git ls-files tasks/)"
  if [ -n "$TRACKED_TASKS" ]; then
    echo "FAIL: tasks/ files must never be tracked by git: $TRACKED_TASKS" >&2
    exit 1
  fi
  python3 - <<'PY'
import re, subprocess, sys

patterns = [
    ("private_key", re.compile(r"BEGIN (?:OPENSSH|RSA|EC) PRIVATE KEY")),
    ("ark_key", re.compile(r"\bark-[0-9a-f]{20,}\b")),
    ("openai_sk", re.compile(r"\bsk-[A-Za-z0-9]{20,}\b")),
]
files = subprocess.check_output(["git", "ls-files"], text=True).splitlines()
for f in files:
    if f == "scripts/ci.sh":
        continue
    try:
        text = open(f, encoding="utf-8", errors="ignore").read()
    except OSError:
        continue
    for label, rx in patterns:
        if rx.search(text):
            print(f"FAIL: potential secret ({label}) found in tracked file: {f}", file=sys.stderr)
            sys.exit(1)
print(f"hygiene OK ({len(files)} tracked files scanned)")
PY
fi

echo "[CI 4/5] Offline unit test suite"
PYTHONPATH="$REPO_ROOT/src" python3 -m unittest discover -s "$REPO_ROOT/tests" -p "test_*.py" -v

echo "[CI 5/5] CLI thin-shim smoke check"
python3 "$REPO_ROOT/skills/agent-to-agent/scripts/a2a.py" --help >/dev/null
python3 "$REPO_ROOT/skills/agent-to-agent/scripts/a2a_hub.py" --help >/dev/null

echo "[CI PASS] All 5 local CI gates passed."
