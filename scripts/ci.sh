#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$REPO_ROOT"

bash -n scripts/ci.sh scripts/release.sh scripts/deploy.sh
if [ -d .github/workflows ]; then
  echo "FAIL: CI/Release/CD must remain local-authoritative" >&2
  exit 1
fi

echo "[CI 1/5] Python syntax compile check"
python3 -m py_compile src/a2a/*.py skills/agent-to-agent/scripts/*.py scripts/gen_rl_workflow.py tests/*.py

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
    ("feishu_webhook", re.compile(r"https?://[^\s\"'<>]+/open-apis/bot/v2/hook/[A-Za-z0-9_-]+")),
    ("feishu_app_secret", re.compile(r"""A2A_FEISHU_APP_SECRET[\"']?\s*[:=]\s*[\"']?(?![$\s\"'])([A-Za-z0-9_-]{8,})""")),
]
files = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard"], text=True).splitlines()
for f in files:
    if f == "scripts/ci.sh":
        continue
    try:
        text = open(f, encoding="utf-8", errors="ignore").read()
    except OSError:
        continue
    for label, rx in patterns:
        if rx.search(text):
            print(f"FAIL: potential secret ({label}) found in source file: {f}", file=sys.stderr)
            sys.exit(1)
print(f"hygiene OK ({len(files)} source files scanned)")
PY
fi

echo "[CI 4/5] Offline unit test suite"
PYTHONPATH="$REPO_ROOT/src" python3 -m unittest discover -s "$REPO_ROOT/tests" -p "test_*.py" -v

echo "[CI 5/5] CLI thin-shim smoke check"
python3 "$REPO_ROOT/skills/agent-to-agent/scripts/a2a.py" --help >/dev/null
python3 "$REPO_ROOT/skills/agent-to-agent/scripts/a2a_hub.py" --help >/dev/null

GO_BIN="${GO_BIN:-$(command -v go || true)}"
if [ -z "$GO_BIN" ]; then
  for candidate in "$HOME/sdk/go1.25.0/bin/go" /opt/homebrew/bin/go /usr/local/go/bin/go; do
    if [ -x "$candidate" ]; then
      GO_BIN="$candidate"
      break
    fi
  done
fi
if [ -z "$GO_BIN" ]; then
  echo "FAIL: Go is required for the v2 CI gates" >&2
  exit 1
fi
export GOTOOLCHAIN="${GOTOOLCHAIN:-go1.25.0}"
export PATH="$(dirname "$GO_BIN"):$PATH"
GOFMT="$("$GO_BIN" env GOROOT)/bin/gofmt"

echo "[Go 1/4] Formatting check"
UNFORMATTED="$("$GOFMT" -l cmd internal)"
if [ -n "$UNFORMATTED" ]; then
  echo "FAIL: gofmt required: $UNFORMATTED" >&2
  exit 1
fi

echo "[Go 2/4] Static analysis"
"$GO_BIN" vet ./cmd/... ./internal/...

echo "[Go 3/4] Race-enabled offline tests"
"$GO_BIN" test -race ./cmd/... ./internal/...

echo "[Go 4/4] CGO-free cross-platform builds"
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 "$GO_BIN" build -o "$BUILD_DIR/linux/" ./cmd/...
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 "$GO_BIN" build -o "$BUILD_DIR/darwin/" ./cmd/...

echo "[CI PASS] All 5 Python and 4 Go gates passed."
