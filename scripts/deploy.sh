#!/usr/bin/env bash
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
ROOT="${A2A_ROOT:-$HOME/.local/share/a2a-v2}"
RELEASES="$REPO/releases"
VERSION=""
NODES=all
WAIT=0
TIMEOUT=600
BIN_DIR=""
SOCKET=""
LINK="$HOME/.local/bin/a2a"
FORCE=0
ALLOW_DIRTY=0
SKIP_CI=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --version) VERSION="${2:?version required}"; shift 2 ;;
    --root) ROOT="${2:?root required}"; shift 2 ;;
    --releases) RELEASES="${2:?release directory required}"; shift 2 ;;
    --bin-dir) BIN_DIR="${2:?bin directory required}"; shift 2 ;;
    --socket) SOCKET="${2:?socket required}"; shift 2 ;;
    --link) LINK="${2:?CLI link required}"; shift 2 ;;
    --nodes) NODES="${2:?nodes required}"; shift 2 ;;
    --wait) WAIT=1; shift ;;
    --timeout) TIMEOUT="${2:?timeout required}"; shift 2 ;;
    --force) FORCE=1; shift ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    --skip-ci) SKIP_CI=1; shift ;;
    --help|-h) echo "Usage: scripts/deploy.sh [--version PREBUILT] [--root DIR] [--releases DIR] [--nodes all|boe-cn,mac] [--wait] [--timeout SECONDS] [--force] [--bin-dir DIR] [--socket PATH] [--link PATH] [--allow-dirty] [--skip-ci]"; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done
if ! [[ "$TIMEOUT" =~ ^[1-9][0-9]*$ ]]; then echo "Invalid timeout" >&2; exit 2; fi
if [ -z "$VERSION" ]; then
  COMMIT="$(git -C "$REPO" rev-parse --short=12 HEAD)"
  VERSION="$(date -u +%Y%m%dT%H%M%SZ)-$COMMIT"
  set -- bash "$REPO/scripts/release.sh" --version "$VERSION" --out "$RELEASES"
  if [ "$ALLOW_DIRTY" = 1 ]; then set -- "$@" --allow-dirty; fi
  if [ "$SKIP_CI" = 1 ]; then set -- "$@" --skip-ci; fi
  "$@"
fi
BIN_DIR="${BIN_DIR:-$ROOT/bin}"
SOCKET="${SOCKET:-$ROOT/admin.sock}"
python3 - "$RELEASES" "$ROOT/releases" "$BIN_DIR" "$LINK" "$VERSION" <<'PY'
import hashlib
import json
import os
import pathlib
import platform
import re
import shutil
import subprocess
import sys
import tempfile

source_root, dest_root, bin_dir, link, version = sys.argv[1:]
if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", version):
    raise SystemExit("Invalid version")
source = pathlib.Path(source_root).resolve() / version
manifest = json.loads((source / "manifest.json").read_text())
if manifest["schema_version"] != 1 or manifest["version"] != version:
    raise SystemExit("Invalid manifest identity")
expected = {f"{p}/{n}" for p in ("linux-amd64", "darwin-arm64")
            for n in ("a2a", "a2a-guardian")}
if {a["path"] for a in manifest["artifacts"]} != expected or len(manifest["artifacts"]) != 4:
    raise SystemExit("Release must contain all four platform artifacts")
for artifact in manifest["artifacts"]:
    data = (source / artifact["path"]).read_bytes()
    if (len(data) != artifact["size"] or hashlib.sha256(data).hexdigest() != artifact["sha256"]
            or artifact["path"] != f'{artifact["os"]}-{artifact["arch"]}/{artifact["name"]}'):
        raise SystemExit("Artifact verification failed")
system = platform.system().lower()
arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine(), "")
binary = source / f"{system}-{arch}" / "a2a"
identity = json.loads(subprocess.check_output([str(binary), "version", "--json"], timeout=5))
if (identity["version"], identity["os"], identity["arch"]) != (version, system, arch):
    raise SystemExit("Hub candidate preflight mismatch")
destination = pathlib.Path(dest_root).resolve() / version
destination.parent.mkdir(parents=True, exist_ok=True)
if destination.exists():
    if (destination / "manifest.json").read_bytes() != (source / "manifest.json").read_bytes():
        raise SystemExit("Refusing to replace an existing release")
    for a in manifest["artifacts"]:
        if hashlib.sha256((destination / a["path"]).read_bytes()).hexdigest() != a["sha256"]:
            raise SystemExit("Existing staged release is corrupt")
else:
    staging = pathlib.Path(tempfile.mkdtemp(prefix=".deploy-", dir=destination.parent))
    try:
        shutil.copytree(source, staging, dirs_exist_ok=True)
        os.rename(staging, destination)
    finally:
        if staging.exists():
            shutil.rmtree(staging)
directory = pathlib.Path(bin_dir).resolve()
directory.mkdir(parents=True, exist_ok=True)
fd, temporary = tempfile.mkstemp(prefix=".stage-", dir=directory)
try:
    with os.fdopen(fd, "wb") as output:
        output.write(binary.read_bytes())
        output.flush()
        os.fchmod(output.fileno(), 0o755)
        os.fsync(output.fileno())
    os.replace(temporary, directory / f"a2a-{version}")
finally:
    if os.path.exists(temporary):
        os.unlink(temporary)

def replace_link(path, target):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".link-", dir=path.parent)
    os.close(fd)
    os.unlink(temporary)
    try:
        os.symlink(str(target), temporary)
        os.replace(temporary, path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if os.path.lexists(temporary):
            os.unlink(temporary)

replace_link(directory / "current", f"a2a-{version}")
replace_link(pathlib.Path(link).absolute(), directory / "current")
PY
set -- "$BIN_DIR/current" ctl --socket "$SOCKET" fleet upgrade --version "$VERSION" --nodes "$NODES" --hub
if [ "$FORCE" = 1 ]; then set -- "$@" --force; fi
"$@"
if [ "$WAIT" = 1 ]; then
  START=$SECONDS
  while [ "$((SECONDS - START))" -lt "$TIMEOUT" ]; do
    if STATUS="$("$BIN_DIR/current" ctl --socket "$SOCKET" fleet status)"; then
      printf '%s\n' "$STATUS"
      if printf '%s' "$STATUS" | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if s["converged"] and s["desired_release"]["version"] == sys.argv[1] else 1)' "$VERSION"; then
        echo "Fleet converged: $VERSION"; exit 0
      fi
    fi
    sleep 2
  done
  echo "Fleet still pending/draining or requires manual bootstrap; inspect fleet status above" >&2
  exit 1
fi
