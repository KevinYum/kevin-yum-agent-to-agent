#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$ROOT"
OUT="$ROOT/releases"
VERSION=""
ALLOW_DIRTY=0
SKIP_CI=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --version) VERSION="${2:?version required}"; shift 2 ;;
    --out) OUT="${2:?output directory required}"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    --skip-ci) SKIP_CI=1; shift ;;
    --help|-h) echo "Usage: scripts/release.sh [--version VER] [--out DIR] [--allow-dirty] [--skip-ci]"; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done
if [ "$ALLOW_DIRTY" = 0 ] && [ -n "$(git status --porcelain)" ]; then
  echo "Release requires a clean git tree (or explicit --allow-dirty)" >&2
  exit 1
fi
COMMIT="$(git rev-parse HEAD)"
BUILT_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
VERSION="${VERSION:-$(date -u +%Y%m%dT%H%M%SZ)-${COMMIT:0:12}}"
if ! [[ "$VERSION" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]]; then
  echo "Invalid version" >&2; exit 2
fi
GO_BIN="${GO_BIN:-$(command -v go || true)}"
if [ -z "$GO_BIN" ]; then
  for candidate in "$HOME/sdk/go1.25.0/bin/go" /opt/homebrew/bin/go /usr/local/go/bin/go; do
    if [ -x "$candidate" ]; then GO_BIN="$candidate"; break; fi
  done
fi
if [ -z "$GO_BIN" ]; then echo "Go is required" >&2; exit 1; fi
export GO_BIN GOTOOLCHAIN="${GOTOOLCHAIN:-go1.25.0}"
if [ "$SKIP_CI" = 0 ]; then bash scripts/ci.sh; fi
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd -P)"
if [ -e "$OUT/$VERSION" ]; then echo "Release already exists: $OUT/$VERSION" >&2; exit 1; fi
STAGE="$(mktemp -d "$OUT/.release-XXXXXX")"
trap 'rm -rf "$STAGE"' EXIT
PACKAGE=github.com/KevinYum/kevin-yum-agent-to-agent/internal/version
LDFLAGS="-X $PACKAGE.Version=$VERSION -X $PACKAGE.Commit=$COMMIT -X $PACKAGE.BuiltAt=$BUILT_AT"
for platform in linux-amd64 darwin-arm64; do
  mkdir -p "$STAGE/$platform"
  for binary in a2a a2a-guardian; do
    CGO_ENABLED=0 GOOS="${platform%-*}" GOARCH="${platform#*-}" "$GO_BIN" build -trimpath -ldflags "$LDFLAGS" -o "$STAGE/$platform/$binary" "./cmd/$binary"
  done
done
python3 - "$STAGE" "$VERSION" "$COMMIT" "$BUILT_AT" <<'PY'
import hashlib
import json
import os
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
artifacts = []
for platform in ("linux-amd64", "darwin-arm64"):
    system, arch = platform.split("-")
    for name in ("a2a", "a2a-guardian"):
        path = root / platform / name
        data = path.read_bytes()
        artifacts.append(dict(os=system, arch=arch, name=name,
                              path=f"{platform}/{name}", size=len(data),
                              sha256=hashlib.sha256(data).hexdigest()))
manifest = dict(schema_version=1, version=sys.argv[2], commit=sys.argv[3],
                built_at=sys.argv[4], artifacts=artifacts)
with (root / "manifest.json").open("w") as output:
    json.dump(manifest, output, indent=2)
    output.write("\n")
    output.flush()
    os.fsync(output.fileno())
for artifact in manifest["artifacts"]:
    data = (root / artifact["path"]).read_bytes()
    assert len(data) == artifact["size"]
    assert hashlib.sha256(data).hexdigest() == artifact["sha256"]
PY
mv "$STAGE" "$OUT/$VERSION"
printf 'Release: %s\nCommit: %s\nDirectory: %s\nArtifacts: linux-amd64 + darwin-arm64, a2a + a2a-guardian\n' "$VERSION" "$COMMIT" "$OUT/$VERSION"
