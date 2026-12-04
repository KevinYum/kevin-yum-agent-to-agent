#!/usr/bin/env python3
"""Thin entrypoint shim into kevin-yum-agent-to-agent/src/a2a/sync_skills.py."""
from __future__ import annotations

from pathlib import Path
import sys

_HERE = str(Path(__file__).resolve().parent)
_SRC = str(Path(__file__).resolve().parents[3] / "src")
sys.path[:] = [_SRC] + [p for p in sys.path if p not in ("", _HERE, _SRC)]

from a2a.sync_skills import *  # noqa: F401,F403
from a2a.sync_skills import main

if __name__ == "__main__":
    main()
