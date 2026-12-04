#!/usr/bin/env python3
"""Thin entrypoint shim into kevin-yum-agent-to-agent/src/a2a/voice.py."""
from __future__ import annotations

from pathlib import Path
import sys

_HERE = str(Path(__file__).resolve().parent)
_SRC = str(Path(__file__).resolve().parents[3] / "src")
sys.path[:] = [_SRC] + [p for p in sys.path if p not in ("", _HERE, _SRC)]

from a2a.voice import *  # noqa: F401,F403
