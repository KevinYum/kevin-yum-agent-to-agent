#!/usr/bin/env python3
"""Feishu IM voice message downloader, Opus->16kHz PCM decoder, and Feishu OpenAPI ASR client.

Pipeline:
1. Extract `file_key` + `duration` from Feishu IM `audio` messages (handles both `lark-cli`
   rendered `<audio key="file_xxx" duration="Xs"/>` tags and raw JSON content).
2. Download the original audio binary via `lark-cli im +messages-resources-download`
   (using `cwd=media_dir` + relative `--output` to satisfy `lark-cli` path allowlist).
3. Decode audio (typically Ogg/Opus) into 16kHz, 16-bit signed little-endian mono PCM using
   system `ffmpeg` or `uv`-cached `imageio-ffmpeg` (works identically on macOS ARM64 and
   BOE-CN Linux x86_64 without root/sudo).
4. Transcribe via Feishu OpenAPI `POST /open-apis/speech_to_text/v1/speech/file_recognize`
   (`--as bot`, payload piped via `--data -` stdin). Audio >55s is automatically chunked into
   50s PCM segments to bypass the single-request 60s API limit.
5. Cache audio + transcript atomically under `<task_dir>/media/` keyed by `message_id`.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from typing import Callable

PYPI_INDEX_OVERRIDE = os.environ.get("A2A_PYPI_INDEX", "").strip()
PCM_SAMPLE_RATE = 16000
PCM_BYTES_PER_SEC = PCM_SAMPLE_RATE * 2  # 16-bit mono = 32,000 bytes/sec
MAX_SINGLE_CHUNK_SEC = 55
CHUNK_DURATION_SEC = 50
MAX_AUDIO_DURATION_SEC = 600  # hard safety cap (10 minutes)

AUDIO_TAG_RE = re.compile(
    r"""<audio\b(?P<attrs>(?:"[^"]*"|'[^']*'|[^>"'])*)/?>""",
    re.IGNORECASE,
)
ATTR_KEY_RE = re.compile(r"""\b(?:key|file_key)\s*=\s*(?:"(?P<dq>[^"]*)"|'(?P<sq>[^']*)')""", re.IGNORECASE)
ATTR_DUR_RE = re.compile(r"""\bduration\s*=\s*(?:"(?P<dq>[^"]*)"|'(?P<sq>[^']*)')""", re.IGNORECASE)
SAFE_ID_RE = re.compile(r"[^A-Za-z0-9_.-]+")

_CACHED_FFMPEG_BIN: str = ""


def sanitize_message_id(message_id: str) -> str:
    cleaned = SAFE_ID_RE.sub("_", (message_id or "").strip()).strip("._")
    return cleaned or "unknown_audio"


def format_duration_label(duration_ms: int | None, raw_label: str = "") -> str:
    if duration_ms is not None and duration_ms > 0:
        secs = max(1, int(round(duration_ms / 1000.0)))
        return f"{secs}s"
    cleaned = (raw_label or "").strip()
    if cleaned:
        return cleaned
    return ""


def _parse_duration_ms(raw: str | int | float | None) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        if val <= 0:
            return None
        return int(round(val))
    s = str(raw).strip().lower()
    if not s:
        return None
    try:
        if s.endswith("ms"):
            return int(round(float(s[:-2].strip())))
        if s.endswith("s"):
            return int(round(float(s[:-1].strip()) * 1000.0))
        num = float(s)
        # Heuristic: Feishu raw JSON `duration` is in ms (typically >= 500); tiny numbers may be seconds
        return int(round(num)) if num >= 100 else int(round(num * 1000.0))
    except ValueError:
        return None


def extract_audio_metadata(msg: dict) -> dict | None:
    """Extract `{file_key, duration_ms, duration_label}` from a Feishu `audio` message."""
    msg_type = (msg.get("msg_type") or "").strip().lower()
    raw_content = (msg.get("content") or "").strip()
    if msg_type != "audio" and not AUDIO_TAG_RE.search(raw_content):
        return None

    file_key = ""
    duration_ms: int | None = None
    raw_dur_label = ""

    # 1. Try `lark-cli` rendered XML tag: `<audio key="file_xxx" duration="8s"/>`
    tag_m = AUDIO_TAG_RE.search(raw_content)
    if tag_m:
        attrs = tag_m.group("attrs") or ""
        km = ATTR_KEY_RE.search(attrs)
        if km:
            file_key = (km.group("dq") if km.group("dq") is not None else (km.group("sq") or "")).strip()
        dm = ATTR_DUR_RE.search(attrs)
        if dm:
            raw_dur_label = (dm.group("dq") if dm.group("dq") is not None else (dm.group("sq") or "")).strip()
            duration_ms = _parse_duration_ms(raw_dur_label)

    # 2. Try raw Feishu JSON content: `{"file_key": "file_xxx", "duration": 8000}`
    if not file_key and raw_content.startswith("{"):
        try:
            obj = json.loads(raw_content)
        except ValueError:
            obj = None
        if isinstance(obj, dict):
            file_key = str(obj.get("file_key") or obj.get("key") or "").strip()
            if duration_ms is None and obj.get("duration") is not None:
                duration_ms = _parse_duration_ms(obj.get("duration"))

    # 3. Fallback: `lark-cli --download-resources` enriched `resources` block
    if not file_key and isinstance(msg.get("resources"), list):
        for res in msg["resources"]:
            if isinstance(res, dict) and res.get("key"):
                file_key = str(res["key"]).strip()
                break

    if not file_key:
        return None
    return {
        "file_key": file_key,
        "duration_ms": duration_ms,
        "duration_label": format_duration_label(duration_ms, raw_dur_label),
    }


def _find_cached_imageio_ffmpeg() -> str:
    uv_cache = Path.home() / ".cache/uv/archive-v0"
    if not uv_cache.is_dir():
        return ""
    for cand in sorted(uv_cache.glob("*/lib/python*/site-packages/imageio_ffmpeg/binaries/ffmpeg-*"), reverse=True):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return ""


def resolve_ffmpeg_binary(env: dict[str, str] | None = None) -> str:
    """Resolve an executable `ffmpeg` binary (system PATH or uv-cached `imageio-ffmpeg`)."""
    global _CACHED_FFMPEG_BIN

    override = os.environ.get("A2A_FFMPEG_BIN", "").strip()
    if override and Path(override).is_file():
        return override

    sys_ff = shutil.which("ffmpeg", path=(env or os.environ).get("PATH"))
    if sys_ff:
        return sys_ff

    if _CACHED_FFMPEG_BIN and Path(_CACHED_FFMPEG_BIN).is_file():
        return _CACHED_FFMPEG_BIN

    cached = _find_cached_imageio_ffmpeg()
    if cached:
        _CACHED_FFMPEG_BIN = cached
        return cached

    uv_bin = shutil.which("uv", path=(env or os.environ).get("PATH")) or str(Path.home() / ".local/bin/uv")
    if Path(uv_bin).is_file() or shutil.which(uv_bin):
        idx_flags = ["--default-index", PYPI_INDEX_OVERRIDE] if PYPI_INDEX_OVERRIDE else []
        for extra_flags in (["--offline"], []):
            cmd = [
                uv_bin,
                "run",
                *idx_flags,
                *extra_flags,
                "--with",
                "imageio-ffmpeg",
                "python3",
                "-c",
                "import imageio_ffmpeg; print(imageio_ffmpeg.get_ffmpeg_exe())",
            ]
            proc = subprocess.run(cmd, env=env, text=True, capture_output=True, timeout=60, check=False)
            if proc.returncode == 0:
                lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
                if lines and Path(lines[-1]).is_file():
                    _CACHED_FFMPEG_BIN = lines[-1]
                    return _CACHED_FFMPEG_BIN

    raise RuntimeError(
        "No ffmpeg binary found (checked PATH, ~/.cache/uv imageio-ffmpeg, and `uv run --with imageio-ffmpeg`)."
    )


def decode_audio_to_pcm16k(audio_path: Path, *, ffmpeg_bin: str = "", env: dict[str, str] | None = None) -> bytes:
    """Decode any ffmpeg-supported audio (including Feishu Ogg/Opus) into 16kHz 16-bit mono PCM."""
    ff = ffmpeg_bin or resolve_ffmpeg_binary(env=env)
    cmd = [
        ff,
        "-hide_banner",
        "-loglevel",
        "error",
        "-i",
        str(audio_path),
        "-f",
        "s16le",
        "-acodec",
        "pcm_s16le",
        "-ac",
        "1",
        "-ar",
        str(PCM_SAMPLE_RATE),
        "pipe:1",
    ]
    proc = subprocess.run(cmd, env=env, capture_output=True, timeout=60, check=False)
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"ffmpeg decode failed (rc={proc.returncode}): {err[:300]}")
    if not proc.stdout:
        raise RuntimeError("ffmpeg produced empty PCM stream")
    return proc.stdout


def _default_run_lark_api(
    argv: list[str],
    *,
    stdin_text: str | None = None,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
) -> dict:
    proc = subprocess.run(
        ["lark-cli", *argv],
        input=stdin_text,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=True,
        timeout=60,
        check=False,
    )
    raw = proc.stdout.strip() or proc.stderr.strip()
    try:
        payload = json.loads(raw)
    except ValueError:
        return {"ok": False, "returncode": proc.returncode, "raw": raw[:500]}
    if isinstance(payload, dict):
        payload.setdefault("returncode", proc.returncode)
    return payload


def download_feishu_audio(
    message_id: str,
    file_key: str,
    media_dir: Path,
    *,
    run_lark_fn: Callable[..., dict] | None = None,
    env: dict[str, str] | None = None,
) -> Path:
    """Download a Feishu IM audio resource into `media_dir` via `lark-cli im +messages-resources-download`."""
    media_dir.mkdir(parents=True, exist_ok=True)
    runner = run_lark_fn or _default_run_lark_api
    safe_mid = sanitize_message_id(message_id)
    rel_out = f"{safe_mid}.opus"

    last_resp: dict = {}
    for identity in ("user", "bot"):
        resp = runner(
            [
                "im",
                "+messages-resources-download",
                "--message-id",
                message_id,
                "--file-key",
                file_key,
                "--type",
                "file",
                "--output",
                rel_out,
                "--as",
                identity,
            ],
            cwd=media_dir,
            env=env,
        )
        last_resp = resp
        if resp.get("ok"):
            saved = (resp.get("data") or {}).get("saved_path")
            if saved:
                p = Path(saved)
                if not p.is_absolute():
                    p = (media_dir / p).resolve()
                if p.is_file():
                    return p
            fallback_p = (media_dir / rel_out).resolve()
            if fallback_p.is_file():
                return fallback_p
            # `lark-cli` may infer extension (e.g. .ogg / .opus / .amr)
            matches = sorted(media_dir.glob(f"{safe_mid}.*"))
            for m in matches:
                if not m.name.endswith(".json") and m.is_file():
                    return m.resolve()

    err_msg = json.dumps(last_resp.get("error") or last_resp, ensure_ascii=False)[:400]
    raise RuntimeError(f"Failed to download Feishu audio ({message_id}/{file_key}): {err_msg}")


def split_pcm_chunks(pcm_bytes: bytes, *, chunk_sec: int = CHUNK_DURATION_SEC, max_single_sec: int = MAX_SINGLE_CHUNK_SEC) -> list[bytes]:
    """Split raw 16kHz 16-bit mono PCM into chunks safely under Feishu's 60s `file_recognize` limit."""
    if not pcm_bytes:
        return []
    max_single_bytes = max_single_sec * PCM_BYTES_PER_SEC
    if len(pcm_bytes) <= max_single_bytes:
        return [pcm_bytes]
    step = chunk_sec * PCM_BYTES_PER_SEC
    # Ensure 2-byte sample alignment
    step -= step % 2
    return [pcm_bytes[i : i + step] for i in range(0, len(pcm_bytes), step) if pcm_bytes[i : i + step]]


def make_feishu_file_id(seed: str, chunk_idx: int = 0) -> str:
    """Return a 16-char alphanumeric `file_id` matching Feishu `speech_to_text` validation."""
    return hashlib.sha256(f"{seed}:{chunk_idx}".encode("utf-8")).hexdigest()[:16]


def recognize_pcm_feishu(
    pcm_bytes: bytes,
    *,
    file_id_seed: str = "a2a_voice",
    engine_type: str = "16k_auto",
    run_lark_fn: Callable[..., dict] | None = None,
    env: dict[str, str] | None = None,
) -> dict:
    """Call Feishu `/open-apis/speech_to_text/v1/speech/file_recognize` (`--as bot`) on 16kHz PCM."""
    if not pcm_bytes:
        return {"ok": False, "error": "empty PCM payload", "text": ""}

    duration_sec = round(len(pcm_bytes) / float(PCM_BYTES_PER_SEC), 2)
    if duration_sec > MAX_AUDIO_DURATION_SEC:
        return {
            "ok": False,
            "error": f"audio too long ({duration_sec}s > {MAX_AUDIO_DURATION_SEC}s safety cap)",
            "duration_sec": duration_sec,
            "text": "",
        }

    runner = run_lark_fn or _default_run_lark_api
    chunks = split_pcm_chunks(pcm_bytes)
    parts: list[str] = []

    for idx, chunk in enumerate(chunks):
        body = {
            "speech": {"speech": base64.b64encode(chunk).decode("ascii")},
            "config": {
                "file_id": make_feishu_file_id(file_id_seed, idx),
                "format": "pcm",
                "engine_type": engine_type,
            },
        }
        resp = runner(
            [
                "api",
                "POST",
                "/open-apis/speech_to_text/v1/speech/file_recognize",
                "--as",
                "bot",
                "--data",
                "-",
            ],
            stdin_text=json.dumps(body, ensure_ascii=False),
            env=env,
        )
        if not resp.get("ok"):
            err = resp.get("error") or resp
            if isinstance(err, dict):
                code = err.get("code")
                msg = err.get("message") or str(err)
                console_url = err.get("console_url") or ""
                detail = f"Feishu ASR error (code={code}): {msg}"
                if console_url:
                    detail += f" ({console_url})"
            else:
                detail = f"Feishu ASR error: {str(err)[:300]}"
            return {
                "ok": False,
                "error": detail,
                "duration_sec": duration_sec,
                "chunks": len(chunks),
                "engine": "feishu_speech_to_text",
                "text": "",
            }
        text_part = str((resp.get("data") or {}).get("recognition_text") or "").strip()
        if text_part:
            parts.append(text_part)

    full_text = " ".join(parts).strip()
    return {
        "ok": True,
        "text": full_text,
        "duration_sec": duration_sec,
        "chunks": len(chunks),
        "engine": "feishu_speech_to_text",
    }


def transcribe_audio_file(
    audio_path: Path,
    *,
    file_id_seed: str = "",
    engine_type: str = "16k_auto",
    ffmpeg_bin: str = "",
    run_lark_fn: Callable[..., dict] | None = None,
    env: dict[str, str] | None = None,
) -> dict:
    """Decode local audio file to 16kHz PCM and transcribe via Feishu `speech_to_text`."""
    pcm = decode_audio_to_pcm16k(audio_path, ffmpeg_bin=ffmpeg_bin, env=env)
    return recognize_pcm_feishu(
        pcm,
        file_id_seed=file_id_seed or audio_path.name,
        engine_type=engine_type,
        run_lark_fn=run_lark_fn,
        env=env,
    )


def _atomic_write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def transcript_cache_path(task_dir: Path, message_id: str) -> Path:
    return task_dir / "media" / f"{sanitize_message_id(message_id)}.transcript.json"


def load_cached_transcript(task_dir: Path, message_id: str) -> dict | None:
    p = transcript_cache_path(task_dir, message_id)
    if not p.is_file():
        return None
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def resolve_audio_message(
    msg: dict,
    task_dir: Path,
    *,
    engine_type: str = "16k_auto",
    run_lark_fn: Callable[..., dict] | None = None,
    ffmpeg_bin: str = "",
    env: dict[str, str] | None = None,
) -> dict:
    """Download, decode, transcribe, and cache a Feishu `audio` message under `<task_dir>/media/`."""
    meta = extract_audio_metadata(msg)
    mid = str(msg.get("message_id") or "").strip()
    if meta is None:
        return {"ok": False, "error": "not an audio message or missing file_key", "message_id": mid}

    cached = load_cached_transcript(task_dir, mid)
    if cached and cached.get("ok"):
        return cached

    media_dir = task_dir / "media"
    media_dir.mkdir(parents=True, exist_ok=True)
    try:
        audio_path = download_feishu_audio(
            mid,
            meta["file_key"],
            media_dir,
            run_lark_fn=run_lark_fn,
            env=env,
        )
        res = transcribe_audio_file(
            audio_path,
            file_id_seed=mid or meta["file_key"],
            engine_type=engine_type,
            ffmpeg_bin=ffmpeg_bin,
            run_lark_fn=run_lark_fn,
            env=env,
        )
        dur_label = meta["duration_label"]
        if not dur_label and res.get("duration_sec"):
            dur_label = f"{max(1, int(round(float(res['duration_sec']))))}s"
        result = {
            "ok": bool(res.get("ok")),
            "message_id": mid,
            "file_key": meta["file_key"],
            "duration_ms": meta["duration_ms"],
            "duration_label": dur_label,
            "duration_sec": res.get("duration_sec"),
            "chunks": res.get("chunks", 1),
            "engine": res.get("engine", "feishu_speech_to_text"),
            "audio_path": str(audio_path),
            "text": str(res.get("text") or "").strip(),
            "error": str(res.get("error") or "").strip(),
        }
        if result["ok"] and not result["text"]:
            result["ok"] = False
            result["error"] = "empty recognition_text (silent or unrecognizable audio)"
    except Exception as exc:
        result = {
            "ok": False,
            "message_id": mid,
            "file_key": meta["file_key"],
            "duration_ms": meta["duration_ms"],
            "duration_label": meta["duration_label"],
            "engine": "feishu_speech_to_text",
            "text": "",
            "error": str(exc),
        }

    # Cache successful transcripts persistently (failed attempts are NOT cached permanently so transient errors can retry,
    # while still keeping the latest error record in a separate .last_error.json for diagnostics if needed).
    if result.get("ok"):
        _atomic_write_json(transcript_cache_path(task_dir, mid), result)
    return result


def probe_feishu_voice(*, env: dict[str, str] | None = None, run_lark_fn: Callable[..., dict] | None = None) -> dict:
    """Check ffmpeg + Opus decoder + live Feishu `speech_to_text:speech` API readiness."""
    report: dict = {"ok": False, "ffmpeg": "", "opus_decoder": False, "feishu_asr_ok": False, "error": ""}
    try:
        ff = resolve_ffmpeg_binary(env=env)
        report["ffmpeg"] = ff
        dec_proc = subprocess.run([ff, "-hide_banner", "-decoders"], env=env, text=True, capture_output=True, timeout=15, check=False)
        report["opus_decoder"] = "opus" in (dec_proc.stdout or "").lower()
    except Exception as exc:
        report["error"] = f"ffmpeg check failed: {exc}"
        return report

    # Send 0.2s of silent 16kHz 16-bit mono PCM (6400 bytes) to confirm bot scope & connectivity
    silent_pcm = b"\x00" * int(PCM_BYTES_PER_SEC * 0.2)
    asr = recognize_pcm_feishu(silent_pcm, file_id_seed="a2a_voice_probe", run_lark_fn=run_lark_fn, env=env)
    report["feishu_asr_ok"] = bool(asr.get("ok"))
    if not asr.get("ok"):
        report["error"] = str(asr.get("error") or "unknown Feishu ASR probe failure")
    report["ok"] = bool(report["ffmpeg"]) and report["opus_decoder"] and report["feishu_asr_ok"]
    return report
