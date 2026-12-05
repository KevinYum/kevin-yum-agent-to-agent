#!/usr/bin/env python3
"""Run the offline workflow trial with private Hub/Node processes."""

import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import time


ROOT = Path("/tmp/a2a-wf-trial")
REPO = Path(__file__).resolve().parents[1]


def address():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return "{}:{}".format(*listener.getsockname())


def main():
    if ROOT.exists():
        raise SystemExit(f"Refusing to overwrite existing trial directory: {ROOT}")
    ROOT.mkdir(mode=0o700)
    processes = []
    logs = []
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("A2A_")
    }
    environment["TMPDIR"] = str(ROOT)
    binary = ROOT / "a2a"
    try:
        go = shutil.which("go") or "/usr/local/go/bin/go"
        subprocess.run([go, "build", "-o", str(binary), "./cmd/a2a"], cwd=REPO, check=True)
        fake = ROOT / "fake"
        fake.mkdir()
        (fake / "agy").write_text(
            """#!/bin/sh
printf '%s\\n' '{"event":"init","conversation_id":"trial-agy"}'
case "$*" in
  *"[WORKFLOW_CHECKPOINT] workflow_id=stage-1"*)
    "$TMPDIR/a2a" ctl --socket "$TMPDIR/admin.sock" workflow next --room stages --wf stage-2 --file "$TMPDIR/stage-2.json" --activate > "$TMPDIR/checkpoint-next.json" || exit 1
    printf '%s\\n' '{"event":"result","result":{"response":"Next stage activated"}}' ;;
  *"[WORKFLOW_NODE] id=design"*)
    printf '%s\\n' '{"event":"result","result":{"response":"CARD_TITLE: Trial design\\nDesign ready"}}' ;;
  *"[WORKFLOW_NODE] id=verify"*)
    printf '%s\\n' '{"event":"result","result":{"response":"CARD_TITLE: Trial verified\\nVerification complete"}}' ;;
  *) printf '%s\\n' '{"event":"result","result":{"response":"Ad-hoc reply"}}' ;;
esac
""",
            encoding="utf-8",
        )
        (fake / "codex").write_text(
            """#!/bin/sh
if [ ! -f "$TMPDIR/first-failure" ]; then
  touch "$TMPDIR/first-failure"
  printf 'trial transient error\\n' >&2
  exit 1
fi
if [ -f "$TMPDIR/hang-worker" ]; then
  touch "$TMPDIR/worker-started"
  while :; do sleep 1; done
fi
while [ "$#" -gt 0 ]; do
  if [ "$1" = "-o" ]; then shift; output="$1"; fi
  shift
done
printf 'Implementation and tests complete\\n' > "$output"
printf '%s\\n' '{"type":"thread.started","thread_id":"trial-codex"}' '{"type":"turn.completed"}'
""",
            encoding="utf-8",
        )
        for script in fake.iterdir():
            script.chmod(0o700)
        environment["PATH"] = str(fake) + os.pathsep + environment.get("PATH", "")
        node_address, health_address = address(), address()
        config = {
            "root": str(ROOT / "hub"),
            "admin_socket": str(ROOT / "admin.sock"),
            "guardian_socket": str(ROOT / "guardian.sock"),
            "listen": node_address,
            "health_listen": health_address,
            "owner_open_id": "isolated-trial-owner",
            "offline": True,
            "nodes": [{"name": "boe-cn", "token": "isolated-trial-token"}],
        }
        config_path = ROOT / "hub.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        config_path.chmod(0o600)

        def start(name, arguments):
            logfile = (ROOT / f"{name}.log").open("w", encoding="utf-8")
            logs.append(logfile)
            process = subprocess.Popen(
                [str(binary), *arguments],
                env=environment,
                stdout=logfile,
                stderr=subprocess.STDOUT,
            )
            processes.append(process)

        start("hub", ["hub", "--config", str(config_path)])
        deadline = time.monotonic() + 15
        while not (ROOT / "admin.sock").exists():
            if time.monotonic() > deadline or processes[0].poll() is not None:
                raise RuntimeError("isolated Hub did not start")
            time.sleep(0.05)
        start(
            "node",
            [
                "node",
                "--hub-url", f"ws://{node_address}/node",
                "--node-id", "boe-cn",
                "--token", "isolated-trial-token",
                "--state-dir", str(ROOT / "node"),
            ],
        )

        def ctl(*arguments):
            output = subprocess.check_output(
                [str(binary), "ctl", "--socket", str(ROOT / "admin.sock"), *arguments],
                env=environment,
                text=True,
                timeout=15,
            )
            return json.loads(output)

        def wait_step(step, status):
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                wf = ctl("workflow", "show", "--room", "trial")
                if wf["state"]["nodes"][step]["status"] == status:
                    return wf
                time.sleep(0.1)
            raise RuntimeError(f"step {step} did not reach {status}: {wf}")

        ctl("room", "create", "--room", "trial", "--slug", "trial", "--chat-id", "offline-trial",
            "--template", "dev-ship", "--workdir", str(ROOT))
        ctl("role", "attach", "--room", "trial", "--role", "worker-coder", "--workdir", str(ROOT))
        draft = ctl("workflow", "show", "--room", "trial")
        assert draft["status"] == "draft", draft
        ctl("workflow", "activate", "--room", "trial")
        wait_step("design", "waiting_gate")
        ctl("workflow", "approve", "--room", "trial", "--step", "design")
        first = wait_step("verify", "waiting_gate")
        assert first["state"]["nodes"]["implement"]["attempts"] == 2, first
        assert first["state"]["nodes"]["implement"]["total_attempts"] == 2, first
        ctl("workflow", "approve", "--room", "trial", "--step", "verify")
        assert ctl("workflow", "show", "--room", "trial")["status"] == "done"
        ctl("workflow", "retry", "--room", "trial", "--step", "implement", "--text", "trial explicit retry")
        second = wait_step("verify", "waiting_gate")
        assert second["state"]["nodes"]["implement"]["attempts"] == 1, second
        assert second["state"]["nodes"]["implement"]["total_attempts"] == 3, second
        ctl("workflow", "approve", "--room", "trial", "--step", "verify")
        final = ctl("workflow", "show", "--room", "trial")
        assert final["status"] == "done", final
        for selector in ("--turn-id", "--role"):
            (ROOT / "hang-worker").touch()
            ctl("workflow", "retry", "--room", "trial", "--step", "implement")
            running = wait_step("implement", "running")
            deadline = time.monotonic() + 20
            while not (ROOT / "worker-started").exists():
                if time.monotonic() > deadline:
                    raise RuntimeError("fake long-running Worker did not start")
                time.sleep(0.1)
            target = running["state"]["nodes"]["implement"]["active_turn_id"] if selector == "--turn-id" else "worker-coder"
            ctl("turn", "cancel", "--room", "trial", selector, target, "--text", "trial confirmed hang")
            stopped = wait_step("implement", "failed")
            assert "cancelled by operator/auditor" in stopped["state"]["nodes"]["implement"]["last_error"], stopped
            assert stopped["state"]["nodes"]["implement"]["attempts"] == 0, stopped
            time.sleep(0.2)
            assert ctl("workflow", "show", "--room", "trial")["state"]["nodes"]["implement"]["status"] == "failed"
            (ROOT / "hang-worker").unlink()
            (ROOT / "worker-started").unlink()
            ctl("workflow", "retry", "--room", "trial", "--step", "implement")
            wait_step("verify", "waiting_gate")
            ctl("workflow", "approve", "--room", "trial", "--step", "verify")
        final = ctl("workflow", "show", "--room", "trial")
        assert final["status"] == "done", final
        stage2 = {"nodes": [{"id": "execute", "role": "coordinator"}]}
        (ROOT / "stage-2.json").write_text(json.dumps(stage2), encoding="utf-8")
        ctl("room", "create", "--room", "stages", "--slug", "stages", "--chat-id", "offline-stages",
            "--template", "none", "--workdir", str(ROOT))
        ctl("workflow", "set", "--room", "stages", "--wf", "stage-1", "--spec",
            json.dumps({"checkpoint": True, "nodes": [{"id": "execute", "role": "coordinator"}]}))
        ctl("workflow", "activate", "--room", "stages")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            stage = ctl("workflow", "show", "--room", "stages")
            if stage["workflow_id"] == "stage-2" and stage["status"] == "done":
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"checkpoint did not advance atomically: {stage}")
        stages = ctl("workflow", "list", "--room", "stages")
        assert len(stages) == 2 and stages[0]["archived"], stages
        checkpoint_id = stages[0]["state"]["checkpoint_turn_id"]
        assert checkpoint_id and (ROOT / "checkpoint-next.json").exists()
        ctl("say", "--room", "stages", "--text", "/workflow stage-1")
        ctl("say", "--room", "stages", "--text", "/solved")
        with sqlite3.connect(f"file:{ROOT / 'hub/a2a.db'}?mode=ro", uri=True) as database:
            assert database.execute(
                "SELECT COUNT(*) FROM turns WHERE cause_id='checkpoint:stages:stage-1'"
            ).fetchone()[0] == 1
            receipts = [json.loads(row[0]) for row in database.execute(
                "SELECT meta_json FROM outbox WHERE room_id='stages' AND meta_json!=''"
            )]
            assert any(card.get("card_kind") == "milestone" and card.get("image_svg")
                       and not card.get("solve_on_ack") for card in receipts), receipts
            assert any(card.get("card_kind") == "done" and card.get("image_svg")
                       and card.get("solve_on_ack") for card in receipts), receipts
            assert database.execute(
                "SELECT value FROM meta WHERE key='room_state:stages'"
            ).fetchone()[0] == "SOLVED"
        print(json.dumps({
            "status": "PASS",
            "flow": "draft -> design gate -> Codex failure/retry -> verify gate -> done -> explicit retry -> verify gate -> done",
            "workflow": final["status"],
            "implementation_total_attempts": final["state"]["nodes"]["implement"]["total_attempts"],
            "explicit_cancel": "PASS: running Codex cancelled by turn-id and role; no auto-restart; /retry recovered both",
            "multistage": "PASS: checkpoint -> exact Coordinator next --activate -> archived Stage 1 -> Stage 2 done -> human solved; both final SVGs retained",
            "network": "private loopback only; Feishu offline",
        }, ensure_ascii=False))
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        for logfile in logs:
            logfile.close()
        if all(process.poll() is not None for process in processes):
            shutil.rmtree(ROOT)


if __name__ == "__main__":
    main()
