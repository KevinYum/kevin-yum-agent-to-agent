"""Offline tests for Feishu artifact publication."""
from __future__ import annotations

from datetime import date
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from a2a import artifacts, botmux as core


class TestArtifacts(unittest.TestCase):
    def test_create_folders_import_markdown_and_reuse_cache(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source = root / "Research notes.md"
            source.write_text("# Research\n", encoding="utf-8")
            responses = [
                {"files": []},
                {"folder_token": "root_folder"},
                {"files": []},
                {"folder_token": "date_folder"},
                {"ready": True, "result": {"token": "doc_token", "url": "https://example.feishu.cn/docx/doc_token"}},
            ]
            with mock.patch.object(core, "run_lark_json", side_effect=[{"ok": True, "data": data} for data in responses]) as run:
                result = artifacts.publish_artifact(source, root=root, archive_date=date(2026, 12, 4))
            self.assertEqual(result["url"], "https://example.feishu.cn/docx/doc_token")
            self.assertEqual(result["type"], "docx")
            self.assertEqual(result["archive_path"], "A2A 产物/2026-12-04/")
            self.assertEqual(run.call_args_list[0].args[0], ["drive", "files", "list", "--as", "user", "--page-size", "200"])
            self.assertEqual(run.call_args_list[1].args[0], ["drive", "+create-folder", "--as", "user", "--name", "A2A 产物"])
            self.assertEqual(run.call_args_list[3].args[0][-4:], ["--name", "2026-12-04", "--folder-token", "root_folder"])
            self.assertEqual(run.call_args.args[0], [
                "drive", "+import", "--as", "user", "--file", "./Research notes.md",
                "--folder-token", "date_folder", "--name", "Research notes", "--type", "docx",
            ])
            self.assertEqual(run.call_args.kwargs["cwd"], root.resolve())
            cache = json.loads((root / ".artifact-folders.json").read_text())
            self.assertEqual(cache, {"folder_token": "root_folder", "dates": {"2026-12-04": "date_folder"}})

            with mock.patch.object(core, "run_lark_json", return_value={"ok": True, "data": responses[-1]}) as run:
                artifacts.publish_artifact(source, root=root, archive_date=date(2026, 12, 4), name="New title")
            run.assert_called_once()
            self.assertIn("New title", run.call_args.args[0])

    def test_reuse_existing_folders_and_paginate(self) -> None:
        responses = [
            {"files": [{"name": "A2A 产物", "type": "file", "token": "not_a_folder"}], "has_more": True, "next_page_token": "page2"},
            {"files": [{"name": "A2A 产物", "type": "folder", "token": "existing_root"}]},
            {"files": [{"name": "2026-12-04", "type": "folder", "token": "existing_day"}]},
        ]
        with mock.patch.object(core, "run_lark_json", side_effect=[{"ok": True, "data": data} for data in responses]) as run:
            root_token = artifacts.find_or_create_folder("A2A 产物")
            day_token = artifacts.find_or_create_folder("2026-12-04", root_token)
        self.assertEqual((root_token, day_token), ("existing_root", "existing_day"))
        self.assertEqual(run.call_args_list[1].args[0][-2:], ["--page-token", "page2"])
        self.assertEqual(run.call_args.args[0][-2:], ["--folder-token", "existing_root"])

    def test_upload_non_markdown_uses_current_date_and_file_url(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source = root / "report.pdf"
            source.write_bytes(b"PDF fixture")
            with (
                mock.patch.object(artifacts, "find_or_create_folder", side_effect=["root_folder", "day_folder"]) as folders,
                mock.patch.object(core, "run_lark_json", return_value={"ok": True, "data": {"file_token": "file_token"}}) as run,
            ):
                result = artifacts.publish_artifact(source, root=root)
            self.assertEqual(result["url"], "https://www.feishu.cn/file/file_token")
            self.assertEqual(result["type"], "file")
            self.assertEqual(result["archive_path"], f"A2A 产物/{date.today().isoformat()}/")
            self.assertEqual(folders.call_args.args, (date.today().isoformat(), "root_folder"))
            self.assertEqual(run.call_args.args[0], [
                "drive", "+upload", "--as", "user", "--file", "./report.pdf",
                "--folder-token", "day_folder", "--name", "report.pdf",
            ])

    def test_new_date_reuses_root_folder(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source = root / "report.MD"
            source.write_text("# Report")
            core.atomic_write_json(root / ".artifact-folders.json", {"folder_token": "root_folder", "dates": {"2026-12-03": "old_day"}})
            with (
                mock.patch.object(artifacts, "find_or_create_folder", return_value="new_day") as folders,
                mock.patch.object(core, "run_lark_json", return_value={"ok": True, "data": {"url": "https://example.feishu.cn/docx/report"}}) as run,
            ):
                artifacts.publish_artifact(source, root=root, archive_date=date(2026, 12, 4))
            folders.assert_called_once_with("2026-12-04", "root_folder")
            self.assertIn("+import", run.call_args.args[0])

    def test_pending_import_reports_ticket_without_reuploading(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source = root / "report.md"
            source.write_text("# Report")
            core.atomic_write_json(root / ".artifact-folders.json", {"folder_token": "root_folder", "dates": {"2026-12-04": "day_folder"}})
            pending = {"ready": False, "ticket": "pending123", "next_command": "lark-cli drive +task_result --scenario import --ticket pending123"}
            with mock.patch.object(core, "run_lark_json", return_value={"ok": True, "data": pending}) as run:
                with self.assertRaisesRegex(RuntimeError, r"pending123.*continue with: lark-cli"):
                    artifacts.publish_artifact(source, root=root, archive_date=date(2026, 12, 4))
            run.assert_called_once()

    def test_missing_file_does_not_call_feishu(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir, mock.patch.object(core, "run_lark_json") as run:
            with self.assertRaises(FileNotFoundError):
                artifacts.publish_artifact(Path(temp_dir) / "missing.md", root=Path(temp_dir))
        run.assert_not_called()

    def test_missing_publication_url_is_not_reported_as_success(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            source = root / "report.md"
            source.write_text("# Report")
            core.atomic_write_json(root / ".artifact-folders.json", {"folder_token": "root_folder", "dates": {"2026-12-04": "day_folder"}})
            with mock.patch.object(core, "run_lark_json", return_value={"ok": True, "data": {}}):
                with self.assertRaisesRegex(RuntimeError, "returned no URL"):
                    artifacts.publish_artifact(source, root=root, archive_date=date(2026, 12, 4))

    def test_cli_routes_publish_without_registry_lock(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            args = ["a2a.py", "--root", temp_dir, "publish-artifact", "report.md", "--date", "2026-12-04", "--name", "Research"]
            with (
                mock.patch.object(sys, "argv", args),
                mock.patch.object(core, "registry_lock") as lock,
                mock.patch.object(artifacts, "publish_artifact", return_value={"ok": True, "url": "https://example.feishu.cn/docx/report"}) as publish,
                mock.patch("sys.stdout", new_callable=io.StringIO) as output,
            ):
                core.main()
            publish.assert_called_once_with(Path("report.md"), root=Path(temp_dir).resolve(), name="Research", archive_date=date(2026, 12, 4))
            lock.assert_not_called()
            self.assertEqual(json.loads(output.getvalue())["url"], "https://example.feishu.cn/docx/report")

    def test_lark_subprocess_cwd_and_error_contract(self) -> None:
        with mock.patch.object(core.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, '{"ok": true, "data": {}}', "")) as run:
            self.assertTrue(core.run_lark_json(["drive", "+upload"], cwd=Path("/tmp"))["ok"])
        self.assertEqual(run.call_args.kwargs["cwd"], Path("/tmp"))
        with mock.patch.object(core.subprocess, "run", return_value=subprocess.CompletedProcess([], 1, "", '{"ok": false, "error": {"message": "permission denied"}}')):
            with self.assertRaisesRegex(RuntimeError, "permission denied"):
                core.run_lark_json(["drive", "+upload"])


if __name__ == "__main__":
    unittest.main()
