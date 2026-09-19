from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import copy
import hashlib
import json
from contextlib import ExitStack
from unittest import mock
import unittest

import test_batch_workflow as base
import test_batch_autocleanup as cleanup_tests
from test_register_request_guard import _handler


class ArchiveWorkflowTests(base.BatchWorkflowTests):
    archive_id = "20260908T150001-1234abcd"
    verify_id = "20260908T150002-1234abcd"

    def register_source(self, name, content=b"new"):
        path = self.staging / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(content)
        stat = path.stat()
        meta = {"state": "staged", "size": stat.st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "stat_dev": stat.st_dev, "stat_ino": stat.st_ino, "stat_mtime_ns": stat.st_mtime_ns,
                "staging_relative_path": name}
        self.monitor.atomic_json_file(path.parent / ("." + path.name + ".meta.json"), meta)

    def start_selected(self, names=None, verify=True, cleanup=False, eject=False):
        names = names or ["new.bin"]
        for name in names:
            self.register_source(name)
        with (mock.patch.object(self.monitor, "ltfs_is_mounted", return_value=True),
              mock.patch.object(self.monitor, "mounted_media_identity", return_value={"media_serial": "TAPE001"}),
              mock.patch.object(self.monitor, "staging_snapshot", return_value={"eligible_files": names + ["unselected.bin"]})):
            return self.monitor.start_archive_batch_workflow(names, {"verify": verify, "cleanup": cleanup, "eject": eject}, "TAPE001")

    def written(self, state, with_result=True):
        self.write_archive_job(self.archive_id, with_result=with_result)
        return self.monitor._write_batch_workflow_state(state["job_id"], status="running", phase="writing",
            current_stage="write", archive_job_id=self.archive_id)

    def test_selected_queue_freezes_scope_and_skips_registration(self):
        state = self.start_selected()
        spec = self.monitor._trusted_batch_workflow_spec(state["job_id"])
        self.assertEqual(spec["names"], ["new.bin"])
        self.assertEqual(spec["archive_selection"]["file_specs"][0]["size"], 3)
        self.assertEqual(state["workflow_kind"], "archive")
        with mock.patch.object(self.monitor, "start_register_batch_job") as register:
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "starting-archive")
            with mock.patch.object(self.monitor, "start_archive_job", return_value={"job_id": self.archive_id}) as archive:
                self.monitor.reconcile_batch_workflow()
            archive.assert_called_once_with(["new.bin"], "quick", batch_workflow_job_id=state["job_id"])
            register.assert_not_called()

    def test_verify_exact_written_subset_not_all_pending_tape_files(self):
        state = self.start_selected()
        self.written(state)
        self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "starting-verify")
        with mock.patch.object(self.monitor, "start_verify_job", return_value={"job_id": self.verify_id}) as verify:
            self.monitor.reconcile_batch_workflow()
        verify.assert_called_once_with(["Archive/new.bin"], batch_workflow_job_id=state["job_id"])

    def test_write_only_finishes_without_followup(self):
        state = self.start_selected(verify=False)
        self.written(state)
        with mock.patch.object(self.monitor, "start_verify_job") as verify, mock.patch.object(self.monitor, "start_eject_job") as eject:
            done = self.monitor.reconcile_batch_workflow()
        self.assertEqual(done["status"], "passed")
        self.assertEqual(done["completed_stages"], ["write"])
        verify.assert_not_called(); eject.assert_not_called()

    def test_source_replaced_before_child_launch_rejects_without_systemd(self):
        state = self.start_selected()
        self.monitor.reconcile_batch_workflow()
        (self.staging / "new.bin").write_bytes(b"changed")
        self.register_source("new.bin")
        with ExitStack() as stack:
            for name, value in [("_ensure_no_conflicting_tape_job", None), ("ltfs_is_mounted", True),
                                ("_prepare_archive_root", None), ("mounted_media_identity", {"media_serial": "TAPE001"}),
                                ("staging_snapshot", {"eligible_files": ["new.bin"]})]:
                stack.enter_context(mock.patch.object(self.monitor, name, return_value=value))
            stack.enter_context(mock.patch.object(self.monitor, "ARCHIVE_WORKER", self.staging / "new.bin"))
            run = stack.enter_context(mock.patch.object(self.monitor, "run"))
            with self.assertRaisesRegex(RuntimeError, "队列建立时不一致"):
                self.monitor.start_archive_job(["new.bin"], batch_workflow_job_id=state["job_id"])
            run.assert_not_called()

    def test_archive_child_is_bound_before_launch_and_restart_cannot_relaunch(self):
        state = self.start_selected()
        self.monitor.reconcile_batch_workflow()
        def run(command, **kwargs):
            observed = self.monitor.batch_job_snapshot()
            self.assertEqual(observed["phase"], "writing")
            self.assertIsNotNone(observed.get("archive_job_id"))
            return {"ok": True, "output": ""}
        with ExitStack() as stack:
            for name, value in [("_ensure_no_conflicting_tape_job", None), ("ltfs_is_mounted", True),
                                ("_prepare_archive_root", None), ("mounted_media_identity", {"media_serial": "TAPE001"}),
                                ("staging_snapshot", {"eligible_files": ["new.bin", "other.bin"]})]:
                stack.enter_context(mock.patch.object(self.monitor, name, return_value=value))
            stack.enter_context(mock.patch.object(self.monitor, "ARCHIVE_WORKER", self.staging / "new.bin"))
            stack.enter_context(mock.patch.object(self.monitor, "run", side_effect=run))
            self.monitor.start_archive_job(["new.bin"], batch_workflow_job_id=state["job_id"])
        with mock.patch.object(self.monitor, "start_archive_job") as launch:
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "writing")
            launch.assert_not_called()

    def test_foreign_new_archive_is_never_adopted_by_time(self):
        state = self.start_selected()
        self.monitor.reconcile_batch_workflow()
        foreign = self.write_archive_job(self.archive_id)
        with mock.patch.object(self.monitor, "archive_job_snapshot", return_value=foreign), mock.patch.object(self.monitor, "start_archive_job", side_effect=RuntimeError("busy")) as start:
            result = self.monitor.reconcile_batch_workflow()
        start.assert_called_once()
        self.assertEqual(result["status"], "failed")
        self.assertIsNone(result.get("archive_job_id"))

    def test_other_file_in_archive_spec_cannot_be_verified(self):
        state = self.start_selected()
        self.written(state)
        self.monitor.reconcile_batch_workflow()
        spec_path = self.jobs / (self.archive_id + ".spec.json")
        spec = json.loads(spec_path.read_text())
        spec["file_specs"][0]["sha256"] = "f" * 64
        self.monitor.atomic_json_file(spec_path, spec)
        with mock.patch.object(self.monitor, "start_verify_job") as verify:
            self.assertEqual(self.monitor.reconcile_batch_workflow()["status"], "failed")
        verify.assert_not_called()

    def test_options_and_media_must_be_explicit_and_valid(self):
        for options in [{"verify": False, "cleanup": True, "eject": False},
                        {"verify": 1, "cleanup": False, "eject": False},
                        {"verify": True, "cleanup": False, "eject": False, "write": False}]:
            with self.assertRaises(ValueError):
                self.monitor.start_archive_batch_workflow(["new.bin"], options, "TAPE001")
        self.assertFalse(self.monitor.BATCH_STATE_FILE.exists())
        self.register_source("new.bin")
        with mock.patch.object(self.monitor, "ltfs_is_mounted", return_value=True), mock.patch.object(self.monitor, "mounted_media_identity", return_value={"media_serial": "OTHER"}):
            with self.assertRaisesRegex(RuntimeError, "磁带已变化"):
                self.monitor.start_archive_batch_workflow(["new.bin"], {"verify": False, "cleanup": False, "eject": False}, "TAPE001")

    def test_zero_byte_readback_rejected_before_queue_creation(self):
        self.register_source("empty.bin", b"")
        with self.assertRaisesRegex(ValueError, "零字节"):
            self.start_selected(["empty.bin"])
        self.assertFalse(self.monitor.BATCH_STATE_FILE.exists())

    def test_busy_never_reads_staging_or_changes_current_queue(self):
        with mock.patch.object(self.monitor, "_ensure_no_conflicting_tape_job", side_effect=RuntimeError("busy")), mock.patch.object(self.monitor, "_freeze_selected_archive") as freeze:
            with self.assertRaisesRegex(RuntimeError, "busy"):
                self.monitor.start_archive_batch_workflow(["new.bin"], {"verify": True, "cleanup": False, "eject": False}, "TAPE001")
        freeze.assert_not_called()

    def test_no_selected_write_results_skips_verify_keeps_staging_then_ejects(self):
        state = self.start_selected(cleanup=True, eject=True)
        state = self.written(state, with_result=False)
        self.monitor._write_batch_workflow_state(state["job_id"], phase="starting-verify", current_stage="verify",
            completed_stages=["write"], capacity_exhausted=True, unwritten_files=1, deferred_error_count=1)
        with mock.patch.object(self.monitor, "start_verify_job") as verify:
            after = self.monitor.reconcile_batch_workflow()
        verify.assert_not_called()
        self.assertEqual(after["phase"], "starting-cleanup")
        # Empty committed subset cannot authorize deletion even with old proof.
        self.assertEqual(self.monitor._batch_cleanup_items(state["job_id"], []), [])
        after = self.monitor._write_batch_workflow_state(state["job_id"], cleanup_retained_files=1)
        after = self.monitor._batch_advance_after_stage(after, "cleanup")
        self.assertEqual(after["phase"], "starting-eject")
        done = self.monitor._batch_advance_after_stage(after, "eject")
        self.assertEqual(done["phase"], "completed-with-errors")
        self.assertTrue((self.staging / "new.bin").exists())

    def test_selected_cleanup_accepts_own_proof_and_rejects_unselected(self):
        state = self.start_selected(cleanup=True)
        self.written(state)
        state = self.monitor._write_batch_workflow_state(state["job_id"], phase="starting-cleanup", current_stage="cleanup",
            completed_stages=["write", "verify"], verify_job_id=self.verify_id)
        own = cleanup_tests.AutomaticCleanupTests.candidate(self)
        other = cleanup_tests.AutomaticCleanupTests.candidate(self, "other.bin")
        verify = {"job_id": self.verify_id, "status": "passed", "readback_io_mode": "o_direct", "full_readback_verified": True, "proof_status": "passed"}
        with mock.patch.object(self.monitor, "verify_job_snapshot", return_value=verify):
            selected = self.monitor._batch_cleanup_items(state["job_id"], [own, other])
        self.assertEqual([item["name"] for item in selected], ["new.bin"])
        replacement = copy.deepcopy(own)
        replacement["staging_identity"]["ino"] += 1
        with mock.patch.object(self.monitor, "verify_job_snapshot", return_value=verify):
            self.assertEqual(self.monitor._batch_cleanup_items(state["job_id"], [replacement]), [])

    def test_archive_endpoint_guard_runs_before_start(self):
        handler = _handler(host="evil.example", origin="https://evil.example")
        handler.path = "/api/tape/archive-workflow"
        handler.send_bytes = mock.Mock()
        with mock.patch.object(self.monitor, "start_archive_batch_workflow") as start:
            handler.do_POST()
        self.assertEqual(handler.send_bytes.call_args.args[0], 421)
        start.assert_not_called()

    def test_capacity_subset_continues_verify_cleanup_eject_before_reporting(self):
        m = self.monitor
        state = self.start_selected(["new.bin", "unwritten.bin"], cleanup=True, eject=True)
        self.written(state)
        spec_path = self.jobs / (self.archive_id + ".spec.json")
        archive_spec = json.loads(spec_path.read_text())
        frozen = m._trusted_batch_workflow_spec(state["job_id"])
        archive_spec.update(files=frozen["names"], file_specs=frozen["archive_selection"]["file_specs"])
        m.atomic_json_file(spec_path, archive_spec)
        archive_path = self.jobs / (self.archive_id + ".state.json")
        child = json.loads(archive_path.read_text())
        child.update(status="failed", phase="capacity-exhausted", requested_files=frozen["names"],
                     capacity_exhausted=True, requires_manual_review=False, needs_recovery=False,
                     mutation_started=False, mutation_committed=True, unwritten_files=1)
        m.atomic_json_file(archive_path, child)
        after = m.reconcile_batch_workflow()
        self.assertEqual(after["phase"], "starting-verify")
        self.assertNotIn("error", after)
        with mock.patch.object(m, "start_verify_job", return_value={"job_id": self.verify_id}) as verify:
            m.reconcile_batch_workflow()
        verify.assert_called_once_with(["Archive/new.bin"], batch_workflow_job_id=state["job_id"])
        with mock.patch.object(m, "verify_job_snapshot", return_value={"job_id": self.verify_id, "status": "passed"}):
            after = m.reconcile_batch_workflow()
        self.assertEqual(after["phase"], "starting-cleanup")
        own = cleanup_tests.AutomaticCleanupTests.candidate(self)
        unselected = cleanup_tests.AutomaticCleanupTests.candidate(self, "unwritten.bin")
        with mock.patch.object(m, "verify_job_snapshot", return_value={"job_id": self.verify_id, "status": "passed", "readback_io_mode": "o_direct", "full_readback_verified": True, "proof_status": "passed"}):
            selected = m._batch_cleanup_items(state["job_id"], [own, unselected])
        self.assertEqual([item["name"] for item in selected], ["new.bin"])
        after = m._write_batch_workflow_state(state["job_id"], cleanup_files=1, cleanup_retained_files=1)
        after = m._batch_advance_after_stage(after, "cleanup")
        self.assertEqual(after["phase"], "starting-eject")
        done = m._batch_advance_after_stage(after, "eject")
        self.assertEqual(done["phase"], "completed-with-errors")
        self.assertEqual(done["completed_stages"], ["write", "verify", "cleanup", "eject"])
        self.assertTrue((self.staging / "unwritten.bin").exists())

    def test_confirmed_archive_endpoint_routes_exact_payload(self):
        handler = _handler(host="127.0.0.1:19092", origin="http://127.0.0.1:19092")
        handler.path = "/api/tape/archive-workflow"
        payload = {"confirm": True, "names": ["new.bin"], "media_serial": "TAPE001",
                   "options": {"verify": True, "cleanup": True, "eject": True}}
        handler.read_json_body = mock.Mock(return_value=payload)
        handler.send_bytes = mock.Mock()
        with mock.patch.object(self.monitor, "start_archive_batch_workflow", return_value={"status": "queued"}) as start:
            handler.do_POST()
        self.assertEqual(handler.send_bytes.call_args.args[0], 202)
        start.assert_called_once_with(payload["names"], payload["options"], "TAPE001", per_file_cleanup=True)
        for key in ("confirm", "media_serial"):
            handler.read_json_body.return_value = {k: v for k, v in payload.items() if k != key}
            with mock.patch.object(self.monitor, "start_archive_batch_workflow") as start:
                handler.do_POST()
            self.assertEqual(handler.send_bytes.call_args.args[0], 400)
            start.assert_not_called()

    def test_cannot_start_eject_before_chosen_verify_and_cleanup_finish(self):
        state = self.start_selected(cleanup=True, eject=True)
        self.monitor._write_batch_workflow_state(state["job_id"], status="running", phase="starting-eject",
            current_stage="eject", completed_stages=["write"])
        with self.assertRaisesRegex(RuntimeError, "前序任务"):
            self.monitor._archive_workflow_authority(state["job_id"], "eject")


if __name__ == "__main__":
    unittest.main()
