from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import copy
import hashlib
import importlib
import itertools
import json
import os
import runpy
import sys
from contextlib import ExitStack
from pathlib import Path
import unittest
from unittest import mock

import test_archive_workflow as archive_fixture
from test_offline_staging_cleanup import _record_and_proof
from test_register_request_guard import _handler


class TaskPauseTests(unittest.TestCase):
    setUpBase = archive_fixture.ArchiveWorkflowTests.setUp
    tearDown = archive_fixture.ArchiveWorkflowTests.tearDown
    register_source = archive_fixture.ArchiveWorkflowTests.register_source
    start_selected = archive_fixture.ArchiveWorkflowTests.start_selected
    write_archive_job = archive_fixture.ArchiveWorkflowTests.write_archive_job
    archive_id = "20260908T150001-1234abcd"
    verify_id = "20260908T150002-1234abcd"

    def setUp(self):
        self.setUpBase()
        self.mount = self.root / "ltfs"
        (self.mount / "Archive").mkdir(parents=True)
        self.worker = importlib.reload(self.monitor.tape_verify_worker)
        self.patches = ExitStack()
        self.addCleanup(self.patches.close)
        self.patches.enter_context(mock.patch.object(self.worker, "MOUNT_DIR", self.mount))
        self.patches.enter_context(mock.patch.object(self.monitor, "TAPE_MOUNT_DIR", self.mount))
        self.patches.enter_context(mock.patch.object(self.monitor, "_transient_unit_absence_proven", return_value=True))
        self.patches.enter_context(mock.patch.object(self.monitor, "mounted_media_identity", return_value={"media_serial": "TAPE001", "mount_session_id": "b" * 64}))

    def write(self, path, value):
        self.monitor.atomic_json_file(path, value)

    def archive_fixture(self, *, parent=False, completed=False):
        batch = self.start_selected(verify=True, cleanup=True, eject=True) if parent else None
        state = self.write_archive_job(self.archive_id, status="running", phase="writing", with_result=completed)
        spec_path = self.jobs / (self.archive_id + ".spec.json")
        spec = json.loads(spec_path.read_text())
        spec["media"]["mount_session_id"] = "a" * 64
        state.update(pause_supported=True, mutation_started=not completed, requires_manual_review=False)
        if completed:
            result = state["results"][0]
            record, _ = _record_and_proof(media_serial="TAPE001", tape_path=result["tape_path"], digest=result["sha256"], size=result["size"])
            result.update(record_type="media-sha256", media_serial="TAPE001", archive_generation_id=self.archive_id + ":1", catalog_state="present", present_on_last_sync=True)
            record.update(archive_job_id=self.archive_id, archive_generation_id=result["archive_generation_id"])
            record.pop("cleanup_proof", None)
            self.write(self.monitor.tape_catalog.media_record_path("TAPE001", result["tape_path"], self.checksums), record)
            (self.mount / result["tape_path"]).write_bytes(b"new")
        self.write(spec_path, spec)
        self.write(self.jobs / (self.archive_id + ".state.json"), state)
        if batch:
            self.monitor._write_batch_workflow_state(batch["job_id"], status="running", phase="writing", current_stage="write", archive_job_id=self.archive_id)
        return state, spec

    def settle(self, kind="archive", *, passed=False):
        path = self.monitor._task_control_state_path(kind, self.archive_id if kind == "archive" else self.verify_id)
        state = json.loads(path.read_text())
        state.update(status="passed" if passed else "paused", phase="completed" if passed else "paused", mutation_started=False, mutation_committed=True, current_bytes=0)
        self.write(path, state)
        return state

    def test_pause_only_records_request_never_signals_or_changes_active_file(self):
        state, spec = self.archive_fixture()
        with mock.patch.object(self.monitor, "run") as run:
            result = self.monitor.request_task_pause("archive", self.archive_id)
        self.assertEqual(result["status"], "pause-requested")
        self.assertEqual(json.loads((self.jobs / (self.archive_id + ".state.json")).read_text()), state)
        run.assert_not_called()
        with self.assertRaises(self.worker.TaskPauseRequested):
            self.worker.check_task_pause(self.archive_id, "archive", spec)

    def test_old_live_worker_rejected_without_mutation(self):
        state, _ = self.archive_fixture()
        state.pop("pause_supported")
        self.write(self.jobs / (self.archive_id + ".state.json"), state)
        with self.assertRaisesRegex(RuntimeError, "旧版"):
            self.monitor.request_task_pause("archive", self.archive_id)
        self.assertFalse((self.jobs / "task-control.json").exists())

    def test_parent_followups_frozen_before_worker_stops(self):
        self.archive_fixture(parent=True)
        self.monitor.request_task_pause("archive", self.archive_id)
        self.assertEqual(self.monitor.batch_job_snapshot()["status"], "paused")
        with mock.patch.object(self.monitor, "start_verify_job") as verify, mock.patch.object(self.monitor, "start_eject_job") as eject:
            for _ in range(3):
                self.monitor.reconcile_batch_workflow()
        verify.assert_not_called(); eject.assert_not_called()
        self.assertFalse(self.monitor.batch_job_active())

    def test_power_cycle_restores_paused_queue_and_original_options(self):
        self.archive_fixture(parent=True, completed=True)
        self.monitor.request_task_pause("archive", self.archive_id)
        self.settle()
        self.assertEqual(self.monitor.public_task_control()["status"], "paused")
        # Clear in-memory locks/state by reloading monitor, retaining only NAS files.
        self.monitor = importlib.reload(self.monitor)
        with (mock.patch.object(self.monitor, "_transient_unit_absence_proven", return_value=True),
              mock.patch.object(self.monitor, "TAPE_MOUNT_DIR", self.mount),
              mock.patch.object(self.monitor, "mounted_media_identity", return_value={"media_serial": "TAPE001", "mount_session_id": "b" * 64}),
              mock.patch.object(self.monitor, "run", return_value={"ok": True}) as run):
            result = self.monitor.continue_or_release_task("archive", self.archive_id)
        self.assertEqual(result["status"], "running")
        command = run.call_args.args[0]
        seed = self.worker.read_resume_checkpoint(self.archive_id, "archive", self.monitor._trusted_archive_spec(self.archive_id), command[-1])
        self.assertEqual([r["tape_path"] for r in seed], ["Archive/new.bin"])
        self.assertEqual(self.monitor._trusted_archive_spec(self.archive_id)["media"]["mount_session_id"], "b" * 64)
        batch = self.monitor.batch_job_snapshot()
        self.assertEqual(batch["phase"], "writing")
        for flag in ("verify_requested", "cleanup_requested", "eject_requested"):
            self.assertTrue(batch[flag])
        self.assertEqual(len(list(self.jobs.glob("*.resume-*.json"))), 1)

    def test_wrong_tape_rejects_resume_but_release_without_tape_preserves_files(self):
        self.archive_fixture(parent=True)
        self.monitor.request_task_pause("archive", self.archive_id)
        self.settle()
        before = (self.staging / "new.bin").read_bytes()
        with mock.patch.object(self.monitor, "mounted_media_identity", return_value={"media_serial": "OTHER"}), mock.patch.object(self.monitor, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "原磁带"):
                self.monitor.continue_or_release_task("archive", self.archive_id)
            run.assert_not_called()
        with mock.patch.object(self.monitor, "mounted_media_identity", side_effect=RuntimeError("power off")), mock.patch.object(self.monitor, "run") as run:
            self.monitor.continue_or_release_task("archive", self.archive_id, release=True)
            run.assert_not_called()
        self.assertEqual((self.staging / "new.bin").read_bytes(), before)
        self.assertEqual(self.monitor.batch_job_snapshot()["status"], "cancelled")
        self.assertEqual(self.monitor.public_task_control()["status"], "none")

    def test_no_resume_or_release_while_file_is_still_writing(self):
        self.archive_fixture(); self.monitor.request_task_pause("archive", self.archive_id)
        for release in (False, True):
            with self.assertRaisesRegex(RuntimeError, "尚未安全暂停"):
                self.monitor.continue_or_release_task("archive", self.archive_id, release=release)

    def test_stopped_state_not_enough_without_process_exit_or_locks(self):
        self.archive_fixture(); self.monitor.request_task_pause("archive", self.archive_id); self.settle()
        with mock.patch.object(self.monitor, "_transient_unit_absence_proven", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "尚未完全退出"):
                self.monitor.continue_or_release_task("archive", self.archive_id)
        with self.monitor.operation_lock():
            with self.assertRaises(RuntimeError):
                self.monitor.continue_or_release_task("archive", self.archive_id, release=True)

    def test_changed_unwritten_source_rejected_before_launch(self):
        self.archive_fixture(); self.monitor.request_task_pause("archive", self.archive_id); self.settle()
        (self.staging / "new.bin").write_bytes(b"different")
        with mock.patch.object(self.monitor, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "暂存文件"):
                self.monitor.continue_or_release_task("archive", self.archive_id)
            run.assert_not_called()
        self.assertEqual(self.monitor.public_task_control()["status"], "paused")

    def test_launch_failure_restores_pause_and_old_spec(self):
        _, old_spec = self.archive_fixture(); self.monitor.request_task_pause("archive", self.archive_id); self.settle()
        with mock.patch.object(self.monitor, "run", return_value={"ok": False}):
            with self.assertRaisesRegex(RuntimeError, "启动结果未确认"):
                self.monitor.continue_or_release_task("archive", self.archive_id)
        self.assertEqual(self.monitor.public_task_control()["status"], "paused")
        self.assertEqual(self.monitor._trusted_archive_spec(self.archive_id), old_spec)

    def test_launch_uncertainty_never_duplicates_worker_or_advances_parent(self):
        self.archive_fixture(parent=True); self.monitor.request_task_pause("archive", self.archive_id); self.settle()
        with mock.patch.object(self.monitor, "_transient_unit_absence_proven", side_effect=[True, False]), mock.patch.object(self.monitor, "run", return_value={"ok": False}) as run:
            with self.assertRaises(RuntimeError):
                self.monitor.continue_or_release_task("archive", self.archive_id)
            with self.assertRaises(RuntimeError):
                self.monitor.continue_or_release_task("archive", self.archive_id)
            self.assertEqual(run.call_count, 1)
        self.assertEqual(self.monitor.task_control_snapshot()["status"], "resuming")
        self.assertEqual(self.monitor.batch_job_snapshot()["status"], "paused")

    def test_restart_after_resume_intent_restores_only_proven_unstarted_worker(self):
        _, old = self.archive_fixture(parent=True)
        self.monitor.request_task_pause("archive", self.archive_id); paused = self.settle()
        with mock.patch.object(self.monitor, "run", side_effect=RuntimeError("simulated monitor crash before launch")):
            with self.assertRaises(RuntimeError):
                self.monitor.continue_or_release_task("archive", self.archive_id)
        with mock.patch.object(self.monitor, "_transient_unit_absence_proven", return_value=False):
            self.monitor.reconcile_task_control()
            self.assertEqual(self.monitor.task_control_snapshot()["status"], "resuming")
        with mock.patch.object(self.monitor, "run") as run:
            self.monitor.reconcile_task_control()
            run.assert_not_called()
        self.assertEqual(self.monitor.task_control_snapshot()["status"], "paused")
        self.assertEqual(self.monitor._trusted_archive_spec(self.archive_id), old)
        self.assertEqual(json.loads((self.jobs / (self.archive_id + ".state.json")).read_text()), paused)

    def test_resume_started_worker_reconciles_without_second_launch(self):
        self.archive_fixture(parent=True); self.monitor.request_task_pause("archive", self.archive_id); self.settle()
        def uncertain(command, **kwargs):
            path = self.jobs / (self.archive_id + ".state.json")
            state = json.loads(path.read_text())
            state.update(started_at="2026-09-08T12:00:00+08:00", resume_checkpoint_sha256=command[-1], status="running", phase="writing")
            self.write(path, state)
            raise RuntimeError("monitor lost launcher reply")
        with mock.patch.object(self.monitor, "run", side_effect=uncertain):
            with self.assertRaises(RuntimeError):
                self.monitor.continue_or_release_task("archive", self.archive_id)
        with mock.patch.object(self.monitor, "run") as run:
            self.monitor.reconcile_task_control()
            run.assert_not_called()
        self.assertEqual(self.monitor.task_control_snapshot()["status"], "running")
        self.assertEqual(self.monitor.batch_job_snapshot()["phase"], "writing")

    def test_pause_intent_missing_command_is_recovered_without_tape_io(self):
        _, spec = self.archive_fixture(parent=True); self.monitor.request_task_pause("archive", self.archive_id)
        (self.jobs / (self.archive_id + ".control.json")).unlink()
        with mock.patch.object(self.monitor, "run") as run:
            self.monitor.reconcile_task_control()
            run.assert_not_called()
        self.assertEqual(self.worker.read_task_control(self.archive_id, "archive", spec)["action"], "pause")

    def test_original_queue_reserved_but_media_control_allowed_after_pause(self):
        self.archive_fixture(); self.monitor.request_task_pause("archive", self.archive_id); self.settle()
        with self.assertRaisesRegex(RuntimeError, "原任务队列"):
            self.monitor._ensure_no_conflicting_tape_job()
        self.monitor._ensure_no_conflicting_tape_job(allow_paused_media_control=True)

    def test_last_file_finished_race_preserves_followups_until_continue(self):
        self.archive_fixture(parent=True, completed=True); self.monitor.request_task_pause("archive", self.archive_id); self.settle(passed=True)
        self.assertEqual(self.monitor.reconcile_batch_workflow()["status"], "paused")
        with mock.patch.object(self.monitor, "run") as run:
            self.monitor.continue_or_release_task("archive", self.archive_id)
            run.assert_not_called()
        self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "starting-verify")

    def test_control_file_hash_identity_and_symlink_checked(self):
        _, spec = self.archive_fixture(); self.monitor.request_task_pause("archive", self.archive_id)
        other = copy.deepcopy(spec); other["files"] = ["evil"]
        with self.assertRaisesRegex(RuntimeError, "冻结任务"):
            self.worker.read_task_control(self.archive_id, "archive", other)
        path = self.jobs / (self.archive_id + ".control.json")
        path.rename(self.jobs / "original-control.json"); path.symlink_to(self.jobs / "original-control.json")
        with self.assertRaises(OSError):
            self.worker.read_task_control(self.archive_id, "archive", spec)

    def test_release_requires_exact_task_id_and_confirmed_api_origin(self):
        self.archive_fixture(); self.monitor.request_task_pause("archive", self.archive_id); self.settle()
        with self.assertRaises(RuntimeError):
            self.monitor.continue_or_release_task("archive", "20260908T150001-ffffffff", release=True)
        for endpoint in ("pause", "continue", "release"):
            handler = _handler(host="evil.example", origin="https://evil.example")
            handler.path = "/api/tape/task-" + endpoint
            handler.send_bytes = mock.Mock()
            with mock.patch.object(self.monitor, "request_task_pause") as pause, mock.patch.object(self.monitor, "continue_or_release_task") as start:
                handler.do_POST()
                pause.assert_not_called(); start.assert_not_called()
            self.assertEqual(handler.send_bytes.call_args.args[0], 421)

    def test_paused_catalog_revokes_partial_proof_and_remains_pending(self):
        state, _ = self.archive_fixture(completed=True)
        r = state["results"][0]
        record_path = self.monitor.tape_catalog.media_record_path("TAPE001", r["tape_path"], self.checksums)
        record = json.loads(record_path.read_text())
        fingerprint = self.monitor.staging_cleanup.archive_generation_fingerprint(record)
        result = {"job_id": self.verify_id, "status": "paused", "verified": False, "readback_io_mode": "o_direct", "full_readback_verified": False, "actual_size": 0}
        with self.assertRaisesRegex(RuntimeError, "generation changed"):
            self.monitor.tape_catalog.update_verification("TAPE001", r["tape_path"], result, self.checksums, expected_generation_fingerprint="f" * 64)
        self.monitor.tape_catalog.update_verification("TAPE001", r["tape_path"], result, self.checksums, expected_generation_fingerprint=fingerprint)
        current = json.loads(record_path.read_text())
        self.assertEqual(current["readback_status"], "pending")
        self.assertNotIn("cleanup_proof", current)
        self.assertEqual(self.monitor.full_readback_display_state(current)["full_readback_state"], "pending")

    def test_real_archive_worker_finishes_current_file_then_resumes_remaining_only(self):
        # Real worker/filesystem, with a fake LTFS mount and no system service calls.
        self.app.chmod(0o750)
        self.staging.chmod(0o750)
        payload = b"x" * (self.worker.CHUNK + 2048)
        (self.staging / "new.bin").write_bytes(payload)
        self.register_source("new.bin")
        self.register_source("second.bin", b"second")
        _, spec = self.archive_fixture()
        second = (self.staging / "second.bin").stat()
        spec["files"].append("second.bin")
        spec["file_specs"].append({"path": "second.bin", "size": second.st_size, "sha256": hashlib.sha256(b"second").hexdigest(),
            "stat_dev": second.st_dev, "stat_ino": second.st_ino, "stat_mtime_ns": second.st_mtime_ns})
        spec_path = self.jobs / (self.archive_id + ".spec.json")
        self.write(spec_path, spec)
        self.monitor.tape_catalog.set_current_media({"media_serial": "TAPE001", "present": True}, self.checksums)
        original_atomic = self.monitor.tape_catalog.atomic_json
        requested = []
        def publish(path, state):
            result = original_atomic(path, state)
            if Path(path).name == self.archive_id + ".state.json" and state.get("phase") == "writing" and 0 < state.get("current_bytes", 0) < len(payload) and not requested:
                requested.append(state["current_bytes"])
                self.monitor.request_task_pause("archive", self.archive_id)
            return result
        worker_path = (APP_DIR / "tape_archive_worker.py")
        real_paths = {"TAPE_MONITOR_MOUNT_DIR": str(self.mount.resolve()), "TAPE_MONITOR_APP_DIR": str(self.app.resolve()),
                      "TAPE_MONITOR_STAGING_DIR": str(self.staging.resolve()), "TAPE_MONITOR_JOBS_DIR": str(self.jobs.resolve()),
                      "TAPE_MONITOR_CHECKSUM_DIR": str(self.checksums.resolve())}
        with (mock.patch.dict(os.environ, real_paths),
              mock.patch.object(Path, "is_mount", return_value=True), mock.patch("os.sync", create=True),
              mock.patch("time.monotonic", side_effect=itertools.count(100, 2).__next__),
              mock.patch.object(self.monitor.archive_root, "validate_archive_root"),
              mock.patch.object(self.monitor.tape_catalog, "atomic_json", side_effect=publish),
              mock.patch.object(sys, "argv", [str(worker_path), str(spec_path)])):
            runpy.run_path(str(worker_path), run_name="__main__")
        state = json.loads((self.jobs / (self.archive_id + ".state.json")).read_text())
        self.assertTrue(requested, state)
        self.assertEqual(state["status"], "paused", state)
        self.assertEqual(state["completed_files"], 1)
        self.assertEqual((self.mount / "Archive/new.bin").read_bytes(), payload)
        self.assertFalse((self.mount / "Archive/second.bin").exists())
        self.assertTrue(self.monitor.operation_lock_is_free())
        self.assertTrue(self.monitor.staging_operation_lock_is_free())
        inode = (self.mount / "Archive/new.bin").stat().st_ino
        with mock.patch.object(self.monitor, "run", return_value={"ok": True}) as run:
            self.monitor.continue_or_release_task("archive", self.archive_id)
        with (mock.patch.dict(os.environ, real_paths),
              mock.patch.object(Path, "is_mount", return_value=True), mock.patch("os.sync", create=True),
              mock.patch.object(self.monitor.archive_root, "validate_archive_root"),
              mock.patch.object(self.worker, "verify_tape_file", side_effect=AssertionError("must not reread completed file")),
              mock.patch.object(sys, "argv", [str(worker_path), str(spec_path), run.call_args.args[0][-1]])):
            runpy.run_path(str(worker_path), run_name="__main__")
        done = json.loads((self.jobs / (self.archive_id + ".state.json")).read_text())
        self.assertEqual(done["status"], "passed", done)
        self.assertEqual(done["completed_files"], 2)
        self.assertEqual((self.mount / "Archive/second.bin").read_bytes(), b"second")
        self.assertEqual((self.mount / "Archive/new.bin").stat().st_ino, inode)

    def verify_fixture(self):
        items = []
        for name in ("first.bin", "second.bin"):
            contents = name.encode()
            (self.mount / "Archive" / name).write_bytes(contents)
            digest = hashlib.sha256(contents).hexdigest()
            record, _ = _record_and_proof(media_serial="TAPE001", tape_path="Archive/" + name, size=len(contents), digest=digest)
            record.pop("cleanup_proof")
            self.write(self.monitor.tape_catalog.media_record_path("TAPE001", record["tape_path"], self.checksums), record)
            items.append({"tape_path": record["tape_path"], "size": len(contents), "sha256": digest,
                "generation_fingerprint": self.monitor.staging_cleanup.archive_generation_fingerprint(record),
                "cleanup_binding_required": False, "cleanup_binding": None})
        spec = {"job_id": self.verify_id, "unit": f"fnos-tape-verify-{self.verify_id.lower()}.service",
            "created_at": "2026-09-08T00:00:00+08:00", "state_file": str(self.monitor.VERIFY_STATE_FILE),
            "media_serial": "TAPE001", "mount_session_id": "a" * 64, "proof_namespace": {}, "readback_io_mode": "o_direct", "items": items}
        path = self.jobs / (self.verify_id + ".verify.json")
        self.write(path, spec)
        self.monitor.tape_catalog.set_current_media({"media_serial": "TAPE001", "present": True}, self.checksums)
        return path, spec

    def test_verify_interrupts_current_read_without_proof_and_restarts_at_zero(self):
        path, spec = self.verify_fixture()
        reads = []
        def read(_mount, name, size, digest, *, progress, **kwargs):
            # Model the real verifier: every invocation opens the complete file
            # at byte zero. It exposes no partial hash/offset resume parameter.
            reads.append((name, 0))
            if name.endswith("second.bin"):
                self.monitor.request_task_pause("verify", self.verify_id)
                progress(1)
                self.fail("pause must unwind immediately from the read callback")
            progress(size)
            return {"status": "passed", "verified": True, "readback_status": "passed", "full_readback_verified": True,
                    "actual_size": size, "readback_sha256": digest, "quick_verified": True, "proof_status": "not-applicable"}
        with (mock.patch.object(Path, "is_mount", return_value=True),
              mock.patch.object(self.worker, "require_proof_namespace_runtime", return_value=mock.Mock()),
              mock.patch.object(self.worker.staging_cleanup, "strict_proof_namespace", return_value={}),
              mock.patch.object(self.worker, "verify_tape_file", side_effect=read)):
            self.assertEqual(self.worker.main(str(path)), 0)
        paused = self.monitor.verify_job_snapshot()
        self.assertEqual(paused["status"], "paused", paused)
        self.assertEqual(paused["completed_files"], 1)
        self.assertEqual(paused["current_bytes"], 0)
        self.assertEqual(len(paused["results"]), 1)
        record = self.monitor.tape_catalog.read_json(self.monitor.tape_catalog.media_record_path("TAPE001", "Archive/second.bin", self.checksums))
        self.assertEqual(record["readback_status"], "pending")
        self.assertNotIn("cleanup_proof", record)
        self.assertTrue(self.monitor.operation_lock_is_free())
        with mock.patch.object(self.monitor, "ensure_proof_namespace", return_value={}), mock.patch.object(self.monitor, "run", return_value={"ok": True}) as run:
            # Stub namespace argv identity only; no namespace or systemd executes.
            with mock.patch.object(self.monitor, "_verify_worker_launch_command", side_effect=lambda unit,path,sha,namespace,resume: [str(path), sha, resume]):
                self.monitor.continue_or_release_task("verify", self.verify_id)
        command = run.call_args.args[0]
        def reread(_mount, name, size, digest, *, progress, **kwargs):
            reads.append((name, 0)); progress(size)
            return {"status": "passed", "verified": True, "readback_status": "passed", "full_readback_verified": True,
                    "actual_size": size, "readback_sha256": digest, "quick_verified": True, "proof_status": "not-applicable"}
        with (mock.patch.object(Path, "is_mount", return_value=True),
              mock.patch.object(self.worker, "require_proof_namespace_runtime", return_value=mock.Mock()),
              mock.patch.object(self.worker.staging_cleanup, "strict_proof_namespace", return_value={}),
              mock.patch.object(self.worker, "verify_tape_file", side_effect=reread)):
            self.assertEqual(self.worker.main(*command), 0)
        self.assertEqual(reads, [("Archive/first.bin", 0), ("Archive/second.bin", 0), ("Archive/second.bin", 0)])
        done = self.monitor.verify_job_snapshot()
        self.assertEqual(done["status"], "passed", done)
        self.assertEqual(done["passed_files"], 2)
        self.assertEqual(done["processed_bytes"], sum(item["size"] for item in spec["items"]))

if __name__ == "__main__":
    unittest.main()
