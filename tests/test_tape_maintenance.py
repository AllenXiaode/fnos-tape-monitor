from contextlib import ExitStack
import json
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from support import APP_DIR
import tape_catalog
import tape_maintenance
import tape_maintenance_worker as worker


def result(text="", code=0):
    return {"ok": code == 0, "returncode": code, "timed_out": False, "output": text}


INQUIRY = "PQual=0  PDT=1\nUnit serial number: DRIVE-001"
MAM = "Medium serial number: MEDIA-001\nBarcode: ABC123"


class MaintenanceScheduleTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        media = self.root / "media" / "MEDIA-001"
        media.mkdir(parents=True)
        with tape_catalog.catalog_lock(self.root):
            tape_catalog.atomic_json(
                media / "volume.json",
                {
                    "media_serial": "MEDIA-001",
                    "tape_serial": "ABC123",
                    "volume_name": "LTO6-MEDIA-001",
                    "last_catalog_sync_at": "2026-01-01T00:00:00+08:00",
                },
            )
            tape_catalog.atomic_json(
                media / "file.sha256.json",
                {
                    "media_serial": "MEDIA-001",
                    "tape_path": "Archive/movie.mkv",
                    "size": 1,
                    "sha256": "a" * 64,
                    "archived_at": "2026-01-01T00:00:00+08:00",
                },
            )

    def test_archive_baseline_and_due_date_are_visible(self):
        data = tape_maintenance.snapshot(self.root)
        self.assertEqual(data["interval_days"], 365)
        self.assertEqual(data["rows"][0]["baseline_source"], "archive")
        self.assertEqual(data["rows"][0]["next_due_at"], "2027-01-01T00:00:00+08:00")
        self.assertEqual(data["rows"][0]["status"], "ok")

    def test_successful_retension_replaces_archive_baseline(self):
        tape_maintenance.record_result(
            "MEDIA-001",
            job_id="20260923T120000-aabbccdd",
            status="passed",
            at="2026-09-23T12:00:00+08:00",
            root=self.root,
        )
        data = tape_maintenance.snapshot(self.root)
        row = data["rows"][0]
        self.assertEqual(row["baseline_source"], "retension")
        self.assertEqual(row["last_retension_at"], "2026-09-23T12:00:00+08:00")
        self.assertEqual(row["next_due_at"], "2027-09-23T12:00:00+08:00")

    def test_catalog_refresh_does_not_postpone_the_baseline(self):
        volume_path = self.root / "media" / "MEDIA-001" / "volume.json"
        volume = json.loads(volume_path.read_text())
        volume["last_catalog_sync_at"] = "2028-01-01T00:00:00+08:00"
        with tape_catalog.catalog_lock(self.root):
            tape_catalog.atomic_json(volume_path, volume)
        row = tape_maintenance.snapshot(self.root)["rows"][0]
        self.assertEqual(row["baseline_at"], "2026-01-01T00:00:00+08:00")
        self.assertEqual(row["next_due_at"], "2027-01-01T00:00:00+08:00")


class MaintenanceWorkerTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.jobs = self.root / "jobs"
        self.jobs.mkdir()
        self.state_file = self.jobs / "tape-maintenance.json"
        self.job = "20260923T120000-aabbccdd"
        self.spec_path = self.jobs / f"{self.job}.maintenance.json"
        self.spec = {
            "job_id": self.job,
            "unit": f"fnos-tape-maintenance-{self.job.lower()}.service",
            "created_at": "2026-09-23T12:00:00+08:00",
            "drive_serial": "DRIVE-001",
            "nst_device": "/dev/nst0",
            "sg_device": "/dev/sg4",
            "media_serial": "MEDIA-001",
            "state_file": str(self.state_file),
        }
        worker.atomic_json(self.spec_path, self.spec)
        initial = {**self.spec, "status": "queued", "phase": "queued", "updated_at": self.spec["created_at"], "retension_attempted": False, "travel_attempted": False}
        worker.atomic_json(self.state_file, initial)
        worker.atomic_json(self.jobs / f"{self.job}.maintenance.state.json", initial)
        self.mount = self.root / "mount"
        self.flag = self.root / "maintenance.flag"
        self.stack.enter_context(mock.patch.multiple(
            worker,
            JOBS_DIR=self.jobs,
            STATE_FILE=self.state_file,
            OPERATION_LOCK=self.root / "operation.lock",
            STAGING_LOCK=self.root / "staging.lock",
            MAINTENANCE_FLAG=self.flag,
            MOUNT_DIR=self.mount,
            CHECKSUM_DIR=self.root / "checksums",
        ))
        self.commands = []
        self.partition = 0
        self.at_eod = False
        self.stack.enter_context(mock.patch.object(worker, "run_command", side_effect=self.fake_command))

    def fake_command(self, args, _timeout):
        self.commands.append(args)
        if args[0] == "systemctl":
            return result("inactive", 3)
        if args[0] == "sg_inq":
            return result(INQUIRY)
        if args[0] == "sg_turs":
            return result("ready")
        if args[0] == "sg_read_attr" and "-s" not in args:
            return result(MAM + f"\nMaximum capacity in partition [MiB]: {100 if self.partition == 0 else 1000}")
        if args[0] == "sg_read_attr" and args[1:3] == ["-s", "pl"]:
            return result("Partition number list:\nFirst partition number: 0\nNumber of partitions available: 2")
        if args[0] == "mt" and args[-2:] == ["stsetoptions", "can-partitions"]:
            return result("options updated")
        if args[0] == "mt" and args[-1] == "stoptions":
            return result("The options set: can-partitions")
        if args[0] == "mt" and args[-2] == "setpart":
            self.partition = int(args[-1])
            self.at_eod = False
            return result("partition selected")
        if args[0] == "mt" and args[-1] == "rewind":
            self.at_eod = False
            return result("rewound")
        if args[0] == "mt" and args[-1] == "eom":
            self.at_eod = True
            return result("EOD")
        if args[0] == "mt" and args[-1] == "status":
            position = "File number=1, block number=1" if self.at_eod else "File number=0, block number=0"
            return result(f"{position}, partition={self.partition}.")
        raise AssertionError(args)

    def test_physical_travel_uses_one_larger_partition_and_records_success(self):
        digest = hashlib.sha256(self.spec_path.read_bytes()).hexdigest()
        self.assertEqual(worker.main(str(self.spec_path), digest), 0)
        self.assertEqual(sum(1 for command in self.commands if command[-1] == "eom"), 1)
        self.assertFalse(any(command[-1] == "retension" for command in self.commands))
        state = json.loads(self.state_file.read_text())
        self.assertEqual(state["status"], "passed")
        self.assertEqual(state["phase"], "completed")
        self.assertEqual(state["selected_partition"], 1)
        self.assertEqual(state["partition_capacities_mib"], {"0": 100, "1": 1000})
        record = json.loads((self.root / "checksums" / "maintenance.json").read_text())
        self.assertEqual(record["media"]["MEDIA-001"]["last_result"], "passed")

    def test_travel_failure_does_not_record_success(self):
        def fail(args, timeout):
            if args[0] == "mt" and args[-1] == "eom":
                self.commands.append(args)
                return result("unsupported", 1)
            return self.fake_command(args, timeout)

        self.stack.enter_context(mock.patch.object(worker, "run_command", side_effect=fail))
        digest = hashlib.sha256(self.spec_path.read_bytes()).hexdigest()
        self.assertEqual(worker.main(str(self.spec_path), digest), 1)
        state = json.loads(self.state_file.read_text())
        self.assertEqual(state["status"], "failed")
        self.assertFalse(state["requires_manual_review"])
        record = json.loads((self.root / "checksums" / "maintenance.json").read_text())
        self.assertNotIn("last_retension_at", record["media"]["MEDIA-001"])


if __name__ == "__main__":
    unittest.main()
