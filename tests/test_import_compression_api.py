from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import http.client
import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock


ROOT = APP_DIR
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


class ImportCompressionApiTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.app = self.root / "app"
        self.staging = self.app / "staging"
        self.jobs = self.app / "jobs"
        self.checksums = self.app / "checksums"
        self.source_root = self.root / "source-root"
        self.mount = self.root / "mount"
        for path in (
            self.staging,
            self.jobs,
            self.checksums,
            self.source_root,
            self.mount,
        ):
            path.mkdir(parents=True)

        env = {
            "TAPE_MONITOR_APP_DIR": str(self.app),
            "TAPE_MONITOR_STAGING_DIR": str(self.staging),
            "TAPE_MONITOR_JOBS_DIR": str(self.jobs),
            "TAPE_MONITOR_CHECKSUM_DIR": str(self.checksums),
            "TAPE_MONITOR_IMPORT_STATE": str(self.jobs / "staging-import.json"),
            "TAPE_MONITOR_IMPORT_ROOTS": str(self.source_root),
            "TAPE_MONITOR_IMPORT_WORKER": str(ROOT / "tape_folder_import_worker.py"),
            "TAPE_MONITOR_LTFS_MOUNT": str(self.mount),
            "TAPE_MONITOR_MAINTENANCE_FLAG": str(self.root / "maintenance.flag"),
            "TAPE_MONITOR_OPERATION_LOCK": str(self.root / "operation.lock"),
            "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(self.root / "staging-operation.lock"),
            "TAPE_MONITOR_START_LOCK": str(self.root / "start.lock"),
            "TAPE_MONITOR_MAX_TOTAL_BYTES": str(64 * 1024**2),
            "TAPE_MONITOR_MIN_FREE_BYTES": "0",
            "TAPE_MONITOR_PORT": "0",
        }
        self.env_patch = mock.patch.dict(os.environ, env, clear=False)
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)

        import tape_catalog
        import tape_folder_import_worker
        import tape_monitor

        importlib.reload(tape_catalog)
        self.monitor = importlib.reload(tape_monitor)
        self.worker = importlib.reload(tape_folder_import_worker)

    def make_source(self, name: str, files: dict[str, bytes]) -> Path:
        source = self.source_root / name
        source.mkdir(parents=True)
        for relative, payload in files.items():
            target = source / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
        return source

    def run_server(self):
        server = self.monitor.RestrictedThreadingHTTPServer(
            ("127.0.0.1", 0), self.monitor.Handler
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop)
        return server

    def post_json(self, server, path: str, payload: dict):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        connection = http.client.HTTPConnection(
            "127.0.0.1", server.server_port, timeout=10
        )
        try:
            connection.request(
                "POST",
                path,
                body=body,
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": str(len(body)),
                },
            )
            response = connection.getresponse()
            result = json.loads(response.read().decode("utf-8"))
            return response.status, result
        finally:
            connection.close()

    def test_compression_level_is_exact_and_copy_forbids_explicit_field(self):
        normalize = self.monitor.normalize_import_compression_level
        self.assertEqual(normalize(import_mode="zip"), "standard")
        for level in ("store", "fast", "standard"):
            with self.subTest(level=level):
                self.assertEqual(normalize(level, "zip"), level)
        for invalid in (None, "", "FAST", " fast ", 1, True, [], {}):
            with self.subTest(invalid=invalid):
                with self.assertRaises(ValueError):
                    normalize(invalid, "zip")

        self.assertIsNone(normalize(import_mode="copy"))
        for explicit in (None, "", "store", "fast", "standard"):
            with self.subTest(copy_explicit=explicit):
                with self.assertRaises(ValueError):
                    normalize(explicit, "copy")

    def test_monitor_and_worker_profile_contracts_stay_aligned(self):
        self.assertEqual(
            tuple(self.worker.ZIP_COMPRESSION_PROFILES),
            self.monitor.IMPORT_COMPRESSION_LEVELS,
        )
        self.assertEqual(
            {
                level: (
                    profile["compression_format"],
                    profile["deflate_level"],
                )
                for level, profile in self.worker.ZIP_COMPRESSION_PROFILES.items()
            },
            self.monitor.IMPORT_COMPRESSION_PUBLIC_PROFILES,
        )
        self.assertEqual(self.worker.ZIP_COMPRESSION_ENGINE, "python-zipfile")

    def test_preflight_reports_bounded_extension_and_byte_statistics(self):
        source = self.make_source(
            "Types",
            {
                "A.JPG": b"a" * 7,
                "nested/B.jpg": b"b" * 5,
                "nested/clip.MP4": b"c" * 11,
                "archive.tar.GZ": b"d" * 13,
                "README": b"e" * 3,
                ".hidden.JPG": b"hidden",
            },
        )

        result = self.monitor.folder_import_preflight(str(source))

        self.assertEqual(result["supported_compression_levels"], ["store", "fast", "standard"])
        self.assertFalse(result["file_count_is_lower_bound"])
        stats = result["file_type_stats"]
        self.assertTrue(stats["complete"])
        self.assertEqual(stats["sampled_files"], 5)
        self.assertEqual(stats["sampled_bytes"], 39)
        by_extension = {item["extension"]: item for item in stats["extensions"]}
        self.assertEqual(
            by_extension,
            {
                "": {"extension": "", "file_count": 1, "total_bytes": 3},
                ".gz": {"extension": ".gz", "file_count": 1, "total_bytes": 13},
                ".jpg": {"extension": ".jpg", "file_count": 2, "total_bytes": 12},
                ".mp4": {"extension": ".mp4", "file_count": 1, "total_bytes": 11},
            },
        )

    def test_preflight_marks_101_file_type_sample_incomplete(self):
        source = self.make_source(
            "Many",
            {"f%03d.JPG" % index: b"x" for index in range(101)},
        )

        result = self.monitor.folder_import_preflight(str(source))

        self.assertTrue(result["compression_recommended"])
        self.assertTrue(result["file_count_is_lower_bound"])
        self.assertFalse(result["file_type_stats"]["complete"])
        self.assertEqual(result["file_type_stats"]["sampled_files"], 101)
        self.assertEqual(
            result["file_type_stats"]["extensions"],
            [{"extension": ".jpg", "file_count": 101, "total_bytes": 101}],
        )

    def test_start_job_passes_profile_to_spec_state_and_public_response(self):
        source = self.make_source("Photos", {"a.jpg": b"jpeg"})
        with (
            mock.patch.object(self.monitor, "_ensure_no_conflicting_tape_job"),
            mock.patch.object(self.monitor, "import_job_snapshot", return_value={"status": "none"}),
            mock.patch.object(self.monitor, "register_job_active", return_value=False),
            mock.patch.object(
                self.monitor,
                "run",
                return_value={"ok": True, "output": "started"},
            ),
        ):
            job = self.monitor.start_import_job(
                str(source), "zip", "photos.zip", "fast"
            )

        spec_path = self.jobs / (job["job_id"] + ".import.json")
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        self.assertEqual(spec["compression_level"], "fast")
        self.assertEqual(job["compression_level"], "fast")
        self.assertEqual(
            self.monitor.public_job_state(job)["compression_level"], "fast"
        )

    def test_http_contract_accepts_zip_profile_and_rejects_copy_profile(self):
        server = self.run_server()
        observed = {}

        def fake_start(path, mode, archive_name, compression_level):
            observed["args"] = (path, mode, archive_name, compression_level)
            return {
                "job_id": "import-api-1",
                "status": "queued",
                "import_mode": mode,
                "archive_filename": archive_name,
                "compression_level": compression_level,
            }

        with mock.patch.object(self.monitor, "start_import_job", side_effect=fake_start):
            status, result = self.post_json(
                server,
                "/api/staging/import-path",
                {
                    "confirm": True,
                    "path": "/allowed/source",
                    "mode": "zip",
                    "archive_name": "photos.zip",
                    "compression_level": "store",
                },
            )
        self.assertEqual(status, 202, result)
        self.assertEqual(
            observed["args"],
            ("/allowed/source", "zip", "photos.zip", "store"),
        )
        self.assertEqual(result["job"]["compression_level"], "store")

        for explicit in (None, "store"):
            with self.subTest(copy_level=explicit):
                status, result = self.post_json(
                    server,
                    "/api/staging/import-path",
                    {
                        "confirm": True,
                        "path": "/allowed/source",
                        "mode": "copy",
                        "compression_level": explicit,
                    },
                )
                self.assertEqual(status, 400, result)

    def test_public_state_and_task_log_hide_invalid_compression_fields(self):
        valid = {
            "job_id": "import-valid",
            "status": "passed",
            "import_mode": "zip",
            "compression_level": "standard",
            "compression_format": "zip-deflate",
            "compression_engine": "python-zipfile",
            "compression_deflate_level": 6,
        }
        public = self.monitor.public_job_state(valid)
        self.assertEqual(public["compression_level"], "standard")
        self.assertEqual(public["compression_deflate_level"], 6)
        log, _epoch = self.monitor._normalize_task_log_state(valid, "import", time.time())
        self.assertEqual(log["compression_level"], "standard")
        self.assertEqual(log["compression_format"], "zip-deflate")

        mismatched = {
            **valid,
            "compression_format": "zip-store",
            "compression_deflate_level": 1,
        }
        public = self.monitor.public_job_state(mismatched)
        self.assertEqual(public["compression_level"], "standard")
        self.assertNotIn("compression_format", public)
        self.assertNotIn("compression_deflate_level", public)
        log, _epoch = self.monitor._normalize_task_log_state(
            mismatched, "import", time.time()
        )
        self.assertEqual(log["compression_level"], "standard")
        self.assertNotIn("compression_format", log)
        self.assertNotIn("compression_deflate_level", log)

        invalid = {
            **valid,
            "import_mode": ["zip"],
            "compression_level": ["standard"],
            "compression_format": {"bad": True},
            "compression_engine": ["python-zipfile"],
            "compression_deflate_level": True,
        }
        public = self.monitor.public_job_state(invalid)
        self.assertNotIn("compression_level", public)
        self.assertNotIn("compression_format", public)
        log, _epoch = self.monitor._normalize_task_log_state(invalid, "import", time.time())
        self.assertNotIn("compression_level", log)
        self.assertNotIn("compression_format", log)


if __name__ == "__main__":
    unittest.main()
