from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import hashlib
import http.client
import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest import mock
from urllib.parse import quote
import zipfile


ROOT = APP_DIR
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

GIB = 1024 ** 3
_MISSING = object()


class ImportLimitsAndZipNameTests(unittest.TestCase):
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
            "TAPE_MONITOR_MAX_TOTAL_BYTES": str(16 * 1024 ** 2),
            "TAPE_MONITOR_MIN_FREE_BYTES": "0",
            "TAPE_MONITOR_PORT": "0",
        }
        self.env_patch = mock.patch.dict(os.environ, env, clear=False)
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)
        # The production default, rather than a caller's shell override, is part
        # of the contract under test. patch.dict restores any original value.
        os.environ.pop("TAPE_MONITOR_MAX_FILE_BYTES", None)

        import tape_catalog
        import tape_folder_import_worker
        import tape_monitor

        importlib.reload(tape_catalog)
        self.monitor = importlib.reload(tape_monitor)
        self.worker = importlib.reload(tape_folder_import_worker)

    def make_source(self, name, files):
        source = self.source_root / name
        source.mkdir(parents=True)
        for relative, payload in files.items():
            target = source / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
        return source

    def write_spec(
        self,
        job_id,
        source,
        mode="copy",
        archive_filename=_MISSING,
        include_max_file_bytes=True,
        extra=None,
    ):
        info = source.stat()
        state = self.jobs / "staging-import.json"
        spec = {
            "job_id": job_id,
            "unit": "fnos-tape-import-%s.service" % job_id,
            "created_at": "2026-08-14T00:00:00+08:00",
            "state_file": str(state),
            "source_dir": str(source),
            "source_root": str(self.source_root),
            "source_identity": [
                info.st_dev,
                info.st_ino,
                info.st_mtime_ns,
                info.st_ctime_ns,
            ],
            "destination_root": source.name,
            "import_mode": mode,
            "max_total_bytes": 16 * 1024 ** 2,
            "min_free_bytes": 0,
        }
        if include_max_file_bytes:
            spec["max_file_bytes"] = 1024 ** 2
        if archive_filename is not _MISSING:
            spec["archive_filename"] = archive_filename
        if extra:
            spec.update(extra)
        path = self.jobs / (job_id + ".import.json")
        path.write_text(json.dumps(spec, ensure_ascii=False), encoding="utf-8")
        return path, state

    def post_json(self, server, path, payload):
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

    def put_bytes(self, server, relative, payload):
        connection = http.client.HTTPConnection(
            "127.0.0.1", server.server_port, timeout=10
        )
        try:
            connection.request(
                "PUT",
                "/api/staging/upload?path=" + quote(relative),
                body=payload,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Content-Length": str(len(payload)),
                },
            )
            response = connection.getresponse()
            raw = response.read()
            result = json.loads(raw.decode("utf-8")) if raw else {}
            return response.status, result
        finally:
            connection.close()

    def run_server(self):
        server = self.monitor.RestrictedThreadingHTTPServer(
            ("127.0.0.1", 0), self.monitor.Handler
        )
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop)
        return server

    def test_preflight_recommends_only_after_100_files(self):
        exactly_100 = self.make_source(
            "Exactly100",
            {"f%03d.bin" % index: b"x" for index in range(100)},
        )
        over_100 = self.make_source(
            "Over100",
            {"f%03d.bin" % index: b"x" for index in range(101)},
        )
        server = self.run_server()

        status, result = self.post_json(
            server,
            "/api/staging/import-path-preflight",
            {"path": str(exactly_100)},
        )
        self.assertEqual(status, 200, result)
        preflight = result["preflight"]
        self.assertEqual(preflight["file_count"], 100)
        self.assertFalse(preflight["file_count_is_lower_bound"])
        self.assertFalse(preflight["compression_recommended"])
        self.assertEqual(preflight["recommendation_threshold"], 100)

        status, result = self.post_json(
            server,
            "/api/staging/import-path-preflight",
            {"path": str(over_100)},
        )
        self.assertEqual(status, 200, result)
        preflight = result["preflight"]
        self.assertEqual(preflight["file_count"], 101)
        self.assertTrue(preflight["file_count_is_lower_bound"])
        self.assertTrue(preflight["compression_recommended"])
        self.assertEqual(preflight["recommendation_threshold"], 100)

    def test_scan_source_tree_accepts_more_than_the_removed_5000_limit(self):
        source = self.source_root / "OverOldLimit"
        source.mkdir()
        for index in range(5001):
            (source / ("f%04d" % index)).touch()

        files, total_bytes, skipped_hidden, directories = self.worker.scan_source_tree(
            source, source.name, 1
        )

        self.assertEqual(len(files), 5001)
        self.assertEqual(total_bytes, 0)
        self.assertEqual(skipped_hidden, 0)
        self.assertEqual(len(directories), 1)

    def test_worker_ignores_stale_max_files_in_old_spec(self):
        source = self.make_source("OldSpec", {"a.bin": b"a", "b.bin": b"b"})
        spec, state = self.write_spec(
            "old-spec-limit",
            source,
            extra={"max_files": 1},
        )

        self.assertEqual(self.worker.main(str(spec)), 0)
        self.assertEqual((self.staging / "OldSpec" / "a.bin").read_bytes(), b"a")
        self.assertEqual((self.staging / "OldSpec" / "b.bin").read_bytes(), b"b")
        self.assertEqual(json.loads(state.read_text(encoding="utf-8"))["status"], "passed")

    def test_copy_mode_never_applies_zip_filename_rules(self):
        source = self.make_source("CopyOnly", {"payload.bin": b"copy"})
        with (
            mock.patch.object(self.monitor, "_ensure_no_conflicting_tape_job"),
            mock.patch.object(self.monitor, "register_job_active", return_value=False),
            mock.patch.object(
                self.monitor,
                "normalize_import_archive_filename",
                side_effect=AssertionError("copy must not normalize a ZIP name"),
            ),
            mock.patch.object(
                self.monitor,
                "run",
                return_value={"ok": True, "output": "started"},
            ),
        ):
            job = self.monitor.start_import_job(str(source), "copy")

        spec = self.jobs / (job["job_id"] + ".import.json")
        payload = json.loads(spec.read_text(encoding="utf-8"))
        self.assertNotIn("archive_filename", payload)
        with mock.patch.object(
            self.worker,
            "normalize_zip_filename",
            side_effect=AssertionError("copy worker must not normalize a ZIP name"),
        ):
            self.assertEqual(self.worker.main(str(spec)), 0)
        self.assertEqual(
            (self.staging / source.name / "payload.bin").read_bytes(),
            b"copy",
        )

    def test_custom_chinese_zip_name_is_used_end_to_end(self):
        source = self.make_source(
            "电影名 (2026)",
            {"正片.bin": b"movie", "字幕/中文.srt": b"subtitle"},
        )
        spec, state = self.write_spec(
            "zip-custom-name",
            source,
            mode="zip",
            archive_filename="暑期归档.zip",
            extra={"max_files": 1},
        )

        self.assertEqual(self.worker.main(str(spec)), 0)
        archive = self.staging / source.name / "暑期归档.zip"
        sidecar = archive.with_name(".暑期归档.zip.meta.json")
        self.assertTrue(archive.is_file())
        metadata = json.loads(sidecar.read_text(encoding="utf-8"))
        self.assertEqual(metadata["name"], "暑期归档.zip")
        self.assertEqual(
            metadata["staging_relative_path"],
            "%s/暑期归档.zip" % source.name,
        )
        self.assertEqual(metadata["archive_entry_count"], 2)
        self.assertEqual(
            metadata["sha256"], hashlib.sha256(archive.read_bytes()).hexdigest()
        )
        with zipfile.ZipFile(str(archive), "r") as compressed:
            self.assertEqual(
                set(compressed.namelist()),
                {
                    "%s/正片.bin" % source.name,
                    "%s/字幕/中文.srt" % source.name,
                },
            )
            self.assertEqual(
                compressed.read("%s/正片.bin" % source.name), b"movie"
            )
        final_state = json.loads(state.read_text(encoding="utf-8"))
        self.assertEqual(final_state["status"], "passed")
        self.assertEqual(final_state["archive_filename"], "暑期归档.zip")
        self.assertEqual(final_state["source_files"], 2)

    def test_zip_default_name_is_source_directory_name(self):
        source = self.make_source("默认目录", {"内容.txt": b"payload"})
        spec, state = self.write_spec("zip-default-name", source, mode="zip")

        self.assertEqual(self.worker.main(str(spec)), 0)
        archive = self.staging / source.name / "默认目录.zip"
        self.assertTrue(archive.is_file())
        final_state = json.loads(state.read_text(encoding="utf-8"))
        self.assertEqual(final_state["archive_filename"], "默认目录.zip")

    def test_zip_name_normalizers_reject_unsafe_names(self):
        invalid_names = (
            "../escape",
            "folder/name",
            "folder\\name",
            ".hidden",
            "trailing.",
            "line\nbreak",
            "a" * 237,
        )
        for value in invalid_names:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    self.monitor.normalize_import_archive_filename(value, "default.zip")
                with self.assertRaises(ValueError):
                    self.worker.normalize_zip_filename(value, "default.zip")

        for value in (None, "", "   "):
            with self.subTest(default=value):
                self.assertEqual(
                    self.monitor.normalize_import_archive_filename(value, "默认.zip"),
                    "默认.zip",
                )
                self.assertEqual(
                    self.worker.normalize_zip_filename(value, "默认.zip"),
                    "默认.zip",
                )
        self.assertEqual(
            self.monitor.normalize_import_archive_filename("合集.ZIP", "unused.zip"),
            "合集.zip",
        )
        self.assertEqual(
            self.worker.normalize_zip_filename("合集.ZIP", "unused.zip"),
            "合集.zip",
        )
        self.assertEqual(
            self.monitor.normalize_import_archive_filename("  合集  ", "unused.zip"),
            "合集.zip",
        )
        self.assertEqual(
            self.worker.normalize_zip_filename("  合集  ", "unused.zip"),
            "合集.zip",
        )

    def test_default_single_file_limit_is_800_gib_in_monitor_and_worker(self):
        self.assertEqual(self.monitor.STAGING_MAX_FILE_BYTES, 800 * GIB)
        source = self.make_source("DefaultLimit", {"small.bin": b"x"})
        spec, state = self.write_spec(
            "worker-default-limit",
            source,
            include_max_file_bytes=False,
        )
        observed = {}

        def stop_after_limit_capture(_source, _destination_root, max_file_bytes):
            observed["max_file_bytes"] = max_file_bytes
            raise RuntimeError("intentional stop after capturing limit")

        with mock.patch.object(
            self.worker, "scan_source_tree", side_effect=stop_after_limit_capture
        ):
            self.assertEqual(self.worker.main(str(spec)), 1)
        self.assertEqual(observed["max_file_bytes"], 800 * GIB)
        self.assertEqual(json.loads(state.read_text(encoding="utf-8"))["status"], "failed")

    def test_http_upload_accepts_exact_limit_and_rejects_one_byte_over(self):
        self.monitor.STAGING_MAX_FILE_BYTES = 3
        self.monitor.STAGING_MAX_TOTAL_BYTES = 1024
        self.monitor.STAGING_MIN_FREE_BYTES = 0
        server = self.run_server()

        with mock.patch.object(
            self.monitor, "_ensure_no_conflicting_tape_job", return_value=None
        ):
            status, result = self.put_bytes(server, "exact.bin", b"abc")
            self.assertEqual(status, 201, result)
            self.assertEqual((self.staging / "exact.bin").read_bytes(), b"abc")

            status, result = self.put_bytes(server, "over.bin", b"abcd")
            self.assertEqual(status, 413, result)
            self.assertFalse((self.staging / "over.bin").exists())


if __name__ == "__main__":
    unittest.main()
