from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import hashlib
import http.client
import importlib
import errno
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock
from urllib.parse import quote, urlparse

ROOT = APP_DIR
sys.path.insert(0, str(ROOT))


class StagingPathTests(unittest.TestCase):
    def test_nested_relative_paths_are_normalized_and_unsafe_paths_rejected(self):
        from staging_paths import safe_staging_path

        self.assertEqual(safe_staging_path("电影/子目录/正片.mkv"), "电影/子目录/正片.mkv")
        self.assertEqual(safe_staging_path("电影\\字幕\\中文.srt"), "电影/字幕/中文.srt")
        for value in ("", "/etc/passwd", "../逃逸", "电影/../逃逸", "电影/.隐藏/file", "电影//file"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                safe_staging_path(value)

    def test_nested_sidecar_is_adjacent_to_payload(self):
        from staging_paths import staging_payload_path, staging_sidecar_path

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(staging_payload_path(root, "电影/正片.mkv"), root.resolve() / "电影" / "正片.mkv")
            self.assertEqual(staging_sidecar_path(root, "电影/正片.mkv"), root.resolve() / "电影" / ".正片.mkv.meta.json")

    def test_long_utf8_payload_uses_bounded_deterministic_sidecar(self):
        from staging_paths import staging_sidecar_name, staging_sidecar_path

        relative = "电影/" + ("x" * 215) + ".mkv"
        first = staging_sidecar_path(Path("/tmp"), relative)
        second = staging_sidecar_path(Path("/tmp"), relative)
        self.assertEqual(first, second)
        self.assertEqual(first.name, staging_sidecar_name(relative))
        self.assertTrue(first.name.endswith(".meta.json"))
        self.assertLessEqual(len(first.name.encode("utf-8")), 200)
        self.assertNotIn(relative.rsplit("/", 1)[-1], first.name)

    def test_fnos_import_path_is_limited_to_real_non_symlink_subdirectories(self):
        from staging_paths import validate_import_directory

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            allowed = base / "vol3" / "1000"
            source = allowed / "Video" / "电影"
            excluded = allowed / "APP"
            source.mkdir(parents=True)
            excluded.mkdir()
            resolved, matched = validate_import_directory(str(source), (allowed,), (excluded,))
            self.assertEqual(resolved, source.resolve())
            self.assertEqual(matched, allowed.resolve())
            for value in (str(allowed), str(excluded), str(base / "outside")):
                with self.subTest(value=value), self.assertRaises((ValueError, FileNotFoundError)):
                    validate_import_directory(value, (allowed,), (excluded,))
            alias = allowed / "alias"
            alias.symlink_to(source, target_is_directory=True)
            with self.assertRaises(ValueError):
                validate_import_directory(str(alias), (allowed,), (excluded,))

            ancestor = allowed / "Shared"
            nested_excluded = ancestor / "APP"
            nested_excluded.mkdir(parents=True)
            with self.assertRaises(ValueError):
                validate_import_directory(str(ancestor), (allowed,), (nested_excluded,))

    def test_secure_open_rejects_symlink_components(self):
        from staging_paths import open_regular_file_no_follow

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            real = root / "real"
            real.mkdir()
            (real / "file.bin").write_bytes(b"ok")
            with open_regular_file_no_follow(root, "real/file.bin") as opened:
                stream, _info = opened
                self.assertEqual(stream.read(), b"ok")
            (root / "alias").symlink_to(real, target_is_directory=True)
            with self.assertRaises(OSError):
                with open_regular_file_no_follow(root, "alias/file.bin"):
                    pass


class CatalogTests(unittest.TestCase):
    def test_catalog_preserves_staging_relative_path(self):
        import tape_catalog

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            payload = {
                "name": "正片.mkv",
                "staging_relative_path": "电影/正片.mkv",
                "size": 3,
                "sha256": hashlib.sha256(b"abc").hexdigest(),
                "state": "staged",
            }
            record = json.loads(tape_catalog.record_staging(payload, root).read_text(encoding="utf-8"))
            self.assertEqual(record["name"], "正片.mkv")
            self.assertEqual(record["staging_relative_path"], "电影/正片.mkv")

    def test_catalog_keys_do_not_collapse_paths_or_create_file_directory_collisions(self):
        import tape_catalog

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            digest = hashlib.sha256(b"same").hexdigest()
            first = tape_catalog.record_staging({
                "name": "x.bin", "staging_relative_path": "d1/x.bin",
                "size": 4, "sha256": digest, "state": "staged",
            }, root)
            second = tape_catalog.record_staging({
                "name": "x.bin", "staging_relative_path": "d2/x.bin",
                "size": 4, "sha256": digest, "state": "staged",
            }, root)
            self.assertNotEqual(first, second)
            self.assertTrue(first.is_file() and second.is_file())

            media = {"media_serial": "TAPE001"}
            record_a = tape_catalog.record_media_file(media, {
                "tape_path": "Archive/a", "size": 1, "sha256": digest,
                "catalog_state": "present",
            }, root)
            record_b = tape_catalog.record_media_file(media, {
                "tape_path": "Archive/a.sha256.json/b", "size": 1, "sha256": digest,
                "catalog_state": "present",
            }, root)
            self.assertNotEqual(record_a, record_b)
            self.assertEqual(len(tape_catalog.catalog_snapshot("TAPE001", root)["files"]), 2)


class MonitorDirectoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.app = self.root / "app"
        self.staging = self.app / "staging"
        self.jobs = self.app / "jobs"
        self.checksums = self.app / "checksums"
        self.staging.mkdir(parents=True)
        self.jobs.mkdir()
        self.checksums.mkdir()

        env = {
            "TAPE_MONITOR_APP_DIR": str(self.app),
            "TAPE_MONITOR_STAGING_DIR": str(self.staging),
            "TAPE_MONITOR_JOBS_DIR": str(self.jobs),
            "TAPE_MONITOR_CHECKSUM_DIR": str(self.checksums),
            "TAPE_MONITOR_IMPORT_STATE": str(self.jobs / "staging-import.json"),
            "TAPE_MONITOR_IMPORT_ROOTS": str(self.root / "source-root"),
            "TAPE_MONITOR_IMPORT_WORKER": str(ROOT / "tape_folder_import_worker.py"),
            "TAPE_MONITOR_OPERATION_LOCK": str(self.root / "operation.lock"),
            "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(self.root / "staging-operation.lock"),
            "TAPE_MONITOR_START_LOCK": str(self.root / "start.lock"),
            "TAPE_MONITOR_PORT": "0",
        }
        self.env_patch = mock.patch.dict(os.environ, env)
        self.env_patch.start()
        import tape_catalog
        import tape_monitor
        importlib.reload(tape_catalog)
        self.monitor = importlib.reload(tape_monitor)
        self.monitor.ltfs_is_mounted = lambda: False

    def tearDown(self):
        self.env_patch.stop()
        self.temp.cleanup()

    def test_recursive_staging_snapshot_lists_nested_file(self):
        from staging_paths import staging_sidecar_path

        payload = self.staging / "电影" / "正片.mkv"
        payload.parent.mkdir()
        payload.write_bytes(b"abc")
        metadata = {
            "name": "正片.mkv",
            "staging_relative_path": "电影/正片.mkv",
            "size": 3,
            "sha256": hashlib.sha256(b"abc").hexdigest(),
            "uploaded_at": "2026-08-04T00:00:00+08:00",
            "state": "staged",
        }
        staging_sidecar_path(self.staging, "电影/正片.mkv").write_text(json.dumps(metadata), encoding="utf-8")
        snapshot = self.monitor.staging_snapshot()
        self.assertEqual([item["name"] for item in snapshot["files"]], ["电影/正片.mkv"])
        self.assertEqual(snapshot["files"][0]["target_tape_path"], "Archive/电影/正片.mkv")
        self.assertEqual(snapshot["used_bytes"], 3)

    def test_large_manual_file_at_800_gib_can_start_sha_registration(self):
        payload = self.staging / "电影目录" / "大文件.mkv"
        payload.parent.mkdir()
        with payload.open("wb") as handle:
            handle.truncate(800 * 1024**3)

        snapshot = self.monitor.staging_snapshot()
        item = snapshot["files"][0]

        self.assertEqual(item["state"], "unregistered")
        self.assertTrue(item["registerable"])
        self.assertIn("计算 SHA-256", item["state_label"])

    def test_manual_file_above_registration_limit_explains_why_action_is_blocked(self):
        payload = self.staging / "超限目录" / "过大文件.mkv"
        payload.parent.mkdir()
        with payload.open("wb") as handle:
            handle.truncate(801 * 1024**3)

        snapshot = self.monitor.staging_snapshot()
        item = snapshot["files"][0]

        self.assertFalse(item["registerable"])
        self.assertIn("超过单文件", item["state_label"])
        self.assertIn("800 GiB", item["register_blocked_reason"])

    def test_registered_manual_file_becomes_selectable_for_current_tape(self):
        from staging_paths import staging_sidecar_path

        relative = "手工目录/影片.mkv"
        payload = self.staging / relative
        payload.parent.mkdir()
        payload.write_bytes(b"movie")
        file_stat = payload.lstat()
        staging_sidecar_path(self.staging, relative).write_text(json.dumps({
            "filename": payload.name,
            "staging_relative_path": relative,
            "size": file_stat.st_size,
            "mtime_ns": file_stat.st_mtime_ns,
            "dev": file_stat.st_dev,
            "ino": file_stat.st_ino,
            "sha256": hashlib.sha256(b"movie").hexdigest(),
            "uploaded_at": "2026-08-04T00:00:00+08:00",
            "state": "staged",
        }), encoding="utf-8")

        with mock.patch.object(self.monitor, "ltfs_is_mounted", return_value=True), \
             mock.patch.object(self.monitor, "mounted_media_identity", return_value={"media_serial": "TAPE1", "present": True, "mount_session_id": "a" * 64}), \
             mock.patch.object(self.monitor.tape_catalog, "get_current_media", return_value={"media_serial": "TAPE1", "present": True}), \
             mock.patch.object(self.monitor, "mounted_tape_record_status", return_value={"available": False, "reason": "当前磁带文件系统中不存在"}):
            snapshot = self.monitor.staging_snapshot()

        item = snapshot["files"][0]
        self.assertTrue(item["registered"])
        self.assertTrue(item["eligible_for_current_media"])
        self.assertTrue(item["selected_by_default"])
        self.assertEqual(snapshot["eligible_files"], [relative])

    def test_http_put_accepts_nested_path_and_rejects_traversal(self):
        server = self.monitor.RestrictedThreadingHTTPServer(("127.0.0.1", 0), self.monitor.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            relative = "电影/正片.mkv"
            connection.request(
                "PUT",
                "/api/staging/upload?path=" + quote(relative),
                body=b"abc",
                headers={"Content-Type": "application/octet-stream", "Content-Length": "3"},
            )
            response = connection.getresponse()
            body = json.loads(response.read())
            self.assertEqual(response.status, 201, body)
            self.assertTrue((self.staging / "电影" / "正片.mkv").is_file())

            connection.request(
                "PUT",
                "/api/staging/upload?path=" + quote("../逃逸"),
                body=b"x",
                headers={"Content-Type": "application/octet-stream", "Content-Length": "1"},
            )
            response = connection.getresponse()
            response.read()
            self.assertEqual(response.status, 400)
            connection.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_public_catalog_page_requires_valid_share_token(self):
        import tape_catalog
        import tape_label

        self.monitor.DIRECTORY_HTML_PATH.write_text(
            "<!doctype html><script>window.catalog=__CATALOG_DATA_JSON__;</script>",
            encoding="utf-8",
        )
        media = {"media_serial": "TAPEWEB1", "tape_serial": "WEB1", "volume_name": "在线目录"}
        tape_catalog.set_current_media({**media, "present": False}, self.checksums)
        tape_catalog.record_media_file(media, {
            "tape_path": "Archive/Movie/movie.mkv",
            "size": 10,
            "sha256": hashlib.sha256(b"movie").hexdigest(),
            "catalog_state": "present",
            "present_on_last_sync": True,
            "last_sync_at": "2026-08-04T12:00:00+08:00",
        }, self.checksums)
        snapshot = tape_label.catalog_label_snapshot("TAPEWEB1", self.checksums)
        public_path = urlparse(snapshot["catalog_url"]).path

        server = self.monitor.RestrictedThreadingHTTPServer(("127.0.0.1", 0), self.monitor.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            connection.request("GET", public_path)
            response = connection.getresponse()
            body = response.read().decode("utf-8")
            self.assertEqual(response.status, 200, body)
            self.assertNotIn("__CATALOG_DATA_JSON__", body)
            self.assertIn("Archive/Movie/movie.mkv", body)
            self.assertIn(
                '"file_entries":[{"path":"Archive/Movie/movie.mkv","size":10}]',
                body,
            )

            invalid_path = public_path.rsplit("/", 1)[0] + "/" + "x" * 32
            connection.request("GET", invalid_path)
            response = connection.getresponse()
            response.read()
            self.assertEqual(response.status, 404)
            connection.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_concurrent_uploads_respect_total_staging_quota(self):
        self.monitor.STAGING_MAX_TOTAL_BYTES = 5
        self.monitor.STAGING_MIN_FREE_BYTES = 0
        server = self.monitor.RestrictedThreadingHTTPServer(("127.0.0.1", 0), self.monitor.Handler)
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        barrier = threading.Barrier(2)
        statuses: list[int] = []

        def upload(name: str) -> None:
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            barrier.wait()
            connection.request(
                "PUT", "/api/staging/upload?path=" + quote(name), body=b"1234",
                headers={"Content-Type": "application/octet-stream", "Content-Length": "4"},
            )
            response = connection.getresponse()
            response.read()
            statuses.append(response.status)
            connection.close()

        workers = [threading.Thread(target=upload, args=(name,)) for name in ("a.bin", "b.bin")]
        try:
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join(timeout=10)
            self.assertEqual(sorted(statuses), [201, 409])
            payloads = [path for path in self.staging.iterdir() if not path.name.startswith(".")]
            self.assertEqual(sum(path.stat().st_size for path in payloads), 4)
        finally:
            server.shutdown()
            server.server_close()
            server_thread.join(timeout=5)

    def test_http_fnos_import_endpoint_runs_worker_and_preserves_tree(self):
        source_root = self.root / "source-root"
        source = source_root / "Movie"
        (source / "Subs").mkdir(parents=True)
        (source / "movie.mkv").write_bytes(b"movie")
        (source / "Subs" / "zh.srt").write_bytes(b"subtitle")
        server = self.monitor.RestrictedThreadingHTTPServer(("127.0.0.1", 0), self.monitor.Handler)
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        original_run = self.monitor.run
        worker_processes: list[subprocess.Popen] = []

        def run_without_systemd(command, **_kwargs):
            python_index = command.index("/usr/bin/python3")
            worker_processes.append(
                subprocess.Popen([sys.executable, *command[python_index + 1:]], cwd=ROOT, env=os.environ.copy())
            )
            return {"ok": True, "output": "test-import-unit", "code": 0}

        self.monitor.run = run_without_systemd
        try:
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
            body = json.dumps({"confirm": True, "path": str(source)}).encode()
            connection.request(
                "POST", "/api/staging/import-path", body=body,
                headers={"Content-Type": "application/json", "Content-Length": str(len(body))},
            )
            response = connection.getresponse()
            result = json.loads(response.read())
            self.assertEqual(response.status, 202, result)
            connection.close()
            import time
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                state = self.monitor.import_job_snapshot()
                if state.get("status") in {"passed", "failed"}:
                    break
                time.sleep(0.05)
            self.assertEqual(state.get("status"), "passed", state)
            for process in worker_processes:
                self.assertEqual(process.wait(timeout=5), 0)
            self.assertEqual((self.staging / "Movie" / "movie.mkv").read_bytes(), b"movie")
            self.assertEqual((self.staging / "Movie" / "Subs" / "zh.srt").read_bytes(), b"subtitle")
        finally:
            for process in worker_processes:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
            self.monitor.run = original_run
            server.shutdown()
            server.server_close()
            server_thread.join(timeout=5)


class FnOSImportWorkerTests(unittest.TestCase):
    def test_import_worker_copies_nested_tree_and_records_hashes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app = root / "app"
            staging = app / "staging"
            jobs = app / "jobs"
            checksums = app / "checksums"
            source_root = root / "source"
            source = source_root / "电影名 (2026)"
            (source / "字幕").mkdir(parents=True)
            (source / "正片.mkv").write_bytes(b"movie")
            (source / "字幕" / "中文.srt").write_bytes(b"subtitle")
            staging.mkdir(parents=True)
            jobs.mkdir()
            checksums.mkdir()
            state = jobs / "staging-import.json"
            spec = jobs / "import-test.import.json"
            source_info = source.stat()
            spec.write_text(json.dumps({
                "job_id": "import-test",
                "created_at": "2026-08-04T00:00:00+08:00",
                "source_dir": str(source),
                "source_root": str(source_root),
                "source_identity": [
                    source_info.st_dev, source_info.st_ino,
                    source_info.st_mtime_ns, source_info.st_ctime_ns,
                ],
                "destination_root": source.name,
                "state_file": str(state),
                "max_file_bytes": 1024,
                "max_total_bytes": 4096,
                "min_free_bytes": 0,
                "max_files": 1,
            }), encoding="utf-8")
            env = {
                **os.environ,
                "TAPE_MONITOR_APP_DIR": str(app),
                "TAPE_MONITOR_STAGING_DIR": str(staging),
                "TAPE_MONITOR_JOBS_DIR": str(jobs),
                "TAPE_MONITOR_CHECKSUM_DIR": str(checksums),
                "TAPE_MONITOR_IMPORT_STATE": str(state),
                "TAPE_MONITOR_OPERATION_LOCK": str(root / "operation.lock"),
                "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(root / "staging.lock"),
            }
            completed = subprocess.run(
                [sys.executable, str(ROOT / "tape_folder_import_worker.py"), str(spec)],
                cwd=ROOT,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=20,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, completed.stdout)
            self.assertEqual((staging / source.name / "正片.mkv").read_bytes(), b"movie")
            self.assertEqual((staging / source.name / "字幕" / "中文.srt").read_bytes(), b"subtitle")
            metadata = json.loads((staging / source.name / ".正片.mkv.meta.json").read_text(encoding="utf-8"))
            self.assertEqual(metadata["staging_relative_path"], f"{source.name}/正片.mkv")
            self.assertEqual(metadata["sha256"], hashlib.sha256(b"movie").hexdigest())
            self.assertEqual(json.loads(state.read_text(encoding="utf-8"))["status"], "passed")

    def test_import_worker_failure_never_exposes_partial_destination_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app, source_root = root / "app", root / "source"
            staging, jobs, checksums = app / "staging", app / "jobs", app / "checksums"
            source = source_root / "Batch"
            source.mkdir(parents=True)
            (source / "a.bin").write_bytes(b"a")
            (source / "b.bin").write_bytes(b"b")
            staging.mkdir(parents=True)
            jobs.mkdir()
            checksums.mkdir()
            state = jobs / "staging-import.json"
            spec = jobs / "rollback.import.json"
            info = source.stat()
            spec.write_text(json.dumps({
                "job_id": "rollback-test",
                "source_dir": str(source), "source_root": str(source_root),
                "source_identity": [
                    info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns,
                ],
                "destination_root": source.name, "state_file": str(state),
                "max_file_bytes": 1024, "max_total_bytes": 4096,
                "min_free_bytes": 0, "max_files": 100,
            }), encoding="utf-8")
            env = {
                "TAPE_MONITOR_APP_DIR": str(app),
                "TAPE_MONITOR_STAGING_DIR": str(staging),
                "TAPE_MONITOR_JOBS_DIR": str(jobs),
                "TAPE_MONITOR_CHECKSUM_DIR": str(checksums),
                "TAPE_MONITOR_IMPORT_STATE": str(state),
                "TAPE_MONITOR_OPERATION_LOCK": str(root / "operation.lock"),
                "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(root / "staging.lock"),
            }
            with mock.patch.dict(os.environ, env):
                import tape_folder_import_worker
                worker = importlib.reload(tape_folder_import_worker)
                original = worker.copy_and_hash
                calls = 0

                def fail_second(*args, **kwargs):
                    nonlocal calls
                    calls += 1
                    if calls == 2:
                        raise RuntimeError("synthetic second-file failure")
                    return original(*args, **kwargs)

                with mock.patch.object(worker, "copy_and_hash", side_effect=fail_second):
                    self.assertEqual(worker.main(str(spec)), 1)
            self.assertFalse((staging / source.name).exists())
            self.assertEqual(list(staging.glob(".import-*")), [])
            self.assertEqual(json.loads(state.read_text(encoding="utf-8"))["status"], "failed")


class NestedWorkerTests(unittest.TestCase):
    def test_register_worker_hashes_nested_manual_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app, staging, jobs, checksums = root / "app", root / "app/staging", root / "app/jobs", root / "app/checksums"
            source = staging / "Movie" / "Subs" / "zh.srt"
            source.parent.mkdir(parents=True)
            source.write_bytes(b"subtitle")
            jobs.mkdir()
            checksums.mkdir()
            state = jobs / "register.json"
            spec = jobs / "register-test.register.json"
            info = source.lstat()
            spec.write_text(json.dumps({
                "job_id": "register-test", "name": "Movie/Subs/zh.srt", "source": "manual",
                "expected_size": info.st_size, "expected_mtime_ns": info.st_mtime_ns,
                "expected_dev": info.st_dev, "expected_ino": info.st_ino,
                "state_file": str(state),
            }), encoding="utf-8")
            env = {
                "TAPE_MONITOR_APP_DIR": str(app), "TAPE_MONITOR_STAGING_DIR": str(staging),
                "TAPE_MONITOR_JOBS_DIR": str(jobs), "TAPE_MONITOR_CHECKSUM_DIR": str(checksums),
                "TAPE_MONITOR_REGISTER_STATE": str(state),
                "TAPE_MONITOR_REGISTER_LOCK": str(root / "register.lock"),
                "TAPE_MONITOR_OPERATION_LOCK": str(root / "operation.lock"),
                "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(root / "staging.lock"),
            }
            with mock.patch.dict(os.environ, env):
                import tape_stage_register_worker
                worker = importlib.reload(tape_stage_register_worker)
                self.assertEqual(worker.main(str(spec)), 0)
            sidecar = staging / "Movie" / "Subs" / ".zh.srt.meta.json"
            metadata = json.loads(sidecar.read_text(encoding="utf-8"))
            self.assertEqual(metadata["staging_relative_path"], "Movie/Subs/zh.srt")
            self.assertEqual(metadata["sha256"], hashlib.sha256(b"subtitle").hexdigest())
            self.assertEqual(json.loads(state.read_text(encoding="utf-8"))["status"], "passed")

    def test_archive_worker_writes_nested_target_from_frozen_identity_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app, staging, jobs, checksums, mount = (
                root / "app", root / "app/staging", root / "app/jobs", root / "app/checksums", root / "mount"
            )
            source = staging / "Movie" / "Subs" / "zh.srt"
            source.parent.mkdir(parents=True)
            source.write_bytes(b"subtitle")
            jobs.mkdir()
            checksums.mkdir()
            mount.mkdir()
            (mount / "Archive").mkdir()
            app.chmod(0o750)
            staging.chmod(0o770)
            (staging / "Movie").chmod(0o770)
            source.parent.chmod(0o770)
            info = source.lstat()
            digest = hashlib.sha256(b"subtitle").hexdigest()
            metadata = {
                "name": "zh.srt", "staging_relative_path": "Movie/Subs/zh.srt",
                "size": info.st_size, "sha256": digest,
                "stat_dev": info.st_dev, "stat_ino": info.st_ino, "stat_mtime_ns": info.st_mtime_ns,
                "state": "staged",
            }
            (source.parent / ".zh.srt.meta.json").write_text(json.dumps(metadata), encoding="utf-8")
            state = jobs / "20260919T120000-abcdef01.state.json"
            spec = jobs / "20260919T120000-abcdef01.archive.json"
            spec.write_text(json.dumps({
                "job_id": "20260919T120000-abcdef01", "media": {
                    "media_serial": "TAPE001", "mount_session_id": "a" * 64,
                    "present": True,
                },
                "files": ["Movie/Subs/zh.srt"],
                "file_specs": [{"path": "Movie/Subs/zh.srt", "size": info.st_size, "sha256": digest,
                                "stat_dev": info.st_dev, "stat_ino": info.st_ino, "stat_mtime_ns": info.st_mtime_ns}],
                "state_file": str(state), "verification_mode": "quick",
            }), encoding="utf-8")
            env = {
                "TAPE_MONITOR_APP_DIR": str(app), "TAPE_MONITOR_STAGING_DIR": str(staging),
                "TAPE_MONITOR_JOBS_DIR": str(jobs), "TAPE_MONITOR_CHECKSUM_DIR": str(checksums),
                "TAPE_MONITOR_MOUNT_DIR": str(mount), "TAPE_MONITOR_ARCHIVE_DIR": str(mount / "Archive"),
                "TAPE_MONITOR_ARCHIVE_STATE": str(state),
                "TAPE_MONITOR_OPERATION_LOCK": str(root / "tape.lock"),
                "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(root / "staging.lock"),
            }

            class LocalPathBindingLease:
                def __init__(self, path):
                    self.path = Path(path).resolve()
                    self.binding = self.path.parts
                    self.fd = -1

                def __enter__(self):
                    self.fd = os.open(self.path, os.O_RDONLY)
                    return self

                def __exit__(self, *_args):
                    os.close(self.fd)
                    self.fd = -1

                def fileno(self):
                    return self.fd

                def require_live(self):
                    return None

            with mock.patch.dict(os.environ, env):
                import tape_catalog
                catalog = importlib.reload(tape_catalog)
                catalog.set_current_media({"media_serial": "TAPE001", "present": True}, checksums)
                sys.modules.pop("tape_archive_worker", None)
                import archive_root
                import proof_namespace_runtime
                import tape_verify_worker
                with (
                    mock.patch.object(tape_verify_worker, "JOBS_DIR", jobs),
                    mock.patch.object(sys, "argv", [str(ROOT / "tape_archive_worker.py"), str(spec)]),
                    mock.patch.object(Path, "is_mount", lambda self: self == mount),
                    mock.patch.object(os.path, "ismount", lambda path: Path(path) == mount),
                    mock.patch.object(archive_root, "_linux_mount_id", return_value=123),
                    mock.patch.object(os, "sync"),
                    mock.patch.object(
                        proof_namespace_runtime,
                        "PathBindingLease",
                        LocalPathBindingLease,
                    ),
                ):
                    import tape_archive_worker  # noqa: F401
            target = mount / "Archive" / "Movie" / "Subs" / "zh.srt"
            self.assertEqual(target.read_bytes(), b"subtitle")
            self.assertFalse((mount / "Archive" / "zh.srt").exists())
            published = json.loads(state.read_text(encoding="utf-8"))
            self.assertEqual(published["status"], "passed")
            self.assertEqual(published["processed_bytes"], len(b"subtitle"))
            self.assertEqual(published["total_bytes"], len(b"subtitle"))

    def test_full_archive_enospc_before_rename_hands_off_committed_prefix(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app, staging, jobs, checksums, mount = (
                root / "app", root / "app/staging", root / "app/jobs",
                root / "app/checksums", root / "mount",
            )
            staging.mkdir(parents=True)
            jobs.mkdir()
            checksums.mkdir()
            mount.mkdir()
            (mount / "Archive").mkdir()
            app.chmod(0o750)
            staging.chmod(0o770)
            files = (("first.bin", b"first"), ("second.bin", b"second"))
            file_specs = []
            for relative, payload in files:
                source = staging / relative
                source.write_bytes(payload)
                info = source.lstat()
                digest = hashlib.sha256(payload).hexdigest()
                file_specs.append({
                    "path": relative,
                    "size": info.st_size,
                    "sha256": digest,
                    "stat_dev": info.st_dev,
                    "stat_ino": info.st_ino,
                    "stat_mtime_ns": info.st_mtime_ns,
                })
                (staging / f".{relative}.meta.json").write_text(json.dumps({
                    "name": relative,
                    "staging_relative_path": relative,
                    "size": info.st_size,
                    "sha256": digest,
                    "stat_dev": info.st_dev,
                    "stat_ino": info.st_ino,
                    "stat_mtime_ns": info.st_mtime_ns,
                    "state": "staged",
                }), encoding="utf-8")
            job_id = "20260823T120000-1234abcd"
            state = jobs / f"{job_id}.state.json"
            spec = jobs / f"{job_id}.spec.json"
            spec.write_text(json.dumps({
                "job_id": job_id,
                "unit": f"fnos-tape-archive-{job_id.lower()}.service",
                "created_at": "2026-08-23T12:00:00+08:00",
                "media": {
                    "media_serial": "TAPE001",
                    "mount_session_id": "a" * 64,
                    "present": True,
                },
                "files": [item[0] for item in files],
                "file_specs": file_specs,
                "verification_mode": "full",
            }), encoding="utf-8")
            env = {
                "TAPE_MONITOR_APP_DIR": str(app),
                "TAPE_MONITOR_STAGING_DIR": str(staging),
                "TAPE_MONITOR_JOBS_DIR": str(jobs),
                "TAPE_MONITOR_CHECKSUM_DIR": str(checksums),
                "TAPE_MONITOR_MOUNT_DIR": str(mount),
                "TAPE_MONITOR_OPERATION_LOCK": str(root / "tape.lock"),
                "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(root / "staging.lock"),
            }
            with mock.patch.dict(os.environ, env):
                import tape_catalog
                catalog = importlib.reload(tape_catalog)
                catalog.set_current_media(
                    {"media_serial": "TAPE001", "present": True}, checksums
                )
                original_open = Path.open
                failed_partial = (
                    mount / "Archive" / ".hermes-partials" / job_id / "second.bin"
                )

                def capacity_open(path, *args, **kwargs):
                    if path == failed_partial and args and args[0] == "xb":
                        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))
                    return original_open(path, *args, **kwargs)

                class LocalPathBindingLease:
                    def __init__(self, path):
                        self.path = Path(path).resolve()
                        self.binding = self.path.parts
                        self.fd = -1

                    def __enter__(self):
                        self.fd = os.open(self.path, os.O_RDONLY)
                        return self

                    def __exit__(self, *_args):
                        os.close(self.fd)
                        self.fd = -1

                    def fileno(self):
                        return self.fd

                    def require_live(self):
                        return None

                sys.modules.pop("tape_archive_worker", None)
                import archive_root
                import proof_namespace_runtime
                import tape_verify_worker
                with (
                    mock.patch.object(tape_verify_worker, "JOBS_DIR", jobs),
                    mock.patch.object(
                        sys, "argv", [str(ROOT / "tape_archive_worker.py"), str(spec)]
                    ),
                    mock.patch.object(Path, "is_mount", lambda self: self == mount),
                    mock.patch.object(os.path, "ismount", lambda path: Path(path) == mount),
                    mock.patch.object(archive_root, "_linux_mount_id", return_value=123),
                    mock.patch.object(Path, "open", capacity_open),
                    mock.patch.object(os, "sync"),
                    mock.patch.object(
                        proof_namespace_runtime,
                        "PathBindingLease",
                        LocalPathBindingLease,
                    ),
                ):
                    import tape_archive_worker  # noqa: F401
            published = json.loads(state.read_text(encoding="utf-8"))
            self.assertEqual(published["status"], "running")
            self.assertEqual(
                published["phase"], "capacity-exhausted-pending-auto-verify"
            )
            self.assertTrue(published["capacity_exhausted"])
            self.assertFalse(published["requires_manual_review"])
            self.assertEqual(published["verify_target_files"], 1)
            self.assertEqual(published["unwritten_files"], 1)
            self.assertEqual(published["capacity_failed_file"], "second.bin")
            self.assertTrue((mount / "Archive" / "first.bin").is_file())
            self.assertFalse((mount / "Archive" / "second.bin").exists())
            self.assertFalse(
                (mount / "Archive" / ".hermes-partials" / job_id).exists()
            )


class ManualReviewResolutionTests(unittest.TestCase):
    JOB_ID = "20260823T113633-17bed3f8"

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.app = self.root / "app"
        self.staging = self.app / "staging"
        self.jobs = self.app / "jobs"
        self.checksums = self.app / "checksums"
        self.mount = self.root / "mount"
        for path in (self.staging, self.jobs, self.checksums, self.mount / "Archive"):
            path.mkdir(parents=True, exist_ok=True)
        env = {
            "TAPE_MONITOR_APP_DIR": str(self.app),
            "TAPE_MONITOR_STAGING_DIR": str(self.staging),
            "TAPE_MONITOR_JOBS_DIR": str(self.jobs),
            "TAPE_MONITOR_CHECKSUM_DIR": str(self.checksums),
            "TAPE_MONITOR_LTFS_MOUNT": str(self.mount),
            "TAPE_MONITOR_IMPORT_STATE": str(self.jobs / "staging-import.json"),
            "TAPE_MONITOR_OPERATION_LOCK": str(self.root / "operation.lock"),
            "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(self.root / "staging-operation.lock"),
            "TAPE_MONITOR_START_LOCK": str(self.root / "start.lock"),
            "TAPE_MONITOR_MAINTENANCE_FLAG": str(self.root / "maintenance"),
            "TAPE_MONITOR_PORT": "0",
        }
        self.env_patch = mock.patch.dict(os.environ, env)
        self.env_patch.start()
        import tape_catalog
        import tape_monitor
        importlib.reload(tape_catalog)
        self.catalog = tape_catalog
        self.monitor = importlib.reload(tape_monitor)
        self._build_capacity_failure_fixture()
        self.runtime_patches = (
            mock.patch.object(self.monitor, "_transient_unit_absence_proven", return_value=True),
            mock.patch.object(self.monitor, "mounted_media_identity", return_value=dict(self.media)),
            mock.patch.object(
                self.monitor.shutil,
                "disk_usage",
                return_value=mock.Mock(total=100, used=100, free=0),
            ),
        )
        for patcher in self.runtime_patches:
            patcher.start()

    def tearDown(self):
        for patcher in reversed(self.runtime_patches):
            patcher.stop()
        self.env_patch.stop()
        self.temp.cleanup()

    def _write_sidecar(self, relative: str, metadata: dict) -> bytes:
        from staging_paths import staging_sidecar_path

        path = staging_sidecar_path(self.staging, relative)
        payload = (json.dumps(metadata, ensure_ascii=False, indent=2) + "\n").encode()
        path.write_bytes(payload)
        return payload

    def _build_capacity_failure_fixture(self):
        completed_relative = "电影/已完成.mkv"
        pending_relative = "电影/写满时失败.mkv"
        files = ((completed_relative, b"movie"), (pending_relative, b"pending"))
        specs = []
        metadata_by_path = {}
        for relative, content in files:
            payload = self.staging / relative
            payload.parent.mkdir(parents=True, exist_ok=True)
            payload.write_bytes(content)
            info = payload.lstat()
            digest = hashlib.sha256(content).hexdigest()
            specs.append({
                "path": relative,
                "size": len(content),
                "sha256": digest,
                "stat_dev": info.st_dev,
                "stat_ino": info.st_ino,
                "stat_mtime_ns": info.st_mtime_ns,
            })
            metadata_by_path[relative] = {
                "name": Path(relative).name,
                "staging_relative_path": relative,
                "size": len(content),
                "sha256": digest,
                "stat_dev": info.st_dev,
                "stat_ino": info.st_ino,
                "stat_mtime_ns": info.st_mtime_ns,
                "uploaded_at": "2026-08-23T10:00:00+08:00",
                "state": "staged",
            }

        completed_target = self.mount / "Archive" / completed_relative
        completed_target.parent.mkdir(parents=True, exist_ok=True)
        completed_target.write_bytes(files[0][1])
        target_info = completed_target.lstat()
        generation_id = f"{self.JOB_ID}:1"
        completed_metadata = metadata_by_path[completed_relative]
        completed_metadata.update({
            "state": "archived",
            "tape_path": f"Archive/{completed_relative}",
            "archive_job_id": self.JOB_ID,
            "archive_generation_id": generation_id,
            "write_status": "passed",
            "readback_status": "pending",
            "proof_status": "pending",
            "quick_verified": True,
            "full_readback_verified": False,
            "verified": False,
        })
        self.completed_sidecar = self._write_sidecar(completed_relative, completed_metadata)
        self.pending_sidecar = self._write_sidecar(
            pending_relative, metadata_by_path[pending_relative]
        )

        root_info = self.mount.lstat()
        guard = {
            "schema_version": 2,
            "media_serial": "TAPE001",
            "boot_id": "11111111-2222-3333-4444-555555555555",
            "ltfs_unit": "fnos-tape-ltfs.service",
            "ltfs_invocation_id": "a" * 32,
            "ltfs_main_pid": 1234,
            "ltfs_pid_start_time_ticks": 5678,
            "mount_root_dev": root_info.st_dev,
            "mount_root_ino": root_info.st_ino,
            "mount_root_mode": root_info.st_mode,
        }
        self.media = {
            "media_serial": "TAPE001",
            "mount_session_guard": guard,
            "mount_session_id": self.monitor.staging_cleanup.stable_mount_session_id(guard),
            "mounted": True,
            "present": True,
        }
        result = {
            "record_type": "media-sha256",
            "media_serial": "TAPE001",
            "name": completed_relative,
            "tape_path": f"Archive/{completed_relative}",
            "size": specs[0]["size"],
            "sha256": specs[0]["sha256"],
            "archive_job_id": self.JOB_ID,
            "archive_generation_id": generation_id,
            "completed_at": "2026-08-23T11:00:00+08:00",
            "archived_at": "2026-08-23T11:00:00+08:00",
            "catalog_state": "present",
            "present_on_last_sync": True,
            "write_status": "passed",
            "readback_status": "pending",
            "proof_status": "pending",
            "quick_verified": True,
            "full_readback_verified": False,
            "verified": False,
            "stat_size": target_info.st_size,
            "stat_mtime_ns": target_info.st_mtime_ns,
        }
        self.catalog.record_media_file(self.media, result, self.checksums)
        self.spec = {
            "job_id": self.JOB_ID,
            "unit": f"fnos-tape-archive-{self.JOB_ID.lower()}.service",
            "created_at": "2026-08-23T10:59:00+08:00",
            "files": [item[0] for item in files],
            "file_specs": specs,
            "verification_mode": "full",
            "media": self.media,
        }
        self.state = {
            "job_id": self.JOB_ID,
            "unit": self.spec["unit"],
            "created_at": self.spec["created_at"],
            "started_at": "2026-08-23T11:00:00+08:00",
            "updated_at": "2026-08-23T11:01:00+08:00",
            "failed_at": "2026-08-23T11:01:00+08:00",
            "status": "failed",
            "phase": "recovery-manual-review",
            "failed_phase": "writing",
            "error": "[Errno 28] No space left on device",
            "requires_manual_review": True,
            "needs_recovery": True,
            "media_serial": "TAPE001",
            "requested_files": self.spec["files"],
            "verification_mode": "full",
            "total_files": 2,
            "completed_files": 1,
            "current_index": 2,
            "current_file": pending_relative,
            "current_size": specs[1]["size"],
            "current_bytes": 3,
            "write_status": "failed",
            "readback_status": "blocked",
            "proof_status": "blocked",
            "mutation_started": True,
            "mutation_committed": True,
            "mutation_target": f"Archive/{pending_relative}",
            "results": [result],
        }
        self.monitor.atomic_json_file(
            self.jobs / f"{self.JOB_ID}.spec.json", self.spec
        )
        self.monitor.atomic_json_file(
            self.jobs / f"{self.JOB_ID}.state.json", self.state
        )

    def test_preflight_and_confirmation_resolve_only_the_manual_review_barrier(self):
        preflight = self.monitor.create_manual_review_preflight(
            "archive", self.JOB_ID, "browser-session"
        )
        self.assertEqual(preflight["completed_files"], 1)
        self.assertEqual(preflight["pending_files"], 1)
        self.assertEqual(preflight["failed_file"], "电影/写满时失败.mkv")
        self.assertEqual(preflight["confirmation_phrase"], "确认复核")

        response = self.monitor.resolve_manual_review({
            "confirm": True,
            "preflight_token": preflight["preflight_token"],
            "confirmation": "确认复核",
        }, "browser-session")
        resolved = json.loads(
            (self.jobs / f"{self.JOB_ID}.state.json").read_text(encoding="utf-8")
        )

        self.assertEqual(response["job"]["status"], "failed")
        self.assertEqual(resolved["status"], "failed")
        self.assertEqual(resolved["phase"], "manual-review-resolved")
        self.assertFalse(resolved["requires_manual_review"])
        self.assertFalse(resolved["needs_recovery"])
        self.assertEqual(resolved["write_status"], "failed")
        self.assertTrue(resolved["mutation_committed"])
        self.assertFalse(resolved["mutation_started"])
        self.assertEqual(resolved["readback_status"], "pending")
        self.assertEqual(resolved["proof_status"], "pending")
        self.assertTrue((self.mount / "Archive" / "电影" / "已完成.mkv").is_file())
        self.assertTrue((self.staging / "电影" / "写满时失败.mkv").is_file())
        self.assertEqual(
            (self.staging / "电影" / ".已完成.mkv.meta.json").read_bytes(),
            self.completed_sidecar,
        )
        self.assertEqual(
            (self.staging / "电影" / ".写满时失败.mkv.meta.json").read_bytes(),
            self.pending_sidecar,
        )
        self.assertNotIn("cleanup_proof", resolved)
        self.assertTrue((self.jobs / resolved["review_audit_file"]).is_file())
        backups = list(self.jobs.glob(f"{self.JOB_ID}.manual-review-original-*.json"))
        self.assertEqual(len(backups), 1)
        self.assertEqual(json.loads(backups[0].read_text(encoding="utf-8")), self.state)

    def test_preflight_rejects_a_remaining_partial_without_changing_state(self):
        partial = self.mount / "Archive" / ".hermes-partials" / self.JOB_ID
        partial.mkdir(parents=True)
        with self.assertRaisesRegex(RuntimeError, "临时写入目录仍然存在"):
            self.monitor.create_manual_review_preflight(
                "archive", self.JOB_ID, "browser-session"
            )
        current = json.loads(
            (self.jobs / f"{self.JOB_ID}.state.json").read_text(encoding="utf-8")
        )
        self.assertTrue(current["requires_manual_review"])
        self.assertEqual(current["phase"], "recovery-manual-review")

    def _release_preflight(self):
        return self.monitor.create_manual_review_preflight(
            "archive", self.JOB_ID, "browser-session", release_only=True
        )

    def _confirm_release(self, preflight, session="browser-session"):
        return self.monitor.resolve_manual_review({
            "confirm": True, "preflight_token": preflight["preflight_token"],
            "confirmation": "确认复核",
        }, session)

    def test_io_failure_release_preserves_evidence_and_never_accesses_faulted_tape(self):
        self.state["error"] = "[Errno 5] Input/output error; LTFS became read-only"
        state_path = self.jobs / f"{self.JOB_ID}.state.json"
        self.monitor.atomic_json_file(state_path, self.state)
        partial = self.mount / "Archive" / ".hermes-partials" / self.JOB_ID / "partial.bin"
        partial.parent.mkdir(parents=True)
        partial.write_bytes(b"unfinished")
        with (
            mock.patch.object(self.monitor, "mounted_media_identity", side_effect=AssertionError("faulted FUSE")),
            mock.patch.object(self.monitor, "_archive_review_staging_authority", side_effect=AssertionError("do not bless files")),
            mock.patch.object(self.monitor, "start_eject_job") as eject,
            mock.patch.object(self.monitor, "start_verify_job") as verify,
        ):
            preflight = self._release_preflight()
            response = self._confirm_release(preflight)
        self.assertEqual(response["review"]["resolution"], "release-failed-task")
        self.assertEqual(response["review"]["media_result"], "unverified")
        resolved = json.loads(state_path.read_text())
        for field in ("error", "results", "write_status", "readback_status", "proof_status",
                      "mutation_started", "mutation_target", "mutation_committed", "completed_files"):
            self.assertEqual(resolved[field], self.state[field])
        self.assertEqual(resolved["status"], "failed")
        self.assertFalse(resolved["requires_manual_review"])
        self.assertFalse(resolved["needs_recovery"])
        self.assertFalse(resolved["pending_auto_verify"])
        self.assertFalse(self.monitor.archive_job_active())
        self.assertIsNone(self.monitor._exact_recovery_pending_media_control())
        self.assertEqual(partial.read_bytes(), b"unfinished")
        self.assertEqual((self.staging / "电影" / ".已完成.mkv.meta.json").read_bytes(), self.completed_sidecar)
        self.assertEqual((self.staging / "电影" / ".写满时失败.mkv.meta.json").read_bytes(), self.pending_sidecar)
        audit = json.loads((self.jobs / resolved["review_audit_file"]).read_text())
        self.assertEqual(json.loads((self.jobs / audit["original_state_file"]).read_text()), self.state)
        self.assertEqual(audit["evidence"]["state_sha256"], self.monitor._stable_json_sha256(self.state))
        eject.assert_not_called()
        verify.assert_not_called()

    def test_release_rechecks_worker_exit_at_confirmation(self):
        preflight = self._release_preflight()
        with mock.patch.object(self.monitor, "_transient_unit_absence_proven", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "进程尚未确认退出"):
                self._confirm_release(preflight)
        self.assertEqual(json.loads((self.jobs / f"{self.JOB_ID}.state.json").read_text()), self.state)

    def test_release_rejects_changed_state_and_cross_session_confirmation(self):
        preflight = self._release_preflight()
        with self.assertRaisesRegex(ValueError, "Web 会话不匹配"):
            self._confirm_release(preflight, "another-session")
        preflight = self._release_preflight()
        changed = {**self.state, "error": "new failure evidence"}
        self.monitor.atomic_json_file(self.jobs / f"{self.JOB_ID}.state.json", changed)
        with self.assertRaisesRegex(RuntimeError, "证据在确认前已变化"):
            self._confirm_release(preflight)

    def test_release_refuses_active_child_or_other_archive_and_busy_lock(self):
        with mock.patch.object(self.monitor, "verify_job_snapshot", return_value={"status": "running"}):
            with self.assertRaisesRegex(RuntimeError, "其他运行中"):
                self._release_preflight()
        with self.monitor.operation_lock():
            with self.assertRaises((RuntimeError, BlockingIOError)):
                self._release_preflight()
        other = {**self.state, "job_id": "20260823T113634-1234abcd", "status": "running", "requires_manual_review": False}
        self.monitor.atomic_json_file(self.jobs / f"{other['job_id']}.state.json", other)
        with mock.patch.object(self.monitor, "archive_job_snapshot", return_value=self.state):
            with self.assertRaisesRegex(RuntimeError, "其他归档任务仍在运行"):
                self._release_preflight()

    def test_release_preserves_blocker_when_audit_cannot_be_saved(self):
        preflight = self._release_preflight()
        with mock.patch.object(self.monitor, "_write_manual_review_evidence_file", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self._confirm_release(preflight)
        self.assertEqual(json.loads((self.jobs / f"{self.JOB_ID}.state.json").read_text()), self.state)

    def test_release_refuses_invalid_spec_and_running_parent(self):
        with mock.patch.object(self.monitor, "batch_job_snapshot", return_value={"status": "running"}):
            with self.assertRaisesRegex(RuntimeError, "批处理队列仍在运行"):
                self._release_preflight()
        spec_path = self.jobs / f"{self.JOB_ID}.spec.json"
        self.monitor.atomic_json_file(spec_path, {**self.spec, "unit": "unrelated.service"})
        with self.assertRaises(ValueError):
            self._release_preflight()

    def _capacity_handoff_state(self):
        state = json.loads(json.dumps(self.state))
        state.update({
            "status": "running",
            "phase": "capacity-exhausted-pending-auto-verify",
            "failed_phase": "writing",
            "capacity_exhausted": True,
            "capacity_exhausted_at": "2026-08-23T11:01:00+08:00",
            "capacity_error": "[Errno 28] No space left on device: '电影/写满时失败.mkv'",
            "capacity_failed_file": "电影/写满时失败.mkv",
            "capacity_failed_index": 2,
            "capacity_partial_bytes": 3,
            "verify_target_files": 1,
            "unwritten_files": 1,
            "unwritten_bytes": self.spec["file_specs"][1]["size"],
            "skipped_files": 1,
            "current_index": 1,
            "current_file": None,
            "current_size": 0,
            "current_bytes": 0,
            "readback_status": "pending",
            "proof_status": "pending",
            "verified": False,
            "pending_auto_verify": True,
            "mutation_started": False,
            "mutation_target": None,
            "needs_recovery": False,
            "requires_manual_review": False,
        })
        state.pop("failed_at", None)
        state.pop("error", None)
        return state

    def test_capacity_handoff_authorizes_only_the_committed_prefix(self):
        state = self._capacity_handoff_state()
        _media, paths = self.monitor._archive_auto_verify_paths(state)
        self.assertEqual(paths, ["Archive/电影/已完成.mkv"])

        unexpected = self.mount / "Archive" / "电影" / "写满时失败.mkv"
        unexpected.write_bytes(b"pending")
        with self.assertRaisesRegex(RuntimeError, "未完成的磁带目标仍然存在"):
            self.monitor._archive_auto_verify_paths(state)

    def test_capacity_handoff_becomes_manual_review_only_after_child_passes(self):
        state = self._capacity_handoff_state()
        state.update({
            "phase": "auto-verifying",
            "verify_job_id": "20260823T120000-1234abcd",
            "readback_status": "running",
        })
        self.monitor.atomic_json_file(
            self.jobs / f"{self.JOB_ID}.state.json", state
        )
        merged = [{
            **state["results"][0],
            "readback_status": "passed",
            "proof_status": "passed",
            "full_readback_verified": True,
            "verified": True,
            "readback_io_mode": "o_direct",
            "physical_media_read_verified": False,
        }]
        child = {
            "job_id": state["verify_job_id"],
            "origin_archive_job_id": self.JOB_ID,
            "status": "passed",
            "completed_at": "2026-08-23T12:30:00+08:00",
        }
        with (
            mock.patch.object(self.monitor, "archive_job_snapshot", return_value=state),
            mock.patch.object(self.monitor, "verify_job_snapshot", return_value=child),
            mock.patch.object(self.monitor, "_archive_verify_child_matches", return_value=True),
            mock.patch.object(
                self.monitor, "_archive_proof_commit_complete", return_value=merged
            ),
        ):
            final = self.monitor.reconcile_archive_verify_orchestration()
        self.assertEqual(final["status"], "failed")
        self.assertEqual(final["phase"], "capacity-exhausted-manual-review")
        self.assertTrue(final["requires_manual_review"])
        self.assertTrue(final["verified_written_files"])
        self.assertEqual(final["verified_files"], 1)
        self.assertEqual(final["unwritten_files"], 1)
        self.assertEqual(final["readback_status"], "passed")
        self.assertEqual(final["proof_status"], "passed")

    def test_verified_capacity_resolution_preserves_verification_evidence(self):
        state = self._capacity_handoff_state()
        state.update({
            "status": "failed",
            "phase": "capacity-exhausted-manual-review",
            "failed_at": "2026-08-23T12:30:00+08:00",
            "verification_completed_at": "2026-08-23T12:30:00+08:00",
            "verify_job_id": "20260823T120000-1234abcd",
            "readback_status": "passed",
            "proof_status": "passed",
            "full_readback_verified": True,
            "verified_written_files": True,
            "verified_files": 1,
            "verified_bytes": self.spec["file_specs"][0]["size"],
            "passed_files": 1,
            "failed_files": 0,
            "pending_auto_verify": False,
            "requires_manual_review": True,
        })
        evidence = {
            "kind": "archive",
            "job_id": self.JOB_ID,
            "media_serial": "TAPE001",
            "resolution": "capacity-exhausted-after-verified-prefix",
            "completed_files": 1,
            "completed_bytes": self.spec["file_specs"][0]["size"],
            "verified_files": 1,
            "verified_bytes": self.spec["file_specs"][0]["size"],
            "pending_files": 1,
            "pending_bytes": self.spec["file_specs"][1]["size"],
            "requires_full_readback": False,
            "verification_completed": True,
            "verification_result": "passed",
            "verification_completed_at": state["verification_completed_at"],
            "verify_job_id": state["verify_job_id"],
            "state_sha256": self.monitor._stable_json_sha256(state),
            "spec_sha256": self.monitor._stable_json_sha256(self.spec),
        }
        self.monitor.atomic_json_file(
            self.jobs / f"{self.JOB_ID}.state.json", state
        )
        with mock.patch.object(
            self.monitor,
            "_strict_archive_capacity_review",
            return_value=(state, self.spec, evidence),
        ):
            preflight = self.monitor.create_manual_review_preflight(
                "archive", self.JOB_ID, "browser-session"
            )
            response = self.monitor.resolve_manual_review({
                "confirm": True,
                "preflight_token": preflight["preflight_token"],
                "confirmation": "确认复核",
            }, "browser-session")
        resolved = json.loads(
            (self.jobs / f"{self.JOB_ID}.state.json").read_text(encoding="utf-8")
        )
        self.assertFalse(resolved["requires_manual_review"])
        self.assertEqual(resolved["phase"], "manual-review-resolved")
        self.assertEqual(resolved["readback_status"], "passed")
        self.assertEqual(resolved["proof_status"], "passed")
        self.assertTrue(resolved["full_readback_verified"])
        self.assertTrue(resolved["verified_written_files"])
        self.assertEqual(response["review"]["verification_result"], "passed")

    def test_verified_capacity_preflight_rechecks_durable_sha_proof(self):
        state = self._capacity_handoff_state()
        result = state["results"][0]
        record_path = self.catalog.media_record_path(
            "TAPE001", result["tape_path"], self.checksums
        )
        record = self.catalog.read_json(record_path)
        verified_at = "2026-08-23T12:30:00+08:00"
        verify_job_id = "20260823T120000-1234abcd"
        target_info = (self.mount / result["tape_path"]).lstat()
        proof = {
            "proof_version": self.monitor.staging_cleanup.PROOF_VERSION,
            "assurance": self.monitor.staging_cleanup.CLEANUP_PROOF_ASSURANCE,
            "verification_mode": "full-payload-sha256",
            "readback_io_mode": "o_direct",
            "status": "passed",
            "verified_at": verified_at,
            "authorization_issued_at": verified_at,
            "authorization_source": "live-read",
            "verification_job_id": verify_job_id,
            "media_serial": "TAPE001",
            "tape_path": result["tape_path"],
            "archive_generation_id": result["archive_generation_id"],
            "generation_fingerprint": (
                self.monitor.staging_cleanup.archive_generation_fingerprint(record)
            ),
            "expected_size": result["size"],
            "actual_size": result["size"],
            "target_mtime_ns": target_info.st_mtime_ns,
            "expected_sha256": result["sha256"],
            "readback_sha256": result["sha256"],
        }
        record.update({
            "verification_mode": "full",
            "readback_status": "passed",
            "proof_status": "passed",
            "readback_io_mode": "o_direct",
            "quick_verified": True,
            "full_readback_verified": True,
            "physical_media_read_verified": False,
            "verified": True,
            "readback_sha256": result["sha256"],
            "cleanup_proof": proof,
        })
        self.catalog.atomic_json(record_path, record)

        sidecar_path = self.staging / "电影" / ".已完成.mkv.meta.json"
        metadata = json.loads(sidecar_path.read_text(encoding="utf-8"))
        metadata.update({
            "readback_status": "passed",
            "proof_status": "passed",
            "readback_io_mode": "o_direct",
            "physical_media_read_verified": False,
            "quick_verified": True,
            "full_readback_verified": True,
            "verified": True,
            "readback_sha256": result["sha256"],
            "cleanup_schema_version": self.monitor.staging_cleanup.PROOF_VERSION,
            "cleanup_assurance": self.monitor.staging_cleanup.CLEANUP_PROOF_ASSURANCE,
            "cleanup_media_serial": "TAPE001",
            "cleanup_proof_digest": self.monitor.staging_cleanup.proof_digest(proof),
        })
        self._write_sidecar("电影/已完成.mkv", metadata)

        result.update({
            "readback_status": "passed",
            "proof_status": "passed",
            "readback_io_mode": "o_direct",
            "physical_media_read_verified": False,
            "full_readback_verified": True,
            "verified": True,
            "readback_sha256": result["sha256"],
        })
        state.update({
            "status": "failed",
            "phase": "capacity-exhausted-manual-review",
            "failed_at": verified_at,
            "verification_completed_at": verified_at,
            "verify_job_id": verify_job_id,
            "readback_status": "passed",
            "proof_status": "passed",
            "full_readback_verified": True,
            "verified_written_files": True,
            "verified_files": 1,
            "verified_bytes": result["size"],
            "passed_files": 1,
            "failed_files": 0,
            "pending_auto_verify": False,
            "requires_manual_review": True,
        })
        self.monitor.atomic_json_file(
            self.jobs / f"{self.JOB_ID}.state.json", state
        )
        preflight = self.monitor.create_manual_review_preflight(
            "archive", self.JOB_ID, "browser-session"
        )
        self.assertTrue(preflight["verification_completed"])
        self.assertEqual(preflight["verification_result"], "passed")
        self.assertEqual(preflight["verified_files"], 1)

        record["readback_sha256"] = "0" * 64
        self.catalog.atomic_json(record_path, record)
        with self.assertRaisesRegex(RuntimeError, "代际不一致"):
            self.monitor.create_manual_review_preflight(
                "archive", self.JOB_ID, "browser-session"
            )


class TapeLabelAndSafetyTests(unittest.TestCase):
    def test_label_contains_complete_tree_and_shallow_front_contents(self):
        import tape_catalog
        import tape_label

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            media = {
                "media_serial": "TAPE001",
                "tape_serial": "T001",
                "volume_name": "电影归档",
                "volume_personality": "Ultrium-5",
            }
            tape_catalog.set_current_media({**media, "present": False}, root)
            digest = hashlib.sha256(b"x").hexdigest()
            for tape_path, size in (
                ("Archive/Movie/movie.mkv", 10),
                ("Archive/Movie/Subs/zh.srt", 2),
                ("Archive/flat.mov", 3),
            ):
                tape_catalog.record_media_file(media, {
                    "tape_path": tape_path,
                    "size": size,
                    "sha256": digest,
                    "catalog_state": "present",
                    "present_on_last_sync": True,
                    "last_sync_at": "2026-08-04T12:00:00+08:00",
                }, root)
            tape_catalog.record_media_file(media, {
                "tape_path": "Archive/Deleted/secret.bin",
                "size": 99,
                "sha256": digest,
                "catalog_state": "logically-deleted",
                "present_on_last_sync": True,
                "logical_deleted_at": "2026-08-04T12:01:00+08:00",
            }, root)

            label = tape_label.catalog_label_snapshot("TAPE001", root)
            self.assertEqual(label["folders"], ["Archive", "Archive/Movie", "Archive/Movie/Subs"])
            self.assertEqual(label["files"], [
                "Archive/flat.mov",
                "Archive/Movie/movie.mkv",
                "Archive/Movie/Subs/zh.srt",
            ])
            self.assertEqual(label["file_entries"], [
                {"path": "Archive/flat.mov", "size": 3},
                {"path": "Archive/Movie/movie.mkv", "size": 10},
                {"path": "Archive/Movie/Subs/zh.srt", "size": 2},
            ])
            self.assertEqual(label["root_files"], ["Archive/flat.mov"])
            self.assertEqual(label["front_entries"], [
                {"type": "file", "name": "flat.mov"},
                {"type": "folder", "name": "Movie"},
            ])
            self.assertEqual(label["file_count"], 3)
            self.assertEqual(label["total_bytes"], 15)
            self.assertEqual(label["media"]["media_generation"], 5)
            self.assertEqual(label["known_media"][0]["media_generation"], 5)
            self.assertIn("[目录] Archive/Movie/Subs", label["label_text"])
            self.assertIn("[文件] Archive/flat.mov", label["label_text"])
            self.assertIn("[文件] Archive/Movie/movie.mkv", label["label_text"])
            self.assertIn("[文件] Archive/Movie/Subs/zh.srt", label["label_text"])
            self.assertNotIn("Deleted", label["label_text"])
            self.assertEqual(hashlib.sha256(label["label_text"].encode()).hexdigest(), label["label_sha256"])
            parsed_url = urlparse(label["catalog_url"])
            self.assertEqual(parsed_url.scheme, urlparse(tape_label.PUBLIC_CATALOG_BASE_URL).scheme)
            self.assertEqual(parsed_url.netloc, urlparse(tape_label.PUBLIC_CATALOG_BASE_URL).netloc)
            _, prefix, serial, token = parsed_url.path.split("/")
            self.assertEqual((prefix, serial), ("catalog", "TAPE001"))
            self.assertTrue(tape_label.public_catalog_token_valid(serial, token, root))
            self.assertFalse(tape_label.public_catalog_token_valid(serial, "x" * 32, root))
            self.assertEqual(tape_label.catalog_label_snapshot("TAPE001", root)["catalog_url"], label["catalog_url"])
            secret = root / tape_label.CATALOG_SHARE_SECRET_NAME
            self.assertEqual(secret.stat().st_mode & 0o077, 0)

    def test_public_catalog_template_renders_file_sizes_in_tree_and_search(self):
        template = (WEB_DIR / "tape_directory.html").read_text(encoding="utf-8")
        self.assertIn("data.file_entries", template)
        self.assertIn("file-size", template)
        self.assertIn("fileSize(file.size)", template)
        self.assertIn("item.kind==='文件'?fileSize(item.size):''", template)

    def test_manual_review_action_is_in_log_toolbar_and_supports_batch(self):
        template = (WEB_DIR / "index.html").read_text(encoding="utf-8")
        self.assertIn(
            'id="resolveManualReview" type="button" hidden>确认复核并解除',
            template,
        )
        log_toolbar = template.split('class="task-logs-toolbar"', 1)[1].split(
            'class="task-log-table"', 1
        )[0]
        self.assertLess(
            log_toolbar.index('id="resolveManualReview"'),
            log_toolbar.index('id="taskLogsRefresh"'),
        )
        self.assertEqual(template.count('id="resolveManualReview"'), 1)
        self.assertIn("supported=['archive','batch'].includes(blocked?.kind)", template)
        self.assertIn("button.hidden=!supported", template)
        self.assertIn("preflight.kind==='batch'", template)
        self.assertIn("不会自动启动写入、回读校验或退带", template)
        self.assertIn("/api/tasks/manual-review-preflight", template)
        self.assertIn("/api/tasks/manual-review-resolve", template)
        self.assertIn("e.target.value!=='确认复核'", template)

    def test_archive_entry_shows_current_and_total_write_progress(self):
        template = (WEB_DIR / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="archiveCurrentProgress" hidden', template)
        self.assertIn('id="archiveTotalProgress" hidden', template)
        self.assertIn('id="archiveTotalTrack" role="progressbar"', template)
        self.assertIn("function getArchiveTotalProgress(job)", template)
        self.assertIn("processed+(settled?0:current)", template)
        self.assertIn("'写入队列总进度'", template)

    def test_cover_auto_switches_only_when_current_media_changes(self):
        template = (WEB_DIR / "index.html").read_text(encoding="utf-8")
        self.assertIn("function syncCoverToCurrentMedia(mediaSerial)", template)
        self.assertIn("syncCoverToCurrentMedia(d.current_media_serial)", template)
        self.assertIn("coverAutoSyncedMediaSerial===current", template)
        self.assertIn("labelRequestController&&!changed", template)
        self.assertIn("loadTapeLabelData(current,{automatic:true})", template)
        self.assertIn("loadTapeLabelData(null,{automatic:true})", template)

    def test_media_generation_prefers_personality_and_never_guesses(self):
        import tape_label

        cases = (
            ({"volume_personality": "Ultrium-5", "media_generation": 6}, 5),
            ({"media_generation": 6}, 6),
            ({"media_generation": "LTO-7"}, 7),
            ({"volume_name": "FNOS-LTO8-TAPE001"}, 8),
            ({"volume_label": "archive-ultrium_9"}, 9),
            ({"volume_name": "MYLTO5DATA"}, None),
            ({"volume_name": "ALTO5"}, None),
            ({"volume_name": "LTO5ARCHIVE"}, None),
            ({"volume_name": "FNOS-UNKNOWN-TAPE001"}, None),
            ({}, None),
        )
        for volume, expected in cases:
            with self.subTest(volume=volume):
                self.assertEqual(tape_label._media_generation(volume), expected)

    @unittest.skipUnless(hasattr(os, "O_DIRECT"), "O_DIRECT readback requires Linux")
    def test_nested_verify_uses_no_follow_and_detects_symlink(self):
        import tape_verify_worker

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            payload = root / "Archive" / "Movie" / "movie.mkv"
            payload.parent.mkdir(parents=True)
            payload.write_bytes(b"movie")
            digest = hashlib.sha256(b"movie").hexdigest()
            result = tape_verify_worker.verify_tape_file(root, "Archive/Movie/movie.mkv", 5, digest)
            self.assertTrue(result["verified"])

            payload.unlink()
            outside = root / "outside.mkv"
            outside.write_bytes(b"movie")
            payload.symlink_to(outside)
            with self.assertRaises((OSError, ValueError)):
                tape_verify_worker.verify_tape_file(root, "Archive/Movie/movie.mkv", 5, digest)

    def test_nested_delete_checks_size_before_unlink_and_rejects_symlink(self):
        import tape_delete_worker

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            payload = root / "Archive" / "Movie" / "movie.mkv"
            payload.parent.mkdir(parents=True)
            payload.write_bytes(b"movie")
            with self.assertRaises(RuntimeError):
                tape_delete_worker.delete_logical_file(root, "Archive/Movie/movie.mkv", expected_size=6)
            self.assertTrue(payload.is_file())
            deleted = tape_delete_worker.delete_logical_file(root, "Archive/Movie/movie.mkv", expected_size=5)
            self.assertEqual(deleted["size"], 5)
            self.assertFalse(payload.exists())

            outside = root / "outside.mkv"
            outside.write_bytes(b"movie")
            payload.symlink_to(outside)
            with self.assertRaises((OSError, ValueError)):
                tape_delete_worker.delete_logical_file(root, "Archive/Movie/movie.mkv", expected_size=5)
            self.assertEqual(outside.read_bytes(), b"movie")


if __name__ == "__main__":
    unittest.main()
