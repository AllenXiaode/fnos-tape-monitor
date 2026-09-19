from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import hashlib
import importlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock
import zipfile


ROOT = APP_DIR
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


class ZipCompressionProfileTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.app = self.root / "app"
        self.staging = self.app / "staging"
        self.jobs = self.app / "jobs"
        self.checksums = self.app / "checksums"
        self.source_root = self.root / "source-root"
        for path in (self.staging, self.jobs, self.checksums, self.source_root):
            path.mkdir(parents=True)

        env = {
            "TAPE_MONITOR_APP_DIR": str(self.app),
            "TAPE_MONITOR_STAGING_DIR": str(self.staging),
            "TAPE_MONITOR_JOBS_DIR": str(self.jobs),
            "TAPE_MONITOR_CHECKSUM_DIR": str(self.checksums),
            "TAPE_MONITOR_IMPORT_STATE": str(self.jobs / "staging-import.json"),
            "TAPE_MONITOR_OPERATION_LOCK": str(self.root / "operation.lock"),
            "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(
                self.root / "staging-operation.lock"
            ),
        }
        self.env_patch = mock.patch.dict(os.environ, env, clear=False)
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)

        import tape_catalog
        import tape_folder_import_worker

        importlib.reload(tape_catalog)
        self.worker = importlib.reload(tape_folder_import_worker)

    def make_source(self, name: str, payload: bytes) -> Path:
        source = self.source_root / name
        source.mkdir()
        (source / "payload.bin").write_bytes(payload)
        return source

    def make_tree(self, name: str, files: dict[str, bytes]) -> Path:
        source = self.source_root / name
        source.mkdir()
        for relative, payload in files.items():
            target = source / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
        return source

    def write_spec(
        self,
        job_id: str,
        source: Path,
        mode: str = "zip",
        compression_level=...,
        max_file_bytes: int = 32 * 1024**2,
    ) -> Path:
        info = source.stat()
        spec = {
            "job_id": job_id,
            "unit": "fnos-tape-import-%s.service" % job_id,
            "created_at": "2026-08-14T00:00:00+08:00",
            "state_file": str(self.jobs / "staging-import.json"),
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
            "max_file_bytes": max_file_bytes,
            "max_total_bytes": 128 * 1024**2,
            "min_free_bytes": 0,
        }
        if compression_level is not ...:
            spec["compression_level"] = compression_level
        spec_path = self.jobs / (job_id + ".import.json")
        spec_path.write_text(json.dumps(spec), encoding="utf-8")
        return spec_path

    def read_sidecar(self, archive: Path) -> dict:
        sidecar = archive.with_name(".%s.meta.json" % archive.name)
        return json.loads(sidecar.read_text(encoding="utf-8"))

    def test_validator_accepts_only_canonical_profile_strings(self):
        for value in ("store", "fast", "standard"):
            with self.subTest(valid=value):
                self.assertEqual(
                    self.worker.validate_zip_compression_level(value), value
                )

        for value in (
            None,
            "",
            " ",
            "FAST",
            "fast ",
            "slow",
            0,
            1,
            True,
            [],
            {},
        ):
            with self.subTest(invalid=value):
                with self.assertRaises(ValueError):
                    self.worker.validate_zip_compression_level(value)

    def test_profiles_are_applied_and_recorded_end_to_end(self):
        payload = b"0123456789abcdef" * (4 * 1024**2 // 16)
        expected = {
            "store": (zipfile.ZIP_STORED, "zip-store", None),
            "fast": (zipfile.ZIP_DEFLATED, "zip-deflate", 1),
            "standard": (zipfile.ZIP_DEFLATED, "zip-deflate", 6),
        }
        compressed_sizes = {}

        for profile, (zip_method, compression_format, deflate_level) in expected.items():
            with self.subTest(profile=profile):
                source = self.make_source("Profile-%s" % profile, payload)
                spec_path = self.write_spec(
                    "profile-%s" % profile,
                    source,
                    compression_level=profile,
                )

                self.assertEqual(self.worker.main(str(spec_path)), 0)
                archive = self.staging / source.name / (source.name + ".zip")
                self.assertTrue(archive.is_file())
                with zipfile.ZipFile(str(archive), "r") as compressed:
                    self.assertIsNone(compressed.testzip())
                    member = compressed.getinfo(
                        "%s/payload.bin" % source.name
                    )
                    self.assertEqual(member.compress_type, zip_method)
                    self.assertEqual(compressed.read(member), payload)
                    compressed_sizes[profile] = member.compress_size

                metadata = self.read_sidecar(archive)
                state = json.loads(
                    (self.jobs / "staging-import.json").read_text(encoding="utf-8")
                )
                for record in (metadata, state):
                    self.assertEqual(record["compression_level"], profile)
                    self.assertEqual(
                        record["compression_format"], compression_format
                    )
                    self.assertEqual(
                        record["compression_engine"], "python-zipfile"
                    )
                    self.assertEqual(
                        record["compression_deflate_level"], deflate_level
                    )
                self.assertEqual(state["status"], "passed")
                self.assertEqual(
                    metadata["sha256"],
                    hashlib.sha256(archive.read_bytes()).hexdigest(),
                )

        self.assertEqual(compressed_sizes["store"], len(payload))
        self.assertLess(compressed_sizes["fast"], compressed_sizes["store"])
        self.assertLess(compressed_sizes["standard"], compressed_sizes["fast"])

    def test_missing_profile_defaults_to_standard_and_is_audited(self):
        source = self.make_source("LegacyZip", b"legacy" * 1024)
        spec_path = self.write_spec("legacy-default", source)

        self.assertEqual(self.worker.main(str(spec_path)), 0)
        archive = self.staging / source.name / "LegacyZip.zip"
        metadata = self.read_sidecar(archive)
        state = json.loads(
            (self.jobs / "staging-import.json").read_text(encoding="utf-8")
        )
        for record in (metadata, state):
            self.assertEqual(record["compression_level"], "standard")
            self.assertEqual(record["compression_deflate_level"], 6)
        with zipfile.ZipFile(str(archive), "r") as compressed:
            self.assertEqual(
                compressed.getinfo("LegacyZip/payload.bin").compress_type,
                zipfile.ZIP_DEFLATED,
            )

    def test_store_zip64_bound_covers_seekable_and_descriptor_archives(self):
        members = {
            "电影合集/正片.bin": b"movie" * 37,
            "电影合集/字幕/中文.srt": b"subtitle" * 19,
            "电影合集/empty.txt": b"",
        }
        files = [
            {"staging_relative": name, "size": len(payload)}
            for name, payload in members.items()
        ]
        bound = self.worker.stored_zip64_upper_bound(files)
        encoded_names = sum(len(name.encode("utf-8")) for name in members)
        expected = (
            self.worker.ZIP64_ARCHIVE_END_MAX_BYTES
            + sum(len(payload) for payload in members.values())
            + 2 * encoded_names
            + len(members)
            * (
                self.worker.ZIP_LOCAL_FILE_HEADER_BYTES
                + self.worker.ZIP64_LOCAL_EXTRA_BYTES
                + self.worker.ZIP64_DATA_DESCRIPTOR_BYTES
                + self.worker.ZIP_CENTRAL_DIRECTORY_HEADER_BYTES
                + self.worker.ZIP64_CENTRAL_EXTRA_MAX_BYTES
            )
        )
        self.assertEqual(bound, expected)

        class NonSeekableBuffer(io.BytesIO):
            def seek(self, *_args, **_kwargs):
                raise io.UnsupportedOperation("non-seekable test output")

        class Zip64OffsetBuffer(io.BytesIO):
            """In-memory stream whose logical offsets cross ZIP64_LIMIT."""

            def __init__(self):
                super().__init__()
                self.base = zipfile.ZIP64_LIMIT + 1

            def tell(self):
                return self.base + super().tell()

            def seek(self, offset, whence=io.SEEK_SET):
                if whence == io.SEEK_SET:
                    result = super().seek(offset - self.base, io.SEEK_SET)
                else:
                    result = super().seek(offset, whence)
                return self.base + result

        def build(output):
            with zipfile.ZipFile(
                output,
                mode="w",
                compression=zipfile.ZIP_STORED,
                allowZip64=True,
                strict_timestamps=False,
            ) as archive:
                for name, payload in members.items():
                    entry = zipfile.ZipInfo(name, (2026, 8, 14, 0, 0, 0))
                    entry.compress_type = zipfile.ZIP_STORED
                    entry._compresslevel = None
                    entry.file_size = len(payload)
                    with archive.open(entry, mode="w", force_zip64=True) as stream:
                        stream.write(payload)
            return output.getvalue()

        seekable_archive = build(io.BytesIO())
        descriptor_archive = build(NonSeekableBuffer())
        zip64_offset_archive = build(Zip64OffsetBuffer())
        self.assertLessEqual(len(seekable_archive), bound)
        self.assertLessEqual(len(descriptor_archive), bound)
        self.assertLessEqual(len(zip64_offset_archive), bound)
        self.assertIn(b"PK\x07\x08", descriptor_archive)
        self.assertGreater(len(descriptor_archive), len(seekable_archive))
        self.assertIn(b"PK\x06\x06", zip64_offset_archive)
        self.assertIn(b"PK\x06\x07", zip64_offset_archive)

    def test_store_bound_rejects_before_payload_read_and_equal_limit_passes(self):
        source = self.make_tree(
            "边界合集",
            {
                "视频/正片.bin": b"v" * 4096,
                "字幕/中文.srt": b"s" * 3072,
                "说明.txt": b"readme" * 100,
            },
        )
        files, _total, _hidden, _directories = self.worker.scan_source_tree(
            source, source.name, 1024**2
        )
        bound = self.worker.stored_zip64_upper_bound(files)

        too_small = self.write_spec(
            "store-bound-too-small",
            source,
            compression_level="store",
            max_file_bytes=bound - 1,
        )
        with mock.patch.object(
            self.worker,
            "open_regular_file_no_follow",
            side_effect=AssertionError("payload must not be opened"),
        ) as secure_open:
            self.assertEqual(self.worker.main(str(too_small)), 1)
        secure_open.assert_not_called()
        failed = json.loads(
            (self.jobs / "staging-import.json").read_text(encoding="utf-8")
        )
        self.assertEqual(failed["status"], "failed")
        self.assertIn("保守大小上界", failed["error"])
        self.assertEqual(list(self.staging.glob(".import-*")), [])

        exact = self.write_spec(
            "store-bound-exact",
            source,
            compression_level="store",
            max_file_bytes=bound,
        )
        self.assertEqual(self.worker.main(str(exact)), 0)
        archive = self.staging / source.name / (source.name + ".zip")
        self.assertLessEqual(archive.stat().st_size, bound)
        with zipfile.ZipFile(str(archive), "r") as compressed:
            self.assertIsNone(compressed.testzip())
            self.assertEqual(len(compressed.infolist()), 3)

    def test_zip_spec_rejects_explicit_invalid_profiles_before_writing(self):
        source = self.make_source("InvalidProfiles", b"payload")
        invalid = (None, "", "FAST", "fast ", "slow", 1, True, [], {})
        for index, value in enumerate(invalid):
            with self.subTest(value=value):
                spec_path = self.write_spec(
                    "invalid-profile-%d" % index,
                    source,
                    compression_level=value,
                )
                with self.assertRaises(ValueError):
                    self.worker.main(str(spec_path))

        self.assertFalse((self.staging / source.name).exists())
        self.assertEqual(list(self.staging.glob(".import-*")), [])

    def test_copy_spec_rejects_compression_field_even_when_null(self):
        source = self.make_source("CopyWithProfile", b"payload")
        for index, value in enumerate((None, "store", "standard")):
            with self.subTest(value=value):
                spec_path = self.write_spec(
                    "copy-profile-%d" % index,
                    source,
                    mode="copy",
                    compression_level=value,
                )
                with self.assertRaises(ValueError):
                    self.worker.main(str(spec_path))

        self.assertFalse((self.staging / source.name).exists())


if __name__ == "__main__":
    unittest.main()
