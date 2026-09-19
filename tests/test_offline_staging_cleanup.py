#!/usr/bin/env python3
from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import staging_cleanup
import tape_catalog
import tape_monitor
import tape_staging_cleanup_worker as worker


class OfflineCleanupUiTests(unittest.TestCase):
    def test_cleanup_action_does_not_require_ltfs_mount(self) -> None:
        html = (WEB_DIR / "index.html").read_text(encoding="utf-8")
        body = html.split("function cleanupBlockReason(){", 1)[1].split(
            "function updateCleanupAction()", 1
        )[0]
        self.assertNotIn("ltfs_mounted", body)
        self.assertNotIn("请先挂载", body)


def _record_and_proof(
    *,
    media_serial: str = "TAPE-OFFLINE-1",
    tape_path: str = "Archive/Movie/movie.mkv",
    digest: str = "a" * 64,
    size: int = 3,
) -> tuple[dict, dict]:
    record = {
        "record_type": "media-sha256",
        "media_serial": media_serial,
        "tape_path": tape_path,
        "size": size,
        "sha256": digest,
        "archive_generation_id": "job-1:1",
        "catalog_state": "present",
        "present_on_last_sync": True,
    }
    proof = {
        "proof_version": staging_cleanup.PROOF_VERSION,
        "assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
        "verification_mode": "full-payload-sha256",
        "readback_io_mode": "o_direct",
        "status": "passed",
        "verified_at": "2026-08-22T00:00:00+08:00",
        "authorization_issued_at": "2026-08-22T00:00:00+08:00",
        "authorization_source": "live-read",
        "verification_job_id": "verify-1",
        "media_serial": record["media_serial"],
        "tape_path": record["tape_path"],
        "archive_generation_id": record["archive_generation_id"],
        "generation_fingerprint": staging_cleanup.archive_generation_fingerprint(record),
        "expected_size": record["size"],
        "actual_size": record["size"],
        "target_mtime_ns": 123,
        "expected_sha256": digest,
        "readback_sha256": digest,
    }
    record["cleanup_proof"] = proof
    return record, proof


def _item(record: dict, proof: dict) -> dict:
    return {
        "media_serial": record["media_serial"],
        "tape_path": record["tape_path"],
        "archive_generation_id": record["archive_generation_id"],
        "generation_fingerprint": staging_cleanup.archive_generation_fingerprint(record),
        "proof_digest": staging_cleanup.proof_digest(proof),
        "proof_version": staging_cleanup.PROOF_VERSION,
        "proof_assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
        "validation_mode": "offline-proof",
    }


class OfflineCatalogProofTests(unittest.TestCase):
    def test_offline_catalog_proof_accepts_exact_durable_binding(self) -> None:
        record, proof = _record_and_proof()
        item = _item(record, proof)
        with mock.patch.object(worker, "read_bounded_json", return_value=(record, b"{}")):
            actual_record, actual_proof = worker.validate_catalog_proof(item)
        self.assertIs(actual_record, record)
        self.assertIs(actual_proof, proof)

    def test_offline_catalog_proof_rejects_changed_proof_digest(self) -> None:
        record, proof = _record_and_proof()
        item = _item(record, proof)
        item["proof_digest"] = "b" * 64
        with (
            mock.patch.object(worker, "read_bounded_json", return_value=(record, b"{}")),
            self.assertRaisesRegex(RuntimeError, "完整回读证明已变化"),
        ):
            worker.validate_catalog_proof(item)

    def test_worker_spec_requires_explicit_validation_mode_and_binds_it_to_digest(self) -> None:
        identity = {
            "dev": 1,
            "ino": 2,
            "mode": 0o100640,
            "nlink": 1,
            "size": 3,
            "mtime_ns": 4,
            "ctime_ns": 5,
        }
        sidecar_identity = {**identity, "ino": 3, "size": 11}
        candidate = {
            "name": "movie.bin",
            "size": 3,
            "sha256": "a" * 64,
            "staging_identity": identity,
            "sidecar_identity": sidecar_identity,
            "sidecar_sha256": "b" * 64,
            "media_serial": "TAPE-OFFLINE-1",
            "tape_path": "Archive/movie.bin",
            "archive_generation_id": "job-1:1",
            "generation_fingerprint": "c" * 64,
            "proof_digest": "d" * 64,
            "proof_version": staging_cleanup.PROOF_VERSION,
            "proof_assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
            "mount_session_id": None,
            "validation_mode": "offline-proof",
        }
        spec = {
            "items": [candidate],
            "candidate_digest": staging_cleanup.candidate_digest([candidate]),
        }
        actual = worker.strict_items(spec)
        self.assertEqual(actual[0]["validation_mode"], "offline-proof")

        invalid = copy.deepcopy(candidate)
        invalid["validation_mode"] = "catalog-only"
        invalid_spec = {
            "items": [invalid],
            "candidate_digest": staging_cleanup.candidate_digest([invalid]),
        }
        with self.assertRaisesRegex(ValueError, "验证模式无效"):
            worker.strict_items(invalid_spec)

        legacy = copy.deepcopy(candidate)
        legacy.pop("validation_mode")
        legacy_spec = {
            "items": [legacy],
            "candidate_digest": staging_cleanup.candidate_digest([legacy]),
        }
        with self.assertRaisesRegex(ValueError, "schema 无效"):
            worker.strict_items(legacy_spec)
        normalized_legacy = worker.strict_items(
            {
                "items": [{**legacy, "mount_session_id": "e" * 64}],
                "candidate_digest": staging_cleanup.candidate_digest(
                    [{**legacy, "mount_session_id": "e" * 64}]
                ),
            },
            allow_legacy_mounted_only=True,
        )
        self.assertEqual(normalized_legacy[0]["validation_mode"], "mounted-target")

        missing_mounted_session = copy.deepcopy(candidate)
        missing_mounted_session["validation_mode"] = "mounted-target"
        with self.assertRaisesRegex(ValueError, "挂载会话无效"):
            worker.strict_items({
                "items": [missing_mounted_session],
                "candidate_digest": staging_cleanup.candidate_digest(
                    [missing_mounted_session]
                ),
            })


class MixedMediaCandidateTests(unittest.TestCase):
    def test_bounded_scan_accepts_archived_file_below_space_suffixed_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "Movie " / "movie.bin"
            target.parent.mkdir()
            target.write_bytes(b"movie")
            actual = list(
                staging_cleanup.iter_staging_bounded(
                    root,
                    max_entries=10,
                    max_depth=3,
                    max_path_bytes=1024,
                )
            )
        self.assertEqual([name for name, _identity in actual], ["Movie /movie.bin"])

    def _write_archived_staging_file(
        self,
        staging: Path,
        checksums: Path,
        *,
        relative: str,
        media_serial: str,
        payload: bytes,
    ) -> None:
        target = staging / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        target.chmod(0o640)
        info = target.stat()
        digest = hashlib.sha256(payload).hexdigest()
        tape_path = f"Archive/{relative}"
        record, proof = _record_and_proof(
            media_serial=media_serial,
            tape_path=tape_path,
            digest=digest,
            size=len(payload),
        )
        record_path = tape_catalog.media_record_path(media_serial, tape_path, checksums)
        record_path.parent.mkdir(parents=True, exist_ok=True)
        record_path.write_text(json.dumps(record), encoding="utf-8")
        record_path.chmod(0o640)
        metadata = {
            "state": "archived",
            "staging_relative_path": relative,
            "size": len(payload),
            "sha256": digest,
            "stat_dev": info.st_dev,
            "stat_ino": info.st_ino,
            "stat_mtime_ns": info.st_mtime_ns,
            "tape_path": tape_path,
            "cleanup_schema_version": staging_cleanup.PROOF_VERSION,
            "cleanup_assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
            "cleanup_media_serial": media_serial,
            "cleanup_proof_digest": staging_cleanup.proof_digest(proof),
            "archive_generation_id": record["archive_generation_id"],
        }
        sidecar = target.parent / f".{target.name}.meta.json"
        sidecar.write_text(json.dumps(metadata), encoding="utf-8")
        sidecar.chmod(0o640)

    def test_candidates_include_current_and_other_media_with_distinct_modes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            staging = root / "staging"
            checksums = root / "checksums"
            staging.mkdir()
            checksums.mkdir()
            self._write_archived_staging_file(
                staging,
                checksums,
                relative="current.bin",
                media_serial="TAPE-CURRENT",
                payload=b"current",
            )
            self._write_archived_staging_file(
                staging,
                checksums,
                relative="other.bin",
                media_serial="TAPE-OTHER",
                payload=b"other",
            )
            session = "1" * 64
            media = {
                "present": True,
                "media_serial": "TAPE-CURRENT",
                "mount_session_id": session,
            }
            with (
                mock.patch.object(tape_monitor, "STAGING_DIR", staging),
                mock.patch.object(tape_monitor, "CHECKSUM_DIR", checksums),
                mock.patch.object(tape_monitor, "ltfs_is_mounted", return_value=True),
                mock.patch.object(tape_monitor, "mounted_media_identity", return_value=media),
                mock.patch.object(
                    tape_monitor,
                    "ensure_proof_namespace",
                    return_value={"mount_session_id": session},
                ),
                mock.patch.object(
                    tape_monitor,
                    "proof_namespace_target_context",
                    return_value={
                        "root_mount_id": 7,
                        "target_mount_id": 7,
                        "mount_root_identity": {
                            "dev": 1, "ino": 1, "mode": 0o040755, "nlink": 2,
                            "size": 0, "mtime_ns": 1, "ctime_ns": 1,
                        },
                        "target_identity": {
                            "dev": 1, "ino": 2, "mode": 0o100640, "nlink": 1,
                            "size": 7, "mtime_ns": 1, "ctime_ns": 1,
                        },
                    },
                ),
                mock.patch.object(
                    staging_cleanup, "validate_readback_proof", return_value=True
                ),
            ):
                actual_media, candidates = tape_monitor._staging_cleanup_candidates()
            self.assertEqual(actual_media, media)
            self.assertEqual(
                {item["name"]: item["validation_mode"] for item in candidates},
                {
                    "current.bin": "mounted-target",
                    "other.bin": "offline-proof",
                },
            )
            self.assertEqual(
                {item["name"]: item["media_serial"] for item in candidates},
                {"current.bin": "TAPE-CURRENT", "other.bin": "TAPE-OTHER"},
            )

    def test_candidates_are_available_with_no_ltfs_mount(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            staging = root / "staging"
            checksums = root / "checksums"
            staging.mkdir()
            checksums.mkdir()
            self._write_archived_staging_file(
                staging,
                checksums,
                relative="offline.bin",
                media_serial="TAPE-OFFLINE-1",
                payload=b"offline",
            )
            with (
                mock.patch.object(tape_monitor, "STAGING_DIR", staging),
                mock.patch.object(tape_monitor, "CHECKSUM_DIR", checksums),
                mock.patch.object(tape_monitor, "ltfs_is_mounted", return_value=False),
                mock.patch.object(
                    tape_monitor,
                    "mounted_media_identity",
                    side_effect=AssertionError("must not inspect mounted media"),
                ),
                mock.patch.object(
                    tape_monitor,
                    "ensure_proof_namespace",
                    side_effect=AssertionError("must not create a proof namespace"),
                ),
            ):
                actual_media, candidates = tape_monitor._staging_cleanup_candidates()
            self.assertEqual(actual_media["present"], False)
            self.assertIsNone(actual_media["media_serial"])
            self.assertEqual(len(candidates), 1)
            self.assertEqual(candidates[0]["validation_mode"], "offline-proof")
            self.assertIsNone(candidates[0]["mount_session_id"])

    def test_offline_mode_does_not_read_current_media_or_mounted_target(self) -> None:
        record, proof = _record_and_proof()
        item = _item(record, proof)
        with (
            mock.patch.object(worker, "validate_catalog_proof", return_value=(record, proof)),
            mock.patch.object(worker, "read_bounded_json", side_effect=AssertionError("must not read current media")),
            worker.validate_cleanup_authorization(item, -1, {}),
        ):
            pass

    def test_binding_rejects_catalog_generation_change(self) -> None:
        record, proof = _record_and_proof()
        item = _item(record, proof)
        changed = copy.deepcopy(record)
        changed["archive_generation_id"] = "job-2:1"
        with (
            mock.patch.object(worker, "read_bounded_json", return_value=(changed, b"{}")),
            self.assertRaisesRegex(RuntimeError, "归档代际已变化"),
        ):
            worker.validate_catalog_proof(item)


if __name__ == "__main__":
    unittest.main()
