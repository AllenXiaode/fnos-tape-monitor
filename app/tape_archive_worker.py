#!/usr/bin/env python3
"""Durable one-job LTFS archive worker launched as a transient systemd unit."""
from __future__ import annotations

import datetime as dt
import errno
import fcntl
import hashlib
import json
import os
from tape_devices import require_write_mode
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import sys
import time
import traceback

from archive_verification import normalize_verification_mode, verify_written_file
import archive_root
import staging_cleanup
import tape_catalog
import tape_capacity
import proof_namespace_runtime
from tape_verify_worker import verify_tape_file, check_task_pause, TaskPauseRequested, read_resume_checkpoint
from staging_paths import (
    assert_safe_regular_file,
    ensure_safe_parent,
    metadata_matches_stat,
    normalize_archive_staging_authority,
    open_regular_file_no_follow,
    open_staging_sidecar_no_follow,
    safe_staging_path,
    stat_identity,
    staging_sidecar_name,
)

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
STAGING_DIR = Path(os.environ.get("TAPE_MONITOR_STAGING_DIR", str(APP_DIR / "staging")))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_MOUNT_DIR", "/mnt/tape-ltfs"))
ARCHIVE_DIR = MOUNT_DIR / "Archive"
LOCK_PATH = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
STAGING_OPERATION_LOCK = Path(os.environ.get(
    "TAPE_MONITOR_STAGING_OPERATION_LOCK",
    "/run/fnos-tape-staging.lock",
))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
CHUNK = 4 * 1024 * 1024
PROGRESS_PUBLISH_INTERVAL = 1.0
SIDECAR_MAX_BYTES = 2 * 1024 * 1024

spec_path = Path(sys.argv[1]).resolve()
spec = json.loads(spec_path.read_text(encoding="utf-8"))
media = spec.get("media")
if not isinstance(media, dict):
    raise ValueError("archive spec is missing physical medium identity")
media_serial = tape_catalog.safe_media_serial(str(media.get("media_serial") or ""))
mount_session_id = str(media.get("mount_session_id") or "")
if not re.fullmatch(r"[0-9a-f]{64}", mount_session_id):
    raise ValueError("archive spec is missing mount session identity")
job_id = str(spec["job_id"])
verification_mode = normalize_verification_mode(spec.get("verification_mode"), default="full")
state_path = JOBS_DIR / f"{job_id}.state.json"
started = dt.datetime.now().astimezone()
results: list[dict] = []
state_details: dict = {}


class ArchiveCapacityExhausted(OSError):
    """A proven pre-rename ENOSPC with no committed target for this file."""

    def __init__(self, name: str, index: int, partial_bytes: int):
        super().__init__(errno.ENOSPC, os.strerror(errno.ENOSPC), name)
        self.archive_name = name
        self.archive_index = index
        self.partial_bytes = partial_bytes

try:
    previous_state = json.loads(state_path.read_text(encoding="utf-8"))
except (FileNotFoundError, OSError, UnicodeDecodeError, json.JSONDecodeError):
    previous_state = {}
if (
    isinstance(previous_state, dict)
    and previous_state.get("job_id") == job_id
    and previous_state.get("recovery_attempt") == 1
):
    state_details.update({
        "recovery_attempt": 1,
        "recovery_requested_at": previous_state.get("recovery_requested_at"),
        "recovery_reason": previous_state.get("recovery_reason"),
    })


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def safe_name(raw: str) -> str:
    return safe_staging_path(str(raw))


def atomic_json(path: Path, data: dict) -> None:
    controlled = Path(os.path.abspath(os.fspath(path)))
    if controlled != Path(os.path.abspath(os.fspath(state_path))):
        raise RuntimeError("archive worker attempted to publish outside controlled state paths")
    tape_catalog.atomic_json(controlled, data)


def atomic_staging_sidecar(
    name: str,
    data: dict,
    expected_payload_identity: staging_cleanup.StrictIdentity,
    expected_identity: staging_cleanup.StrictIdentity,
    expected_sha256: str,
) -> None:
    """CAS-replace one frozen sidecar in the normalized user staging tree."""
    relative = PurePosixPath(safe_staging_path(name))
    parent = STAGING_DIR.joinpath(*relative.parts[:-1])
    sidecar_name = staging_sidecar_name(name)
    temp_name = f".{sidecar_name}.{os.getpid()}.{os.urandom(8).hex()}.tmp"
    payload = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    flags = (
        os.O_WRONLY | os.O_CREAT | os.O_EXCL
        | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    )
    descriptor = -1
    published = False

    def sidecar_snapshot(parent_fd: int) -> tuple[staging_cleanup.StrictIdentity, str]:
        read_flags = (
            os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0)
        )
        read_fd = os.open(sidecar_name, read_flags, dir_fd=parent_fd)
        try:
            identity = staging_cleanup.StrictIdentity.from_stat(os.fstat(read_fd))
            if not identity.regular_single_link() or identity.size > SIDECAR_MAX_BYTES:
                raise RuntimeError("staging sidecar is outside the bounded regular-file contract")
            digest = hashlib.sha256()
            total = 0
            while True:
                chunk = os.read(read_fd, min(65536, SIDECAR_MAX_BYTES + 1 - total))
                if not chunk:
                    break
                total += len(chunk)
                if total > SIDECAR_MAX_BYTES:
                    raise RuntimeError("staging sidecar exceeds safety limit")
                digest.update(chunk)
            if total != identity.size:
                raise RuntimeError("staging sidecar changed while being read")
            rebound = staging_cleanup.StrictIdentity.from_stat(os.fstat(read_fd))
            if rebound != identity:
                raise RuntimeError("staging sidecar changed while being read")
            return identity, digest.hexdigest()
        finally:
            os.close(read_fd)

    with proof_namespace_runtime.PathBindingLease(APP_DIR) as app_lease, \
         proof_namespace_runtime.PathBindingLease(STAGING_DIR) as staging_lease, \
         proof_namespace_runtime.PathBindingLease(parent) as parent_lease:
        parent_fd = parent_lease.fileno()
        app_info = os.fstat(app_lease.fileno())
        staging_info = os.fstat(staging_lease.fileno())
        parent_info = os.fstat(parent_fd)
        if (
            staging_lease.binding[:len(app_lease.binding)] != app_lease.binding
            or parent_lease.binding[:len(staging_lease.binding)] != staging_lease.binding
            or not stat.S_ISDIR(app_info.st_mode)
            or not stat.S_ISDIR(staging_info.st_mode)
            or not stat.S_ISDIR(parent_info.st_mode)
            or app_info.st_mode & (0o7000 | stat.S_IWGRP | stat.S_IRWXO)
            or staging_info.st_uid != app_info.st_uid
            or staging_info.st_gid != os.getegid()
            or stat.S_IMODE(staging_info.st_mode) != 0o770
            or parent_info.st_uid != app_info.st_uid
            or parent_info.st_gid != os.getegid()
            or stat.S_IMODE(parent_info.st_mode) != 0o770
        ):
            raise RuntimeError("staging sidecar parent authority is not trusted")
        if app_info.st_uid != os.geteuid() and (
            app_info.st_gid != os.getegid()
            or app_info.st_mode & (stat.S_IRGRP | stat.S_IXGRP)
            != (stat.S_IRGRP | stat.S_IXGRP)
        ):
            raise RuntimeError("staging application group access is not trusted")
        app_lease.require_live()
        staging_lease.require_live()
        parent_lease.require_live()
        try:
            payload_identity = staging_cleanup.StrictIdentity.from_stat(
                os.stat(relative.name, dir_fd=parent_fd, follow_symlinks=False)
            )
            current, current_sha256 = sidecar_snapshot(parent_fd)
        except (FileNotFoundError, OSError, ValueError) as exc:
            raise RuntimeError("staging sidecar is unavailable before archive commit") from exc
        if (
            payload_identity != expected_payload_identity
            or not payload_identity.regular_single_link()
            or current != expected_identity
            or not current.regular_single_link()
            or current_sha256 != expected_sha256
        ):
            raise RuntimeError("staging sidecar changed before archive commit")
        descriptor = os.open(temp_name, flags, 0o640, dir_fd=parent_fd)
        try:
            view = memoryview(payload)
            while view:
                written = os.write(descriptor, view)
                if written <= 0:
                    raise OSError("staging sidecar write made no progress")
                view = view[written:]
            os.fchown(descriptor, os.geteuid(), os.getegid())
            os.fchmod(descriptor, 0o640)
            os.fsync(descriptor)
            parent_lease.require_live()
            rebound, rebound_sha256 = sidecar_snapshot(parent_fd)
            rebound_payload = staging_cleanup.StrictIdentity.from_stat(
                os.stat(relative.name, dir_fd=parent_fd, follow_symlinks=False)
            )
            if (
                rebound != expected_identity
                or rebound_sha256 != expected_sha256
                or rebound_payload != expected_payload_identity
            ):
                raise RuntimeError("staging sidecar changed during archive commit")
            app_lease.require_live()
            staging_lease.require_live()
            os.replace(temp_name, sidecar_name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            published = True
            os.fsync(parent_fd)
            frozen = os.fstat(descriptor)
            visible = os.stat(sidecar_name, dir_fd=parent_fd, follow_symlinks=False)
            if (
                not stat.S_ISREG(visible.st_mode)
                or visible.st_nlink != 1
                or (visible.st_dev, visible.st_ino) != (frozen.st_dev, frozen.st_ino)
                or visible.st_uid != os.geteuid()
                or visible.st_gid != os.getegid()
                or stat.S_IMODE(visible.st_mode) != 0o640
            ):
                raise RuntimeError("published staging sidecar authority is not trusted")
            parent_lease.require_live()
            staging_lease.require_live()
            app_lease.require_live()
        finally:
            if descriptor >= 0:
                os.close(descriptor)
            if not published:
                try:
                    os.unlink(temp_name, dir_fd=parent_fd)
                except FileNotFoundError:
                    pass


def publish(status: str, **extra) -> None:
    # Keep the latest phase/progress/stage evidence across later publications.
    # In particular, a terminal failure must not erase whether bytes were
    # written, read back, or still await an independent proof worker.
    state_details.update(extra)
    data = {
        "job_id": job_id,
        "unit": spec.get("unit"),
        "status": status,
        "created_at": spec.get("created_at"),
        "started_at": started.isoformat(timespec="seconds"),
        "updated_at": now(),
        "requested_files": spec.get("files", []),
        "verification_mode": verification_mode,
        "media_serial": media_serial,
        "results": results,
        "pause_supported": True,
        "resume_checkpoint_sha256": sys.argv[2] if len(sys.argv) > 2 else None,
    }
    data.update(state_details)
    data["status"] = status
    atomic_json(state_path, data)


def load_meta(name: str) -> tuple[dict, staging_cleanup.StrictIdentity, str]:
    try:
        with open_staging_sidecar_no_follow(STAGING_DIR, name) as opened:
            stream, info = opened
            payload = stream.read(SIDECAR_MAX_BYTES + 1)
            if len(payload) > SIDECAR_MAX_BYTES:
                raise RuntimeError("staging sidecar exceeds safety limit")
            metadata = json.loads(payload.decode("utf-8"))
            if not isinstance(metadata, dict):
                raise RuntimeError("staging sidecar schema is invalid")
            identity = staging_cleanup.StrictIdentity.from_stat(info)
            if not identity.regular_single_link():
                raise RuntimeError("staging sidecar is not a single-link regular file")
            return metadata, identity, hashlib.sha256(payload).hexdigest()
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"missing or invalid metadata for {name}: {exc}") from exc


def make_recovery_progress(
    name: str,
    index: int,
    total_files: int,
    size: int,
    processed_bytes: int,
    total_bytes: int,
):
    last_publish = [0.0]

    def report(total: int) -> None:
        moment = time.monotonic()
        if moment - last_publish[0] < PROGRESS_PUBLISH_INTERVAL and total < size:
            return
        publish(
            "running",
            phase="recovering-existing-destination",
            current_file=name,
            current_index=index,
            total_files=total_files,
            current_bytes=total,
            current_size=size,
            processed_bytes=processed_bytes,
            total_bytes=total_bytes,
            completed_files=index - 1,
        )
        last_publish[0] = moment

    return report


def archived_item(
    *,
    name: str,
    tape_path: str,
    size: int,
    sha256: str,
    archive_generation_id: str,
    write_completed_at: str,
    stat_size: int,
    stat_mtime_ns: int,
    recovered: bool,
    recovery: dict | None = None,
) -> dict:
    needs_full = verification_mode == "full"
    item = {
        "record_type": "media-sha256",
        "media_serial": media_serial,
        "name": name,
        "tape_path": tape_path,
        "size": size,
        "sha256": sha256,
        "archive_job_id": job_id,
        "archive_generation_id": archive_generation_id,
        # completed_at identifies the immutable archive generation in the
        # catalog.  The parent job itself remains non-terminal for full mode.
        "completed_at": write_completed_at,
        "archived_at": write_completed_at,
        "write_completed_at": write_completed_at,
        "last_seen_at": write_completed_at,
        "catalog_state": "present",
        "present_on_last_sync": True,
        "verification_mode": verification_mode,
        "status": "pending" if needs_full else "passed",
        "write_status": "passed",
        "readback_status": "pending" if needs_full else "not-requested",
        "proof_status": "pending" if needs_full else "not-requested",
        "quick_verified": True,
        "full_readback_verified": False,
        "verified": False,
        "physical_media_read_verified": False,
        "physical_read_evidence": None,
        "readback_sha256": None,
        "stat_size": stat_size,
        "stat_mtime_ns": stat_mtime_ns,
        "recovered_existing_destination": recovered,
    }
    if recovery is not None:
        item.update({
            # This read establishes crash recovery identity only.  It ran in
            # the writable archive worker and therefore must never be promoted
            # to a full verification or cleanup proof.
            "recovery_readback_status": "passed",
            "recovery_readback_sha256": recovery.get("readback_sha256"),
            "recovery_readback_io_mode": recovery.get("readback_io_mode"),
            # LP1B is diagnostic only.  It cannot establish that every byte
            # bypassed the drive/object cache and must never become cleanup
            # or crash-recovery authority.
            "recovery_physical_media_read_verified": False,
            "recovery_physical_read_evidence": recovery.get("physical_read_evidence"),
            "recovery_physical_read_evidence_error": recovery.get("physical_read_evidence_error"),
        })
    return item


def commit_ltfs_index_marker(name: str, size: int, sha256: str) -> None:
    """Force a close/sync generation for both fresh and recovered renames."""
    marker = ARCHIVE_DIR / ".hermes-last-archive.json"
    marker_temp = ARCHIVE_DIR / f".hermes-last-archive-{job_id}.tmp"
    marker_temp.unlink(missing_ok=True)
    marker_payload = json.dumps({
        "job_id": job_id,
        "file": name,
        "sha256": sha256,
        "size": size,
        "verification_mode": verification_mode,
        "archived_at": now(),
    }, ensure_ascii=False, indent=2) + "\n"
    with marker_temp.open("x", encoding="utf-8") as marker_stream:
        marker_stream.write(marker_payload)
        marker_stream.flush()
        os.fsync(marker_stream.fileno())
    os.replace(marker_temp, marker)
    os.sync()


def commit_archived_item(
    meta: dict,
    item: dict,
    payload_identity: staging_cleanup.StrictIdentity,
    sidecar_identity: staging_cleanup.StrictIdentity,
    sidecar_sha256: str,
) -> None:
    needs_full = verification_mode == "full"
    meta.update({
        "state": "archived",
        "state_label": (
            "已写入磁带，等待自动完整回读校验"
            if needs_full
            else "已写入磁带并快速校验（未完整回读）"
        ),
        "tape_path": item["tape_path"],
        "archive_job_id": job_id,
        "archive_generation_id": item["archive_generation_id"],
        "archived_at": item["archived_at"],
        "verification_mode": verification_mode,
        "write_status": "passed",
        "readback_status": item["readback_status"],
        "proof_status": item["proof_status"],
        "quick_verified": True,
        "full_readback_verified": False,
        "verified": False,
        "physical_media_read_verified": False,
    })
    for key in (
        "readback_sha256",
        "cleanup_schema_version",
        "cleanup_proof_digest",
        "cleanup_media_serial",
    ):
        meta.pop(key, None)
    atomic_staging_sidecar(
        item["name"], meta, payload_identity, sidecar_identity, sidecar_sha256
    )
    tape_catalog.record_media_file(media, item, CHECKSUM_DIR)


publish("queued", phase="queued")
LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
STAGING_OPERATION_LOCK.parent.mkdir(parents=True, exist_ok=True)
with LOCK_PATH.open("w") as lock, STAGING_OPERATION_LOCK.open("w") as staging_lock:
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        publish("failed", error="another tape archive job holds the exclusive lock")
        raise SystemExit(2)
    try:
        fcntl.flock(staging_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        publish("failed", error="another staging job holds the exclusive lock")
        raise SystemExit(2)
    try:
        require_write_mode()
        if not MOUNT_DIR.is_mount():
            raise RuntimeError("LTFS is not mounted")
        current_media = tape_catalog.get_current_media(CHECKSUM_DIR)
        if current_media.get("media_serial") != media_serial or current_media.get("present") is False:
            raise RuntimeError("physical medium identity changed before archive worker started")
        results.extend(read_resume_checkpoint(job_id, "archive", spec, sys.argv[2] if len(sys.argv) > 2 else None,
                                             jobs_dir=JOBS_DIR, mount_dir=MOUNT_DIR, checksum_dir=CHECKSUM_DIR))
        resumed_files = len(results)
        # Rebase once on every worker launch/resume. Already committed files and
        # interrupted prior writes are included in this measurement, not deducted
        # again. Persist in job state (never in the frozen queue/proof spec).
        state_details.update(tape_capacity_baseline=tape_capacity.capture(
            MOUNT_DIR, media_serial, job_id=job_id), capacity_written_bytes=0)
        requested = [safe_name(x) for x in spec.get("files", [])]
        if not requested:
            raise RuntimeError("archive request contains no files")
        if len(set(requested)) != len(requested):
            raise RuntimeError("archive request contains duplicate filenames")
        raw_file_specs = spec.get("file_specs") or []
        if raw_file_specs and not isinstance(raw_file_specs, list):
            raise RuntimeError("archive file_specs must be an array")
        file_specs = {
            safe_name(str(item.get("path") or "")): item
            for item in raw_file_specs
            if isinstance(item, dict)
        }
        if raw_file_specs and set(file_specs) != set(requested):
            raise RuntimeError("archive file identity snapshot does not match requested files")
        total_bytes = sum(
            int((file_specs.get(name) or {}).get("size", 0))
            for name in requested
        )
        processed_bytes = 0
        archive_root.validate_archive_root(MOUNT_DIR)
        publish(
            "running",
            phase="preparing",
            current_file=None,
            current_bytes=0,
            current_size=0,
            processed_bytes=sum(int(item["size"]) for item in results),
            total_bytes=total_bytes,
            completed_files=resumed_files,
            total_files=len(requested),
        )

        for index, name in enumerate(requested, 1):
            if index <= resumed_files:
                continue
            processed_bytes = sum(int(item.get("size", 0)) for item in results)
            check_task_pause(job_id, "archive", spec)
            source = STAGING_DIR / name
            archive_generation_id = f"{job_id}:{index}"
            tape_path = f"Archive/{name}"
            try:
                assert_safe_regular_file(STAGING_DIR, name)
            except (FileNotFoundError, NotADirectoryError, ValueError):
                raise RuntimeError(f"staged file not found: {name}")
            normalized_payload, normalized_sidecar = normalize_archive_staging_authority(
                APP_DIR, STAGING_DIR, name
            )
            payload_identity = staging_cleanup.StrictIdentity.from_stat(normalized_payload)
            normalized_sidecar_identity = staging_cleanup.StrictIdentity.from_stat(
                normalized_sidecar
            )
            if not payload_identity.regular_single_link():
                raise RuntimeError(f"staged payload is not a single-link regular file: {name}")
            meta, sidecar_identity, sidecar_sha256 = load_meta(name)
            if sidecar_identity != normalized_sidecar_identity:
                raise RuntimeError(f"staged sidecar changed after authority normalization: {name}")
            frozen = file_specs.get(name) or {}
            expected_size = int(frozen.get("size", meta.get("size", -1)))
            expected_hash = str(frozen.get("sha256", meta.get("sha256", ""))).lower()
            with open_regular_file_no_follow(STAGING_DIR, name) as opened:
                _probe, source_info = opened
                source_size = source_info.st_size
                if staging_cleanup.StrictIdentity.from_stat(source_info) != payload_identity:
                    raise RuntimeError(f"staged file changed after authority normalization: {name}")
            if frozen and stat_identity(source_info) != (
                int(frozen.get("stat_dev", -1)),
                int(frozen.get("stat_ino", -1)),
                expected_size,
                int(frozen.get("stat_mtime_ns", -1)),
            ):
                raise RuntimeError(f"staged file identity changed before write: {name}")
            if not metadata_matches_stat(meta, source_info):
                raise RuntimeError(f"staged metadata identity mismatch before write: {name}")
            if source_size != expected_size or str(meta.get("sha256", "")).lower() != expected_hash or len(expected_hash) != 64:
                raise RuntimeError(f"staged metadata mismatch before write: {name}")
            if verification_mode == "full" and source_size == 0:
                raise RuntimeError("O_DIRECT full readback does not support an empty payload")
            destination = ensure_safe_parent(ARCHIVE_DIR, name)
            if destination.is_symlink():
                raise RuntimeError(f"tape destination is a symbolic link: Archive/{name}")
            if destination.exists():
                # 崩溃恢复：目标已完成 rename、但本地 catalog 尚未来得及落盘时，
                # 必须用 O_DIRECT 完整比对后收敛状态，不能再次写入同名磁带
                # 文件。该读取位于可写 worker，只证明恢复身份，不生成清理证明。
                publish(
                    "running",
                    phase="recovering-existing-destination",
                    current_file=name,
                    current_index=index,
                    total_files=len(requested),
                    current_bytes=0,
                    current_size=source_size,
                    processed_bytes=processed_bytes,
                    total_bytes=total_bytes,
                    completed_files=index - 1,
                    write_status="recovering",
                    readback_status="pending" if verification_mode == "full" else "not-requested",
                    proof_status="pending" if verification_mode == "full" else "not-requested",
                    mutation_started=True,
                    mutation_started_at=state_details.get("mutation_started_at") or now(),
                    mutation_target=tape_path,
                )
                recovery = verify_tape_file(
                    MOUNT_DIR,
                    tape_path,
                    source_size,
                    expected_hash,
                    progress=make_recovery_progress(
                        name,
                        index,
                        len(requested),
                        source_size,
                        processed_bytes,
                        total_bytes,
                    ),
                )
                try:
                    recovered_target_identity = staging_cleanup.StrictIdentity.from_mapping(
                        recovery.get("_target_identity")
                    )
                except (TypeError, ValueError):
                    recovered_target_identity = None
                if not (
                    recovery.get("status") == "passed"
                    and recovery.get("readback_status") == "passed"
                    and recovery.get("verified") is True
                    and recovery.get("full_readback_verified") is True
                    and recovery.get("quick_verified") is True
                    and recovery.get("expected_size") == source_size
                    and recovery.get("actual_size") == source_size
                    and recovery.get("expected_sha256") == expected_hash
                    and recovery.get("readback_sha256") == expected_hash
                    and recovery.get("readback_io_mode") == "o_direct"
                    and recovered_target_identity is not None
                    and recovered_target_identity.regular_single_link()
                    and recovered_target_identity.size == source_size
                ):
                    publish(
                        "running",
                        phase="recovering-existing-destination",
                        write_status="failed",
                        recovery_readback_status="failed",
                        recovery_error=recovery.get("error") or "existing destination mismatch",
                    )
                    raise FileExistsError(
                        f"tape destination already exists but does not match staged SHA-256: Archive/{name}"
                    )
                with open_regular_file_no_follow(MOUNT_DIR, tape_path) as reopened:
                    current_target_identity = staging_cleanup.StrictIdentity.from_stat(reopened[1])
                if current_target_identity != recovered_target_identity:
                    publish(
                        "running",
                        phase="recovering-existing-destination",
                        write_status="failed",
                        recovery_readback_status="failed",
                        recovery_error="existing destination identity changed after O_DIRECT readback",
                    )
                    raise RuntimeError(
                        "existing tape destination identity changed after O_DIRECT readback"
                    )
                commit_ltfs_index_marker(name, source_size, expected_hash)
                with open_regular_file_no_follow(MOUNT_DIR, tape_path) as reopened:
                    destination_info = reopened[1]
                    if staging_cleanup.StrictIdentity.from_stat(destination_info) != recovered_target_identity:
                        raise RuntimeError(
                            "existing tape destination identity changed during recovery commit"
                        )
                write_completed_at = now()
                item = archived_item(
                    name=name,
                    tape_path=tape_path,
                    size=source_size,
                    sha256=expected_hash,
                    archive_generation_id=archive_generation_id,
                    write_completed_at=write_completed_at,
                    stat_size=destination_info.st_size,
                    stat_mtime_ns=destination_info.st_mtime_ns,
                    recovered=True,
                    recovery=recovery,
                )
                commit_archived_item(
                    meta, item, payload_identity, sidecar_identity, sidecar_sha256
                )
                results.append(item)
                processed_bytes = sum(int(result.get("size", 0)) for result in results)
                publish(
                    "running",
                    phase="file-completed",
                    current_file=None,
                    completed_files=index,
                    total_files=len(requested),
                    current_bytes=0,
                    current_size=0,
                    processed_bytes=processed_bytes,
                    total_bytes=total_bytes,
                    write_status="passed",
                    readback_status=item["readback_status"],
                    proof_status=item["proof_status"],
                    recovery_readback_status="passed",
                    mutation_started=False,
                    mutation_committed=True,
                    mutation_target=None,
                )
                continue
            publish(
                "running",
                phase="preparing-tape-mutation",
                current_file=name,
                current_index=index,
                total_files=len(requested),
                current_bytes=0,
                current_size=source_size,
                processed_bytes=processed_bytes,
                total_bytes=total_bytes,
                completed_files=index - 1,
                write_status="running",
                readback_status="pending" if verification_mode == "full" else "not-requested",
                proof_status="pending" if verification_mode == "full" else "not-requested",
                mutation_started=True,
                mutation_started_at=state_details.get("mutation_started_at") or now(),
                mutation_target=tape_path,
            )
            partial_root = ARCHIVE_DIR / ".hermes-partials" / job_id
            partial_root.mkdir(parents=True, exist_ok=True)
            if partial_root.is_symlink() or not partial_root.is_dir():
                raise RuntimeError("LTFS partial root is not a safe directory")
            partial = ensure_safe_parent(partial_root, name)
            partial.unlink(missing_ok=True)
            copied = 0
            last_publish = 0.0
            write_digest = hashlib.sha256()
            publish(
                "running",
                phase="writing",
                current_file=name,
                current_index=index,
                total_files=len(requested),
                current_bytes=0,
                current_size=source_size,
                processed_bytes=processed_bytes,
                total_bytes=total_bytes,
                completed_files=index - 1,
                write_status="running",
                readback_status="pending" if verification_mode == "full" else "not-requested",
                proof_status="pending" if verification_mode == "full" else "not-requested",
            )
            try:
                try:
                    with open_regular_file_no_follow(STAGING_DIR, name) as opened, partial.open("xb", buffering=0) as dst:
                        src, opened_info = opened
                        if staging_cleanup.StrictIdentity.from_stat(opened_info) != payload_identity:
                            raise RuntimeError(f"staged file changed immediately before write: {name}")
                        while True:
                            chunk = src.read(CHUNK)
                            if not chunk:
                                break
                            dst.write(chunk)
                            write_digest.update(chunk)
                            copied += len(chunk)
                            state_details['capacity_written_bytes'] += len(chunk)
                            moment = time.monotonic()
                            if moment - last_publish >= PROGRESS_PUBLISH_INTERVAL:
                                publish(
                                    "running",
                                    phase="writing",
                                    current_file=name,
                                    current_index=index,
                                    total_files=len(requested),
                                    current_bytes=copied,
                                    current_size=source_size,
                                    processed_bytes=processed_bytes,
                                    total_bytes=total_bytes,
                                    completed_files=index - 1,
                                )
                                last_publish = moment
                        os.fsync(dst.fileno())
                        final_open_info = os.fstat(src.fileno())
                except OSError as exc:
                    if exc.errno != errno.ENOSPC:
                        raise
                    try:
                        partial_info = partial.lstat()
                        partial_bytes = (
                            int(partial_info.st_size)
                            if stat.S_ISREG(partial_info.st_mode)
                            else 0
                        )
                    except (FileNotFoundError, OSError):
                        partial_bytes = 0
                    raise ArchiveCapacityExhausted(
                        name, index, partial_bytes
                    ) from exc
                final_source_info = source.lstat()
                if (
                    staging_cleanup.StrictIdentity.from_stat(final_open_info) != payload_identity
                    or staging_cleanup.StrictIdentity.from_stat(final_source_info) != payload_identity
                    or copied != source_size
                    or write_digest.hexdigest() != expected_hash
                ):
                    raise RuntimeError(f"source changed or write digest mismatch: {name}")
                os.replace(partial, destination)
                shutil.rmtree(partial_root, ignore_errors=True)

                commit_ltfs_index_marker(name, source_size, expected_hash)

                publish(
                    "running",
                    phase="verifying-written-metadata",
                    current_file=name,
                    current_index=index,
                    total_files=len(requested),
                    current_bytes=source_size,
                    current_size=source_size,
                    processed_bytes=processed_bytes,
                    total_bytes=total_bytes,
                    completed_files=index - 1,
                    write_status="written",
                )
                # The writable worker only proves that the committed LTFS entry
                # is a regular file with the expected size. Full payload SHA and
                # cleanup proof belong to the separate read-only verify worker.
                quick = verify_written_file(
                    destination,
                    source_size,
                    expected_hash,
                    "quick",
                )
                if quick.get("quick_verified") is not True:
                    raise RuntimeError(f"LTFS quick verification failed: {name}")
                write_completed_at = now()
                item = archived_item(
                    name=name,
                    tape_path=tape_path,
                    size=source_size,
                    sha256=expected_hash,
                    archive_generation_id=archive_generation_id,
                    write_completed_at=write_completed_at,
                    stat_size=int(quick["stat_size"]),
                    stat_mtime_ns=int(quick["stat_mtime_ns"]),
                    recovered=False,
                )
                commit_archived_item(
                    meta, item, payload_identity, sidecar_identity, sidecar_sha256
                )
                results.append(item)
                processed_bytes = sum(int(result.get("size", 0)) for result in results)
                publish(
                    "running",
                    phase="file-completed",
                    current_file=None,
                    completed_files=index,
                    total_files=len(requested),
                    current_bytes=0,
                    current_size=0,
                    processed_bytes=processed_bytes,
                    total_bytes=total_bytes,
                    write_status="passed",
                    readback_status=item["readback_status"],
                    proof_status=item["proof_status"],
                    mutation_started=False,
                    mutation_committed=True,
                    mutation_target=None,
                )
            except Exception:
                partial.unlink(missing_ok=True)
                shutil.rmtree(partial_root, ignore_errors=True)
                raise

        check_task_pause(job_id, "archive", spec)
        if verification_mode == "full":
            publish(
                "running",
                write_completed_at=now(),
                completed_files=len(results),
                total_files=len(requested),
                phase="pending-auto-verify",
                current_file=None,
                current_bytes=0,
                current_size=0,
                processed_bytes=processed_bytes,
                total_bytes=total_bytes,
                write_status="passed",
                readback_status="pending",
                proof_status="pending",
                quick_verified=all(item["quick_verified"] for item in results),
                full_readback_verified=False,
                physical_media_read_verified=False,
                verified=False,
                pending_auto_verify=True,
                mutation_started=False,
                mutation_committed=True,
            )
        else:
            publish(
                "passed",
                completed_at=now(),
                completed_files=len(results),
                total_files=len(requested),
                phase="completed",
                current_file=None,
                current_bytes=0,
                current_size=0,
                processed_bytes=processed_bytes,
                total_bytes=total_bytes,
                write_status="passed",
                readback_status="not-requested",
                proof_status="not-requested",
                quick_verified=all(item["quick_verified"] for item in results),
                full_readback_verified=False,
                physical_media_read_verified=False,
                verified=False,
                mutation_started=False,
                mutation_committed=True,
            )
    except TaskPauseRequested:
        publish("paused", phase="paused", paused_at=now(), completed_files=len(results),
                total_files=len(requested), current_file=None, current_bytes=0, current_size=0,
                processed_bytes=sum(int(item.get("size", 0)) for item in results), total_bytes=total_bytes,
                write_status="paused", pending_auto_verify=False, mutation_started=False,
                mutation_committed=True, mutation_target=None, requires_manual_review=False,
                message="写入已暂停，当前文件已完整提交；剩余队列保留")
    except Exception as exc:
        if isinstance(exc, ArchiveCapacityExhausted):
            completed = len(results)
            unwritten_names = requested[completed:]
            unwritten_bytes = sum(
                int((file_specs.get(relative) or {}).get("size", 0))
                for relative in unwritten_names
            )
            exhausted_at = now()
            if verification_mode == "full" and completed > 0:
                publish(
                    "running",
                    phase="capacity-exhausted-pending-auto-verify",
                    failed_phase="writing",
                    capacity_exhausted=True,
                    capacity_exhausted_at=exhausted_at,
                    capacity_error=str(exc),
                    capacity_failed_file=exc.archive_name,
                    capacity_failed_index=exc.archive_index,
                    capacity_partial_bytes=exc.partial_bytes,
                    completed_files=completed,
                    total_files=len(requested),
                    verify_target_files=completed,
                    unwritten_files=len(unwritten_names),
                    unwritten_bytes=unwritten_bytes,
                    skipped_files=len(unwritten_names),
                    current_file=None,
                    current_index=completed,
                    current_bytes=0,
                    current_size=0,
                    processed_bytes=processed_bytes,
                    total_bytes=total_bytes,
                    write_status="failed",
                    readback_status="pending",
                    proof_status="pending",
                    quick_verified=all(item["quick_verified"] for item in results),
                    full_readback_verified=False,
                    physical_media_read_verified=False,
                    verified=False,
                    verified_written_files=False,
                    pending_auto_verify=True,
                    mutation_started=False,
                    mutation_committed=True,
                    mutation_target=None,
                    needs_recovery=False,
                    requires_manual_review=False,
                    error=str(exc),
                    message=(
                        f"磁带空间不足，已停止后续写入；正在校验已写入的 {completed} 个文件，"
                        f"其余 {len(unwritten_names)} 个文件保留在暂存区"
                    ),
                )
            else:
                publish(
                    "failed",
                    phase="capacity-exhausted",
                    failed_phase="writing",
                    failed_at=exhausted_at,
                    capacity_exhausted=True,
                    capacity_exhausted_at=exhausted_at,
                    capacity_error=str(exc),
                    capacity_failed_file=exc.archive_name,
                    capacity_failed_index=exc.archive_index,
                    capacity_partial_bytes=exc.partial_bytes,
                    completed_files=completed,
                    total_files=len(requested),
                    verify_target_files=completed,
                    unwritten_files=len(unwritten_names),
                    unwritten_bytes=unwritten_bytes,
                    skipped_files=len(unwritten_names),
                    current_file=None,
                    current_index=completed,
                    current_bytes=0,
                    current_size=0,
                    processed_bytes=processed_bytes,
                    total_bytes=total_bytes,
                    write_status="failed",
                    readback_status="not-requested",
                    proof_status="not-requested",
                    quick_verified=all(item["quick_verified"] for item in results),
                    full_readback_verified=False,
                    physical_media_read_verified=False,
                    verified=False,
                    verified_written_files=False,
                    pending_auto_verify=False,
                    mutation_started=False,
                    mutation_committed=True,
                    mutation_target=None,
                    needs_recovery=False,
                    requires_manual_review=False,
                    error=str(exc),
                    message=(
                        f"磁带空间不足，已停止后续写入；已写入 {completed} 个文件，"
                        f"其余 {len(unwritten_names)} 个文件保留在暂存区"
                    ),
                )
            continue_after_capacity = True
        else:
            continue_after_capacity = False
        if continue_after_capacity:
            pass
        else:
            failed_phase = state_details.get("phase")
            failed_write_status = state_details.get("write_status")
            if failed_write_status in {None, "running", "recovering"}:
                failed_write_status = "failed"
            failed_readback_status = state_details.get("readback_status")
            failed_proof_status = state_details.get("proof_status")
            if verification_mode == "full" and failed_write_status != "passed":
                if failed_readback_status == "pending":
                    failed_readback_status = "blocked"
                if failed_proof_status == "pending":
                    failed_proof_status = "blocked"
            mutation_needs_review = state_details.get("mutation_started") is True
            publish(
                "failed",
                phase="recovery-manual-review" if mutation_needs_review else "failed",
                failed_phase=failed_phase,
                failed_at=now(),
                error=str(exc),
                traceback=traceback.format_exc(),
                completed_files=len(results),
                total_files=len(spec.get("files", [])),
                write_status=failed_write_status,
                readback_status=failed_readback_status,
                proof_status=failed_proof_status,
                needs_recovery=mutation_needs_review,
                requires_manual_review=mutation_needs_review,
            )
            raise
