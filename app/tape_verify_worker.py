#!/usr/bin/env python3
"""Serialized full readback SHA-256 verification for one LTFS queue."""
from __future__ import annotations

from contextlib import contextmanager
import datetime as dt
import fcntl
import hashlib
import json
import mmap
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys
import time
import traceback
from typing import Callable
import uuid

import staging_cleanup
import tape_catalog
import proof_namespace_runtime
import ltfs_physical_read
from staging_paths import (
    open_regular_file_no_follow,
    open_staging_sidecar_no_follow,
    stat_identity,
    staging_sidecar_name,
)

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
_DEFAULT_PROOF_HIDDEN_ROOT = Path("/") / APP_DIR.parts[1] if APP_DIR.is_absolute() and len(APP_DIR.parts) > 1 else Path("/")
PROOF_HIDDEN_ROOT = Path(os.environ.get("TAPE_MONITOR_PROOF_HIDDEN_ROOT", str(_DEFAULT_PROOF_HIDDEN_ROOT)))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
STATE_FILE = Path(os.environ.get("TAPE_MONITOR_VERIFY_STATE", str(JOBS_DIR / "tape-verify.json")))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_LTFS_MOUNT", "/mnt/tape-ltfs"))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
STAGING_DIR = Path(os.environ.get("TAPE_MONITOR_STAGING_DIR", str(APP_DIR / "staging")))
STAGING_OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_STAGING_OPERATION_LOCK", "/run/fnos-tape-staging.lock"))
LTFS_SERVICE = os.environ.get("TAPE_MONITOR_LTFS_SERVICE", "fnos-tape-ltfs.service")
CHUNK = 4 * 1024 * 1024
PROGRESS_PUBLISH_INTERVAL = 1.0
LOCK_HANDOFF_TIMEOUT_SECONDS = 30.0
LOCK_HANDOFF_POLL_SECONDS = 0.05
VERIFY_QUEUE_MAX_FILES = 1000
VERIFY_QUEUE_MAX_PATH_BYTES = 256 * 1024
VERIFY_SPEC_MAX_BYTES = 2 * 1024 * 1024
SIDECAR_MAX_BYTES = 4 * 1024 * 1024
CLEANUP_BINDING_BOUND = "bound"
CLEANUP_BINDING_NOT_APPLICABLE = "not-applicable"
VERIFY_BINDING_JOURNAL_VERSION = 1
READBACK_IO_MODE = "o_direct"
DIRECT_IO_ALIGNMENT = 4096


class TaskPauseRequested(Exception):
    """A user pause at a safe boundary, never a successful verification."""


def task_spec_digest(spec: dict) -> str:
    return hashlib.sha256(json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


def read_task_control(job_id: str, kind: str, spec: dict, *, jobs_dir: Path | None = None) -> dict | None:
    if kind not in {"archive", "verify"} or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id):
        raise ValueError("任务控制标识无效")
    root = JOBS_DIR if jobs_dir is None else jobs_dir
    flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW
    root_fd = os.open(root, flags | os.O_DIRECTORY)
    try:
        try:
            fd = os.open(f"{job_id}.control.json", flags | os.O_NONBLOCK, dir_fd=root_fd)
        except FileNotFoundError:
            return None
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid not in {0, os.geteuid()}
                or stat.S_IMODE(info.st_mode) not in {0o600, 0o640} or info.st_size > 8192):
                raise RuntimeError("任务控制文件不可信")
            payload = os.read(fd, 8193)
            data = json.loads(payload)
        finally:
            os.close(fd)
    finally:
        os.close(root_fd)
    if (not isinstance(data, dict)
        or set(data) != {"schema_version", "job_id", "kind", "spec_sha256", "action", "requested_at"}
        or data["schema_version"] != 1 or data["job_id"] != job_id or data["kind"] != kind
        or data["spec_sha256"] != task_spec_digest(spec) or data["action"] not in {"pause", "run"}
        or type(data["requested_at"]) is not str):
        raise RuntimeError("任务控制与冻结任务不一致")
    return data


def check_task_pause(job_id: str, kind: str, spec: dict) -> None:
    control = read_task_control(job_id, kind, spec)
    if control is not None and control["action"] == "pause":
        raise TaskPauseRequested("用户请求暂停")


def read_resume_checkpoint(job_id: str, kind: str, spec: dict, expected_sha256: str | None, *, jobs_dir: Path | None = None, mount_dir: Path | None = None, checksum_dir: Path | None = None) -> list[dict]:
    """An explicit, hash-bound resume only; never infer recovery from old results."""
    if expected_sha256 is None:
        return []
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise ValueError("继续任务快照摘要无效")
    jobs_root, mount_root, checksum_root = jobs_dir or JOBS_DIR, mount_dir or MOUNT_DIR, checksum_dir or CHECKSUM_DIR
    path = jobs_root / f"{job_id}.resume.json"
    with open_regular_file_no_follow(jobs_root, path.name) as opened:
        stream, info = opened
        if info.st_uid not in {0, os.geteuid()} or stat.S_IMODE(info.st_mode) not in {0o600, 0o640} or info.st_nlink != 1:
            raise RuntimeError("继续任务快照不可信")
        payload = stream.read(16 * 1024 * 1024 + 1)
    if len(payload) > 16 * 1024 * 1024 or hashlib.sha256(payload).hexdigest() != expected_sha256:
        raise RuntimeError("继续任务快照已变化")
    checkpoint = json.loads(payload)
    previous = checkpoint.get("previous_state", {})
    old_spec = checkpoint.get("previous_spec", {})
    if (checkpoint.get("schema_version") != 1 or checkpoint.get("kind") != kind
        or checkpoint.get("job_id") != job_id or checkpoint.get("spec_sha256") != task_spec_digest(spec)
        or previous.get("job_id") != job_id or previous.get("status") != "paused"
        or previous.get("requires_manual_review") is True or old_spec.get("job_id") != job_id):
        raise RuntimeError("继续任务快照与已暂停任务不一致")
    lifecycle_keys = {"media"} if kind == "archive" else {"mount_session_id", "proof_namespace"}
    if {k: v for k, v in spec.items() if k not in lifecycle_keys} != {k: v for k, v in old_spec.items() if k not in lifecycle_keys}:
        raise RuntimeError("继续任务不可更改原队列或文件身份")
    serial = (spec.get("media") or {}).get("media_serial") if kind == "archive" else spec.get("media_serial")
    old_serial = (old_spec.get("media") or {}).get("media_serial") if kind == "archive" else old_spec.get("media_serial")
    if not serial or serial != old_serial or previous.get("media_serial") != serial:
        raise RuntimeError("继续任务介质不匹配")
    results = previous.get("results")
    if not isinstance(results, list):
        raise RuntimeError("已暂停任务结果无效")
    frozen = spec.get("file_specs" if kind == "archive" else "items", [])
    if len(results) > len(frozen) or len({r.get("tape_path") for r in results}) != len(results):
        raise RuntimeError("已完成结果范围无效")
    by_path = {("Archive/" + i["path"] if kind == "archive" else i["tape_path"]): i for i in frozen}
    accepted = []
    for index, result in enumerate(results):
        if result.get("requires_manual_review") is True:
            raise RuntimeError("已有结果需要人工复核")
        path = result.get("tape_path")
        item = by_path.get(path)
        if item is None:
            raise RuntimeError("已完成文件不属于原队列")
        if kind == "archive":
            if (path != "Archive/" + frozen[index]["path"] or result.get("write_status") != "passed"
                or result.get("archive_job_id") != job_id or result.get("archive_generation_id") != f"{job_id}:{index + 1}"
                or result.get("size") != item["size"] or result.get("sha256") != item["sha256"]
                or result.get("quick_verified") is not True or previous.get("mutation_started") is True):
                raise RuntimeError("已写入文件没有完整提交证据")
        elif not (result.get("status") == "passed" and result.get("verified") is True
                  and result.get("full_readback_verified") is True and result.get("readback_status") == "passed"
                  and result.get("actual_size") == item["size"] and result.get("readback_sha256") == item["sha256"]):
            continue  # Failed/incomplete files always start a new whole-file read.
        record = tape_catalog.read_json(tape_catalog.media_record_path(serial, path, checksum_root))
        if not record or record.get("catalog_state") != "present" or record.get("size") != item["size"] or record.get("sha256") != item["sha256"]:
            raise RuntimeError("已完成文件的磁带账本已变化")
        if kind == "archive":
            if staging_cleanup.archive_generation_fingerprint(record) != staging_cleanup.archive_generation_fingerprint(result):
                raise RuntimeError("已写入文件归档代次已变化")
        elif (item.get("generation_fingerprint") != staging_cleanup.archive_generation_fingerprint(record)
              or (record.get("last_verification") or {}).get("job_id") != job_id
              or (record.get("last_verification") or {}).get("readback_status") != "passed"
              or (record.get("last_verification") or {}).get("readback_sha256") != item["sha256"]):
            raise RuntimeError("已回读文件的校验记录已变化")
        with open_regular_file_no_follow(mount_root, path) as opened:
            if opened[1].st_size != item["size"]:
                raise RuntimeError("已完成磁带文件大小已变化")
        accepted.append(result)
    return accepted


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def require_proof_namespace_runtime(expected: dict) -> proof_namespace_runtime.KeeperGuard:
    readonly_flag = getattr(os, "ST_RDONLY", 1)
    if not os.statvfs(MOUNT_DIR).f_flag & readonly_flag:
        raise RuntimeError("proof namespace tape mount is not read-only")
    required_status_fields = {"Groups", "CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb", "NoNewPrivs"}
    capability_fields = ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb")
    fields = {}
    with open("/proc/self/status", "r", encoding="utf-8") as stream:
        for line in stream:
            key, separator, value = line.partition(":")
            if not separator or key not in required_status_fields:
                continue
            if key in fields:
                raise RuntimeError("verification worker proc status contains duplicate required field")
            fields[key] = value.strip()
    if set(fields) != required_status_fields:
        raise RuntimeError("verification worker proc status required fields are missing")
    if any(fields[key] != "0000000000000000" for key in capability_fields):
        raise RuntimeError("verification worker capabilities were not dropped")
    if fields["NoNewPrivs"] != "1":
        raise RuntimeError("verification worker lacks no-new-privileges")
    groups = fields["Groups"]
    if groups and re.fullmatch(r"[0-9]+(?:[ \t]+[0-9]+)*", groups) is None:
        raise RuntimeError("verification worker supplementary groups are malformed")
    return proof_namespace_runtime.KeeperGuard(
        expected,
        mount_session_id=expected["mount_session_id"],
        mount_dir=MOUNT_DIR,
        writable_paths=(STAGING_DIR, JOBS_DIR, CHECKSUM_DIR, OPERATION_LOCK, STAGING_OPERATION_LOCK),
        ltfs_unit=LTFS_SERVICE,
        app_dir=APP_DIR,
        hidden_root=PROOF_HIDDEN_ROOT,
    )


def atomic_json(path: Path, data: dict) -> None:
    configured_parent = Path(os.path.abspath(os.fspath(JOBS_DIR)))
    tape_catalog.durable_mkdir(configured_parent)
    expected_parent = configured_parent.resolve(strict=True)
    if path.parent.resolve(strict=True) != expected_parent:
        raise RuntimeError("verification state path is outside the controlled jobs directory")
    lease = proof_namespace_runtime.PathBindingLease(expected_parent)
    parent_fd = lease.fileno()
    temp_name = f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    descriptor = None
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(temp_name, flags, 0o640, dir_fd=parent_fd)
        with os.fdopen(descriptor, "w", encoding="utf-8", closefd=False) as stream:
            json.dump(data, stream, ensure_ascii=False, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fchmod(descriptor, 0o640)
            os.fsync(descriptor)
        lease.require_live()
        os.replace(temp_name, path.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        os.fsync(parent_fd)
        published = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        written = os.fstat(descriptor)
        if (
            not stat.S_ISREG(published.st_mode)
            or published.st_nlink != 1
            or (published.st_dev, published.st_ino) != (written.st_dev, written.st_ino)
        ):
            raise RuntimeError("published verification state identity is invalid")
        lease.require_live()
    except BaseException:
        try:
            os.unlink(temp_name, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        raise
    finally:
        if descriptor is not None:
            os.close(descriptor)
        lease.close()


def remove_controlled_file(path: Path) -> None:
    configured_parent = Path(os.path.abspath(os.fspath(JOBS_DIR)))
    expected_parent = configured_parent.resolve(strict=True)
    if path.parent.resolve(strict=True) != expected_parent:
        raise RuntimeError("verification journal path is outside the controlled jobs directory")
    lease = proof_namespace_runtime.PathBindingLease(expected_parent)
    try:
        parent_fd = lease.fileno()
        info = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise RuntimeError("verification journal identity is invalid")
        lease.require_live()
        os.unlink(path.name, dir_fd=parent_fd)
        os.fsync(parent_fd)
        lease.require_live()
    finally:
        lease.close()


def safe_target(mountpoint: Path, relative_path: str) -> Path:
    relative = tape_catalog.safe_tape_path(relative_path)
    return Path(mountpoint).joinpath(*Path(relative).parts)


def verify_file(
    path: Path,
    expected_size: int,
    expected_sha256: str,
    progress: Callable[[int], None] | None = None,
) -> dict:
    """兼容单路径调用；最终文件仍通过 O_NOFOLLOW 打开。"""
    with open_regular_file_no_follow(path.parent, path.name) as opened:
        return verify_opened_file(opened, expected_size, expected_sha256, progress)


def verify_opened_file(
    opened,
    expected_size: int,
    expected_sha256: str,
    progress: Callable[[int], None] | None = None,
) -> dict:
    expected_size = int(expected_size)
    expected_hash = tape_catalog.safe_sha256(expected_sha256)
    stream, initial_info = opened
    actual_size = initial_info.st_size
    if actual_size != expected_size:
        return {
            "status": "failed",
            "readback_status": "failed",
            "verified": False,
            "error": "磁带文件大小与校验目录记录不一致",
            "expected_size": expected_size,
            "actual_size": actual_size,
            "expected_sha256": expected_hash,
            "readback_sha256": None,
        }
    digest = hashlib.sha256()
    total = 0
    while True:
        chunk = stream.read(CHUNK)
        if not chunk:
            break
        digest.update(chunk)
        total += len(chunk)
        if progress:
            progress(total)
    final_info = os.fstat(stream.fileno())
    unchanged = stat_identity(final_info) == stat_identity(initial_info)
    readback = digest.hexdigest()
    verified = unchanged and total == expected_size and readback == expected_hash
    return {
        "status": "passed" if verified else "failed",
        "readback_status": "passed" if verified else "failed",
        "verified": verified,
        "error": None if verified else (
            "完整回读期间磁带文件发生变化" if not unchanged
            else "完整回读 SHA-256 与校验目录记录不一致"
        ),
        "expected_size": expected_size,
        "actual_size": total,
        "expected_sha256": expected_hash,
        "readback_sha256": readback,
    }


@contextmanager
def open_regular_file_direct_no_follow(root: Path, relative_path: str):
    """Open a regular file beneath root with dir_fd, O_NOFOLLOW and O_DIRECT."""
    direct_flag = getattr(os, "O_DIRECT", None)
    if type(direct_flag) is not int or direct_flag <= 0 or not hasattr(os, "readv"):
        raise RuntimeError("当前系统不支持必需的 O_DIRECT 完整回读")
    relative = PurePosixPath(tape_catalog.safe_tape_path(relative_path))
    directory_flags = (
        os.O_RDONLY
        | os.O_DIRECTORY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    file_flags = (
        os.O_RDONLY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NONBLOCK", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | direct_flag
    )
    directory_fd = os.open(Path(root), directory_flags)
    file_fd = -1
    try:
        for component in relative.parts[:-1]:
            next_fd = os.open(component, directory_flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        file_fd = os.open(relative.parts[-1], file_flags, dir_fd=directory_fd)
        info = os.fstat(file_fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("磁带回读目标不是单链接普通文件")
        live_flags = fcntl.fcntl(file_fd, fcntl.F_GETFL)
        if not live_flags & direct_flag:
            raise RuntimeError("磁带回读文件描述符未保持 O_DIRECT")
        yield file_fd, info
    finally:
        if file_fd >= 0:
            os.close(file_fd)
        os.close(directory_fd)


def verify_direct_fd(
    file_fd: int,
    initial_info: os.stat_result,
    expected_size: int,
    expected_sha256: str,
    progress: Callable[[int], None] | None = None,
    liveness: Callable[[], None] | None = None,
    post_read: Callable[[], None] | None = None,
) -> dict:
    """Hash a file through an aligned anonymous mmap and os.readv/O_DIRECT."""
    direct_flag = getattr(os, "O_DIRECT", None)
    if (
        type(direct_flag) is not int
        or direct_flag <= 0
        or not fcntl.fcntl(file_fd, fcntl.F_GETFL) & direct_flag
    ):
        raise RuntimeError("完整回读文件描述符不是 O_DIRECT")
    expected_size = int(expected_size)
    expected_hash = tape_catalog.safe_sha256(expected_sha256)
    actual_size = int(initial_info.st_size)
    base = {
        "readback_io_mode": READBACK_IO_MODE,
        "expected_size": expected_size,
        "actual_size": actual_size,
        "expected_sha256": expected_hash,
        "readback_sha256": None,
    }
    if actual_size != expected_size:
        if post_read is not None:
            post_read()
        if liveness is not None:
            liveness()
        return {
            **base,
            "status": "failed",
            "readback_status": "failed",
            "verified": False,
            "error": "磁带文件大小与校验目录记录不一致",
        }
    if CHUNK % DIRECT_IO_ALIGNMENT:
        raise RuntimeError("O_DIRECT 回读块大小未对齐")
    digest = hashlib.sha256()
    total = 0
    buffer = mmap.mmap(-1, CHUNK)
    view = memoryview(buffer)
    try:
        while total < actual_size:
            if liveness is not None:
                liveness()
            remaining = actual_size - total
            requested = min(CHUNK, ((remaining + DIRECT_IO_ALIGNMENT - 1) // DIRECT_IO_ALIGNMENT) * DIRECT_IO_ALIGNMENT)
            count = os.readv(file_fd, [view[:requested]])
            if count <= 0:
                break
            digest.update(view[:count])
            total += count
            if progress is not None:
                progress(total)
        # The physical-counter post-snapshot must be the first operation after
        # the payload byte loop; file identity and KeeperGuard are rechecked
        # immediately after this callback returns.
        if post_read is not None:
            post_read()
        if liveness is not None:
            liveness()
    finally:
        view.release()
        buffer.close()
    final_info = os.fstat(file_fd)
    unchanged = stat_identity(final_info) == stat_identity(initial_info)
    readback = digest.hexdigest()
    verified = unchanged and total == expected_size and readback == expected_hash
    if not unchanged:
        error = "完整回读期间磁带文件发生变化"
    elif total != expected_size:
        error = "O_DIRECT 完整回读提前结束"
    elif readback != expected_hash:
        error = "完整回读 SHA-256 与校验目录记录不一致"
    else:
        error = None
    return {
        **base,
        "status": "passed" if verified else "failed",
        "readback_status": "passed" if verified else "failed",
        "verified": verified,
        "error": error,
        "actual_size": total,
        "readback_sha256": readback,
    }


def verify_tape_file(
    mountpoint: Path,
    relative_path: str,
    expected_size: int,
    expected_sha256: str,
    progress: Callable[[int], None] | None = None,
    *,
    proof_record: dict | None = None,
    media_serial: str | None = None,
    mount_session_id: str | None = None,
    proof_namespace: dict | None = None,
    keeper_guard=None,
    verification_job_id: str | None = None,
) -> dict:
    """Securely O_DIRECT-read one LTFS file and optionally mint a proof.

    Supplying ``proof_record`` is an all-or-nothing contract: a validated proof
    namespace and a live KeeperGuard are required before any byte is read. A
    writable worker may call this without proof arguments for crash recovery,
    but that result can never contain a cleanup proof.
    """
    relative = tape_catalog.safe_tape_path(relative_path)
    proof_requested = proof_record is not None
    proof_arguments = (
        media_serial,
        mount_session_id,
        proof_namespace,
        keeper_guard,
        verification_job_id,
    )
    frozen_namespace = None
    if proof_requested:
        if not isinstance(proof_record, dict):
            raise ValueError("清理证明 catalog 记录无效")
        safe_media = tape_catalog.safe_media_serial(str(media_serial or ""))
        safe_mount_session = str(mount_session_id or "")
        if not re.fullmatch(r"[0-9a-f]{64}", safe_mount_session):
            raise ValueError("清理证明挂载会话无效")
        frozen_namespace = staging_cleanup.strict_proof_namespace(
            proof_namespace,
            safe_mount_session,
        )
        if keeper_guard is None or not callable(getattr(keeper_guard, "require_live", None)):
            raise ValueError("生成清理证明必须提供 KeeperGuard")
        if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", str(verification_job_id or "")):
            raise ValueError("清理证明回读任务标识无效")
        keeper_guard.require_live()
        current_namespace = staging_cleanup.linux_mount_namespace_identity()
        expected_namespace = (
            frozen_namespace["mount_namespace_dev"],
            frozen_namespace["mount_namespace_ino"],
        )
        if current_namespace != expected_namespace:
            raise RuntimeError("回读 worker 不在绑定的只读 proof namespace 中")
    elif any(value is not None for value in proof_arguments):
        raise ValueError("未提供 proof_record 时禁止传入清理证明上下文")

    root_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    root_fd = os.open(mountpoint, root_flags)
    physical_read_evidence = None
    physical_read_evidence_error = None
    try:
        root_identity = staging_cleanup.StrictIdentity.from_stat(os.fstat(root_fd))
        root_mount_id = staging_cleanup.linux_mount_id(root_fd) if proof_requested else None
        if proof_requested:
            keeper_guard.require_live()
        with open_regular_file_direct_no_follow(mountpoint, relative) as opened:
            file_fd, initial_info = opened
            target_mount_id = staging_cleanup.linux_mount_id(file_fd) if proof_requested else None
            if proof_requested:
                keeper_guard.require_live()
            direct_flag = getattr(os, "O_DIRECT", None)
            direct_io_confirmed = bool(
                type(direct_flag) is int
                and direct_flag > 0
                and fcntl.fcntl(file_fd, fcntl.F_GETFL) & direct_flag
            )
            # LP1B sampling describes where the bytes came from, independently
            # of whether this read is allowed to mint a cleanup proof.  Manual
            # full reads (which have no frozen archive generation) must not be
            # reported as physical-media reads merely because their O_DIRECT
            # SHA matched.  All production callers hold the tape operation lock
            # around this function, so the before/after counter window remains
            # exclusive even when ``proof_record`` is absent.
            counter_before = None
            if int(expected_size) <= 0:
                physical_read_evidence_error = "零字节文件不支持 O_DIRECT 完整回读"
            else:
                try:
                    counter_before = ltfs_physical_read.capture_read_counter_snapshot(root_fd)
                except Exception as exc:
                    physical_read_evidence_error = str(exc)

            def capture_counter_after_read() -> None:
                nonlocal physical_read_evidence, physical_read_evidence_error
                if counter_before is None:
                    return
                try:
                    counter_after = ltfs_physical_read.capture_read_counter_snapshot(root_fd)
                    physical_read_evidence = ltfs_physical_read.make_physical_read_evidence(
                        counter_before,
                        counter_after,
                        int(expected_size),
                        direct_io_confirmed=direct_io_confirmed,
                    )
                except Exception as exc:
                    physical_read_evidence_error = str(exc)

            result = verify_direct_fd(
                file_fd,
                initial_info,
                expected_size,
                expected_sha256,
                progress,
                keeper_guard.require_live if proof_requested else None,
                capture_counter_after_read,
            )
            final_info = os.fstat(file_fd)
    finally:
        os.close(root_fd)
    # Product-state semantics are deliberately layered:
    # - full_readback_verified/readback_status describe the complete O_DIRECT
    #   byte count + SHA result;
    # - LP1B remains diagnostic only.  O_DIRECT bypasses the OS page cache, but
    #   neither LP1B deltas nor O_DIRECT prove that every returned byte bypassed
    #   drive/object cache.  Therefore physical_media_read_verified is always
    #   false while cleanup-proof issuance is disabled.
    # A counter failure must never erase a completed logical read, nor may any
    # counter result be promoted into cleanup authority.
    final_target_identity = staging_cleanup.StrictIdentity.from_stat(final_info)
    logical_readback_verified = (
        result.get("status") == "passed" and result.get("verified") is True
    )
    result.update({
        "verification_mode": "full",
        "readback_io_mode": READBACK_IO_MODE,
        # LP1B is retained only as a diagnostic.  The v4 cleanup assurance is
        # the exact O_DIRECT byte-count/SHA-256 result and makes no physical
        # medium provenance claim.
        "physical_media_read_verified": False,
        "physical_read_evidence": physical_read_evidence,
        "physical_read_evidence_error": physical_read_evidence_error,
        "quick_verified": final_info.st_size == expected_size,
        "full_readback_verified": logical_readback_verified,
        "stat_size": final_info.st_size,
        "stat_mtime_ns": final_info.st_mtime_ns,
        # Private hand-off evidence for the writable archive worker's
        # post-rename crash recovery.  The normal verify worker removes this
        # before catalog/state publication.
        "_target_identity": final_target_identity.as_dict(),
        "proof_status": (
            "pending" if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED and proof_requested
            else "not-authorized"
        ),
    })
    if (
        staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
        and result.get("status") == "passed"
        and result.get("verified") is True
        and proof_requested
    ):
        try:
            keeper_guard.require_live()
            if staging_cleanup.linux_mount_namespace_identity() != (
                frozen_namespace["mount_namespace_dev"],
                frozen_namespace["mount_namespace_ino"],
            ):
                raise RuntimeError("生成证明前 proof namespace 身份发生变化")
            final_identity = staging_cleanup.StrictIdentity.from_stat(final_info)
            proof_context = {
                "mount_session_id": str(mount_session_id or ""),
                "current_proof_namespace": frozen_namespace,
                "root_mount_id": root_mount_id,
                "target_mount_id": target_mount_id,
                "mount_root_identity": root_identity.as_dict(),
                "target_identity": final_identity.as_dict(),
            }
            cleanup_proof = staging_cleanup.make_readback_proof(
                record=proof_record,
                media_serial=str(media_serial or ""),
                tape_path=relative,
                mount_session_id=str(mount_session_id or ""),
                proof_namespace=frozen_namespace,
                root_mount_id=root_mount_id,
                target_mount_id=target_mount_id,
                mount_root_identity=root_identity,
                target_identity=final_identity,
                readback_sha256=str(result.get("readback_sha256") or ""),
                read_size=int(result.get("actual_size", -1)),
                readback_io_mode=READBACK_IO_MODE,
                physical_read_evidence=physical_read_evidence,
                keeper_guard=keeper_guard,
                verification_job_id=str(verification_job_id or ""),
                verified_at=now(),
            )
            keeper_guard.require_live()
            result["_cleanup_proof_context"] = proof_context
            result["cleanup_proof"] = cleanup_proof
            result["proof_status"] = "passed"
        except Exception as exc:
            # Preserve the successful logical read as evidence, but fail the
            # overall item closed because no cleanup authorization exists.
            result.update({
                "status": "failed",
                "verified": False,
                "proof_status": "failed",
                "proof_error": str(exc),
                "error": f"O_DIRECT 完整回读已通过，但清理证明生成失败：{exc}",
            })
            result.pop("cleanup_proof", None)
            result.pop("_cleanup_proof_context", None)
    elif staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED and proof_requested:
        result["proof_status"] = "not-created"
    elif not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        result.update({
            "proof_status": "not-authorized",
            "physical_media_read_verified": False,
            "proof_notice": staging_cleanup.CLEANUP_PROOF_DISABLED_REASON,
        })
        result.pop("cleanup_proof", None)
        result.pop("_cleanup_proof_context", None)
    return result


def verification_items(spec: dict) -> list[dict]:
    """Validate the immutable queue while accepting the former one-file spec."""
    raw_items = spec.get("items")
    legacy = raw_items is None
    if raw_items is None:
        raw_items = [{
            "tape_path": spec.get("tape_path"),
            "size": spec.get("size"),
            "sha256": spec.get("sha256"),
        }]
    if not isinstance(raw_items, list) or not raw_items:
        raise ValueError("verification queue is empty")
    if len(raw_items) > VERIFY_QUEUE_MAX_FILES:
        raise ValueError("verification queue has too many files")
    items = []
    seen = set()
    total_path_bytes = 0
    for raw in raw_items:
        expected_keys = (
            {"tape_path", "size", "sha256"}
            if legacy
            else {
                "tape_path", "size", "sha256", "generation_fingerprint",
                "cleanup_binding_required", "cleanup_binding",
            }
        )
        if not isinstance(raw, dict) or set(raw) != expected_keys:
            raise ValueError("invalid verification queue item")
        if not isinstance(raw.get("tape_path"), str):
            raise ValueError("invalid verification queue path")
        tape_path = tape_catalog.safe_tape_path(raw["tape_path"])
        if tape_path in seen:
            raise ValueError("duplicate verification queue path")
        seen.add(tape_path)
        total_path_bytes += len(tape_path.encode("utf-8"))
        if total_path_bytes > VERIFY_QUEUE_MAX_PATH_BYTES:
            raise ValueError("verification queue paths are too large")
        expected_size = raw.get("size")
        if type(expected_size) is not int or expected_size < 0:
            raise ValueError("invalid expected size")
        raw_generation = raw.get("generation_fingerprint")
        if raw_generation is not None and (
            not isinstance(raw_generation, str)
            or not re.fullmatch(r"[0-9a-f]{64}", raw_generation)
        ):
            raise ValueError("invalid archive generation fingerprint")
        cleanup_binding_required = raw.get("cleanup_binding_required", False)
        if type(cleanup_binding_required) is not bool:
            raise ValueError("invalid cleanup binding requirement")
        cleanup_binding = raw.get("cleanup_binding")
        if cleanup_binding_required:
            if not isinstance(cleanup_binding, dict) or set(cleanup_binding) != {
                "staging_name", "staging_identity", "sidecar_identity", "sidecar_sha256",
            }:
                raise ValueError("required cleanup binding snapshot is incomplete")
            relative = staging_cleanup.canonical_staging_path(cleanup_binding.get("staging_name"))
            if tape_path != f"Archive/{relative}":
                raise ValueError("cleanup binding path does not match tape path")
            staging_cleanup.StrictIdentity.from_mapping(cleanup_binding.get("staging_identity"))
            staging_cleanup.StrictIdentity.from_mapping(cleanup_binding.get("sidecar_identity"))
            tape_catalog.safe_sha256(cleanup_binding.get("sidecar_sha256"))
        elif cleanup_binding is not None:
            raise ValueError("optional cleanup binding snapshot must be null")
        if not isinstance(raw.get("sha256"), str):
            raise ValueError("invalid expected SHA-256")
        items.append({
            "tape_path": tape_path,
            "size": expected_size,
            "sha256": tape_catalog.safe_sha256(raw.get("sha256")),
            "generation_fingerprint": raw_generation,
            "cleanup_binding_required": cleanup_binding_required,
            "cleanup_binding": cleanup_binding,
        })
    return items


def read_verification_spec(raw_spec_path: str, expected_sha256: str | None = None) -> tuple[dict, str]:
    spec_path = Path(raw_spec_path)
    jobs_dir = JOBS_DIR.absolute()
    if not spec_path.is_absolute() or spec_path.parent.absolute() != jobs_dir:
        raise ValueError("verification spec path is outside jobs directory")
    directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0)
    directory_flags |= getattr(os, "O_NOFOLLOW", 0)
    directory_fd = os.open(jobs_dir, directory_flags)
    try:
        file_flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        file_fd = os.open(spec_path.name, file_flags, dir_fd=directory_fd)
        try:
            info = os.fstat(file_fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("verification spec is not a regular file")
            if info.st_uid not in {0, os.geteuid()} or info.st_mode & 0o022:
                raise ValueError("verification spec owner or mode is not trusted")
            chunks = []
            total = 0
            while True:
                chunk = os.read(file_fd, min(65536, VERIFY_SPEC_MAX_BYTES + 1 - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                if total > VERIFY_SPEC_MAX_BYTES:
                    raise ValueError("verification spec is too large")
        finally:
            os.close(file_fd)
    finally:
        os.close(directory_fd)
    payload = b"".join(chunks)
    digest = hashlib.sha256(payload).hexdigest()
    if expected_sha256 is not None:
        if not re.fullmatch(r"[0-9a-f]{64}", str(expected_sha256)) or digest != expected_sha256:
            raise ValueError("verification spec digest mismatch")
    return json.loads(payload.decode("utf-8")), spec_path.name


def open_operation_lock():
    return tape_catalog.FileLockLease(OPERATION_LOCK, mode=0o660)


def acquire_handoff_lock(lock, keeper_guard) -> bool:
    deadline = time.monotonic() + LOCK_HANDOFF_TIMEOUT_SECONDS
    while True:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock.require_live()
            return True
        except BlockingIOError:
            keeper_guard.require_live()
            lock.require_live()
            if time.monotonic() >= deadline:
                return False
            time.sleep(LOCK_HANDOFF_POLL_SECONDS)


def _write_sidecar_bytes_atomic(
    relative_path: str,
    payload: bytes,
    expected_identity: staging_cleanup.StrictIdentity,
) -> None:
    relative = PurePosixPath(staging_cleanup.canonical_staging_path(relative_path))
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    parent_fd = os.open(STAGING_DIR, directory_flags)
    try:
        for component in relative.parts[:-1]:
            child_fd = os.open(component, directory_flags, dir_fd=parent_fd)
            os.close(parent_fd)
            parent_fd = child_fd
    except Exception:
        os.close(parent_fd)
        raise
    sidecar_name = staging_sidecar_name(relative_path)
    temp_name = f".{sidecar_name}.{os.getpid()}.{os.urandom(6).hex()}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(temp_name, flags, 0o640, dir_fd=parent_fd)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("staging sidecar write was incomplete")
            view = view[written:]
        # FnOS may apply a permissive default ACL/mode to a newly created file
        # even though os.open requested 0640.  Converge the inode itself before
        # making it visible; cleanup scanners intentionally reject group/world
        # writable sidecars.
        os.fchmod(fd, 0o640)
        os.fsync(fd)
    except Exception:
        try:
            try:
                os.unlink(temp_name, dir_fd=parent_fd)
            except FileNotFoundError:
                pass
        finally:
            os.close(fd)
            os.close(parent_fd)
        raise
    else:
        os.close(fd)
    try:
        current = staging_cleanup.StrictIdentity.from_stat(
            os.stat(sidecar_name, dir_fd=parent_fd, follow_symlinks=False)
        )
    except Exception:
        try:
            os.unlink(temp_name, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        os.close(parent_fd)
        raise
    if current != expected_identity:
        os.unlink(temp_name, dir_fd=parent_fd)
        os.close(parent_fd)
        raise RuntimeError("staging sidecar changed before cleanup-proof binding")
    try:
        os.rename(temp_name, sidecar_name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)


def _write_sidecar_atomic(
    relative_path: str,
    metadata: dict,
    expected_identity: staging_cleanup.StrictIdentity,
) -> None:
    payload = (json.dumps(metadata, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    _write_sidecar_bytes_atomic(relative_path, payload, expected_identity)


def _restore_sidecar_after_failed_binding(
    relative_path: str,
    original_payload: bytes,
    candidate_metadata: dict,
) -> None:
    candidate_payload = (
        json.dumps(candidate_metadata, ensure_ascii=False, indent=2) + "\n"
    ).encode("utf-8")
    with open_staging_sidecar_no_follow(STAGING_DIR, relative_path) as opened:
        stream, info = opened
        current_identity = staging_cleanup.StrictIdentity.from_stat(info)
        current_payload = stream.read(SIDECAR_MAX_BYTES + 1)
    if current_payload == original_payload:
        return
    if current_payload != candidate_payload:
        raise RuntimeError("staging sidecar changed during failed binding rollback")
    _write_sidecar_bytes_atomic(relative_path, original_payload, current_identity)


def bind_staging_sidecar_to_cleanup_proof(
    record: dict,
    proof: dict,
    expected_binding: dict | None = None,
) -> str:
    """Bind a successful current-generation proof to an exact staging sidecar, if present."""
    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        raise RuntimeError(staging_cleanup.CLEANUP_PROOF_DISABLED_REASON)
    try:
        if (
            not staging_cleanup.validate_readback_proof_binding(
                record,
                proof,
                media_serial=str(record.get("media_serial") or ""),
                tape_path=str(record.get("tape_path") or ""),
            )
        ):
            raise ValueError("cleanup proof does not match the catalog generation")
    except (AttributeError, TypeError, ValueError) as exc:
        raise RuntimeError("拒绝绑定与当前 O_DIRECT 完整回读代际不一致的清理证明") from exc
    tape_path = staging_cleanup.canonical_tape_path(record.get("tape_path"))
    if not tape_path.startswith("Archive/"):
        return CLEANUP_BINDING_NOT_APPLICABLE
    relative = staging_cleanup.canonical_staging_path(tape_path[len("Archive/"):])
    if tape_path != f"Archive/{relative}":
        return CLEANUP_BINDING_NOT_APPLICABLE
    lock = tape_catalog.FileLockLease(STAGING_OPERATION_LOCK, mode=0o660)
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        lock.require_live()
        try:
            with open_regular_file_no_follow(STAGING_DIR, relative) as payload_opened, \
                 open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
                payload_identity = staging_cleanup.StrictIdentity.from_stat(payload_opened[1])
                sidecar_stream, sidecar_info = sidecar_opened
                sidecar_identity = staging_cleanup.StrictIdentity.from_stat(sidecar_info)
                raw = sidecar_stream.read(SIDECAR_MAX_BYTES + 1)
        except (FileNotFoundError, NotADirectoryError):
            return CLEANUP_BINDING_NOT_APPLICABLE
        if len(raw) > SIDECAR_MAX_BYTES:
            raise RuntimeError("staging sidecar exceeds safety limit")
        metadata = json.loads(raw.decode("utf-8"))
        if not isinstance(metadata, dict):
            raise RuntimeError("staging sidecar schema is invalid")
        if expected_binding is not None:
            expected_relative = staging_cleanup.canonical_staging_path(
                expected_binding.get("staging_name")
            )
            expected_payload = staging_cleanup.StrictIdentity.from_mapping(
                expected_binding.get("staging_identity")
            )
            expected_sidecar = staging_cleanup.StrictIdentity.from_mapping(
                expected_binding.get("sidecar_identity")
            )
            if (
                expected_relative != relative
                or payload_identity != expected_payload
                or sidecar_identity != expected_sidecar
                or hashlib.sha256(raw).hexdigest() != expected_binding.get("sidecar_sha256")
            ):
                raise RuntimeError("staging cleanup binding object changed after job admission")
        recorded_relative = metadata.get("staging_relative_path") or metadata.get("relative_path")
        if (
            staging_cleanup.canonical_staging_path(recorded_relative) != relative
            or metadata.get("state") != "archived"
            or staging_cleanup.canonical_tape_path(metadata.get("tape_path") or f"Archive/{relative}") != tape_path
            or metadata.get("archive_generation_id") != record.get("archive_generation_id")
            or type(metadata.get("size")) is not int
            or metadata.get("size") != record.get("size")
            or str(metadata.get("sha256") or "").lower() != record.get("sha256")
        ):
            return CLEANUP_BINDING_NOT_APPLICABLE
        for key, expected in (
            ("stat_dev", payload_identity.dev),
            ("stat_ino", payload_identity.ino),
            ("stat_mtime_ns", payload_identity.mtime_ns),
        ):
            if type(metadata.get(key)) is not int or metadata[key] != expected:
                return CLEANUP_BINDING_NOT_APPLICABLE
        try:
            with open_regular_file_no_follow(STAGING_DIR, relative) as current_opened:
                current_payload = staging_cleanup.StrictIdentity.from_stat(current_opened[1])
        except (FileNotFoundError, NotADirectoryError):
            return CLEANUP_BINDING_NOT_APPLICABLE
        if current_payload != payload_identity:
            raise RuntimeError("staging payload changed before cleanup-proof binding")
        metadata.update({
            "cleanup_schema_version": staging_cleanup.PROOF_VERSION,
            "cleanup_assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
            "cleanup_media_serial": record["media_serial"],
            "cleanup_proof_digest": staging_cleanup.proof_digest(proof),
            "state_label": "已写入磁带并完成 O_DIRECT 完整回读校验",
            "verification_mode": "full",
            "write_status": "passed",
            "readback_status": "passed",
            "proof_status": "passed",
            "readback_io_mode": READBACK_IO_MODE,
            "physical_media_read_verified": False,
            "quick_verified": True,
            "full_readback_verified": True,
            "verified": True,
            "readback_sha256": proof["readback_sha256"],
        })
        lock.require_live()
        tape_catalog.record_staging(metadata, CHECKSUM_DIR)
        try:
            lock.require_live()
            _write_sidecar_atomic(relative, metadata, sidecar_identity)
        except Exception as write_error:
            try:
                _restore_sidecar_after_failed_binding(relative, raw, metadata)
            except Exception as rollback_error:
                raise RuntimeError(
                    "staging sidecar binding failed and rollback could not be completed"
                ) from rollback_error
            raise write_error
        lock.require_live()
        return CLEANUP_BINDING_BOUND
    finally:
        try:
            lock.require_live()
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()


def revoke_staging_sidecar_cleanup_proof(record: dict, proof: dict) -> None:
    """Remove only the exact proof just bound when media-catalog commit is uncertain."""
    tape_path = staging_cleanup.canonical_tape_path(record.get("tape_path"))
    if not tape_path.startswith("Archive/"):
        raise RuntimeError("cannot revoke cleanup proof for a non-archive target")
    relative = staging_cleanup.canonical_staging_path(tape_path[len("Archive/"):])
    expected_digest = staging_cleanup.proof_digest(proof)
    lock = tape_catalog.FileLockLease(STAGING_OPERATION_LOCK, mode=0o660)
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        lock.require_live()
        with open_staging_sidecar_no_follow(STAGING_DIR, relative) as opened:
            stream, info = opened
            identity = staging_cleanup.StrictIdentity.from_stat(info)
            raw = stream.read(SIDECAR_MAX_BYTES + 1)
        if len(raw) > SIDECAR_MAX_BYTES:
            raise RuntimeError("staging sidecar exceeds safety limit during proof rollback")
        metadata = json.loads(raw.decode("utf-8"))
        if not isinstance(metadata, dict):
            raise RuntimeError("staging sidecar schema is invalid during proof rollback")
        cleanup_fields = (
            metadata.get("cleanup_schema_version"),
            metadata.get("cleanup_assurance"),
            metadata.get("cleanup_media_serial"),
            metadata.get("cleanup_proof_digest"),
        )
        if cleanup_fields == (None, None, None, None):
            return
        if (
            cleanup_fields != (
                staging_cleanup.PROOF_VERSION,
                staging_cleanup.CLEANUP_PROOF_ASSURANCE,
                record.get("media_serial"),
                expected_digest,
            )
            or staging_cleanup.canonical_staging_path(
                metadata.get("staging_relative_path") or metadata.get("relative_path")
            ) != relative
            or staging_cleanup.canonical_tape_path(
                metadata.get("tape_path") or f"Archive/{relative}"
            ) != tape_path
            or metadata.get("archive_generation_id") != record.get("archive_generation_id")
            or metadata.get("size") != record.get("size")
            or str(metadata.get("sha256") or "").lower() != record.get("sha256")
        ):
            raise RuntimeError("staging sidecar changed before cleanup-proof rollback")
        for key in (
            "cleanup_schema_version",
            "cleanup_assurance",
            "cleanup_media_serial",
            "cleanup_proof_digest",
            "readback_io_mode",
            "readback_sha256",
            "physical_media_read_verified",
        ):
            metadata.pop(key, None)
        metadata.update({
            "state_label": "已写入磁带，等待重新执行完整回读校验",
            "write_status": "passed",
            "readback_status": "pending",
            "proof_status": "pending",
            "quick_verified": True,
            "full_readback_verified": False,
            "verified": False,
            "physical_media_read_verified": False,
        })
        try:
            lock.require_live()
            _write_sidecar_atomic(relative, metadata, identity)
        except Exception as write_error:
            try:
                with open_staging_sidecar_no_follow(STAGING_DIR, relative) as opened:
                    current_raw = opened[0].read(SIDECAR_MAX_BYTES + 1)
                current = json.loads(current_raw.decode("utf-8"))
                if not isinstance(current, dict) or any(
                    current.get(key) is not None
                    for key in (
                        "cleanup_schema_version",
                        "cleanup_assurance",
                        "cleanup_media_serial",
                        "cleanup_proof_digest",
                    )
                ):
                    raise RuntimeError("cleanup proof remains visible after rollback failure")
            except Exception as verification_error:
                raise RuntimeError("cleanup-proof rollback could not be confirmed") from verification_error
            return
    finally:
        try:
            lock.require_live()
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()


def verification_record_is_fail_closed(record: dict, *, job_id: str, verified_at: str) -> bool:
    last = record.get("last_verification")
    return bool(
        isinstance(last, dict)
        and last.get("job_id") == job_id
        and last.get("verified_at") == verified_at
        and last.get("status") == "failed"
        and last.get("verified") is False
        and record.get("verified") is False
        and record.get("proof_status") in {"failed", "not-created", "not-authorized"}
        and "cleanup_proof" not in record
    )


def main(raw_spec_path: str, expected_spec_sha256: str | None = None, resume_sha256: str | None = None) -> int:
    spec, spec_name = read_verification_spec(raw_spec_path, expected_spec_sha256)
    batch_keys = {
        "job_id", "unit", "created_at", "state_file", "media_serial",
        "mount_session_id", "proof_namespace", "readback_io_mode", "items",
    }
    legacy_keys = {
        "job_id", "unit", "created_at", "state_file", "media_serial",
        "mount_session_id", "proof_namespace", "readback_io_mode", "tape_path", "size", "sha256",
    }
    allowed_spec_keys = set()
    for base in (batch_keys, legacy_keys):
        for keys in (base, base - {"unit"}):
            allowed_spec_keys.add(frozenset(keys))
            allowed_spec_keys.add(frozenset(keys | {"origin_archive_job_id"}))
    if frozenset(spec) not in allowed_spec_keys:
        raise ValueError("verification spec schema is invalid")
    job_id = str(spec.get("job_id") or "")
    if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        raise ValueError("invalid verification job id")
    if spec_name != f"{job_id}.verify.json":
        raise ValueError("verification spec filename does not match job id")
    origin_archive_job_id = spec.get("origin_archive_job_id")
    if origin_archive_job_id is not None and not re.fullmatch(
        r"\d{8}T\d{6}-[0-9a-f]{8}",
        origin_archive_job_id if type(origin_archive_job_id) is str else "",
    ):
        raise ValueError("invalid origin archive job id")
    if spec.get("readback_io_mode") != READBACK_IO_MODE:
        raise ValueError("verification spec requires readback_io_mode=o_direct")
    media_serial = tape_catalog.safe_media_serial(str(spec.get("media_serial") or ""))
    mount_session_id = str(spec.get("mount_session_id") or "")
    if not re.fullmatch(r"[0-9a-f]{64}", mount_session_id):
        raise ValueError("invalid mount session id")
    proof_namespace = staging_cleanup.strict_proof_namespace(
        spec.get("proof_namespace"), mount_session_id,
    )
    keeper_guard = require_proof_namespace_runtime(proof_namespace)
    items = verification_items(spec)
    state_file = Path(str(spec.get("state_file", STATE_FILE))).resolve()
    if state_file != STATE_FILE.resolve():
        raise ValueError("invalid verification state path")
    created_at = str(spec.get("created_at") or now())
    started_at = now()
    total_files = len(items)
    total_bytes = sum(item["size"] for item in items)
    completed_files = 0
    passed_files = 0
    failed_files = 0
    processed_bytes = 0
    results = []
    requires_manual_review = False
    current_item = items[0]
    current_index = 1

    def publish(status: str, phase: str, *, current_bytes: int = 0, **extra) -> None:
        state = {
            "job_id": job_id,
            "unit": spec.get("unit"),
            "status": status,
            "phase": phase,
            "created_at": created_at,
            "started_at": started_at,
            "updated_at": now(),
            "media_serial": media_serial,
            "origin_archive_job_id": origin_archive_job_id,
            "readback_io_mode": READBACK_IO_MODE,
            "readback_status": "running" if phase == "reading" else "pending",
            "proof_status": (
                "pending" if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                else "not-authorized"
            ),
            "physical_media_read_verified": False,
            "tape_path": current_item["tape_path"],
            "current_index": current_index,
            "current_bytes": current_bytes,
            "current_size": current_item["size"],
            "processed_bytes": processed_bytes,
            "total_bytes": total_bytes,
            "total_files": total_files,
            "completed_files": completed_files,
            "passed_files": passed_files,
            "failed_files": failed_files,
            "results": results,
            "pause_supported": True,
            "resume_checkpoint_sha256": resume_sha256,
        }
        state.update(extra)
        atomic_json(state_file, state)

    publish(
        "queued",
        "waiting-for-operation-lock",
        readback_status="pending",
        proof_status=(
            "pending" if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
            else "not-authorized"
        ),
    )
    with open_operation_lock() as lock:
        if not acquire_handoff_lock(lock, keeper_guard):
            publish(
                "failed",
                "operation-lock-busy",
                readback_status="not-started",
                proof_status="not-authorized",
                error="另一个磁带任务正在运行",
            )
            return 2
        try:
            lock.require_live()
            keeper_guard.require_live()
            if not MOUNT_DIR.is_mount():
                raise RuntimeError("LTFS 尚未挂载")
            current = tape_catalog.get_current_media(CHECKSUM_DIR)
            if current.get("media_serial") != media_serial or current.get("present") is False:
                raise RuntimeError("当前挂载介质与校验任务绑定的物理序列号不一致")

            results.extend(read_resume_checkpoint(job_id, "verify", spec, resume_sha256))
            completed_files = passed_files = len(results)
            processed_bytes = sum(item["actual_size"] for item in results)
            finished_paths = {item["tape_path"] for item in results}

            for index, item in enumerate(items, 1):
                lock.require_live()
                if item["tape_path"] in finished_paths:
                    continue
                current_item = item
                current_index = index
                last_publish = [0.0]

                def report(total: int) -> None:
                    check_task_pause(job_id, "verify", spec)
                    keeper_guard.require_live()
                    moment = time.monotonic()
                    if moment - last_publish[0] < PROGRESS_PUBLISH_INTERVAL and total < item["size"]:
                        return
                    publish("running", "reading", current_bytes=total)
                    last_publish[0] = moment

                check_task_pause(job_id, "verify", spec)
                publish("running", "reading")
                verification_started_at = now()
                frozen_generation = item.get("generation_fingerprint")
                catalog_path = tape_catalog.media_record_path(
                    media_serial,
                    item["tape_path"],
                    CHECKSUM_DIR,
                )
                try:
                    if not MOUNT_DIR.is_mount():
                        raise RuntimeError("LTFS 在回读队列运行期间已卸载")
                    current = tape_catalog.get_current_media(CHECKSUM_DIR)
                    if current.get("media_serial") != media_serial or current.get("present") is False:
                        raise RuntimeError("回读队列运行期间物理介质身份发生变化")
                    proof_record = tape_catalog.read_json(catalog_path)
                    if frozen_generation is not None:
                        if staging_cleanup.archive_generation_fingerprint(proof_record) != frozen_generation:
                            raise RuntimeError("回读前 catalog 归档代际已变化")
                    else:
                        proof_record = None
                    proof_kwargs = {}
                    if proof_record is not None:
                        proof_kwargs = {
                            "proof_record": proof_record,
                            "media_serial": media_serial,
                            "mount_session_id": mount_session_id,
                            "proof_namespace": proof_namespace,
                            "keeper_guard": keeper_guard,
                            "verification_job_id": job_id,
                        }
                    result = verify_tape_file(
                        MOUNT_DIR,
                        item["tape_path"],
                        item["size"],
                        item["sha256"],
                        progress=report,
                        **proof_kwargs,
                    )
                    check_task_pause(job_id, "verify", spec)
                    lock.require_live()
                except TaskPauseRequested:
                    raise
                except Exception as exc:
                    result = {
                        "status": "failed",
                        "readback_status": "failed",
                        "proof_status": "not-authorized",
                        "verified": False,
                        "error": str(exc),
                        "expected_size": item["size"],
                        "actual_size": None,
                        "expected_sha256": item["sha256"],
                        "readback_sha256": None,
                        "readback_io_mode": READBACK_IO_MODE,
                        "full_readback_verified": False,
                        "physical_media_read_verified": False,
                        "physical_read_evidence": None,
                    }
                    print(
                        f"verify item failed: {item['tape_path']}: {type(exc).__name__}: {exc}",
                        file=sys.stderr,
                        flush=True,
                    )
                verified_at = now()
                binding_state = CLEANUP_BINDING_NOT_APPLICABLE
                binding_journal_path = JOBS_DIR / f"{job_id}.verify-binding.json"
                binding_journal_active = False
                binding_compensation_error = None
                cleanup_proof = None
                try:
                    current_record = tape_catalog.read_json(catalog_path)
                    if frozen_generation is not None:
                        if staging_cleanup.archive_generation_fingerprint(current_record) != frozen_generation:
                            raise RuntimeError("回读完成后 catalog 归档代际已变化")
                    cleanup_proof = result.get("cleanup_proof")
                    if result.get("status") == "passed" and isinstance(cleanup_proof, dict):
                        binding_journal = {
                            "journal_version": VERIFY_BINDING_JOURNAL_VERSION,
                            "job_id": job_id,
                            "unit": spec.get("unit"),
                            "media_serial": media_serial,
                            "tape_path": item["tape_path"],
                            "generation_fingerprint": frozen_generation,
                            "cleanup_proof_digest": staging_cleanup.proof_digest(cleanup_proof),
                            "cleanup_binding_digest": hashlib.sha256(
                                json.dumps(
                                    item["cleanup_binding"],
                                    sort_keys=True,
                                    separators=(",", ":"),
                                ).encode("utf-8")
                            ).hexdigest(),
                            "phase": "binding-intent",
                            "created_at": verified_at,
                            "updated_at": now(),
                        }
                        atomic_json(binding_journal_path, binding_journal)
                        binding_journal_active = True
                        binding_call_completed = False
                        try:
                            keeper_guard.require_live()
                            binding_state = bind_staging_sidecar_to_cleanup_proof(
                                current_record,
                                cleanup_proof,
                                item["cleanup_binding"],
                            )
                            binding_call_completed = True
                            if binding_state not in {
                                CLEANUP_BINDING_BOUND,
                                CLEANUP_BINDING_NOT_APPLICABLE,
                            }:
                                raise RuntimeError("暂存清理证明绑定返回了无效状态")
                            if (
                                item["cleanup_binding_required"]
                                and binding_state != CLEANUP_BINDING_BOUND
                            ):
                                raise RuntimeError("当前校验任务要求绑定暂存清理证明，但绑定未完成")
                            if binding_state == CLEANUP_BINDING_BOUND:
                                binding_journal.update({"phase": "sidecar-bound", "updated_at": now()})
                                atomic_json(binding_journal_path, binding_journal)
                            else:
                                remove_controlled_file(binding_journal_path)
                                binding_journal_active = False
                        except Exception as binding_error:
                            if not (
                                binding_call_completed
                                and binding_state == CLEANUP_BINDING_NOT_APPLICABLE
                            ):
                                try:
                                    revoke_staging_sidecar_cleanup_proof(current_record, cleanup_proof)
                                except Exception as revoke_error:
                                    binding_compensation_error = revoke_error
                                    requires_manual_review = True
                                    result["requires_manual_review"] = True
                                    print(
                                        f"cleanup proof sidecar compensation failed: {item['tape_path']}: "
                                        f"{type(revoke_error).__name__}: {revoke_error}",
                                        file=sys.stderr,
                                        flush=True,
                                    )
                            result = {
                                **{
                                    key: value
                                    for key, value in result.items()
                                    if key != "cleanup_proof"
                                },
                                "status": "failed",
                                "verified": False,
                                "proof_status": "failed",
                                "error": "完整回读已通过，但暂存清理证明绑定失败；可重新执行一键校验",
                            }
                            print(
                                f"cleanup proof sidecar binding failed: {item['tape_path']}: "
                                f"{type(binding_error).__name__}: {binding_error}",
                                file=sys.stderr,
                                flush=True,
                            )
                    proof_context = result.pop("_cleanup_proof_context", None)
                    result.pop("_target_identity", None)
                    verification = {
                        **result,
                        "job_id": job_id,
                        "origin_archive_job_id": origin_archive_job_id,
                        "readback_io_mode": READBACK_IO_MODE,
                        "verification_started_at": verification_started_at,
                        "verified_at": verified_at,
                    }
                    keeper_guard.require_live()
                    lock.require_live()
                    tape_catalog.update_verification(
                        media_serial,
                        item["tape_path"],
                        verification,
                        CHECKSUM_DIR,
                        proof_context=proof_context,
                    )
                    if binding_journal_active and binding_compensation_error is None:
                        remove_controlled_file(binding_journal_path)
                        binding_journal_active = False
                except Exception as exc:
                    compensation_errors = (
                        [binding_compensation_error]
                        if binding_compensation_error is not None
                        else []
                    )
                    if binding_state == CLEANUP_BINDING_BOUND:
                        try:
                            revoke_staging_sidecar_cleanup_proof(current_record, cleanup_proof)
                        except Exception as revoke_error:
                            compensation_errors.append(revoke_error)
                    failed_verification = {
                        **{
                            key: value
                            for key, value in result.items()
                            if key not in {
                                "cleanup_proof", "_cleanup_proof_context", "_target_identity",
                            }
                        },
                        "status": "failed",
                        "verified": False,
                        "proof_status": "failed",
                        "error": "校验结果提交状态不确定，已撤销本次清理授权",
                        "job_id": job_id,
                        "origin_archive_job_id": origin_archive_job_id,
                        "readback_io_mode": READBACK_IO_MODE,
                        "verification_started_at": verification_started_at,
                        "verified_at": verified_at,
                    }
                    try:
                        lock.require_live()
                        tape_catalog.update_verification(
                            media_serial,
                            item["tape_path"],
                            failed_verification,
                            CHECKSUM_DIR,
                            proof_context=None,
                        )
                    except Exception as compensation_error:
                        try:
                            reconciled = tape_catalog.read_json(catalog_path)
                            if not verification_record_is_fail_closed(
                                reconciled,
                                job_id=job_id,
                                verified_at=verified_at,
                            ):
                                raise RuntimeError("media catalog cleanup authorization remains uncertain")
                        except Exception as reconciliation_error:
                            compensation_errors.extend((compensation_error, reconciliation_error))
                    if not compensation_errors and binding_journal_active:
                        try:
                            remove_controlled_file(binding_journal_path)
                            binding_journal_active = False
                        except Exception as journal_error:
                            compensation_errors.append(journal_error)
                    item_requires_manual_review = bool(compensation_errors)
                    requires_manual_review = requires_manual_review or item_requires_manual_review
                    result = {
                        **failed_verification,
                        "error": f"保存校验结果失败：{exc}",
                        "requires_manual_review": item_requires_manual_review,
                    }
                    print(
                        f"verify catalog update failed: {item['tape_path']}: {type(exc).__name__}: {exc}",
                        file=sys.stderr,
                        flush=True,
                    )

                passed = result.get("status") == "passed" and result.get("verified") is True
                completed_files += 1
                passed_files += int(passed)
                failed_files += int(not passed)
                actual_size = result.get("actual_size")
                if type(actual_size) is int and actual_size > 0:
                    processed_bytes += min(item["size"], actual_size)
                results.append({
                    "tape_path": item["tape_path"],
                    "status": "passed" if passed else "failed",
                    "origin_archive_job_id": origin_archive_job_id,
                    "readback_io_mode": READBACK_IO_MODE,
                    "readback_status": result.get("readback_status"),
                    "proof_status": result.get("proof_status"),
                    "cleanup_assurance": (
                        staging_cleanup.CLEANUP_PROOF_ASSURANCE
                        if result.get("proof_status") == "passed" else None
                    ),
                    "verified": passed,
                    "quick_verified": result.get("quick_verified") is True,
                    "full_readback_verified": result.get("full_readback_verified") is True,
                    "physical_media_read_verified": result.get("physical_media_read_verified") is True,
                    "physical_read_evidence": result.get("physical_read_evidence"),
                    "physical_read_evidence_error": result.get("physical_read_evidence_error"),
                    "verified_at": verified_at,
                    "actual_size": actual_size,
                    "readback_sha256": result.get("readback_sha256"),
                    "proof_error": result.get("proof_error"),
                    "error": result.get("error"),
                    "requires_manual_review": result.get("requires_manual_review") is True,
                })
                publish(
                    "running",
                    "item-completed",
                    current_bytes=item["size"] if passed else max(0, int(actual_size or 0)),
                    readback_status=results[-1]["readback_status"],
                    proof_status=results[-1]["proof_status"],
                    physical_media_read_verified=results[-1]["physical_media_read_verified"],
                )

            check_task_pause(job_id, "verify", spec)
            succeeded = failed_files == 0
            all_readback_passed = bool(results) and all(
                item.get("readback_status") == "passed"
                and item.get("full_readback_verified") is True
                for item in results
            )
            all_physical_reads_verified = bool(results) and all(
                item.get("physical_media_read_verified") is True
                for item in results
            )
            if all(item.get("proof_status") == "not-authorized" for item in results):
                aggregate_proof_status = "not-authorized"
            elif all(item.get("proof_status") == "passed" for item in results):
                aggregate_proof_status = "passed"
            elif any(item.get("proof_status") == "failed" for item in results):
                aggregate_proof_status = "failed"
            else:
                aggregate_proof_status = "not-applicable"
            terminal_at = now()
            message = (
                f"完整回读校验完成：通过 {passed_files} 个文件"
                if succeeded
                else f"完整回读校验完成：通过 {passed_files} 个，失败 {failed_files} 个"
            )
            publish(
                "passed" if succeeded else "failed",
                "completed",
                current_bytes=current_item["size"] if succeeded else max(0, int(results[-1].get("actual_size") or 0)),
                completed_at=terminal_at if succeeded else None,
                failed_at=None if succeeded else terminal_at,
                results=results,
                readback_status="passed" if all_readback_passed else "failed",
                proof_status=aggregate_proof_status,
                quick_verified=all(item.get("quick_verified") is True for item in results),
                full_readback_verified=all_readback_passed,
                physical_media_read_verified=all_physical_reads_verified,
                verified=succeeded,
                requires_manual_review=requires_manual_review,
                message=message,
                error=None if succeeded else "一个或多个文件完整回读校验失败",
            )
            return 0 if succeeded else 1
        except TaskPauseRequested:
            # No partial hash or proof is published for the interrupted item.
            # Already committed results remain immutable; the resume worker
            # skips those and opens every unfinished file from byte zero.
            if not any(result.get("tape_path") == current_item["tape_path"] for result in results):
                keeper_guard.require_live()
                tape_catalog.update_verification(media_serial, current_item["tape_path"], {
                    "job_id": job_id, "status": "paused", "verified": False,
                    "readback_io_mode": READBACK_IO_MODE, "readback_status": "pending",
                    "proof_status": "not-authorized", "full_readback_verified": False,
                    "expected_size": current_item["size"], "actual_size": 0,
                    "readback_sha256": None, "verified_at": now(),
                }, CHECKSUM_DIR, expected_generation_fingerprint=current_item.get("generation_fingerprint"))
            publish("paused", "paused", paused_at=now(), current_bytes=0,
                    readback_status="pending", proof_status="not-authorized", verified=False,
                    full_readback_verified=False, requires_manual_review=requires_manual_review,
                    message="回读已暂停；未完成文件继续时将从头完整回读")
            return 0
        except Exception as exc:
            completed_readback_passed = bool(results) and all(
                item.get("readback_status") == "passed"
                and item.get("full_readback_verified") is True
                for item in results
            )
            completed_physical_reads_verified = bool(results) and all(
                item.get("physical_media_read_verified") is True
                for item in results
            )
            completed_proof_status = (
                "failed"
                if any(item.get("proof_status") == "failed" for item in results)
                else "not-authorized"
            )
            publish(
                "failed",
                "failed",
                readback_status="passed" if completed_readback_passed else "failed",
                proof_status=completed_proof_status,
                full_readback_verified=completed_readback_passed,
                physical_media_read_verified=completed_physical_reads_verified,
                verified=False,
                failed_at=now(),
                error=str(exc),
                traceback=traceback.format_exc(),
            )
            return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None, sys.argv[3] if len(sys.argv) > 3 else None))
    except Exception as exc:
        try:
            atomic_json(STATE_FILE, {
                "status": "failed",
                "phase": "startup-validation",
                "origin_archive_job_id": None,
                "readback_io_mode": READBACK_IO_MODE,
                "readback_status": "not-started",
                "proof_status": "not-authorized",
                "physical_media_read_verified": False,
                "failed_at": now(),
                "error": str(exc),
                "traceback": traceback.format_exc(),
            })
        except Exception:
            pass
        raise
