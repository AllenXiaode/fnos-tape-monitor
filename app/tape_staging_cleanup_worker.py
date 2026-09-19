#!/usr/bin/env python3
"""安全清理具有当前代际 O_DIRECT 完整回读授权的飞牛暂存副本。"""
from __future__ import annotations

from contextlib import contextmanager
import datetime as dt
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import stat
import sys
import time
import traceback
import uuid

import staging_cleanup
import tape_catalog
import proof_namespace_runtime
from staging_paths import open_regular_file_no_follow, open_staging_sidecar_no_follow, staging_sidecar_name

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
_DEFAULT_PROOF_HIDDEN_ROOT = Path("/") / APP_DIR.parts[1] if APP_DIR.is_absolute() and len(APP_DIR.parts) > 1 else Path("/")
PROOF_HIDDEN_ROOT = Path(os.environ.get("TAPE_MONITOR_PROOF_HIDDEN_ROOT", str(_DEFAULT_PROOF_HIDDEN_ROOT)))
STAGING_DIR = Path(os.environ.get("TAPE_MONITOR_STAGING_DIR", str(APP_DIR / "staging")))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
STATE_FILE = Path(os.environ.get("TAPE_MONITOR_STAGING_CLEANUP_STATE", str(JOBS_DIR / "staging-cleanup.json")))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_LTFS_MOUNT", "/mnt/tape-ltfs"))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
STAGING_OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_STAGING_OPERATION_LOCK", "/run/fnos-tape-staging.lock"))
LTFS_SERVICE = os.environ.get("TAPE_MONITOR_LTFS_SERVICE", "fnos-tape-ltfs.service")
MAX_SPEC_BYTES = 4 * 1024 * 1024
MAX_FILES = 1000
MAX_PATH_BYTES = 256 * 1024
QUARANTINE_ROOT_NAME = ".staging-cleanup-quarantine"
PROGRESS_INTERVAL_BYTES = 64 * 1024 * 1024
LOCK_HANDOFF_TIMEOUT_SECONDS = 30.0
_EXPECTED_STARTUP_JOB_ID: str | None = None
_EXPECTED_STARTUP_UNIT: str | None = None
_EXPECTED_STARTUP_CREATED_AT: str | None = None
_EXPECTED_STARTUP_LAUNCH_NONCE: str | None = None
LOCK_HANDOFF_POLL_SECONDS = 0.05


class CleanupInterrupted(RuntimeError):
    pass


class ManualReviewRequired(RuntimeError):
    pass


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def _signal_handler(signum, _frame) -> None:
    raise CleanupInterrupted(f"cleanup interrupted by signal {signum}")


def require_unprivileged_runtime() -> None:
    required_status_fields = {"Groups", "CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb", "NoNewPrivs"}
    capability_fields = ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb")
    fields = {}
    with open("/proc/self/status", "r", encoding="utf-8") as stream:
        for line in stream:
            key, separator, value = line.partition(":")
            if not separator or key not in required_status_fields:
                continue
            if key in fields:
                raise RuntimeError("cleanup worker proc status contains duplicate required field")
            fields[key] = value.strip()
    if set(fields) != required_status_fields:
        raise RuntimeError("cleanup worker proc status required fields are missing")
    if any(fields[key] != "0000000000000000" for key in capability_fields):
        raise RuntimeError("cleanup worker capabilities were not dropped")
    if fields["NoNewPrivs"] != "1":
        raise RuntimeError("cleanup worker lacks no-new-privileges")
    groups = fields["Groups"]
    if groups and re.fullmatch(r"[0-9]+(?:[ \t]+[0-9]+)*", groups) is None:
        raise RuntimeError("cleanup worker supplementary groups are malformed")


class OfflineCleanupGuard:
    """Keep the offline worker fail-closed without depending on LTFS."""

    def require_live(self) -> None:
        require_unprivileged_runtime()


def require_proof_namespace_runtime(expected: dict) -> proof_namespace_runtime.KeeperGuard:
    readonly_flag = getattr(os, "ST_RDONLY", 1)
    if not os.statvfs(MOUNT_DIR).f_flag & readonly_flag:
        raise RuntimeError("proof namespace tape mount is not read-only")
    require_unprivileged_runtime()
    return proof_namespace_runtime.KeeperGuard(
        expected,
        mount_session_id=expected["mount_session_id"],
        mount_dir=MOUNT_DIR,
        writable_paths=(STAGING_DIR, JOBS_DIR, CHECKSUM_DIR, OPERATION_LOCK, STAGING_OPERATION_LOCK),
        ltfs_unit=LTFS_SERVICE,
        app_dir=APP_DIR,
        hidden_root=PROOF_HIDDEN_ROOT,
    )


def _open_controlled_parent(path: Path) -> tuple[int, tuple[int, int]]:
    parent_fd = tape_catalog._open_directory_no_follow(path.parent)
    info = os.fstat(parent_fd)
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid not in {0, os.geteuid()}
        or info.st_mode & 0o022
    ):
        os.close(parent_fd)
        raise ValueError("受控 JSON 父目录属主或权限不可信")
    return parent_fd, (int(info.st_dev), int(info.st_ino))


def _require_parent_path_binding(path: Path, binding: tuple[int, int]) -> None:
    current_fd, current_binding = _open_controlled_parent(path)
    try:
        if current_binding != binding:
            raise RuntimeError("受控 JSON 父目录已移动或替换")
    finally:
        os.close(current_fd)


def durable_json(path: Path, data: dict) -> None:
    if not path.is_absolute():
        raise ValueError("受控 JSON 路径必须为绝对路径")
    tape_catalog.durable_mkdir(path.parent)
    parent_fd, parent_binding = _open_controlled_parent(path)
    temp_name = f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(temp_name, flags, 0o640, dir_fd=parent_fd)
    except Exception:
        os.close(parent_fd)
        raise
    replaced = False
    try:
        payload = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("受控 JSON 写入不完整")
            view = view[written:]
        os.fchmod(fd, 0o640)
        os.fsync(fd)
        _require_parent_path_binding(path, parent_binding)
        os.replace(temp_name, path.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        replaced = True
        os.fsync(parent_fd)
        current = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        written_info = os.fstat(fd)
        if (
            not stat.S_ISREG(current.st_mode)
            or current.st_nlink != 1
            or (current.st_dev, current.st_ino) != (written_info.st_dev, written_info.st_ino)
        ):
            raise RuntimeError("受控 JSON 发布身份不一致")
        _require_parent_path_binding(path, parent_binding)
    finally:
        os.close(fd)
        if not replaced:
            try:
                os.unlink(temp_name, dir_fd=parent_fd)
            except FileNotFoundError:
                pass
        os.close(parent_fd)


def read_bounded_json(path: Path, *, maximum: int) -> tuple[dict, bytes]:
    if not path.is_absolute():
        raise ValueError("受控 JSON 路径必须为绝对路径")
    parent_fd, parent_binding = _open_controlled_parent(path)
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path.name, flags, dir_fd=parent_fd)
    except Exception:
        os.close(parent_fd)
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("受控 JSON 不是单链接普通文件")
        if info.st_uid not in {0, os.geteuid()} or info.st_mode & 0o022:
            raise ValueError("受控 JSON 属主或权限不可信")
        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, min(65536, maximum + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > maximum:
                raise ValueError("受控 JSON 超过安全上限")
        _require_parent_path_binding(path, parent_binding)
    finally:
        os.close(fd)
        os.close(parent_fd)
    payload = b"".join(chunks)
    value = json.loads(payload.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("受控 JSON 必须是对象")
    return value, payload


def validate_spec(raw_path: str, expected_sha256: str | None) -> tuple[dict, Path]:
    path = Path(raw_path)
    jobs = JOBS_DIR.absolute()
    if not path.is_absolute() or path.parent.absolute() != jobs:
        raise ValueError("cleanup spec 不在受控 jobs 目录")
    spec, payload = read_bounded_json(path, maximum=MAX_SPEC_BYTES)
    if set(spec) != {
        "job_id", "unit", "created_at", "state_file", "journal_file",
        "candidate_digest", "proof_namespace", "items", "launch_nonce",
    }:
        raise ValueError("cleanup spec schema 无效")
    digest = hashlib.sha256(payload).hexdigest()
    if expected_sha256 is not None and (
        type(expected_sha256) is not str
        or not re.fullmatch(r"[0-9a-f]{64}", expected_sha256)
        or digest != expected_sha256
    ):
        raise ValueError("cleanup spec digest 不一致")
    job_id = spec.get("job_id")
    if type(job_id) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        raise ValueError("cleanup job id 无效")
    unit = spec.get("unit")
    if type(unit) is not str or not re.fullmatch(r"[A-Za-z0-9_.@:-]+\.service", unit):
        raise ValueError("cleanup unit 无效")
    created_at = spec.get("created_at")
    if type(created_at) is not str or not created_at or any(character in created_at for character in ("\x00", "\r", "\n")):
        raise ValueError("cleanup 创建时间无效")
    if type(spec.get("launch_nonce")) is not str or not re.fullmatch(r"[0-9a-f]{64}", spec["launch_nonce"]):
        raise ValueError("cleanup launch generation 无效")
    if type(spec.get("candidate_digest")) is not str or not re.fullmatch(r"[0-9a-f]{64}", spec["candidate_digest"]):
        raise ValueError("cleanup 候选批次摘要无效")
    if path.name != f"{job_id}.staging-cleanup.json":
        raise ValueError("cleanup spec 文件名与 job id 不一致")
    if type(spec.get("state_file")) is not str or Path(spec["state_file"]).resolve() != STATE_FILE.resolve():
        raise ValueError("cleanup state 路径无效")
    if type(spec.get("journal_file")) is not str:
        raise ValueError("cleanup journal 路径无效")
    journal = Path(spec["journal_file"])
    if journal.parent.absolute() != jobs or journal.name != f"{job_id}.staging-cleanup.journal.json":
        raise ValueError("cleanup journal 路径无效")
    return spec, path


def strict_items(
    spec: dict,
    *,
    allow_legacy_mounted_only: bool = False,
) -> list[dict]:
    raw_items = spec.get("items")
    if not isinstance(raw_items, list) or not raw_items or len(raw_items) > MAX_FILES:
        raise ValueError("cleanup 候选队列为空或超过上限")
    items = []
    names = set()
    total_path_bytes = 0
    expected_keys = {
        "name", "size", "sha256", "staging_identity", "sidecar_identity", "sidecar_sha256",
        "media_serial", "tape_path", "archive_generation_id", "generation_fingerprint", "proof_digest",
        "proof_version", "proof_assurance", "mount_session_id", "validation_mode",
    }
    legacy_expected_keys = expected_keys - {"validation_mode"}
    legacy_schema: bool | None = None
    for raw in raw_items:
        if not isinstance(raw, dict):
            raise ValueError("cleanup 候选 schema 无效")
        raw_keys = set(raw)
        current_is_legacy = raw_keys == legacy_expected_keys
        if raw_keys != expected_keys and not (
            allow_legacy_mounted_only and current_is_legacy
        ):
            raise ValueError("cleanup 候选 schema 无效")
        if legacy_schema is None:
            legacy_schema = current_is_legacy
        elif legacy_schema is not current_is_legacy:
            raise ValueError("cleanup 候选 schema 版本混合")
        name = staging_cleanup.canonical_staging_path(raw["name"])
        if name in names:
            raise ValueError("cleanup 候选路径重复")
        names.add(name)
        total_path_bytes += len(name.encode("utf-8"))
        if total_path_bytes > MAX_PATH_BYTES:
            raise ValueError("cleanup 候选路径总量超过上限")
        size = raw["size"]
        if type(size) is not int or size < 0:
            raise ValueError("cleanup 候选大小无效")
        if type(raw["sha256"]) is not str:
            raise ValueError("cleanup 候选 SHA-256 类型无效")
        digest = raw["sha256"].lower()
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("cleanup 候选 SHA-256 无效")
        if type(raw["archive_generation_id"]) is not str:
            raise ValueError("cleanup 候选归档代际类型无效")
        archive_generation_id = raw["archive_generation_id"]
        if not archive_generation_id or len(archive_generation_id) > 160:
            raise ValueError("cleanup 候选归档代际无效")
        if (
            type(raw["proof_version"]) is not int
            or raw["proof_version"] != staging_cleanup.PROOF_VERSION
            or raw["proof_assurance"] != staging_cleanup.CLEANUP_PROOF_ASSURANCE
        ):
            raise ValueError("cleanup 候选证明版本或 assurance 无效")
        if any(type(raw[key]) is not str for key in (
            "generation_fingerprint", "proof_digest", "sidecar_sha256",
        )):
            raise ValueError("cleanup 候选证明摘要类型无效")
        generation = raw["generation_fingerprint"]
        proof_digest = raw["proof_digest"]
        sidecar_sha = raw["sidecar_sha256"]
        if not all(re.fullmatch(r"[0-9a-f]{64}", value) for value in (
            generation, proof_digest, sidecar_sha,
        )):
            raise ValueError("cleanup 候选证明摘要无效")
        if (
            type(raw["media_serial"]) is not str
            or not staging_cleanup.MEDIA_RE.fullmatch(raw["media_serial"])
        ):
            raise ValueError("cleanup 候选物理介质身份无效")
        validation_mode = (
            "mounted-target" if current_is_legacy else raw["validation_mode"]
        )
        if type(validation_mode) is not str or validation_mode not in {
            "mounted-target", "offline-proof",
        }:
            raise ValueError("cleanup 候选验证模式无效")
        mount_session_id = raw["mount_session_id"]
        if validation_mode == "mounted-target":
            if (
                type(mount_session_id) is not str
                or re.fullmatch(r"[0-9a-f]{64}", mount_session_id) is None
            ):
                raise ValueError("cleanup 候选挂载会话无效")
        elif mount_session_id is not None and (
            type(mount_session_id) is not str
            or re.fullmatch(r"[0-9a-f]{64}", mount_session_id) is None
        ):
            raise ValueError("cleanup 候选离线上下文无效")
        staging_identity = staging_cleanup.StrictIdentity.from_mapping(raw["staging_identity"])
        sidecar_identity = staging_cleanup.StrictIdentity.from_mapping(raw["sidecar_identity"])
        if not staging_identity.regular_single_link() or not sidecar_identity.regular_single_link():
            raise ValueError("cleanup 候选不是单链接普通文件")
        if staging_identity.size != size:
            raise ValueError("cleanup 候选身份大小不一致")
        items.append({
            **raw,
            "name": name,
            "size": size,
            "sha256": digest,
            "tape_path": staging_cleanup.canonical_tape_path(raw["tape_path"]),
            "staging_identity": staging_identity,
            "sidecar_identity": sidecar_identity,
            "validation_mode": validation_mode,
        })
    digest_items = [
        {
            **item,
            "staging_identity": item["staging_identity"].as_dict(),
            "sidecar_identity": item["sidecar_identity"].as_dict(),
        }
        for item in items
    ]
    if legacy_schema:
        for item in digest_items:
            item.pop("validation_mode", None)
    if staging_cleanup.candidate_digest(digest_items) != spec.get("candidate_digest"):
        raise ValueError("cleanup 候选批次摘要不一致")
    return items


def strict_json_equal(left: object, right: object) -> bool:
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return set(left) == set(right) and all(
            strict_json_equal(left[key], right[key]) for key in left
        )
    if isinstance(left, list):
        return len(left) == len(right) and all(
            strict_json_equal(left_item, right_item)
            for left_item, right_item in zip(left, right)
        )
    return left == right


@contextmanager
def exclusive_lock(path: Path, busy_message: str, *, liveness_check=None):
    lease = tape_catalog.FileLockLease(path, mode=0o660)
    locked = False
    deadline = time.monotonic() + LOCK_HANDOFF_TIMEOUT_SECONDS
    try:
        while True:
            try:
                fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
                break
            except BlockingIOError as exc:
                if liveness_check is not None:
                    liveness_check()
                lease.require_live()
                if time.monotonic() >= deadline:
                    raise RuntimeError(busy_message) from exc
                time.sleep(LOCK_HANDOFF_POLL_SECONDS)
            except OSError as exc:
                raise RuntimeError(busy_message) from exc
        lease.require_live()
        yield lease
        lease.require_live()
    finally:
        try:
            if locked:
                fcntl.flock(lease.fileno(), fcntl.LOCK_UN)
        finally:
            lease.close()


def require_lock_leases(lock_leases) -> None:
    for lease in lock_leases:
        lease.require_live()


def _directory_binding(info: os.stat_result) -> tuple[int, int]:
    return (info.st_dev, info.st_ino)


def open_parent_fd(
    root: Path,
    relative_path: str,
) -> tuple[int, str, tuple[tuple[int, int], ...]]:
    relative = PurePosixPath(staging_cleanup.canonical_staging_path(relative_path))
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(root, flags)
    bindings = [_directory_binding(os.fstat(fd))]
    try:
        for component in relative.parts[:-1]:
            child = os.open(component, flags, dir_fd=fd)
            os.close(fd)
            fd = child
            bindings.append(_directory_binding(os.fstat(fd)))
        return fd, relative.name, tuple(bindings)
    except Exception:
        os.close(fd)
        raise


def parent_chain_matches(
    relative_path: str,
    opened_parent_fd: int,
    expected: tuple[tuple[int, int], ...],
) -> bool:
    current_fd = None
    try:
        current_fd, _basename, current = open_parent_fd(STAGING_DIR, relative_path)
        return (
            current == expected
            and _directory_binding(os.fstat(opened_parent_fd)) == expected[-1]
            and _directory_binding(os.fstat(current_fd)) == expected[-1]
        )
    except (FileNotFoundError, NotADirectoryError, OSError):
        return False
    finally:
        if current_fd is not None:
            os.close(current_fd)


def require_parent_chain(
    relative_path: str,
    opened_parent_fd: int,
    expected: tuple[tuple[int, int], ...],
) -> None:
    if not parent_chain_matches(relative_path, opened_parent_fd, expected):
        raise ManualReviewRequired("暂存父目录链已移出或替换")


def ensure_quarantine(job_id: str) -> tuple[int, int, Path]:
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    root_fd = os.open(STAGING_DIR, flags)
    try:
        try:
            os.mkdir(QUARANTINE_ROOT_NAME, 0o700, dir_fd=root_fd)
            fsync_fd(root_fd)
        except FileExistsError:
            pass
        quarantine_root_fd = os.open(QUARANTINE_ROOT_NAME, flags, dir_fd=root_fd)
        try:
            quarantine_root_info = os.fstat(quarantine_root_fd)
            if (
                not stat.S_ISDIR(quarantine_root_info.st_mode)
                or quarantine_root_info.st_uid not in {0, os.geteuid()}
            ):
                raise ManualReviewRequired("quarantine 根目录 authority 无效")
            # FnOS ACL inheritance may publish mkdir(0700) as 0770. Revoke
            # inherited group access on the already-open inode before creating
            # or inspecting the per-job directory.
            os.fchmod(quarantine_root_fd, 0o700)
            fsync_fd(quarantine_root_fd)
            fsync_fd(root_fd)
            try:
                os.mkdir(job_id, 0o700, dir_fd=quarantine_root_fd)
                fsync_fd(quarantine_root_fd)
            except FileExistsError:
                pass
            job_fd = os.open(job_id, flags, dir_fd=quarantine_root_fd)
            try:
                job_info = os.fstat(job_fd)
                if (
                    not stat.S_ISDIR(job_info.st_mode)
                    or job_info.st_uid not in {0, os.geteuid()}
                ):
                    raise ManualReviewRequired("quarantine job 目录 authority 无效")
                os.fchmod(job_fd, 0o700)
                fsync_fd(job_fd)
                fsync_fd(quarantine_root_fd)
            except Exception:
                os.close(job_fd)
                raise
        finally:
            os.close(quarantine_root_fd)
        if os.fstat(root_fd).st_dev != os.fstat(job_fd).st_dev:
            os.close(job_fd)
            raise RuntimeError("quarantine 与暂存区不在同一文件系统")
        return root_fd, job_fd, STAGING_DIR / QUARANTINE_ROOT_NAME / job_id
    except Exception:
        os.close(root_fd)
        raise


def quarantine_path_binding(staging_root_fd: int, job_fd: int, job_id: str) -> tuple[tuple[int, int], ...]:
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    current_staging_fd = os.open(STAGING_DIR, flags)
    quarantine_root_fd = None
    current_job_fd = None
    try:
        staging_info = os.fstat(staging_root_fd)
        current_staging_info = os.fstat(current_staging_fd)
        if _directory_binding(staging_info) != _directory_binding(current_staging_info):
            raise ManualReviewRequired("暂存根目录已移出或替换")
        quarantine_root_fd = os.open(QUARANTINE_ROOT_NAME, flags, dir_fd=current_staging_fd)
        current_job_fd = os.open(job_id, flags, dir_fd=quarantine_root_fd)
        quarantine_infos = (os.fstat(quarantine_root_fd), os.fstat(current_job_fd))
        staging_mode = stat.S_IMODE(current_staging_info.st_mode)
        staging_owner_mode = bool(
            current_staging_info.st_uid in {0, os.geteuid()}
            and not (staging_mode & 0o027)
            and (staging_mode & 0o700) == 0o700
        )
        staging_controlled_group_mode = bool(
            current_staging_info.st_gid == os.getegid()
            and (staging_mode & 0o770) == 0o770
            and not (staging_mode & 0o007)
        )
        if (
            not stat.S_ISDIR(current_staging_info.st_mode)
            or current_staging_info.st_mode & 0o7000
            or not (staging_owner_mode or staging_controlled_group_mode)
        ):
            raise ManualReviewRequired("暂存根目录 authority 无效")
        if any(
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid not in {0, os.geteuid()}
            or info.st_mode & 0o7000
            or stat.S_IMODE(info.st_mode) != 0o700
            for info in quarantine_infos
        ):
            raise ManualReviewRequired("quarantine 路径 authority 无效")
        if _directory_binding(quarantine_infos[-1]) != _directory_binding(os.fstat(job_fd)):
            raise ManualReviewRequired("quarantine job 目录已移出或替换")
        return tuple(_directory_binding(info) for info in (
            current_staging_info, *quarantine_infos,
        ))
    except (FileNotFoundError, NotADirectoryError, OSError) as exc:
        raise ManualReviewRequired("quarantine 路径无法重新验证") from exc
    finally:
        if current_job_fd is not None:
            os.close(current_job_fd)
        if quarantine_root_fd is not None:
            os.close(quarantine_root_fd)
        os.close(current_staging_fd)


def require_quarantine_path_binding(
    staging_root_fd: int,
    job_fd: int,
    job_id: str,
    expected: tuple[tuple[int, int], ...],
) -> None:
    if quarantine_path_binding(staging_root_fd, job_fd, job_id) != expected:
        raise ManualReviewRequired("quarantine 路径已移出或替换")


def read_sidecar(
    item: dict,
    *,
    allow_after_rename: bool = False,
) -> tuple[dict, bytes, staging_cleanup.StrictIdentity]:
    with open_staging_sidecar_no_follow(STAGING_DIR, item["name"]) as opened:
        stream, info = opened
        identity = staging_cleanup.StrictIdentity.from_stat(info)
        payload = stream.read(MAX_SPEC_BYTES + 1)
    if len(payload) > MAX_SPEC_BYTES:
        raise RuntimeError("暂存 sidecar 超过安全上限")
    frozen = item["sidecar_identity"]
    identity_matches = frozen.same_after_rename(identity) if allow_after_rename else identity == frozen
    if not identity_matches or not identity.regular_single_link():
        raise RuntimeError("暂存 sidecar 身份已变化")
    if hashlib.sha256(payload).hexdigest() != item["sidecar_sha256"]:
        raise RuntimeError("暂存 sidecar 内容已变化")
    metadata = json.loads(payload.decode("utf-8"))
    if not isinstance(metadata, dict):
        raise RuntimeError("暂存 sidecar schema 无效")
    if "staging_relative_path" in metadata:
        recorded_path = metadata["staging_relative_path"]
    elif "relative_path" in metadata:
        recorded_path = metadata["relative_path"]
    else:
        raise RuntimeError("暂存 sidecar 路径绑定缺失")
    if staging_cleanup.canonical_staging_path(recorded_path) != item["name"]:
        raise RuntimeError("暂存 sidecar 路径绑定不一致")
    if type(metadata.get("size")) is not int or metadata["size"] != item["size"]:
        raise RuntimeError("暂存 sidecar 大小绑定不一致")
    if type(metadata.get("sha256")) is not str or metadata["sha256"].lower() != item["sha256"]:
        raise RuntimeError("暂存 sidecar SHA-256 绑定不一致")
    raw_tape_path = metadata.get("tape_path")
    if raw_tape_path is None:
        tape_path = f"Archive/{item['name']}"
    elif type(raw_tape_path) is str:
        tape_path = raw_tape_path
    else:
        raise RuntimeError("暂存 sidecar 磁带目标类型无效")
    if staging_cleanup.canonical_tape_path(tape_path) != item["tape_path"]:
        raise RuntimeError("暂存 sidecar 磁带目标绑定不一致")
    if (
        type(metadata.get("cleanup_schema_version")) is not int
        or metadata["cleanup_schema_version"] != staging_cleanup.PROOF_VERSION
        or metadata.get("cleanup_assurance") != staging_cleanup.CLEANUP_PROOF_ASSURANCE
        or metadata.get("readback_io_mode") != "o_direct"
        or metadata.get("readback_status") != "passed"
        or metadata.get("proof_status") != "passed"
        or metadata.get("physical_media_read_verified") is not False
        or metadata.get("full_readback_verified") is not True
        or metadata.get("verified") is not True
        or not strict_json_equal(
            metadata.get("cleanup_media_serial"), item["media_serial"],
        )
        or not strict_json_equal(
            metadata.get("cleanup_proof_digest"), item["proof_digest"],
        )
        or not strict_json_equal(
            metadata.get("cleanup_schema_version"), item["proof_version"],
        )
        or not strict_json_equal(
            metadata.get("cleanup_assurance"), item["proof_assurance"],
        )
        or not strict_json_equal(
            metadata.get("archive_generation_id"), item["archive_generation_id"],
        )
    ):
        raise RuntimeError("暂存 sidecar 清理证明绑定不一致")
    for key, expected in (
        ("stat_dev", item["staging_identity"].dev),
        ("stat_ino", item["staging_identity"].ino),
        ("stat_mtime_ns", item["staging_identity"].mtime_ns),
    ):
        if type(metadata.get(key)) is not int or metadata[key] != expected:
            raise RuntimeError("暂存 sidecar 物理身份绑定不一致")
    return metadata, payload, identity


def validate_staging_payload_identity(item: dict) -> staging_cleanup.StrictIdentity:
    """Validate the frozen staging object without reading payload bytes."""
    frozen = item.get("staging_identity")
    expected_size = item.get("size")
    if not isinstance(frozen, staging_cleanup.StrictIdentity):
        raise RuntimeError("暂存副本冻结身份无效")
    if type(expected_size) is not int or expected_size < 0:
        raise RuntimeError("暂存副本大小无效")
    with open_regular_file_no_follow(STAGING_DIR, item.get("name")) as opened:
        current = staging_cleanup.StrictIdentity.from_stat(opened[1])
    if not current.regular_single_link():
        raise RuntimeError("暂存副本不是单链接普通文件")
    if current != frozen:
        raise RuntimeError("暂存副本身份已变化")
    if current.size != expected_size:
        raise RuntimeError("暂存副本大小已变化")
    return current


def validate_catalog_proof(item: dict) -> tuple[dict, dict]:
    record_path = tape_catalog.media_record_path(item["media_serial"], item["tape_path"], CHECKSUM_DIR)
    record, _record_payload = read_bounded_json(record_path, maximum=MAX_SPEC_BYTES)
    if not staging_cleanup.strict_present_record(record):
        raise RuntimeError("catalog 记录不再允许清理")
    if staging_cleanup.archive_generation_fingerprint(record) != item["generation_fingerprint"]:
        raise RuntimeError("catalog 归档代际已变化")
    proof = record.get("cleanup_proof")
    if (
        not isinstance(proof, dict)
        or proof.get("proof_version") != item.get("proof_version")
        or proof.get("assurance") != item.get("proof_assurance")
        or staging_cleanup.proof_digest(proof) != item["proof_digest"]
    ):
        raise RuntimeError("完整回读证明已变化")
    if not staging_cleanup.validate_readback_proof_binding(
        record,
        proof,
        media_serial=item["media_serial"],
        tape_path=item["tape_path"],
    ):
        raise RuntimeError("完整回读证明与 catalog 当前代际不一致")
    return record, proof


@contextmanager
def validate_cleanup_authorization(
    item: dict,
    mount_root_fd: int | None,
    proof_namespace: dict,
):
    record, proof = validate_catalog_proof(item)
    if item["validation_mode"] == "offline-proof":
        # This mode consumes only a proof that was durably issued by an earlier
        # O_DIRECT full readback.  It never treats the currently mounted tape as
        # the archived target and never mints a new authorization.
        yield
        return

    if mount_root_fd is None:
        raise RuntimeError("挂载目标校验缺少 LTFS 根目录")

    current, _current_payload = read_bounded_json(
        tape_catalog.current_media_path(CHECKSUM_DIR),
        maximum=MAX_SPEC_BYTES,
    )
    if (
        current.get("media_serial") != item["media_serial"]
        or current.get("present") is not True
        or current.get("mount_session_id") != item["mount_session_id"]
    ):
        raise RuntimeError("当前物理介质与清理候选不一致")
    root_mount_id = staging_cleanup.linux_mount_id(mount_root_fd)
    root_identity = staging_cleanup.StrictIdentity.from_stat(os.fstat(mount_root_fd))
    with open_regular_file_no_follow(MOUNT_DIR, item["tape_path"]) as opened:
        target, target_info = opened
        target_identity = staging_cleanup.StrictIdentity.from_stat(target_info)
        target_mount_id = staging_cleanup.linux_mount_id(target.fileno())
        if target_mount_id != root_mount_id:
            raise RuntimeError("磁带目标不属于当前挂载会话")
        if not staging_cleanup.validate_readback_proof(
            record,
            proof,
            media_serial=item["media_serial"],
            tape_path=item["tape_path"],
            mount_session_id=item["mount_session_id"],
            current_proof_namespace=proof_namespace,
            root_mount_id=root_mount_id,
            target_mount_id=target_mount_id,
            mount_root_identity=root_identity,
            target_identity=target_identity,
        ):
            raise RuntimeError("当前磁带目标与完整回读证明不一致")
        current_target = staging_cleanup.StrictIdentity.from_stat(os.fstat(target.fileno()))
        if current_target != target_identity:
            raise RuntimeError("磁带目标在捕获前发生变化")
        yield


def publish(state: dict, **updates) -> None:
    current, _payload = read_bounded_json(STATE_FILE, maximum=MAX_SPEC_BYTES)
    if not strict_json_equal(current, state):
        raise RuntimeError("cleanup state changed after lock handoff")
    candidate = dict(state)
    candidate.update(updates)
    candidate["updated_at"] = now()
    durable_json(STATE_FILE, candidate)
    state.clear()
    state.update(candidate)


_GENERATION_FIELDS = ("job_id", "unit", "created_at", "launch_nonce")


def _generation_matches(left: dict, right: dict) -> bool:
    return all(
        type(left.get(field)) is str
        and left.get(field) == right.get(field)
        for field in _GENERATION_FIELDS
    )


def require_lock_handoff_state(spec: dict) -> dict:
    current, _payload = read_bounded_json(STATE_FILE, maximum=MAX_SPEC_BYTES)
    if not _generation_matches(current, spec):
        raise RuntimeError("cleanup lock handoff generation no longer owns the global state")
    status = current.get("status")
    phase = current.get("phase")
    allowed = (
        status == "queued" and phase == "waiting-for-locks"
    ) or (
        status == "running" and phase in {
            "validating", "checking-staging", "hashing-staging", "capturing", "committing-catalog",
            "purging-quarantine", "recovering-forward", "recovering-rollback",
        }
    ) or (
        status == "failed" and phase == "worker-interrupted"
    )
    if current.get("requires_manual_review") is not False or not allowed:
        raise RuntimeError("cleanup lock handoff state no longer authorizes execution")
    return current


def fsync_fd(fd: int) -> None:
    os.fsync(fd)


def quarantine_identity(job_fd: int, name: str) -> staging_cleanup.StrictIdentity:
    return staging_cleanup.StrictIdentity.from_stat(os.stat(name, dir_fd=job_fd, follow_symlinks=False))


def restore_captures(items: list[dict], captures: list[dict], job_fd: int) -> None:
    by_index = {capture["index"]: capture for capture in captures}
    errors = []
    for index in sorted(by_index, reverse=True):
        item = items[index]
        capture = by_index[index]
        parent_fd, basename, _parent_binding = open_parent_fd(STAGING_DIR, item["name"])
        try:
            sidecar_name = staging_sidecar_name(item["name"])
            for kind, public_name, frozen in (
                ("sidecar", sidecar_name, item["sidecar_identity"]),
                ("payload", basename, item["staging_identity"]),
            ):
                quarantine_name = capture.get(kind)
                if not quarantine_name:
                    continue
                try:
                    captured = quarantine_identity(job_fd, quarantine_name)
                    if not frozen.same_after_rename(captured):
                        raise ManualReviewRequired("quarantine 对象身份不匹配")
                    staging_cleanup.rename_noreplace(job_fd, quarantine_name, parent_fd, public_name)
                    fsync_fd(parent_fd)
                    fsync_fd(job_fd)
                except Exception as exc:
                    errors.append(f"{index}:{kind}:{type(exc).__name__}")
        finally:
            os.close(parent_fd)
    if errors:
        raise ManualReviewRequired("回滚未完整完成：" + ",".join(errors[:8]))


def _captures_by_index(
    items: list[dict],
    captures: object,
    *,
    require_complete: bool = True,
) -> dict[int, dict]:
    if not isinstance(captures, list) or len(captures) > len(items):
        raise ManualReviewRequired("cleanup journal 捕获清单不完整")
    if require_complete and len(captures) != len(items):
        raise ManualReviewRequired("cleanup journal 捕获清单不完整")
    by_index: dict[int, dict] = {}
    for capture in captures:
        if (
            not isinstance(capture, dict)
            or set(capture) != {"index", "payload", "sidecar", "parent_binding"}
            or type(capture.get("index")) is not int
        ):
            raise ManualReviewRequired("cleanup journal 捕获项无效")
        index = capture["index"]
        if index < 0 or index >= len(items) or index in by_index:
            raise ManualReviewRequired("cleanup journal 捕获序号无效")
        expected_names = _capture_names(index, items[index])
        if any(capture.get(kind) != expected_names[kind] for kind in ("payload", "sidecar")):
            raise ManualReviewRequired("cleanup journal quarantine 名称无效")
        _journal_parent_binding(capture)
        by_index[index] = capture
    if set(by_index) != set(range(len(captures))):
        raise ManualReviewRequired("cleanup journal 捕获序号不是连续前缀")
    return by_index


def validate_captured_namespace(
    items: list[dict],
    captures: object,
    job_fd: int,
    *,
    require_quarantine: bool,
) -> None:
    """Bind every captured object to the current staging namespace before commit/purge."""
    by_index = _captures_by_index(items, captures)
    for index, item in enumerate(items):
        capture = by_index[index]
        parent_fd, basename, parent_binding = open_parent_fd(STAGING_DIR, item["name"])
        try:
            if parent_binding != _journal_parent_binding(capture):
                raise ManualReviewRequired("暂存父目录链已移出或替换")
            for kind, public_name, frozen in (
                ("payload", basename, item["staging_identity"]),
                ("sidecar", staging_sidecar_name(item["name"]), item["sidecar_identity"]),
            ):
                public_identity = _identity_or_none(parent_fd, public_name)
                captured_identity = _identity_or_none(job_fd, capture[kind])
                if public_identity is not None:
                    raise ManualReviewRequired("catalog 提交前公共暂存名称重新出现")
                if captured_identity is None:
                    if require_quarantine:
                        raise ManualReviewRequired("catalog 提交前 quarantine 对象缺失")
                    continue
                if not frozen.same_after_rename(captured_identity):
                    raise ManualReviewRequired("quarantine 对象身份不匹配")
            require_parent_chain(item["name"], parent_fd, parent_binding)
        finally:
            os.close(parent_fd)


def purge_committed(
    items: list[dict],
    captures: object,
    job_fd: int,
    *,
    job_id: str,
    candidate_digest: str,
    keeper_guard,
    staging_root_fd: int,
    quarantine_binding: tuple[tuple[int, int], ...],
    lock_leases=(),
) -> int:
    freed = 0
    by_index = _captures_by_index(items, captures)
    # The exact catalog transaction marker is the deletion authorization.
    # Serialize catalog writers for the whole irreversible phase and re-read
    # the marker immediately before and after every unlink.
    with tape_catalog.catalog_lock(CHECKSUM_DIR):
        require_catalog_deleted(items, job_id, candidate_digest)
        for index, item in enumerate(items):
            capture = by_index[index]
            try:
                parent_fd, basename, parent_binding = open_parent_fd(STAGING_DIR, item["name"])
            except (FileNotFoundError, NotADirectoryError, OSError) as exc:
                raise ManualReviewRequired("已提交事务的暂存父目录链不可重新打开") from exc
            try:
                if parent_binding != _journal_parent_binding(capture):
                    raise ManualReviewRequired("已提交事务的暂存父目录链已移出或替换")
                for kind, public_name, frozen in (
                    ("payload", basename, item["staging_identity"]),
                    ("sidecar", staging_sidecar_name(item["name"]), item["sidecar_identity"]),
                ):
                    require_quarantine_path_binding(
                        staging_root_fd, job_fd, job_id, quarantine_binding,
                    )
                    require_parent_chain(item["name"], parent_fd, parent_binding)
                    if _identity_or_none(parent_fd, public_name) is not None:
                        raise ManualReviewRequired("catalog 已提交但公共暂存名称重新出现")
                    captured = _identity_or_none(job_fd, capture[kind])
                    if captured is None:
                        continue
                    if not frozen.same_after_rename(captured):
                        raise ManualReviewRequired("已提交 quarantine 对象身份不匹配")
                    require_catalog_deleted(items, job_id, candidate_digest)
                    require_lock_leases(lock_leases)
                    keeper_guard.require_live()
                    os.unlink(capture[kind], dir_fd=job_fd)
                    require_quarantine_path_binding(
                        staging_root_fd, job_fd, job_id, quarantine_binding,
                    )
                    require_lock_leases(lock_leases)
                    keeper_guard.require_live()
                    fsync_fd(job_fd)
                    require_lock_leases(lock_leases)
                    keeper_guard.require_live()
                    require_catalog_deleted(items, job_id, candidate_digest)
                    require_parent_chain(item["name"], parent_fd, parent_binding)
                    if _identity_or_none(parent_fd, public_name) is not None:
                        raise ManualReviewRequired("purge 期间公共暂存名称重新出现")
                    if kind == "payload":
                        freed += item["size"]
            finally:
                os.close(parent_fd)
        validate_captured_namespace(items, captures, job_fd, require_quarantine=False)
        require_catalog_deleted(items, job_id, candidate_digest)
        require_lock_leases(lock_leases)
        keeper_guard.require_live()
        require_quarantine_path_binding(
            staging_root_fd, job_fd, job_id, quarantine_binding,
        )
    return freed


def _identity_or_none(directory_fd: int, name: str) -> staging_cleanup.StrictIdentity | None:
    try:
        return staging_cleanup.StrictIdentity.from_stat(
            os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        )
    except FileNotFoundError:
        return None


def _capture_names(index: int, item: dict) -> dict[str, str]:
    prefix = f"{index:06d}-{hashlib.sha256(item['name'].encode()).hexdigest()[:16]}"
    return {"payload": prefix + ".payload", "sidecar": prefix + ".meta"}


def restore_to_open_parent(item: dict, index: int, parent_fd: int, job_fd: int) -> None:
    """Restore through the already-open parent when its namespace path was moved."""
    expected_names = _capture_names(index, item)
    for kind, public_name, frozen in (
        ("sidecar", staging_sidecar_name(item["name"]), item["sidecar_identity"]),
        ("payload", PurePosixPath(item["name"]).name, item["staging_identity"]),
    ):
        quarantine_name = expected_names[kind]
        public_identity = _identity_or_none(parent_fd, public_name)
        captured_identity = _identity_or_none(job_fd, quarantine_name)
        if public_identity is not None and captured_identity is not None:
            raise ManualReviewRequired("父目录移动后的公共名称与 quarantine 同时存在")
        if captured_identity is not None:
            if not frozen.same_after_rename(captured_identity):
                raise ManualReviewRequired("父目录移动后的 quarantine 身份不一致")
            staging_cleanup.rename_noreplace(job_fd, quarantine_name, parent_fd, public_name)
            fsync_fd(parent_fd)
            fsync_fd(job_fd)
        elif public_identity != frozen and not frozen.same_after_rename(public_identity):
            raise ManualReviewRequired("父目录移动后的公共对象身份不一致")


def _journal_parent_binding(capture: dict) -> tuple[tuple[int, int], ...]:
    raw = capture.get("parent_binding")
    if not isinstance(raw, list) or not raw:
        raise ValueError("journal 缺少暂存父目录绑定")
    binding = tuple(tuple(part) for part in raw)
    if any(len(part) != 2 or any(type(value) is not int for value in part) for part in binding):
        raise ValueError("journal 暂存父目录绑定无效")
    return binding


def _parent_prune_warning(message: str) -> None:
    # This runs only after the irreversible cleanup transaction has already
    # published a durable passed state.  A broken/closed stderr must never
    # turn successful cleanup into a manual-review failure.
    try:
        print(f"staging cleanup parent prune skipped: {message}", file=sys.stderr, flush=True)
    except BaseException:
        pass


def _frozen_directory_chain_matches(
    staging_root_fd: int,
    path: tuple[str, ...],
    root_binding: tuple[int, int],
    directory_bindings: dict[tuple[str, ...], tuple[int, int]],
    *,
    final_fd: int,
    flags: int,
) -> bool:
    """Reopen a frozen chain from the held staging root without symlinks."""
    current_fd = None
    candidate_fd = None
    try:
        current_fd = os.dup(staging_root_fd)
        if _directory_binding(os.fstat(current_fd)) != root_binding:
            return False
        for depth, component in enumerate(path, 1):
            candidate_fd = os.open(component, flags, dir_fd=current_fd)
            candidate_info = os.fstat(candidate_fd)
            if (
                not stat.S_ISDIR(candidate_info.st_mode)
                or _directory_binding(candidate_info) != directory_bindings[path[:depth]]
            ):
                return False
            os.close(current_fd)
            current_fd = candidate_fd
            candidate_fd = None
        return _directory_binding(os.fstat(final_fd)) == (
            root_binding if not path else directory_bindings[path]
        ) and _directory_binding(os.fstat(current_fd)) == (
            root_binding if not path else directory_bindings[path]
        )
    except OSError:
        return False
    finally:
        if candidate_fd is not None:
            os.close(candidate_fd)
        if current_fd is not None:
            os.close(current_fd)


def prune_committed_empty_parents(
    items: list[dict],
    captures: object,
    staging_root_fd: int,
    *,
    liveness_check=None,
) -> int:
    """Best-effort removal of frozen, now-empty public parent directories.

    Directory identities come from the durable capture journal.  Every path
    component, including the leaf, is opened with O_NOFOLLOW and checked
    against its frozen (st_dev, st_ino) binding.  The complete chain is reopened
    immediately before dir_fd-relative rmdir while the operation/staging leases
    remain held.  This deliberately never scans unrelated directories and
    never attempts to remove the staging root or hidden transaction directories.
    """
    by_index = _captures_by_index(items, captures)
    root_binding = _directory_binding(os.fstat(staging_root_fd))
    directory_bindings: dict[tuple[str, ...], tuple[int, int]] = {}
    conflicting_paths: set[tuple[str, ...]] = set()

    for index, item in enumerate(items):
        relative = PurePosixPath(staging_cleanup.canonical_staging_path(item["name"]))
        components = tuple(relative.parts[:-1])
        frozen_chain = _journal_parent_binding(by_index[index])
        if len(frozen_chain) != len(components) + 1:
            _parent_prune_warning(f"{item['name']}: frozen parent depth mismatch")
            continue
        if frozen_chain[0] != root_binding:
            _parent_prune_warning(f"{item['name']}: staging root binding changed")
            continue
        if any(not component or component.startswith(".") for component in components):
            _parent_prune_warning(f"{item['name']}: hidden parent path is not prunable")
            continue
        for depth in range(1, len(components) + 1):
            path = components[:depth]
            expected = frozen_chain[depth]
            previous = directory_bindings.get(path)
            if previous is not None and previous != expected:
                conflicting_paths.add(path)
            else:
                directory_bindings[path] = expected

    flags = (
        os.O_RDONLY
        | os.O_DIRECTORY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    removed = 0
    quiet_errnos = {errno.ENOENT, errno.ENOTEMPTY, errno.EEXIST}
    for path in sorted(directory_bindings, key=lambda value: (len(value), value), reverse=True):
        if any(
            path[:len(conflict)] == conflict or conflict[:len(path)] == path
            for conflict in conflicting_paths
        ):
            _parent_prune_warning(f"{'/'.join(path)}: conflicting frozen directory bindings")
            continue
        parent_fd = os.dup(staging_root_fd)
        target_fd = None
        valid = True
        try:
            if liveness_check is not None:
                liveness_check()
            if _directory_binding(os.fstat(parent_fd)) != root_binding:
                raise RuntimeError("staging root descriptor binding changed")
            for depth, component in enumerate(path[:-1], 1):
                child_fd = None
                try:
                    child_fd = os.open(component, flags, dir_fd=parent_fd)
                    child_info = os.fstat(child_fd)
                    expected = directory_bindings[path[:depth]]
                    if (
                        not stat.S_ISDIR(child_info.st_mode)
                        or _directory_binding(child_info) != expected
                    ):
                        _parent_prune_warning(
                            f"{'/'.join(path[:depth])}: directory binding changed"
                        )
                        valid = False
                        break
                    os.close(parent_fd)
                    parent_fd = child_fd
                    child_fd = None
                except OSError as exc:
                    if exc.errno not in quiet_errnos:
                        _parent_prune_warning(f"{'/'.join(path)}: {type(exc).__name__}: {exc}")
                    valid = False
                    break
                finally:
                    if child_fd is not None:
                        os.close(child_fd)
            if not valid:
                continue
            target_name = path[-1]
            try:
                target_fd = os.open(target_name, flags, dir_fd=parent_fd)
                target_info = os.fstat(target_fd)
            except OSError as exc:
                if exc.errno not in quiet_errnos:
                    _parent_prune_warning(f"{'/'.join(path)}: {type(exc).__name__}: {exc}")
                continue
            if (
                not stat.S_ISDIR(target_info.st_mode)
                or _directory_binding(target_info) != directory_bindings[path]
            ):
                _parent_prune_warning(f"{'/'.join(path)}: directory binding changed")
                continue
            if liveness_check is not None:
                liveness_check()
            if not _frozen_directory_chain_matches(
                staging_root_fd,
                path,
                root_binding,
                directory_bindings,
                final_fd=target_fd,
                flags=flags,
            ):
                _parent_prune_warning(f"{'/'.join(path)}: directory chain changed before rmdir")
                continue
            current = os.stat(target_name, dir_fd=parent_fd, follow_symlinks=False)
            if (
                not stat.S_ISDIR(current.st_mode)
                or _directory_binding(current) != directory_bindings[path]
                or _directory_binding(os.fstat(target_fd)) != directory_bindings[path]
            ):
                _parent_prune_warning(f"{'/'.join(path)}: directory binding changed before rmdir")
                continue
            try:
                os.rmdir(target_name, dir_fd=parent_fd)
            except OSError as exc:
                if exc.errno not in quiet_errnos:
                    _parent_prune_warning(f"{'/'.join(path)}: {type(exc).__name__}: {exc}")
                continue
            removed += 1
            try:
                fsync_fd(parent_fd)
            except OSError as exc:
                _parent_prune_warning(f"{'/'.join(path)}: parent fsync failed: {exc}")
            if liveness_check is not None:
                liveness_check()
        finally:
            if target_fd is not None:
                os.close(target_fd)
            os.close(parent_fd)
    return removed


def best_effort_prune_committed_empty_parents(
    items: list[dict],
    captures: object,
    *,
    staging_root_fd: int,
    job_fd: int,
    job_id: str,
    quarantine_binding: tuple[tuple[int, int], ...],
    keeper_guard,
    lock_leases=(),
) -> int:
    """Run post-commit directory hygiene without changing the cleanup result."""

    def require_hygiene_liveness() -> None:
        require_quarantine_path_binding(
            staging_root_fd, job_fd, job_id, quarantine_binding,
        )
        require_lock_leases(lock_leases)
        keeper_guard.require_live()

    try:
        return prune_committed_empty_parents(
            items,
            captures,
            staging_root_fd,
            liveness_check=require_hygiene_liveness,
        )
    except BaseException as exc:
        try:
            _parent_prune_warning(f"{type(exc).__name__}: {exc}")
        except BaseException:
            pass
        return 0


def reconcile_uncommitted(items: list[dict], job_fd: int, captures: list[dict]) -> None:
    """Reconcile public/quarantine names from durable intent, never volatile capture state."""
    errors = []
    by_index = _captures_by_index(items, captures, require_complete=False)
    for index, item in enumerate(items):
        try:
            parent_fd, basename, current_parent_binding = open_parent_fd(STAGING_DIR, item["name"])
        except Exception as exc:
            errors.append(f"{index}:parent:{type(exc).__name__}")
            continue
        try:
            capture = by_index.get(index)
            expected_names = _capture_names(index, item)
            if capture is None:
                for kind, public_name, frozen in (
                    ("payload", basename, item["staging_identity"]),
                    ("sidecar", staging_sidecar_name(item["name"]), item["sidecar_identity"]),
                ):
                    if _identity_or_none(job_fd, expected_names[kind]) is not None:
                        raise ManualReviewRequired("journal 未记录的 quarantine 对象存在")
                    if _identity_or_none(parent_fd, public_name) != frozen:
                        raise ManualReviewRequired("journal 未捕获对象的公共身份不一致")
                continue
            if current_parent_binding != _journal_parent_binding(capture):
                raise ManualReviewRequired("暂存父目录链已移出或替换")
            for kind, public_name, frozen in (
                ("payload", basename, item["staging_identity"]),
                ("sidecar", staging_sidecar_name(item["name"]), item["sidecar_identity"]),
            ):
                quarantine_name = expected_names[kind]
                public_identity = _identity_or_none(parent_fd, public_name)
                captured_identity = _identity_or_none(job_fd, quarantine_name)
                if public_identity is not None and captured_identity is not None:
                    raise ManualReviewRequired("公共名称与 quarantine 同时存在")
                if public_identity is None and captured_identity is None:
                    raise ManualReviewRequired("公共名称与 quarantine 同时缺失")
                if captured_identity is not None:
                    if not frozen.same_after_rename(captured_identity):
                        raise ManualReviewRequired("回滚对象身份不一致")
                    staging_cleanup.rename_noreplace(job_fd, quarantine_name, parent_fd, public_name)
                    fsync_fd(parent_fd)
                    fsync_fd(job_fd)
                elif public_identity != frozen and not frozen.same_after_rename(public_identity):
                    raise ManualReviewRequired("已恢复公共对象身份不一致")
        except Exception as exc:
            errors.append(f"{index}:{type(exc).__name__}")
        finally:
            os.close(parent_fd)
    if errors:
        raise ManualReviewRequired("未提交事务恢复存在歧义：" + ",".join(errors[:8]))


def require_catalog_deleted(items: list[dict], job_id: str, candidate_digest: str) -> None:
    for item in items:
        record = tape_catalog.read_json(tape_catalog.staging_record_path({
            "staging_relative_path": item["name"],
            "sha256": item["sha256"],
        }, CHECKSUM_DIR))
        expected = {
            "staging_relative_path": item["name"],
            "size": item["size"],
            "sha256": item["sha256"],
            "staging_cleanup_job_id": job_id,
            "staging_cleanup_candidate_digest": candidate_digest,
            "staging_cleanup_proof_digest": item["proof_digest"],
        }
        deleted_at = record.get("staging_deleted_at") if isinstance(record, dict) else None
        try:
            parsed_deleted_at = (
                dt.datetime.fromisoformat(deleted_at)
                if type(deleted_at) is str and deleted_at
                else None
            )
        except ValueError:
            parsed_deleted_at = None
        expected_types = {
            "staging_relative_path": str,
            "size": int,
            "sha256": str,
            "staging_cleanup_job_id": str,
            "staging_cleanup_candidate_digest": str,
            "staging_cleanup_proof_digest": str,
        }
        if (
            type(record) is not dict
            or type(record.get("staging_state")) is not str
            or record.get("staging_state") != "deleted"
            or parsed_deleted_at is None
            or parsed_deleted_at.tzinfo is None
            or any(
                type(record.get(key)) is not expected_types[key]
                or record.get(key) != value
                for key, value in expected.items()
            )
        ):
            raise ManualReviewRequired("cleanup journal 与 staging catalog 提交状态不一致")


def recover_existing_transaction(
    *,
    items: list[dict],
    journal_path: Path,
    job_fd: int,
    state: dict,
    keeper_guard,
    staging_root_fd: int,
    quarantine_binding: tuple[tuple[int, int], ...],
    lock_leases=(),
) -> int | None:
    """幂等恢复上次崩溃；返回退出码，None 表示没有旧事务。"""
    try:
        journal, _payload = read_bounded_json(journal_path, maximum=MAX_SPEC_BYTES * 2)
    except FileNotFoundError:
        return None
    expected_journal_items = [
        {
            **item,
            "staging_identity": item["staging_identity"].as_dict(),
            "sidecar_identity": item["sidecar_identity"].as_dict(),
        }
        for item in items
    ]
    required_keys = {
        "journal_version", "job_id", "phase", "created_at", "candidate_digest",
        "items", "captures", "catalog_committed",
    }
    phase = journal.get("phase") if isinstance(journal, dict) else None
    recovery_phases = {"completed-after-recovery", "rolled-back-after-recovery"}
    expected_keys = required_keys | ({"recovered_at"} if phase in recovery_phases else set())
    if (
        not isinstance(journal, dict)
        or set(journal) != expected_keys
        or type(journal.get("catalog_committed")) is not bool
        or not isinstance(journal.get("created_at"), str)
        or not journal.get("created_at")
        or not strict_json_equal(journal.get("items"), expected_journal_items)
        or type(journal.get("journal_version")) is not int
        or journal["journal_version"] != staging_cleanup.JOURNAL_VERSION
        or journal.get("job_id") != state["job_id"]
        or journal.get("candidate_digest") != staging_cleanup.candidate_digest(expected_journal_items)
    ):
        raise ManualReviewRequired("旧 cleanup journal 与冻结任务不一致")
    phase = str(phase or "")
    if phase in recovery_phases and (
        not isinstance(journal.get("recovered_at"), str) or not journal["recovered_at"]
    ):
        raise ManualReviewRequired("旧 cleanup journal 的恢复时间无效")
    committed = journal["catalog_committed"]
    if committed and phase not in {"catalog-committed", "completed", "completed-after-recovery"}:
        raise ManualReviewRequired("旧 cleanup journal 的提交阶段无效")
    if not committed and phase not in {
        "prepared", "capturing", "committing-catalog",
        "rolled-back", "rolled-back-after-recovery",
    }:
        raise ManualReviewRequired("旧 cleanup journal 的未提交阶段无效")
    if phase == "prepared" and journal["captures"] != []:
        raise ManualReviewRequired("prepared journal 不得包含捕获项")
    if phase in {"committing-catalog", "catalog-committed", "completed", "completed-after-recovery"}:
        _captures_by_index(items, journal["captures"])
    else:
        _captures_by_index(items, journal["captures"], require_complete=False)
    if committed and not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        # A historical transaction may already have committed the catalog and
        # moved bytes into quarantine.  With cleanup authority globally
        # revoked, never convert that state into irreversible unlink/purge.
        # Keeping quarantine and the journal intact is the only fail-closed
        # outcome; an operator must reconcile it manually.
        raise ManualReviewRequired(
            "清理证明暂停签发；已提交的暂存清理事务禁止继续 purge，quarantine 已保留"
        )
    if phase in {"completed", "completed-after-recovery"}:
        publish(state, status="running", phase="recovering-forward")
        freed = purge_committed(
            items,
            journal["captures"],
            job_fd,
            job_id=state["job_id"],
            candidate_digest=journal["candidate_digest"],
            keeper_guard=keeper_guard,
            staging_root_fd=staging_root_fd,
            quarantine_binding=quarantine_binding,
            lock_leases=lock_leases,
        )
        require_quarantine_path_binding(
            staging_root_fd, job_fd, state["job_id"], quarantine_binding,
        )
        require_lock_leases(lock_leases)
        keeper_guard.require_live()
        require_quarantine_path_binding(
            staging_root_fd, job_fd, state["job_id"], quarantine_binding,
        )
        publish(
            state,
            status="passed",
            phase="completed",
            completed_at=now(),
            completed_files=len(items),
            processed_bytes=sum(item["size"] for item in items),
            freed_bytes=freed,
            message="暂存清理事务已完成",
        )
        require_quarantine_path_binding(
            staging_root_fd, job_fd, state["job_id"], quarantine_binding,
        )
        require_lock_leases(lock_leases)
        keeper_guard.require_live()
        best_effort_prune_committed_empty_parents(
            items,
            journal["captures"],
            staging_root_fd=staging_root_fd,
            job_fd=job_fd,
            job_id=state["job_id"],
            quarantine_binding=quarantine_binding,
            keeper_guard=keeper_guard,
            lock_leases=lock_leases,
        )
        return 0
    publish(state, status="running", phase="recovering-forward" if committed else "recovering-rollback")
    freed = 0
    if not committed:
        require_lock_leases(lock_leases)
        reconcile_uncommitted(items, job_fd, journal["captures"])
    else:
        freed = purge_committed(
            items,
            journal["captures"],
            job_fd,
            job_id=state["job_id"],
            candidate_digest=journal["candidate_digest"],
            keeper_guard=keeper_guard,
            staging_root_fd=staging_root_fd,
            quarantine_binding=quarantine_binding,
            lock_leases=lock_leases,
        )
    if committed:
        require_quarantine_path_binding(
            staging_root_fd, job_fd, state["job_id"], quarantine_binding,
        )
        require_lock_leases(lock_leases)
        keeper_guard.require_live()
        journal.update({"phase": "completed-after-recovery", "recovered_at": now()})
        durable_json(journal_path, journal)
        require_quarantine_path_binding(
            staging_root_fd, job_fd, state["job_id"], quarantine_binding,
        )
        require_lock_leases(lock_leases)
        keeper_guard.require_live()
        publish(
            state,
            status="passed",
            phase="completed-after-recovery",
            completed_at=now(),
            completed_files=len(items),
            processed_bytes=sum(item["size"] for item in items),
            freed_bytes=freed,
            message=f"已前向恢复并完成 {len(items)} 个暂存副本清理",
        )
        require_quarantine_path_binding(
            staging_root_fd, job_fd, state["job_id"], quarantine_binding,
        )
        require_lock_leases(lock_leases)
        keeper_guard.require_live()
        best_effort_prune_committed_empty_parents(
            items,
            journal["captures"],
            staging_root_fd=staging_root_fd,
            job_fd=job_fd,
            job_id=state["job_id"],
            quarantine_binding=quarantine_binding,
            keeper_guard=keeper_guard,
            lock_leases=lock_leases,
        )
        return 0
    for item in items:
        metadata, _payload, _identity = read_sidecar(item, allow_after_rename=True)
        tape_catalog.record_staging(metadata, CHECKSUM_DIR)
    journal.update({"phase": "rolled-back-after-recovery", "recovered_at": now()})
    durable_json(journal_path, journal)
    publish(
        state,
        status="failed",
        phase="rolled-back-after-recovery",
        failed_at=now(),
        error="检测到未提交的暂存清理事务，已安全恢复全部公共文件；请重新预检",
        requires_manual_review=False,
    )
    return 1


def main(raw_spec_path: str, expected_spec_sha256: str | None = None) -> int:
    global _EXPECTED_STARTUP_JOB_ID, _EXPECTED_STARTUP_UNIT
    global _EXPECTED_STARTUP_CREATED_AT, _EXPECTED_STARTUP_LAUNCH_NONCE
    _EXPECTED_STARTUP_JOB_ID = None
    _EXPECTED_STARTUP_UNIT = None
    _EXPECTED_STARTUP_CREATED_AT = None
    _EXPECTED_STARTUP_LAUNCH_NONCE = None
    spec, _spec_path = validate_spec(raw_spec_path, expected_spec_sha256)
    _EXPECTED_STARTUP_JOB_ID = spec["job_id"]
    _EXPECTED_STARTUP_UNIT = spec["unit"]
    _EXPECTED_STARTUP_CREATED_AT = spec["created_at"]
    _EXPECTED_STARTUP_LAUNCH_NONCE = spec["launch_nonce"]
    previous, _previous_payload = read_bounded_json(STATE_FILE, maximum=MAX_SPEC_BYTES)
    if (
        previous.get("job_id") != spec["job_id"]
        or previous.get("unit") != spec["unit"]
        or previous.get("created_at") != spec["created_at"]
        or previous.get("launch_nonce") != spec["launch_nonce"]
    ):
        raise RuntimeError("cleanup worker launch generation no longer owns the global state")
    items = strict_items(spec)
    raw_proof_namespace = spec.get("proof_namespace")
    if raw_proof_namespace is None:
        if any(
            item["validation_mode"] != "offline-proof"
            or item["mount_session_id"] is not None
            for item in items
        ):
            raise ValueError("cleanup 离线候选夹带挂载上下文")
        proof_namespace = {}
        keeper_guard = OfflineCleanupGuard()
    else:
        mount_sessions = {item["mount_session_id"] for item in items}
        if len(mount_sessions) != 1 or None in mount_sessions:
            raise ValueError("cleanup 候选挂载会话不唯一")
        proof_namespace = staging_cleanup.strict_proof_namespace(
            raw_proof_namespace, next(iter(mount_sessions)),
        )
        keeper_guard = require_proof_namespace_runtime(proof_namespace)
    job_id = spec["job_id"]
    journal_path = Path(spec["journal_file"])
    created_at = spec["created_at"]
    state = {
        "job_id": job_id,
        "unit": spec.get("unit"),
        "launch_nonce": spec["launch_nonce"],
        "status": "queued",
        "phase": "waiting-for-locks",
        "created_at": created_at,
        "total_files": len(items),
        "total_bytes": sum(item["size"] for item in items),
        "completed_files": 0,
        "processed_bytes": 0,
        "freed_bytes": 0,
        "requires_manual_review": False,
    }

    for handled in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(handled, _signal_handler)

    with exclusive_lock(
        OPERATION_LOCK,
        "另一个磁带任务正在运行",
        liveness_check=keeper_guard.require_live,
    ) as operation_lease, exclusive_lock(
        STAGING_OPERATION_LOCK,
        "另一个暂存区任务正在运行",
        liveness_check=keeper_guard.require_live,
    ) as staging_lease:
        lock_leases = (operation_lease, staging_lease)
        require_lock_leases(lock_leases)
        keeper_guard.require_live()
        state = require_lock_handoff_state(spec)
        mount_root_fd = None
        if raw_proof_namespace is not None:
            if not MOUNT_DIR.is_mount():
                raise RuntimeError("LTFS 尚未挂载")
            root_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
            mount_root_fd = os.open(MOUNT_DIR, root_flags)
        keeper_guard.require_live()
        staging_root_fd, job_fd, quarantine_path = ensure_quarantine(job_id)
        quarantine_binding = quarantine_path_binding(staging_root_fd, job_fd, job_id)
        try:
            recovered = recover_existing_transaction(
                items=items,
                journal_path=journal_path,
                job_fd=job_fd,
                state=state,
                keeper_guard=keeper_guard,
                staging_root_fd=staging_root_fd,
                quarantine_binding=quarantine_binding,
                lock_leases=lock_leases,
            )
            if recovered is not None:
                return recovered
        except Exception as exc:
            publish(
                state,
                status="failed",
                phase="manual-review",
                failed_at=now(),
                error="清理事务恢复存在歧义，需要人工复核",
                private_error=f"{type(exc).__name__}: {exc}",
                requires_manual_review=True,
            )
            return 2
        if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
            publish(
                state,
                status="failed",
                phase="proof-issuance-disabled",
                failed_at=now(),
                error=staging_cleanup.CLEANUP_PROOF_DISABLED_REASON,
                requires_manual_review=False,
            )
            return 1
        publish(state)
        captures: list[dict] = []
        metadata_by_index: dict[int, dict] = {}
        journal = {
            "journal_version": staging_cleanup.JOURNAL_VERSION,
            "job_id": job_id,
            "phase": "prepared",
            "created_at": created_at,
            "candidate_digest": spec["candidate_digest"],
            "items": [
                {**item, "staging_identity": item["staging_identity"].as_dict(), "sidecar_identity": item["sidecar_identity"].as_dict()}
                for item in items
            ],
            "captures": captures,
            "catalog_committed": False,
        }
        keeper_guard.require_live()
        durable_json(journal_path, journal)
        try:
            publish(state, status="running", phase="validating", started_at=now())
            for index, item in enumerate(items):
                publish(
                    state,
                    status="running",
                    phase="checking-staging",
                    current_index=index + 1,
                    current_size=item["size"],
                    current_bytes=0,
                )
                metadata, _sidecar_payload, _sidecar_identity = read_sidecar(item)
                metadata_by_index[index] = metadata
                validate_staging_payload_identity(item)
                publish(state, current_bytes=item["size"])

                with validate_cleanup_authorization(item, mount_root_fd, proof_namespace):
                    parent_fd, basename, parent_binding = open_parent_fd(STAGING_DIR, item["name"])
                    expected_names = _capture_names(index, item)
                    capture = {
                        "index": index,
                        **expected_names,
                        "parent_binding": [list(part) for part in parent_binding],
                    }
                    captures.append(capture)
                    journal["captures"] = captures
                    journal["phase"] = "capturing"
                    durable_json(journal_path, journal)
                    publish(state, phase="capturing")
                    try:
                        try:
                            require_parent_chain(item["name"], parent_fd, parent_binding)
                            require_quarantine_path_binding(
                                staging_root_fd, job_fd, job_id, quarantine_binding,
                            )
                            require_lock_leases(lock_leases)
                            keeper_guard.require_live()
                            payload_name = expected_names["payload"]
                            staging_cleanup.rename_noreplace(parent_fd, basename, job_fd, payload_name)
                            require_quarantine_path_binding(
                                staging_root_fd, job_fd, job_id, quarantine_binding,
                            )
                            fsync_fd(parent_fd)
                            fsync_fd(job_fd)
                            require_parent_chain(item["name"], parent_fd, parent_binding)
                            captured_payload = quarantine_identity(job_fd, payload_name)
                            if not item["staging_identity"].same_after_rename(captured_payload):
                                raise ManualReviewRequired("原子捕获到的暂存文件不是冻结候选")
                            sidecar_public = staging_sidecar_name(item["name"])
                            sidecar_name = expected_names["sidecar"]
                            require_parent_chain(item["name"], parent_fd, parent_binding)
                            require_quarantine_path_binding(
                                staging_root_fd, job_fd, job_id, quarantine_binding,
                            )
                            require_lock_leases(lock_leases)
                            keeper_guard.require_live()
                            staging_cleanup.rename_noreplace(parent_fd, sidecar_public, job_fd, sidecar_name)
                            require_quarantine_path_binding(
                                staging_root_fd, job_fd, job_id, quarantine_binding,
                            )
                            fsync_fd(parent_fd)
                            fsync_fd(job_fd)
                            require_parent_chain(item["name"], parent_fd, parent_binding)
                            captured_sidecar = quarantine_identity(job_fd, sidecar_name)
                            if not item["sidecar_identity"].same_after_rename(captured_sidecar):
                                raise ManualReviewRequired("原子捕获到的 sidecar 不是冻结候选")
                            fsync_fd(parent_fd)
                            fsync_fd(job_fd)
                        except BaseException as capture_error:
                            if not parent_chain_matches(item["name"], parent_fd, parent_binding):
                                restore_to_open_parent(item, index, parent_fd, job_fd)
                                raise ManualReviewRequired("暂存父目录链已移出或替换；已通过原目录句柄恢复") from capture_error
                            raise
                    finally:
                        os.close(parent_fd)
                publish(
                    state,
                    completed_files=index + 1,
                    processed_bytes=sum(candidate["size"] for candidate in items[: index + 1]),
                    current_bytes=item["size"],
                )

            require_quarantine_path_binding(
                staging_root_fd, job_fd, job_id, quarantine_binding,
            )
            validate_captured_namespace(items, captures, job_fd, require_quarantine=True)
            publish(state, phase="committing-catalog")
            journal["phase"] = "committing-catalog"
            durable_json(journal_path, journal)
            for index, item in enumerate(items):
                require_quarantine_path_binding(
                    staging_root_fd, job_fd, job_id, quarantine_binding,
                )
                require_lock_leases(lock_leases)
                keeper_guard.require_live()
                tape_catalog.mark_staging_deleted(
                    metadata_by_index[index],
                    CHECKSUM_DIR,
                    cleanup_job_id=job_id,
                    cleanup_candidate_digest=spec["candidate_digest"],
                )
                require_quarantine_path_binding(
                    staging_root_fd, job_fd, job_id, quarantine_binding,
                )
                validate_captured_namespace(items, captures, job_fd, require_quarantine=True)
            validate_captured_namespace(items, captures, job_fd, require_quarantine=True)
            journal["catalog_committed"] = True
            journal["phase"] = "catalog-committed"
            durable_json(journal_path, journal)

            publish(state, phase="purging-quarantine")
            freed = purge_committed(
                items,
                captures,
                job_fd,
                job_id=job_id,
                candidate_digest=spec["candidate_digest"],
                keeper_guard=keeper_guard,
                staging_root_fd=staging_root_fd,
                quarantine_binding=quarantine_binding,
                lock_leases=lock_leases,
            )
            require_quarantine_path_binding(
                staging_root_fd, job_fd, job_id, quarantine_binding,
            )
            require_lock_leases(lock_leases)
            keeper_guard.require_live()
            journal["phase"] = "completed"
            durable_json(journal_path, journal)
            require_quarantine_path_binding(
                staging_root_fd, job_fd, job_id, quarantine_binding,
            )
            require_lock_leases(lock_leases)
            keeper_guard.require_live()
            publish(
                state,
                status="passed",
                phase="completed",
                completed_at=now(),
                completed_files=len(items),
                processed_bytes=sum(item["size"] for item in items),
                freed_bytes=freed,
                message=f"已安全删除 {len(items)} 个暂存副本",
            )
            require_quarantine_path_binding(
                staging_root_fd, job_fd, job_id, quarantine_binding,
            )
            require_lock_leases(lock_leases)
            keeper_guard.require_live()
            best_effort_prune_committed_empty_parents(
                items,
                captures,
                staging_root_fd=staging_root_fd,
                job_fd=job_fd,
                job_id=job_id,
                quarantine_binding=quarantine_binding,
                keeper_guard=keeper_guard,
                lock_leases=lock_leases,
            )
            return 0
        except BaseException as exc:
            manual = isinstance(exc, ManualReviewRequired)
            rollback_completed = False
            if not journal.get("catalog_committed"):
                try:
                    reconcile_uncommitted(items, job_fd, captures)
                    for metadata in metadata_by_index.values():
                        tape_catalog.record_staging(metadata, CHECKSUM_DIR)
                    journal["phase"] = "rolled-back"
                    durable_json(journal_path, journal)
                    rollback_completed = True
                except Exception as recovery_error:
                    manual = True
                    exc = ManualReviewRequired(
                        f"清理失败且回滚不完整：{type(recovery_error).__name__}"
                    )
            elif journal.get("catalog_committed"):
                # Catalog commit 后的异常可能是 signal、keeper 撤销或进程状态不确定。
                # 保留 quarantine 证据；仅允许下一次拥有完整 live keeper lease 的
                # startup recovery 执行前向 purge。
                manual = True
            publish(
                state,
                status="failed",
                phase="manual-review" if manual else "rolled-back" if rollback_completed else "preflight-failed",
                failed_at=now(),
                error=("清理事务需要人工复核" if manual else str(exc))[:1000],
                private_error=f"{type(exc).__name__}: {exc}",
                traceback=traceback.format_exc(),
                requires_manual_review=manual,
            )
            return 2 if manual else 1
        finally:
            os.close(job_fd)
            os.close(staging_root_fd)
            if mount_root_fd is not None:
                os.close(mount_root_fd)


_SAFE_STARTUP_FAILURE_PHASES = {
    "waiting-for-locks",
    "validating",
    "checking-staging",
    "hashing-staging",
    "startup-validation",
}


def startup_artifacts_require_manual(previous: dict) -> bool:
    job_id = previous.get("job_id")
    if type(job_id) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        return True
    journal_path = JOBS_DIR / f"{job_id}.staging-cleanup.journal.json"
    journal = None
    try:
        journal, _payload = read_bounded_json(journal_path, maximum=MAX_SPEC_BYTES * 2)
    except FileNotFoundError:
        pass
    except Exception:
        return True
    if journal is not None:
        phase = journal.get("phase")
        committed = journal.get("catalog_committed")
        if (
            journal.get("job_id") != job_id
            or type(phase) is not str
            or type(committed) is not bool
            or (
                phase in {"completed", "completed-after-recovery"}
                and committed is not True
            )
            or (
                phase in {"rolled-back", "rolled-back-after-recovery"}
                and committed is not False
            )
            or phase not in {
                "completed", "completed-after-recovery",
                "rolled-back", "rolled-back-after-recovery",
            }
        ):
            return True
    quarantine = STAGING_DIR / QUARANTINE_ROOT_NAME / job_id
    try:
        info = quarantine.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        return True
    try:
        return any(quarantine.iterdir())
    except OSError:
        return True


def publish_startup_failure(exc: Exception) -> None:
    try:
        previous, _payload = read_bounded_json(STATE_FILE, maximum=MAX_SPEC_BYTES)
    except FileNotFoundError:
        previous = {}
    except Exception:
        # Preserve malformed authority in place so the monitor projects it as
        # state-validation-failed/manual-review instead of normalizing it.
        return
    expected = {
        "job_id": _EXPECTED_STARTUP_JOB_ID,
        "unit": _EXPECTED_STARTUP_UNIT,
        "created_at": _EXPECTED_STARTUP_CREATED_AT,
        "launch_nonce": _EXPECTED_STARTUP_LAUNCH_NONCE,
    }
    if (
        not isinstance(previous, dict)
        or previous.get("status") == "passed"
        or any(type(expected[field]) is not str for field in _GENERATION_FIELDS)
        or not _generation_matches(previous, expected)
    ):
        return
    phase = previous.get("phase")
    manual = (
        not previous
        or previous.get("requires_manual_review") is True
        or type(phase) is not str
        or phase not in _SAFE_STARTUP_FAILURE_PHASES
        or startup_artifacts_require_manual(previous)
    )
    previous.update({
        "status": "failed",
        "phase": "manual-review" if manual else "startup-validation",
        "failed_at": now(),
        "error": (
            "清理任务启动校验失败，已有事务状态需要人工复核"
            if manual
            else "清理任务启动校验失败"
        ),
        "private_error": f"{type(exc).__name__}: {exc}",
        "traceback": traceback.format_exc(),
        "requires_manual_review": manual,
    })
    durable_json(STATE_FILE, previous)


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None))
    except Exception as exc:
        try:
            publish_startup_failure(exc)
        except Exception:
            pass
        raise
