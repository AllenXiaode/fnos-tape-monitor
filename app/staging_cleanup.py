#!/usr/bin/env python3
"""暂存副本清理的严格证明、发现边界和 Linux 原子捕获原语。"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import ctypes
import errno
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import stat
from typing import Callable, Iterator
import unicodedata

# Version 4 is an explicitly logical cleanup authorization.  It attests an
# exact complete O_DIRECT byte-count/SHA-256 read in the isolated read-only
# namespace; it does *not* claim that every byte crossed the physical-medium
# boundary.  Historical v2/v3 proofs remain displayable but never authorize a
# cleanup transaction because both the version and exact schema are checked.
PROOF_VERSION = 4
CLEANUP_PROOF_ASSURANCE = "o_direct-full-read-sha256"
CLEANUP_PROOF_ISSUANCE_ENABLED = True
CLEANUP_PROOF_DISABLED_REASON = "当前版本未启用暂存清理授权"
# Bump the journal contract together with the authorization semantics.  A
# committed v1 journal could have been admitted by a historical v2/v3 proof and
# must therefore stop for manual review instead of being forward-purged.
JOURNAL_VERSION = 2
RENAME_NOREPLACE = 1
AT_FDCWD = -100
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MEDIA_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
INVOCATION_ID_RE = re.compile(r"^[0-9a-f]{32}$")
BOOT_ID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
CHUNK = 4 * 1024 * 1024
MOUNT_SESSION_GUARD_VERSION = 2


class DiscoveryLimitError(RuntimeError):
    """暂存树扫描超过明确上限。"""


@dataclass(frozen=True)
class StrictIdentity:
    dev: int
    ino: int
    mode: int
    nlink: int
    size: int
    mtime_ns: int
    ctime_ns: int

    @classmethod
    def from_stat(cls, info: os.stat_result) -> "StrictIdentity":
        return cls(
            dev=int(info.st_dev),
            ino=int(info.st_ino),
            mode=int(info.st_mode),
            nlink=int(info.st_nlink),
            size=int(info.st_size),
            mtime_ns=int(info.st_mtime_ns),
            ctime_ns=int(info.st_ctime_ns),
        )

    @classmethod
    def from_mapping(cls, value: object) -> "StrictIdentity":
        if not isinstance(value, dict) or set(value) != {
            "dev", "ino", "mode", "nlink", "size", "mtime_ns", "ctime_ns",
        }:
            raise ValueError("文件身份字段不完整")
        fields = {}
        for key in ("dev", "ino", "mode", "nlink", "size", "mtime_ns", "ctime_ns"):
            item = value[key]
            if type(item) is not int or item < 0:
                raise ValueError("文件身份字段无效")
            fields[key] = item
        return cls(**fields)

    def as_dict(self) -> dict:
        return asdict(self)

    def regular_single_link(self) -> bool:
        return stat.S_ISREG(self.mode) and self.nlink == 1

    def same_after_rename(self, other: "StrictIdentity") -> bool:
        """rename 会更新 ctime；其余捕获身份必须一致。"""
        return (
            self.dev,
            self.ino,
            self.mode,
            self.nlink,
            self.size,
            self.mtime_ns,
        ) == (
            other.dev,
            other.ino,
            other.mode,
            other.nlink,
            other.size,
            other.mtime_ns,
        )


def canonical_tape_path(value: object) -> str:
    if type(value) is not str or value != unicodedata.normalize("NFC", value):
        raise ValueError("磁带路径不是原始 NFC 字符串")
    raw = value
    if not raw or raw != raw.strip() or "\\" in raw or raw.startswith("/") or raw.endswith("/") or "//" in raw:
        raise ValueError("磁带路径无效")
    parts = PurePosixPath(raw).parts
    if not parts or any(part in {"", ".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("磁带路径无效")
    normalized = "/".join(parts)
    if normalized != raw:
        raise ValueError("磁带路径不是规范形式")
    return normalized


def canonical_staging_path(value: object) -> str:
    if type(value) is not str or value != unicodedata.normalize("NFC", value):
        raise ValueError("暂存路径不是原始 NFC 字符串")
    raw = value
    if not raw or raw != raw.strip() or "\\" in raw or raw.startswith("/") or raw.endswith("/") or "//" in raw:
        raise ValueError("暂存路径无效")
    parts = PurePosixPath(raw).parts
    if not parts or any(part in {"", ".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("暂存路径无效")
    normalized = "/".join(parts)
    if normalized != raw:
        raise ValueError("暂存路径不是规范形式")
    return normalized


def _strict_nonnegative_int(value: object) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("整数值无效")
    return value


def _safe_sha(value: object) -> str:
    if type(value) is not str:
        raise ValueError("SHA-256 类型无效")
    text = value.lower()
    if not SHA256_RE.fullmatch(text):
        raise ValueError("SHA-256 无效")
    return text


def strict_present_record(record: object) -> bool:
    try:
        if type(record) is not dict:
            return False
        if record.get("record_type") != "media-sha256":
            return False
        serial = record.get("media_serial")
        if type(serial) is not str or not MEDIA_RE.fullmatch(serial):
            return False
        canonical_tape_path(record.get("tape_path"))
        _strict_nonnegative_int(record.get("size"))
        _safe_sha(record.get("sha256"))
        if type(record.get("archive_generation_id")) is not str or not record["archive_generation_id"]:
            return False
        if any(record.get(key) not in {None, ""} for key in (
            "logical_deleted_at", "deleted_at", "staging_deleted_at",
        )):
            return False
        return record.get("catalog_state") == "present" and record.get("present_on_last_sync") is True
    except (TypeError, ValueError):
        return False


def archive_generation_payload(record: dict) -> dict:
    if not strict_present_record(record):
        raise ValueError("catalog 记录不是严格当前文件记录")
    generation_id = record.get("archive_generation_id")
    if type(generation_id) is not str or not generation_id:
        raise ValueError("catalog 记录缺少显式归档代际")
    return {
        "media_serial": record["media_serial"],
        "tape_path": canonical_tape_path(record["tape_path"]),
        "size": _strict_nonnegative_int(record["size"]),
        "sha256": _safe_sha(record["sha256"]),
        "archive_generation_id": generation_id,
    }


def archive_generation_fingerprint(record: dict) -> str:
    payload = json.dumps(
        archive_generation_payload(record),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def make_readback_proof(
    *,
    record: dict,
    media_serial: str,
    tape_path: str,
    mount_session_id: str,
    proof_namespace: dict,
    root_mount_id: int,
    target_mount_id: int,
    mount_root_identity: StrictIdentity,
    target_identity: StrictIdentity,
    readback_sha256: str,
    read_size: int,
    readback_io_mode: str,
    physical_read_evidence: dict | None = None,
    keeper_guard: object,
    verification_job_id: str,
    verified_at: str,
) -> dict:
    if not CLEANUP_PROOF_ISSUANCE_ENABLED:
        raise RuntimeError(CLEANUP_PROOF_DISABLED_REASON)
    if not strict_present_record(record):
        raise ValueError("catalog 记录不是严格当前文件记录")
    expected_size = _strict_nonnegative_int(record.get("size"))
    expected_sha = _safe_sha(record.get("sha256"))
    if type(media_serial) is not str or record.get("media_serial") != media_serial:
        raise ValueError("物理介质身份不一致")
    canonical = canonical_tape_path(tape_path)
    if canonical != canonical_tape_path(record.get("tape_path")):
        raise ValueError("磁带路径不一致")
    if type(mount_session_id) is not str or not SHA256_RE.fullmatch(mount_session_id):
        raise ValueError("挂载会话标识无效")
    frozen_namespace = strict_proof_namespace(proof_namespace, mount_session_id)
    guard_check = getattr(keeper_guard, "require_live", None)
    guard_expected = getattr(keeper_guard, "expected", None)
    if not callable(guard_check) or strict_proof_namespace(guard_expected, mount_session_id) != frozen_namespace:
        raise ValueError("清理证明缺少匹配的 KeeperGuard")
    guard_check()
    live_namespace_identity = linux_mount_namespace_identity()
    if live_namespace_identity != (
        frozen_namespace["mount_namespace_dev"],
        frozen_namespace["mount_namespace_ino"],
    ):
        raise ValueError("当前 mount namespace 与清理证明命名空间不一致")
    for value in (root_mount_id, target_mount_id):
        if type(value) is not int or value < 0:
            raise ValueError("挂载快照字段无效")
    if root_mount_id != target_mount_id:
        raise ValueError("磁带目标不属于回读挂载根")
    if not stat.S_ISDIR(mount_root_identity.mode):
        raise ValueError("磁带挂载根不是目录")
    if not target_identity.regular_single_link():
        raise ValueError("磁带目标不是单链接普通文件")
    if target_identity.size != expected_size:
        raise ValueError("磁带目标大小不一致")
    if _strict_nonnegative_int(read_size) != expected_size or _safe_sha(readback_sha256) != expected_sha:
        raise ValueError("完整回读结果与当前归档代际不一致")
    if readback_io_mode != "o_direct":
        raise ValueError("完整回读未使用 O_DIRECT，拒绝生成清理证明")
    if type(verification_job_id) is not str or not verification_job_id:
        raise ValueError("回读任务标识无效")
    if type(verified_at) is not str or not verified_at:
        raise ValueError("回读时间无效")
    return {
        "proof_version": PROOF_VERSION,
        "assurance": CLEANUP_PROOF_ASSURANCE,
        "verification_mode": "full-payload-sha256",
        "readback_io_mode": "o_direct",
        "status": "passed",
        "verified_at": verified_at,
        "authorization_issued_at": verified_at,
        "authorization_source": "live-read",
        "verification_job_id": verification_job_id,
        "media_serial": media_serial,
        "tape_path": canonical,
        "archive_generation_id": record["archive_generation_id"],
        "generation_fingerprint": archive_generation_fingerprint(record),
        "expected_size": expected_size,
        "actual_size": read_size,
        "target_mtime_ns": target_identity.mtime_ns,
        "expected_sha256": expected_sha,
        "readback_sha256": expected_sha,
    }


def make_backfilled_readback_proof(
    *,
    record: dict,
    verification: dict,
    media_serial: str,
    tape_path: str,
    mount_session_id: str,
    current_proof_namespace: dict,
    root_mount_id: int,
    target_mount_id: int,
    mount_root_identity: StrictIdentity,
    target_identity: StrictIdentity,
    authorization_issued_at: str,
) -> dict:
    """Create one audited v4 authorization from a persisted policy-disabled read.

    This does not claim a new read.  Callers must hold the operation lock and
    obtain the supplied current target context from the isolated namespace.
    The catalog CAS attach operation independently rechecks the frozen original
    verification before making this proof visible.
    """
    if not CLEANUP_PROOF_ISSUANCE_ENABLED:
        raise RuntimeError(CLEANUP_PROOF_DISABLED_REASON)
    if not strict_present_record(record) or not isinstance(verification, dict):
        raise ValueError("历史完整回读或当前 catalog 代际无效")
    expected_size = _strict_nonnegative_int(record.get("size"))
    expected_sha = _safe_sha(record.get("sha256"))
    verified_at = verification.get("verified_at")
    verification_job_id = verification.get("job_id")
    if (
        verification.get("status") != "passed"
        or verification.get("verified") is not True
        or verification.get("readback_io_mode") != "o_direct"
        or verification.get("readback_status") != "passed"
        or verification.get("full_readback_verified") is not True
        or verification.get("actual_size") != expected_size
        or _safe_sha(verification.get("readback_sha256")) != expected_sha
        or type(verification.get("stat_mtime_ns")) is not int
        or verification["stat_mtime_ns"] < 0
        or type(verified_at) is not str
        or not verified_at
        or type(verification_job_id) is not str
        or not verification_job_id
    ):
        raise ValueError("历史任务不满足 v4 O_DIRECT 完整回读迁移条件")
    if (
        type(media_serial) is not str
        or record.get("media_serial") != media_serial
        or canonical_tape_path(tape_path) != canonical_tape_path(record.get("tape_path"))
    ):
        raise ValueError("迁移目标介质或路径与当前 catalog 不一致")
    if type(mount_session_id) is not str or not SHA256_RE.fullmatch(mount_session_id):
        raise ValueError("当前挂载会话标识无效")
    strict_proof_namespace(current_proof_namespace, mount_session_id)
    if (
        type(root_mount_id) is not int
        or type(target_mount_id) is not int
        or root_mount_id < 0
        or root_mount_id != target_mount_id
        or not stat.S_ISDIR(mount_root_identity.mode)
        or not target_identity.regular_single_link()
        or target_identity.size != expected_size
        or target_identity.mtime_ns != verification["stat_mtime_ns"]
    ):
        raise ValueError("当前磁带目标与历史 O_DIRECT 完整回读身份不一致")
    if type(authorization_issued_at) is not str or not authorization_issued_at:
        raise ValueError("清理授权迁移时间无效")
    return {
        "proof_version": PROOF_VERSION,
        "assurance": CLEANUP_PROOF_ASSURANCE,
        "verification_mode": "full-payload-sha256",
        "readback_io_mode": "o_direct",
        "status": "passed",
        "verified_at": verified_at,
        "authorization_issued_at": authorization_issued_at,
        "authorization_source": "logical-v4-backfill",
        "verification_job_id": verification_job_id,
        "media_serial": media_serial,
        "tape_path": canonical_tape_path(tape_path),
        "archive_generation_id": record["archive_generation_id"],
        "generation_fingerprint": archive_generation_fingerprint(record),
        "expected_size": expected_size,
        "actual_size": expected_size,
        "target_mtime_ns": target_identity.mtime_ns,
        "expected_sha256": expected_sha,
        "readback_sha256": expected_sha,
    }


def validate_readback_proof_binding(
    record: dict,
    proof: object,
    *,
    media_serial: str,
    tape_path: str,
) -> bool:
    """Validate the durable v4 generation/O_DIRECT/SHA authorization only."""
    if not CLEANUP_PROOF_ISSUANCE_ENABLED:
        return False
    try:
        if not strict_present_record(record) or not isinstance(proof, dict):
            return False
        if set(proof) != {
            "proof_version", "assurance", "verification_mode", "readback_io_mode",
            "status", "verified_at", "authorization_issued_at",
            "authorization_source", "verification_job_id", "media_serial",
            "tape_path", "archive_generation_id", "generation_fingerprint",
            "expected_size", "actual_size", "target_mtime_ns", "expected_sha256",
            "readback_sha256",
        }:
            return False
        if (
            type(proof.get("proof_version")) is not int
            or proof.get("proof_version") != PROOF_VERSION
            or proof.get("assurance") != CLEANUP_PROOF_ASSURANCE
            or proof.get("verification_mode") != "full-payload-sha256"
            or proof.get("readback_io_mode") != "o_direct"
            or proof.get("status") != "passed"
            or proof.get("authorization_source") not in {
                "live-read", "logical-v4-backfill",
            }
        ):
            return False
        string_fields = (
            "assurance", "verification_mode", "readback_io_mode", "status",
            "verified_at", "authorization_issued_at", "authorization_source",
            "verification_job_id", "media_serial", "tape_path",
            "archive_generation_id", "generation_fingerprint", "expected_sha256",
            "readback_sha256",
        )
        if any(type(proof.get(key)) is not str or not proof[key] for key in string_fields):
            return False
        if (
            type(media_serial) is not str
            or proof.get("media_serial") != media_serial
            or record.get("media_serial") != media_serial
        ):
            return False
        canonical = canonical_tape_path(tape_path)
        if (
            proof.get("tape_path") != canonical
            or canonical_tape_path(record.get("tape_path")) != canonical
            or proof.get("archive_generation_id") != record.get("archive_generation_id")
        ):
            return False
        expected_size = _strict_nonnegative_int(record.get("size"))
        if (
            type(proof.get("expected_size")) is not int
            or type(proof.get("actual_size")) is not int
            or type(proof.get("target_mtime_ns")) is not int
            or proof.get("target_mtime_ns") < 0
            or proof.get("expected_size") != expected_size
            or proof.get("actual_size") != expected_size
        ):
            return False
        expected_sha = _safe_sha(record.get("sha256"))
        return bool(
            proof.get("expected_sha256") == expected_sha
            and proof.get("readback_sha256") == expected_sha
            and proof.get("generation_fingerprint") == archive_generation_fingerprint(record)
        )
    except (TypeError, ValueError):
        return False


def validate_readback_proof(
    record: dict,
    proof: object,
    *,
    media_serial: str,
    tape_path: str,
    mount_session_id: str,
    current_proof_namespace: dict,
    root_mount_id: int,
    target_mount_id: int,
    mount_root_identity: StrictIdentity,
    target_identity: StrictIdentity,
) -> bool:
    if not CLEANUP_PROOF_ISSUANCE_ENABLED:
        return False
    try:
        if not validate_readback_proof_binding(
            record,
            proof,
            media_serial=media_serial,
            tape_path=tape_path,
        ):
            return False
        if type(mount_session_id) is not str or not SHA256_RE.fullmatch(mount_session_id):
            return False
        # Proof issuance required a live KeeperGuard in the isolated namespace.
        # At cleanup, validate a fresh current namespace and target snapshot
        # under the operation lock; do not make a short-lived keeper PID/session
        # part of the durable authorization.
        strict_proof_namespace(current_proof_namespace, mount_session_id)
        if any(type(value) is not int or value < 0 for value in (
            root_mount_id, target_mount_id,
        )):
            return False
        if (
            root_mount_id != target_mount_id
        ):
            return False
        expected_size = _strict_nonnegative_int(record.get("size"))
        return (
            stat.S_ISDIR(mount_root_identity.mode)
            and target_identity.regular_single_link()
            and target_identity.size == expected_size
            and target_identity.mtime_ns == proof.get("target_mtime_ns")
        )
    except (TypeError, ValueError):
        return False


def proof_digest(proof: dict) -> str:
    payload = json.dumps(proof, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def candidate_digest(items: list[dict]) -> str:
    payload = json.dumps(items, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def linux_mount_id(fd: int) -> int:
    text = Path(f"/proc/self/fdinfo/{int(fd)}").read_text(encoding="utf-8")
    for line in text.splitlines():
        if line.startswith("mnt_id:"):
            value = int(line.split(":", 1)[1].strip())
            if value < 0:
                break
            return value
    raise RuntimeError("无法读取当前挂载会话 mnt_id")


def linux_mount_namespace_ino() -> int:
    return linux_mount_namespace_identity()[1]


def linux_mount_namespace_identity() -> tuple[int, int]:
    info = os.stat("/proc/self/ns/mnt", follow_symlinks=True)
    identity = (int(info.st_dev), int(info.st_ino))
    if identity[0] <= 0 or identity[1] <= 1:
        raise RuntimeError("无法读取 mount namespace 身份")
    return identity


def strict_proof_namespace(value: object, mount_session_id: str) -> dict:
    if not isinstance(value, dict) or set(value) != {
        "schema_version", "unit", "keeper_invocation_id", "keeper_main_pid",
        "keeper_pid_start_time_ticks", "mount_namespace_dev", "mount_namespace_ino",
        "boot_id", "ltfs_unit", "ltfs_invocation_id", "mount_session_id",
        "policy_sha256", "path_bindings_sha256",
    }:
        raise ValueError("proof namespace schema is invalid")
    if type(value.get("schema_version")) is not int or value["schema_version"] != 2:
        raise ValueError("proof namespace schema version is invalid")
    if type(mount_session_id) is not str or not SHA256_RE.fullmatch(mount_session_id):
        raise ValueError("proof namespace mount session is invalid")
    if value.get("mount_session_id") != mount_session_id:
        raise ValueError("proof namespace mount session does not match")
    unit = value.get("unit")
    if not re.fullmatch(
        rf"fnos-tape-proof-ns-{re.escape(mount_session_id)}\.service",
        unit if type(unit) is str else "",
    ):
        raise ValueError("proof namespace unit is invalid")
    for key in (
        "keeper_main_pid", "keeper_pid_start_time_ticks",
        "mount_namespace_dev", "mount_namespace_ino",
    ):
        if type(value.get(key)) is not int or value[key] <= 1:
            raise ValueError(f"proof namespace {key} is invalid")
    if type(value.get("keeper_invocation_id")) is not str or not INVOCATION_ID_RE.fullmatch(value["keeper_invocation_id"]):
        raise ValueError("proof namespace keeper invocation is invalid")
    if type(value.get("ltfs_invocation_id")) is not str or not INVOCATION_ID_RE.fullmatch(value["ltfs_invocation_id"]):
        raise ValueError("proof namespace LTFS invocation is invalid")
    if type(value.get("boot_id")) is not str or not BOOT_ID_RE.fullmatch(value["boot_id"]):
        raise ValueError("proof namespace boot identity is invalid")
    if type(value.get("ltfs_unit")) is not str or not re.fullmatch(r"[A-Za-z0-9_.@:-]+\.service", value["ltfs_unit"]):
        raise ValueError("proof namespace LTFS unit is invalid")
    _safe_sha(value.get("policy_sha256"))
    _safe_sha(value.get("path_bindings_sha256"))
    return dict(value)


def strict_mount_session_guard(value: object) -> dict:
    """Validate the stable authority that identifies one live LTFS activation."""
    required = {
        "schema_version", "media_serial", "boot_id", "ltfs_unit",
        "ltfs_invocation_id", "ltfs_main_pid", "ltfs_pid_start_time_ticks",
        "mount_root_dev", "mount_root_ino", "mount_root_mode",
    }
    if type(value) is not dict or set(value) != required:
        raise ValueError("LTFS 挂载会话 guard schema 无效")
    if value.get("schema_version") != MOUNT_SESSION_GUARD_VERSION:
        raise ValueError("LTFS 挂载会话 guard 版本无效")
    if type(value.get("media_serial")) is not str or not MEDIA_RE.fullmatch(value["media_serial"]):
        raise ValueError("LTFS 挂载会话介质身份无效")
    if type(value.get("boot_id")) is not str or not BOOT_ID_RE.fullmatch(value["boot_id"]):
        raise ValueError("LTFS 挂载会话 boot identity 无效")
    if type(value.get("ltfs_unit")) is not str or not re.fullmatch(
        r"[A-Za-z0-9_.@:-]+\.service", value["ltfs_unit"]
    ):
        raise ValueError("LTFS 挂载会话 unit 无效")
    if type(value.get("ltfs_invocation_id")) is not str or not INVOCATION_ID_RE.fullmatch(
        value["ltfs_invocation_id"]
    ):
        raise ValueError("LTFS 挂载会话 invocation identity 无效")
    for key in ("ltfs_main_pid", "ltfs_pid_start_time_ticks"):
        if type(value.get(key)) is not int or value[key] <= 1:
            raise ValueError(f"LTFS 挂载会话 {key} 无效")
    if type(value.get("mount_root_ino")) is not int or value["mount_root_ino"] <= 0:
        raise ValueError("LTFS 挂载会话 mount_root_ino 无效")
    if type(value.get("mount_root_dev")) is not int or value["mount_root_dev"] < 0:
        raise ValueError("LTFS 挂载会话 mount_root_dev 无效")
    if type(value.get("mount_root_mode")) is not int or not stat.S_ISDIR(value["mount_root_mode"]):
        raise ValueError("LTFS 挂载会话根目录类型无效")
    return dict(value)


def stable_mount_session_id(guard: object) -> str:
    """Hash only mount-lifecycle evidence; normal LTFS metadata writes stay stable."""
    frozen = strict_mount_session_guard(guard)
    return hashlib.sha256(
        json.dumps(frozen, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def mount_session_id(media_serial: str, root_fd: int) -> str:
    """Legacy v1 session fingerprint retained only for old records and tests."""
    if type(media_serial) is not str or not MEDIA_RE.fullmatch(media_serial):
        raise ValueError("物理介质身份无效")
    serial = media_serial
    boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
    root = StrictIdentity.from_stat(os.fstat(root_fd))
    if not stat.S_ISDIR(root.mode):
        raise RuntimeError("挂载根不是目录")
    payload = {
        "boot_id": boot_id,
        "media_serial": serial,
        "mount_namespace_ino": linux_mount_namespace_ino(),
        "root_mnt_id": linux_mount_id(root_fd),
        "root_identity": root.as_dict(),
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def hash_opened_regular(
    stream,
    expected: StrictIdentity,
    progress: Callable[[int], None] | None = None,
) -> tuple[str, int, StrictIdentity]:
    initial = StrictIdentity.from_stat(os.fstat(stream.fileno()))
    if initial != expected or not initial.regular_single_link():
        raise RuntimeError("打开后的文件身份与冻结候选不一致")
    digest = hashlib.sha256()
    total = 0
    while True:
        chunk = stream.read(CHUNK)
        if not chunk:
            break
        digest.update(chunk)
        total += len(chunk)
        if progress is not None:
            progress(total)
    final = StrictIdentity.from_stat(os.fstat(stream.fileno()))
    if final != initial:
        raise RuntimeError("完整读取期间文件身份发生变化")
    return digest.hexdigest(), total, final


def iter_staging_bounded(
    root: Path,
    *,
    max_entries: int,
    max_depth: int,
    max_path_bytes: int,
) -> Iterator[tuple[str, StrictIdentity]]:
    """描述符相对、无跟随、全访问量受限的暂存文件枚举。"""
    if type(max_entries) is not int or max_entries < 1:
        raise ValueError("扫描条目上限无效")
    if type(max_depth) is not int or max_depth < 0:
        raise ValueError("扫描深度上限无效")
    if type(max_path_bytes) is not int or max_path_bytes < 1:
        raise ValueError("扫描路径预算无效")
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    root_fd = os.open(Path(root), flags)
    visited = 0
    path_bytes = 0

    def walk(directory_fd: int, parts: tuple[str, ...], depth: int):
        nonlocal visited, path_bytes
        entries = []
        with os.scandir(directory_fd) as scan:
            for entry in scan:
                visited += 1
                if visited > max_entries:
                    raise DiscoveryLimitError("暂存树访问条目超过安全上限")
                name = unicodedata.normalize("NFC", entry.name)
                encoded = len(name.encode("utf-8")) + (1 if parts else 0)
                path_bytes += encoded
                if path_bytes > max_path_bytes:
                    raise DiscoveryLimitError("暂存树路径总量超过安全上限")
                entries.append((name, entry.stat(follow_symlinks=False)))
        entries.sort(key=lambda item: item[0])
        for name, info in entries:
            if name.startswith("."):
                continue
            current_parts = (*parts, name)
            if stat.S_ISDIR(info.st_mode):
                if depth >= max_depth:
                    raise DiscoveryLimitError("暂存树目录深度超过安全上限")
                child_fd = os.open(name, flags, dir_fd=directory_fd)
                try:
                    yield from walk(child_fd, current_parts, depth + 1)
                finally:
                    os.close(child_fd)
            elif stat.S_ISREG(info.st_mode) and not name.endswith(".meta.json"):
                # Validate the complete file path, not a partial directory
                # prefix. A directory component ending in a space is valid in
                # an already archived relative path, while validating that
                # prefix alone would incorrectly treat the component's space
                # as trailing whitespace for the whole path and abort the
                # entire cleanup scan.
                relative = canonical_staging_path("/".join(current_parts))
                yield relative, StrictIdentity.from_stat(info)

    try:
        yield from walk(root_fd, (), 0)
    finally:
        os.close(root_fd)


def _renameat2_callable():
    try:
        libc = ctypes.CDLL(None, use_errno=True)
    except OSError:
        return None
    function = getattr(libc, "renameat2", None)
    if function is None:
        return None
    function.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    function.restype = ctypes.c_int
    return function


def _syscall_number() -> int | None:
    if platform.system() != "Linux":
        return None
    machine = platform.machine().lower()
    return {
        "x86_64": 316,
        "amd64": 316,
        "aarch64": 276,
        "arm64": 276,
    }.get(machine)


def rename_noreplace_supported() -> bool:
    return _renameat2_callable() is not None or _syscall_number() is not None


def rename_noreplace(source_fd: int, source_name: str, destination_fd: int, destination_name: str) -> None:
    source = os.fsencode(source_name)
    destination = os.fsencode(destination_name)
    function = _renameat2_callable()
    if function is not None:
        result = function(source_fd, source, destination_fd, destination, RENAME_NOREPLACE)
    else:
        number = _syscall_number()
        if number is None:
            raise RuntimeError("系统不支持 renameat2(RENAME_NOREPLACE)")
        libc = ctypes.CDLL(None, use_errno=True)
        syscall = libc.syscall
        syscall.restype = ctypes.c_long
        result = syscall(number, source_fd, source, destination_fd, destination, RENAME_NOREPLACE)
    if result == 0:
        return
    error = ctypes.get_errno()
    if error == errno.EEXIST:
        raise FileExistsError(error, os.strerror(error), destination_name)
    if error in {errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP}:
        raise RuntimeError("文件系统不支持安全的不覆盖原子捕获")
    raise OSError(error, os.strerror(error), source_name)
