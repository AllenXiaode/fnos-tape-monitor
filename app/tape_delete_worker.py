#!/usr/bin/env python3
"""Serialized, medium-bound LTFS logical file and directory deletion."""
from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
from tape_devices import require_write_mode
from pathlib import Path
import re
import stat
import sys
import traceback
import unicodedata

import tape_catalog
import tape_directory_delete

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
STATE_FILE = Path(os.environ.get("TAPE_MONITOR_DELETE_STATE", str(JOBS_DIR / "tape-delete-v3.json")))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_LTFS_MOUNT", "/mnt/tape-ltfs"))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
MOUNT_ID_READER = tape_directory_delete.linux_mount_id
MAX_SPEC_BYTES = 8 * 1024 * 1024
MAX_AUDIT_BYTES = 2 * 1024 * 1024
MAX_AUDIT_BACKUPS = 5
MAX_CATALOG_RECORD_BYTES = 2 * 1024 * 1024


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def _fsync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{os.urandom(6).hex()}.tmp")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(temp, flags, 0o640)
    try:
        payload = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        os.write(fd, payload)
        os.fchmod(fd, 0o640)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temp, path)
    _fsync_directory(path.parent)


def _safe_owned_regular(info: os.stat_result, label: str) -> None:
    if not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"{label} 不是普通文件")
    if int(info.st_uid) != int(os.geteuid()):
        raise RuntimeError(f"{label} 所有者不可信")
    if info.st_mode & 0o022:
        raise RuntimeError(f"{label} 不允许组或其他用户写入")


def append_audit(event: dict) -> None:
    """Append one bounded durable audit event under an independent lock."""
    CHECKSUM_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
    lock_path = CHECKSUM_DIR / ".delete-audit.lock"
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    lock_fd = os.open(lock_path, flags, 0o600)
    try:
        _safe_owned_regular(os.fstat(lock_fd), "删除审计锁")
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        audit_path = CHECKSUM_DIR / "delete-audit.jsonl"
        try:
            existing = os.stat(audit_path, follow_symlinks=False)
        except FileNotFoundError:
            existing = None
        if existing is not None:
            _safe_owned_regular(existing, "删除审计日志")
            if int(existing.st_size) >= MAX_AUDIT_BYTES:
                rotated = CHECKSUM_DIR / f"delete-audit.{dt.datetime.now().strftime('%Y%m%dT%H%M%S')}.{os.getpid()}.{os.urandom(4).hex()}.jsonl"
                try:
                    os.stat(rotated, follow_symlinks=False)
                except FileNotFoundError:
                    pass
                else:
                    raise RuntimeError("删除审计日志轮转目标已存在")
                os.rename(audit_path, rotated)
                _fsync_directory(CHECKSUM_DIR)
                backups = sorted(CHECKSUM_DIR.glob("delete-audit.*.jsonl"), key=lambda item: item.name)
                for old in backups[:-MAX_AUDIT_BACKUPS]:
                    _safe_owned_regular(os.stat(old, follow_symlinks=False), "删除审计轮转日志")
                    old.unlink()
                _fsync_directory(CHECKSUM_DIR)
        payload = (json.dumps({"at": now(), **event}, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        if len(payload) > 16 * 1024:
            raise RuntimeError("删除审计事件超过大小上限")
        audit_flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        audit_fd = os.open(audit_path, audit_flags, 0o640)
        try:
            _safe_owned_regular(os.fstat(audit_fd), "删除审计日志")
            os.write(audit_fd, payload)
            os.fsync(audit_fd)
        finally:
            os.close(audit_fd)
        _fsync_directory(CHECKSUM_DIR)
    finally:
        os.close(lock_fd)


def mount_is_valid() -> bool:
    return MOUNT_DIR.is_mount()


def commit_ltfs_index() -> bool:
    """Request an LTFS index commit and synchronously flush filesystem writes."""
    os.setxattr(MOUNT_DIR, "user.ltfs.sync", b"1")
    os.sync()
    return True


def delete_logical_file(
    mountpoint: Path,
    relative_path: str,
    expected_size: int | None = None,
) -> dict:
    """Backward-compatible single-file helper using the hardened capture primitive."""
    mount_id_reader = (
        tape_directory_delete.linux_mount_id
        if sys.platform.startswith("linux")
        else lambda fd: int(os.fstat(fd).st_dev)
    )
    result = tape_directory_delete.delete_regular_file_captured(
        Path(mountpoint),
        tape_catalog.safe_tape_path(relative_path),
        f"compat-{os.getpid()}-{os.urandom(4).hex()}",
        expected_size=expected_size,
        mount_id_reader=mount_id_reader,
    )
    index_sync_committed = None
    index_sync_error = None
    if Path(mountpoint).is_mount():
        try:
            os.setxattr(Path(mountpoint), "user.ltfs.sync", b"1")
            index_sync_committed = True
        except OSError as exc:
            index_sync_committed = False
            index_sync_error = str(exc)
    os.sync()
    return {
        **result,
        "deleted_at": now(),
        "index_sync_committed": index_sync_committed,
        "index_sync_error": index_sync_error,
        "does_not_physically_erase": True,
    }


def _validate_state_paths(spec: dict, job_id: str) -> tuple[Path, Path]:
    state = Path(str(spec.get("state_file") or STATE_FILE))
    history = Path(str(spec.get("history_state_file") or (JOBS_DIR / f"{job_id}.delete.state.json")))
    if os.path.abspath(os.fspath(state)) != os.path.abspath(os.fspath(STATE_FILE)):
        raise ValueError("invalid delete latest-state path")
    expected_history = JOBS_DIR / f"{job_id}.delete.state.json"
    if os.path.abspath(os.fspath(history)) != os.path.abspath(os.fspath(expected_history)):
        raise ValueError("invalid delete history-state path")
    return state, history


def _validate_spec(spec: dict) -> dict:
    if not isinstance(spec, dict):
        raise ValueError("invalid delete spec")
    job_id = str(spec.get("job_id") or "")
    if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        raise ValueError("invalid delete job id")
    target_type = str(spec.get("target_type") or "file")
    if target_type not in {"file", "directory"}:
        raise ValueError("invalid delete target type")
    media_serial = tape_catalog.safe_media_serial(str(spec.get("media_serial") or ""))
    if target_type == "directory":
        tape_path = tape_directory_delete.validate_managed_directory_path(str(spec.get("tape_path") or ""))
        snapshot = spec.get("snapshot")
        if not isinstance(snapshot, dict) or snapshot.get("path") != tape_path or not snapshot.get("tree_digest"):
            raise ValueError("invalid directory delete snapshot")
    else:
        tape_path = tape_directory_delete.validate_managed_file_path(str(spec.get("tape_path") or ""))
        expected_size = int(spec.get("size", -1))
        if expected_size < 0:
            raise ValueError("invalid delete target size")
        tape_catalog.safe_sha256(spec.get("sha256"), required=False)
    state_file, history_state_file = _validate_state_paths(spec, job_id)
    return {
        **spec,
        "job_id": job_id,
        "target_type": target_type,
        "media_serial": media_serial,
        "tape_path": tape_path,
        "state_file": str(state_file),
        "history_state_file": str(history_state_file),
    }


def _media_matches(expected_serial: str) -> dict:
    current = tape_catalog.get_current_media(CHECKSUM_DIR)
    if current.get("media_serial") != expected_serial or current.get("present") is False:
        raise RuntimeError("当前挂载介质与删除任务绑定的物理序列号不一致")
    return current


def validate_delete_medium_access(expected_serial: str) -> None:
    """Check real write access in the worker namespace before any capture."""
    if not mount_is_valid():
        raise RuntimeError("LTFS 尚未挂载")
    current = _media_matches(expected_serial)
    if str(current.get("write_protect")) != "0" or str(current.get("worm")) != "0":
        raise RuntimeError("当前介质为写保护或 WORM，不能从 LTFS 目录删除")
    if os.statvfs(MOUNT_DIR).f_flag & os.ST_RDONLY:
        raise RuntimeError("删除任务中的 LTFS 挂载为只读，未删除任何文件")
    if not os.access(MOUNT_DIR, os.W_OK):
        raise RuntimeError("删除任务没有 LTFS 写入权限，未删除任何文件")


def _catalog_entries(spec: dict, result: dict) -> list[dict]:
    if spec["target_type"] == "directory":
        return sorted(
            (record for record in spec["snapshot"]["manifest"] if record.get("kind") == "file"),
            key=lambda item: str(item.get("path") or ""),
        )
    return [{"path": spec["tape_path"], "size": int(result["size"])}]


def _spec_catalog_entries(spec: dict) -> list[dict]:
    if spec["target_type"] == "directory":
        return [record for record in spec["snapshot"]["manifest"] if record.get("kind") == "file"]
    return [{"path": spec["tape_path"], "size": int(spec["size"])}]


def _strict_catalog_record(path: Path) -> dict | None:
    try:
        info = os.stat(path, follow_symlinks=False)
    except FileNotFoundError:
        return None
    _safe_owned_regular(info, "删除目标 catalog 记录")
    if int(info.st_size) > MAX_CATALOG_RECORD_BYTES:
        raise RuntimeError("删除目标 catalog 记录超过大小上限")
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        opened = os.fstat(fd)
        _safe_owned_regular(opened, "删除目标 catalog 记录")
        if (int(opened.st_dev), int(opened.st_ino)) != (int(info.st_dev), int(info.st_ino)):
            raise RuntimeError("删除目标 catalog 记录在读取前被替换")
        payload = os.read(fd, MAX_CATALOG_RECORD_BYTES + 1)
        if len(payload) > MAX_CATALOG_RECORD_BYTES or os.read(fd, 1):
            raise RuntimeError("删除目标 catalog 记录超过大小上限")
    finally:
        os.close(fd)
    try:
        record = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("删除目标 catalog 记录损坏") from exc
    if not isinstance(record, dict) or not record:
        raise RuntimeError("删除目标 catalog 记录损坏")
    return record


def validate_catalog_before_mutation(spec: dict) -> None:
    for entry in _spec_catalog_entries(spec):
        tape_path = entry.get("path")
        entry_size = entry.get("size")
        if type(tape_path) is not str or unicodedata.normalize("NFC", tape_path) != tape_path:
            raise RuntimeError("删除目标快照路径不是严格 canonical 字符串")
        if tape_catalog.safe_tape_path(tape_path) != tape_path:
            raise RuntimeError("删除目标快照路径不是严格 canonical 路径")
        if type(entry_size) is not int or entry_size < 0:
            raise RuntimeError("删除目标快照大小字段无效")
        record_path = tape_catalog.media_record_path(spec["media_serial"], tape_path, CHECKSUM_DIR)
        record = _strict_catalog_record(record_path)
        if record is None:
            continue
        try:
            record_media_raw = record.get("media_serial")
            record_path_raw = record.get("tape_path")
            catalog_state = record.get("catalog_state")
            record_size = record.get("size")
            if type(record_media_raw) is not str or tape_catalog.safe_media_serial(record_media_raw) != record_media_raw:
                raise ValueError("catalog media serial is not canonical")
            if type(record_path_raw) is not str or unicodedata.normalize("NFC", record_path_raw) != record_path_raw:
                raise ValueError("catalog path is not an NFC string")
            if tape_catalog.safe_tape_path(record_path_raw) != record_path_raw:
                raise ValueError("catalog path is not canonical")
            if type(catalog_state) is not str:
                raise ValueError("catalog state type mismatch")
            if type(record_size) is not int or record_size != entry_size:
                raise ValueError("catalog size mismatch")
            if type(record.get("record_type")) is not str or record.get("record_type") != "media-sha256":
                raise ValueError("catalog record type mismatch")
            if catalog_state not in {"present", "untracked"}:
                raise ValueError("catalog state is not deletable")
            record_sha = record.get("sha256")
            if catalog_state == "present":
                if type(record_sha) is not str or tape_catalog.safe_sha256(record_sha, required=True) != record_sha:
                    raise ValueError("catalog SHA-256 is not canonical")
            elif record_sha is not None:
                if type(record_sha) is not str or tape_catalog.safe_sha256(record_sha, required=False) != record_sha:
                    raise ValueError("catalog optional SHA-256 is not canonical")
        except (TypeError, ValueError) as exc:
            raise RuntimeError("删除目标 catalog 记录身份字段无效") from exc
        if record_media_raw != spec["media_serial"] or record_path_raw != tape_path:
            raise RuntimeError("删除目标 catalog 记录与当前介质或路径不一致")


def run_delete_spec(raw_spec: dict) -> int:
    spec = _validate_spec(raw_spec)
    job_id = spec["job_id"]
    state_file = Path(spec["state_file"])
    history_state_file = Path(spec["history_state_file"])
    created_at = str(spec.get("created_at") or now())
    started_at = now()
    destructive_window_entered = False

    summary = {
        "job_id": job_id,
        "unit": spec.get("unit"),
        "target_type": spec["target_type"],
        "created_at": created_at,
        "started_at": started_at,
        "media_serial": spec["media_serial"],
        "tree_digest": (spec.get("snapshot") or {}).get("tree_digest"),
        "file_count": int((spec.get("snapshot") or {}).get("file_count", 1 if spec["target_type"] == "file" else 0)),
        "directory_count": int((spec.get("snapshot") or {}).get("directory_count", 0)),
        "logical_bytes": int((spec.get("snapshot") or {}).get("total_bytes", spec.get("size", 0))),
    }

    def publish(status: str, phase: str, **extra) -> None:
        state = {
            **summary,
            "status": status,
            "phase": phase,
            "updated_at": now(),
            "destructive_window_entered": destructive_window_entered,
            "requires_manual_review": destructive_window_entered and status != "passed",
            **extra,
        }
        atomic_json(history_state_file, state)
        atomic_json(state_file, state)

    publish("queued", "waiting-for-operation-lock")
    OPERATION_LOCK.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    lock_fd = os.open(OPERATION_LOCK, flags, 0o660)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (OSError, BlockingIOError):
            publish("failed", "operation-lock-busy", failed_at=now(), error="另一个磁带任务正在运行")
            return 2
        try:
            require_write_mode()
            validate_delete_medium_access(spec["media_serial"])
            publish("running", "revalidating-target")
            validate_catalog_before_mutation(spec)

            def enter_destructive_window(_parent_fd: int, _name: str, _path: str) -> None:
                nonlocal destructive_window_entered
                if destructive_window_entered:
                    return
                append_audit({
                    "event": "destructive-window-entered",
                    "job_id": job_id,
                    "media_serial": spec["media_serial"],
                    "target_type": spec["target_type"],
                    "tape_path": spec["tape_path"],
                    "tree_digest": summary["tree_digest"],
                    "file_count": summary["file_count"],
                    "directory_count": summary["directory_count"],
                    "logical_bytes": summary["logical_bytes"],
                })
                destructive_window_entered = True
                publish("running", "deleting-index-entries")

            if spec["target_type"] == "directory":
                result = tape_directory_delete.delete_snapshot_tree(
                    MOUNT_DIR,
                    spec["snapshot"],
                    job_id,
                    mount_id_reader=MOUNT_ID_READER,
                    before_capture=enter_destructive_window,
                )
            else:
                result = tape_directory_delete.delete_regular_file_captured(
                    MOUNT_DIR,
                    spec["tape_path"],
                    job_id,
                    expected_size=int(spec["size"]),
                    mount_id_reader=MOUNT_ID_READER,
                    before_capture=enter_destructive_window,
                )
            if not destructive_window_entered:
                raise RuntimeError("删除 worker 未进入受审计的破坏窗口")

            publish("running", "committing-ltfs-index", result=result)
            if commit_ltfs_index() is not True:
                raise RuntimeError("LTFS 索引提交没有返回明确成功")
            if not mount_is_valid():
                raise RuntimeError("LTFS 索引提交后挂载丢失")
            _media_matches(spec["media_serial"])

            entries = _catalog_entries(spec, result)
            journal_path = JOBS_DIR / f"{job_id}.delete-catalog.json"
            journal = {
                "job_id": job_id,
                "media_serial": spec["media_serial"],
                "target_type": spec["target_type"],
                "tape_path": spec["tape_path"],
                "tree_digest": summary["tree_digest"],
                "status": "running",
                "phase": "ready",
                "next_index": 0,
                "in_flight": None,
                "total_files": len(entries),
                "file_count": summary["file_count"],
                "directory_count": summary["directory_count"],
                "updated_at": now(),
            }
            atomic_json(journal_path, journal)
            for index, record in enumerate(entries):
                tape_path = str(record["path"])
                journal.update({
                    "phase": "tombstone-intent",
                    "in_flight": {"index": index, "path": tape_path},
                    "updated_at": now(),
                })
                atomic_json(journal_path, journal)
                tape_catalog.mark_logically_deleted(
                    spec["media_serial"],
                    tape_path,
                    {
                        "deleted": True,
                        "deleted_at": now(),
                        "size": int(record.get("size", 0)),
                        "delete_job_id": job_id,
                        "delete_target_type": spec["target_type"],
                        "delete_tree_digest": summary["tree_digest"],
                        "physical_erase_performed": False,
                        "capacity_reclaimed": False,
                    },
                    CHECKSUM_DIR,
                )
                journal.update({
                    "phase": "tombstone-recorded",
                    "next_index": index + 1,
                    "in_flight": None,
                    "updated_at": now(),
                })
                atomic_json(journal_path, journal)
                publish(
                    "running",
                    "reconciling-catalog",
                    result=result,
                    completed_files=index + 1,
                    total_files=len(entries),
                )
            journal.update({"status": "passed", "phase": "completed", "in_flight": None, "completed_at": now(), "updated_at": now()})
            atomic_json(journal_path, journal)

            append_audit({
                "event": "logical-delete-passed",
                "job_id": job_id,
                "media_serial": spec["media_serial"],
                "target_type": spec["target_type"],
                "tape_path": spec["tape_path"],
                "tree_digest": summary["tree_digest"],
                "file_count": summary["file_count"],
                "directory_count": summary["directory_count"],
                "logical_bytes": summary["logical_bytes"],
                "physical_erase_performed": False,
                "capacity_reclaimed": False,
            })
            publish(
                "passed",
                "completed",
                completed_at=now(),
                result=result,
                deleted_files=int(result.get("deleted_files", 1 if spec["target_type"] == "file" else 0)),
                deleted_directories=int(result.get("deleted_directories", 0)),
                message="LTFS 当前目录项已移除；原物理数据未擦除，容量没有回收",
            )
            return 0
        except Exception as exc:
            try:
                append_audit({
                    "event": "logical-delete-failed",
                    "job_id": job_id,
                    "media_serial": spec["media_serial"],
                    "target_type": spec["target_type"],
                    "tape_path": spec["tape_path"],
                    "tree_digest": summary["tree_digest"],
                    "destructive_window_entered": destructive_window_entered,
                    "requires_manual_review": destructive_window_entered,
                    "error_type": type(exc).__name__,
                })
            except Exception:
                if not destructive_window_entered:
                    raise
            publish(
                "failed",
                "failed-after-mutation" if destructive_window_entered else "preflight-failed",
                failed_at=now(),
                error=str(exc),
                traceback=traceback.format_exc(),
            )
            return 1
    finally:
        os.close(lock_fd)


def read_spec_safely(raw_spec_path: str) -> dict:
    raw = str(raw_spec_path or "")
    candidate = Path(raw)
    if not candidate.name.endswith(".delete.json") or not re.fullmatch(r"[A-Za-z0-9._-]+", candidate.name):
        raise ValueError("invalid delete spec filename")
    if os.path.abspath(os.fspath(candidate.parent)) != os.path.abspath(os.fspath(JOBS_DIR)):
        raise ValueError("delete spec path is outside jobs directory")
    directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    directory_fd = os.open(JOBS_DIR, directory_flags)
    try:
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(candidate.name, flags, dir_fd=directory_fd)
        try:
            info = os.fstat(fd)
            _safe_owned_regular(info, "删除任务规范")
            if int(info.st_size) > MAX_SPEC_BYTES:
                raise ValueError("delete spec is too large")
            chunks = []
            remaining = MAX_SPEC_BYTES + 1
            while remaining:
                chunk = os.read(fd, min(1024 * 1024, remaining))
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            if remaining <= 0:
                raise ValueError("delete spec is too large")
        finally:
            os.close(fd)
    finally:
        os.close(directory_fd)
    return json.loads(b"".join(chunks).decode("utf-8"))


def main(raw_spec_path: str) -> int:
    return run_delete_spec(read_spec_safely(raw_spec_path))


def emergency_failure_state(exc: BaseException) -> dict:
    timestamp = now()
    job_id = f"startup-{os.getpid()}-{os.urandom(4).hex()}"
    return {
        "job_id": job_id,
        "unit": f"fnos-tape-delete-{job_id}.service",
        "target_type": "directory",
        "status": "error",
        "phase": "startup-validation",
        "updated_at": timestamp,
        "failed_at": timestamp,
        "destructive_window_entered": True,
        "requires_manual_review": True,
        "error": str(exc),
        "traceback": traceback.format_exc(),
    }


def main_with_emergency_state(raw_spec_path: str) -> int:
    try:
        return main(raw_spec_path)
    except BaseException as exc:
        try:
            atomic_json(STATE_FILE, emergency_failure_state(exc))
        except BaseException:
            pass
        raise


if __name__ == "__main__":
    raise SystemExit(main_with_emergency_state(sys.argv[1]))
