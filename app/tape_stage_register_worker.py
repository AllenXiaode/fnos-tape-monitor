#!/usr/bin/env python3
"""Register a bounded batch of staging files serially with durable SHA-256."""
from __future__ import annotations

import datetime as dt
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys
import time
import uuid

import tape_catalog
from staging_paths import (
    assert_safe_regular_file,
    metadata_matches_stat,
    open_regular_file_no_follow,
    open_staging_sidecar_no_follow,
    safe_staging_path,
    staging_payload_path,
    staging_sidecar_path,
    staging_sidecar_name,
    stat_identity,
)

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
STAGING_DIR = Path(os.environ.get("TAPE_MONITOR_STAGING_DIR", str(APP_DIR / "staging")))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
STATE_FILE = Path(os.environ.get("TAPE_MONITOR_REGISTER_STATE", str(JOBS_DIR / "staging-register.json")))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
REGISTER_LOCK = Path(os.environ.get("TAPE_MONITOR_REGISTER_LOCK", "/run/fnos-tape-staging-register.lock"))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
STAGING_OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_STAGING_OPERATION_LOCK", "/run/fnos-tape-staging.lock"))
CHUNK = 4 * 1024 * 1024
PROGRESS_PUBLISH_INTERVAL = 1.0
REGISTER_QUEUE_MAX_FILES = 1000
REGISTER_QUEUE_MAX_PATH_BYTES = 256 * 1024


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def atomic_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
    temp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temp.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(temp, 0o640)
    os.replace(temp, path)
    try:
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def atomic_staging_sidecar(
    root: Path,
    relative_path: str,
    data: dict,
    expected_identity: tuple[int, int, int, int],
    commit_catalog,
) -> str:
    """Commit a sidecar through a no-follow parent fd, then update the catalog."""
    relative = PurePosixPath(safe_staging_path(relative_path))
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    directory_fd = os.open(Path(root), directory_flags)
    temp_name = None
    sidecar_name = staging_sidecar_name(relative_path)
    sidecar_created = False
    catalog_committed = False
    try:
        for component in relative.parts[:-1]:
            next_fd = os.open(component, directory_flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        payload_info = os.stat(relative.name, dir_fd=directory_fd, follow_symlinks=False)
        if not stat.S_ISREG(payload_info.st_mode) or stat_identity(payload_info) != expected_identity:
            raise RuntimeError("SHA-256 计算后 staging 文件路径或身份发生变化，未登记")

        def existing_sidecar_matches() -> bool:
            flags = os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
            try:
                existing_fd = os.open(sidecar_name, flags, dir_fd=directory_fd)
            except (FileNotFoundError, OSError):
                return False
            try:
                existing_info = os.fstat(existing_fd)
                if not stat.S_ISREG(existing_info.st_mode):
                    return False
                with os.fdopen(existing_fd, "r", encoding="utf-8") as stream:
                    existing_fd = -1
                    existing = json.load(stream)
            except (OSError, ValueError, TypeError, json.JSONDecodeError):
                return False
            finally:
                if existing_fd >= 0:
                    os.close(existing_fd)
            if not isinstance(existing, dict):
                return False
            return bool(
                existing.get("sha256") == data.get("sha256")
                and metadata_matches_stat(existing, payload_info)
            )

        try:
            os.stat(sidecar_name, dir_fd=directory_fd, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            if not existing_sidecar_matches():
                raise FileExistsError("同名 staging 元数据已存在但不可信，拒绝覆盖")
            commit_catalog()
            catalog_committed = True
            return "skipped"

        temp_name = f".{sidecar_name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
        file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
        temp_fd = os.open(temp_name, file_flags, 0o640, dir_fd=directory_fd)
        try:
            with os.fdopen(temp_fd, "w", encoding="utf-8") as stream:
                temp_fd = -1
                json.dump(data, stream, ensure_ascii=False, indent=2)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
        finally:
            if temp_fd >= 0:
                os.close(temp_fd)

        payload_after_write = os.stat(relative.name, dir_fd=directory_fd, follow_symlinks=False)
        if not stat.S_ISREG(payload_after_write.st_mode) or stat_identity(payload_after_write) != expected_identity:
            raise RuntimeError("写入 staging 元数据前文件路径或身份发生变化，未登记")
        try:
            os.link(
                temp_name,
                sidecar_name,
                src_dir_fd=directory_fd,
                dst_dir_fd=directory_fd,
                follow_symlinks=False,
            )
        except FileExistsError:
            if not existing_sidecar_matches():
                raise FileExistsError("登记提交期间出现不可信同名元数据，拒绝覆盖")
            os.unlink(temp_name, dir_fd=directory_fd)
            temp_name = None
            commit_catalog()
            catalog_committed = True
            return "skipped"
        sidecar_created = True
        os.unlink(temp_name, dir_fd=directory_fd)
        temp_name = None
        os.fsync(directory_fd)
        commit_catalog()
        catalog_committed = True
        return "passed"
    finally:
        if temp_name is not None:
            try:
                os.unlink(temp_name, dir_fd=directory_fd)
            except FileNotFoundError:
                pass
        if sidecar_created and not catalog_committed:
            try:
                os.unlink(sidecar_name, dir_fd=directory_fd)
                os.fsync(directory_fd)
            except FileNotFoundError:
                pass
        os.close(directory_fd)


def hash_stable_file(
    root: Path,
    relative_path: str,
    expected_identity: tuple[int, int, int, int],
    progress=None,
) -> dict:
    digest = hashlib.sha256()
    total = 0
    with open_regular_file_no_follow(root, relative_path) as opened:
        stream, before = opened
        identity_before = stat_identity(before)
        if identity_before != expected_identity:
            raise RuntimeError("文件在身份冻结后、读取前已被替换，未计算 SHA-256")
        while True:
            chunk = stream.read(CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            total += len(chunk)
            if progress:
                progress(total, before.st_size)
        after_open = os.fstat(stream.fileno())
    with open_regular_file_no_follow(root, relative_path) as rebound:
        _rebound_stream, after = rebound
    identity_after = stat_identity(after)
    if identity_after != identity_before or stat_identity(after_open) != identity_before or total != before.st_size:
        raise RuntimeError("SHA-256 计算期间文件发生变化，未登记")
    return {
        "size": total,
        "sha256": digest.hexdigest(),
        "stat_mtime_ns": after.st_mtime_ns,
        "stat_dev": after.st_dev,
        "stat_ino": after.st_ino,
    }


def commit_registration(name, metadata, identity, *, staging_only=False):
    """Only metadata publication shares the cleanup lock; never the hash read."""
    def commit():
        if staging_only and os.path.lexists(staging_sidecar_path(STAGING_DIR, name)):
            raise RuntimeError("登记期间出现同名元数据，拒绝覆盖或重写原文件授权")
        return atomic_staging_sidecar(STAGING_DIR, name, metadata, identity,
                                      lambda: tape_catalog.record_staging(metadata, CHECKSUM_DIR))
    if not staging_only:
        return commit()
    with tape_catalog.FileLockLease(STAGING_OPERATION_LOCK, mode=0o660) as lease:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX)
        lease.require_live()
        try:
            return commit()
        finally:
            lease.require_live()
            fcntl.flock(lease.fileno(), fcntl.LOCK_UN)


def main(raw_spec_path: str) -> int:
    spec_path = Path(raw_spec_path).resolve()
    if spec_path.parent != JOBS_DIR.resolve() or not spec_path.name.endswith(".register.json"):
        raise ValueError("staging register spec path is outside jobs directory")
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    job_id = str(spec.get("job_id") or "")
    if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        raise ValueError("invalid register job id")
    raw_items = spec.get("items")
    if raw_items is None:
        raw_items = [spec]
    if not isinstance(raw_items, list) or not raw_items or len(raw_items) > REGISTER_QUEUE_MAX_FILES:
        raise ValueError("invalid staging register queue")
    items = []
    for raw_item in raw_items:
        if not isinstance(raw_item, dict):
            raise ValueError("invalid staging register queue item")
        raw_name = raw_item.get("relative_path") or raw_item.get("name") or ""
        if not isinstance(raw_name, str):
            raise ValueError("invalid staging register queue path")
        name = safe_staging_path(raw_name)
        item = {
            "name": name,
            "source": str(raw_item.get("source") or "手工复制到 staging"),
            "expected_size": int(raw_item.get("expected_size", -1)),
            "expected_mtime_ns": int(raw_item.get("expected_mtime_ns", -1)),
            "expected_dev": int(raw_item.get("expected_dev", -1)),
            "expected_ino": int(raw_item.get("expected_ino", -1)),
        }
        if any(item[key] < 0 for key in ("expected_size", "expected_mtime_ns", "expected_dev", "expected_ino")):
            raise ValueError("invalid expected staging file identity")
        items.append(item)
    names = [item["name"] for item in items]
    staging_only = spec.get("staging_only") is True
    if staging_only:
        protected = spec.get("protected_names")
        if not isinstance(protected, list) or any(not isinstance(path, str) or safe_staging_path(path) != path for path in protected):
            raise ValueError("invalid protected readback scope")
        if any(name == old or name.startswith(old + "/") or old.startswith(name + "/") for name in names for old in protected):
            raise ValueError("registration overlaps protected readback scope")
    if len(set(names)) != len(names):
        raise ValueError("staging register queue contains duplicate paths")
    if sum(len(name.encode("utf-8")) for name in names) > REGISTER_QUEUE_MAX_PATH_BYTES:
        raise ValueError("staging register queue path budget exceeded")
    state_file = Path(str(spec.get("state_file", STATE_FILE))).resolve()
    if state_file != STATE_FILE.resolve():
        raise ValueError("invalid register state path")
    expected_results_file = (JOBS_DIR / f"{job_id}.register-results.json").resolve()
    results_file = Path(str(spec.get("results_file", expected_results_file))).resolve()
    if results_file != expected_results_file:
        raise ValueError("invalid register results path")
    created_at = str(spec.get("created_at") or now())
    started_at = now()
    total_bytes = sum(item["expected_size"] for item in items)
    results = []
    completed_files = 0
    failed_files = 0
    skipped_files = 0
    processed_bytes = 0
    last_publish = [0.0]

    def publish_private_results() -> None:
        atomic_json(results_file, {
            "job_id": job_id,
            "updated_at": now(),
            "results": results,
        })

    def publish(status: str, phase: str, current_name: str = "", current_bytes: int = 0,
                current_size: int = 0, **extra) -> None:
        state = {
            "job_id": job_id,
            "staging_only": staging_only,
            "unit": spec.get("unit"),
            "status": status,
            "phase": phase,
            "created_at": created_at,
            "started_at": started_at,
            "updated_at": now(),
            "name": current_name or names[0],
            "current_name": current_name,
            "current_bytes": current_bytes,
            "current_size": current_size,
            "processed_bytes": processed_bytes,
            "total_bytes": total_bytes,
            "total_files": len(items),
            "completed_files": completed_files,
            "failed_files": failed_files,
            "skipped_files": skipped_files,
        }
        state.update(extra)
        atomic_json(state_file, state)

    publish_private_results()
    publish("queued", "waiting-for-resource-locks", current_name=names[0], current_size=items[0]["expected_size"])
    lock_specs = (
        (OPERATION_LOCK, "operation-lock-busy", "另一个磁带操作正在运行，SHA-256 登记队列未启动"),
        (STAGING_OPERATION_LOCK, "staging-lock-busy", "另一个暂存区写入或导入任务正在运行，SHA-256 登记队列未启动"),
        (REGISTER_LOCK, "register-lock-busy", "另一个 staging 文件登记任务正在运行"),
    )
    if staging_only:
        lock_specs = tuple(item for item in lock_specs if item[0] == REGISTER_LOCK)
    with ExitStack() as locks:
        for lock_path, busy_phase, busy_message in lock_specs:
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            lock = locks.enter_context(lock_path.open("a+"))
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                publish("failed", busy_phase, failed_at=now(), error=busy_message)
                return 2

        for item in items:
            name = item["name"]
            source = staging_payload_path(STAGING_DIR, name)
            sidecar = staging_sidecar_path(STAGING_DIR, name)
            current_size = item["expected_size"]
            try:
                assert_safe_regular_file(STAGING_DIR, name)
                current_stat = source.lstat()
                expected_identity = (
                    item["expected_dev"], item["expected_ino"],
                    item["expected_size"], item["expected_mtime_ns"],
                )
                if stat_identity(current_stat) != expected_identity:
                    raise RuntimeError("文件在登记任务启动前已经变化，未计算 SHA-256")
                if sidecar.exists():
                    if staging_only:
                        raise RuntimeError("同名 staging 元数据已存在，独立登记不会修改原文件授权")
                    try:
                        with open_staging_sidecar_no_follow(STAGING_DIR, name) as opened:
                            existing = json.load(opened[0])
                        if existing.get("sha256") and metadata_matches_stat(existing, current_stat):
                            tape_catalog.record_staging(existing, CHECKSUM_DIR)
                            results.append({"name": name, "status": "skipped", "message": "文件已经完成 SHA-256 登记"})
                            publish_private_results()
                            skipped_files += 1
                            completed_files += 1
                            processed_bytes += current_size
                            publish("running", "file-skipped", current_name=name, current_bytes=current_size, current_size=current_size)
                            continue
                    except (OSError, ValueError, TypeError, json.JSONDecodeError):
                        pass
                    raise RuntimeError("同名 staging 元数据已存在但不可信，请人工检查")

                def report(current: int, total: int) -> None:
                    moment = time.monotonic()
                    if moment - last_publish[0] < PROGRESS_PUBLISH_INTERVAL and current < total:
                        return
                    publish("running", "hashing", current_name=name, current_bytes=current, current_size=total)
                    last_publish[0] = moment

                publish("running", "hashing", current_name=name, current_size=current_size)
                result = hash_stable_file(STAGING_DIR, name, expected_identity, report)
                metadata = {
                    "name": source.name,
                    "staging_relative_path": name,
                    "size": result["size"],
                    "sha256": result["sha256"],
                    "uploaded_at": datetime_from_mtime_ns(result["stat_mtime_ns"]),
                    "state": "staged",
                    "state_label": "手工复制已登记，等待写入磁带",
                    "source": item["source"],
                    "import_method": "manual-copy",
                    "registered_at": now(),
                    "stat_mtime_ns": result["stat_mtime_ns"],
                    "stat_dev": result["stat_dev"],
                    "stat_ino": result["stat_ino"],
                }
                commit_status = commit_registration(
                    name,
                    metadata,
                    expected_identity,
                    staging_only=staging_only,
                )
                results.append({
                    "name": name,
                    "status": commit_status,
                    "sha256": result["sha256"],
                    "size": result["size"],
                    "message": "文件已经完成 SHA-256 登记" if commit_status == "skipped" else "SHA-256 登记完成",
                })
                publish_private_results()
                if commit_status == "skipped":
                    skipped_files += 1
                completed_files += 1
                processed_bytes += current_size
                publish(
                    "running",
                    "file-skipped" if commit_status == "skipped" else "file-completed",
                    current_name=name,
                    current_bytes=current_size,
                    current_size=current_size,
                )
            except Exception as exc:
                results.append({"name": name, "status": "failed", "error": str(exc)})
                publish_private_results()
                failed_files += 1
                completed_files += 1
                processed_bytes += current_size
                publish("running", "file-failed", current_name=name, current_size=current_size)

    if failed_files:
        publish(
            "failed", "completed-with-errors", completed_at=now(),
            error=f"{failed_files} 个文件登记失败，其余项目已继续按顺序处理",
            message=f"登记队列已处理 {completed_files}/{len(items)} 个文件；成功 {completed_files - failed_files - skipped_files}，失败 {failed_files}，跳过 {skipped_files}",
        )
        return 1
    publish(
        "passed", "completed", completed_at=now(),
        message=f"登记队列已完成：成功 {completed_files - skipped_files}，跳过 {skipped_files}",
    )
    return 0


def datetime_from_mtime_ns(value: int) -> str:
    return dt.datetime.fromtimestamp(value / 1_000_000_000).astimezone().isoformat(timespec="seconds")


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1]))
    except Exception as exc:
        try:
            atomic_json(STATE_FILE, {
                "status": "failed",
                "phase": "startup-validation",
                "failed_at": now(),
                "error": str(exc),
            })
        except Exception:
            pass
        raise
