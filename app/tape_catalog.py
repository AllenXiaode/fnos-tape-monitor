#!/usr/bin/env python3
"""Persistent SHA-256 catalog for staged files and LTFS media.

The catalog lives on FnOS disk, not on tape.  Media records mirror the LTFS
relative directory structure under ``media/<physical-medium-serial>/`` so the
expected hash survives deletion of the staging payload or logical LTFS entry.
"""
from __future__ import annotations

from contextlib import contextmanager
import datetime as dt
import fcntl
from functools import wraps
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import threading
from typing import Any
import uuid

import staging_cleanup
import ltfs_physical_read
from staging_paths import safe_staging_path

DEFAULT_ROOT = Path(os.environ.get(
    "TAPE_MONITOR_CHECKSUM_DIR",
    "/vol2/1000/APP/tape-monitor/checksums",
))
_MEDIA_RE = re.compile(r"[A-Za-z0-9._-]{3,64}")
_SHA_RE = re.compile(r"[0-9a-f]{64}")
_CATALOG_THREAD_LOCK = threading.RLock()
_CATALOG_LOCAL = threading.local()


def _open_directory_no_follow(path: Path) -> int:
    """Open every directory component without following symlinks."""
    absolute = Path(os.path.abspath(os.fspath(path)))
    if sys.platform == "darwin" and len(absolute.parts) > 1 and absolute.parts[1] in {"tmp", "var"}:
        system_alias = Path(os.path.sep) / absolute.parts[1]
        alias_info = os.lstat(system_alias)
        if not stat.S_ISLNK(alias_info.st_mode) or alias_info.st_uid != 0:
            raise RuntimeError("macOS system path alias is not trusted")
        absolute = Path(os.path.realpath(system_alias)).joinpath(*absolute.parts[2:])
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(os.path.sep, flags)
    try:
        for component in absolute.parts[1:]:
            child = os.open(component, flags, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        return descriptor
    except Exception:
        os.close(descriptor)
        raise


def _require_single_link_regular(descriptor: int, *, label: str) -> os.stat_result:
    info = os.fstat(descriptor)
    if not stat.S_ISREG(info.st_mode) or int(info.st_nlink) != 1:
        raise RuntimeError(f"{label} is not a single-link regular file")
    return info


def _trusted_owner_mode(info: os.stat_result) -> bool:
    return info.st_uid in {0, os.geteuid()} and not info.st_mode & 0o022


def _active_relative_path(path: Path) -> Path | None:
    active_root = getattr(_CATALOG_LOCAL, "root", None)
    if active_root is None:
        return None
    absolute = Path(os.path.abspath(os.fspath(path)))
    try:
        return absolute.relative_to(active_root)
    except ValueError:
        return None


def _require_active_catalog_authority() -> None:
    root_fd = getattr(_CATALOG_LOCAL, "root_fd", None)
    lock_fd = getattr(_CATALOG_LOCAL, "lock_fd", None)
    root = getattr(_CATALOG_LOCAL, "root", None)
    if root_fd is None or lock_fd is None or root is None:
        return
    frozen_root = os.fstat(root_fd)
    current_root_fd = _open_directory_no_follow(root)
    try:
        current_root = os.fstat(current_root_fd)
        if (current_root.st_dev, current_root.st_ino) != (frozen_root.st_dev, frozen_root.st_ino):
            raise RuntimeError("catalog root directory was replaced while locked")
    finally:
        os.close(current_root_fd)
    frozen_lock = _require_single_link_regular(lock_fd, label="catalog lock")
    current_lock = os.stat(".catalog.lock", dir_fd=root_fd, follow_symlinks=False)
    if (
        not stat.S_ISREG(current_lock.st_mode)
        or current_lock.st_nlink != 1
        or (current_lock.st_dev, current_lock.st_ino) != (frozen_lock.st_dev, frozen_lock.st_ino)
        or not _trusted_owner_mode(current_lock)
    ):
        raise RuntimeError("catalog lock directory entry changed while locked")


def _open_active_parent(path: Path, *, create: bool) -> int | None:
    relative = _active_relative_path(path)
    if relative is None:
        return None
    if not relative.parts or relative.name in {"", ".", ".."}:
        raise RuntimeError("invalid catalog record path")
    _require_active_catalog_authority()
    descriptor = os.dup(_CATALOG_LOCAL.root_fd)
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        for component in relative.parts[:-1]:
            try:
                child = os.open(component, flags, dir_fd=descriptor)
            except FileNotFoundError:
                if not create:
                    raise
                os.mkdir(component, 0o750, dir_fd=descriptor)
                os.fsync(descriptor)
                child = os.open(component, flags, dir_fd=descriptor)
            info = os.fstat(child)
            if not stat.S_ISDIR(info.st_mode) or not _trusted_owner_mode(info):
                os.close(child)
                raise RuntimeError("catalog directory owner or mode is not trusted")
            os.close(descriptor)
            descriptor = child
        _require_active_catalog_authority()
        return descriptor
    except Exception:
        os.close(descriptor)
        raise


class FileLockLease:
    """A lock-file descriptor whose pathname and parent remain its authority."""

    def __init__(self, path: Path, *, mode: int = 0o660):
        self.path = Path(os.path.abspath(os.fspath(path)))
        durable_mkdir(self.path.parent)
        self.parent_fd = _open_directory_no_follow(self.path.parent)
        parent = os.fstat(self.parent_fd)
        if not stat.S_ISDIR(parent.st_mode) or not _trusted_owner_mode(parent):
            os.close(self.parent_fd)
            raise RuntimeError("lock parent owner or mode is not trusted")
        self.parent_binding = (int(parent.st_dev), int(parent.st_ino))
        flags = os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        created = False
        try:
            try:
                self.fd = os.open(
                    self.path.name,
                    flags | os.O_CREAT | os.O_EXCL,
                    mode,
                    dir_fd=self.parent_fd,
                )
                created = True
            except FileExistsError:
                self.fd = os.open(self.path.name, flags, dir_fd=self.parent_fd)
        except Exception:
            os.close(self.parent_fd)
            raise
        try:
            info = _require_single_link_regular(self.fd, label="operation lock")
            if info.st_uid not in {0, os.geteuid()} or info.st_mode & 0o002:
                raise RuntimeError("operation lock owner or mode is not trusted")
            os.fchmod(self.fd, mode)
            if created:
                os.fsync(self.fd)
                os.fsync(self.parent_fd)
            self.identity = (int(info.st_dev), int(info.st_ino))
            self.require_live()
        except Exception:
            os.close(self.fd)
            os.close(self.parent_fd)
            raise

    def fileno(self) -> int:
        return self.fd

    def require_live(self) -> None:
        held = _require_single_link_regular(self.fd, label="operation lock")
        current = os.stat(self.path.name, dir_fd=self.parent_fd, follow_symlinks=False)
        if (
            not stat.S_ISREG(current.st_mode)
            or current.st_nlink != 1
            or (current.st_dev, current.st_ino) != self.identity
            or (held.st_dev, held.st_ino) != self.identity
            or current.st_uid not in {0, os.geteuid()}
            or current.st_mode & 0o002
        ):
            raise RuntimeError("operation lock directory entry changed")
        current_parent_fd = _open_directory_no_follow(self.path.parent)
        try:
            parent = os.fstat(current_parent_fd)
            if (parent.st_dev, parent.st_ino) != self.parent_binding:
                raise RuntimeError("operation lock parent was replaced")
        finally:
            os.close(current_parent_fd)

    def close(self) -> None:
        os.close(self.fd)
        os.close(self.parent_fd)

    def __enter__(self) -> "FileLockLease":
        return self

    def __exit__(self, _exc_type, _exc, _traceback) -> None:
        try:
            self.require_live()
        finally:
            self.close()


@contextmanager
def catalog_lock(root: Path):
    """跨线程/进程串行化 catalog 的 read-modify-write。"""
    resolved = Path(os.path.abspath(os.fspath(root)))
    with _CATALOG_THREAD_LOCK:
        depth = int(getattr(_CATALOG_LOCAL, "depth", 0))
        if depth:
            if getattr(_CATALOG_LOCAL, "root", None) != resolved:
                raise RuntimeError("nested checksum catalog roots do not match")
            _require_active_catalog_authority()
            _CATALOG_LOCAL.depth = depth + 1
            try:
                yield
            finally:
                _require_active_catalog_authority()
                _CATALOG_LOCAL.depth -= 1
            return
        durable_mkdir(resolved)
        root_fd = _open_directory_no_follow(resolved)
        root_info = os.fstat(root_fd)
        if not stat.S_ISDIR(root_info.st_mode) or not _trusted_owner_mode(root_info):
            os.close(root_fd)
            raise RuntimeError("catalog root owner or mode is not trusted")
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        try:
            lock_fd = os.open(".catalog.lock", flags, 0o600, dir_fd=root_fd)
        except Exception:
            os.close(root_fd)
            raise
        try:
            info = _require_single_link_regular(lock_fd, label="catalog lock")
            if not _trusted_owner_mode(info):
                raise RuntimeError("catalog lock owner or mode is not trusted")
            os.fchmod(lock_fd, 0o600)
            handle = os.fdopen(lock_fd, "r+")
        except Exception:
            os.close(lock_fd)
            os.close(root_fd)
            raise
        with handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            _CATALOG_LOCAL.depth = 1
            _CATALOG_LOCAL.root = resolved
            _CATALOG_LOCAL.root_fd = root_fd
            _CATALOG_LOCAL.lock_fd = handle.fileno()
            try:
                _require_active_catalog_authority()
                yield
            finally:
                try:
                    _require_active_catalog_authority()
                finally:
                    _CATALOG_LOCAL.depth = 0
                    _CATALOG_LOCAL.root = None
                    _CATALOG_LOCAL.root_fd = None
                    _CATALOG_LOCAL.lock_fd = None
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                    os.close(root_fd)


def catalog_locked(root_position: int):
    def decorate(function):
        @wraps(function)
        def wrapped(*args, **kwargs):
            root = kwargs.get("root")
            if root is None:
                root = args[root_position] if len(args) > root_position else DEFAULT_ROOT
            with catalog_lock(Path(root)):
                return function(*args, **kwargs)
        return wrapped
    return decorate


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def fsync_directory(path: Path) -> None:
    descriptor = _open_directory_no_follow(path)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def durable_mkdir(path: Path, mode: int = 0o750) -> None:
    target = Path(path)
    missing: list[Path] = []
    current = target
    while True:
        try:
            current.lstat()
        except FileNotFoundError:
            missing.append(current)
            parent = current.parent
            if parent == current:
                raise RuntimeError(f"cannot find durable directory ancestor for {target}")
            current = parent
            continue
        if current.is_symlink() or not current.is_dir():
            raise RuntimeError(f"catalog directory path is unsafe: {current}")
        break
    for directory in reversed(missing):
        os.mkdir(directory, mode)
        fsync_directory(directory.parent)


def atomic_json(path: Path, data: dict[str, Any]) -> None:
    parent_fd = _open_active_parent(path, create=True)
    if parent_fd is None:
        durable_mkdir(path.parent)
        parent_fd = _open_directory_no_follow(path.parent)
    parent_info = os.fstat(parent_fd)
    if not stat.S_ISDIR(parent_info.st_mode) or not _trusted_owner_mode(parent_info):
        os.close(parent_fd)
        raise RuntimeError("catalog directory owner or mode is not trusted")
    temp_name = f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(temp_name, flags, 0o640, dir_fd=parent_fd)
    except Exception:
        os.close(parent_fd)
        raise
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", closefd=False) as stream:
            json.dump(data, stream, ensure_ascii=False, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fchmod(descriptor, 0o640)
            os.fsync(descriptor)
        os.replace(temp_name, path.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        os.fsync(parent_fd)
        published = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        written = os.fstat(descriptor)
        if (
            not stat.S_ISREG(published.st_mode)
            or published.st_nlink != 1
            or (published.st_dev, published.st_ino) != (written.st_dev, written.st_ino)
            or not _trusted_owner_mode(published)
        ):
            raise RuntimeError("published catalog record identity is not trusted")
        _require_active_catalog_authority()
    except Exception:
        try:
            os.unlink(temp_name, dir_fd=parent_fd)
        except FileNotFoundError:
            pass
        raise
    finally:
        os.close(descriptor)
        os.close(parent_fd)


def read_json(path: Path, default: dict | None = None) -> dict:
    parent_fd = None
    descriptor = None
    try:
        parent_fd = _open_active_parent(path, create=False)
        if parent_fd is None:
            parent_fd = _open_directory_no_follow(path.parent)
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        descriptor = os.open(path.name, flags, dir_fd=parent_fd)
        info = _require_single_link_regular(descriptor, label="catalog record")
        if not _trusted_owner_mode(info):
            raise RuntimeError("catalog record owner or mode is not trusted")
        with os.fdopen(descriptor, "r", encoding="utf-8", closefd=False) as stream:
            data = json.load(stream)
        _require_active_catalog_authority()
        return data if isinstance(data, dict) else dict(default or {})
    except FileNotFoundError:
        return dict(default or {})
    except (ValueError, TypeError, json.JSONDecodeError):
        return dict(default or {})
    finally:
        if descriptor is not None:
            os.close(descriptor)
        if parent_fd is not None:
            os.close(parent_fd)


def safe_media_serial(value: str) -> str:
    serial = str(value or "").strip()
    if not _MEDIA_RE.fullmatch(serial):
        raise ValueError("invalid physical medium serial")
    return serial


def safe_sha256(value: str | None, *, required: bool = True) -> str | None:
    if value in {None, ""} and not required:
        return None
    digest = str(value or "").strip().lower()
    if not _SHA_RE.fullmatch(digest):
        raise ValueError("invalid SHA-256")
    return digest


def safe_staging_name(value: str) -> str:
    name = str(value or "")
    if (
        not name
        or name in {".", ".."}
        or name.startswith(".")
        or Path(name).name != name
        or "/" in name
        or "\\" in name
        or any(ord(char) < 32 or ord(char) == 127 for char in name)
    ):
        raise ValueError("invalid staging filename")
    return name


def safe_tape_path(value: str) -> str:
    raw = str(value or "").replace("\\", "/").strip("/")
    candidate = Path(raw)
    if (
        not raw
        or candidate.is_absolute()
        or any(part in {"", ".", ".."} for part in candidate.parts)
        or any(part.startswith(".") for part in candidate.parts)
        or any(any(ord(char) < 32 or ord(char) == 127 for char in part) for part in candidate.parts)
    ):
        raise ValueError("invalid LTFS relative path")
    return candidate.as_posix()


def staging_record_path(metadata: dict, root: Path = DEFAULT_ROOT) -> Path:
    digest = safe_sha256(metadata.get("sha256"))
    relative_path = safe_staging_path(str(
        metadata.get("staging_relative_path")
        or metadata.get("relative_path")
        or metadata.get("name")
        or ""
    ))
    path_digest = hashlib.sha256(relative_path.encode("utf-8")).hexdigest()
    # 路径 + 内容联合键：相同内容位于不同目录时也保留独立记录。
    return Path(root) / "_staging" / "by-path" / path_digest[:2] / f"{path_digest}-{digest}.json"


@catalog_locked(1)
def record_staging(metadata: dict, root: Path = DEFAULT_ROOT) -> Path:
    path = staging_record_path(metadata, root)
    existing = read_json(path)
    created = existing.get("catalog_created_at") or now()
    relative_path = safe_staging_path(str(
        metadata.get("staging_relative_path")
        or metadata.get("relative_path")
        or metadata.get("name")
        or ""
    ))
    name = safe_staging_name(Path(relative_path).name)
    state = metadata.get("state") or existing.get("staging_state") or "staged"
    state_history = list(existing.get("state_history") or [])
    if not state_history or state_history[-1].get("state") != state:
        state_history.append({"state": state, "at": now()})
    record = {
        **existing,
        "record_type": "staging-sha256",
        "name": name,
        "staging_relative_path": relative_path,
        "size": int(metadata.get("size", -1)),
        "sha256": safe_sha256(metadata.get("sha256")),
        "uploaded_at": metadata.get("uploaded_at") or existing.get("uploaded_at") or now(),
        "staging_state": state,
        "state_history": state_history[-100:],
        "source": metadata.get("source") or existing.get("source"),
        "archive_format": metadata.get("archive_format") or existing.get("archive_format"),
        "catalog_created_at": created,
        "catalog_updated_at": now(),
    }
    if state != "deleted":
        record.pop("staging_deleted_at", None)
        record.pop("staging_cleanup_job_id", None)
        record.pop("staging_cleanup_candidate_digest", None)
        record.pop("staging_cleanup_proof_digest", None)
    if record["size"] < 0:
        raise ValueError("invalid staged size")
    atomic_json(path, record)
    return path


@catalog_locked(1)
def mark_staging_deleted(
    metadata: dict,
    root: Path = DEFAULT_ROOT,
    *,
    cleanup_job_id: str | None = None,
    cleanup_candidate_digest: str | None = None,
) -> Path:
    path = record_staging(metadata, root)
    record = read_json(path)
    deleted_at = now()
    history = list(record.get("state_history") or [])
    if not history or history[-1].get("state") != "deleted":
        history.append({"state": "deleted", "at": deleted_at})
    record.update({
        "staging_state": "deleted",
        "state_history": history[-100:],
        "staging_deleted_at": deleted_at,
        "catalog_updated_at": now(),
    })
    if cleanup_job_id is not None or cleanup_candidate_digest is not None:
        if (
            not isinstance(cleanup_job_id, str)
            or not cleanup_job_id
            or len(cleanup_job_id) > 128
            or any(ord(char) < 32 or ord(char) == 127 for char in cleanup_job_id)
            or not isinstance(cleanup_candidate_digest, str)
            or len(cleanup_candidate_digest) != 64
            or any(char not in "0123456789abcdef" for char in cleanup_candidate_digest)
        ):
            raise ValueError("invalid staging cleanup transaction identity")
        record.update({
            "staging_cleanup_job_id": cleanup_job_id,
            "staging_cleanup_candidate_digest": cleanup_candidate_digest,
            "staging_cleanup_proof_digest": safe_sha256(metadata.get("cleanup_proof_digest")),
        })
    else:
        record.pop("staging_cleanup_job_id", None)
        record.pop("staging_cleanup_candidate_digest", None)
        record.pop("staging_cleanup_proof_digest", None)
    atomic_json(path, record)
    return path


def media_root(media_serial: str, root: Path = DEFAULT_ROOT) -> Path:
    return Path(root) / "media" / safe_media_serial(media_serial)


def volume_path(media_serial: str, root: Path = DEFAULT_ROOT) -> Path:
    return media_root(media_serial, root) / "volume.json"


def media_record_path(media_serial: str, tape_path: str, root: Path = DEFAULT_ROOT) -> Path:
    serial = safe_media_serial(media_serial)
    relative_text = safe_tape_path(tape_path)
    relative = Path(relative_text)
    base = media_root(serial, root)
    legacy = base.joinpath(*relative.parts[:-1], relative.name + ".sha256.json")
    key = hashlib.sha256(relative_text.encode("utf-8")).hexdigest()
    indexed = base / "_records" / key[:2] / f"{key}.sha256.json"
    # 旧版扁平记录只读写兼容；所有新路径写入独立哈希索引，杜绝文件/目录碰撞。
    if legacy.is_file() and not indexed.exists():
        return legacy
    return indexed


@catalog_locked(1)
def record_volume(media: dict, root: Path = DEFAULT_ROOT) -> Path:
    serial = safe_media_serial(str(media.get("media_serial") or ""))
    path = volume_path(serial, root)
    existing = read_json(path)
    record = {
        **existing,
        **{key: value for key, value in media.items() if value is not None and value != ""},
        "media_serial": serial,
        "catalog_created_at": existing.get("catalog_created_at") or now(),
        "catalog_updated_at": now(),
    }
    atomic_json(path, record)
    return path


@catalog_locked(2)
def record_media_file(
    media: dict,
    record: dict,
    root: Path = DEFAULT_ROOT,
    *,
    update_volume: bool = True,
) -> Path:
    serial = safe_media_serial(str(media.get("media_serial") or ""))
    tape_path = safe_tape_path(str(record.get("tape_path") or ""))
    path = media_record_path(serial, tape_path, root)
    existing = read_json(path)
    incoming_sha = safe_sha256(record.get("sha256"), required=False)
    expected_sha = incoming_sha or safe_sha256(existing.get("sha256"), required=False)
    size_value = record.get("size", existing.get("size", -1))
    size = int(size_value)
    if size < 0:
        raise ValueError("invalid media file size")
    generation_changed = bool(existing) and any(
        record.get(key) not in {None, ""}
        and record.get(key) != existing.get(key)
        for key in ("archive_generation_id", "archive_job_id", "completed_at", "archived_at")
    )
    incoming_cleanup_proof = record.get("cleanup_proof")
    if incoming_cleanup_proof is not None and (
        generation_changed or incoming_cleanup_proof != existing.get("cleanup_proof")
    ):
        raise ValueError("record_media_file cannot introduce or move a cleanup proof")
    base = dict(existing)
    if generation_changed:
        # A newly archived generation must never inherit a previous generation's
        # success/failure flags. Archive workers supply fresh values below;
        # callers that omit them intentionally leave the new generation pending.
        for key in (
            "last_verification",
            "verification_mode",
            "full_readback_verified",
            "full_readback_verified_at",
            "quick_verified",
            "verified",
            "readback_sha256",
            "readback_io_mode",
            "readback_status",
            "proof_status",
            "physical_media_read_verified",
            "physical_read_evidence",
            "cleanup_proof",
            "stat_size",
            "stat_mtime_ns",
        ):
            base.pop(key, None)
    payload = {
        **base,
        **record,
        "record_type": "media-sha256",
        "media_serial": serial,
        "tape_path": tape_path,
        "name": Path(tape_path).name,
        "size": size,
        "sha256": expected_sha,
        "catalog_created_at": existing.get("catalog_created_at") or now(),
        "catalog_updated_at": now(),
    }
    state = payload.get("catalog_state")
    history = list(existing.get("state_history") or [])
    if state and (not history or history[-1].get("state") != state):
        history.append({"state": state, "at": now()})
    payload["state_history"] = history[-100:]
    if "present_on_last_sync" not in payload:
        payload["present_on_last_sync"] = None
    atomic_json(path, payload)
    if update_volume:
        record_volume(media, root)
    return path


def _iter_record_paths(media_serial: str, root: Path) -> list[Path]:
    base = media_root(media_serial, root)
    if not base.is_dir():
        return []
    return sorted(
        path for path in base.rglob("*.sha256.json")
        if "_snapshots" not in path.parts and path.is_file()
    )


def catalog_snapshot(media_serial: str | None = None, root: Path = DEFAULT_ROOT) -> dict:
    root = Path(root)
    if media_serial is None:
        current = get_current_media(root)
        media_serial = current.get("media_serial") if current else None
    if not media_serial:
        media_dirs = sorted((root / "media").iterdir()) if (root / "media").is_dir() else []
        return {
            "media": None,
            "files": [],
            "known_media": [path.name for path in media_dirs if path.is_dir()],
        }
    serial = safe_media_serial(media_serial)
    files = [read_json(path) for path in _iter_record_paths(serial, root)]
    files = [record for record in files if record]
    files.sort(key=lambda item: str(item.get("tape_path") or ""))
    known_media = sorted(path.name for path in (root / "media").iterdir() if path.is_dir()) if (root / "media").is_dir() else []
    return {
        "media": read_json(volume_path(serial, root), {"media_serial": serial}),
        "files": files,
        "known_media": known_media,
    }


def _scan_mount(mountpoint: Path) -> dict[str, dict]:
    root = Path(mountpoint).resolve()
    if not root.is_dir():
        raise RuntimeError("LTFS mountpoint is unavailable for catalog sync")
    actual: dict[str, dict] = {}
    def fail_scan(error: OSError) -> None:
        raise RuntimeError(f"LTFS catalog scan failed: {error}") from error

    for directory, dirnames, filenames in os.walk(root, followlinks=False, onerror=fail_scan):
        current = Path(directory)
        dirnames[:] = [name for name in dirnames if not name.startswith(".")]
        for name in filenames:
            if name.startswith("."):
                continue
            path = current / name
            try:
                if path.is_symlink() or not path.is_file():
                    continue
                stat = path.stat()
                relative = safe_tape_path(path.relative_to(root).as_posix())
            except OSError as exc:
                raise RuntimeError(f"LTFS catalog stat failed for {path}: {exc}") from exc
            except ValueError:
                continue
            actual[relative] = {
                "tape_path": relative,
                "name": path.name,
                "size": stat.st_size,
                "stat_mtime_ns": stat.st_mtime_ns,
            }
    return actual


@catalog_locked(2)
def sync_media_tree(media: dict, mountpoint: Path, root: Path = DEFAULT_ROOT) -> dict:
    serial = safe_media_serial(str(media.get("media_serial") or ""))
    actual = _scan_mount(Path(mountpoint))
    existing = {
        record.get("tape_path"): record
        for record in catalog_snapshot(serial, root)["files"]
        if record.get("tape_path")
    }
    synced_at = now()
    for tape_path, stat_record in actual.items():
        previous = existing.get(tape_path, {})
        path = record_media_file(
            media,
            {
                **stat_record,
                "sha256": previous.get("sha256"),
                "present_on_last_sync": True,
                "size_matches_expected": previous.get("size") in {None, stat_record["size"]},
                "last_seen_at": synced_at,
                "last_sync_at": synced_at,
                "catalog_state": "present" if previous.get("sha256") else "untracked",
            },
            root,
            update_volume=False,
        )
        existing[tape_path] = read_json(path)
    for tape_path, previous in existing.items():
        if tape_path in actual:
            continue
        path = media_record_path(serial, tape_path, root)
        previous.update({
            "present_on_last_sync": False,
            "last_sync_at": synced_at,
            "catalog_state": "logically-deleted" if previous.get("logical_deleted_at") else "missing",
            "catalog_updated_at": synced_at,
        })
        history = list(previous.get("state_history") or [])
        if not history or history[-1].get("state") != previous["catalog_state"]:
            history.append({"state": previous["catalog_state"], "at": synced_at})
        previous["state_history"] = history[-100:]
        atomic_json(path, previous)
    snapshot = {
        "record_type": "media-index-snapshot",
        "media_serial": serial,
        "synced_at": synced_at,
        "present_files": len(actual),
        "known_files": len(existing),
        "missing_known_files": sum(1 for path in existing if path not in actual),
        "files": [actual[key] for key in sorted(actual)],
    }
    stamp = dt.datetime.now().astimezone().strftime("%Y%m%dT%H%M%S%f%z")
    atomic_json(media_root(serial, root) / "_snapshots" / f"{stamp}.json", snapshot)
    volume = read_json(volume_path(serial, root), media)
    volume.update({
        **media,
        "media_serial": serial,
        "last_catalog_sync_at": synced_at,
        "last_catalog_present_files": snapshot["present_files"],
        "last_catalog_missing_files": snapshot["missing_known_files"],
    })
    atomic_json(volume_path(serial, root), volume)
    return snapshot


@catalog_locked(3)
def update_verification(
    media_serial: str,
    tape_path: str,
    result: dict,
    root: Path = DEFAULT_ROOT,
    *,
    proof_context: dict | None = None,
    expected_generation_fingerprint: str | None = None,
) -> Path:
    path = media_record_path(media_serial, tape_path, root)
    record = read_json(path)
    if not record:
        raise FileNotFoundError("checksum catalog record does not exist")
    if (expected_generation_fingerprint is not None
        and staging_cleanup.archive_generation_fingerprint(record) != expected_generation_fingerprint):
        raise RuntimeError("checksum catalog generation changed before verification update")
    expected = safe_sha256(record.get("sha256"))
    readback = safe_sha256(result.get("readback_sha256"), required=False)
    expected_size = int(record.get("size", -1))
    actual_size = result.get("actual_size")
    requested_status = str(result.get("status") or "failed").lower()
    explicitly_verified = result.get("verified")
    readback_io_mode = result.get("readback_io_mode")
    readback_verified = bool(
        readback_io_mode == "o_direct"
        and type(actual_size) is int
        and actual_size == expected_size
        and readback == expected
        and result.get("readback_status") == "passed"
        and result.get("full_readback_verified") is True
    )
    verified = bool(
        requested_status == "passed"
        and explicitly_verified is True
        and readback_verified
    )
    verified_at = result.get("verified_at") or now()
    physical_read_evidence = result.get("physical_read_evidence")
    try:
        validated_physical_evidence = ltfs_physical_read.validate_physical_read_evidence(
            physical_read_evidence,
            expected_size=expected_size,
        )
        # LP1B is diagnostic only.  The v4 cleanup assurance is the exact
        # O_DIRECT complete-read byte count and SHA-256, not physical-medium
        # provenance.
        physical_media_read_verified = False
    except (TypeError, ValueError, ltfs_physical_read.PhysicalReadEvidenceError):
        validated_physical_evidence = None
        physical_media_read_verified = False
    verification = {
        **result,
        "status": "passed" if verified else (requested_status if requested_status != "passed" else "failed"),
        "verified": verified,
        "expected_sha256": expected,
        "readback_sha256": readback,
        "verified_at": verified_at,
    }
    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        verification.pop("cleanup_proof", None)
        verification.pop("_cleanup_proof_context", None)
    raw_cleanup_proof = (
        result.get("cleanup_proof")
        if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
        else None
    )
    if result.get("proof_status") == "passed" and not isinstance(raw_cleanup_proof, dict):
        verified = False
    cleanup_proof = raw_cleanup_proof if verified else None
    if cleanup_proof is not None:
        try:
            if (
                cleanup_proof.get("proof_version") != staging_cleanup.PROOF_VERSION
                or cleanup_proof.get("assurance")
                != staging_cleanup.CLEANUP_PROOF_ASSURANCE
            ):
                raise ValueError("cleanup proof assurance does not match current policy")
            if not isinstance(proof_context, dict) or set(proof_context) != {
                "mount_session_id", "current_proof_namespace", "root_mount_id",
                "target_mount_id", "mount_root_identity", "target_identity",
            }:
                raise ValueError("cleanup proof requires an independent current context")
            proof_identity = staging_cleanup.StrictIdentity.from_mapping(proof_context["target_identity"])
            proof_root_identity = staging_cleanup.StrictIdentity.from_mapping(proof_context["mount_root_identity"])
            proof_valid = staging_cleanup.validate_readback_proof(
                record,
                cleanup_proof,
                media_serial=media_serial,
                tape_path=tape_path,
                mount_session_id=proof_context["mount_session_id"],
                current_proof_namespace=proof_context["current_proof_namespace"],
                root_mount_id=proof_context["root_mount_id"],
                target_mount_id=proof_context["target_mount_id"],
                mount_root_identity=proof_root_identity,
                target_identity=proof_identity,
            )
        except (AttributeError, TypeError, ValueError):
            proof_valid = False
        if not proof_valid:
            raise ValueError("invalid cleanup proof for verification result")
    readback_status = "passed" if readback_verified else ("pending" if requested_status == "paused" else "failed")
    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        proof_status = "not-authorized"
    elif cleanup_proof is not None:
        proof_status = "passed"
    elif verified:
        proof_status = "not-applicable"
    elif result.get("proof_status") == "failed":
        proof_status = "failed"
    else:
        proof_status = "not-created"
    verification.update({
        "status": "passed" if verified else (requested_status if requested_status != "passed" else "failed"),
        "verified": verified,
        "actual_size": actual_size,
        "readback_io_mode": readback_io_mode,
        "readback_status": readback_status,
        "proof_status": proof_status,
        "full_readback_verified": readback_verified,
        "physical_media_read_verified": physical_media_read_verified,
        "physical_read_evidence": validated_physical_evidence,
        "cleanup_assurance": (
            staging_cleanup.CLEANUP_PROOF_ASSURANCE
            if cleanup_proof is not None else None
        ),
    })
    history = list(record.get("verification_history") or [])
    history.append(verification)
    record.update({
        "last_verification": verification,
        "verification_history": history[-100:],
        "verification_mode": "full",
        "full_readback_verified": readback_verified,
        "full_readback_verified_at": verified_at if readback_verified else None,
        "verified": verified,
        "readback_sha256": readback,
        "readback_io_mode": readback_io_mode,
        "readback_status": readback_status,
        "proof_status": proof_status,
        "physical_media_read_verified": physical_media_read_verified,
        "physical_read_evidence": validated_physical_evidence,
        "cleanup_assurance": (
            staging_cleanup.CLEANUP_PROOF_ASSURANCE
            if cleanup_proof is not None else None
        ),
        "catalog_updated_at": now(),
    })
    if cleanup_proof is not None:
        record["cleanup_proof"] = cleanup_proof
    else:
        # A cleanup authorization and proof_status must always come from this
        # exact verification commit. Never retain an older proof across a new
        # proof-less verification, even when the logical read itself passed.
        record.pop("cleanup_proof", None)
    atomic_json(path, record)
    return path


@catalog_locked(3)
def attach_cleanup_authorization(
    media_serial: str,
    tape_path: str,
    proof: dict,
    root: Path = DEFAULT_ROOT,
    *,
    proof_context: dict,
) -> Path:
    """CAS-attach an audited migrated v4 authorization without rewriting history."""
    path = media_record_path(media_serial, tape_path, root)
    record = read_json(path)
    if not staging_cleanup.strict_present_record(record):
        raise ValueError("current catalog generation is not cleanup-authorizable")
    if not isinstance(proof, dict) or proof.get("authorization_source") != "logical-v4-backfill":
        raise ValueError("cleanup authorization is not an explicit v4 migration")
    last = record.get("last_verification")
    if not isinstance(last, dict):
        raise ValueError("catalog has no frozen verification to migrate")
    expected_size = int(record.get("size", -1))
    expected_sha = safe_sha256(record.get("sha256"))
    if (
        last.get("job_id") != proof.get("verification_job_id")
        or last.get("verified_at") != proof.get("verified_at")
        or last.get("status") != "passed"
        or last.get("verified") is not True
        or last.get("readback_io_mode") != "o_direct"
        or last.get("readback_status") != "passed"
        or last.get("full_readback_verified") is not True
        or last.get("actual_size") != expected_size
        or safe_sha256(last.get("readback_sha256")) != expected_sha
        or type(last.get("stat_mtime_ns")) is not int
        or last.get("stat_mtime_ns") != proof.get("target_mtime_ns")
    ):
        raise ValueError("catalog verification changed or is not migration-eligible")
    if not isinstance(proof_context, dict) or set(proof_context) != {
        "mount_session_id", "current_proof_namespace", "root_mount_id",
        "target_mount_id", "mount_root_identity", "target_identity",
    }:
        raise ValueError("cleanup migration requires an independent current context")
    root_identity = staging_cleanup.StrictIdentity.from_mapping(
        proof_context["mount_root_identity"]
    )
    target_identity = staging_cleanup.StrictIdentity.from_mapping(
        proof_context["target_identity"]
    )
    if not staging_cleanup.validate_readback_proof(
        record,
        proof,
        media_serial=media_serial,
        tape_path=tape_path,
        mount_session_id=proof_context["mount_session_id"],
        current_proof_namespace=proof_context["current_proof_namespace"],
        root_mount_id=proof_context["root_mount_id"],
        target_mount_id=proof_context["target_mount_id"],
        mount_root_identity=root_identity,
        target_identity=target_identity,
    ):
        raise ValueError("migrated cleanup authorization does not match current target")
    existing = record.get("cleanup_proof")
    if existing is not None and existing != proof:
        raise ValueError("a different cleanup authorization is already attached")
    record.update({
        "cleanup_proof": proof,
        "cleanup_assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
        "cleanup_authorized_at": proof["authorization_issued_at"],
        "cleanup_authorization_source": proof["authorization_source"],
        "proof_status": "passed",
        "catalog_updated_at": now(),
    })
    # Deliberately leave last_verification, verification_history and
    # full_readback_verified_at untouched: migration is authorization issuance,
    # not a newly performed readback.
    atomic_json(path, record)
    return path


@catalog_locked(3)
def mark_logically_deleted(
    media_serial: str,
    tape_path: str,
    details: dict | None = None,
    root: Path = DEFAULT_ROOT,
) -> Path:
    path = media_record_path(media_serial, tape_path, root)
    record = read_json(path)
    if not record:
        record = {
            "record_type": "media-sha256",
            "media_serial": safe_media_serial(media_serial),
            "tape_path": safe_tape_path(tape_path),
            "name": Path(tape_path).name,
            "size": int((details or {}).get("size", 0)),
            "sha256": None,
            "catalog_created_at": now(),
        }
    record.update({
        **(details or {}),
        "logical_deleted_at": now(),
        "present_on_last_sync": False,
        "catalog_state": "logically-deleted",
        "catalog_updated_at": now(),
        "physical_erase_performed": False,
        "capacity_reclaimed": False,
    })
    history = list(record.get("state_history") or [])
    if not history or history[-1].get("state") != "logically-deleted":
        history.append({"state": "logically-deleted", "at": record["logical_deleted_at"]})
    record["state_history"] = history[-100:]
    atomic_json(path, record)
    return path


def current_media_path(root: Path = DEFAULT_ROOT) -> Path:
    return Path(root) / "current-media.json"


@catalog_locked(1)
def set_current_media(media: dict, root: Path = DEFAULT_ROOT) -> Path:
    serial = safe_media_serial(str(media.get("media_serial") or ""))
    path = current_media_path(root)
    previous = read_json(path)
    record = {
        **previous,
        **media,
        "media_serial": serial,
        "updated_at": now(),
    }
    atomic_json(path, record)
    record_volume(record, root)
    return path


def get_current_media(root: Path = DEFAULT_ROOT) -> dict:
    return read_json(current_media_path(root))


@catalog_locked(1)
def mark_media_ejected(media_serial: str, root: Path = DEFAULT_ROOT) -> Path:
    current = get_current_media(root)
    serial = safe_media_serial(media_serial)
    if current and current.get("media_serial") not in {None, serial}:
        raise RuntimeError("current medium serial changed before eject completion")
    current.update({
        "media_serial": serial,
        "present": False,
        "mounted": False,
        "ejected_at": now(),
        "updated_at": now(),
    })
    atomic_json(current_media_path(root), current)
    volume = read_json(volume_path(serial, root), {"media_serial": serial})
    volume.update({"last_ejected_at": current["ejected_at"], "catalog_updated_at": now()})
    atomic_json(volume_path(serial, root), volume)
    return current_media_path(root)
