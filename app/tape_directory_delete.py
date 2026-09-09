#!/usr/bin/env python3
"""Bounded, descriptor-relative safety primitives for LTFS directory deletion.

This module never reads file contents.  A caller must additionally serialize the
operation, bind it to the mounted physical medium, commit the LTFS index, and
persist an audit trail.
"""
from __future__ import annotations

import errno
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import unicodedata
from typing import Callable

DEFAULT_MAX_ENTRIES = 10_000
DEFAULT_MAX_DEPTH = 32
DEFAULT_MAX_PATH_BYTES = 2 * 1024 * 1024
_JOB_ID_RE = re.compile(r"[A-Za-z0-9._-]{8,80}")
_QUARANTINE_RE = re.compile(r"\.fnos-delete-[A-Za-z0-9]{1,24}-(?:[0-9]{6}|file)-[0-9a-f]{32}")

MountIdReader = Callable[[int], int]
BeforeCapture = Callable[[int, str, str], None]


def validate_managed_directory_path(value: str) -> str:
    """Accept one exact NFC relative directory below the managed Archive root."""
    raw = str(value or "")
    if raw != unicodedata.normalize("NFC", raw):
        raise ValueError("目录路径必须使用 NFC 规范形式")
    if not raw or raw != raw.strip() or raw.startswith("/") or "\\" in raw:
        raise ValueError("目录路径必须是精确的相对路径")
    if raw.endswith("/") or "//" in raw:
        raise ValueError("目录路径不能包含空目录段")
    parts = raw.split("/")
    if len(parts) < 2 or parts[0] != "Archive":
        raise ValueError("只允许删除 Archive 下的非根目录")
    for part in parts:
        if part in {"", ".", ".."} or part.startswith("."):
            raise ValueError("目录路径包含被禁止的目录段")
        if part != part.strip() or any(ord(ch) < 32 or ord(ch) == 127 for ch in part):
            raise ValueError("目录路径包含空白边界或控制字符")
        if len(part.encode("utf-8")) > 240:
            raise ValueError("目录路径段过长")
    if len(raw.encode("utf-8")) > 2048:
        raise ValueError("目录路径过长")
    return raw


def validate_managed_file_path(value: str) -> str:
    """Accept one exact NFC relative file path below the managed Archive root."""
    raw = str(value or "")
    if raw != unicodedata.normalize("NFC", raw):
        raise ValueError("文件路径必须使用 NFC 规范形式")
    if not raw or raw != raw.strip() or raw.startswith("/") or "\\" in raw:
        raise ValueError("文件路径必须是精确的相对路径")
    if raw.endswith("/") or "//" in raw:
        raise ValueError("文件路径不能包含空目录段")
    parts = raw.split("/")
    if len(parts) < 2 or parts[0] != "Archive":
        raise ValueError("只允许删除 Archive 下的文件")
    for part in parts:
        if part in {"", ".", ".."} or part.startswith("."):
            raise ValueError("文件路径包含被禁止的目录段")
        if part != part.strip() or any(ord(ch) < 32 or ord(ch) == 127 for ch in part):
            raise ValueError("文件路径包含空白边界或控制字符")
        if len(part.encode("utf-8")) > 240:
            raise ValueError("文件路径段过长")
    if len(raw.encode("utf-8")) > 2048:
        raise ValueError("文件路径过长")
    return raw


def linux_mount_id(fd: int) -> int:
    """Return Linux mnt_id for an open descriptor; fail closed elsewhere."""
    proc_path = f"/proc/self/fdinfo/{int(fd)}"
    proc_fd = -1
    try:
        proc_fd = os.open(
            proc_path,
            os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0),
        )
        payload = bytearray()
        maximum = 64 * 1024
        while len(payload) <= maximum:
            chunk = os.read(proc_fd, min(4096, maximum + 1 - len(payload)))
            if not chunk:
                break
            payload.extend(chunk)
        if len(payload) > maximum:
            raise RuntimeError("文件描述符挂载信息过大")
        text = bytes(payload).decode("ascii", "strict")
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise RuntimeError("无法读取文件描述符挂载 ID") from exc
    finally:
        if proc_fd >= 0:
            os.close(proc_fd)
    for line in text.splitlines():
        if line.startswith("mnt_id:"):
            try:
                return int(line.split(":", 1)[1].strip())
            except ValueError as exc:
                raise RuntimeError("文件描述符挂载 ID 无效") from exc
    raise RuntimeError("文件描述符缺少挂载 ID")


def _directory_flags() -> int:
    flags = os.O_RDONLY
    flags |= getattr(os, "O_DIRECTORY", 0)
    flags |= getattr(os, "O_CLOEXEC", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    return flags


def _file_flags() -> int:
    return (
        os.O_RDONLY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )


def _entry_name(name: str) -> str:
    if (
        not name
        or name in {".", ".."}
        or name.startswith(".")
        or name != unicodedata.normalize("NFC", name)
        or name != name.strip()
        or "/" in name
        or "\\" in name
        or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
    ):
        raise ValueError("目录树包含隐藏、非规范或不可安全处理的名称")
    if len(name.encode("utf-8")) > 240:
        raise ValueError("目录树包含过长名称")
    return name


def _identity(info: os.stat_result, *, kind: str, mount_id: int, path: str) -> dict:
    return {
        "path": path,
        "kind": kind,
        "device": int(info.st_dev),
        "inode": int(info.st_ino),
        "mode": int(info.st_mode),
        "size": int(info.st_size),
        "mtime_ns": int(info.st_mtime_ns),
        "ctime_ns": int(info.st_ctime_ns),
        "nlink": int(info.st_nlink),
        "mount_id": int(mount_id),
    }


def _same_identity(
    actual: os.stat_result,
    expected: dict,
    mount_id: int,
    *,
    mutable_directory: bool = False,
    captured: bool = False,
) -> bool:
    stable = (
        int(actual.st_dev) == int(expected["device"])
        and int(actual.st_ino) == int(expected["inode"])
        and stat.S_IFMT(actual.st_mode) == stat.S_IFMT(int(expected["mode"]))
        and int(mount_id) == int(expected["mount_id"])
    )
    if not stable:
        return False
    if mutable_directory:
        return True
    content_identity = (
        int(actual.st_nlink) == int(expected["nlink"])
        and int(actual.st_size) == int(expected["size"])
        and int(actual.st_mtime_ns) == int(expected["mtime_ns"])
    )
    # A successful same-directory rename may update ctime even though the
    # captured inode and its contents are unchanged.  Before capture, ctime is
    # still part of the immutable preflight identity; afterwards it is the one
    # field the capture operation itself is allowed to change.
    return content_identity and (captured or int(actual.st_ctime_ns) == int(expected["ctime_ns"]))


def _open_root(root: Path, mount_id_reader: MountIdReader) -> tuple[int, os.stat_result, int]:
    fd = os.open(os.fspath(root), _directory_flags())
    try:
        info = os.fstat(fd)
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("挂载根不是目录")
        mount_id = mount_id_reader(fd)
        return fd, info, mount_id
    except Exception:
        os.close(fd)
        raise


def _open_directory_at(parent_fd: int, name: str, mount_id_reader: MountIdReader) -> tuple[int, os.stat_result, int]:
    before = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if not stat.S_ISDIR(before.st_mode):
        raise ValueError("目标路径包含非目录项")
    fd = os.open(name, _directory_flags(), dir_fd=parent_fd)
    try:
        after = os.fstat(fd)
        mount_id = mount_id_reader(fd)
        if int(before.st_dev) != int(after.st_dev) or int(before.st_ino) != int(after.st_ino):
            raise RuntimeError("目录在检查与打开之间发生替换")
        return fd, after, mount_id
    except Exception:
        os.close(fd)
        raise


def _open_parent(root_fd: int, components: list[str], root_device: int, root_mount_id: int, mount_id_reader: MountIdReader) -> int:
    current = os.dup(root_fd)
    try:
        for component in components:
            child, info, mount_id = _open_directory_at(current, component, mount_id_reader)
            os.close(current)
            current = child
            if int(info.st_dev) != int(root_device) or int(mount_id) != int(root_mount_id):
                raise ValueError("目录路径跨越文件系统或挂载边界")
        return current
    except Exception:
        os.close(current)
        raise


def _manifest_digest(manifest: list[dict]) -> str:
    payload = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _namespace_independent_snapshot(snapshot: dict) -> dict:
    """Validate one snapshot and remove namespace-local mount identifiers.

    systemd filesystem sandboxing can clone or bind the same LTFS mount into a
    worker namespace with different ``mnt_id`` numbers.  The numbers remain
    useful for rejecting nested mounts inside each process, but they are not a
    stable cross-process identity.  Require every record to belong to its own
    snapshot root before removing those local numbers for revalidation.
    """
    root_mount_id = snapshot.get("root_mount_id")
    manifest = snapshot.get("manifest")
    tree_digest = snapshot.get("tree_digest")
    if type(root_mount_id) is not int or root_mount_id <= 0:
        raise RuntimeError("目录删除快照挂载身份无效")
    if not isinstance(manifest, list) or not manifest:
        raise RuntimeError("目录删除快照清单无效")
    try:
        if type(tree_digest) is not str or _manifest_digest(manifest) != tree_digest:
            raise RuntimeError("目录删除快照摘要无效")
    except (TypeError, ValueError) as exc:
        raise RuntimeError("目录删除快照摘要无效") from exc

    normalized_manifest = []
    for record in manifest:
        if not isinstance(record, dict):
            raise RuntimeError("目录删除快照记录无效")
        mount_id = record.get("mount_id")
        if type(mount_id) is not int or mount_id != root_mount_id:
            raise RuntimeError("目录删除快照包含不同挂载边界")
        normalized_manifest.append({
            key: value for key, value in record.items() if key != "mount_id"
        })

    normalized = dict(snapshot)
    normalized.pop("root_mount_id", None)
    normalized.pop("tree_digest", None)
    normalized["manifest"] = normalized_manifest
    return normalized


def _rename_absent_compat(parent_fd: int, source: str, destination: str) -> None:
    """Compatibility path for filesystems that reject renameat2 flags.

    The caller holds the global tape-operation lock and supplies an internal
    128-bit random quarantine name.  This preserves the existing no-overwrite
    check on LTFS/FUSE implementations that only support plain renameat.
    """
    try:
        os.stat(destination, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        raise FileExistsError(destination)
    os.rename(source, destination, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)


def _rename_no_replace(parent_fd: int, source: str, destination: str) -> None:
    """Atomically capture one name without overwriting a prior quarantine."""
    if sys.platform.startswith("linux"):
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = getattr(libc, "renameat2", None)
        if renameat2 is None:
            if not _QUARANTINE_RE.fullmatch(destination):
                raise RuntimeError("当前系统不支持安全的 RENAME_NOREPLACE")
            _rename_absent_compat(parent_fd, source, destination)
            return
        renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        renameat2.restype = ctypes.c_int
        result = renameat2(
            int(parent_fd),
            os.fsencode(source),
            int(parent_fd),
            os.fsencode(destination),
            1,  # RENAME_NOREPLACE
        )
        if result != 0:
            error = ctypes.get_errno()
            unsupported = {errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP}
            if hasattr(errno, "ENOTSUP"):
                unsupported.add(errno.ENOTSUP)
            if error not in unsupported or not _QUARANTINE_RE.fullmatch(destination):
                raise OSError(error, os.strerror(error), destination)
            _rename_absent_compat(parent_fd, source, destination)
        return

    # Test/development fallback for non-Linux hosts uses the same cooperative
    # no-overwrite protocol as Linux LTFS/FUSE without renameat2 flags.
    _rename_absent_compat(parent_fd, source, destination)


def build_directory_snapshot(
    mountpoint: Path,
    raw_path: str,
    *,
    mount_id_reader: MountIdReader = linux_mount_id,
    max_entries: int = DEFAULT_MAX_ENTRIES,
    max_depth: int = DEFAULT_MAX_DEPTH,
    max_path_bytes: int = DEFAULT_MAX_PATH_BYTES,
) -> dict:
    """Metadata-only recursive scan of one managed LTFS directory tree."""
    relative = validate_managed_directory_path(raw_path)
    if max_entries < 1 or max_depth < 1 or max_path_bytes < 1:
        raise ValueError("目录扫描限制无效")
    root_fd, root_info, root_mount_id = _open_root(Path(mountpoint), mount_id_reader)
    manifest: list[dict] = []
    total_path_bytes = 0
    try:
        parts = relative.split("/")
        parent_fd = _open_parent(root_fd, parts[:-1], root_info.st_dev, root_mount_id, mount_id_reader)
        try:
            target_fd, target_info, target_mount_id = _open_directory_at(parent_fd, parts[-1], mount_id_reader)
        finally:
            os.close(parent_fd)
        if int(target_info.st_dev) != int(root_info.st_dev) or int(target_mount_id) != int(root_mount_id):
            os.close(target_fd)
            raise ValueError("目标目录跨越文件系统或挂载边界")

        def add_record(info: os.stat_result, kind: str, mount_id: int, path: str) -> None:
            nonlocal total_path_bytes
            total_path_bytes += len(path.encode("utf-8"))
            if total_path_bytes > max_path_bytes:
                raise ValueError("目录树路径总长度超过安全上限")
            if len(manifest) >= max_entries:
                raise ValueError("目录树项目数量超过安全上限")
            manifest.append(_identity(info, kind=kind, mount_id=mount_id, path=path))

        def walk(directory_fd: int, directory_info: os.stat_result, path: str, depth: int) -> None:
            if depth > max_depth:
                raise ValueError("目录树深度超过安全上限")
            add_record(directory_info, "directory", mount_id_reader(directory_fd), path)
            names = []
            with os.scandir(directory_fd) as entries:
                for entry in entries:
                    if len(manifest) + len(names) >= max_entries:
                        raise ValueError("目录树项目数量超过安全上限")
                    name = entry.name
                    _entry_name(name)
                    names.append(name)
            names.sort()
            for name in names:
                child_path = f"{path}/{name}"
                before = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
                if stat.S_ISLNK(before.st_mode):
                    raise ValueError("目录树包含符号链接")
                if int(before.st_dev) != int(root_info.st_dev):
                    raise ValueError("目录树跨越文件系统边界")
                if stat.S_ISDIR(before.st_mode):
                    child_fd, after, mount_id = _open_directory_at(directory_fd, name, mount_id_reader)
                    try:
                        if int(after.st_dev) != int(root_info.st_dev) or int(mount_id) != int(root_mount_id):
                            raise ValueError("目录树跨越挂载边界")
                        walk(child_fd, after, child_path, depth + 1)
                    finally:
                        os.close(child_fd)
                elif stat.S_ISREG(before.st_mode):
                    if int(before.st_nlink) != 1:
                        raise ValueError("目录树包含硬链接文件")
                    child_fd = os.open(name, _file_flags(), dir_fd=directory_fd)
                    try:
                        after = os.fstat(child_fd)
                        mount_id = mount_id_reader(child_fd)
                        if not _same_identity(after, _identity(before, kind="file", mount_id=mount_id, path=child_path), mount_id):
                            raise RuntimeError("文件在检查与打开之间发生替换")
                        if int(after.st_dev) != int(root_info.st_dev) or int(mount_id) != int(root_mount_id):
                            raise ValueError("目录树跨越挂载边界")
                        add_record(after, "file", mount_id, child_path)
                    finally:
                        os.close(child_fd)
                else:
                    raise ValueError("目录树包含非普通文件或目录")

        try:
            walk(target_fd, target_info, relative, 1)
        finally:
            os.close(target_fd)
    finally:
        os.close(root_fd)

    files = [record for record in manifest if record["kind"] == "file"]
    directories = [record for record in manifest if record["kind"] == "directory"]
    return {
        "version": 1,
        "path": relative,
        "root_device": int(root_info.st_dev),
        "root_mount_id": int(root_mount_id),
        "file_count": len(files),
        "directory_count": len(directories),
        "total_bytes": sum(int(record["size"]) for record in files),
        "tree_digest": _manifest_digest(manifest),
        "manifest": manifest,
        "limits": {
            "max_entries": int(max_entries),
            "max_depth": int(max_depth),
            "max_path_bytes": int(max_path_bytes),
        },
    }


def assert_snapshot_current(
    mountpoint: Path,
    snapshot: dict,
    *,
    mount_id_reader: MountIdReader = linux_mount_id,
) -> dict:
    """Rebuild and byte-compare the complete bounded manifest before mutation."""
    if not isinstance(snapshot, dict) or snapshot.get("version") != 1:
        raise ValueError("目录删除快照版本无效")
    limits = snapshot.get("limits") or {}
    current = build_directory_snapshot(
        mountpoint,
        str(snapshot.get("path") or ""),
        mount_id_reader=mount_id_reader,
        max_entries=int(limits.get("max_entries", DEFAULT_MAX_ENTRIES)),
        max_depth=int(limits.get("max_depth", DEFAULT_MAX_DEPTH)),
        max_path_bytes=int(limits.get("max_path_bytes", DEFAULT_MAX_PATH_BYTES)),
    )
    expected = {
        key: snapshot.get(key)
        for key in ("version", "path", "root_device", "root_mount_id", "file_count", "directory_count", "total_bytes", "tree_digest", "manifest", "limits")
    }
    if _namespace_independent_snapshot(current) != _namespace_independent_snapshot(expected):
        raise RuntimeError("目标目录树在预检后发生变化，请重新预检")
    return current


def delete_snapshot_tree(
    mountpoint: Path,
    snapshot: dict,
    job_id: str,
    *,
    mount_id_reader: MountIdReader = linux_mount_id,
    before_capture: BeforeCapture | None = None,
) -> dict:
    """Delete one unchanged snapshot with capture-then-verify leaf handling.

    On identity mismatch, the captured object remains under a hidden quarantine
    name and this function raises.  The caller must record manual-review state.
    """
    if not _JOB_ID_RE.fullmatch(str(job_id or "")):
        raise ValueError("目录删除任务 ID 无效")
    current = assert_snapshot_current(mountpoint, snapshot, mount_id_reader=mount_id_reader)
    manifest = current["manifest"]
    by_path = {str(record["path"]): record for record in manifest}
    if len(by_path) != len(manifest):
        raise ValueError("目录删除快照包含重复路径")
    children: dict[str, list[str]] = {}
    for path in by_path:
        parent = path.rsplit("/", 1)[0] if "/" in path else ""
        children.setdefault(parent, []).append(path)
    for values in children.values():
        values.sort()

    root_fd, root_info, root_mount_id = _open_root(Path(mountpoint), mount_id_reader)
    if int(root_info.st_dev) != int(current["root_device"]) or int(root_mount_id) != int(current["root_mount_id"]):
        os.close(root_fd)
        raise RuntimeError("挂载根身份在删除前发生变化")
    capture_index = 0
    deleted_files = 0
    deleted_directories = 0

    def capture_name() -> str:
        nonlocal capture_index
        capture_index += 1
        compact = re.sub(r"[^A-Za-z0-9]", "", job_id)[-24:] or "job"
        return f".fnos-delete-{compact}-{capture_index:06d}-{secrets.token_hex(16)}"

    def capture_and_remove(parent_fd: int, name: str, path: str, record: dict, *, directory: bool) -> None:
        if before_capture is not None:
            before_capture(parent_fd, name, path)
        quarantine = capture_name()
        _rename_no_replace(parent_fd, name, quarantine)
        try:
            flags = _directory_flags() if directory else _file_flags()
            captured_fd = os.open(quarantine, flags, dir_fd=parent_fd)
        except Exception as exc:
            raise RuntimeError(f"已隔离 {path}，但无法重新打开确认身份；需要人工复核") from exc
        try:
            captured = os.fstat(captured_fd)
            captured_mount_id = mount_id_reader(captured_fd)
            if not _same_identity(
                captured,
                record,
                captured_mount_id,
                mutable_directory=directory,
                captured=True,
            ):
                raise RuntimeError(f"已隔离 {path}，但身份与预检不一致；保留隔离对象等待人工复核")
            if directory and os.listdir(captured_fd):
                raise RuntimeError(f"已隔离目录 {path} 后发现新增内容；保留隔离目录等待人工复核")
        finally:
            os.close(captured_fd)
        if directory:
            os.rmdir(quarantine, dir_fd=parent_fd)
        else:
            os.unlink(quarantine, dir_fd=parent_fd)

    def remove_entry(parent_fd: int, name: str, path: str) -> None:
        nonlocal deleted_files, deleted_directories
        record = by_path[path]
        before = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        expected_kind = "directory" if stat.S_ISDIR(before.st_mode) else "file" if stat.S_ISREG(before.st_mode) else "other"
        if expected_kind != record["kind"]:
            raise RuntimeError(f"目标 {path} 类型在删除期间发生变化")
        if record["kind"] == "file":
            fd = os.open(name, _file_flags(), dir_fd=parent_fd)
            try:
                actual = os.fstat(fd)
                mount_id = mount_id_reader(fd)
                if not _same_identity(actual, record, mount_id):
                    raise RuntimeError(f"文件 {path} 身份在删除期间发生变化")
            finally:
                os.close(fd)
            capture_and_remove(parent_fd, name, path, record, directory=False)
            deleted_files += 1
            return

        directory_fd = os.open(name, _directory_flags(), dir_fd=parent_fd)
        try:
            actual = os.fstat(directory_fd)
            mount_id = mount_id_reader(directory_fd)
            if not _same_identity(actual, record, mount_id):
                raise RuntimeError(f"目录 {path} 身份在删除期间发生变化")
            direct_children = children.get(path, [])
            expected_names = [child.rsplit("/", 1)[-1] for child in direct_children]
            actual_names = sorted(os.listdir(directory_fd))
            if actual_names != expected_names:
                raise RuntimeError(f"目录 {path} 的直接内容在删除期间发生变化")
            for child_path in direct_children:
                remove_entry(directory_fd, child_path.rsplit("/", 1)[-1], child_path)
            if os.listdir(directory_fd):
                raise RuntimeError(f"目录 {path} 在删除期间出现新内容")
        finally:
            os.close(directory_fd)
        capture_and_remove(parent_fd, name, path, record, directory=True)
        deleted_directories += 1

    try:
        parts = current["path"].split("/")
        target_parent_fd = _open_parent(
            root_fd,
            parts[:-1],
            int(current["root_device"]),
            int(current["root_mount_id"]),
            mount_id_reader,
        )
        try:
            remove_entry(target_parent_fd, parts[-1], current["path"])
            try:
                os.stat(parts[-1], dir_fd=target_parent_fd, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                raise RuntimeError("目录删除后目标路径仍存在；需要人工复核")
        finally:
            os.close(target_parent_fd)
    finally:
        os.close(root_fd)

    return {
        "deleted": True,
        "path": current["path"],
        "tree_digest": current["tree_digest"],
        "deleted_files": deleted_files,
        "deleted_directories": deleted_directories,
        "logical_bytes_removed": int(current["total_bytes"]),
        "physical_erase_performed": False,
        "capacity_reclaimed": False,
    }


def delete_regular_file_captured(
    mountpoint: Path,
    raw_path: str,
    job_id: str,
    *,
    expected_size: int | None = None,
    mount_id_reader: MountIdReader = linux_mount_id,
    before_capture: BeforeCapture | None = None,
) -> dict:
    """Capture, reopen, identity-check, and unlink one managed regular file."""
    relative = validate_managed_file_path(raw_path)
    if not _JOB_ID_RE.fullmatch(str(job_id or "")):
        raise ValueError("文件删除任务 ID 无效")
    root_fd, root_info, root_mount_id = _open_root(Path(mountpoint), mount_id_reader)
    parts = relative.split("/")
    quarantine = ""
    try:
        parent_fd = _open_parent(root_fd, parts[:-1], root_info.st_dev, root_mount_id, mount_id_reader)
        try:
            before = os.stat(parts[-1], dir_fd=parent_fd, follow_symlinks=False)
            if not stat.S_ISREG(before.st_mode) or int(before.st_nlink) != 1:
                raise ValueError("删除目标不是无硬链接的普通文件")
            if expected_size is not None and int(before.st_size) != int(expected_size):
                raise RuntimeError("文件大小与可信记录不一致，拒绝删除")
            opened = os.open(parts[-1], _file_flags(), dir_fd=parent_fd)
            try:
                actual = os.fstat(opened)
                mount_id = mount_id_reader(opened)
                expected = _identity(before, kind="file", mount_id=mount_id, path=relative)
                if not _same_identity(actual, expected, mount_id):
                    raise RuntimeError("文件在检查与打开之间发生替换")
                if int(actual.st_dev) != int(root_info.st_dev) or int(mount_id) != int(root_mount_id):
                    raise ValueError("文件跨越文件系统或挂载边界")
            finally:
                os.close(opened)
            if before_capture is not None:
                before_capture(parent_fd, parts[-1], relative)
            compact = re.sub(r"[^A-Za-z0-9]", "", job_id)[-24:] or "job"
            quarantine = f".fnos-delete-{compact}-file-{secrets.token_hex(16)}"
            _rename_no_replace(parent_fd, parts[-1], quarantine)
            try:
                captured_fd = os.open(quarantine, _file_flags(), dir_fd=parent_fd)
            except Exception as exc:
                raise RuntimeError("文件已隔离但无法重新打开确认；需要人工复核") from exc
            try:
                captured = os.fstat(captured_fd)
                captured_mount_id = mount_id_reader(captured_fd)
                if not _same_identity(captured, expected, captured_mount_id, captured=True):
                    raise RuntimeError("隔离文件身份与预检不一致；保留隔离对象等待人工复核")
            finally:
                os.close(captured_fd)
            os.unlink(quarantine, dir_fd=parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        os.close(root_fd)
    return {
        "deleted": True,
        "tape_path": relative,
        "size": int(before.st_size),
        "physical_erase_performed": False,
        "capacity_reclaimed": False,
    }
