#!/usr/bin/env python3
"""Bounded, descriptor-relative ZIP streaming for managed LTFS directories."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import stat
import time
import unicodedata
import zipfile
from typing import BinaryIO, Callable, Iterator

DEFAULT_MAX_ENTRIES = 50_000
DEFAULT_MAX_DEPTH = 64
DEFAULT_MAX_LOGICAL_BYTES = 4 * 1024**4
DEFAULT_MAX_PATH_BYTES = 8 * 1024 * 1024

MountIdReader = Callable[[int], int]


@dataclass(frozen=True)
class DownloadEntry:
    parts: tuple[str, ...]
    archive_path: str
    kind: str
    device: int
    inode: int
    mode: int
    size: int
    mtime_ns: int
    ctime_ns: int
    nlink: int
    mount_id: int


@dataclass
class DownloadPlan:
    root_fd: int
    relative: str
    archive_root: str
    root_device: int
    root_mount_id: int
    target_identity: tuple[int, int, int]
    entries: tuple[DownloadEntry, ...]
    file_count: int
    directory_count: int
    logical_bytes: int
    snapshot_digest: str

    def close(self) -> None:
        if self.root_fd >= 0:
            os.close(self.root_fd)
            self.root_fd = -1


def validate_download_directory_path(value: str) -> str:
    raw = str(value or "")
    if raw != unicodedata.normalize("NFC", raw):
        raise ValueError("下载目录必须使用 NFC 规范路径")
    if raw != raw.strip() or raw.startswith("/") or "\\" in raw or raw.endswith("/") or "//" in raw:
        raise ValueError("下载目录必须是规范化相对路径")
    if not raw:
        return ""
    parts = raw.split("/")
    if parts[0] != "Archive":
        raise ValueError("只允许下载磁带根目录或 Archive 下的目录")
    for part in parts:
        _validate_entry_name(part)
    if len(raw.encode("utf-8")) > 2048:
        raise ValueError("下载目录路径过长")
    return raw


def _validate_entry_name(name: str) -> str:
    if (
        not name
        or name in {".", ".."}
        or name.startswith(".")
        or name != unicodedata.normalize("NFC", name)
        or name != name.strip()
        or "/" in name
        or "\\" in name
        or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
        or len(name.encode("utf-8")) > 240
    ):
        raise ValueError("目录树包含不可安全下载的名称")
    return name


def _directory_flags() -> int:
    return (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )


def _file_flags() -> int:
    return os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)


def _open_directory_at(parent_fd: int, name: str, root_device: int, root_mount_id: int, mount_id_reader: MountIdReader) -> int:
    before = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if not stat.S_ISDIR(before.st_mode):
        raise ValueError("下载路径包含非目录项")
    fd = os.open(name, _directory_flags(), dir_fd=parent_fd)
    try:
        after = os.fstat(fd)
        mount_id = mount_id_reader(fd)
        if (
            not stat.S_ISDIR(after.st_mode)
            or int(before.st_dev) != int(after.st_dev)
            or int(before.st_ino) != int(after.st_ino)
            or stat.S_IFMT(before.st_mode) != stat.S_IFMT(after.st_mode)
            or int(before.st_mtime_ns) != int(after.st_mtime_ns)
            or int(before.st_ctime_ns) != int(after.st_ctime_ns)
            or int(after.st_dev) != int(root_device)
            or int(mount_id) != int(root_mount_id)
        ):
            raise RuntimeError("下载目录在检查时发生替换或跨越挂载边界")
        return fd
    except Exception:
        os.close(fd)
        raise


def _open_target(root_fd: int, relative: str, root_device: int, root_mount_id: int, mount_id_reader: MountIdReader) -> int:
    current = os.dup(root_fd)
    try:
        for part in relative.split("/") if relative else ():
            child = _open_directory_at(current, part, root_device, root_mount_id, mount_id_reader)
            os.close(current)
            current = child
        return current
    except Exception:
        os.close(current)
        raise


def _safe_archive_root(relative: str, media_serial: str) -> str:
    if relative:
        return relative.rsplit("/", 1)[-1]
    serial = "".join(ch for ch in str(media_serial or "") if ch.isalnum() or ch in {"-", "_"})[:80]
    return f"LTFS-{serial or 'tape'}"


def _zip_time(mtime_ns: int) -> tuple[int, int, int, int, int, int]:
    stamp = max(315532800, min(int(mtime_ns // 1_000_000_000), 4354819199))
    value = time.localtime(stamp)
    return value.tm_year, value.tm_mon, value.tm_mday, value.tm_hour, value.tm_min, value.tm_sec


def _same_file(info: os.stat_result, entry: DownloadEntry, mount_id: int) -> bool:
    return (
        stat.S_ISREG(info.st_mode)
        and int(info.st_dev) == entry.device
        and int(info.st_ino) == entry.inode
        and stat.S_IFMT(info.st_mode) == stat.S_IFMT(entry.mode)
        and int(info.st_size) == entry.size
        and int(info.st_mtime_ns) == entry.mtime_ns
        and int(info.st_ctime_ns) == entry.ctime_ns
        and int(info.st_nlink) == entry.nlink
        and int(mount_id) == entry.mount_id
    )


def _snapshot_digest(entries: list[DownloadEntry]) -> str:
    payload = [
        [entry.parts, entry.kind, entry.device, entry.inode, stat.S_IFMT(entry.mode), entry.size, entry.mtime_ns, entry.ctime_ns, entry.nlink, entry.mount_id]
        for entry in entries
    ]
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _scan_directory(
    directory_fd: int,
    relative_parts: tuple[str, ...],
    archive_root: str,
    root_device: int,
    root_mount_id: int,
    mount_id_reader: MountIdReader,
    entries: list[DownloadEntry],
    totals: dict[str, int],
    *,
    depth: int,
    max_depth: int,
    max_entries: int,
    max_logical_bytes: int,
    max_path_bytes: int,
) -> None:
    if depth > max_depth:
        raise ValueError("下载目录层级超过安全上限")
    children = []
    with os.scandir(directory_fd) as iterator:
        for child in iterator:
            if child.name.startswith("."):
                continue
            name = _validate_entry_name(child.name)
            info = child.stat(follow_symlinks=False)
            if stat.S_ISLNK(info.st_mode):
                raise ValueError("下载目录包含符号链接")
            if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
                raise ValueError("下载目录包含不支持的特殊文件")
            if int(info.st_dev) != int(root_device):
                raise ValueError("下载目录跨越文件系统边界")
            children.append((name, info))
            if len(children) + totals["entries"] > max_entries:
                raise ValueError("下载目录项目数量超过安全上限")
    children.sort(key=lambda item: (not stat.S_ISDIR(item[1].st_mode), item[0].casefold()))
    for name, before in children:
        parts = relative_parts + (name,)
        archive_path = "/".join((archive_root,) + parts)
        totals["path_bytes"] += len(archive_path.encode("utf-8"))
        if totals["path_bytes"] > max_path_bytes:
            raise ValueError("下载目录路径元数据超过安全上限")
        if stat.S_ISDIR(before.st_mode):
            child_fd = _open_directory_at(directory_fd, name, root_device, root_mount_id, mount_id_reader)
            try:
                after = os.fstat(child_fd)
                mount_id = mount_id_reader(child_fd)
                entries.append(DownloadEntry(parts, archive_path + "/", "directory", int(after.st_dev), int(after.st_ino), int(after.st_mode), 0, int(after.st_mtime_ns), int(after.st_ctime_ns), int(after.st_nlink), int(mount_id)))
                totals["entries"] += 1
                totals["directories"] += 1
                if totals["entries"] > max_entries:
                    raise ValueError("下载目录项目数量超过安全上限")
                _scan_directory(child_fd, parts, archive_root, root_device, root_mount_id, mount_id_reader, entries, totals, depth=depth + 1, max_depth=max_depth, max_entries=max_entries, max_logical_bytes=max_logical_bytes, max_path_bytes=max_path_bytes)
            finally:
                os.close(child_fd)
        else:
            fd = os.open(name, _file_flags(), dir_fd=directory_fd)
            try:
                after = os.fstat(fd)
                mount_id = mount_id_reader(fd)
                if (
                    not stat.S_ISREG(after.st_mode)
                    or int(before.st_dev) != int(after.st_dev)
                    or int(before.st_ino) != int(after.st_ino)
                    or stat.S_IFMT(before.st_mode) != stat.S_IFMT(after.st_mode)
                    or int(before.st_size) != int(after.st_size)
                    or int(before.st_mtime_ns) != int(after.st_mtime_ns)
                    or int(before.st_ctime_ns) != int(after.st_ctime_ns)
                    or int(before.st_nlink) != int(after.st_nlink)
                    or int(after.st_dev) != int(root_device)
                    or int(mount_id) != int(root_mount_id)
                ):
                    raise RuntimeError("下载文件在预检时发生替换或跨越挂载边界")
                if int(after.st_nlink) != 1:
                    raise ValueError("下载目录包含多硬链接文件")
                totals["logical_bytes"] += int(after.st_size)
                if totals["logical_bytes"] > max_logical_bytes:
                    raise ValueError("下载目录逻辑大小超过安全上限")
                entries.append(DownloadEntry(parts, archive_path, "file", int(after.st_dev), int(after.st_ino), int(after.st_mode), int(after.st_size), int(after.st_mtime_ns), int(after.st_ctime_ns), int(after.st_nlink), int(mount_id)))
            finally:
                os.close(fd)
            totals["entries"] += 1
            totals["files"] += 1
            if totals["entries"] > max_entries:
                raise ValueError("下载目录项目数量超过安全上限")


@contextmanager
def build_download_plan(
    root: Path,
    raw_path: str,
    media_serial: str,
    *,
    mount_id_reader: MountIdReader,
    max_entries: int = DEFAULT_MAX_ENTRIES,
    max_depth: int = DEFAULT_MAX_DEPTH,
    max_logical_bytes: int = DEFAULT_MAX_LOGICAL_BYTES,
    max_path_bytes: int = DEFAULT_MAX_PATH_BYTES,
) -> Iterator[DownloadPlan]:
    relative = validate_download_directory_path(raw_path)
    root_fd = os.open(os.fspath(root), _directory_flags())
    target_fd = -1
    try:
        root_info = os.fstat(root_fd)
        if not stat.S_ISDIR(root_info.st_mode):
            raise ValueError("LTFS 根路径不是目录")
        root_mount_id = mount_id_reader(root_fd)
        target_fd = _open_target(root_fd, relative, int(root_info.st_dev), int(root_mount_id), mount_id_reader)
        target_info = os.fstat(target_fd)
        target_mount_id = mount_id_reader(target_fd)
        if int(target_info.st_dev) != int(root_info.st_dev) or int(target_mount_id) != int(root_mount_id):
            raise ValueError("下载目标跨越挂载边界")
        archive_root = _safe_archive_root(relative, media_serial)
        entries: list[DownloadEntry] = []
        totals = {"entries": 0, "files": 0, "directories": 1, "logical_bytes": 0, "path_bytes": len(archive_root.encode("utf-8"))}
        entries.append(DownloadEntry((), archive_root + "/", "directory", int(target_info.st_dev), int(target_info.st_ino), int(target_info.st_mode), 0, int(target_info.st_mtime_ns), int(target_info.st_ctime_ns), int(target_info.st_nlink), int(target_mount_id)))
        totals["entries"] = 1
        _scan_directory(target_fd, (), archive_root, int(root_info.st_dev), int(root_mount_id), mount_id_reader, entries, totals, depth=1, max_depth=max_depth, max_entries=max_entries, max_logical_bytes=max_logical_bytes, max_path_bytes=max_path_bytes)
        plan = DownloadPlan(root_fd, relative, archive_root, int(root_info.st_dev), int(root_mount_id), (int(target_info.st_dev), int(target_info.st_ino), int(target_mount_id)), tuple(entries), totals["files"], totals["directories"], totals["logical_bytes"], _snapshot_digest(entries))
        root_fd = -1
        try:
            yield plan
        finally:
            plan.close()
    finally:
        if target_fd >= 0:
            os.close(target_fd)
        if root_fd >= 0:
            os.close(root_fd)


def _same_directory(info: os.stat_result, entry: DownloadEntry, mount_id: int) -> bool:
    return (
        stat.S_ISDIR(info.st_mode)
        and int(info.st_dev) == entry.device
        and int(info.st_ino) == entry.inode
        and stat.S_IFMT(info.st_mode) == stat.S_IFMT(entry.mode)
        and int(info.st_mtime_ns) == entry.mtime_ns
        and int(info.st_ctime_ns) == entry.ctime_ns
        and int(info.st_nlink) == entry.nlink
        and int(mount_id) == entry.mount_id
    )


def _open_planned_directory(
    plan: DownloadPlan,
    relative_parts: tuple[str, ...],
    mount_id_reader: MountIdReader,
    expected_directories: dict[tuple[str, ...], DownloadEntry],
) -> int:
    current = os.dup(plan.root_fd)
    try:
        target_parts = tuple(plan.relative.split("/")) if plan.relative else ()
        for index, part in enumerate(target_parts):
            child = _open_directory_at(current, part, plan.root_device, plan.root_mount_id, mount_id_reader)
            os.close(current)
            current = child
            if index == len(target_parts) - 1:
                target_info = os.fstat(current)
                if (int(target_info.st_dev), int(target_info.st_ino), int(mount_id_reader(current))) != plan.target_identity:
                    raise RuntimeError("下载目标目录在预检后发生变化")
        root_entry = expected_directories[()]
        if not _same_directory(os.fstat(current), root_entry, mount_id_reader(current)):
            raise RuntimeError("下载目标目录在预检后发生变化")
        traversed: tuple[str, ...] = ()
        for part in relative_parts:
            child = _open_directory_at(current, part, plan.root_device, plan.root_mount_id, mount_id_reader)
            os.close(current)
            current = child
            traversed += (part,)
            expected = expected_directories[traversed]
            if not _same_directory(os.fstat(current), expected, mount_id_reader(current)):
                raise RuntimeError("下载子目录在预检后发生变化")
        return current
    except Exception:
        os.close(current)
        raise


def _open_planned_file(
    plan: DownloadPlan,
    entry: DownloadEntry,
    mount_id_reader: MountIdReader,
    expected_directories: dict[tuple[str, ...], DownloadEntry],
) -> int:
    current = _open_planned_directory(plan, entry.parts[:-1], mount_id_reader, expected_directories)
    try:
        fd = os.open(entry.parts[-1], _file_flags(), dir_fd=current)
        info = os.fstat(fd)
        mount_id = mount_id_reader(fd)
        if not _same_file(info, entry, mount_id):
            os.close(fd)
            raise RuntimeError("下载文件在预检后发生变化")
        return fd
    finally:
        os.close(current)


def stream_zip(plan: DownloadPlan, destination: BinaryIO, *, mount_id_reader: MountIdReader, chunk_size: int = 4 * 1024 * 1024) -> None:
    expected_directories = {entry.parts: entry for entry in plan.entries if entry.kind == "directory"}
    with zipfile.ZipFile(destination, mode="w", compression=zipfile.ZIP_STORED, allowZip64=True, strict_timestamps=False) as archive:
        for entry in plan.entries:
            info = zipfile.ZipInfo(entry.archive_path, date_time=_zip_time(entry.mtime_ns))
            info.compress_type = zipfile.ZIP_STORED
            info.create_system = 3
            info.external_attr = ((stat.S_IFDIR | 0o750) if entry.kind == "directory" else (stat.S_IFREG | 0o640)) << 16
            if entry.kind == "directory":
                fd = _open_planned_directory(plan, entry.parts, mount_id_reader, expected_directories)
                os.close(fd)
                archive.writestr(info, b"")
                continue
            fd = _open_planned_file(plan, entry, mount_id_reader, expected_directories)
            try:
                with os.fdopen(fd, "rb", closefd=True) as source, archive.open(info, mode="w", force_zip64=True) as output:
                    fd = -1
                    while True:
                        chunk = source.read(chunk_size)
                        if not chunk:
                            break
                        output.write(chunk)
                    after = os.fstat(source.fileno())
                    mount_id = mount_id_reader(source.fileno())
                    if not _same_file(after, entry, mount_id):
                        raise RuntimeError("下载文件在传输期间发生变化")
            finally:
                if fd >= 0:
                    os.close(fd)
