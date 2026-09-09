#!/usr/bin/env python3
"""FD-safe creation and validation of the managed LTFS Archive root."""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import stat
from typing import Iterator


ARCHIVE_ROOT_NAME = "Archive"


def _linux_mount_id(fd: int) -> int:
    text = Path(f"/proc/self/fdinfo/{int(fd)}").read_text(encoding="utf-8")
    for line in text.splitlines():
        if line.startswith("mnt_id:"):
            value = int(line.split(":", 1)[1].strip())
            if value >= 0:
                return value
            break
    raise RuntimeError("无法读取当前挂载会话 mnt_id")


def _directory_flags() -> int:
    return (
        os.O_RDONLY
        | os.O_DIRECTORY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )


@contextmanager
def _opened_archive_root(
    mount_root: Path,
    *,
    create: bool,
) -> Iterator[tuple[bool, os.stat_result, os.stat_result, int]]:
    root = Path(mount_root)
    if not root.is_absolute():
        raise ValueError("LTFS 挂载根必须是绝对路径")
    if not os.path.ismount(root):
        raise RuntimeError("LTFS 挂载根不是独立挂载点")
    flags = _directory_flags()
    root_fd = os.open(root, flags)
    archive_fd = -1
    try:
        root_info = os.fstat(root_fd)
        if not stat.S_ISDIR(root_info.st_mode):
            raise RuntimeError("LTFS 挂载根不是目录")
        root_mount_id = _linux_mount_id(root_fd)
        created = False
        if create:
            readonly_flag = getattr(os, "ST_RDONLY", 1)
            if os.fstatvfs(root_fd).f_flag & readonly_flag:
                raise RuntimeError("Archive 根目录 helper 未获得 LTFS 写权限")
            try:
                os.mkdir(ARCHIVE_ROOT_NAME, mode=0o755, dir_fd=root_fd)
                created = True
            except FileExistsError:
                pass
        archive_fd = os.open(ARCHIVE_ROOT_NAME, flags, dir_fd=root_fd)
        archive_info = os.fstat(archive_fd)
        if (
            not stat.S_ISDIR(archive_info.st_mode)
            or int(archive_info.st_dev) != int(root_info.st_dev)
            or _linux_mount_id(archive_fd) != root_mount_id
        ):
            raise RuntimeError("LTFS Archive 根目录越过当前挂载边界")
        yield created, root_info, archive_info, root_mount_id
    finally:
        if archive_fd >= 0:
            os.close(archive_fd)
        os.close(root_fd)


def ensure_archive_root(mount_root: Path) -> dict:
    """Create Archive if absent, then bind it to the current LTFS mount."""
    with _opened_archive_root(mount_root, create=True) as (
        created,
        root_info,
        archive_info,
        mount_id,
    ):
        return {
            "created": created,
            "mount_id": mount_id,
            "mount_dev": int(root_info.st_dev),
            "mount_ino": int(root_info.st_ino),
            "archive_ino": int(archive_info.st_ino),
        }


def validate_archive_root(mount_root: Path) -> dict:
    """Read-only validation used by the Web process and archive worker."""
    with _opened_archive_root(mount_root, create=False) as (
        _created,
        root_info,
        archive_info,
        mount_id,
    ):
        return {
            "created": False,
            "mount_id": mount_id,
            "mount_dev": int(root_info.st_dev),
            "mount_ino": int(root_info.st_ino),
            "archive_ino": int(archive_info.st_ino),
        }
