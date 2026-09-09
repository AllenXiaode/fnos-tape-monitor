#!/usr/bin/env python3
"""Read-only mount context probe executed inside the proof namespace."""

from __future__ import annotations

import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys

import staging_cleanup


_MOUNTINFO_ESCAPE_RE = re.compile(r"\\([0-7]{3})")


def _decode_mountinfo_path(value: str) -> str:
    return _MOUNTINFO_ESCAPE_RE.sub(lambda match: chr(int(match.group(1), 8)), value)


def _require_no_descendant_mounts(root: Path, root_mount_id: int, payload: str | None = None) -> None:
    text = payload
    if text is None:
        text = Path("/proc/self/mountinfo").read_text(encoding="utf-8")
    root_path = os.path.abspath(os.fspath(root))
    for raw_line in text.split("\n"):
        if not raw_line:
            continue
        fields = raw_line.split(" ")
        if len(fields) < 10 or not fields[0].isdigit():
            raise RuntimeError("mountinfo is malformed")
        mount_id = int(fields[0])
        mount_point = os.path.normpath(_decode_mountinfo_path(fields[4]))
        try:
            under_root = os.path.commonpath((root_path, mount_point)) == root_path
        except ValueError:
            under_root = False
        if under_root and mount_point != root_path and mount_id != root_mount_id:
            raise RuntimeError("proof namespace tape tree contains a descendant mount")


def _require_dropped_privileges() -> None:
    required = {"CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb", "NoNewPrivs"}
    fields: dict[str, str] = {}
    with open("/proc/self/status", "r", encoding="utf-8") as stream:
        for line in stream:
            key, separator, value = line.partition(":")
            if separator and key in required:
                parts = value.strip().split()
                fields[key] = parts[0] if parts else ""
    for key in ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"):
        if not re.fullmatch(r"0+", fields.get(key, "")):
            raise RuntimeError("namespace probe capabilities are not empty")
    if fields.get("NoNewPrivs") != "1":
        raise RuntimeError("namespace probe lacks no-new-privileges")


def _components(value: str) -> tuple[str, ...]:
    if not isinstance(value, str) or not value or "\\" in value or "\x00" in value:
        raise ValueError("invalid tape path")
    path = PurePosixPath(value)
    if path.is_absolute() or str(path) != value or any(part in {"", ".", ".."} for part in path.parts):
        raise ValueError("invalid tape path")
    return path.parts


def _open_target(root_fd: int, relative: str) -> int:
    directory_fd = os.dup(root_fd)
    try:
        parts = _components(relative)
        directory_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        for component in parts[:-1]:
            child = os.open(component, directory_flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = child
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        return os.open(parts[-1], flags, dir_fd=directory_fd)
    finally:
        os.close(directory_fd)


def probe(root: Path, relative: str) -> dict:
    _require_dropped_privileges()
    if not root.is_absolute():
        raise ValueError("mount root must be absolute")
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    root_fd = os.open(root, flags)
    try:
        root_info = os.fstat(root_fd)
        if not stat.S_ISDIR(root_info.st_mode):
            raise RuntimeError("mount root is not a directory")
        readonly_flag = getattr(os, "ST_RDONLY", 1)
        if not os.fstatvfs(root_fd).f_flag & readonly_flag:
            raise RuntimeError("proof namespace tape mount is not read-only")
        root_mount_id = staging_cleanup.linux_mount_id(root_fd)
        _require_no_descendant_mounts(root, root_mount_id)
        target_fd = _open_target(root_fd, relative)
        try:
            target_info = os.fstat(target_fd)
            target_identity = staging_cleanup.StrictIdentity.from_stat(target_info)
            if not target_identity.regular_single_link():
                raise RuntimeError("tape target is not a single-link regular file")
            namespace_dev, namespace_ino = staging_cleanup.linux_mount_namespace_identity()
            return {
                "namespace_dev": namespace_dev,
                "namespace_ino": namespace_ino,
                "root_mount_id": root_mount_id,
                "target_mount_id": staging_cleanup.linux_mount_id(target_fd),
                "mount_root_identity": staging_cleanup.StrictIdentity.from_stat(root_info).as_dict(),
                "target_identity": target_identity.as_dict(),
                "mount_read_only": True,
                "privileges_dropped": True,
            }
        finally:
            os.close(target_fd)
    finally:
        os.close(root_fd)


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: tape_namespace_probe.py MOUNT_ROOT TAPE_PATH", file=sys.stderr)
        return 2
    try:
        result = probe(Path(sys.argv[1]), sys.argv[2])
    except Exception:
        print("proof namespace context validation failed", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
