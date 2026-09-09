#!/usr/bin/env python3
"""从受控飞牛路径后台导入整个文件夹到暂存区，并逐文件计算 SHA-256。"""
from __future__ import annotations

import datetime as dt
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import sys
import time
import traceback
import unicodedata
import uuid
import zipfile

import tape_catalog
from staging_paths import (
    ensure_safe_parent,
    iter_staging_files,
    open_regular_file_no_follow,
    open_staging_sidecar_no_follow,
    safe_staging_path,
    stat_identity,
    staging_payload_path,
    staging_sidecar_path,
    validate_import_directory,
)

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
STAGING_DIR = Path(os.environ.get("TAPE_MONITOR_STAGING_DIR", str(APP_DIR / "staging")))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
STATE_FILE = Path(os.environ.get("TAPE_MONITOR_IMPORT_STATE", str(JOBS_DIR / "staging-import.json")))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
STAGING_OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_STAGING_OPERATION_LOCK", "/run/fnos-tape-staging.lock"))
CHUNK = 4 * 1024 * 1024
PROGRESS_PUBLISH_INTERVAL = 1.0
MIN_IMPORT_METADATA_RESERVE = 64 * 1024
STAGING_LOCK_WAIT_SECONDS = 300
ZIP_COMPRESSION_ENGINE = "python-zipfile"
ZIP_COMPRESSION_PROFILES = {
    "store": {
        "zip_method": zipfile.ZIP_STORED,
        "compression_format": "zip-store",
        "deflate_level": None,
    },
    "fast": {
        "zip_method": zipfile.ZIP_DEFLATED,
        "compression_format": "zip-deflate",
        "deflate_level": 1,
    },
    "standard": {
        "zip_method": zipfile.ZIP_DEFLATED,
        "compression_format": "zip-deflate",
        "deflate_level": 6,
    },
}
ZIP_LOCAL_FILE_HEADER_BYTES = 30
ZIP_CENTRAL_DIRECTORY_HEADER_BYTES = 46
ZIP64_LOCAL_EXTRA_BYTES = 20
# The current Python writer never uses a multi-disk start value, but reserve
# the full ZIP64 central extra (sizes, offset, and disk number) so the bound
# remains conservative if that detail changes.
ZIP64_CENTRAL_EXTRA_MAX_BYTES = 32
ZIP64_DATA_DESCRIPTOR_BYTES = 24
ZIP64_END_OF_CENTRAL_DIRECTORY_BYTES = 56
ZIP64_END_OF_CENTRAL_DIRECTORY_LOCATOR_BYTES = 20
ZIP_END_OF_CENTRAL_DIRECTORY_BYTES = 22
ZIP64_ARCHIVE_END_MAX_BYTES = (
    ZIP64_END_OF_CENTRAL_DIRECTORY_BYTES
    + ZIP64_END_OF_CENTRAL_DIRECTORY_LOCATOR_BYTES
    + ZIP_END_OF_CENTRAL_DIRECTORY_BYTES
)


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def atomic_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    with temp.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fchmod(stream.fileno(), 0o640)
        os.fsync(stream.fileno())
    os.replace(temp, path)
    directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0))
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def source_file_identity(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def source_directory_identity(info: os.stat_result) -> tuple[int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns)


def artifact_identity(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def register_normalized_path(normalized_types: dict[str, str], relative: str, item_type: str) -> str:
    normalized = safe_staging_path(relative)
    previous = normalized_types.get(normalized)
    if previous is not None:
        raise RuntimeError(f"源目录包含规范化后冲突的{previous}与{item_type}路径")
    normalized_types[normalized] = item_type
    return normalized


def normalize_zip_filename(raw_name: object, default_name: str) -> str:
    """Return one safe ZIP basename; paths are never accepted from a job spec."""
    if raw_name is not None and not isinstance(raw_name, str):
        raise ValueError("压缩后文件名必须是字符串")
    value = unicodedata.normalize("NFC", str(raw_name or "")).strip()
    if not value:
        value = unicodedata.normalize("NFC", str(default_name or "")).strip()
    if (
        not value
        or "/" in value
        or "\\" in value
        or value.startswith(".")
        or value.endswith((" ", "."))
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError("压缩后文件名无效")
    if value.casefold().endswith(".zip"):
        value = value[:-4] + ".zip"
    else:
        value += ".zip"
    normalized = safe_staging_path(value)
    if "/" in normalized:
        raise ValueError("压缩后文件名不能包含路径")
    return normalized


def validate_zip_compression_level(raw_level: object) -> str:
    """Accept only the canonical compression profile names stored in job specs."""
    if not isinstance(raw_level, str) or raw_level not in ZIP_COMPRESSION_PROFILES:
        raise ValueError("invalid ZIP compression level")
    return raw_level


def stored_zip64_upper_bound(files: list[dict]) -> int:
    """Return a conservative byte bound for this worker's Stored ZIP64 output.

    The active writer is seekable and normally rewrites local headers instead
    of emitting data descriptors.  Reserving one ZIP64 descriptor per member,
    the maximum central ZIP64 extra, and both ZIP64/classic archive trailers
    makes this suitable for rejecting impossible jobs before payload I/O.
    """
    total = ZIP64_ARCHIVE_END_MAX_BYTES
    for item in files:
        relative = item.get("staging_relative")
        size = item.get("size")
        if type(relative) is not str or safe_staging_path(relative) != relative:
            raise ValueError("invalid Stored ZIP member path")
        if type(size) is not int or size < 0:
            raise ValueError("invalid Stored ZIP member size")
        encoded_name_bytes = len(relative.encode("utf-8"))
        if encoded_name_bytes > 0xFFFF:
            raise ValueError("Stored ZIP member path is too long")
        total += (
            ZIP_LOCAL_FILE_HEADER_BYTES
            + encoded_name_bytes
            + ZIP64_LOCAL_EXTRA_BYTES
            + size
            + ZIP64_DATA_DESCRIPTOR_BYTES
            + ZIP_CENTRAL_DIRECTORY_HEADER_BYTES
            + encoded_name_bytes
            + ZIP64_CENTRAL_EXTRA_MAX_BYTES
        )
    return total


def scan_source_tree(source: Path, destination_root: str, max_file_bytes: int) -> tuple[list[dict], int, int, list[tuple[Path, tuple[int, int, int, int]]]]:
    files: list[dict] = []
    total_bytes = 0
    skipped_hidden = 0
    directories: list[tuple[Path, tuple[int, int, int, int]]] = []
    normalized_types: dict[str, str] = {}
    source_device = source.lstat().st_dev


    def fail(error: OSError) -> None:
        raise RuntimeError(f"读取飞牛源目录失败：{error}") from error

    for directory, dirnames, filenames in os.walk(source, followlinks=False, onerror=fail):
        current = Path(directory)
        current_info = current.lstat()
        if stat.S_ISLNK(current_info.st_mode) or not stat.S_ISDIR(current_info.st_mode):
            raise RuntimeError(f"源目录在扫描期间不再是普通目录：{current}")
        if current_info.st_dev != source_device:
            raise RuntimeError(f"源目录包含其他挂载点，默认不跨文件系统导入：{current}")
        current_relative = current.relative_to(source).as_posix()
        normalized_directory = destination_root if current_relative == "." else f"{destination_root}/{current_relative}"
        register_normalized_path(normalized_types, normalized_directory, "目录")
        directories.append((current, source_directory_identity(current_info)))
        kept_dirs: list[str] = []
        for name in dirnames:
            child = current / name
            info = child.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise RuntimeError(f"源目录包含符号链接目录，已拒绝导入：{child}")
            if name.startswith("."):
                skipped_hidden += 1
                continue
            if not stat.S_ISDIR(info.st_mode):
                raise RuntimeError(f"源目录中包含非目录项：{child}")
            safe_staging_path(name)
            kept_dirs.append(name)
        dirnames[:] = kept_dirs

        for name in filenames:
            path = current / name
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise RuntimeError(f"源目录包含符号链接文件，已拒绝导入：{path}")
            if name.startswith("."):
                skipped_hidden += 1
                continue
            if not stat.S_ISREG(info.st_mode):
                raise RuntimeError(f"源目录中包含非普通文件，已拒绝导入：{path}")
            if info.st_dev != source_device:
                raise RuntimeError(f"源文件位于其他文件系统，已拒绝导入：{path}")
            if info.st_size > max_file_bytes:
                raise RuntimeError(f"文件超过单文件暂存上限：{path}")
            source_relative = path.relative_to(source).as_posix()
            staging_relative = register_normalized_path(normalized_types, f"{destination_root}/{source_relative}", "文件")
            files.append({
                "source": path,
                "source_relative": source_relative,
                "staging_relative": staging_relative,
                "identity": source_file_identity(info),
                "size": info.st_size,
            })
            total_bytes += info.st_size
    if not files:
        raise RuntimeError("指定文件夹中没有可导入的普通文件")
    files.sort(key=lambda item: item["staging_relative"])
    return files, total_bytes, skipped_hidden, directories


def ensure_no_target_conflicts(files: list[dict]) -> None:
    root = STAGING_DIR
    for item in files:
        relative = item["staging_relative"]
        target = staging_payload_path(root, relative)
        sidecar = staging_sidecar_path(root, relative)
        if target.exists() or target.is_symlink() or sidecar.exists() or sidecar.is_symlink():
            raise FileExistsError(f"暂存区已存在同路径目标，拒绝覆盖：{relative}")
        current = root
        parts = Path(relative).parts
        for component in parts[:-1]:
            current = current / component
            try:
                info = current.lstat()
            except FileNotFoundError:
                break
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                raise RuntimeError(f"暂存目标父路径不安全：{relative}")


def ensure_source_files_unchanged(files: list[dict], operation_label: str) -> None:
    for item in files:
        source = item["source"]
        current = source.lstat()
        if stat.S_ISLNK(current.st_mode) or not stat.S_ISREG(current.st_mode) or source_file_identity(current) != item["identity"]:
            raise RuntimeError(f"{operation_label}期间源文件发生变化，任务未标记为完整：{source}")


def copy_and_hash(item: dict, job_id: str, report, source_root: Path, work_root: Path) -> dict:
    source = item["source"]
    relative = item["staging_relative"]
    before = source.lstat()
    identity = source_file_identity(before)
    if identity != item["identity"] or stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
        raise RuntimeError(f"源文件在导入前发生变化：{source}")

    target = ensure_safe_parent(work_root, item["source_relative"])
    sidecar = staging_sidecar_path(work_root, item["source_relative"])
    temp = target.parent / f".import-{job_id}-{uuid.uuid4().hex}.part"
    digest = hashlib.sha256()
    copied = 0
    try:
        with temp.open("x+b", buffering=0) as dst:
            with open_regular_file_no_follow(source_root, item["source_relative"]) as opened:
                src, opened_info = opened
                if source_file_identity(opened_info) != identity:
                    raise RuntimeError(f"源文件在安全打开前发生变化：{source}")
                while True:
                    chunk = src.read(CHUNK)
                    if not chunk:
                        break
                    dst.write(chunk)
                    digest.update(chunk)
                    copied += len(chunk)
                    report(copied)
                final_open_info = os.fstat(src.fileno())
            after = source.lstat()
            if source_file_identity(after) != identity or source_file_identity(final_open_info) != identity or copied != before.st_size:
                raise RuntimeError(f"复制期间源文件发生变化：{source}")
            dst.flush()
            os.fchmod(dst.fileno(), 0o640)
            os.fsync(dst.fileno())
            temp_info = os.fstat(dst.fileno())
            os.replace(temp, target)
            target_info = target.lstat()
            if not stat.S_ISREG(target_info.st_mode) or stat_identity(target_info) != stat_identity(temp_info):
                raise RuntimeError("导入文件发布后的身份校验失败")
        metadata = {
            "name": target.name,
            "staging_relative_path": relative,
            "size": copied,
            "sha256": digest.hexdigest(),
            "uploaded_at": now(),
            "state": "staged",
            "state_label": "已从飞牛路径导入，等待写入磁带",
            "source": str(source),
            "source_relative_path": item["source_relative"],
            "source_stat_mtime_ns": after.st_mtime_ns,
            "stat_dev": target_info.st_dev,
            "stat_ino": target_info.st_ino,
            "stat_mtime_ns": target_info.st_mtime_ns,
            "import_method": "fnos-path",
            "import_job_id": job_id,
            "registered_at": now(),
        }
        atomic_json(sidecar, metadata)
        return metadata
    finally:
        temp.unlink(missing_ok=True)


def _zip_date_time(mtime_ns: int) -> tuple[int, int, int, int, int, int]:
    value = dt.datetime.fromtimestamp(mtime_ns / 1_000_000_000)
    if value.year < 1980:
        return (1980, 1, 1, 0, 0, 0)
    if value.year > 2107:
        return (2107, 12, 31, 23, 59, 58)
    return (value.year, value.month, value.day, value.hour, value.minute, value.second)


class SizeLimitedWriter:
    def __init__(self, raw, limit: int):
        self.raw = raw
        self.limit = limit
        self.high_water = 0

    def write(self, data):
        end = self.raw.tell() + len(data)
        if max(self.high_water, end) > self.limit:
            raise RuntimeError("压缩包超过暂存区单文件或可用容量上限")
        written = self.raw.write(data)
        self.high_water = max(self.high_water, self.raw.tell())
        return written

    def __getattr__(self, name):
        return getattr(self.raw, name)


def validate_zip_member_paths(files: list[dict]) -> None:
    folded: dict[str, tuple[str, str]] = {}
    for item in files:
        relative = item["staging_relative"]
        parts = Path(relative).parts
        if any(component.endswith((" ", ".")) for component in parts):
            raise RuntimeError("源目录包含以空格或点结尾、无法安全跨平台解压的路径")
        for index in range(1, len(parts) + 1):
            candidate = "/".join(parts[:index])
            item_type = "文件" if index == len(parts) else "目录"
            key = candidate.casefold()
            previous = folded.get(key)
            if previous is not None and previous != (candidate, item_type):
                raise RuntimeError("源目录包含仅大小写或类型不同、解压时可能冲突的路径")
            folded[key] = (candidate, item_type)


def compress_and_hash(
    files: list[dict],
    job_id: str,
    source_root: Path,
    destination_relative: str,
    batch_dir: Path,
    max_archive_bytes: int,
    compression_level: str,
    report_compress,
    report_hash,
    file_completed,
) -> tuple[dict, Path, Path, int, tuple[int, int, int, int, int]]:
    compression_level = validate_zip_compression_level(compression_level)
    compression_profile = ZIP_COMPRESSION_PROFILES[compression_level]
    zip_method = int(compression_profile["zip_method"])
    deflate_level = compression_profile["deflate_level"]
    target = ensure_safe_parent(batch_dir, destination_relative)
    sidecar = staging_sidecar_path(batch_dir, destination_relative)
    temp = target.parent / f".import-{job_id}-{uuid.uuid4().hex}.zip.part"
    cumulative = 0
    held_archive_fd = -1
    try:
        with temp.open("x+b", buffering=0) as raw:
            limited = SizeLimitedWriter(raw, max_archive_bytes)
            zip_options = {
                "mode": "w",
                "compression": zip_method,
                "allowZip64": True,
                "strict_timestamps": False,
            }
            if deflate_level is not None:
                zip_options["compresslevel"] = deflate_level
            with zipfile.ZipFile(limited, **zip_options) as archive:
                for index, item in enumerate(files, 1):
                    source = item["source"]
                    before = source.lstat()
                    identity = source_file_identity(before)
                    if identity != item["identity"] or stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
                        raise RuntimeError(f"源文件在压缩前发生变化：{source}")
                    archive_name = item["staging_relative"]
                    entry = zipfile.ZipInfo(archive_name, _zip_date_time(before.st_mtime_ns))
                    entry.compress_type = zip_method
                    # ZipFile.open() does not copy the archive-wide level onto a
                    # caller-supplied ZipInfo on Python 3.9/3.11.
                    entry._compresslevel = deflate_level
                    entry.external_attr = (stat.S_IFREG | 0o640) << 16
                    entry.file_size = before.st_size
                    copied = 0
                    with open_regular_file_no_follow(source_root, item["source_relative"]) as opened:
                        src, opened_info = opened
                        if source_file_identity(opened_info) != identity:
                            raise RuntimeError(f"源文件在安全打开前发生变化：{source}")
                        with archive.open(entry, mode="w", force_zip64=True) as dst:
                            while True:
                                chunk = src.read(CHUNK)
                                if not chunk:
                                    break
                                dst.write(chunk)
                                copied += len(chunk)
                                report_compress(index, item, cumulative + copied, copied)
                        final_open_info = os.fstat(src.fileno())
                    after = source.lstat()
                    if source_file_identity(after) != identity or source_file_identity(final_open_info) != identity or copied != before.st_size:
                        raise RuntimeError(f"压缩期间源文件发生变化：{source}")
                    cumulative += copied
                    file_completed(item)
            raw.flush()
            os.fsync(raw.fileno())
            archive_info = os.fstat(raw.fileno())
            archive_size = archive_info.st_size
            if not stat.S_ISREG(archive_info.st_mode) or archive_size <= 0 or archive_size > max_archive_bytes:
                raise RuntimeError("压缩包大小无效或超过暂存区单文件上限")
            digest = hashlib.sha256()
            hashed = 0
            raw.seek(0)
            while True:
                chunk = raw.read(CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
                hashed += len(chunk)
                report_hash(hashed, archive_size)
            if hashed != archive_size or stat_identity(os.fstat(raw.fileno())) != stat_identity(archive_info):
                raise RuntimeError("计算压缩包 SHA-256 时文件身份或读取长度不一致")
            os.fchmod(raw.fileno(), 0o640)
            os.fsync(raw.fileno())
            committed_info = os.fstat(raw.fileno())
            os.replace(temp, target)
            target_info = target.lstat()
            if not stat.S_ISREG(target_info.st_mode) or stat_identity(target_info) != stat_identity(committed_info):
                raise RuntimeError("ZIP 临时文件提交时身份校验失败")
            committed_identity = artifact_identity(target_info)
            held_archive_fd = os.dup(raw.fileno())
        metadata = {
            "name": target.name,
            "staging_relative_path": destination_relative,
            "size": archive_size,
            "sha256": digest.hexdigest(),
            "uploaded_at": now(),
            "state": "staged",
            "state_label": "已从飞牛路径压缩为 ZIP，等待写入磁带",
            "source": str(source_root),
            "source_relative_path": ".",
            "stat_dev": target_info.st_dev,
            "stat_ino": target_info.st_ino,
            "stat_mtime_ns": target_info.st_mtime_ns,
            "stat_ctime_ns": target_info.st_ctime_ns,
            "import_method": "fnos-path-zip",
            "archive_format": "zip",
            "compression_level": compression_level,
            "compression_format": compression_profile["compression_format"],
            "compression_engine": ZIP_COMPRESSION_ENGINE,
            "compression_deflate_level": deflate_level,
            "archive_entry_count": len(files),
            "import_job_id": job_id,
            "registered_at": now(),
        }
        atomic_json(sidecar, metadata)
        return metadata, target, sidecar, held_archive_fd, committed_identity
    except BaseException:
        if held_archive_fd >= 0:
            os.close(held_archive_fd)
        raise
    finally:
        temp.unlink(missing_ok=True)


class PublicationIdentityError(RuntimeError):
    pass


def _assert_regular_entry_identity(parent_fd: int, name: str, held_fd: int, expected_identity: tuple[int, int, int, int, int]) -> None:
    path_info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    held_info = os.fstat(held_fd)
    if (
        not stat.S_ISREG(path_info.st_mode)
        or not stat.S_ISREG(held_info.st_mode)
        or artifact_identity(path_info) != expected_identity
        or artifact_identity(held_info) != expected_identity
    ):
        raise PublicationIdentityError("ZIP 提交对象身份校验失败")


def validate_hidden_zip_tree(
    batch_fd: int,
    work_fd: int,
    root_name: str,
    archive_name: str,
    archive_fd: int,
    archive_identity: tuple[int, int, int, int, int],
    sidecar_name: str,
    sidecar_fd: int,
    sidecar_identity: tuple[int, int, int, int, int],
) -> None:
    root_path_info = os.stat(root_name, dir_fd=batch_fd, follow_symlinks=False)
    root_held_info = os.fstat(work_fd)
    if (
        not stat.S_ISDIR(root_path_info.st_mode)
        or not stat.S_ISDIR(root_held_info.st_mode)
        or (root_path_info.st_dev, root_path_info.st_ino) != (root_held_info.st_dev, root_held_info.st_ino)
    ):
        raise PublicationIdentityError("ZIP 隐藏目录身份校验失败")
    _assert_regular_entry_identity(work_fd, archive_name, archive_fd, archive_identity)
    _assert_regular_entry_identity(work_fd, sidecar_name, sidecar_fd, sidecar_identity)


def publish_hidden_zip_tree(
    batch_fd: int,
    staging_fd: int,
    work_fd: int,
    root_name: str,
    archive_name: str,
    archive_fd: int,
    archive_identity: tuple[int, int, int, int, int],
    sidecar_name: str,
    sidecar_fd: int,
    sidecar_identity: tuple[int, int, int, int, int],
    job_id: str,
) -> None:
    validate_hidden_zip_tree(
        batch_fd, work_fd, root_name, archive_name, archive_fd, archive_identity,
        sidecar_name, sidecar_fd, sidecar_identity,
    )
    try:
        os.stat(root_name, dir_fd=staging_fd, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        raise FileExistsError(f"暂存区已存在同名目标，拒绝覆盖：{root_name}")
    os.rename(root_name, root_name, src_dir_fd=batch_fd, dst_dir_fd=staging_fd)
    final_fd = -1
    try:
        final_fd = os.open(
            root_name,
            os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0),
            dir_fd=staging_fd,
        )
        final_info = os.fstat(final_fd)
        work_info = os.fstat(work_fd)
        if (final_info.st_dev, final_info.st_ino) != (work_info.st_dev, work_info.st_ino):
            raise PublicationIdentityError("ZIP 最终目录身份校验失败")
        _assert_regular_entry_identity(final_fd, archive_name, archive_fd, archive_identity)
        _assert_regular_entry_identity(final_fd, sidecar_name, sidecar_fd, sidecar_identity)
        os.fsync(final_fd)
    except BaseException as exc:
        quarantine = f".import-rejected-{job_id}-{uuid.uuid4().hex}"
        try:
            os.rename(root_name, quarantine, src_dir_fd=staging_fd, dst_dir_fd=staging_fd)
            os.fsync(staging_fd)
        except BaseException as quarantine_error:
            raise PublicationIdentityError("ZIP 发布对象不安全且无法移入隐藏隔离区，请人工检查") from quarantine_error
        raise PublicationIdentityError(f"ZIP 发布对象身份不一致，已移入隐藏隔离区：{quarantine}") from exc
    finally:
        if final_fd >= 0:
            os.close(final_fd)
    os.fsync(staging_fd)


def read_sidecar_no_follow(path: Path) -> dict:
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise RuntimeError("sidecar 不是普通文件")
        with os.fdopen(descriptor, "r", encoding="utf-8") as stream:
            descriptor = -1
            metadata = json.load(stream)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
    if not isinstance(metadata, dict):
        raise RuntimeError("sidecar 内容结构无效")
    return metadata


def validate_payload_metadata_binding(payload: Path, metadata: dict) -> None:
    descriptor = os.open(payload, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode) or before.st_size != int(metadata.get("size", -1)):
            raise RuntimeError("sidecar 与相邻 payload 大小或类型不一致")
        expected_stat = (
            int(metadata.get("stat_dev", -1)),
            int(metadata.get("stat_ino", -1)),
            int(metadata.get("size", -1)),
            int(metadata.get("stat_mtime_ns", -1)),
        )
        observed_stat = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
        if expected_stat != observed_stat:
            raise RuntimeError("sidecar 与相邻 payload 身份不一致")
        expected_ctime = metadata.get("stat_ctime_ns")
        if expected_ctime is not None and int(expected_ctime) != before.st_ctime_ns:
            raise RuntimeError("sidecar 与相邻 payload ctime 不一致")
        digest = hashlib.sha256()
        while True:
            chunk = os.read(descriptor, CHUNK)
            if not chunk:
                break
            digest.update(chunk)
        after = os.fstat(descriptor)
        if artifact_identity(after) != artifact_identity(before):
            raise RuntimeError("校验 stale payload 时文件发生变化")
        if digest.hexdigest() != str(metadata.get("sha256") or ""):
            raise RuntimeError("sidecar 与相邻 payload SHA-256 不一致")
    finally:
        os.close(descriptor)


def preserve_live_catalog_or_mark_stale_deleted(metadata: dict) -> None:
    relative = safe_staging_path(str(metadata.get("staging_relative_path") or ""))
    visible_payload = staging_payload_path(STAGING_DIR, relative)
    visible_sidecar = staging_sidecar_path(STAGING_DIR, relative)
    payload_exists = visible_payload.exists() or visible_payload.is_symlink()
    sidecar_exists = visible_sidecar.exists() or visible_sidecar.is_symlink()
    if payload_exists or sidecar_exists:
        if not payload_exists or not sidecar_exists:
            raise RuntimeError("可见暂存对象与 sidecar 不完整，请人工检查")
        live_metadata = read_sidecar_no_follow(visible_sidecar)
        live_relative = safe_staging_path(str(live_metadata.get("staging_relative_path") or ""))
        if live_relative != relative:
            raise RuntimeError("可见 sidecar 路径绑定不一致，请人工检查")
        validate_payload_metadata_binding(visible_payload, live_metadata)
        if str(live_metadata.get("sha256") or "") == str(metadata.get("sha256") or ""):
            tape_catalog.record_staging(live_metadata, CHECKSUM_DIR)
            return
    record_path = tape_catalog.staging_record_path(metadata, CHECKSUM_DIR)
    if record_path.is_symlink():
        raise RuntimeError("暂存 catalog 记录路径不安全，请人工检查")
    if record_path.is_file():
        tape_catalog.mark_staging_deleted(metadata, CHECKSUM_DIR)


def rollback_stale_batch(stale: Path) -> None:
    info = stale.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise RuntimeError("发现不安全的隐藏导入残留，请人工检查")
    metadata_records: list[dict] = []
    for directory, dirnames, filenames in os.walk(stale, followlinks=False):
        current = Path(directory)
        current_info = current.lstat()
        if stat.S_ISLNK(current_info.st_mode) or not stat.S_ISDIR(current_info.st_mode):
            raise RuntimeError("隐藏导入残留包含不安全目录，请人工检查")
        for name in dirnames:
            child_info = (current / name).lstat()
            if stat.S_ISLNK(child_info.st_mode) or not stat.S_ISDIR(child_info.st_mode):
                raise RuntimeError("隐藏导入残留包含不安全目录项，请人工检查")
        for name in filenames:
            path = current / name
            file_info = path.lstat()
            if stat.S_ISLNK(file_info.st_mode) or not stat.S_ISREG(file_info.st_mode):
                raise RuntimeError("隐藏导入残留包含不安全文件项，请人工检查")
            if not name.endswith(".meta.json"):
                continue
            try:
                metadata = read_sidecar_no_follow(path)
            except Exception:
                raise RuntimeError("隐藏导入残留的 sidecar 无法安全读取，请人工检查")
            relative = safe_staging_path(str(metadata.get("staging_relative_path") or ""))
            expected_payload = staging_payload_path(stale, relative)
            expected_sidecar = staging_sidecar_path(stale, relative)
            if not os.path.samefile(expected_sidecar, path):
                raise RuntimeError("隐藏导入残留的 sidecar 与批次路径不一致，请人工检查")
            validate_payload_metadata_binding(expected_payload, metadata)
            metadata_records.append(metadata)
    for metadata in metadata_records:
        preserve_live_catalog_or_mark_stale_deleted(metadata)
    shutil.rmtree(stale)


def main(raw_spec_path: str) -> int:
    spec_path = Path(raw_spec_path).resolve()
    if spec_path.parent != JOBS_DIR.resolve() or not spec_path.name.endswith(".import.json"):
        raise ValueError("folder import spec path is outside jobs directory")
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    state_file = Path(str(spec.get("state_file") or STATE_FILE)).resolve()
    if state_file != STATE_FILE.resolve():
        raise ValueError("invalid folder import state path")
    job_id = str(spec.get("job_id") or "")
    if not job_id or len(job_id) > 80:
        raise ValueError("invalid folder import job id")
    source_dir, source_root = validate_import_directory(
        str(spec.get("source_dir") or ""),
        (Path(str(spec.get("source_root") or "")),),
        (APP_DIR, STAGING_DIR),
    )
    raw_source_identity = spec.get("source_identity")
    if (
        not isinstance(raw_source_identity, list)
        or len(raw_source_identity) != 4
        or any(not isinstance(value, int) or isinstance(value, bool) for value in raw_source_identity)
    ):
        raise ValueError("invalid folder import source identity")
    expected_source_identity = tuple(raw_source_identity)
    source_info = source_dir.stat()
    strict_source_identity = source_directory_identity(source_info)
    if expected_source_identity != strict_source_identity:
        raise RuntimeError("飞牛源文件夹在任务启动前已经变化，请重新发起导入")
    import_mode = spec.get("import_mode", "copy")
    if not isinstance(import_mode, str) or import_mode not in {"copy", "zip"}:
        raise ValueError("invalid folder import mode")
    if import_mode == "copy" and "compression_level" in spec:
        raise ValueError("copy folder import cannot set a ZIP compression level")
    compression_level = (
        validate_zip_compression_level(spec.get("compression_level", "standard"))
        if import_mode == "zip"
        else ""
    )
    compression_profile = ZIP_COMPRESSION_PROFILES.get(compression_level)
    destination_root = safe_staging_path(str(spec.get("destination_root") or source_dir.name))
    if "/" in destination_root or destination_root != source_dir.name:
        raise ValueError("folder import destination root does not match source folder")
    max_file_bytes = int(spec.get("max_file_bytes", 800 * 1024**3))
    max_total_bytes = int(spec.get("max_total_bytes", 1024 * 1024**3))
    min_free_bytes = int(spec.get("min_free_bytes", 10 * 1024**3))
    if (
        import_mode == "copy"
        and spec.get("archive_filename") is not None
        and spec.get("archive_filename") != ""
    ):
        raise ValueError("copy folder import cannot set an archive filename")
    archive_filename = (
        normalize_zip_filename(spec.get("archive_filename"), source_dir.name + ".zip")
        if import_mode == "zip"
        else ""
    )
    created_at = str(spec.get("created_at") or now())
    started_at = now()
    last_publish = [0.0]
    completed_files: list[str] = []
    batch_dir = STAGING_DIR / f".import-{job_id}"
    work_root = batch_dir / destination_root
    cataloged: list[dict] = []
    committed = False
    preserve_batch = False
    archive_fd = -1
    sidecar_fd = -1
    batch_fd = -1
    work_fd = -1
    staging_fd = -1

    def publish(status: str, phase: str, **extra) -> None:
        state = {
            "job_id": job_id,
            "unit": spec.get("unit"),
            "status": status,
            "phase": phase,
            "created_at": created_at,
            "started_at": started_at,
            "updated_at": now(),
            "source_dir": str(source_dir),
            "source_root": str(source_root),
            "destination_root": destination_root,
            "import_mode": import_mode,
            **({"archive_filename": archive_filename} if import_mode == "zip" else {}),
            **(
                {
                    "compression_level": compression_level,
                    "compression_format": compression_profile["compression_format"],
                    "compression_engine": ZIP_COMPRESSION_ENGINE,
                    "compression_deflate_level": compression_profile["deflate_level"],
                }
                if compression_profile is not None
                else {}
            ),
            "completed_files": len(completed_files),
        }
        state.update(extra)
        atomic_json(state_file, state)

    publish("queued", "waiting-for-resource-locks", current_bytes=0, total_bytes=0, total_files=0)
    with ExitStack() as lock_stack:
        locks = []
        for lock_path in (OPERATION_LOCK, STAGING_OPERATION_LOCK):
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            locks.append(lock_stack.enter_context(lock_path.open("w")))
        deadline = time.monotonic() + STAGING_LOCK_WAIT_SECONDS
        for lock in locks:
            while True:
                try:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        publish("failed", "resource-lock-timeout", failed_at=now(), error="等待全局操作锁或暂存区写入锁超时")
                        return 2
                    publish("queued", "waiting-for-resource-locks", current_bytes=0, total_bytes=0, total_files=0)
                    time.sleep(1)
        try:
            for stale in STAGING_DIR.glob(".import-*"):
                if stale == batch_dir:
                    continue
                rollback_stale_batch(stale)
            if batch_dir.exists() or batch_dir.is_symlink():
                raise RuntimeError("发现同任务残留的隐藏导入目录，请人工检查")
            work_root.mkdir(parents=True, mode=0o750)
            fsync_directory(batch_dir)
            fsync_directory(STAGING_DIR)
            publish("running", "scanning", current_bytes=0, total_bytes=0, total_files=0)
            files, total_bytes, skipped_hidden, directories = scan_source_tree(
                source_dir,
                source_dir.name,
                max_file_bytes,
            )
            final_root = ensure_safe_parent(STAGING_DIR, destination_root)
            if final_root.exists() or final_root.is_symlink():
                raise FileExistsError(f"暂存区已存在同路径目标，拒绝覆盖：{destination_root}")
            if import_mode == "copy":
                ensure_no_target_conflicts(files)
            else:
                validate_zip_member_paths(files)
            used = sum(info.st_size for _relative, _path, info in iter_staging_files(STAGING_DIR))
            path_overhead = sum(len(item["source_relative"].encode("utf-8")) + 512 for item in files)
            disk_free = shutil.disk_usage(STAGING_DIR).free
            if import_mode == "copy":
                reserve_bytes = total_bytes
                if used + reserve_bytes > max_total_bytes:
                    raise RuntimeError("导入后将超过暂存区总配额")
                if disk_free - reserve_bytes < min_free_bytes:
                    raise RuntimeError("磁盘剩余空间不足，无法在保留安全余量的前提下导入")
                archive_output_limit = 0
            else:
                metadata_reserve = max(MIN_IMPORT_METADATA_RESERVE, path_overhead + len(files) * 1024)
                archive_output_limit = min(
                    max_file_bytes,
                    max_total_bytes - used - metadata_reserve,
                    disk_free - min_free_bytes - metadata_reserve,
                )
                if archive_output_limit <= 0:
                    raise RuntimeError("暂存区配额或磁盘安全余量不足，无法生成 ZIP")
                if (
                    compression_level == "store"
                    and stored_zip64_upper_bound(files) > archive_output_limit
                ):
                    raise RuntimeError(
                        "仅打包 ZIP 的保守大小上界超过暂存区单文件或可用容量上限"
                    )

            if import_mode == "zip":
                archive_relative = safe_staging_path(f"{destination_root}/{archive_filename}")
                def report_compress(index: int, item: dict, current_bytes: int, current_file_bytes: int) -> None:
                    moment = time.monotonic()
                    if moment - last_publish[0] < PROGRESS_PUBLISH_INTERVAL and current_file_bytes < item["size"]:
                        return
                    publish(
                        "running",
                        "compressing",
                        current_file=item["source_relative"],
                        current_index=index,
                        total_files=len(files),
                        current_file_bytes=current_file_bytes,
                        current_file_size=item["size"],
                        current_bytes=current_bytes,
                        total_bytes=total_bytes,
                        skipped_hidden=skipped_hidden,
                    )
                    last_publish[0] = moment

                def report_hash(current_bytes: int, archive_size: int) -> None:
                    moment = time.monotonic()
                    if moment - last_publish[0] < PROGRESS_PUBLISH_INTERVAL and current_bytes < archive_size:
                        return
                    publish(
                        "running",
                        "hashing-archive",
                        current_file=archive_relative,
                        current_index=1,
                        total_files=1,
                        current_file_bytes=current_bytes,
                        current_file_size=archive_size,
                        current_bytes=current_bytes,
                        total_bytes=archive_size,
                        completed_files=0,
                        skipped_hidden=skipped_hidden,
                    )
                    last_publish[0] = moment

                batch_fd = os.open(batch_dir, os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0))
                work_fd = os.open(destination_root, os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0), dir_fd=batch_fd)
                staging_fd = os.open(STAGING_DIR, os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0))
                metadata, hidden_payload, hidden_sidecar, archive_fd, archive_identity = compress_and_hash(
                    files,
                    job_id,
                    source_dir,
                    archive_relative,
                    batch_dir,
                    archive_output_limit,
                    compression_level,
                    report_compress,
                    report_hash,
                    lambda item: completed_files.append(item["staging_relative"]),
                )
                sidecar_fd = os.open(
                    hidden_sidecar.name,
                    os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
                    dir_fd=work_fd,
                )
                sidecar_identity = artifact_identity(os.fstat(sidecar_fd))
                with os.fdopen(os.dup(sidecar_fd), "r", encoding="utf-8") as stream:
                    if json.load(stream) != metadata:
                        raise PublicationIdentityError("ZIP sidecar 内容与冻结 metadata 不一致")
                validate_hidden_zip_tree(
                    batch_fd, work_fd, destination_root, hidden_payload.name, archive_fd,
                    archive_identity, hidden_sidecar.name, sidecar_fd, sidecar_identity,
                )
                ensure_source_files_unchanged(files, "压缩")
                for directory, identity in directories:
                    current = directory.lstat()
                    if stat.S_ISLNK(current.st_mode) or source_directory_identity(current) != identity:
                        raise RuntimeError(f"压缩期间源目录结构发生变化，任务未标记为完整：{directory}")
                archive_size = int(metadata["size"])
                if used + archive_size > max_total_bytes or shutil.disk_usage(STAGING_DIR).free < min_free_bytes:
                    raise RuntimeError("压缩完成后暂存区容量或磁盘安全余量不足")
                publish(
                    "running",
                    "committing",
                    current_bytes=archive_size,
                    total_bytes=archive_size,
                    total_files=1,
                    completed_files=0,
                    skipped_hidden=skipped_hidden,
                )
                validate_hidden_zip_tree(
                    batch_fd, work_fd, destination_root, hidden_payload.name, archive_fd,
                    archive_identity, hidden_sidecar.name, sidecar_fd, sidecar_identity,
                )
                tape_catalog.record_staging(metadata, CHECKSUM_DIR)
                cataloged.append(metadata)
                publish_hidden_zip_tree(
                    batch_fd, staging_fd, work_fd, destination_root, hidden_payload.name,
                    archive_fd, archive_identity, hidden_sidecar.name, sidecar_fd,
                    sidecar_identity, job_id,
                )
                committed = True
                try:
                    batch_dir.rmdir()
                except OSError:
                    pass
                os.fsync(staging_fd)
                publish(
                    "passed",
                    "completed",
                    completed_at=now(),
                    current_bytes=archive_size,
                    total_bytes=archive_size,
                    total_files=1,
                    completed_files=1,
                    imported_files=1,
                    source_files=len(files),
                    skipped_hidden=skipped_hidden,
                    archive_filename=archive_filename,
                    message=f"文件夹已压缩为 {archive_filename} 并登记 SHA-256",
                )
                return 0

            cumulative = 0
            for index, item in enumerate(files, 1):
                file_base = cumulative

                def report(current_file_bytes: int) -> None:
                    moment = time.monotonic()
                    if moment - last_publish[0] < PROGRESS_PUBLISH_INTERVAL and current_file_bytes < item["size"]:
                        return
                    publish(
                        "running",
                        "copying-and-hashing",
                        current_file=item["staging_relative"],
                        current_index=index,
                        total_files=len(files),
                        current_file_bytes=current_file_bytes,
                        current_file_size=item["size"],
                        current_bytes=file_base + current_file_bytes,
                        total_bytes=total_bytes,
                        skipped_hidden=skipped_hidden,
                    )
                    last_publish[0] = moment

                publish(
                    "running",
                    "copying-and-hashing",
                    current_file=item["staging_relative"],
                    current_index=index,
                    total_files=len(files),
                    current_file_bytes=0,
                    current_file_size=item["size"],
                    current_bytes=cumulative,
                    total_bytes=total_bytes,
                    skipped_hidden=skipped_hidden,
                )
                metadata = copy_and_hash(item, job_id, report, source_dir, work_root)
                cumulative += item["size"]
                completed_files.append(item["staging_relative"])

            ensure_source_files_unchanged(files, "导入")
            for directory, identity in directories:
                current = directory.lstat()
                if stat.S_ISLNK(current.st_mode) or source_directory_identity(current) != identity:
                    raise RuntimeError(f"导入期间源目录结构发生变化，任务未标记为完整：{directory}")

            publish(
                "running",
                "committing",
                current_bytes=total_bytes,
                total_bytes=total_bytes,
                total_files=len(files),
                skipped_hidden=skipped_hidden,
            )
            for item in files:
                with open_staging_sidecar_no_follow(work_root, item["source_relative"]) as opened:
                    metadata = json.load(opened[0])
                tape_catalog.record_staging(metadata, CHECKSUM_DIR)
                cataloged.append(metadata)
            final_target = ensure_safe_parent(STAGING_DIR, destination_root)
            if final_target.exists() or final_target.is_symlink():
                raise FileExistsError(f"暂存区已存在同名目标，拒绝覆盖：{destination_root}")
            os.replace(work_root, final_target)
            committed = True
            try:
                batch_dir.rmdir()
            except OSError:
                pass
            fsync_directory(STAGING_DIR)

            publish(
                "passed",
                "completed",
                completed_at=now(),
                current_bytes=total_bytes,
                total_bytes=total_bytes,
                total_files=len(files),
                imported_files=len(files),
                skipped_hidden=skipped_hidden,
                message="文件夹已完整导入暂存区并逐文件登记 SHA-256",
            )
            return 0
        except Exception as exc:
            preserve_batch = isinstance(exc, PublicationIdentityError)
            if not committed:
                for metadata in cataloged:
                    try:
                        preserve_live_catalog_or_mark_stale_deleted(metadata)
                    except Exception:
                        pass
                if not preserve_batch:
                    if batch_dir.is_symlink() or batch_dir.is_file():
                        batch_dir.unlink(missing_ok=True)
                    else:
                        shutil.rmtree(batch_dir, ignore_errors=True)
            publish(
                "failed",
                "failed",
                failed_at=now(),
                error=str(exc),
                traceback=traceback.format_exc(),
            )
            return 1
        finally:
            for descriptor in (sidecar_fd, archive_fd, work_fd, batch_fd, staging_fd):
                if descriptor >= 0:
                    os.close(descriptor)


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
                "traceback": traceback.format_exc(),
            })
        except Exception:
            pass
        raise
