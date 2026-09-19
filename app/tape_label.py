#!/usr/bin/env python3
"""从飞牛硬盘中的持久化磁带 catalog 生成封面与只读公开目录数据。"""
from __future__ import annotations

from datetime import datetime
import base64
import hashlib
import hmac
import json
import os
from pathlib import Path, PurePosixPath
import re
import secrets
import stat
from urllib.parse import quote

import tape_catalog
import tape_settings

LABEL_FORMAT = "FNOS-LTFS-DIRECTORY/2"
MAX_LABEL_TEXT_BYTES = 2 * 1024 * 1024
PUBLIC_CATALOG_BASE_URL = os.environ.get(
    "TAPE_MONITOR_PUBLIC_BASE_URL", "http://127.0.0.1:19092"
).rstrip("/")
CATALOG_SHARE_SECRET_NAME = ".catalog-share-secret"
MEDIA_GENERATION_PATTERN = re.compile(
    r"(?:^|[^A-Z0-9])(?:LTO|ULTRIUM)[\s_-]*(\d{1,2})(?![A-Z0-9])",
    re.IGNORECASE,
)


def _now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _read_catalog_share_secret(path: Path) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        file_stat = os.fstat(fd)
        if not stat.S_ISREG(file_stat.st_mode):
            raise RuntimeError("公开目录分享密钥不是普通文件")
        if stat.S_IMODE(file_stat.st_mode) & 0o077:
            raise PermissionError("公开目录分享密钥权限必须为 0600")
        secret = os.read(fd, 33)
    finally:
        os.close(fd)
    if len(secret) != 32:
        raise RuntimeError("公开目录分享密钥长度无效")
    return secret


def _catalog_share_secret(root: Path) -> bytes:
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    path = root / CATALOG_SHARE_SECRET_NAME
    try:
        return _read_catalog_share_secret(path)
    except FileNotFoundError:
        secret = secrets.token_bytes(32)
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            return _read_catalog_share_secret(path)
        try:
            os.fchmod(fd, 0o600)
            remaining = memoryview(secret)
            while remaining:
                written = os.write(fd, remaining)
                if written <= 0:
                    raise OSError("写入公开目录分享密钥失败")
                remaining = remaining[written:]
            os.fsync(fd)
        except BaseException:
            path.unlink(missing_ok=True)
            raise
        finally:
            os.close(fd)
        return secret


def public_catalog_token(media_serial: str, root: Path) -> str:
    serial = tape_catalog.safe_media_serial(media_serial)
    digest = hmac.new(
        _catalog_share_secret(root), serial.encode("ascii"), hashlib.sha256
    ).digest()
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")[:32]


def public_catalog_url(media_serial: str, root: Path) -> str:
    serial = tape_catalog.safe_media_serial(media_serial)
    token = public_catalog_token(serial, root)
    return f"{tape_settings.base_url(root, PUBLIC_CATALOG_BASE_URL)}/catalog/{quote(serial, safe='')}/{token}"


def public_catalog_token_valid(media_serial: str, token: str, root: Path) -> bool:
    if len(token) != 32 or not all(character.isalnum() or character in "-_" for character in token):
        return False
    expected = public_catalog_token(media_serial, root)
    return hmac.compare_digest(token, expected)


def _strict_json(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"磁带目录记录无法读取：{path.name}") from exc
    if not isinstance(data, dict):
        raise RuntimeError(f"磁带目录记录格式无效：{path.name}")
    return data


def _media_generation(volume: dict) -> int | None:
    """从介质自身记录派生 LTO 代际；未知时不猜测驱动器代际。"""
    for key in ("volume_personality", "media_generation", "volume_name", "volume_label"):
        value = volume.get(key)
        if key == "media_generation" and type(value) is int:
            generation = value
        else:
            text = str(value or "").strip()
            if not text:
                continue
            if key == "media_generation" and text.isdecimal():
                generation = int(text)
            else:
                match = MEDIA_GENERATION_PATTERN.search(text)
                if not match:
                    continue
                generation = int(match.group(1))
        if 1 <= generation <= 20:
            return generation
    return None


def _known_media(root: Path) -> list[dict]:
    media_dir = Path(root) / "media"
    if not media_dir.is_dir():
        return []
    result: list[dict] = []
    for directory in sorted(path for path in media_dir.iterdir() if path.is_dir()):
        try:
            serial = tape_catalog.safe_media_serial(directory.name)
        except ValueError:
            continue
        volume_file = tape_catalog.volume_path(serial, root)
        volume = _strict_json(volume_file) if volume_file.is_file() else {"media_serial": serial}
        result.append({
            "media_serial": serial,
            "tape_serial": str(volume.get("tape_serial") or ""),
            "volume_name": str(volume.get("volume_name") or volume.get("volume_label") or ""),
            "media_generation": _media_generation(volume),
            "last_ejected_at": volume.get("last_ejected_at"),
        })
    return result


def _strict_records(media_serial: str, root: Path) -> tuple[dict, list[dict]]:
    serial = tape_catalog.safe_media_serial(media_serial)
    volume_file = tape_catalog.volume_path(serial, root)
    if not volume_file.is_file():
        raise FileNotFoundError("找不到该物理磁带的持久化目录记录")
    volume = _strict_json(volume_file)
    records_by_path: dict[str, dict] = {}
    # 与 catalog_snapshot 使用同一记录集合，但这里对损坏记录失败关闭，避免生成不完整封面。
    for path in tape_catalog._iter_record_paths(serial, Path(root)):
        record = _strict_json(path)
        tape_path = tape_catalog.safe_tape_path(str(record.get("tape_path") or ""))
        previous = records_by_path.get(tape_path)
        if previous is not None and previous != record:
            raise RuntimeError(f"磁带目录存在冲突记录：{tape_path}")
        records_by_path[tape_path] = record
    return volume, [records_by_path[key] for key in sorted(records_by_path)]


def catalog_label_snapshot(media_serial: str | None, root: Path) -> dict:
    root = Path(root)
    known = _known_media(root)
    if media_serial:
        serial = tape_catalog.safe_media_serial(media_serial)
    else:
        current = tape_catalog.get_current_media(root)
        serial = tape_catalog.safe_media_serial(str(current.get("media_serial") or "")) if current else ""
        if not serial:
            return {
                "format": LABEL_FORMAT,
                "media": None,
                "known_media": known,
                "folders": [],
                "files": [],
                "file_entries": [],
                "root_files": [],
                "front_entries": [],
                "file_count": 0,
                "total_bytes": 0,
                "label_text": "",
                "catalog_url": "",
                "message": "尚无可生成封面的磁带目录记录",
            }

    volume, records = _strict_records(serial, root)
    present: list[tuple[str, dict]] = []
    for record in records:
        if record.get("present_on_last_sync") is not True:
            continue
        if record.get("logical_deleted_at") or record.get("catalog_state") == "logically-deleted":
            continue
        path = tape_catalog.safe_tape_path(str(record.get("tape_path") or ""))
        present.append((path, record))

    folders: set[str] = set()
    files: set[str] = set()
    root_files: set[str] = set()
    front_entries: set[tuple[str, str]] = set()
    file_sizes: dict[str, int] = {}
    total_bytes = 0
    sync_times: list[str] = []
    for path, record in present:
        pure = PurePosixPath(path)
        files.add(path)
        parent_parts = pure.parts[:-1]
        for depth in range(1, len(parent_parts) + 1):
            folders.add("/".join(parent_parts[:depth]))
        # 旧磁带可能只有 Archive/<文件> 的扁平内容；把这类文件名也放进封面文本。
        if len(pure.parts) <= 2:
            root_files.add(path)
        # 正面只展示一层“放了什么”：Archive 下取第一层内容，
        # 其它路径取根层内容；完整层级和全部文件路径保留在二维码正文中。
        visible_parts = pure.parts[1:] if pure.parts and pure.parts[0] == "Archive" else pure.parts
        if visible_parts:
            if len(visible_parts) == 1:
                front_entries.add(("file", visible_parts[0]))
            else:
                front_entries.add(("folder", visible_parts[0]))
        try:
            file_size = int(record.get("size", 0))
        except (TypeError, ValueError):
            raise RuntimeError(f"磁带目录文件大小无效：{path}")
        if file_size < 0:
            raise RuntimeError(f"磁带目录文件大小无效：{path}")
        file_sizes[path] = file_size
        total_bytes += file_size
        if record.get("last_sync_at"):
            sync_times.append(str(record["last_sync_at"]))

    folder_list = sorted(folders, key=lambda value: (value.casefold(), value))
    file_list = sorted(files, key=lambda value: (value.casefold(), value))
    file_entry_list = [
        {"path": path, "size": file_sizes[path]}
        for path in file_list
    ]
    root_file_list = sorted(root_files, key=lambda value: (value.casefold(), value))
    front_entry_list = [
        {"type": kind, "name": name}
        for kind, name in sorted(front_entries, key=lambda item: (item[1].casefold(), item[1], item[0]))
    ]
    content_lines = [*(f"[目录] {path}" for path in folder_list), *(f"[文件] {path}" for path in file_list)]
    if not content_lines:
        content_lines = ["[目录] （当前 catalog 未记录在带文件）"]
    directory_digest = hashlib.sha256("\n".join(content_lines).encode("utf-8")).hexdigest()
    generated_at = _now()
    media = {
        "media_serial": serial,
        "tape_serial": str(volume.get("tape_serial") or ""),
        "volume_name": str(volume.get("volume_name") or volume.get("volume_label") or ""),
        "media_generation": _media_generation(volume),
        "health": volume.get("health") if isinstance(volume.get("health"), dict) else {},
    }
    header = [
        LABEL_FORMAT,
        f"物理序列号: {serial}",
        f"磁带编号: {media['tape_serial'] or '—'}",
        f"卷名: {media['volume_name'] or '—'}",
        f"生成时间: {generated_at}",
        f"目录同步: {max(sync_times) if sync_times else '—'}",
        f"文件总数: {len(present)}",
        f"文件夹总数: {len(folder_list)}",
        f"总字节数: {total_bytes}",
        f"目录SHA256: {directory_digest}",
        "完整目录结构:",
    ]
    label_text = "\n".join([*header, *content_lines])
    payload_bytes = len(label_text.encode("utf-8"))
    label_sha256 = hashlib.sha256(label_text.encode("utf-8")).hexdigest()
    if payload_bytes > MAX_LABEL_TEXT_BYTES:
        raise RuntimeError("磁带目录纯文本超过 2 MiB，拒绝静默截断；请先整理目录层级")
    return {
        "format": LABEL_FORMAT,
        "media": media,
        "known_media": known,
        "folders": folder_list,
        "files": file_list,
        "file_entries": file_entry_list,
        "root_files": root_file_list,
        "front_entries": front_entry_list,
        "file_count": len(present),
        "folder_count": len(folder_list),
        "total_bytes": total_bytes,
        "generated_at": generated_at,
        "catalog_synced_at": max(sync_times) if sync_times else None,
        "directory_sha256": directory_digest,
        "label_sha256": label_sha256,
        "label_text": label_text,
        "catalog_url": public_catalog_url(serial, root),
        "payload_bytes": payload_bytes,
        "source": "FnOS 持久化磁带 catalog；不读取磁带文件内容",
    }
