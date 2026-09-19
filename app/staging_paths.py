#!/usr/bin/env python3
"""安全处理暂存区相对路径与目录树。"""
from __future__ import annotations

from contextlib import contextmanager
import os
import hashlib
from pathlib import Path, PurePosixPath
import stat
import unicodedata

MAX_COMPONENT_BYTES = 240
MAX_RELATIVE_PATH_BYTES = 2048
SIDECAR_NAME_MAX_BYTES = 200


def staging_sidecar_name(relative_path: str) -> str:
    """Return a bounded, deterministic sidecar component name.

    Keep the historical name for normal files; long UTF-8 payload names use a
    hash so the atomic temporary name remains below Linux's 255-byte limit.
    """
    relative = PurePosixPath(safe_staging_path(relative_path))
    legacy = f".{relative.name}.meta.json"
    if len(legacy.encode("utf-8")) <= SIDECAR_NAME_MAX_BYTES:
        return legacy
    digest = hashlib.sha256(relative.as_posix().encode("utf-8")).hexdigest()[:24]
    return f".staging-{digest}.meta.json"


def safe_staging_path(value: str) -> str:
    """规范化暂存相对路径，并拒绝绝对路径、隐藏项和目录穿越。"""
    raw = unicodedata.normalize("NFC", str(value or "")).strip().replace("\\", "/")
    if (
        not raw
        or raw.startswith("/")
        or raw.endswith("/")
        or "//" in raw
        or (len(raw) >= 3 and raw[0].isalpha() and raw[1:3] == ":/")
        or any(ord(char) < 32 or ord(char) == 127 for char in raw)
    ):
        raise ValueError("暂存路径无效")
    parts = PurePosixPath(raw).parts
    if not parts or any(part in {"", ".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("暂存路径不能包含隐藏目录或上级目录")
    if any(len(part.encode("utf-8")) > MAX_COMPONENT_BYTES for part in parts):
        raise ValueError("暂存路径中的文件名或目录名过长")
    normalized = "/".join(parts)
    if len(normalized.encode("utf-8")) > MAX_RELATIVE_PATH_BYTES:
        raise ValueError("暂存相对路径过长")
    return normalized


def staging_payload_path(root: Path, relative_path: str) -> Path:
    relative = safe_staging_path(relative_path)
    base = Path(root).resolve()
    target = base.joinpath(*PurePosixPath(relative).parts)
    try:
        target.relative_to(base)
    except ValueError as exc:  # pragma: no cover - safe_staging_path 已拦截，保留纵深防御
        raise ValueError("暂存路径超出暂存区") from exc
    return target


def staging_sidecar_path(root: Path, relative_path: str) -> Path:
    payload = staging_payload_path(root, relative_path)
    return payload.with_name(staging_sidecar_name(relative_path))


def ensure_safe_parent(root: Path, relative_path: str) -> Path:
    """逐级创建目标父目录；任何既有符号链接或非目录项都会中止。"""
    relative = PurePosixPath(safe_staging_path(relative_path))
    base = Path(root)
    base.mkdir(parents=True, exist_ok=True, mode=0o750)
    current = base
    for component in relative.parts[:-1]:
        current = current / component
        try:
            info = current.lstat()
        except FileNotFoundError:
            current.mkdir(mode=0o750)
            info = current.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ValueError(f"目标父路径不是安全目录：{component}")
    return current / relative.name


def assert_safe_regular_file(root: Path, relative_path: str) -> Path:
    """按组件 lstat，确保暂存对象存在、位于根目录内且不经过符号链接。"""
    relative = PurePosixPath(safe_staging_path(relative_path))
    current = Path(root)
    for index, component in enumerate(relative.parts):
        current = current / component
        info = current.lstat()
        if stat.S_ISLNK(info.st_mode):
            raise ValueError("暂存路径包含符号链接")
        if index < len(relative.parts) - 1 and not stat.S_ISDIR(info.st_mode):
            raise NotADirectoryError("暂存路径父项不是目录")
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("暂存对象不是普通文件")
    return current


def stat_identity(info: os.stat_result) -> tuple[int, int, int, int]:
    """返回用于检测文件替换/变更的稳定身份字段。"""
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def metadata_matches_stat(metadata: dict, info: os.stat_result) -> bool:
    """校验 sidecar 身份；兼容部署前只记录 size 的旧 sidecar。"""
    try:
        if int(metadata.get("size", -1)) != info.st_size:
            return False
        keys = ("stat_dev", "stat_ino", "stat_mtime_ns")
        present = [key in metadata for key in keys]
        if not any(present):
            return True
        if not all(present):
            return False
        return (
            int(metadata["stat_dev"]) == info.st_dev
            and int(metadata["stat_ino"]) == info.st_ino
            and int(metadata["stat_mtime_ns"]) == info.st_mtime_ns
        )
    except (TypeError, ValueError):
        return False


@contextmanager
def _open_regular_components_no_follow(root: Path, parts: tuple[str, ...]):
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    file_flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0)
    directory_fd = os.open(Path(root), directory_flags)
    try:
        for component in parts[:-1]:
            next_fd = os.open(component, directory_flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        file_fd = os.open(parts[-1], file_flags, dir_fd=directory_fd)
        try:
            info = os.fstat(file_fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("对象不是普通文件")
            with os.fdopen(file_fd, "rb", buffering=0) as stream:
                file_fd = -1
                yield stream, info
        finally:
            if file_fd >= 0:
                os.close(file_fd)
    finally:
        os.close(directory_fd)


@contextmanager
def open_regular_file_no_follow(root: Path, relative_path: str):
    """用 dir_fd + O_NOFOLLOW 安全打开根目录内的普通文件。"""
    relative = PurePosixPath(safe_staging_path(relative_path))
    with _open_regular_components_no_follow(root, relative.parts) as opened:
        yield opened


@contextmanager
def open_staging_sidecar_no_follow(root: Path, relative_path: str):
    """安全打开 payload 相邻的隐藏元数据文件，拒绝链接替换。"""
    relative = PurePosixPath(safe_staging_path(relative_path))
    sidecar_parts = (*relative.parts[:-1], staging_sidecar_name(relative_path))
    with _open_regular_components_no_follow(root, sidecar_parts) as opened:
        yield opened


def normalize_archive_staging_authority(
    app_root: Path,
    root: Path,
    relative_path: str,
) -> tuple[os.stat_result, os.stat_result]:
    """Converge one registered item to the FnOS ``allen:root`` contract.

    The application owner remains the owner of payloads and directories.  The
    effective worker group receives only the access needed by capability-free
    verify/cleanup workers; sidecars remain worker-owned.  Every component is
    opened relative to a held directory fd with ``O_NOFOLLOW`` and rebound
    after the metadata changes.
    """
    relative = PurePosixPath(safe_staging_path(relative_path))
    directory_flags = (
        os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC
        | getattr(os, "O_NOFOLLOW", 0)
    )
    file_flags = (
        os.O_RDONLY | os.O_CLOEXEC | os.O_NONBLOCK
        | getattr(os, "O_NOFOLLOW", 0)
    )
    app_path = Path(os.path.abspath(os.fspath(app_root)))
    root_path = Path(os.path.abspath(os.fspath(root)))
    try:
        root_relative = root_path.relative_to(app_path)
    except ValueError as exc:
        raise RuntimeError("staging root is outside the application directory") from exc
    if not root_relative.parts:
        raise RuntimeError("staging root must be below the application directory")

    app_fd = os.open(app_path, directory_flags)
    root_fd = os.dup(app_fd)
    try:
        for component in root_relative.parts:
            child_fd = os.open(component, directory_flags, dir_fd=root_fd)
            os.close(root_fd)
            root_fd = child_fd
    except BaseException:
        os.close(root_fd)
        os.close(app_fd)
        raise
    parent_fd = -1
    payload_fd = -1
    sidecar_fd = -1
    try:
        app_info = os.fstat(app_fd)
        root_info = os.fstat(root_fd)
        euid, egid = os.geteuid(), os.getegid()
        if (
            not stat.S_ISDIR(app_info.st_mode)
            or not stat.S_ISDIR(root_info.st_mode)
            or app_info.st_uid != root_info.st_uid
            or app_info.st_mode & (0o7000 | stat.S_IWGRP | stat.S_IRWXO)
            or root_info.st_mode & (0o7000 | stat.S_IRWXO)
        ):
            raise RuntimeError("staging application ownership is not trusted")
        if app_info.st_uid != euid and (
            app_info.st_gid != egid
            or app_info.st_mode & (stat.S_IRGRP | stat.S_IXGRP)
            != (stat.S_IRGRP | stat.S_IXGRP)
        ):
            raise RuntimeError("staging application group access is not trusted")
        if root_info.st_uid != euid and (
            root_info.st_gid != egid
            or root_info.st_mode & (stat.S_IRGRP | stat.S_IWGRP | stat.S_IXGRP)
            != (stat.S_IRGRP | stat.S_IWGRP | stat.S_IXGRP)
        ):
            raise RuntimeError("staging root group access is not trusted")

        desired_uid = int(app_info.st_uid)
        desired_gid = int(egid)
        root_binding = (root_info.st_dev, root_info.st_ino)
        os.fchown(root_fd, desired_uid, desired_gid)
        os.fchmod(root_fd, 0o770)
        os.fsync(root_fd)

        parent_fd = os.dup(root_fd)
        directory_bindings: list[tuple[int, int]] = []
        for component in relative.parts[:-1]:
            child_fd = os.open(component, directory_flags, dir_fd=parent_fd)
            os.close(parent_fd)
            parent_fd = child_fd
            info = os.fstat(parent_fd)
            mode = stat.S_IMODE(info.st_mode)
            if (
                not stat.S_ISDIR(info.st_mode)
                or info.st_dev != root_info.st_dev
                or info.st_uid not in {desired_uid, euid}
                or info.st_mode & (0o7000 | stat.S_IRWXO)
                or (mode & stat.S_IWGRP and info.st_gid != desired_gid)
            ):
                raise RuntimeError("staging parent directory ownership is not trusted")
            binding = (info.st_dev, info.st_ino)
            os.fchown(parent_fd, desired_uid, desired_gid)
            os.fchmod(parent_fd, 0o770)
            os.fsync(parent_fd)
            normalized = os.fstat(parent_fd)
            if (
                (normalized.st_dev, normalized.st_ino) != binding
                or normalized.st_uid != desired_uid
                or normalized.st_gid != desired_gid
                or stat.S_IMODE(normalized.st_mode) != 0o770
            ):
                raise RuntimeError("staging parent directory normalization failed")
            directory_bindings.append(binding)

        sidecar_name = staging_sidecar_name(relative_path)
        payload_fd = os.open(relative.name, file_flags, dir_fd=parent_fd)
        sidecar_fd = os.open(sidecar_name, file_flags, dir_fd=parent_fd)
        payload_before = os.fstat(payload_fd)
        sidecar_before = os.fstat(sidecar_fd)
        for info, label in ((payload_before, "payload"), (sidecar_before, "sidecar")):
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_dev != root_info.st_dev
                or info.st_uid not in {desired_uid, euid}
                or info.st_mode & (0o7000 | stat.S_IWOTH)
                or (info.st_mode & stat.S_IWGRP and info.st_gid != desired_gid)
            ):
                raise RuntimeError(f"staging {label} ownership is not trusted")

        os.fchown(payload_fd, desired_uid, desired_gid)
        os.fchmod(payload_fd, 0o640)
        os.fsync(payload_fd)
        os.fchown(sidecar_fd, euid, desired_gid)
        os.fchmod(sidecar_fd, 0o640)
        os.fsync(sidecar_fd)
        os.fsync(parent_fd)
        payload_after = os.fstat(payload_fd)
        sidecar_after = os.fstat(sidecar_fd)
        for before, after, uid, label in (
            (payload_before, payload_after, desired_uid, "payload"),
            (sidecar_before, sidecar_after, euid, "sidecar"),
        ):
            if (
                (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
                != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
                or after.st_uid != uid
                or after.st_gid != desired_gid
                or stat.S_IMODE(after.st_mode) != 0o640
            ):
                raise RuntimeError(f"staging {label} normalization changed identity")

        current_app_fd = os.open(app_path, directory_flags)
        try:
            current_app = os.fstat(current_app_fd)
            if (current_app.st_dev, current_app.st_ino) != (
                app_info.st_dev, app_info.st_ino
            ):
                raise RuntimeError("staging application directory changed during normalization")
            current_root_fd = os.dup(current_app_fd)
            try:
                for component in root_relative.parts:
                    child_fd = os.open(component, directory_flags, dir_fd=current_root_fd)
                    os.close(current_root_fd)
                    current_root_fd = child_fd
            except BaseException:
                os.close(current_root_fd)
                raise
        finally:
            os.close(current_app_fd)
        try:
            current_root = os.fstat(current_root_fd)
            if (current_root.st_dev, current_root.st_ino) != root_binding:
                raise RuntimeError("staging root changed during normalization")
            rebound_fd = os.dup(current_root_fd)
            try:
                for component, expected in zip(relative.parts[:-1], directory_bindings):
                    child_fd = os.open(component, directory_flags, dir_fd=rebound_fd)
                    os.close(rebound_fd)
                    rebound_fd = child_fd
                    current = os.fstat(rebound_fd)
                    if (current.st_dev, current.st_ino) != expected:
                        raise RuntimeError("staging parent changed during normalization")
            finally:
                os.close(rebound_fd)
        finally:
            os.close(current_root_fd)
        return payload_after, sidecar_after
    finally:
        if sidecar_fd >= 0:
            os.close(sidecar_fd)
        if payload_fd >= 0:
            os.close(payload_fd)
        if parent_fd >= 0:
            os.close(parent_fd)
        os.close(root_fd)
        os.close(app_fd)


def unlink_regular_file_no_follow(
    root: Path,
    relative_path: str,
    *,
    expected_size: int | None = None,
) -> os.stat_result:
    """通过受控父目录 fd 删除普通文件，避免解析或跟随符号链接。"""
    relative = PurePosixPath(safe_staging_path(relative_path))
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
    directory_fd = os.open(Path(root), directory_flags)
    try:
        for component in relative.parts[:-1]:
            next_fd = os.open(component, directory_flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        info = os.stat(relative.name, dir_fd=directory_fd, follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("对象不是普通文件")
        if expected_size is not None and info.st_size != int(expected_size):
            raise RuntimeError("对象大小与预期不一致，拒绝删除")
        os.unlink(relative.name, dir_fd=directory_fd)
        return info
    finally:
        os.close(directory_fd)


def iter_staging_files(root: Path):
    """递归枚举受控暂存区中的普通文件，不跟随符号链接。"""
    base = Path(root)
    if not base.is_dir():
        return

    def fail(error: OSError) -> None:
        raise RuntimeError(f"暂存目录扫描失败：{error}") from error

    for directory, dirnames, filenames in os.walk(base, followlinks=False, onerror=fail):
        current = Path(directory)
        safe_dirs: list[str] = []
        for name in dirnames:
            child = current / name
            try:
                info = child.lstat()
            except OSError as exc:
                raise RuntimeError(f"暂存目录读取失败：{child}: {exc}") from exc
            if name.startswith(".") or stat.S_ISLNK(info.st_mode):
                continue
            if not stat.S_ISDIR(info.st_mode):
                continue
            safe_dirs.append(name)
        dirnames[:] = safe_dirs
        for name in filenames:
            if name.startswith(".") or name.endswith(".meta.json"):
                continue
            path = current / name
            try:
                info = path.lstat()
            except OSError as exc:
                raise RuntimeError(f"暂存文件读取失败：{path}: {exc}") from exc
            if not stat.S_ISREG(info.st_mode):
                continue
            relative = safe_staging_path(path.relative_to(base).as_posix())
            yield relative, path, info


def remove_empty_parents(root: Path, start: Path) -> None:
    """删除暂存文件删除后留下的空目录，但永不越过暂存根目录。"""
    base = Path(root).resolve()
    current = Path(start)
    while current != base:
        try:
            current.relative_to(base)
            current.rmdir()
        except (ValueError, OSError):
            return
        current = current.parent


def validate_import_directory(raw_path: str, allowed_roots: tuple[Path, ...], excluded_roots: tuple[Path, ...] = ()) -> tuple[Path, Path]:
    """校验用户指定的飞牛绝对目录，并返回解析后的目录与匹配的允许根。"""
    raw = unicodedata.normalize("NFC", str(raw_path or "")).strip()
    candidate = Path(raw)
    if not raw or not candidate.is_absolute() or ".." in candidate.parts:
        raise ValueError("必须填写允许范围内的飞牛绝对目录")
    lexical_candidate = Path(os.path.abspath(raw))
    try:
        resolved = lexical_candidate.resolve(strict=True)
    except OSError as exc:
        raise FileNotFoundError("指定的飞牛目录不存在或不可访问") from exc
    if not resolved.is_dir():
        raise NotADirectoryError("指定的飞牛路径不是目录")

    matched_root = None
    matched_lexical_root = None
    relative_parts: tuple[str, ...] = ()
    for allowed in allowed_roots:
        lexical_root = Path(os.path.abspath(str(allowed)))
        try:
            relative = lexical_candidate.relative_to(lexical_root)
            root = lexical_root.resolve(strict=True)
            resolved.relative_to(root)
        except OSError:
            continue
        except ValueError:
            continue
        matched_root = root
        matched_lexical_root = lexical_root
        relative_parts = relative.parts
        break
    if matched_root is None:
        raise ValueError("指定目录不在允许的飞牛数据卷范围内")
    if resolved == matched_root:
        raise ValueError("不能直接导入整个数据卷根目录，请指定其中的一个文件夹")

    for excluded in excluded_roots:
        excluded_resolved = Path(excluded).resolve()
        try:
            resolved.relative_to(excluded_resolved)
        except ValueError:
            try:
                excluded_resolved.relative_to(resolved)
            except ValueError:
                continue
        raise ValueError("不能从归档中心自身目录或 LTFS 挂载目录导入")

    current = matched_lexical_root
    for component in relative_parts:
        current = current / component
        info = current.lstat()
        if stat.S_ISLNK(info.st_mode):
            raise ValueError("指定目录路径包含符号链接，拒绝导入")
        if not stat.S_ISDIR(info.st_mode):
            raise NotADirectoryError("指定路径中的父项不是目录")
    if not resolved.name or resolved.name.startswith("."):
        raise ValueError("不能导入数据卷根目录或隐藏目录")
    safe_staging_path(resolved.name)
    return resolved, matched_root
