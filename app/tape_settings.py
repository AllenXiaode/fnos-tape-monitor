"""Validated installation settings: environment defaults with persisted Web overrides."""
from __future__ import annotations
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import tempfile
from urllib.parse import urlsplit

SETTINGS_NAME = '.installation-settings.json'
URL_KEY = 'TAPE_MONITOR_PUBLIC_BASE_URL'
LIMIT_KEY = 'TAPE_MONITOR_MAX_FILE_BYTES'
NAME_KEY = 'TAPE_MONITOR_SITE_NAME'
DEFAULT_SITE_NAME = 'FnOS 磁带归档中心'

def validate_site_name(value: str) -> str:
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= 80 or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError('网页名称须为 1–80 个字符，不能包含换行或控制字符')
    return value.strip()

def default_site_name() -> str:
    return validate_site_name(os.environ.get(NAME_KEY, DEFAULT_SITE_NAME))


def validate_base_url(value: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 2048 or any(c.isspace() or ord(c) < 32 or c == '\\' for c in value):
        raise ValueError('二维码访问地址须为完整的 http:// 或 https:// 地址')
    try:
        url = urlsplit(value)
        host, port = url.hostname, url.port
    except ValueError as exc:
        raise ValueError('二维码访问地址格式无效') from exc
    if (url.scheme not in {'http', 'https'} or not host or url.username is not None
        or url.password is not None or url.path not in {'', '/'} or url.query or url.fragment
        or '?' in value or '#' in value or (port is not None and not 1 <= port <= 65535)):
        raise ValueError('二维码访问地址只填写协议、域名或 IP 和可选端口，不包含路径、账号、查询或片段')
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        try: host = host.encode('idna').decode('ascii').lower()
        except UnicodeError as exc: raise ValueError('域名无效') from exc
        if len(host) > 253 or any(not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?', part) for part in host.split('.')):
            raise ValueError('域名无效')
    else:
        if address.is_unspecified:
            raise ValueError('请填写用户可访问的内网 IP 或域名，不能使用 0.0.0.0 或 ::')
        host = f'[{address.compressed}]' if address.version == 6 else str(address)
    return f'{url.scheme}://{host}' + (f':{port}' if port is not None else '')


def validate_limit(value: int) -> int:
    if type(value) is not int or not 1 <= value <= 2**53 - 1:
        raise ValueError('单文件上限必须是 1 到 9007199254740991 之间的整数字节数')
    return value


def read_overrides(root: Path) -> dict:
    path = Path(root) / SETTINGS_NAME
    try: fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError: return {}
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_size > 8192:
            raise RuntimeError('安装配置文件权限或类型不符合要求')
        with os.fdopen(fd, 'r', encoding='utf-8', closefd=False) as stream: data = json.load(stream)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeError('安装配置文件损坏，请恢复有效配置') from exc
    finally: os.close(fd)
    if not isinstance(data, dict) or set(data) not in ({URL_KEY, LIMIT_KEY}, {URL_KEY, LIMIT_KEY, NAME_KEY}):
        raise RuntimeError('安装配置文件字段无效')
    values = {URL_KEY: validate_base_url(data[URL_KEY]), LIMIT_KEY: validate_limit(data[LIMIT_KEY])}
    if NAME_KEY in data:
        values[NAME_KEY] = validate_site_name(data[NAME_KEY])
    return values


def effective_settings(root: Path, *, default_url: str, default_limit: int) -> dict:
    defaults = {URL_KEY: validate_base_url(default_url), LIMIT_KEY: validate_limit(default_limit), NAME_KEY: default_site_name()}
    saved = read_overrides(root)
    effective = {**defaults, **saved}
    return {'public_base_url': effective[URL_KEY], 'max_file_bytes': effective[LIMIT_KEY],
            'site_name': effective[NAME_KEY], 'setup_required': not bool(saved),
            'source': 'web' if saved else 'environment',
            'environment': {'public_base_url': defaults[URL_KEY], 'max_file_bytes': defaults[LIMIT_KEY], 'site_name': defaults[NAME_KEY]}}


def save_settings(root: Path, data: dict) -> None:
    if not isinstance(data, dict) or set(data) not in ({'public_base_url', 'max_file_bytes'}, {'public_base_url', 'max_file_bytes', 'site_name'}):
        raise ValueError('设置仅接受网页名称、二维码访问地址和单文件上限')
    clean = {URL_KEY: validate_base_url(data['public_base_url']), LIMIT_KEY: validate_limit(data['max_file_bytes'])}
    if 'site_name' in data:
        clean[NAME_KEY] = validate_site_name(data['site_name'])
    else:
        clean[NAME_KEY] = read_overrides(root).get(NAME_KEY, default_site_name())
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True, mode=0o750)
    if root.is_symlink() or not root.is_dir(): raise RuntimeError('安装配置目录无效')
    fd, temp = tempfile.mkstemp(prefix='.installation-', dir=root)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            stream.write(json.dumps(clean, ensure_ascii=False, indent=2)+'\n'); stream.flush(); os.fsync(stream.fileno())
        os.replace(temp, root / SETTINGS_NAME)
        parent = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try: os.fsync(parent)
        finally: os.close(parent)
    finally:
        if os.path.exists(temp): os.unlink(temp)


def file_limit(root: Path, default: int) -> int:
    return read_overrides(root).get(LIMIT_KEY, default)


def base_url(root: Path, default: str) -> str:
    return read_overrides(root).get(URL_KEY, validate_base_url(default))


def format_limit(value: int) -> str:
    for unit, size in [('TiB', 1024**4), ('GiB', 1024**3), ('MiB', 1024**2), ('KiB', 1024)]:
        if value >= size and value % size == 0:
            return f'{value // size} {unit}'
    return f'{value} 字节'
