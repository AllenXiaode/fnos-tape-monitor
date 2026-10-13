#!/usr/bin/env python3
"""IBM/LTO monitor and verified LTFS archive gateway for FnOS.

Status polling remains read-only. Web uploads land in a bounded disk staging queue;
explicit archive jobs copy to mounted LTFS through a serialized transient service,
then perform quick metadata verification. Full mode is automatically handed to a
separate read-only proof namespace for O_DIRECT SHA-256 readback. Eject is an explicit, confirmed background
operation that safely unmounts LTFS before unlocking and unloading the cartridge.
LTFS formatting requires a medium-bound preflight token and two explicit confirmations.
"""
from __future__ import annotations

from array import array
from collections import OrderedDict
from contextlib import contextmanager
import errno
import fcntl
import ipaddress
import json
import hashlib
import math
import mmap
import mimetypes
import os
import re
import secrets
import select
import shutil
import socket
import stat
import subprocess
import sys
import threading
import time
import unicodedata
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from http.cookies import SimpleCookie
from pathlib import Path
from urllib.parse import parse_qs, quote, unquote, urlparse

import tape_catalog
import movie_library
from tape_devices import configured_devices, read_only_mode, require_write_mode, READ_ONLY_REASON
import tape_capacity
import archive_root
import tape_directory_delete
import tape_directory_download
import tape_label
import tape_settings
import tape_maintenance
import ltfs_physical_read
import proof_namespace_runtime
import staging_cleanup
import tape_verify_worker
import tape_reload_worker
from staging_paths import (
    assert_safe_regular_file,
    ensure_safe_parent,
    iter_staging_files,
    metadata_matches_stat,
    open_regular_file_no_follow,
    open_staging_sidecar_no_follow,
    remove_empty_parents,
    safe_staging_path,
    stat_identity,
    staging_payload_path,
    staging_sidecar_path,
    validate_import_directory,
)


def _parse_trusted_register_origins(raw: str) -> frozenset[tuple[str, str, int]]:
    origins: set[tuple[str, str, int]] = set()
    for item in raw.split(","):
        value = item.strip()
        if not value:
            continue
        parsed = urlparse(value)
        scheme = parsed.scheme.lower()
        hostname = (parsed.hostname or "").lower()
        if (
            scheme not in {"http", "https"}
            or not hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path
            or parsed.params
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError(f"TAPE_MONITOR_TRUSTED_ORIGINS contains an invalid origin: {value!r}")
        try:
            port = parsed.port or (443 if scheme == "https" else 80)
        except ValueError as exc:
            raise ValueError(
                f"TAPE_MONITOR_TRUSTED_ORIGINS contains an invalid origin: {value!r}"
            ) from exc
        origins.add((scheme, hostname, port))
    return frozenset(origins)


DIRECT_REGISTER_ORIGINS = _parse_trusted_register_origins(os.environ.get("TAPE_MONITOR_DIRECT_ORIGINS", ""))

READ_ONLY = read_only_mode()


def staging_max_file_bytes() -> int:
    return tape_settings.file_limit(CHECKSUM_DIR, STAGING_MAX_FILE_BYTES)


def installation_settings_snapshot() -> dict:
    return tape_settings.effective_settings(CHECKSUM_DIR,
        default_url=tape_label.PUBLIC_CATALOG_BASE_URL, default_limit=STAGING_MAX_FILE_BYTES)


def save_installation_settings(data: dict) -> dict:
    with TAPE_CONTROL_LOCK, tape_start_lock(), staging_operation_lock():
        _ensure_no_conflicting_tape_job()
        tape_settings.save_settings(CHECKSUM_DIR, data)
    return installation_settings_snapshot()


def tape_access_policy(media: dict | None = None) -> dict:
    reason = READ_ONLY_REASON if READ_ONLY else (
        "当前磁带已设置物理写保护" if str((media or {}).get("write_protect")) == "1" else ""
    )
    return {"read_only": bool(reason), "configured_read_only": READ_ONLY, "reason": reason}


HOST = os.environ.get("TAPE_MONITOR_HOST", "0.0.0.0")
PORT = int(os.environ.get("TAPE_MONITOR_PORT", "19092"))
ALLOWED_NETWORKS = tuple(
    ipaddress.ip_network(item.strip(), strict=False)
    for item in os.environ.get(
        "TAPE_MONITOR_ALLOWED_NETWORKS", "127.0.0.0/8,::1/128"
    ).split(",")
    if item.strip()
)
TRUSTED_REGISTER_ORIGINS = _parse_trusted_register_origins(
    os.environ.get("TAPE_MONITOR_TRUSTED_ORIGINS", "")
)
CACHE_SECONDS = int(os.environ.get("TAPE_MONITOR_CACHE_SECONDS", "8"))
PREMOUNT_CACHE_SECONDS = int(os.environ.get("TAPE_MONITOR_PREMOUNT_CACHE_SECONDS", "4"))
PREMOUNT_AUTO_DETECT_STATES = frozenset({
    "empty", "inserted", "loading", "ejected", "ready", "cleaning",
    "maintenance", "mounting", "unmounting",
})
COMMAND_TIMEOUT = float(os.environ.get("TAPE_MONITOR_COMMAND_TIMEOUT", "5"))
APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
# Keep the existing flat deployment usable while separating web assets in
# source distributions. Public URLs and worker locations do not change.
WEB_DIR = APP_DIR / "web" if (APP_DIR / "web").is_dir() else APP_DIR
WEB_VENDOR_DIR = WEB_DIR / "vendor" if (WEB_DIR / "vendor").is_dir() else WEB_DIR
HTML_PATH = WEB_DIR / "index.html"
PLAYBACK_HTML_PATH = WEB_DIR / "play.html"
PLAYBACK_JS_PATH = WEB_DIR / "play.js"
ARTPLAYER_JS_PATH = WEB_VENDOR_DIR / "artplayer.js"
HLS_JS_PATH = WEB_VENDOR_DIR / "hls.min.js"
DIRECTORY_HTML_PATH = WEB_DIR / "tape_directory.html"
QRCODE_JS_PATH = WEB_VENDOR_DIR / "qrcode.js"
QRCODE_UTF8_JS_PATH = WEB_VENDOR_DIR / "qrcode_UTF8.js"
STAGING_DIR = Path(os.environ.get("TAPE_MONITOR_STAGING_DIR", str(APP_DIR / "staging")))
STAGING_MAX_FILE_BYTES = int(os.environ.get("TAPE_MONITOR_MAX_FILE_BYTES", str(800 * 1024**3)))
STAGING_MAX_TOTAL_BYTES = int(os.environ.get("TAPE_MONITOR_MAX_TOTAL_BYTES", str(1024 * 1024**3)))
STAGING_MIN_FREE_BYTES = int(os.environ.get("TAPE_MONITOR_MIN_FREE_BYTES", str(10 * 1024**3)))
TAPE_MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_LTFS_MOUNT", "/mnt/tape-ltfs"))
ARCHIVE_ROOT_DIR = TAPE_MOUNT_DIR / "Archive"
TAPE_BROWSE_LIMIT = int(os.environ.get("TAPE_MONITOR_BROWSE_LIMIT", "1000"))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
ARCHIVE_WORKER = Path(os.environ.get("TAPE_MONITOR_ARCHIVE_WORKER", str(APP_DIR / "tape_archive_worker.py")))
ARCHIVE_ROOT_WORKER = Path(os.environ.get(
    "TAPE_MONITOR_ARCHIVE_ROOT_WORKER",
    str(APP_DIR / "tape_archive_root_worker.py"),
))
ARCHIVE_ROOT_RUNTIME_DIR = Path(os.environ.get(
    "TAPE_MONITOR_ARCHIVE_ROOT_RUNTIME_DIR",
    "/run/fnos-tape-archive-root-runtime",
))
EJECT_WORKER = Path(os.environ.get("TAPE_MONITOR_EJECT_WORKER", str(APP_DIR / "tape_eject_worker.py")))
EJECT_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_EJECT_STATE", str(JOBS_DIR / "tape-eject.json")))
RELOAD_WORKER = APP_DIR / "tape_reload_worker.py"
RELOAD_STATE_FILE = JOBS_DIR / "tape-reload.json"
FORMAT_WORKER = Path(os.environ.get("TAPE_MONITOR_FORMAT_WORKER", str(APP_DIR / "tape_format_worker.py")))
FORMAT_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_FORMAT_STATE", str(JOBS_DIR / "tape-format.json")))
VERIFY_WORKER = Path(os.environ.get("TAPE_MONITOR_VERIFY_WORKER", str(APP_DIR / "tape_verify_worker.py")))
VERIFY_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_VERIFY_STATE", str(JOBS_DIR / "tape-verify.json")))
VERIFY_QUEUE_MAX_FILES = 1000
VERIFY_QUEUE_MAX_PATH_BYTES = 256 * 1024
MAINTENANCE_WORKER = Path(os.environ.get(
    "TAPE_MONITOR_MAINTENANCE_WORKER",
    str(APP_DIR / "tape_maintenance_worker.py"),
))
MAINTENANCE_STATE_FILE = Path(os.environ.get(
    "TAPE_MONITOR_MAINTENANCE_STATE",
    str(JOBS_DIR / "tape-maintenance.json"),
))
DELETE_WORKER = Path(os.environ.get("TAPE_MONITOR_DELETE_WORKER", str(APP_DIR / "tape_delete_worker.py")))
DELETE_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_DELETE_STATE", str(JOBS_DIR / "tape-delete-v3.json")))
REGISTER_WORKER = Path(os.environ.get("TAPE_MONITOR_REGISTER_WORKER", str(APP_DIR / "tape_stage_register_worker.py")))
REGISTER_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_REGISTER_STATE", str(JOBS_DIR / "staging-register.json")))
BATCH_STATE_FILE = Path(os.environ.get(
    "TAPE_MONITOR_BATCH_STATE", str(JOBS_DIR / "staging-register-batch-workflow.json")
))
BATCH_WORKFLOW_SCHEMA_VERSION = 1
BATCH_ORCHESTRATION_INTERVAL_SECONDS = 1.0
REGISTER_QUEUE_MAX_FILES = 1000
REGISTER_QUEUE_MAX_PATH_BYTES = 256 * 1024
REGISTER_RATE_WINDOW_SECONDS = 60.0
REGISTER_RATE_MAX_REQUESTS = 30
REGISTER_RATE_LOCK = threading.Lock()
REGISTER_RATE_ATTEMPTS: dict[str, list[float]] = {}
IMPORT_WORKER = Path(os.environ.get("TAPE_MONITOR_IMPORT_WORKER", str(APP_DIR / "tape_folder_import_worker.py")))
IMPORT_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_IMPORT_STATE", str(JOBS_DIR / "staging-import.json")))
IMPORT_COMPRESSION_RECOMMEND_FILES = 100
IMPORT_COMPRESSION_LEVELS = ("store", "fast", "standard")
IMPORT_COMPRESSION_PUBLIC_PROFILES = {
    "store": ("zip-store", None),
    "fast": ("zip-deflate", 1),
    "standard": ("zip-deflate", 6),
}
_IMPORT_COMPRESSION_UNSET = object()
CLEANING_STATE_FILE = Path(os.environ.get(
    "TAPE_MONITOR_CLEANING_STATE",
    str(JOBS_DIR / "cleaning-use.json"),
))
CLEANING_MONITOR_INTERVAL_SECONDS = max(
    2.0,
    float(os.environ.get("TAPE_MONITOR_CLEANING_INTERVAL_SECONDS", "5")),
)
CLEANING_COUNTER_ROLLOVER_MIN_SECONDS = 60
AUTO_MOUNT_KNOWN_MEDIA_ENABLED = os.environ.get(
    "TAPE_MONITOR_AUTO_MOUNT_KNOWN_MEDIA", "1"
).strip().lower() not in {"0", "false", "no", "off"}
AUTO_MOUNT_RETRY_SECONDS = max(
    15.0,
    float(os.environ.get("TAPE_MONITOR_AUTO_MOUNT_RETRY_SECONDS", "60")),
)
STAGING_CLEANUP_WORKER = Path(os.environ.get(
    "TAPE_MONITOR_STAGING_CLEANUP_WORKER",
    str(APP_DIR / "tape_staging_cleanup_worker.py"),
))
STAGING_CLEANUP_RUNTIME_DIR = Path(os.environ.get(
    "TAPE_MONITOR_STAGING_CLEANUP_RUNTIME_DIR",
    "/run/fnos-tape-staging-cleanup-runtime",
))
STAGING_CLEANUP_STATE_FILE = Path(os.environ.get(
    "TAPE_MONITOR_STAGING_CLEANUP_STATE",
    str(JOBS_DIR / "staging-cleanup.json"),
))
STAGING_CLEANUP_MAX_FILES = 1000
STAGING_CLEANUP_MAX_ENTRIES = 10000
STAGING_CLEANUP_MAX_DEPTH = 32
STAGING_CLEANUP_MAX_PATH_BYTES = 512 * 1024
NSENTER = "/usr/bin/nsenter"
SETPRIV = "/usr/bin/setpriv"
TAPE_NAMESPACE_PROBE = Path(os.environ.get(
    "TAPE_MONITOR_NAMESPACE_PROBE",
    str(APP_DIR / "tape_namespace_probe.py"),
))
PROOF_NAMESPACE_RUNTIME_PATH = Path(os.environ.get(
    "TAPE_MONITOR_PROOF_NAMESPACE_RUNTIME",
    str(APP_DIR / "proof_namespace_runtime.py"),
))
PROOF_NAMESPACE_UNIT_PREFIX = "fnos-tape-proof-ns-"
_DEFAULT_PROOF_HIDDEN_ROOT = (
    Path("/") / APP_DIR.parts[1]
    if APP_DIR.is_absolute() and len(APP_DIR.parts) > 1
    else Path("/")
)
PROOF_HIDDEN_ROOT = Path(os.environ.get(
    "TAPE_MONITOR_PROOF_HIDDEN_ROOT", str(_DEFAULT_PROOF_HIDDEN_ROOT)
))
IMPORT_ROOTS = tuple(
    Path(item.strip())
    for item in os.environ.get("TAPE_MONITOR_IMPORT_ROOTS", "/vol1/1000:/vol2/1000:/vol3/1000").split(os.pathsep)
    if item.strip()
)
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
EXPECTED_DRIVE_SERIAL = os.environ.get("TAPE_MONITOR_EXPECTED_DRIVE_SERIAL", "REPLACE_WITH_DRIVE_SERIAL")
LTFS_SERVICE = os.environ.get("TAPE_MONITOR_LTFS_SERVICE", "fnos-tape-ltfs.service")
MAINTENANCE_FLAG = Path(os.environ.get("TAPE_MONITOR_MAINTENANCE_FLAG", "/run/fnos-tape-monitor.maintenance"))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
STAGING_OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_STAGING_OPERATION_LOCK", "/run/fnos-tape-staging.lock"))
REGISTER_LOCK = Path(os.environ.get("TAPE_MONITOR_REGISTER_LOCK", "/run/fnos-tape-staging-register.lock"))
TAPE_START_LOCK = Path(os.environ.get("TAPE_MONITOR_START_LOCK", "/run/fnos-tape-start.lock"))
ACTIVE_JOB_GRACE_SECONDS = 45
MAX_DELETE_STATE_BYTES = 2 * 1024 * 1024
STAGING_CLEANUP_JOURNAL_MAX_BYTES = 8 * 1024 * 1024
ARCHIVE_STATE_NAME_RE = re.compile(
    r"^(?P<job_id>\d{8}T\d{6}-[0-9a-f]{8})\.state\.json$"
)
ARCHIVE_SPEC_NAME_RE = re.compile(
    r"^(?P<job_id>\d{8}T\d{6}-[0-9a-f]{8})\.spec\.json$"
)
ARCHIVE_AUTO_VERIFY_PHASES = frozenset({
    "pending-auto-verify", "capacity-exhausted-pending-auto-verify",
    "auto-verify-launching", "auto-verifying",
})
ARCHIVE_RECOVERY_PENDING_PHASE = "recovery-pending"
ARCHIVE_RECOVERY_LAUNCH_PHASES = frozenset({
    "recovery-relaunching", "recovery-launch-uncertain",
})
ARCHIVE_PROOF_COMMIT_MAX_RETRIES = 20
ARCHIVE_LEGACY_PROOF_ERROR = "proof namespace schema is invalid"
ARCHIVE_ORCHESTRATION_INTERVAL_SECONDS = 1.0
TASK_LOG_DEFAULT_LIMIT = 50
TASK_LOG_MAX_LIMIT = 200
TASK_LOG_MIN_HISTORY_SCAN = 256
TASK_LOG_MAX_HISTORY_SCAN = 2000
TASK_LOG_MAX_STATE_BYTES = MAX_DELETE_STATE_BYTES
TASK_LOG_MAX_READ_BYTES = 32 * 1024 * 1024
TASK_LOG_RETENTION_DAYS = 30
TASK_LOG_RETENTION_SECONDS = TASK_LOG_RETENTION_DAYS * 24 * 60 * 60
TASK_LOG_HISTORY_SCHEMA_VERSION = 1
TASK_LOG_HISTORY_MAX_BYTES = 64 * 1024
TASK_LOG_MAINTENANCE_INTERVAL_SECONDS = 300.0
TASK_LOG_HISTORY_NAME_RE = re.compile(
    r"^\.task-log-v1-(?P<kind>eject|reload|format|verify|delete|register|batch|import|staging_cleanup|cleaning|maintenance)-(?P<digest>[0-9a-f]{64})\.json$"
)
TAPE_SEARCH_DEFAULT_LIMIT = 100
TAPE_SEARCH_MAX_LIMIT = 100
TAPE_SEARCH_MAX_OFFSET = 10000
TAPE_SEARCH_MAX_QUERY_CHARS = 128
TAPE_SEARCH_MAX_QUERY_BYTES = 512
FAULT_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_FAULT_STATE", "/vol2/1000/APP/tape-monitor/diagnostics/current-fault.json"))


class ArchiveRecoveryDeferred(RuntimeError):
    """The frozen archive is sound, but its exact medium/unit is not ready yet."""


class ArchiveRecoveryManualReview(RuntimeError):
    """The frozen archive authorities conflict and must not be retried automatically."""


class TapeStartLockBusy(RuntimeError):
    """Another process owns the cross-process admission lease."""


class AutoMountUnknownMedia(RuntimeError):
    """The inserted data cartridge is not backed by a trusted catalog sync."""

    def __init__(self, media_serial: str):
        self.media_serial = media_serial
        super().__init__(f"介质 {media_serial} 尚未登记为已知磁带")


CACHE_LOCK = threading.Lock()
CACHE: dict = {"at": 0.0, "data": None, "generation": 0}
STATUS_COLLECTION_LOCK = threading.Lock()
STAGING_LOCK = threading.Lock()
TAPE_BROWSE_LOCK = threading.Lock()
ARCHIVE_START_LOCK = threading.Lock()
ARCHIVE_ORCHESTRATION_LOCK = threading.Lock()
BATCH_START_LOCK = threading.Lock()
BATCH_ORCHESTRATION_LOCK = threading.Lock()
TASK_LOG_LOCK = threading.Lock()
CLEANING_LOG_LOCK = threading.Lock()
TAPE_CONTROL_LOCK = threading.Lock()
DEVICE_PROBE_LOCK = threading.Lock()
AUTO_MOUNT_STATE_LOCK = threading.Lock()
AUTO_MOUNT_STATE: dict = {
    "enabled": AUTO_MOUNT_KNOWN_MEDIA_ENABLED,
    "armed": True,
    "phase": "waiting",
    "known_media": None,
    "media_serial": None,
    "message": "等待插入已知磁带",
    "updated_at": None,
    "retry_after_monotonic": 0.0,
}
FORMAT_PREFLIGHT_LOCK = threading.Lock()
FORMAT_PREFLIGHTS: dict[str, dict] = {}
FORMAT_PREFLIGHT_TTL_SECONDS = 300
DELETE_PREFLIGHT_LOCK = threading.Lock()
DELETE_PREFLIGHTS: dict[str, dict] = {}
DELETE_PREFLIGHT_TTL_SECONDS = 300
STAGING_CLEANUP_PREFLIGHT_LOCK = threading.Lock()
STAGING_CLEANUP_PREFLIGHTS: dict[str, dict] = {}
STAGING_CLEANUP_PREFLIGHT_TTL_SECONDS = 300
MANUAL_REVIEW_PREFLIGHT_LOCK = threading.Lock()
MANUAL_REVIEW_PREFLIGHTS: dict[str, dict] = {}
MANUAL_REVIEW_PREFLIGHT_TTL_SECONDS = 300
STAGING_CLEANUP_SNAPSHOT_LOCK = threading.RLock()
HTTP_SESSION_LOCK = threading.Lock()
HTTP_SESSIONS: dict[str, float] = {}
HTTP_SESSION_TTL_SECONDS = 3600
DELETE_MOUNT_ID_READER = tape_directory_delete.linux_mount_id
DOWNLOAD_TOKEN_LOCK = threading.Lock()
DOWNLOAD_TOKENS: dict[str, dict] = {}
DOWNLOAD_TOKEN_TTL_SECONDS = 60
DOWNLOAD_MOUNT_ID_READER = tape_directory_delete.linux_mount_id
PLAYBACK_TOKEN_LOCK = threading.Lock()
PLAYBACK_TOKENS: dict[str, dict] = {}
PLAYBACK_RELEASE_TOKENS: dict[str, dict] = {}
PLAYBACK_PENDING_LOCK = threading.Lock()
PLAYBACK_PENDING: dict[str, dict] = {}
PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS = max(
    300,
    int(
        os.environ.get(
            "TAPE_MONITOR_PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS",
            str(48 * 3600),
        )
    ),
)
PLAYBACK_TOKEN_TTL_SECONDS = max(
    300,
    PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS,
    int(
        os.environ.get(
            "TAPE_MONITOR_PLAYBACK_TOKEN_TTL_SECONDS",
            str(PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS),
        )
    ),
)
PLAYBACK_ACTIVITY_LOCK = threading.Lock()
PLAYBACK_ACTIVE_REQUESTS = 0
PLAYBACK_LAST_ACTIVITY_MONOTONIC = 0.0
PLAYBACK_ACTIVITY_GRACE_SECONDS = max(
    5.0,
    float(os.environ.get("TAPE_MONITOR_PLAYBACK_ACTIVITY_GRACE_SECONDS", "30")),
)
PLAYBACK_STREAM_LOCK = threading.Lock()
PLAYBACK_STREAM_STATE_LOCK = threading.Lock()
PLAYBACK_WAITING_STREAMS = 0
PLAYBACK_STREAM_ACTIVE = False
PLAYBACK_SOCKET_TIMEOUT_SECONDS = max(
    30.0,
    float(os.environ.get("TAPE_MONITOR_PLAYBACK_SOCKET_TIMEOUT_SECONDS", "300")),
)
PLAYBACK_STREAM_CHUNK_BYTES = max(
    64 * 1024,
    min(
        1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_PLAYBACK_STREAM_CHUNK_BYTES", str(256 * 1024))),
    ),
)
PLAYBACK_OPEN_RANGE_MAX_BYTES = max(
    1024 * 1024,
    min(
        64 * 1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_PLAYBACK_OPEN_RANGE_BYTES", str(8 * 1024 * 1024))),
    ),
)
PLAYBACK_DISC_PREPARE_TIMEOUT_SECONDS = max(
    120.0,
    float(os.environ.get("TAPE_MONITOR_PLAYBACK_DISC_TIMEOUT_SECONDS", "900")),
)
PLAYBACK_DISC_METADATA_MAX_FILE_BYTES = 16 * 1024 * 1024
PLAYBACK_DISC_METADATA_MAX_TOTAL_BYTES = 64 * 1024 * 1024
PLAYBACK_DISC_MAIN_HEAD_BYTES = 1024 * 1024
PLAYBACK_DISC_MAIN_TAIL_BYTES = 2 * 1024 * 1024
PLAYBACK_FIBMAP_IOCTL = 1
PLAYBACK_FIGETBSZ_IOCTL = 2
PLAYBACK_DISC_RUNTIME_ROOT = Path(
    os.environ.get("TAPE_MONITOR_PLAYBACK_DISC_RUNTIME_ROOT", "/run")
)
PLAYBACK_LOSETUP = os.environ.get(
    "TAPE_MONITOR_LOSETUP", shutil.which("losetup") or "/usr/sbin/losetup"
)
PLAYBACK_MOUNT = os.environ.get(
    "TAPE_MONITOR_MOUNT", shutil.which("mount") or "/usr/bin/mount"
)
PLAYBACK_UMOUNT = os.environ.get(
    "TAPE_MONITOR_UMOUNT", shutil.which("umount") or "/usr/bin/umount"
)
PLAYBACK_PREPARE_BYTES = max(
    64 * 1024,
    min(
        8 * 1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_PLAYBACK_PREPARE_BYTES", str(2 * 1024 * 1024))),
    ),
)
PLAYBACK_INFUSE_ISO_HEAD_BYTES = max(
    2 * 1024 * 1024,
    min(
        64 * 1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_INFUSE_ISO_HEAD_BYTES", str(48 * 1024 * 1024))),
    ),
)
PLAYBACK_INFUSE_ISO_TAIL_BYTES = max(
    1024 * 1024,
    min(
        16 * 1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_INFUSE_ISO_TAIL_BYTES", str(8 * 1024 * 1024))),
    ),
)
PLAYBACK_INFUSE_ISO_READY_BYTES = max(
    64 * 1024,
    min(
        4 * 1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_INFUSE_ISO_READY_BYTES", str(1024 * 1024))),
    ),
)
PLAYBACK_MEMORY_CACHE_MAX_BYTES = max(
    16 * 1024 * 1024,
    min(
        512 * 1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_PLAYBACK_MEMORY_BYTES", str(128 * 1024 * 1024))),
    ),
)
PLAYBACK_SMALL_RANGE_CACHE_BYTES = max(
    64 * 1024,
    min(
        16 * 1024 * 1024,
        int(os.environ.get("TAPE_MONITOR_PLAYBACK_SMALL_RANGE_BYTES", str(8 * 1024 * 1024))),
    ),
)
PLAYBACK_DISK_CACHE_ENABLED = os.environ.get(
    "TAPE_MONITOR_PLAYBACK_DISK_CACHE", "0"
).strip().lower() not in {"0", "false", "no", "off"}
PLAYBACK_DISK_CACHE_REQUIRED = os.environ.get(
    "TAPE_MONITOR_PLAYBACK_DISK_CACHE_REQUIRED", "0"
).strip().lower() not in {"0", "false", "no", "off"}
PLAYBACK_DISK_CACHE_DIR = Path(os.environ.get(
    "TAPE_MONITOR_PLAYBACK_CACHE_DIR",
    str(APP_DIR / "playback-cache"),
))
PLAYBACK_DISK_CACHE_IDLE_SECONDS = max(
    30.0,
    float(os.environ.get("TAPE_MONITOR_PLAYBACK_CACHE_IDLE_SECONDS", "21600")),
)
PLAYBACK_DISK_CACHE_CHUNK_BYTES = max(
    1024 * 1024,
    min(
        64 * 1024 * 1024,
        int(os.environ.get(
            "TAPE_MONITOR_PLAYBACK_CACHE_CHUNK_BYTES",
            str(8 * 1024 * 1024),
        )),
    ),
)
PLAYBACK_DISK_CACHE_SEEK_THRESHOLD_BYTES = max(
    PLAYBACK_DISK_CACHE_CHUNK_BYTES,
    int(os.environ.get(
        "TAPE_MONITOR_PLAYBACK_CACHE_SEEK_THRESHOLD_BYTES",
        str(64 * 1024 * 1024),
    )),
)
PLAYBACK_DISK_CACHE_MAX_BYTES = max(
    1024 * 1024 * 1024,
    int(os.environ.get(
        "TAPE_MONITOR_PLAYBACK_CACHE_MAX_BYTES",
        str(512 * 1024**3),
    )),
)
PLAYBACK_DISK_CACHE_RESERVE_BYTES = max(
    1024 * 1024 * 1024,
    int(os.environ.get(
        "TAPE_MONITOR_PLAYBACK_CACHE_RESERVE_BYTES",
        str(20 * 1024**3),
    )),
)
WEB_TRANSCODE_ENABLED = os.environ.get(
    "TAPE_MONITOR_WEB_TRANSCODE", "1"
).strip().lower() not in {"0", "false", "no", "off"}
WEB_TRANSCODE_FFMPEG = Path(os.environ.get(
    "TAPE_MONITOR_WEB_TRANSCODE_FFMPEG",
    shutil.which("ffmpeg") or "/usr/bin/ffmpeg",
))
WEB_TRANSCODE_FFPROBE = Path(os.environ.get(
    "TAPE_MONITOR_WEB_TRANSCODE_FFPROBE",
    shutil.which("ffprobe") or "/usr/bin/ffprobe",
))
WEB_TRANSCODE_IDLE_SECONDS = max(
    60.0,
    float(os.environ.get("TAPE_MONITOR_WEB_TRANSCODE_IDLE_SECONDS", "1800")),
)
WEB_TRANSCODE_MAX_SECONDS = max(
    300.0,
    float(os.environ.get(
        "TAPE_MONITOR_WEB_TRANSCODE_MAX_SECONDS",
        str(48 * 3600),
    )),
)
WEB_TRANSCODE_PUBLIC_VIDEO_BITRATE = min(
    6_200_000,
    max(
        1_000_000,
        int(os.environ.get(
            "TAPE_MONITOR_PUBLIC_VIDEO_BITRATE", "6200000"
        )),
    ),
)
WEB_TRANSCODE_PUBLIC_AUDIO_BITRATE = min(
    320_000,
    max(
        64_000,
        int(os.environ.get(
            "TAPE_MONITOR_PUBLIC_AUDIO_BITRATE", "320000"
        )),
    ),
)
WEB_TRANSCODE_PUBLIC_TOTAL_LIMIT = 8_000_000
WEB_TRANSCODE_PUBLIC_OVERHEAD_FACTOR = 1.12
WEB_TRANSCODE_PUBLIC_ESTIMATED_TOTAL_BITRATE = math.ceil(
    (
        WEB_TRANSCODE_PUBLIC_VIDEO_BITRATE
        + WEB_TRANSCODE_PUBLIC_AUDIO_BITRATE
    )
    * WEB_TRANSCODE_PUBLIC_OVERHEAD_FACTOR
)
WEB_TRANSCODE_LAN_VIDEO_BITRATE = min(
    16_000_000,
    max(
        WEB_TRANSCODE_PUBLIC_VIDEO_BITRATE,
        int(os.environ.get("TAPE_MONITOR_LAN_VIDEO_BITRATE", "12000000")),
    ),
)
WEB_TRANSCODE_LAN_AUDIO_BITRATE = min(
    320_000,
    max(
        WEB_TRANSCODE_PUBLIC_AUDIO_BITRATE,
        int(os.environ.get("TAPE_MONITOR_LAN_AUDIO_BITRATE", "256000")),
    ),
)
WEB_TRANSCODE_SEGMENT_SECONDS = 4
WEB_TRANSCODE_LAN_REMUX_AUDIO_BITRATE = 320_000
WEB_TRANSCODE_LAN_REMUX_VIDEO_CODECS = frozenset({"h264", "hevc"})
WEB_TRANSCODE_LOG_TAIL_BYTES = 128 * 1024
WEB_TRANSCODE_LOG_TAIL_CHARS = 1600
WEB_TRANSCODE_SESSION_LOCK = threading.Lock()
WEB_TRANSCODE_CURRENT = None
WEB_TRANSCODE_ASSET_PATTERN = re.compile(
    r"/api/tape/transcode/([0-9a-f]{32})/"
    r"(index\.m3u8|init\.mp4|segment-[0-9]{8}\.(?:ts|m4s))"
)
PLAYBACK_MEMORY_CACHE_LOCK = threading.Lock()
PLAYBACK_MEMORY_CACHE: OrderedDict[tuple[str, int, int], bytes] = OrderedDict()
PLAYBACK_MEMORY_CACHE_BYTES = 0
PLAYBACK_DISC_PREPARED_LOCK = threading.Lock()
PLAYBACK_DISC_PREPARED: OrderedDict[str, dict] = OrderedDict()
PLAYBACK_DISK_CACHE_MANAGER_LOCK = threading.Lock()
PLAYBACK_DISK_CACHE_SESSION: PlaybackDiskCacheSession | None = None
PLAYBACK_LOCAL_HOSTS = frozenset(
    item.strip().lower().rstrip(".")
    for item in os.environ.get(
        "TAPE_MONITOR_PLAYBACK_LOCAL_HOSTS", "localhost,fnos,fnos.local"
    ).split(",")
    if item.strip()
)
PLAYBACK_PRIVATE_NETWORKS = tuple(
    ipaddress.ip_network(item)
    for item in (
        "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8",
        "fc00::/7", "fe80::/10", "::1/128",
    )
)
PLAYBACK_MEDIA_EXTENSIONS = frozenset({
    ".3gp", ".avi", ".asf", ".divx", ".flv", ".img", ".iso", ".m2ts",
    ".m4v", ".mkv", ".mov", ".mp4", ".mpeg", ".mpg", ".mts", ".mxf",
    ".ogm", ".ogv", ".ts", ".vob", ".webm", ".wmv",
})
PLAYBACK_CONTENT_TYPES = {
    ".m2ts": "video/mp2t",
    ".mkv": "video/x-matroska",
    ".mts": "video/mp2t",
    ".ogm": "video/ogg",
    ".ts": "video/mp2t",
}


def playback_address_is_lan(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    return any(address in network for network in PLAYBACK_PRIVATE_NETWORKS)


def _mount_namespace_worker_argv(namespace_pid: int, worker: Path, *arguments: object) -> list[str]:
    """Enter a pre-hardened proof namespace, then irreversibly drop capabilities."""
    if type(namespace_pid) is not int or namespace_pid <= 1:
        raise ValueError("proof namespace PID is invalid")
    return [
        NSENTER,
        f"--mount=/proc/{namespace_pid}/ns/mnt",
        SETPRIV,
        "--bounding-set=-all",
        "--inh-caps=-all",
        "--ambient-caps=-all",
        "--no-new-privs",
        "/usr/bin/python3",
        str(worker),
        *(str(argument) for argument in arguments),
    ]


def run(args: list[str], timeout: float = COMMAND_TIMEOUT) -> dict:
    started = time.monotonic()
    try:
        p = subprocess.run(
            args,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            timeout=timeout,
            check=False,
        )
        return {
            "ok": p.returncode == 0,
            "returncode": p.returncode,
            "timed_out": False,
            "duration_ms": round((time.monotonic() - started) * 1000),
            "output": p.stdout.strip()[-12000:],
        }
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout or ""
        if isinstance(out, bytes):
            out = out.decode(errors="replace")
        return {
            "ok": False,
            "returncode": 124,
            "timed_out": True,
            "duration_ms": round((time.monotonic() - started) * 1000),
            "output": (out.strip() + "\n命令超时，已终止").strip(),
        }
    except FileNotFoundError:
        return {
            "ok": False,
            "returncode": 127,
            "timed_out": False,
            "duration_ms": round((time.monotonic() - started) * 1000),
            "output": f"命令不存在：{args[0]}",
        }


def _proof_namespace_unit(mount_session_id: str) -> str:
    if not isinstance(mount_session_id, str) or not re.fullmatch(r"[0-9a-f]{64}", mount_session_id):
        raise RuntimeError("当前挂载会话身份无效")
    return f"{PROOF_NAMESPACE_UNIT_PREFIX}{mount_session_id}.service"


def _proc_start_time(pid: int) -> int:
    payload = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    fields = payload.rsplit(")", 1)
    if len(fields) != 2:
        raise RuntimeError("proof namespace PID 状态无效")
    parts = fields[1].strip().split()
    if len(parts) < 20 or not parts[19].isdigit():
        raise RuntimeError("proof namespace PID 启动身份无效")
    return int(parts[19])


def _systemctl_show_fields(unit: str, properties: tuple[str, ...]) -> dict | None:
    command = ["systemctl", "show", unit]
    for name in properties:
        command.extend(("-p", name))
    command.append("--no-pager")
    result = run(command, timeout=5)
    if not result["ok"]:
        return None
    fields: dict[str, str] = {}
    for line in result["output"].split("\n") if result["output"] else ():
        if not line or "=" not in line:
            raise RuntimeError("systemd unit property output is malformed")
        key, value = line.split("=", 1)
        if key not in properties or key in fields:
            raise RuntimeError("systemd unit property output is ambiguous")
        fields[key] = value.strip()
    if set(fields) != set(properties):
        raise RuntimeError("systemd unit properties are incomplete")
    return fields


def _keeper_process_snapshot(pid: int, unit: str) -> dict:
    start_time = _proc_start_time(pid)
    command_line = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    if command_line[:2] != [b"/usr/bin/sleep", b"infinity"] or any(command_line[2:]):
        raise RuntimeError("proof namespace keeper PID command identity is invalid")
    namespace = os.stat(f"/proc/{pid}/ns/mnt", follow_symlinks=True)
    cgroups = Path(f"/proc/{pid}/cgroup").read_text(encoding="utf-8").splitlines()
    if not any(line.rsplit(":", 1)[-1].rstrip("/").endswith("/" + unit) for line in cgroups):
        raise RuntimeError("proof namespace keeper PID is outside the expected cgroup")
    return {
        "pid_start_time": start_time,
        "mount_namespace_dev": int(namespace.st_dev),
        "mount_namespace_ino": int(namespace.st_ino),
    }


def _proof_namespace_policy(fields: dict) -> dict:
    return proof_namespace_runtime.policy_payload(
        fields,
        TAPE_MOUNT_DIR,
        (STAGING_DIR, JOBS_DIR, CHECKSUM_DIR, OPERATION_LOCK, STAGING_OPERATION_LOCK),
        LTFS_SERVICE,
        APP_DIR,
        PROOF_HIDDEN_ROOT,
    )


def _proof_namespace_paths() -> tuple[Path, ...]:
    return (
        TAPE_MOUNT_DIR,
        STAGING_DIR,
        JOBS_DIR,
        CHECKSUM_DIR,
        OPERATION_LOCK,
        STAGING_OPERATION_LOCK,
    )


@contextmanager
def _proof_namespace_path_leases():
    leases = []
    try:
        for path in _proof_namespace_paths():
            leases.append(proof_namespace_runtime.PathBindingLease(path))
        frozen = tuple(leases)
        proof_namespace_runtime.require_physically_disjoint(frozen[0], frozen[1:])
        for lease in leases:
            lease.require_live()
        yield frozen
    finally:
        for lease in leases:
            lease.close()


def _proof_namespace_path_snapshot(pid: int) -> tuple[list[dict], str]:
    command = _mount_namespace_worker_argv(
        pid,
        PROOF_NAMESPACE_RUNTIME_PATH,
        "--path-bindings",
        *[str(path) for path in _proof_namespace_paths()],
    )
    result = run(command, timeout=10)
    if not result["ok"]:
        raise RuntimeError("proof namespace path-binding probe failed")
    try:
        payload = json.loads(result["output"])
    except (TypeError, json.JSONDecodeError) as exc:
        raise RuntimeError("proof namespace path-binding output is invalid") from exc
    if type(payload) is not dict or set(payload) != {"bindings", "sha256"}:
        raise RuntimeError("proof namespace path-binding schema is invalid")
    bindings = proof_namespace_runtime.strict_path_bindings_payload(
        payload["bindings"], _proof_namespace_paths()
    )
    digest = proof_namespace_runtime.path_bindings_payload_sha256(bindings)
    if not staging_cleanup.SHA256_RE.fullmatch(str(payload["sha256"])) or payload["sha256"] != digest:
        raise RuntimeError("proof namespace path-binding digest is invalid")
    return bindings, digest


def _proof_namespace_status(
    mount_session_id: str,
    *,
    host_leases: tuple[proof_namespace_runtime.PathBindingLease, ...] | None = None,
) -> dict | None:
    unit = _proof_namespace_unit(mount_session_id)
    load_state = _systemctl_show_fields(unit, ("LoadState",))
    if load_state["LoadState"] == "not-found":
        return None
    if load_state["LoadState"] != "loaded":
        raise RuntimeError("proof namespace keeper load state is invalid")
    keeper_properties = (
        "LoadState", "ActiveState", "SubState", "MainPID", "InvocationID",
        "ControlGroup", "ExecStart", "NoNewPrivileges", "PrivateTmp",
        "PrivateDevices", "ProtectHome", "ProtectSystem", "ReadOnlyPaths",
        "ReadWritePaths", "BindReadOnlyPaths", "TemporaryFileSystem",
        "ProtectKernelTunables", "ProtectKernelModules",
        "ProtectControlGroups", "RestrictSUIDSGID", "LockPersonality",
        "MemoryDenyWriteExecute", "RestrictAddressFamilies", "CapabilityBoundingSet",
        "AmbientCapabilities", "BindsTo", "After",
    )
    ltfs_properties = ("LoadState", "ActiveState", "SubState", "MainPID", "InvocationID")
    first_fields = _systemctl_show_fields(unit, keeper_properties)
    if first_fields is None:
        return None
    if first_fields.get("ActiveState") != "active":
        return None
    if (
        first_fields.get("LoadState") != "loaded"
        or first_fields.get("SubState") != "running"
        or not first_fields.get("MainPID", "").isdigit()
        or not staging_cleanup.INVOCATION_ID_RE.fullmatch(first_fields.get("InvocationID", ""))
    ):
        raise RuntimeError("proof namespace keeper state is invalid")
    pid = int(first_fields["MainPID"])
    if pid <= 1:
        raise RuntimeError("proof namespace keeper PID 无效")
    policy = _proof_namespace_policy(first_fields)
    first_ltfs = _systemctl_show_fields(LTFS_SERVICE, ltfs_properties)
    if first_ltfs is None or (
        first_ltfs.get("LoadState") != "loaded"
        or first_ltfs.get("ActiveState") != "active"
        or first_ltfs.get("SubState") != "running"
        or not staging_cleanup.INVOCATION_ID_RE.fullmatch(first_ltfs.get("InvocationID", ""))
    ):
        raise RuntimeError("LTFS service identity is not live")
    try:
        if not hasattr(os, "pidfd_open"):
            raise RuntimeError("pidfd is required for proof namespace attestation")
        pidfd = os.pidfd_open(pid, 0)
        try:
            first_process = _keeper_process_snapshot(pid, unit)
            second_fields = _systemctl_show_fields(unit, keeper_properties)
            second_ltfs = _systemctl_show_fields(LTFS_SERVICE, ltfs_properties)
            second_process = _keeper_process_snapshot(pid, unit)
            poller = select.poll()
            poller.register(pidfd, select.POLLIN | select.POLLHUP | select.POLLERR)
            if poller.poll(0):
                raise RuntimeError("proof namespace keeper exited during attestation")
        finally:
            os.close(pidfd)
    except (FileNotFoundError, ProcessLookupError, OSError) as exc:
        raise RuntimeError("proof namespace keeper PID is no longer live") from exc
    if second_fields != first_fields or second_ltfs != first_ltfs or second_process != first_process:
        raise RuntimeError("proof namespace keeper identity changed during attestation")
    boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip().lower()
    if not staging_cleanup.BOOT_ID_RE.fullmatch(boot_id):
        raise RuntimeError("kernel boot identity is invalid")
    namespace_bindings, namespace_digest = _proof_namespace_path_snapshot(pid)
    if host_leases is not None:
        host_bindings = proof_namespace_runtime.path_bindings_payload(host_leases)
        if len(host_bindings) != len(namespace_bindings):
            raise RuntimeError("proof namespace authority list changed during launch")
        for host_binding, namespace_binding in zip(host_bindings, namespace_bindings, strict=True):
            if (
                host_binding["path"] != namespace_binding["path"]
                or host_binding["chain"][-1] != namespace_binding["chain"][-1]
            ):
                raise RuntimeError("proof namespace authority object changed during launch")
    descriptor = {
        "schema_version": 2,
        "unit": unit,
        "keeper_invocation_id": first_fields["InvocationID"],
        "keeper_main_pid": pid,
        "keeper_pid_start_time_ticks": first_process["pid_start_time"],
        "mount_namespace_dev": first_process["mount_namespace_dev"],
        "mount_namespace_ino": first_process["mount_namespace_ino"],
        "boot_id": boot_id,
        "ltfs_unit": LTFS_SERVICE,
        "ltfs_invocation_id": first_ltfs["InvocationID"],
        "mount_session_id": mount_session_id,
        "policy_sha256": hashlib.sha256(
            json.dumps(policy, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest(),
        "path_bindings_sha256": namespace_digest,
    }
    return staging_cleanup.strict_proof_namespace(descriptor, mount_session_id)


def _transient_unit_absence_proven(unit: str) -> bool:
    if not re.fullmatch(r"fnos-tape-[a-z0-9._-]{8,120}\.service", unit):
        return False
    shown = run(
        [
            "systemctl", "show", unit, "--no-pager",
            "-p", "LoadState", "-p", "ActiveState", "-p", "SubState", "-p", "MainPID",
        ],
        timeout=5,
    )
    if not shown["ok"]:
        return False
    fields = {}
    for line in shown["output"].split("\n") if shown["output"] else ():
        if not line or line.count("=") != 1:
            return False
        key, value = line.split("=", 1)
        if key not in {"LoadState", "ActiveState", "SubState", "MainPID"} or key in fields:
            return False
        fields[key] = value
    if fields != {
        "LoadState": "not-found",
        "ActiveState": "inactive",
        "SubState": "dead",
        "MainPID": "0",
    }:
        return False
    jobs = run(["systemctl", "list-jobs", "--plain", "--no-legend", "--no-pager"], timeout=5)
    if not jobs["ok"]:
        return False
    output = jobs["output"]
    if not output:
        return True
    for line in output.split("\n"):
        if not line:
            return False
        fields = re.split(r"[ \t]+", line)
        if len(fields) != 4 or not re.fullmatch(r"[0-9]+", fields[0]):
            return False
        if fields[1] == unit:
            return False
    return True


def ensure_proof_namespace(mount_session_id: str, *, create: bool) -> dict:
    proof_namespace_runtime.require_proof_namespace_writable_ownership(
        APP_DIR,
        STAGING_DIR,
        (JOBS_DIR, CHECKSUM_DIR),
        effective_uid=os.geteuid(),
        effective_gid=os.getegid(),
    )
    current = _proof_namespace_status(mount_session_id)
    if current is not None:
        return current
    if not create:
        raise RuntimeError("完整回读证明对应的受限 namespace 已失效，请重新完整回读")
    unit = _proof_namespace_unit(mount_session_id)
    for lock_path in (OPERATION_LOCK, STAGING_OPERATION_LOCK):
        if not lock_path.is_absolute():
            raise RuntimeError("proof namespace lock path is not absolute")
        lock_path.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
        fd = os.open(
            lock_path,
            os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
            0o660,
        )
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_mode & stat.S_IWOTH:
                raise RuntimeError("proof namespace lock file is unsafe")
        finally:
            os.close(fd)
    with _proof_namespace_path_leases() as leases:
        mount_path, writable_paths = proof_namespace_runtime.require_disjoint_tape_writable_paths(
            TAPE_MOUNT_DIR,
            (STAGING_DIR, JOBS_DIR, CHECKSUM_DIR, OPERATION_LOCK, STAGING_OPERATION_LOCK),
        )
        app_path, hidden_path = proof_namespace_runtime.require_hidden_volume_layout(
            APP_DIR, PROOF_HIDDEN_ROOT, mount_path, writable_paths
        )
        writable = " ".join(
            os.path.abspath(os.fspath(path))
            for path in (STAGING_DIR, JOBS_DIR, CHECKSUM_DIR, OPERATION_LOCK, STAGING_OPERATION_LOCK)
        )
        command = [
            "systemd-run", f"--unit={unit.removesuffix('.service')}", "--collect",
            "--property=Type=exec", "--property=NoNewPrivileges=yes",
            "--property=PrivateTmp=yes", "--property=PrivateDevices=yes",
            "--property=ProtectHome=yes", "--property=ProtectSystem=strict",
            f"--property=ReadOnlyPaths=/run {os.path.abspath(os.fspath(TAPE_MOUNT_DIR))}",
            f"--property=ReadWritePaths={writable}",
            f"--property=BindReadOnlyPaths={app_path}",
            f"--property=TemporaryFileSystem={hidden_path}:ro,size=1M,mode=0711",
            "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
            "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
            "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
            "--property=RestrictAddressFamilies=AF_UNIX",
            "--property=CapabilityBoundingSet=", "--property=AmbientCapabilities=",
            f"--property=BindsTo={LTFS_SERVICE}", f"--property=After={LTFS_SERVICE}",
            "/usr/bin/sleep", "infinity",
        ]
        launched = run(command, timeout=10)
        if not launched["ok"]:
            run(["systemctl", "stop", unit], timeout=10)
            for _ in range(40):
                if _transient_unit_absence_proven(unit):
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError(
                    "受限 proof namespace 启动结果不确定，无法证明 exact unit 已停止"
                )
            raise RuntimeError("无法建立受限 proof namespace")
        try:
            for lease in leases:
                lease.require_live()
            current = _proof_namespace_status(mount_session_id, host_leases=leases)
            if current is None:
                raise RuntimeError("受限 proof namespace 启动后未保持活动")
            for lease in leases:
                lease.require_live()
            return current
        except BaseException:
            run(["systemctl", "stop", unit], timeout=10)
            raise


def proof_namespace_target_context(namespace: dict, tape_path: str) -> dict:
    current = ensure_proof_namespace(str(namespace.get("mount_session_id") or ""), create=False)
    frozen = staging_cleanup.strict_proof_namespace(namespace, current["mount_session_id"])
    if current != frozen:
        raise RuntimeError("proof namespace keeper 身份发生变化")
    result = run(
        _mount_namespace_worker_argv(current["keeper_main_pid"], TAPE_NAMESPACE_PROBE, TAPE_MOUNT_DIR, tape_path),
        timeout=10,
    )
    if not result["ok"]:
        raise RuntimeError("proof namespace 当前挂载上下文验证失败")
    try:
        payload = json.loads(result["output"])
    except (TypeError, json.JSONDecodeError) as exc:
        raise RuntimeError("proof namespace 当前挂载上下文输出无效") from exc
    if not isinstance(payload, dict) or set(payload) != {
        "namespace_dev", "namespace_ino", "root_mount_id", "target_mount_id", "mount_root_identity",
        "target_identity", "mount_read_only", "privileges_dropped",
    }:
        raise RuntimeError("proof namespace 当前挂载上下文 schema 无效")
    if (
        payload.get("namespace_dev") != current["mount_namespace_dev"]
        or payload.get("namespace_ino") != current["mount_namespace_ino"]
        or payload.get("mount_read_only") is not True
        or payload.get("privileges_dropped") is not True
        or type(payload.get("root_mount_id")) is not int
        or type(payload.get("target_mount_id")) is not int
        or payload["root_mount_id"] <= 0
        or payload["target_mount_id"] != payload["root_mount_id"]
    ):
        raise RuntimeError("proof namespace 当前挂载身份不一致")
    staging_cleanup.StrictIdentity.from_mapping(payload["mount_root_identity"])
    target_identity = staging_cleanup.StrictIdentity.from_mapping(payload["target_identity"])
    if not target_identity.regular_single_link():
        raise RuntimeError("proof namespace 磁带目标身份无效")
    after = ensure_proof_namespace(current["mount_session_id"], create=False)
    if after != current:
        raise RuntimeError("proof namespace keeper 在挂载探测期间发生变化")
    return payload


def read_text(path: str) -> str:
    try:
        return Path(path).read_text(errors="replace").strip()
    except OSError:
        return ""


def parse_field(text: str, label: str) -> str:
    m = re.search(rf"^\s*{re.escape(label)}\s*:\s*(.+?)\s*$", text, re.M | re.I)
    return m.group(1).strip() if m else ""


def _nonnegative_mam_integer(value: str, *, maximum: int = 1_000_000) -> int | None:
    """Parse a bounded decimal/hex MAM counter without accepting booleans or signs."""
    raw = str(value or "").strip()
    match = re.search(r"(?<![A-Za-z0-9])(?:0x[0-9a-f]+|[0-9]+)(?![A-Za-z0-9])", raw, re.I)
    if match is None:
        return None
    token = match.group(0)
    try:
        parsed = int(token, 16 if token.lower().startswith("0x") else 10)
    except ValueError:
        return None
    return parsed if 0 <= parsed <= maximum else None


def _cleaning_mam_text(text: str, label: str, maximum: int) -> str:
    value = unicodedata.normalize("NFC", parse_field(text, label))
    value = re.sub(r"[\x00-\x1f\x7f]+", " ", value).strip()
    return value[:maximum]


def parse_cleaning_mam(text: str) -> dict:
    """Return the safe, standard cleaning-cartridge MAM fields we can verify."""
    medium_type = _nonnegative_mam_integer(parse_field(text, "Medium type"), maximum=255)
    # An empty IBM drive can expose the previous cartridge's cached MAM.  Only
    # publish identity/life fields when this MAM itself says it is a cleaner.
    if medium_type != 1:
        return {}

    details: dict = {"cleaning_media_type": "LTO 清洁带"}
    serial = _cleaning_mam_text(text, "Medium serial number", 64)
    try:
        serial = tape_catalog.safe_media_serial(serial)
    except ValueError:
        serial = ""
    if serial:
        details["media_serial"] = serial

    for label, field, maximum in (
        ("Medium manufacturer", "cleaning_manufacturer", 64),
        ("Medium manufacture date", "cleaning_manufacture_date", 32),
        ("Barcode", "cleaning_barcode", 64),
    ):
        value = _cleaning_mam_text(text, label, maximum)
        if value:
            details[field] = value

    used = _nonnegative_mam_integer(parse_field(text, "Load count"))
    permitted = _nonnegative_mam_integer(parse_field(text, "Medium type information"))
    if used is not None:
        details["cleaning_used_count"] = used
    if permitted is not None and permitted > 0:
        details["cleaning_max_uses"] = permitted
        if used is not None:
            details["cleaning_remaining_count"] = max(0, permitted - used)
            details["cleaning_remaining_estimated"] = True
            details["cleaning_estimated_exhausted"] = used >= permitted
    return details


def detect_devices(lsscsi_output: str) -> tuple[str, str, str]:
    explicit = configured_devices()
    if explicit is not None:
        return explicit
    ibm_rewind = next(
        (
            str(path)
            for path in sorted(Path("/dev").glob("IBMtape[0-9]*"))
            if re.fullmatch(r"/dev/IBMtape\d+", str(path))
        ),
        "",
    )
    for line in lsscsi_output.splitlines():
        if re.search(r"\btape\b", line, re.I):
            devs = re.findall(r"/dev/\S+", line)
            sg_dev = next((x for x in devs if re.fullmatch(r"/dev/sg\d+", x)), "/dev/sg0")
            if ibm_rewind:
                ibm_norewind = f"{ibm_rewind}n"
                return ibm_rewind, ibm_norewind, sg_dev
            st_dev = next((x for x in devs if re.fullmatch(r"/dev/st\d+", x)), "/dev/st0")
            nst_dev = st_dev.replace("/dev/st", "/dev/nst")
            return st_dev, nst_dev, sg_dev
    if ibm_rewind:
        return ibm_rewind, f"{ibm_rewind}n", "/dev/sg0"
    return "/dev/st0", "/dev/nst0", "/dev/sg0"


def parse_tapealert(text: str) -> list[str]:
    flags: list[str] = []
    for line in text.splitlines():
        low = line.lower()
        named = re.match(r"^\s*([^:]+):\s*(-?\d+)\s*$", line)
        if named is not None:
            name, value = named.group(1).strip(), int(named.group(2))
            if value and not name.lower().startswith("reserved"):
                flags.append(f"{name}: {value}")
        elif "flag" in low and any(token in low for token in ["set", "active", "= 1", ": 1"]):
            if not any(token in low for token in ["not set", "inactive", "= 0", ": 0"]):
                flags.append(line.strip())
    return flags[:30]


def recent_kernel_events() -> list[str]:
    result = run(["journalctl", "-k", "-n", "350", "--no-pager", "-o", "short-iso"], timeout=4)
    keys = ("ult3580", "mpt2sas", "mpt3sas", "scsi tape", " st0", " sg0", "ibmtape", "lin_tape", "pfo", "sense key", "tapealert")
    lines = [line for line in result["output"].splitlines() if any(k in line.lower() for k in keys)]
    return lines[-60:]


def ltfs_service_activity() -> dict:
    result = run(
        ["systemctl", "show", LTFS_SERVICE, "-p", "ActiveState", "-p", "SubState", "--no-pager"],
        timeout=4,
    )
    fields = {}
    for line in result["output"].splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            fields[key] = value.strip().lower()
    active = fields.get("ActiveState", "unknown")
    sub = fields.get("SubState", "unknown")
    transitioning = active in {"activating", "deactivating", "reloading"}
    return {"active": active, "sub": sub, "transitioning": transitioning, "probe": result}


def classify_unmounted_media(
    tur: dict,
    mt: dict,
    medium_type: dict | None = None,
    tapealert: dict | None = None,
) -> tuple[str, str]:
    """Classify a directly probed, unmounted drive without treating load transients as faults."""
    tur_low = str(tur.get("output") or "").lower()
    mt_low = str(mt.get("output") or "").lower()
    medium_type_low = str((medium_type or {}).get("output") or "").lower()
    tapealert_low = str((tapealert or {}).get("output") or "").lower()
    combined = tur_low + "\n" + mt_low + "\n" + medium_type_low + "\n" + tapealert_low
    cleaning_explicit = any(token in combined for token in (
        "cleaning cartridge installed",
        "cleaning medium installed",
        "cleaning tape installed",
        "cleaning cartridge expired",
        "cleaning volume expired",
    )) or bool(re.search(
        r"^\s*(?:cleaning media|expired cleaning media|invalid cleaning tape)\s*:\s*[1-9][0-9]*\s*$",
        tapealert_low,
        re.M,
    ))
    cleaning_mam = bool(re.search(r"medium type\s*:\s*(?:0x)?0*1\b", medium_type_low))
    # Some IBM drives keep returning the previous cartridge's MAM after an
    # unload.  Authoritative empty evidence must therefore win over MAM.
    if "medium not present" in combined or "no medium" in combined or "dr_open" in mt_low:
        return "empty", "请插入磁带"
    if any(token in combined for token in (
        "unit attention",
        "not ready to ready change",
        "medium may have changed",
        "reported luns data has changed",
    )):
        return "inserted", "磁带已插入，等待挂载"
    if tape_reload_worker.reloadable_ready_result(tur):
        return "ejected", "磁带尚未取出，可重新装载"
    if any(token in combined for token in (
        "becoming ready",
        "operation in progress",
        "load in progress",
    )):
        return "loading", "磁带正在准备，请稍候"
    if tur.get("ok"):
        return "ready", "磁带已装载 / Ready"
    if cleaning_explicit:
        return "cleaning", "清洁盘已加载"
    current_media_evidence = bool(re.search(r"\bonline\b", mt_low))
    if cleaning_mam and current_media_evidence:
        return "cleaning", "清洁盘已加载"
    return "not_ready", "设备未就绪"


def collect_status() -> dict:
    generated = datetime.now().astimezone().isoformat(timespec="seconds")
    lsscsi = run(["lsscsi", "-g"], timeout=4)
    st_dev, nst_dev, sg_dev = detect_devices(lsscsi["output"])
    detected = any(re.search(r"\btape\b", line, re.I) for line in lsscsi["output"].splitlines())
    ltfs_mounted = ltfs_is_mounted()
    ltfs_service = ltfs_service_activity()
    ltfs_transitioning = bool(ltfs_service["transitioning"])
    ejecting = eject_job_active()
    maintenance = MAINTENANCE_FLAG.exists() or ejecting or reload_job_active()
    direct_access_blocked = ltfs_mounted or maintenance or ltfs_transitioning
    blocked_reason = (
        "退带任务进行中" if ejecting else
        ("维护操作进行中" if maintenance else
         ("LTFS 挂载任务进行中" if ltfs_transitioning else "LTFS 已挂载"))
    )
    mounted_result = {
        "ok": True,
        "returncode": 0,
        "timed_out": False,
        "duration_ms": 0,
        "output": (
            "挂载任务进行中；状态轮询已暂停直接磁带命令。"
            if ltfs_transitioning else
            f"{blocked_reason}；为避免设备争用，状态轮询已跳过直接磁带命令。"
        ),
    }

    if detected and not direct_access_blocked:
        with DEVICE_PROBE_LOCK:
            # Re-check after acquiring the probe lock: an eject may have queued
            # while this status request was waiting for an earlier probe.
            ltfs_mounted = ltfs_is_mounted()
            ltfs_service = ltfs_service_activity()
            ltfs_transitioning = bool(ltfs_service["transitioning"])
            ejecting = eject_job_active()
            maintenance = MAINTENANCE_FLAG.exists() or ejecting or reload_job_active()
            direct_access_blocked = ltfs_mounted or maintenance or ltfs_transitioning
            blocked_reason = (
                "退带任务进行中" if ejecting else
                ("维护操作进行中" if maintenance else
                 ("LTFS 挂载任务进行中" if ltfs_transitioning else "LTFS 已挂载"))
            )
            mounted_result["output"] = (
                "挂载任务进行中；状态轮询已暂停直接磁带命令。"
                if ltfs_transitioning else
                f"{blocked_reason}；为避免设备争用，状态轮询已跳过直接磁带命令。"
            )
            if direct_access_blocked:
                inquiry = mounted_result.copy()
                tur = mounted_result.copy()
                mt = mounted_result.copy()
                alerts = mounted_result.copy()
                medium_type = mounted_result.copy()
                cleaning_mam = mounted_result.copy()
            else:
                inquiry = run(["sg_inq", sg_dev], timeout=4)
                tur = run(["sg_turs", "-v", "-v", sg_dev], timeout=4)
                mt = run(["mt", "-f", nst_dev, "status"], timeout=5)
                alerts = run(["sg_logs", "-p", "0x2e", sg_dev], timeout=5)
                medium_type = (
                    run(["sg_read_attr", "--readonly", "--filter=0x0408", sg_dev], timeout=4)
                    if not tur["ok"] else
                    {"ok": True, "returncode": 0, "timed_out": False, "duration_ms": 0, "output": "介质已就绪，无需读取清洁盘类型"}
                )
                preliminary_state, _preliminary_label = classify_unmounted_media(
                    tur,
                    mt,
                    medium_type,
                    alerts,
                )
                if preliminary_state == "cleaning":
                    cleaning_mam = run(["sg_read_attr", "--readonly", sg_dev], timeout=6)
                    # Bind the attributes to a second current-media check.  In
                    # particular, reject a cleaner that auto-ejected while its
                    # MAM was being read.
                    confirmed_tur = run(["sg_turs", "-v", "-v", sg_dev], timeout=4)
                    if confirmed_tur["timed_out"]:
                        cleaning_mam = {
                            **cleaning_mam,
                            "ok": False,
                            "output": "清洁带 MAM 读取后无法再次确认当前介质",
                        }
                    else:
                        tur = confirmed_tur
                else:
                    cleaning_mam = {
                        "ok": False,
                        "returncode": 2,
                        "timed_out": False,
                        "duration_ms": 0,
                        "output": "当前介质未被确认是清洁带",
                    }
    elif detected:
        inquiry = mounted_result.copy()
        tur = mounted_result.copy()
        mt = mounted_result.copy()
        alerts = mounted_result.copy()
        medium_type = mounted_result.copy()
        cleaning_mam = mounted_result.copy()
    else:
        missing = {"ok": False, "returncode": 2, "timed_out": False, "duration_ms": 0, "output": "未发现磁带机"}
        inquiry = missing.copy()
        tur = missing.copy()
        mt = missing.copy()
        alerts = missing.copy()
        medium_type = missing.copy()
        cleaning_mam = missing.copy()

    if maintenance:
        media_state = "maintenance"
        media_label = "维护操作中"
    elif ltfs_mounted:
        media_state = "ready"
        media_label = "LTFS 已挂载"
    elif ltfs_transitioning:
        if ltfs_service["active"] == "activating":
            media_state = "mounting"
            media_label = "LTFS 正在挂载"
        else:
            media_state = "unmounting"
            media_label = "LTFS 正在安全卸载"
    elif tur["timed_out"] or mt["timed_out"]:
        media_state = "unresponsive"
        media_label = "设备响应超时"
    else:
        media_state, media_label = classify_unmounted_media(tur, mt, medium_type, alerts)

    active_alerts = parse_tapealert(alerts["output"])
    if media_state == "cleaning":
        # "Cleaning media" is informational while a cleaner is loaded.  A
        # spent/invalid cleaner remains a real warning and is not filtered.
        active_alerts = [
            alert for alert in active_alerts
            if not re.match(r"^cleaning media\s*:", alert, re.I)
        ]
    cleaning_details = (
        parse_cleaning_mam(cleaning_mam["output"])
        if media_state == "cleaning" and cleaning_mam.get("ok")
        else {}
    )
    if media_state == "cleaning":
        tur_low = str(tur.get("output") or "").lower()
        if any(re.match(r"^expired cleaning media\s*:", alert, re.I) for alert in active_alerts) or any(token in tur_low for token in ("cleaning cartridge expired", "cleaning volume expired")):
            cleaning_details["cleaning_expired"] = True
        if any(re.match(r"^invalid cleaning tape\s*:", alert, re.I) for alert in active_alerts):
            cleaning_details["cleaning_invalid"] = True
    modules_text = read_text("/proc/modules")
    lin_tape_loaded = bool(re.search(r"^lin_tape\s", modules_text, re.M))
    required_modules = ("lin_tape", "pfo", "sg", "mpt3sas") if lin_tape_loaded else ("st", "sg", "mpt3sas")
    modules = {name: bool(re.search(rf"^{re.escape(name)}\s", modules_text, re.M)) for name in required_modules}
    driver_mode = "IBM lin_tape" if lin_tape_loaded else "Linux st"
    driver_version = read_text("/sys/module/lin_tape/version") if lin_tape_loaded else "kernel"

    sysfs_device = f"/sys/class/scsi_generic/{Path(sg_dev).name}/device"
    vendor = parse_field(inquiry["output"], "Vendor identification") or read_text(sysfs_device + "/vendor")
    model = parse_field(inquiry["output"], "Product identification") or read_text(sysfs_device + "/model")
    firmware = parse_field(inquiry["output"], "Product revision level") or read_text(sysfs_device + "/rev")
    serial = parse_field(inquiry["output"], "Unit serial number")

    hba_query = run(["lspci", "-nnk"], timeout=4)
    hba_lines: list[str] = []
    source_lines = hba_query["output"].splitlines()
    for i, line in enumerate(source_lines):
        if re.search(r"SCSI storage controller|SAS controller", line, re.I):
            hba_lines = [line]
            for detail in source_lines[i + 1:]:
                if detail and not detail[0].isspace():
                    break
                hba_lines.append(detail)
            break

    nodes = {}
    for node in (st_dev, nst_dev, sg_dev):
        try:
            p = Path(node)
            stat = p.stat()
            nodes[node] = {"exists": True, "mode": oct(stat.st_mode & 0o777), "major": os.major(stat.st_rdev), "minor": os.minor(stat.st_rdev)}
        except OSError:
            nodes[node] = {"exists": False}

    if not detected:
        health, health_label, summary = "critical", "未检测到设备", "请检查供电、SAS线、HBA和磁带机自检状态。"
    elif maintenance:
        health, health_label, summary = "warning", "维护操作中", "Web保持在线；直接磁带命令已暂停，等待维护操作完成。"
    elif ltfs_mounted:
        health, health_label, summary = "healthy", "LTFS 已挂载", "磁带文件系统已挂载；状态轮询不会直接访问磁带设备。"
    elif ltfs_transitioning:
        if ltfs_service["active"] == "activating":
            health, health_label, summary = "warning", "LTFS 挂载中", "挂载任务正在进行；前端保持在线，直接磁带状态探测已暂停。"
        else:
            health, health_label, summary = "warning", "LTFS 卸载中", "正在安全写回索引并卸载；前端保持在线，直接磁带状态探测已暂停。"
    elif tur["timed_out"] or mt["timed_out"]:
        health, health_label, summary = "critical", "设备响应超时", "设备已枚举，但状态命令超时；请检查面板错误码和供电。"
    elif active_alerts:
        health, health_label, summary = "warning", "存在 TapeAlert", f"检测到 {len(active_alerts)} 条活动 TapeAlert。"
    elif media_state == "cleaning" and inquiry["ok"]:
        health, health_label, summary = "healthy", "正常清洁", "检测到清洁盘，磁带机正在执行自动清洁；这是预期维护状态。"
    elif media_state == "empty" and inquiry["ok"]:
        health, health_label, summary = "healthy", "等待磁带", "驱动与 SAS 链路正常，请插入磁带。"
    elif media_state == "ejected" and inquiry["ok"]:
        health, health_label, summary = "healthy", "等待重新装载", "磁带尚未取出，可在磁带内容页点击重新装载。"
    elif media_state in {"inserted", "loading"} and inquiry["ok"]:
        health, health_label, summary = "healthy", "等待挂载", "磁带已插入；完成装载准备后可点击挂载 LTFS。"
    elif media_state == "ready" and inquiry["ok"] and mt["ok"]:
        health, health_label, summary = "healthy", "设备就绪", "磁带已装载，设备状态查询正常。"
    else:
        health, health_label, summary = "warning", "需要检查", "设备已识别，但有状态命令未正常返回。"

    fault_state = None
    try:
        if FAULT_STATE_FILE.is_file():
            candidate = json.loads(FAULT_STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(candidate, dict) and candidate.get("active"):
                fault_state = candidate
    except (OSError, ValueError, TypeError):
        fault_state = {"active": True, "title": "故障状态文件无法读取", "detail": str(FAULT_STATE_FILE)}
    if fault_state and not maintenance:
        health = "critical"
        health_label = str(fault_state.get("title") or "磁带写入故障")
        summary = str(fault_state.get("detail") or "最近一次磁带写入操作失败；在通过写入验证前请勿用于归档。")

    # The drive reports the cartridge identity before LTFS owns the device;
    # after mounting, keep exposing the catalog-bound identity and filesystem
    # capacity so the status bar can describe the current tape without
    # issuing extra SCSI commands while LTFS is active.
    current_media = tape_catalog.get_current_media(CHECKSUM_DIR)
    if not serial.strip() and current_media.get("sg_device") == sg_dev:
        serial = str(current_media.get("drive_serial") or "")
    access = tape_access_policy(current_media if ltfs_mounted else {})
    if ltfs_mounted and access["read_only"] and not fault_state:
        health_label = "LTFS 已只读挂载"
        summary = "只读访问已启用，可浏览、下载和回读；写入、格式化及移除磁带内容已禁用。"
    media_capacity = None
    if ltfs_mounted:
        try:
            usage = shutil.disk_usage(TAPE_MOUNT_DIR)
            media_capacity = {"total": usage.total, "used": usage.used, "free": usage.free}
        except OSError:
            media_capacity = None

    return {
        "generated_at": generated,
        "access": access,
        "health": health,
        "health_label": health_label,
        "summary": summary,
        "device": {
            "detected": detected,
            "vendor": vendor.strip(),
            "model": model.strip(),
            "firmware": firmware.strip(),
            "serial": serial.strip(),
            "st": st_dev,
            "nst": nst_dev,
            "sg": sg_dev,
            "driver_mode": driver_mode,
            "driver_version": driver_version,
            "nodes": nodes,
        },
        "media": {
            "state": media_state,
            "label": media_label,
            "ltfs_mounted": ltfs_mounted,
            "maintenance": maintenance,
            "ltfs_service_active": ltfs_service["active"],
            "ltfs_service_sub": ltfs_service["sub"],
            "ltfs_transitioning": ltfs_transitioning,
            "cleaning": cleaning_details or None,
            "current": current_media or None,
            "capacity": media_capacity,
        },
        "drivers": modules,
        "commands": {"lsscsi": lsscsi, "inquiry": inquiry, "ready": tur, "mt": mt, "tapealert": alerts, "medium_type": medium_type},
        "active_tapealerts": active_alerts,
        "fault": fault_state,
        "hba": hba_lines,
        "kernel_events": recent_kernel_events(),
        "safety": "状态与目录按需读取；LTFS 格式化必须核对物理介质序列号并完成两次不可逆操作确认。",
    }


def status_cache_ttl(data: dict | None) -> int:
    media = data.get("media") if isinstance(data, dict) else None
    if (
        isinstance(media, dict)
        and not media.get("ltfs_mounted")
        and media.get("state") in PREMOUNT_AUTO_DETECT_STATES
    ):
        return min(CACHE_SECONDS, PREMOUNT_CACHE_SECONDS)
    return CACHE_SECONDS


def get_status(force: bool = False) -> dict:
    requested_at = time.monotonic()
    with CACHE_LOCK:
        cache_ttl = status_cache_ttl(CACHE["data"])
        if not force and CACHE["data"] is not None and requested_at - CACHE["at"] < cache_ttl:
            return CACHE["data"]

    # Device collection can wait on DEVICE_PROBE_LOCK.  Never hold CACHE_LOCK
    # across it: mount/control paths take DEVICE_PROBE_LOCK before briefly
    # invalidating the cache, so CACHE -> DEVICE here would invert that order.
    # A separate single-flight lock prevents duplicate device probes while
    # leaving cache invalidation non-blocking.
    with STATUS_COLLECTION_LOCK:
        for _attempt in range(3):
            with CACHE_LOCK:
                cache_ttl = status_cache_ttl(CACHE["data"])
                now = time.monotonic()
                if CACHE["data"] is not None and (
                    CACHE["at"] >= requested_at
                    or (not force and now - CACHE["at"] < cache_ttl)
                ):
                    return CACHE["data"]
                generation = int(CACHE["generation"])
            data = collect_status()
            collected_at = time.monotonic()
            with CACHE_LOCK:
                # A mount transition that invalidated the cache while this
                # snapshot was being collected wins.  Retry from the new
                # generation instead of publishing or returning stale state.
                if int(CACHE["generation"]) != generation:
                    continue
                CACHE["data"] = data
                CACHE["at"] = collected_at
                return data
        raise RuntimeError("设备状态在采集期间持续变化，请稍后重试")


def json_bytes(data: dict) -> bytes:
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()


def safe_upload_name(raw_name: str) -> str:
    name = unicodedata.normalize("NFC", raw_name).strip()
    if not name or name in {".", ".."} or name.startswith("."):
        raise ValueError("文件名不能为空或以点开头")
    if Path(name).name != name or "/" in name or "\\" in name:
        raise ValueError("文件名不能包含路径")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in name):
        raise ValueError("文件名包含控制字符")
    if len(name.encode("utf-8")) > 240:
        raise ValueError("文件名过长")
    return name


def normalize_import_archive_filename(raw_name: object, default_name: str) -> str:
    """Normalize a user-supplied ZIP basename without accepting a path."""
    if raw_name is not None and not isinstance(raw_name, str):
        raise ValueError("压缩后文件名必须是字符串")
    value = unicodedata.normalize("NFC", str(raw_name or "")).strip()
    if not value:
        value = unicodedata.normalize("NFC", str(default_name or "")).strip()
    if "/" in value or "\\" in value or value.endswith((" ", ".")):
        raise ValueError("压缩后文件名不能包含路径或以空格、点结尾")
    if value.casefold().endswith(".zip"):
        value = value[:-4] + ".zip"
    else:
        value += ".zip"
    return safe_upload_name(value)


def normalize_import_compression_level(
    raw_level: object = _IMPORT_COMPRESSION_UNSET,
    import_mode: str = "zip",
) -> str | None:
    """Validate the public ZIP compression profile without silently coercing it."""
    if import_mode not in ("copy", "zip"):
        raise ValueError("导入方式必须是 copy 或 zip")
    if import_mode == "copy":
        if raw_level is not _IMPORT_COMPRESSION_UNSET:
            raise ValueError("仅压缩导入可以指定压缩等级")
        return None
    if raw_level is _IMPORT_COMPRESSION_UNSET:
        # Preserve the behavior of requests and queued specs created before the
        # profile was exposed: Python zipfile used DEFLATE level 6.
        return "standard"
    if type(raw_level) is not str or raw_level not in IMPORT_COMPRESSION_LEVELS:
        raise ValueError("压缩等级必须是 store、fast 或 standard")
    return raw_level


def safe_tape_relative_path(raw_path: str) -> tuple[str, Path]:
    """Resolve a caller-supplied LTFS path without allowing mount escape."""
    value = unicodedata.normalize("NFC", raw_path or "").strip().replace("\\", "/")
    if value.startswith("/") or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValueError("磁带路径无效")
    parts = [part for part in value.split("/") if part not in {"", "."}]
    if any(part == ".." for part in parts):
        raise ValueError("磁带路径不能包含上级目录")
    relative = "/".join(parts)
    root = TAPE_MOUNT_DIR.resolve()
    target = root.joinpath(*parts)
    current = root
    for index, component in enumerate(parts):
        current = current / component
        try:
            info = current.lstat()
        except FileNotFoundError:
            break
        if stat.S_ISLNK(info.st_mode):
            raise ValueError("磁带路径包含符号链接")
        if index < len(parts) - 1 and not stat.S_ISDIR(info.st_mode):
            raise ValueError("磁带路径父项不是目录")
    return relative, target


def ltfs_is_mounted() -> bool:
    try:
        return TAPE_MOUNT_DIR.is_mount()
    except OSError:
        return False


def tape_directory_snapshot(raw_path: str = "") -> dict:
    """List exactly one LTFS directory level; never recurse through tape."""
    relative, target = safe_tape_relative_path(raw_path)
    eject = eject_job_snapshot()
    if eject_job_active(eject):
        raise RuntimeError(f"退带任务 {eject.get('job_id')} 正在运行，目录浏览暂时锁定")
    if ltfs_is_mounted() and (archive_job_active() or verify_job_active() or delete_job_active() or maintenance_job_active()):
        raise RuntimeError("磁带任务运行中，目录浏览暂时锁定以避免磁带来回寻道")
    if not ltfs_is_mounted():
        service = ltfs_service_activity()
        mounting = service["active"] == "activating"
        return {
            "access": tape_access_policy(),
            "mounted": False,
            "state": "mounting" if mounting else "unmounted",
            "mountpoint": str(TAPE_MOUNT_DIR),
            "path": relative,
            "breadcrumbs": [{"name": "磁带根目录", "path": ""}],
            "entries": [],
            "count": 0,
            "truncated": False,
            "message": "LTFS 正在挂载，请稍候" if mounting else "LTFS 尚未挂载",
            "on_demand": True,
        }
    if playback_activity_snapshot().get("active"):
        raise RuntimeError(
            "影片正在播放或连续缓存，目录浏览暂时锁定以避免磁带来回寻道"
        )
    if not target.exists():
        raise FileNotFoundError("磁带目录不存在")
    if not target.is_dir():
        raise NotADirectoryError("目标不是目录")

    with TAPE_BROWSE_LOCK:
        eject = eject_job_snapshot()
        if eject_job_active(eject):
            raise RuntimeError(f"退带任务 {eject.get('job_id')} 正在运行，目录浏览暂时锁定")
        if archive_job_active() or verify_job_active() or delete_job_active() or staging_cleanup_job_active() or maintenance_job_active():
            raise RuntimeError("磁带任务运行中，目录浏览暂时锁定以避免磁带来回寻道")
        entries = []
        for child in target.iterdir():
            if child.name.startswith(".") or child.is_symlink():
                continue
            try:
                stat = child.stat()
                is_dir = child.is_dir()
            except OSError:
                continue
            child_relative = f"{relative}/{child.name}" if relative else child.name
            entries.append({
                "name": child.name,
                "path": child_relative,
                "type": "directory" if is_dir else "file",
                "size": None if is_dir else stat.st_size,
                "modified_at": datetime.fromtimestamp(stat.st_mtime).astimezone().isoformat(timespec="seconds"),
            })
        entries.sort(key=lambda item: (item["type"] != "directory", item["name"].casefold()))
        truncated = len(entries) > TAPE_BROWSE_LIMIT
        entries = entries[:TAPE_BROWSE_LIMIT]
        usage = shutil.disk_usage(TAPE_MOUNT_DIR)

    breadcrumbs = [{"name": "磁带根目录", "path": ""}]
    walked: list[str] = []
    for part in [p for p in relative.split("/") if p]:
        walked.append(part)
        breadcrumbs.append({"name": part, "path": "/".join(walked)})
    current_media = tape_catalog.get_current_media(CHECKSUM_DIR)
    return {
        "access": tape_access_policy(tape_catalog.get_current_media(CHECKSUM_DIR)),
        "mounted": True,
        "state": "mounted",
        "mountpoint": str(TAPE_MOUNT_DIR),
        "media": current_media or None,
        "path": relative,
        "breadcrumbs": breadcrumbs,
        "entries": entries,
        "count": len(entries),
        "truncated": truncated,
        "capacity": {"total": usage.total, "used": usage.used, "free": usage.free},
        "message": "目录按需读取；状态轮询不会扫描磁带内容",
        "on_demand": True,
    }


def atomic_json_file(path: Path, data: dict) -> None:
    controlled = Path(os.path.abspath(os.fspath(path)))
    if sys.platform == "darwin" and len(controlled.parts) > 1 and controlled.parts[1] in {"tmp", "var"}:
        system_alias = Path(os.path.sep) / controlled.parts[1]
        alias_info = os.lstat(system_alias)
        if not stat.S_ISLNK(alias_info.st_mode) or alias_info.st_uid != 0:
            raise RuntimeError("macOS system state path alias is not trusted")
        controlled = Path(os.path.realpath(system_alias)).joinpath(*controlled.parts[2:])
    if controlled.name in {"", ".", ".."}:
        raise RuntimeError("state file path is invalid")
    tape_catalog.durable_mkdir(controlled.parent)
    payload = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    with proof_namespace_runtime.PathBindingLease(controlled.parent) as parent_lease:
        parent_fd = parent_lease.fileno()
        parent_info = os.fstat(parent_fd)
        if (
            not stat.S_ISDIR(parent_info.st_mode)
            or parent_info.st_uid not in {0, os.geteuid()}
            or parent_info.st_mode & 0o022
        ):
            raise RuntimeError("state directory authority is not trusted")
        try:
            existing = os.stat(controlled.name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            existing = None
        if existing is not None and (
            not stat.S_ISREG(existing.st_mode)
            or existing.st_nlink != 1
            or existing.st_uid not in {0, os.geteuid()}
            or existing.st_mode & 0o022
        ):
            raise RuntimeError("state file authority is not trusted")
        temp_name = f".{controlled.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
        flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_EXCL
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0)
        )
        descriptor = os.open(temp_name, flags, 0o640, dir_fd=parent_fd)
        published = False
        try:
            offset = 0
            while offset < len(payload):
                written = os.write(descriptor, payload[offset:])
                if written <= 0:
                    raise OSError("state file write made no progress")
                offset += written
            os.fchmod(descriptor, 0o640)
            os.fsync(descriptor)
            parent_lease.require_live()
            os.replace(temp_name, controlled.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            published = True
            os.fsync(parent_fd)
            current = os.stat(controlled.name, dir_fd=parent_fd, follow_symlinks=False)
            frozen = os.fstat(descriptor)
            if (
                not stat.S_ISREG(current.st_mode)
                or current.st_nlink != 1
                or (current.st_dev, current.st_ino) != (frozen.st_dev, frozen.st_ino)
                or current.st_uid not in {0, os.geteuid()}
                or current.st_mode & 0o022
            ):
                raise RuntimeError("published state file authority is not trusted")
            parent_lease.require_live()
        finally:
            if not published:
                try:
                    os.unlink(temp_name, dir_fd=parent_fd)
                except FileNotFoundError:
                    pass
            os.close(descriptor)


def operation_lock_is_free() -> bool:
    try:
        lease = acquire_operation_lock()
        release_operation_lock(lease)
        return True
    except (OSError, RuntimeError):
        return False


def acquire_operation_lock() -> tape_catalog.FileLockLease:
    lease = tape_catalog.FileLockLease(OPERATION_LOCK, mode=0o660)
    try:
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        lease.require_live()
        return lease
    except (OSError, RuntimeError) as exc:
        lease.close()
        raise RuntimeError("另一个磁带操作正在运行") from exc


def release_operation_lock(lease: tape_catalog.FileLockLease) -> None:
    try:
        lease.require_live()
    finally:
        try:
            fcntl.flock(lease.fileno(), fcntl.LOCK_UN)
        finally:
            lease.close()


@contextmanager
def operation_lock():
    lease = acquire_operation_lock()
    try:
        yield lease
    finally:
        release_operation_lock(lease)


def staging_operation_lock_is_free() -> bool:
    try:
        with staging_operation_lock():
            pass
        return True
    except (OSError, RuntimeError):
        return False


@contextmanager
def staging_operation_lock(*, wait_seconds: float = 0):
    with tape_catalog.FileLockLease(STAGING_OPERATION_LOCK, mode=0o660) as lease:
        try:
            deadline = time.monotonic() + wait_seconds
            while True:
                try:
                    fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
            lease.require_live()
        except (OSError, RuntimeError) as exc:
            raise RuntimeError("另一个暂存区写入或文件夹导入任务正在运行") from exc
        try:
            yield lease
        finally:
            lease.require_live()
            fcntl.flock(lease.fileno(), fcntl.LOCK_UN)


@contextmanager
def tape_start_lock():
    """Serialize job admission across independently running monitor processes."""
    with tape_catalog.FileLockLease(TAPE_START_LOCK, mode=0o660) as lease:
        try:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            lease.require_live()
        except (OSError, RuntimeError) as exc:
            raise TapeStartLockBusy("另一个磁带或暂存任务正在启动") from exc
        try:
            yield lease
        finally:
            lease.require_live()
            fcntl.flock(lease.fileno(), fcntl.LOCK_UN)


@contextmanager
def tape_playback_lock():
    """Hold a shared lifecycle lease so cached Range replies can run in parallel.

    Destructive and state-changing tape jobs use the exclusive ``tape_start_lock``.
    Playback requests share this lease, while ``PLAYBACK_STREAM_LOCK`` still
    guarantees that only one request can read the physical tape at a time.
    """
    with tape_catalog.FileLockLease(TAPE_START_LOCK, mode=0o660) as lease:
        try:
            fcntl.flock(lease.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            lease.require_live()
        except (OSError, RuntimeError) as exc:
            raise TapeStartLockBusy("另一个磁带或暂存任务正在启动") from exc
        try:
            yield lease
        finally:
            lease.require_live()
            fcntl.flock(lease.fileno(), fcntl.LOCK_UN)


def active_defined_tapealerts(text: str) -> list[dict]:
    active = []
    for line in text.splitlines():
        match = re.match(r"^\s*([^:]+):\s*(-?\d+)\s*$", line)
        if not match:
            continue
        name, value = match.group(1).strip(), int(match.group(2))
        if value and not name.lower().startswith("reserved"):
            active.append({"name": name, "value": value})
    return active


def inspect_media_identity() -> dict:
    """Read stable cartridge identity before LTFS owns the SCSI device."""
    if ltfs_is_mounted():
        raise RuntimeError("LTFS 已挂载，不能直接读取介质身份")
    service = ltfs_service_activity()
    if service["active"] in {"active", "activating", "reloading", "deactivating"}:
        raise RuntimeError(f"LTFS 服务仍处于 {service['active']} 状态")
    lsscsi = run(["lsscsi", "-g"], timeout=8)
    if not lsscsi["ok"] or not any(re.search(r"\btape\b", line, re.I) for line in lsscsi["output"].splitlines()):
        raise RuntimeError("未检测到磁带机")
    _st, _nst, sg_dev = detect_devices(lsscsi["output"])
    ready = run(["sg_turs", "-v", sg_dev], timeout=12)
    if not ready["ok"]:
        raise RuntimeError("磁带尚未 Ready：" + (ready["output"] or f"rc={ready['returncode']}"))
    inquiry = run(["sg_inq", sg_dev], timeout=12)
    actual_drive = parse_field(inquiry["output"], "Unit serial number") if inquiry["ok"] else ""
    if actual_drive != EXPECTED_DRIVE_SERIAL:
        raise RuntimeError(f"磁带机身份不一致：实际 {actual_drive or 'unknown'}")
    mam = run(["sg_read_attr", sg_dev], timeout=30)
    if not mam["ok"]:
        raise RuntimeError("无法读取介质 MAM：" + mam["output"])
    volume = run(["sg_logs", "-p", "0x17", sg_dev], timeout=30)
    if not volume["ok"]:
        raise RuntimeError("无法读取卷统计：" + volume["output"])
    media_serial = parse_field(mam["output"], "Medium serial number")
    media_serial = tape_catalog.safe_media_serial(media_serial)
    barcode = parse_field(mam["output"], "Barcode")
    tape_serial = re.sub(r"[^A-Za-z0-9]", "", barcode or media_serial).upper()[:6]
    health: dict = {}
    for labels, key in (
        (("Medium manufacture date", "Manufacture date"), "manufacture_date"),
        (("Load count", "Medium load count"), "load_count"),
        (("Total bytes written", "Total bytes written in medium"), "total_bytes_written"),
        (("Total bytes read", "Total bytes read from medium"), "total_bytes_read"),
    ):
        value = next((parse_field(mam["output"], label) for label in labels if parse_field(mam["output"], label)), "")
        if value:
            health[key] = value
    health["tapealert"] = active_defined_tapealerts(run(["sg_logs", "-p", "0x2e", sg_dev], timeout=30)["output"])
    health["source"] = "MAM/SCSI"
    media = {
        "media_serial": media_serial,
        "tape_serial": tape_serial,
        "barcode": barcode,
        "volume_name": parse_field(mam["output"], "User medium text label"),
        "application_name": parse_field(mam["output"], "Application name"),
        "application_version": parse_field(mam["output"], "Application version"),
        "write_protect": parse_field(volume["output"], "Write protect"),
        "worm": parse_field(volume["output"], "WORM"),
        "volume_personality": parse_field(volume["output"], "Volume personality"),
        "health": health,
        "drive_serial": EXPECTED_DRIVE_SERIAL,
        "sg_device": sg_dev,
        "present": True,
        "mounted": False,
        "identified_at": datetime.now().astimezone().isoformat(timespec="seconds"),
    }
    return media


def _current_ltfs_mount_session_guard(media_serial: str) -> dict:
    """Freeze evidence that changes on LTFS activation, not on normal writes."""
    serial = tape_catalog.safe_media_serial(media_serial)
    properties = ("LoadState", "ActiveState", "SubState", "MainPID", "InvocationID")
    first = _systemctl_show_fields(LTFS_SERVICE, properties)
    if first is None or (
        first.get("LoadState") != "loaded"
        or first.get("ActiveState") != "active"
        or first.get("SubState") != "running"
        or not str(first.get("MainPID") or "").isdigit()
        or not staging_cleanup.INVOCATION_ID_RE.fullmatch(
            str(first.get("InvocationID") or "")
        )
    ):
        raise RuntimeError("LTFS 服务身份不是稳定运行状态")
    pid = int(first["MainPID"])
    if pid <= 1:
        raise RuntimeError("LTFS 服务 PID 身份无效")
    root_flags = (
        os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    root_fd = os.open(TAPE_MOUNT_DIR, root_flags)
    try:
        root = os.fstat(root_fd)
        if not stat.S_ISDIR(root.st_mode):
            raise RuntimeError("LTFS 挂载根不是目录")
        pid_start = _proc_start_time(pid)
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(
            encoding="ascii"
        ).strip().lower()
        second = _systemctl_show_fields(LTFS_SERVICE, properties)
        if second != first or _proc_start_time(pid) != pid_start:
            raise RuntimeError("LTFS 服务身份在会话确认期间发生变化")
        guard = {
            "schema_version": staging_cleanup.MOUNT_SESSION_GUARD_VERSION,
            "media_serial": serial,
            "boot_id": boot_id,
            "ltfs_unit": LTFS_SERVICE,
            "ltfs_invocation_id": first["InvocationID"],
            "ltfs_main_pid": pid,
            "ltfs_pid_start_time_ticks": pid_start,
            "mount_root_dev": int(root.st_dev),
            "mount_root_ino": int(root.st_ino),
            "mount_root_mode": int(root.st_mode),
        }
        return staging_cleanup.strict_mount_session_guard(guard)
    finally:
        os.close(root_fd)


def _migrate_legacy_mount_session_guard(media: dict, guard: dict) -> str:
    """Keep a live legacy proof session only after its keeper is re-attested."""
    session_id = str(media.get("mount_session_id") or "")
    if not staging_cleanup.SHA256_RE.fullmatch(session_id):
        raise RuntimeError("旧版 LTFS 挂载会话身份无效，请安全卸载后重新挂载")
    namespace = _proof_namespace_status(session_id)
    if namespace is None or (
        namespace.get("mount_session_id") != session_id
        or namespace.get("boot_id") != guard["boot_id"]
        or namespace.get("ltfs_unit") != guard["ltfs_unit"]
        or namespace.get("ltfs_invocation_id") != guard["ltfs_invocation_id"]
    ):
        raise RuntimeError("旧版 LTFS 挂载会话缺少当前证明，请安全卸载后重新挂载")
    return session_id


def mounted_media_identity() -> dict:
    if not ltfs_is_mounted():
        raise RuntimeError("LTFS 尚未挂载")
    media = tape_catalog.get_current_media(CHECKSUM_DIR)
    if not media.get("media_serial") or media.get("present") is False:
        raise RuntimeError("当前 LTFS 缺少已绑定的物理介质序列号，请安全卸载后从 Web 重新挂载")
    guard = _current_ltfs_mount_session_guard(str(media["media_serial"]))
    stored_guard = media.get("mount_session_guard")
    stored_session = media.get("mount_session_id")
    migration = False
    if stored_guard is not None:
        try:
            frozen_guard = staging_cleanup.strict_mount_session_guard(stored_guard)
        except (TypeError, ValueError) as exc:
            raise RuntimeError("已保存的 LTFS 挂载会话 guard 无效") from exc
        if frozen_guard != guard:
            raise RuntimeError(
                "LTFS 挂载代际已变化："
                f"expected invocation={frozen_guard['ltfs_invocation_id']}，"
                f"observed invocation={guard['ltfs_invocation_id']}；请从 Web 重新挂载"
            )
        session_id = str(stored_session or "")
        if not staging_cleanup.SHA256_RE.fullmatch(session_id):
            raise RuntimeError("已保存的 LTFS 挂载会话 ID 无效")
    elif stored_session is not None and stored_session != "":
        session_id = _migrate_legacy_mount_session_guard(media, guard)
        migration = True
    else:
        session_id = staging_cleanup.stable_mount_session_id(guard)
    media.update({
        "mounted": True,
        "present": True,
        "mount_session_id": session_id,
        "mount_session_guard": guard,
        "mount_session_source": (
            "legacy-proof-migration-v2"
            if migration
            else media.get("mount_session_source") or "stable-ltfs-invocation-v2"
        ),
    })
    if migration:
        media["mount_session_guard_migrated_at"] = datetime.now().astimezone().isoformat(
            timespec="seconds"
        )
    tape_catalog.set_current_media(media, CHECKSUM_DIR)
    return media


def inspect_format_candidate() -> dict:
    if ltfs_is_mounted():
        raise RuntimeError("LTFS 已挂载，请先安全卸载")
    service = run(["systemctl", "is-active", LTFS_SERVICE], timeout=8)
    service_state = (service["output"] or "").strip().lower()
    if service_state in {"active", "activating", "reloading", "deactivating"}:
        raise RuntimeError(f"LTFS 服务仍处于 {service_state} 状态")
    if not FORMAT_WORKER.is_file():
        raise RuntimeError("格式化 worker 不存在")

    lsscsi = run(["lsscsi", "-g"], timeout=8)
    if not lsscsi["ok"]:
        raise RuntimeError("无法识别磁带机：" + lsscsi["output"])
    if not any(re.search(r"\btape\b", line, re.I) for line in lsscsi["output"].splitlines()):
        raise RuntimeError("未检测到磁带机")
    _st, nst_dev, sg_dev = detect_devices(lsscsi["output"])
    expected_nodes = configured_devices() or ("/dev/st0", "/dev/nst0", "/dev/sg4")
    if (nst_dev, sg_dev) != expected_nodes[1:]:
        raise RuntimeError(f"磁带设备节点不符合固定配置：{nst_dev} / {sg_dev}")
    ready = run(["sg_turs", "-v", sg_dev], timeout=12)
    if not ready["ok"]:
        raise RuntimeError("磁带尚未 Ready：" + (ready["output"] or f"rc={ready['returncode']}"))
    for device in (sg_dev, nst_dev):
        inquiry = run(["sg_inq", device], timeout=12)
        actual = parse_field(inquiry["output"], "Unit serial number") if inquiry["ok"] else ""
        if actual != EXPECTED_DRIVE_SERIAL:
            raise RuntimeError(f"磁带机身份不一致：{device} 实际 {actual or 'unknown'}")

    mam = run(["sg_read_attr", sg_dev], timeout=20)
    if not mam["ok"]:
        raise RuntimeError("无法读取介质 MAM：" + mam["output"])
    media_serial = parse_field(mam["output"], "Medium serial number")
    if not re.fullmatch(r"[A-Za-z0-9._-]{6,64}", media_serial):
        raise RuntimeError("无法取得可信的介质物理序列号")

    volume = run(["sg_logs", "-p", "0x17", sg_dev], timeout=20)
    if not volume["ok"]:
        raise RuntimeError("无法读取卷统计：" + volume["output"])
    write_protect = parse_field(volume["output"], "Write protect")
    worm = parse_field(volume["output"], "WORM")
    personality = parse_field(volume["output"], "Volume personality")
    generation_match = re.search(r"Ultrium-(\d+)", personality, re.I)
    generation = int(generation_match.group(1)) if generation_match else None
    if write_protect != "0":
        raise RuntimeError("磁带处于写保护状态")
    if worm != "0":
        raise RuntimeError("WORM 磁带不能格式化")
    if generation not in {5, 6}:
        raise RuntimeError(f"不支持当前磁带代际：{personality or 'unknown'}")
    used_text = parse_field(volume["output"], "Total used native capacity [MB]")
    if not used_text.isdigit():
        raise RuntimeError("卷统计缺少可信的已用容量")

    alerts = run(["sg_logs", "-p", "0x2e", sg_dev], timeout=20)
    if not alerts["ok"]:
        raise RuntimeError("无法读取 TapeAlert：" + alerts["output"])
    active_alerts = active_defined_tapealerts(alerts["output"])
    if active_alerts:
        raise RuntimeError(f"当前存在活动 TapeAlert：{active_alerts}")

    def mam_field(label: str, limit: int = 96) -> str:
        return re.sub(r"[\x00-\x1f\x7f]+", " ", parse_field(mam["output"], label)).strip()[:limit]

    identity = " ".join(filter(None, [
        mam_field("Application vendor", 32),
        mam_field("Application name", 48),
        mam_field("Application version", 32),
    ]))
    barcode = mam_field("Barcode", 64)
    label = mam_field("User medium text label")
    pool = mam_field("Media pool")
    detail = "；".join(filter(None, [identity, f"条码 {barcode}" if barcode else "", f"标签 {label}" if label else "", f"媒体池 {pool}" if pool else ""]))
    return {
        "drive_serial": EXPECTED_DRIVE_SERIAL,
        "media_serial": media_serial,
        "barcode": barcode,
        "media_generation": generation,
        "used_native_capacity_mb": int(used_text),
        "legacy_identity": detail,
        "confirmation_phrase": "确认清空",
        "warning": (f"检测到既有介质身份：{detail}。" if detail else "") + "继续会永久清空磁带全部内容。",
    }


def _is_archive_state_path(state_path: Path) -> bool:
    return bool(
        os.path.abspath(os.fspath(state_path.parent)) == os.path.abspath(os.fspath(JOBS_DIR))
        and ARCHIVE_STATE_NAME_RE.fullmatch(state_path.name)
    )


def _persist_archive_recovery_pending(data: dict, state_path: Path) -> dict:
    """Make a crashed writable archive durable, visible and task-blocking."""
    if not _is_archive_state_path(state_path):
        raise ValueError("归档恢复状态路径无效")
    pending = dict(data)
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    pending.update({
        "status": "queued",
        "phase": ARCHIVE_RECOVERY_PENDING_PHASE,
        "interrupted_phase": data.get("interrupted_phase") or data.get("phase"),
        "recovery_pending_at": data.get("recovery_pending_at") or stamp,
        "updated_at": stamp,
        "requires_manual_review": False,
        "message": "归档写入曾中断，正在等待原介质与冻结任务条件恢复",
    })
    pending.pop("failed_at", None)
    pending.pop("error", None)
    atomic_json_file(state_path, pending)
    return pending


def reconcile_active_job(data: dict, state_path: Path) -> dict:
    if data.get("status") not in {"queued", "running"}:
        return data
    archive_state = _is_archive_state_path(state_path)
    if (
        archive_state
        and data.get("status") == "queued"
        and data.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
        and "recovery_attempt" not in data
    ):
        # Environmental admission (same physical medium/session, unit absence,
        # source identities) is retried by the archive orchestrator.  Keeping
        # this state queued prevents a newer job from hiding the orphan.
        return data
    stamp = data.get("updated_at") or data.get("created_at")
    try:
        age = (datetime.now().astimezone() - datetime.fromisoformat(str(stamp))).total_seconds()
    except (TypeError, ValueError):
        return data
    if age < ACTIVE_JOB_GRACE_SECONDS:
        return data
    unit = str(data.get("unit") or "")
    if unit:
        unit_state = run(["systemctl", "is-active", unit], timeout=3)["output"].strip()
        if unit_state in {"active", "activating", "reloading", "deactivating"}:
            return data
    # A stuck worker can still hold its operation flock even if the launcher is unhealthy.
    # Never rewrite active state until the matching resource lock is demonstrably free.
    lock_is_free = (register_operation_lock_is_free if state_path == REGISTER_STATE_FILE and data.get("staging_only") is True
                    else staging_operation_lock_is_free if state_path == IMPORT_STATE_FILE else operation_lock_is_free)
    if not lock_is_free():
        return data
    if archive_state and data.get("phase") == "launch-uncertain":
        if not _transient_unit_absence_proven(unit):
            return data
        stamp = datetime.now().astimezone().isoformat(timespec="seconds")
        launch_failed = dict(data)
        launch_failed.update({
            "status": "failed",
            "phase": "launch-failed",
            "failed_at": stamp,
            "updated_at": stamp,
            "requires_manual_review": False,
            "error": "归档 worker 启动结果已收敛：exact transient unit 不存在且操作锁已释放",
        })
        launch_failed.pop("message", None)
        atomic_json_file(state_path, launch_failed)
        return launch_failed
    if (
        archive_state
        and data.get("recovery_attempt") == 1
        and data.get("phase") in ARCHIVE_RECOVERY_LAUNCH_PHASES
        and not _transient_unit_absence_proven(unit)
    ):
        # systemd-run can return before the transient unit becomes active.  Do
        # not turn that uncertain activation window into a second recovery.
        return data
    interrupted = dict(data)
    if archive_state and data.get("recovery_attempt") != 1:
        interrupted = _persist_archive_recovery_pending(interrupted, state_path)
    else:
        stamp = datetime.now().astimezone().isoformat(timespec="seconds")
        interrupted.update({
            "status": "failed",
            "phase": "recovery-manual-review" if archive_state else "worker-interrupted",
            "interrupted_phase": data.get("phase"),
            "failed_at": stamp,
            "updated_at": stamp,
            "requires_manual_review": bool(archive_state),
            "error": (
                "一次性归档恢复 worker 再次中断，需要人工复核"
                if archive_state
                else "后台任务已中断；systemd unit 不再运行，对应操作锁已释放。"
            ),
        })
        atomic_json_file(state_path, interrupted)
    if state_path == EJECT_STATE_FILE and MAINTENANCE_FLAG.exists():
        try:
            marker = json.loads(MAINTENANCE_FLAG.read_text(encoding="utf-8"))
            if marker.get("job_id") == data.get("job_id"):
                MAINTENANCE_FLAG.unlink(missing_ok=True)
        except (OSError, ValueError, json.JSONDecodeError):
            pass
    return interrupted


def archive_job_snapshot() -> dict:
    try:
        states = sorted(
            (
                path
                for path in JOBS_DIR.iterdir()
                if ARCHIVE_STATE_NAME_RE.fullmatch(path.name)
            ),
            key=lambda path: path.stat().st_mtime,
            reverse=True,
        )
    except OSError:
        states = []
    terminal = None
    active_states = []
    recovery_blockers = []
    for state_path in states:
        try:
            data = json.loads(state_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                if (
                    data.get("status") == "failed"
                    and data.get("phase") == "worker-interrupted"
                    and "recovery_attempt" not in data
                ):
                    data = _persist_archive_recovery_pending(data, state_path)
                # The writable archive worker intentionally exits after publishing
                # this durable hand-off.  A separate read-only namespace worker now
                # owns the job, so the old archive unit becoming inactive is not an
                # interrupted-worker signal.
                if (
                    data.get("status") == "running"
                    and data.get("phase") in ARCHIVE_AUTO_VERIFY_PHASES
                ):
                    reconciled = data
                else:
                    reconciled = reconcile_active_job(data, state_path)
                if (
                    reconciled.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
                    or reconciled.get("requires_manual_review") is True
                ):
                    recovery_blockers.append(reconciled)
                elif reconciled.get("status") in {"queued", "running"}:
                    active_states.append(reconciled)
                elif terminal is None:
                    terminal = reconciled
        except (OSError, ValueError, json.JSONDecodeError):
            continue
    if recovery_blockers:
        return recovery_blockers[0]
    if active_states:
        return active_states[0]
    return terminal or {"status": "none", "job_id": None, "results": []}


def archive_job_active(job: dict | None = None) -> bool:
    current = job or archive_job_snapshot()
    return bool(
        current.get("status") in {"queued", "running"}
        or current.get("requires_manual_review") is True
    )


def eject_job_snapshot() -> dict:
    try:
        data = json.loads(EJECT_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return reconcile_active_job(data, EJECT_STATE_FILE)
    except (OSError, ValueError, json.JSONDecodeError):
        pass
    return {"status": "none", "job_id": None}


def eject_job_active(job: dict | None = None) -> bool:
    return (job or eject_job_snapshot()).get("status") in {"queued", "running"}


def reload_job_snapshot() -> dict:
    try:
        data = json.loads(RELOAD_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return reconcile_active_job(data, RELOAD_STATE_FILE)
    except (OSError, ValueError, json.JSONDecodeError):
        pass
    return {"status": "none", "job_id": None}


def reload_job_active(job: dict | None = None) -> bool:
    return (job or reload_job_snapshot()).get("status") in {"queued", "running"}


def _blocked_maintenance_state() -> dict:
    return {
        "status": "failed",
        "job_id": None,
        "phase": "state-validation-failed",
        "requires_manual_review": True,
        "error": "回带任务状态无法安全读取，已阻止后续磁带操作",
    }


def maintenance_job_snapshot() -> dict:
    """Read and validate the single persisted physical retension task."""
    if os.path.abspath(os.fspath(MAINTENANCE_STATE_FILE.parent)) != os.path.abspath(os.fspath(JOBS_DIR)):
        return _blocked_maintenance_state()
    try:
        data = _read_trusted_json_file(MAINTENANCE_STATE_FILE, maximum=MAX_DELETE_STATE_BYTES)
    except FileNotFoundError:
        return {"status": "none", "job_id": None, "requires_manual_review": False}
    except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return _blocked_maintenance_state()
    status = data.get("status")
    phase = data.get("phase")
    allowed = {
        "queued": {"queued", "launch-uncertain", "waiting-for-operation-lock"},
        "running": {"validating", "traveling", "retensioning"},
        "passed": {"completed"},
        "failed": {"operation-lock-busy", "preflight-failed", "retensioning", "failed", "launch-failed", "worker-interrupted", "state-validation-failed"},
    }
    job_id = data.get("job_id")
    unit = data.get("unit")
    if (
        not isinstance(status, str) or status not in allowed
        or not isinstance(phase, str) or phase not in allowed[status]
        or not isinstance(job_id, str) or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id)
        or not isinstance(unit, str) or unit != f"fnos-tape-maintenance-{job_id.lower()}.service"
        or not isinstance(data.get("media_serial"), str)
        or not isinstance(data.get("updated_at"), str) or not data["updated_at"]
        or not isinstance(data.get("requires_manual_review", False), bool)
    ):
        return _blocked_maintenance_state()
    try:
        tape_catalog.safe_media_serial(data["media_serial"])
    except ValueError:
        return _blocked_maintenance_state()
    if status in {"queued", "running", "passed"} and data.get("requires_manual_review") is True:
        return _blocked_maintenance_state()
    if status == "queued" and phase == "launch-uncertain":
        try:
            age = (datetime.now().astimezone() - datetime.fromisoformat(data["updated_at"])).total_seconds()
        except (TypeError, ValueError):
            return _blocked_maintenance_state()
        if age >= ACTIVE_JOB_GRACE_SECONDS and not _transient_unit_absence_proven(unit):
            return data
    return reconcile_active_job(data, MAINTENANCE_STATE_FILE)


def maintenance_job_active(job: dict | None = None) -> bool:
    current = job or maintenance_job_snapshot()
    return bool(
        current.get("status") in {"queued", "running"}
        or current.get("requires_manual_review") is True
    )


def format_job_snapshot() -> dict:
    try:
        data = json.loads(FORMAT_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return reconcile_active_job(data, FORMAT_STATE_FILE)
    except (OSError, ValueError, json.JSONDecodeError):
        pass
    return {"status": "none", "job_id": None, "format_started": False, "requires_manual_review": False}


def format_job_active(job: dict | None = None) -> bool:
    return (job or format_job_snapshot()).get("status") in {"queued", "running"}


def named_job_snapshot(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return reconcile_active_job(data, path)
    except (OSError, ValueError, json.JSONDecodeError):
        pass
    return {"status": "none", "job_id": None}


def _blocked_delete_state() -> dict:
    return {
        "status": "failed",
        "job_id": None,
        "phase": "state-validation-failed",
        "requires_manual_review": True,
        "destructive_window_entered": False,
        "error": "删除任务状态无法安全读取，已阻止后续磁带操作",
    }


def _safe_delete_state_snapshot(path: Path) -> dict:
    if os.path.abspath(os.fspath(path.parent)) != os.path.abspath(os.fspath(JOBS_DIR)):
        return _blocked_delete_state()
    if not re.fullmatch(r"[A-Za-z0-9._-]+", path.name):
        return _blocked_delete_state()
    directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        directory_fd = os.open(JOBS_DIR, directory_flags)
    except OSError:
        return _blocked_delete_state()
    try:
        flags = (
            os.O_RDONLY
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        try:
            fd = os.open(path.name, flags, dir_fd=directory_fd)
        except FileNotFoundError:
            return {"status": "none", "job_id": None}
        except OSError:
            return _blocked_delete_state()
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return _blocked_delete_state()
            if int(info.st_nlink) != 1:
                return _blocked_delete_state()
            if hasattr(os, "geteuid") and int(info.st_uid) != int(os.geteuid()):
                return _blocked_delete_state()
            if stat.S_IMODE(info.st_mode) not in {0o600, 0o640}:
                return _blocked_delete_state()
            if int(info.st_size) > MAX_DELETE_STATE_BYTES:
                return _blocked_delete_state()
            payload = os.read(fd, MAX_DELETE_STATE_BYTES + 1)
            if len(payload) > MAX_DELETE_STATE_BYTES or os.read(fd, 1):
                return _blocked_delete_state()
        finally:
            os.close(fd)
    finally:
        os.close(directory_fd)
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _blocked_delete_state()
    if not isinstance(data, dict):
        return _blocked_delete_state()
    allowed_phases = {
        "queued": {"queued", "waiting-for-operation-lock"},
        "running": {
            "revalidating-target", "deleting-index-entries",
            "committing-ltfs-index", "reconciling-catalog",
        },
        "passed": {"completed"},
        "failed": {
            "launch-failed", "operation-lock-busy", "preflight-failed",
            "failed-after-mutation", "worker-interrupted", "recovered-before-mutation",
        },
        "error": {"startup-validation"},
    }
    status_value = data.get("status")
    job_id = data.get("job_id")
    if type(status_value) is not str or status_value not in allowed_phases:
        return _blocked_delete_state()
    if type(job_id) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        return _blocked_delete_state()
    if type(data.get("target_type")) is not str or data.get("target_type") not in {"file", "directory"}:
        return _blocked_delete_state()
    if type(data.get("requires_manual_review")) is not bool:
        return _blocked_delete_state()
    if type(data.get("destructive_window_entered")) is not bool:
        return _blocked_delete_state()
    phase = data.get("phase")
    if type(phase) is not str or phase not in allowed_phases[status_value]:
        return _blocked_delete_state()
    if type(data.get("unit")) is not str or not re.fullmatch(r"fnos-tape-delete-[a-z0-9._-]{8,100}\.service", data["unit"]):
        return _blocked_delete_state()
    if type(data.get("updated_at")) is not str or not data["updated_at"]:
        return _blocked_delete_state()
    for key in ("file_count", "directory_count", "logical_bytes", "completed_files"):
        if key in data and (type(data[key]) is not int or data[key] < 0):
            return _blocked_delete_state()
    destructive = data["destructive_window_entered"]
    manual_review = data["requires_manual_review"]
    if status_value == "queued" and (destructive or manual_review):
        return _blocked_delete_state()
    if status_value == "running":
        post_mutation = phase in {"deleting-index-entries", "committing-ltfs-index", "reconciling-catalog"}
        if destructive != post_mutation or manual_review != post_mutation:
            return _blocked_delete_state()
    if status_value == "passed" and (phase != "completed" or not destructive or manual_review or type(data.get("completed_at")) is not str):
        return _blocked_delete_state()
    if status_value == "failed":
        if phase in {"operation-lock-busy", "preflight-failed"} and (destructive or manual_review):
            return _blocked_delete_state()
        if phase == "launch-failed" and destructive:
            return _blocked_delete_state()
        if phase == "failed-after-mutation" and (not destructive or not manual_review):
            return _blocked_delete_state()
        if phase == "recovered-before-mutation":
            recovery = data.get("recovery")
            required_recovery_keys = {
                "original_state_sha256", "spec_sha256", "snapshot_tree_digest",
                "snapshot_manifest_records", "current_manifest_records",
                "quarantine_entries", "reason", "recovered_at",
            }
            if destructive or manual_review or not isinstance(recovery, dict) or set(recovery) != required_recovery_keys:
                return _blocked_delete_state()
            for key in ("original_state_sha256", "spec_sha256", "snapshot_tree_digest"):
                if type(recovery.get(key)) is not str or not re.fullmatch(r"[0-9a-f]{64}", recovery[key]):
                    return _blocked_delete_state()
            if recovery["snapshot_tree_digest"] != data.get("tree_digest"):
                return _blocked_delete_state()
            snapshot_records = recovery.get("snapshot_manifest_records")
            current_records = recovery.get("current_manifest_records")
            if type(snapshot_records) is not int or snapshot_records < 1 or current_records != snapshot_records:
                return _blocked_delete_state()
            if recovery.get("quarantine_entries") != 0:
                return _blocked_delete_state()
            if recovery.get("reason") != "renameat2-noreplace-unsupported-before-first-mutation":
                return _blocked_delete_state()
            if type(recovery.get("recovered_at")) is not str or not recovery["recovered_at"]:
                return _blocked_delete_state()
        if phase == "worker-interrupted" and manual_review != destructive:
            return _blocked_delete_state()
    if status_value == "error" and (phase != "startup-validation" or not destructive or not manual_review):
        return _blocked_delete_state()
    if destructive and status_value not in {"running", "passed"} and not manual_review:
        return _blocked_delete_state()
    return reconcile_active_job(data, path)


def _blocked_verify_state() -> dict:
    return {
        "status": "failed",
        "job_id": None,
        "phase": "state-validation-failed",
        "requires_manual_review": True,
        "error": "回读校验状态无法安全读取，已阻止后续任务",
    }


def _verify_binding_journal_pending(job_id: str) -> bool:
    if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        raise RuntimeError("verification journal job id is invalid")
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    directory_fd = os.open(JOBS_DIR, directory_flags)
    descriptor = None
    try:
        name = f"{job_id}.verify-binding.json"
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        try:
            descriptor = os.open(name, flags, dir_fd=directory_fd)
        except FileNotFoundError:
            return False
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid not in {0, os.geteuid()}
            or stat.S_IMODE(info.st_mode) not in {0o600, 0o640}
            or info.st_size > 64 * 1024
        ):
            raise RuntimeError("verification binding journal identity is invalid")
        payload = os.read(descriptor, 64 * 1024 + 1)
        if len(payload) > 64 * 1024 or os.read(descriptor, 1):
            raise RuntimeError("verification binding journal is oversized")
        journal = json.loads(payload.decode("utf-8"))
        required = {
            "journal_version", "job_id", "unit", "media_serial", "tape_path",
            "generation_fingerprint", "cleanup_proof_digest", "cleanup_binding_digest",
            "phase", "created_at", "updated_at",
        }
        if not isinstance(journal, dict) or set(journal) != required:
            raise RuntimeError("verification binding journal schema is invalid")
        if (
            type(journal["journal_version"]) is not int
            or journal["journal_version"] != 1
            or journal["job_id"] != job_id
            or type(journal["unit"]) is not str
            or not re.fullmatch(r"fnos-tape-verify-[a-z0-9._-]{8,100}\.service", journal["unit"])
            or type(journal["media_serial"]) is not str
            or type(journal["tape_path"]) is not str
            or type(journal["generation_fingerprint"]) is not str
            or not staging_cleanup.SHA256_RE.fullmatch(journal["generation_fingerprint"])
            or type(journal["cleanup_proof_digest"]) is not str
            or not staging_cleanup.SHA256_RE.fullmatch(journal["cleanup_proof_digest"])
            or type(journal["cleanup_binding_digest"]) is not str
            or not staging_cleanup.SHA256_RE.fullmatch(journal["cleanup_binding_digest"])
            or journal["phase"] not in {"binding-intent", "sidecar-bound"}
            or type(journal["created_at"]) is not str
            or not journal["created_at"]
            or type(journal["updated_at"]) is not str
            or not journal["updated_at"]
        ):
            raise RuntimeError("verification binding journal values are invalid")
        return True
    finally:
        if descriptor is not None:
            os.close(descriptor)
        os.close(directory_fd)


def verify_job_snapshot() -> dict:
    path = VERIFY_STATE_FILE
    if os.path.abspath(os.fspath(path.parent)) != os.path.abspath(os.fspath(JOBS_DIR)):
        return _blocked_verify_state()
    directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        directory_fd = os.open(JOBS_DIR, directory_flags)
    except FileNotFoundError:
        return {"status": "none", "job_id": None, "requires_manual_review": False}
    except OSError:
        return _blocked_verify_state()
    try:
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        try:
            descriptor = os.open(path.name, flags, dir_fd=directory_fd)
        except FileNotFoundError:
            return {"status": "none", "job_id": None, "requires_manual_review": False}
        except OSError:
            return _blocked_verify_state()
        try:
            info = os.fstat(descriptor)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_uid not in {0, os.geteuid()}
                or stat.S_IMODE(info.st_mode) not in {0o600, 0o640}
                or info.st_size > MAX_DELETE_STATE_BYTES
            ):
                return _blocked_verify_state()
            payload = os.read(descriptor, MAX_DELETE_STATE_BYTES + 1)
            if len(payload) > MAX_DELETE_STATE_BYTES or os.read(descriptor, 1):
                return _blocked_verify_state()
        finally:
            os.close(descriptor)
    finally:
        os.close(directory_fd)
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _blocked_verify_state()
    if not isinstance(data, dict):
        return _blocked_verify_state()
    status_value = data.get("status")
    phase = data.get("phase")
    job_id = data.get("job_id")
    allowed = {
        "queued": {"queued", "launch-uncertain", "waiting-for-operation-lock"},
        "running": {"reading", "item-completed"},
        "paused": {"paused"},
        "cancelled": {"released"},
        "passed": {"completed"},
        "failed": {
            "operation-lock-busy", "completed", "failed", "launch-failed",
            "launch-uncertain", "startup-validation", "worker-interrupted",
            "state-validation-failed",
        },
    }
    manual_review = data.get("requires_manual_review", False)
    io_mode = data.get("readback_io_mode")
    legacy_terminal = io_mode is None and status_value in {"passed", "failed"}
    if (
        type(status_value) is not str
        or status_value not in allowed
        or type(phase) is not str
        or phase not in allowed[status_value]
        or type(job_id) is not str
        or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id)
        or type(data.get("unit")) is not str
        or not re.fullmatch(r"fnos-tape-verify-[a-z0-9._-]{8,100}\.service", data["unit"])
        or type(data.get("updated_at")) is not str
        or not data["updated_at"]
        or (io_mode != "o_direct" and not legacy_terminal)
        or type(manual_review) is not bool
    ):
        return _blocked_verify_state()
    origin_archive_job_id = data.get("origin_archive_job_id")
    if origin_archive_job_id is not None and (
        type(origin_archive_job_id) is not str
        or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", origin_archive_job_id)
    ):
        return _blocked_verify_state()
    results = data.get("results")
    if results is not None and (
        type(results) is not list
        or (not legacy_terminal and any(
            type(item) is not dict or item.get("readback_io_mode") != "o_direct"
            for item in results
        ))
    ):
        return _blocked_verify_state()
    for key in (
        "current_index", "current_bytes", "current_size", "processed_bytes",
        "total_bytes", "total_files", "completed_files", "passed_files", "failed_files",
    ):
        if key in data and (type(data[key]) is not int or data[key] < 0):
            return _blocked_verify_state()
    if status_value in {"queued", "running", "passed"} and manual_review:
        return _blocked_verify_state()
    if status_value == "passed" and data.get("failed_files") not in {None, 0}:
        return _blocked_verify_state()
    if status_value == "failed" and phase == "completed" and not (
        type(data.get("failed_files")) is int and data["failed_files"] > 0
    ):
        return _blocked_verify_state()
    if status_value == "failed" and phase == "launch-failed" and manual_review:
        return _blocked_verify_state()
    if status_value == "failed" and phase == "launch-uncertain" and not manual_review:
        return _blocked_verify_state()
    data["requires_manual_review"] = manual_review
    if legacy_terminal:
        # Historical buffered/v2 results remain visible as audit history, but
        # cannot satisfy any v3 cleanup-proof admission path.
        data["readback_io_mode"] = "legacy-buffered"
        data["cleanup_proof_authorized"] = False
    reconciled = reconcile_active_job(data, path)
    try:
        pending_binding = _verify_binding_journal_pending(job_id)
    except (OSError, ValueError, UnicodeDecodeError, json.JSONDecodeError, RuntimeError):
        return _blocked_verify_state()
    if pending_binding and reconciled.get("status") not in {"queued", "running"}:
        return {
            **reconciled,
            "status": "failed",
            "phase": "state-validation-failed",
            "requires_manual_review": True,
            "error": "回读校验提交 journal 未完成，已阻止后续任务",
        }
    return reconciled


def delete_job_snapshot() -> dict:
    return _safe_delete_state_snapshot(DELETE_STATE_FILE)


def register_job_snapshot() -> dict:
    return named_job_snapshot(REGISTER_STATE_FILE)


def _blocked_batch_job_state() -> dict:
    return {
        "status": "failed",
        "job_id": None,
        "phase": "state-validation-failed",
        "requires_manual_review": True,
        "error": "批处理队列状态无法安全读取，已阻止后续任务",
    }


def batch_job_snapshot() -> dict:
    if os.path.abspath(os.fspath(BATCH_STATE_FILE.parent)) != os.path.abspath(os.fspath(JOBS_DIR)):
        return _blocked_batch_job_state()
    try:
        data = _read_trusted_json_file(BATCH_STATE_FILE, maximum=256 * 1024)
    except FileNotFoundError:
        return {"status": "none", "job_id": None, "requires_manual_review": False}
    except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return _blocked_batch_job_state()
    allowed = {
        "queued": {"queued"},
        "running": {
            "starting-register", "registering", "starting-archive", "writing",
            "verifying", "starting-verify", "starting-cleanup", "cleaning",
            "starting-eject", "ejecting",
        },
        "passed": {"completed", "completed-with-deferred-verify"},
        "paused": {"paused"},
        "cancelled": {"released"},
        "failed": {"failed", "completed-with-errors", "manual-review-resolved"},
    }
    status_value = data.get("status")
    phase = data.get("phase")
    job_id = data.get("job_id")
    child_id_fields = (
        "register_job_id", "archive_job_id", "verify_job_id", "eject_job_id", "cleanup_job_id",
        "baseline_register_job_id", "baseline_archive_job_id",
        "baseline_verify_job_id", "baseline_eject_job_id",
    )
    completed_stages = data.get("completed_stages")
    current_stage = data.get("current_stage")
    if (
        data.get("schema_version") != BATCH_WORKFLOW_SCHEMA_VERSION
        or type(data.get("workflow_kind", "register")) is not str
        or data.get("workflow_kind", "register") not in {"register", "archive", "verify"}
        or type(job_id) is not str
        or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id)
        or status_value not in allowed
        or phase not in allowed[status_value]
        or type(data.get("created_at")) is not str
        or type(data.get("updated_at")) is not str
        or type(data.get("total_files")) is not int
        or not 1 <= data["total_files"] <= REGISTER_QUEUE_MAX_FILES
        or any(type(data.get(field)) is not bool for field in (
            "write_requested", "verify_requested", "eject_requested",
            "requires_manual_review", "capacity_exhausted",
        ))
        or (
            "cleanup_requested" in data
            and type(data["cleanup_requested"]) is not bool
        )
        or any(
            field in data and (type(data[field]) is not int or data[field] < 0)
            for field in ("cleanup_files", "cleanup_retained_files")
        )
        or any(
            field in data and (type(data[field]) is not str or not re.fullmatch(r"[0-9a-f]{64}", data[field]))
            for field in ("cleanup_candidate_digest", "cleanup_launch_nonce")
        )
        or (
            "verify_deferred_to_manual" in data
            and type(data["verify_deferred_to_manual"]) is not bool
        )
        or type(data.get("deferred_error_count")) is not int
        or data["deferred_error_count"] < 0
        or (
            "archive_snapshot_failures" in data
            and (
                type(data["archive_snapshot_failures"]) is not int
                or data["archive_snapshot_failures"] < 0
            )
        )
        or not isinstance(completed_stages, list)
        or len(completed_stages) != len(set(completed_stages))
        or any(stage not in {"register", "write", "verify", "cleanup", "eject"} for stage in completed_stages)
        or current_stage not in {"register", "write", "verify", "cleanup", "eject", "completed"}
        or any(
            field in data and (
                type(data[field]) is not str
                or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", data[field])
            )
            for field in child_id_fields
        )
    ):
        return _blocked_batch_job_state()
    return data


def batch_job_active(job: dict | None = None) -> bool:
    current = job or batch_job_snapshot()
    return bool(
        current.get("status") in {"queued", "running"}
        or current.get("requires_manual_review") is True
    )


REGISTER_PUBLIC_FIELDS = frozenset({
    "staging_only",
    "job_id", "unit", "status", "phase", "created_at", "started_at", "updated_at",
    "completed_at", "failed_at", "current_bytes", "current_size",
    "processed_bytes", "total_bytes", "total_files", "completed_files", "failed_files",
    "skipped_files", "message",
})

BATCH_PUBLIC_FIELDS = frozenset({
    "cleanup_mode", "verify_queue_total_files", "verify_queue_total_bytes",
    "verify_queue_completed_files", "verify_queue_completed_bytes", "media_serial",
    "workflow_kind",
    "schema_version", "job_id", "status", "phase", "created_at", "updated_at",
    "completed_at", "failed_at", "total_files", "write_requested",
    "verify_requested", "eject_requested", "register_job_id", "archive_job_id",
    "verify_job_id", "eject_job_id", "completed_stages", "current_stage",
    "capacity_exhausted", "unwritten_files", "deferred_error_count",
    "requires_manual_review", "verify_deferred_to_manual", "message", "error",
    "cleanup_requested", "cleanup_job_id", "cleanup_files", "cleanup_retained_files",
})

PUBLIC_JOB_FIELDS = frozenset({
    "pause_supported", "paused_at", "resume_requested_at",
    "job_id", "status", "phase", "created_at", "started_at", "updated_at",
    "completed_at", "failed_at", "current_index", "current_bytes", "current_size",
    "processed_bytes", "total_bytes", "total_files", "completed_files", "passed_files",
    "failed_files", "skipped_files", "verification_mode", "media_serial", "message",
    "error", "format_started", "requires_manual_review", "expected_size", "size", "bytes_read",
    "target_type", "file_count", "directory_count", "logical_bytes", "deleted_files",
    "deleted_directories", "destructive_window_entered", "tape_path",
    "write_status", "readback_status", "proof_status", "readback_io_mode",
    "verify_job_id", "origin_archive_job_id", "pending_auto_verify",
    "quick_verified", "full_readback_verified", "verified",
    "capacity_exhausted", "capacity_exhausted_at", "capacity_failed_index",
    "capacity_partial_bytes", "verify_target_files", "unwritten_files",
    "unwritten_bytes", "verified_files", "verified_bytes",
    "verified_written_files", "verification_completed_at",
    "physical_media_read_verified", "import_mode", "archive_filename",
    "retension_attempted", "travel_attempted", "selected_partition", "partition_capacities_mib",
    "compression_level", "compression_format", "compression_engine",
    "compression_deflate_level",
})

DELETE_PUBLIC_FIELDS = frozenset({
    "job_id", "status", "phase", "created_at", "started_at", "updated_at",
    "completed_at", "failed_at", "completed_files", "target_type", "file_count",
    "directory_count", "logical_bytes", "deleted_files", "deleted_directories",
    "destructive_window_entered", "requires_manual_review",
})

STAGING_CLEANUP_PUBLIC_FIELDS = frozenset({
    "job_id", "status", "phase", "created_at", "started_at", "updated_at",
    "completed_at", "failed_at", "current_index", "current_bytes", "current_size",
    "processed_bytes", "total_bytes", "total_files", "completed_files", "freed_bytes",
    "requires_manual_review", "message",
})


def _public_job_text(value, *, fallback: str) -> str:
    text = str(value or "")[:2000]
    if "/" in text or re.search(r"(?:^|[^A-Za-z])[A-Za-z]:[\\/]", text):
        return fallback
    return text


def public_job_state(job: dict | None) -> dict:
    source = job if isinstance(job, dict) else {}
    public = {key: source[key] for key in PUBLIC_JOB_FIELDS if key in source}
    public.setdefault("status", "none")
    public.setdefault("job_id", None)
    if "message" in public:
        public["message"] = _public_job_text(public["message"], fallback="任务状态已更新")
    if "error" in public:
        public["error"] = _public_job_text(public["error"], fallback="任务失败，详细信息请查看服务日志")
    if public.get("import_mode") not in (None, "copy", "zip"):
        public.pop("import_mode", None)
    if "archive_filename" in public:
        try:
            public["archive_filename"] = normalize_import_archive_filename(
                public["archive_filename"],
                public["archive_filename"],
            )
        except ValueError:
            public.pop("archive_filename", None)
    compression_fields = {
        "compression_level", "compression_format", "compression_engine",
        "compression_deflate_level",
    }
    if public.get("import_mode") != "zip":
        for field in compression_fields:
            public.pop(field, None)
    else:
        compression_level = public.get("compression_level")
        if compression_level not in IMPORT_COMPRESSION_LEVELS:
            for field in compression_fields:
                public.pop(field, None)
        else:
            expected_format, expected_deflate_level = IMPORT_COMPRESSION_PUBLIC_PROFILES[
                compression_level
            ]
            if public.get("compression_format") != expected_format:
                public.pop("compression_format", None)
            if public.get("compression_engine") != "python-zipfile":
                public.pop("compression_engine", None)
            if (
                type(public.get("compression_deflate_level")) is not int
                or public.get("compression_deflate_level") != expected_deflate_level
            ):
                public.pop("compression_deflate_level", None)
    return public


def public_delete_job_state(job: dict | None) -> dict:
    source = job if isinstance(job, dict) else {}
    public = {key: source[key] for key in DELETE_PUBLIC_FIELDS if key in source}
    public.setdefault("status", "none")
    public.setdefault("job_id", None)
    if public.get("requires_manual_review") is True:
        public["message"] = "删除结果需要人工复核；已阻止后续磁带操作"
    elif public["status"] in {"failed", "interrupted", "cancelled", "error"}:
        public["message"] = "删除任务未成功；详细信息请查看服务日志"
    return public


def public_staging_cleanup_job_state(job: dict | None) -> dict:
    source = job if isinstance(job, dict) else {}
    public = {key: source[key] for key in STAGING_CLEANUP_PUBLIC_FIELDS if key in source}
    public.setdefault("status", "none")
    public.setdefault("job_id", None)
    public.setdefault("requires_manual_review", False)
    if public.get("requires_manual_review") is True:
        public["message"] = "暂存清理结果需要人工复核；已阻止后续任务"
    elif public["status"] == "failed":
        public["message"] = "暂存清理未完成，已安全回滚；详细信息请查看服务日志"
    elif "message" in public:
        public["message"] = _public_job_text(public["message"], fallback="暂存清理状态已更新")
    return public


def public_register_job_state(job: dict | None) -> dict:
    if not isinstance(job, dict):
        return {"status": "none"}
    return {key: value for key, value in job.items() if key in REGISTER_PUBLIC_FIELDS}


def public_batch_job_state(job: dict | None) -> dict:
    source = job if isinstance(job, dict) else {}
    public = {key: source[key] for key in BATCH_PUBLIC_FIELDS if key in source}
    public.setdefault("status", "none")
    public.setdefault("job_id", None)
    public.setdefault("requires_manual_review", False)
    if "message" in public:
        public["message"] = _public_job_text(public["message"], fallback="批处理队列状态已更新")
    if "error" in public:
        public["error"] = _public_job_text(public["error"], fallback="批处理队列未全部完成")
    return public


def private_register_job_names(job: dict | None = None) -> set[str]:
    current = job or register_job_snapshot()
    if current.get("status") not in {"queued", "running"}:
        return set()
    job_id = str(current.get("job_id") or "")
    fallback = {str(current.get("current_name") or current.get("name") or "")} - {""}
    if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        return fallback
    spec_path = JOBS_DIR / f"{job_id}.register.json"
    try:
        if spec_path.is_symlink() or not spec_path.is_file():
            return fallback
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        raw_names = spec.get("names")
        if not isinstance(raw_names, list):
            raw_names = [item.get("name") for item in spec.get("items", []) if isinstance(item, dict)]
        names = {safe_staging_path(value) for value in raw_names if isinstance(value, str)}
        return names or fallback
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return fallback


def import_job_snapshot() -> dict:
    return named_job_snapshot(IMPORT_STATE_FILE)


def _blocked_staging_cleanup_state() -> dict:
    return {
        "status": "failed",
        "job_id": None,
        "phase": "state-validation-failed",
        "requires_manual_review": True,
        "error": "暂存清理状态无法安全读取，已阻止后续任务",
    }


def _strict_resolved_staging_cleanup_journal(journal: object, job_id: str) -> bool:
    """Accept only a worker-valid terminal journal with self-consistent items."""
    try:
        import tape_staging_cleanup_worker as cleanup_worker

        if not isinstance(journal, dict):
            return False
        phase = journal.get("phase")
        recovered = phase in {"completed-after-recovery", "rolled-back-after-recovery"}
        required_keys = {
            "journal_version", "job_id", "phase", "created_at", "candidate_digest",
            "items", "captures", "catalog_committed",
        }
        if set(journal) != required_keys | ({"recovered_at"} if recovered else set()):
            return False
        created_at = datetime.fromisoformat(journal["created_at"])
        if created_at.tzinfo is None:
            return False
        if recovered:
            recovered_at = datetime.fromisoformat(journal["recovered_at"])
            if recovered_at.tzinfo is None:
                return False
        committed = journal.get("catalog_committed")
        if (
            journal.get("journal_version") != staging_cleanup.JOURNAL_VERSION
            or journal.get("job_id") != job_id
            or type(committed) is not bool
            or not re.fullmatch(r"[0-9a-f]{64}", str(journal.get("candidate_digest") or ""))
            or not (
                (
                    phase in {"completed", "completed-after-recovery"}
                    and committed is True
                )
                or (
                    phase in {"rolled-back", "rolled-back-after-recovery"}
                    and committed is False
                )
            )
        ):
            return False
        normalized_items = cleanup_worker.strict_items({
            "items": journal.get("items"),
            "candidate_digest": journal["candidate_digest"],
        }, allow_legacy_mounted_only=True)
        cleanup_worker._captures_by_index(
            normalized_items,
            journal.get("captures"),
            require_complete=committed,
        )
        return True
    except (ImportError, KeyError, TypeError, ValueError, RuntimeError):
        return False


def _staging_cleanup_artifacts_require_manual(job_id: str) -> bool:
    if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        return True
    journal_name = f"{job_id}.staging-cleanup.journal.json"
    journal = None
    try:
        with open_regular_file_no_follow(JOBS_DIR, journal_name) as opened:
            stream, info = opened
            if info.st_size > STAGING_CLEANUP_JOURNAL_MAX_BYTES:
                return True
            payload = stream.read(STAGING_CLEANUP_JOURNAL_MAX_BYTES + 1)
            if len(payload) > STAGING_CLEANUP_JOURNAL_MAX_BYTES:
                return True
        journal = json.loads(payload.decode("utf-8"))
    except FileNotFoundError:
        pass
    except (NotADirectoryError, OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        return True
    if journal is not None and not _strict_resolved_staging_cleanup_journal(journal, job_id):
        return True
    quarantine = STAGING_DIR / ".staging-cleanup-quarantine" / job_id
    try:
        quarantine_fd = tape_catalog._open_directory_no_follow(quarantine)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    try:
        info = os.fstat(quarantine_fd)
        entries = os.listdir(quarantine_fd)
        try:
            staging_fd = tape_catalog._open_directory_no_follow(STAGING_DIR)
        except OSError:
            return True
        try:
            staging_info = os.fstat(staging_fd)
        finally:
            os.close(staging_fd)
        mode = stat.S_IMODE(info.st_mode)
        # A no-journal empty directory is proven pre-transaction.  A strict
        # terminal journal plus the exact empty directory is also resolved.
        # FnOS may inherit 0770 on either; locked admission normalizes it to
        # 0700 before launching the next generation.  Malformed/nonterminal
        # journals were rejected above and can never reach this exception.
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_dev != staging_info.st_dev
            or info.st_uid not in {0, os.geteuid()}
            or info.st_gid not in {0, os.getegid()}
            or info.st_mode & 0o7000
            or mode not in {0o700, 0o770}
            or (mode == 0o770 and info.st_gid != os.getegid())
        ):
            return True
        return bool(entries)
    except OSError:
        return True
    finally:
        os.close(quarantine_fd)


def _safe_empty_staging_cleanup_quarantine(*, normalize: bool = False) -> bool:
    """Validate (and optionally privatize) empty, transaction-safe generations.

    FnOS can inherit ``0770`` onto a directory created with ``mkdir(0700)``.
    That is safe to repair only while every per-job directory is root-owned,
    empty, and either has no journal or has an exact terminal journal.  Any
    payload, active/malformed journal, symlink, foreign owner, or unexpected
    mode keeps the normal manual-review barrier intact.
    """
    directory_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    staging_fd = None
    current_staging_fd = None
    quarantine_fd = None
    current_quarantine_fd = None
    jobs_fd = None
    job_fds: list[int] = []

    def trusted_private_directory(info: os.stat_result, expected_dev: int) -> bool:
        mode = stat.S_IMODE(info.st_mode)
        return bool(
            stat.S_ISDIR(info.st_mode)
            and info.st_dev == expected_dev
            and info.st_uid in {0, os.geteuid()}
            and info.st_gid in {0, os.getegid()}
            and not (info.st_mode & 0o7000)
            and mode in {0o700, 0o770}
            and (mode == 0o700 or info.st_gid == os.getegid())
        )

    try:
        staging_fd = tape_catalog._open_directory_no_follow(STAGING_DIR)
        staging_info = os.fstat(staging_fd)
        try:
            quarantine_fd = os.open(
                ".staging-cleanup-quarantine",
                directory_flags,
                dir_fd=staging_fd,
            )
        except FileNotFoundError:
            return True
        quarantine_info = os.fstat(quarantine_fd)
        if not trusted_private_directory(quarantine_info, staging_info.st_dev):
            return False

        jobs_fd = tape_catalog._open_directory_no_follow(JOBS_DIR)
        jobs_info = os.fstat(jobs_fd)
        if (
            not stat.S_ISDIR(jobs_info.st_mode)
            or jobs_info.st_uid not in {0, os.geteuid()}
            or jobs_info.st_mode & 0o022
        ):
            return False

        names = os.listdir(quarantine_fd)
        for name in names:
            if type(name) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", name):
                return False
            journal_name = f"{name}.staging-cleanup.journal.json"
            journal_fd = None
            try:
                journal_fd = os.open(
                    journal_name,
                    os.O_RDONLY
                    | getattr(os, "O_CLOEXEC", 0)
                    | getattr(os, "O_NOFOLLOW", 0)
                    | getattr(os, "O_NONBLOCK", 0),
                    dir_fd=jobs_fd,
                )
            except FileNotFoundError:
                pass
            except OSError:
                return False
            else:
                try:
                    journal_info = os.fstat(journal_fd)
                    if (
                        not stat.S_ISREG(journal_info.st_mode)
                        or journal_info.st_nlink != 1
                        or journal_info.st_uid not in {0, os.geteuid()}
                        or journal_info.st_mode & 0o022
                        or journal_info.st_size > STAGING_CLEANUP_JOURNAL_MAX_BYTES
                    ):
                        return False
                    payload = os.read(journal_fd, STAGING_CLEANUP_JOURNAL_MAX_BYTES + 1)
                    if len(payload) > STAGING_CLEANUP_JOURNAL_MAX_BYTES or os.read(journal_fd, 1):
                        return False
                    journal = json.loads(payload.decode("utf-8"))
                except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
                    return False
                finally:
                    os.close(journal_fd)
                    journal_fd = None
                if not _strict_resolved_staging_cleanup_journal(journal, name):
                    return False
            try:
                job_fd = os.open(name, directory_flags, dir_fd=quarantine_fd)
            except (FileNotFoundError, NotADirectoryError, OSError):
                return False
            job_fds.append(job_fd)
            job_info = os.fstat(job_fd)
            if (
                not trusted_private_directory(job_info, quarantine_info.st_dev)
                or os.listdir(job_fd)
            ):
                return False

        if normalize:
            for job_fd in job_fds:
                os.fchmod(job_fd, 0o700)
                os.fsync(job_fd)
                if stat.S_IMODE(os.fstat(job_fd).st_mode) != 0o700:
                    return False
            os.fchmod(quarantine_fd, 0o700)
            os.fsync(quarantine_fd)
            os.fsync(staging_fd)
            if stat.S_IMODE(os.fstat(quarantine_fd).st_mode) != 0o700:
                return False

        current_staging_fd = tape_catalog._open_directory_no_follow(STAGING_DIR)
        if (
            (os.fstat(current_staging_fd).st_dev, os.fstat(current_staging_fd).st_ino)
            != (staging_info.st_dev, staging_info.st_ino)
        ):
            return False
        current_quarantine_fd = os.open(
            ".staging-cleanup-quarantine",
            directory_flags,
            dir_fd=current_staging_fd,
        )
        current_quarantine_info = os.fstat(current_quarantine_fd)
        return (
            (current_quarantine_info.st_dev, current_quarantine_info.st_ino)
            == (quarantine_info.st_dev, quarantine_info.st_ino)
            and (
                not normalize
                or stat.S_IMODE(current_quarantine_info.st_mode) == 0o700
            )
        )
    except (FileNotFoundError, NotADirectoryError, OSError):
        return False
    finally:
        for job_fd in job_fds:
            os.close(job_fd)
        if jobs_fd is not None:
            os.close(jobs_fd)
        if current_quarantine_fd is not None:
            os.close(current_quarantine_fd)
        if quarantine_fd is not None:
            os.close(quarantine_fd)
        if current_staging_fd is not None:
            os.close(current_staging_fd)
        if staging_fd is not None:
            os.close(staging_fd)


def _staging_cleanup_orphan_artifacts_require_manual(
    jobs_fd: int | None = None,
    *,
    current_job_id: str | None = None,
) -> bool:
    directory_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    owns_jobs_fd = jobs_fd is None
    if owns_jobs_fd:
        try:
            jobs_fd = os.open(JOBS_DIR, directory_flags)
        except FileNotFoundError:
            jobs_fd = None
        except OSError:
            return True
    if jobs_fd is not None:
        try:
            info = os.fstat(jobs_fd)
            if (
                not stat.S_ISDIR(info.st_mode)
                or info.st_uid not in {0, os.geteuid()}
                or info.st_mode & 0o022
            ):
                return True
            try:
                current_jobs_fd = os.open(JOBS_DIR, directory_flags)
            except OSError:
                return True
            try:
                current = os.fstat(current_jobs_fd)
                if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
                    return True
            finally:
                os.close(current_jobs_fd)
            journal_suffix = ".staging-cleanup.journal.json"
            for name in os.listdir(jobs_fd):
                if type(name) is not str or not name.endswith(journal_suffix):
                    continue
                artifact_job_id = name[:-len(journal_suffix)]
                if (
                    not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", artifact_job_id)
                    or current_job_id is None
                    or (
                        artifact_job_id != current_job_id
                        and _staging_cleanup_artifacts_require_manual(artifact_job_id)
                    )
                ):
                    return True
        except OSError:
            return True
        finally:
            if owns_jobs_fd:
                os.close(jobs_fd)
    quarantine_root = STAGING_DIR / ".staging-cleanup-quarantine"
    try:
        quarantine_fd = tape_catalog._open_directory_no_follow(quarantine_root)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    if _safe_empty_staging_cleanup_quarantine():
        os.close(quarantine_fd)
        return False
    try:
        info = os.fstat(quarantine_fd)
        entries = os.listdir(quarantine_fd)
        if not entries:
            return False
        authority_invalid = (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid not in {0, os.geteuid()}
            or info.st_mode & 0o022
        )
        # Permit only the exact current generation's proven-empty,
        # no-journal directory to survive the historical inherited 0770 root.
        # Any other entry or any transaction artifact remains fail-closed.
        if authority_invalid and not (
            current_job_id is not None
            and entries == [current_job_id]
            and not _staging_cleanup_artifacts_require_manual(current_job_id)
        ):
            return True
        for name in entries:
            if (
                type(name) is not str
                or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", name)
                or current_job_id is None
                or (
                    name != current_job_id
                    and _staging_cleanup_artifacts_require_manual(name)
                )
            ):
                return True
        return False
    except OSError:
        return True
    finally:
        os.close(quarantine_fd)


def _staging_cleanup_pretransaction_artifacts_absent(job_id: str) -> bool:
    """Prove the exact cleanup generation never reached journal/capture."""
    if not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", str(job_id or "")):
        return False
    journal = JOBS_DIR / f"{job_id}.staging-cleanup.journal.json"
    try:
        parent_fd = tape_catalog._open_directory_no_follow(JOBS_DIR)
        try:
            os.stat(journal.name, dir_fd=parent_fd, follow_symlinks=False)
        finally:
            os.close(parent_fd)
        return False
    except FileNotFoundError:
        pass
    except OSError:
        return False
    quarantine = STAGING_DIR / ".staging-cleanup-quarantine" / job_id
    try:
        quarantine_fd = tape_catalog._open_directory_no_follow(quarantine)
    except FileNotFoundError:
        return True
    except OSError:
        return False
    try:
        info = os.fstat(quarantine_fd)
        return stat.S_ISDIR(info.st_mode) and not os.listdir(quarantine_fd)
    except OSError:
        return False
    finally:
        os.close(quarantine_fd)


def _staging_cleanup_job_snapshot_locked() -> dict:
    path = STAGING_CLEANUP_STATE_FILE
    if os.path.abspath(os.fspath(path.parent)) != os.path.abspath(os.fspath(JOBS_DIR)):
        return _blocked_staging_cleanup_state()
    directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        directory_fd = os.open(JOBS_DIR, directory_flags)
    except FileNotFoundError:
        return (
            _blocked_staging_cleanup_state()
            if _staging_cleanup_orphan_artifacts_require_manual()
            else {"status": "none", "job_id": None, "requires_manual_review": False}
        )
    except OSError:
        return _blocked_staging_cleanup_state()
    try:
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        try:
            fd = os.open(path.name, flags, dir_fd=directory_fd)
        except FileNotFoundError:
            return (
                _blocked_staging_cleanup_state()
                if _staging_cleanup_orphan_artifacts_require_manual(directory_fd)
                else {"status": "none", "job_id": None, "requires_manual_review": False}
            )
        except OSError:
            return _blocked_staging_cleanup_state()
        try:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_uid not in {0, os.geteuid()}
                or stat.S_IMODE(info.st_mode) not in {0o600, 0o640}
                or info.st_size > MAX_DELETE_STATE_BYTES
            ):
                return _blocked_staging_cleanup_state()
            payload = os.read(fd, MAX_DELETE_STATE_BYTES + 1)
            if len(payload) > MAX_DELETE_STATE_BYTES or os.read(fd, 1):
                return _blocked_staging_cleanup_state()
        finally:
            os.close(fd)
    finally:
        os.close(directory_fd)
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _blocked_staging_cleanup_state()
    if not isinstance(data, dict):
        return _blocked_staging_cleanup_state()
    status_value = data.get("status")
    phase = data.get("phase")
    job_id = data.get("job_id")
    allowed = {
        "queued": {"waiting-for-locks"},
        "running": {
            "validating", "checking-staging", "hashing-staging", "capturing", "committing-catalog",
            "purging-quarantine", "recovering-forward", "recovering-rollback",
        },
        "passed": {"completed", "completed-after-recovery"},
        "failed": {
            "preflight-failed", "rolled-back", "rolled-back-after-recovery", "manual-review",
            "worker-interrupted", "launch-failed", "launch-uncertain", "startup-validation",
            "state-validation-failed",
        },
    }
    if (
        type(status_value) is not str
        or status_value not in allowed
        or type(phase) is not str
        or phase not in allowed[status_value]
        or type(job_id) is not str
        or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id)
        or type(data.get("requires_manual_review")) is not bool
    ):
        return _blocked_staging_cleanup_state()
    for key in ("total_files", "total_bytes", "completed_files", "processed_bytes", "freed_bytes", "current_index", "current_size", "current_bytes"):
        if key in data and (type(data[key]) is not int or data[key] < 0):
            return _blocked_staging_cleanup_state()
    if status_value == "failed" and phase == "manual-review" and data["requires_manual_review"] is not True:
        return _blocked_staging_cleanup_state()
    if status_value == "passed" and data["requires_manual_review"] is not False:
        return _blocked_staging_cleanup_state()
    reconciled = reconcile_active_job(data, path)
    if (
        reconciled.get("status") == "failed"
        and reconciled.get("phase") == "manual-review"
        and reconciled.get("requires_manual_review") is True
        and _staging_cleanup_pretransaction_artifacts_absent(job_id)
        and _transient_unit_absence_proven(str(reconciled.get("unit") or ""))
        and operation_lock_is_free()
        and staging_operation_lock_is_free()
    ):
        reconciled.update({
            "phase": "startup-validation",
            "requires_manual_review": False,
            "error": "暂存清理在事务启动前失败，未移动或删除暂存文件；可重新预检",
        })
    interrupted_destructive_phase = (
        reconciled.get("phase") == "worker-interrupted"
        and phase in {
            "capturing", "committing-catalog", "purging-quarantine",
            "recovering-forward", "recovering-rollback",
        }
    )
    terminal_with_unresolved_artifacts = (
        reconciled.get("status") not in {"queued", "running"}
        and _staging_cleanup_artifacts_require_manual(job_id)
    )
    other_generation_with_unresolved_artifacts = (
        _staging_cleanup_orphan_artifacts_require_manual(current_job_id=job_id)
    )
    if (
        interrupted_destructive_phase
        or terminal_with_unresolved_artifacts
        or other_generation_with_unresolved_artifacts
    ):
        # This is a public safety projection, not a competing writer of worker
        # authority.  A cleanup worker publishes state with its own durable
        # replace/fsync/post-stat protocol; a polling HTTP thread must never
        # replace that inode mid-publish.  Reconciliation that is safe to make
        # durable (inactive unit plus free operation lock) happens above in
        # reconcile_active_job().
        reconciled = dict(reconciled)
        reconciled.update({
            "status": "failed",
            "phase": "manual-review",
            "requires_manual_review": True,
            "error": "暂存清理事务未闭合，需要人工复核",
        })
    return reconciled


def staging_cleanup_job_snapshot() -> dict:
    # ThreadingHTTPServer can ask for /api/progress and /api/staging at the
    # same time.  Serialize reconciliation so equivalent snapshots never race
    # two atomic replacements of the same authority inode.
    with STAGING_CLEANUP_SNAPSHOT_LOCK:
        return _staging_cleanup_job_snapshot_locked()


def staging_cleanup_job_active(job: dict | None = None) -> bool:
    current = job or staging_cleanup_job_snapshot()
    return (
        current.get("status") in {"queued", "running"}
        or current.get("requires_manual_review") is True
    )


def verify_job_active(job: dict | None = None) -> bool:
    return (job or verify_job_snapshot()).get("status") in {"queued", "running"}


def delete_job_active(job: dict | None = None) -> bool:
    return (job or delete_job_snapshot()).get("status") in {"queued", "running"}


def register_job_active(job: dict | None = None) -> bool:
    return (job or register_job_snapshot()).get("status") in {"queued", "running"}


def import_job_active(job: dict | None = None) -> bool:
    return (job or import_job_snapshot()).get("status") in {"queued", "running"}


def any_tape_job_active(
    *,
    ignore_archive_job_id: str | None = None,
    ignore_batch_job_id: str | None = None,
) -> bool:
    delete = delete_job_snapshot()
    format_state = format_job_snapshot()
    cleanup = staging_cleanup_job_snapshot()
    verify = verify_job_snapshot()
    maintenance = maintenance_job_snapshot()
    archive = archive_job_snapshot()
    batch = batch_job_snapshot()
    archive_is_ignored_handoff = bool(
        ignore_archive_job_id
        and archive.get("job_id") == ignore_archive_job_id
        and (
            (
                archive.get("status") == "running"
                and archive.get("phase") in ARCHIVE_AUTO_VERIFY_PHASES
            )
            or (
                archive.get("status") == "queued"
                and archive.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
                and "recovery_attempt" not in archive
            )
        )
    )
    batch_is_ignored_handoff = bool(
        (
            ignore_batch_job_id
            and batch.get("job_id") == ignore_batch_job_id
        )
        or (
            ignore_archive_job_id
            and batch.get("archive_job_id") == ignore_archive_job_id
        )
    )
    return any((
        batch_job_active(batch) and not batch_is_ignored_handoff,
        archive_job_active(archive) and not archive_is_ignored_handoff,
        eject_job_active(),
        reload_job_active(),
        format_job_active(format_state),
        format_state.get("requires_manual_review") is True,
        verify_job_active(verify),
        verify.get("requires_manual_review") is True,
        maintenance_job_active(maintenance),
        delete_job_active(delete),
        delete.get("requires_manual_review") is True,
        staging_cleanup_job_active(cleanup),
        cleanup.get("requires_manual_review") is True,
    ))


TASK_LOG_COUNT_FIELDS = (
    "current_index", "current_bytes", "current_size", "processed_bytes",
    "total_bytes", "total_files", "completed_files", "passed_files",
    "failed_files", "skipped_files", "freed_bytes", "expected_size", "size",
    "bytes_read", "file_count", "directory_count", "logical_bytes",
    "deleted_files", "deleted_directories", "cleaning_used_count",
    "cleaning_remaining_count", "cleaning_max_uses",
    "capacity_partial_bytes", "verify_target_files", "unwritten_files",
    "unwritten_bytes", "verified_files", "verified_bytes",
)
TASK_LOG_TIMESTAMP_FIELDS = (
    "created_at", "started_at", "updated_at", "completed_at", "failed_at",
    "capacity_exhausted_at", "verification_completed_at",
)
TASK_LOG_CURRENT_STATE_FILES = (
    (EJECT_STATE_FILE, "eject"),
    (RELOAD_STATE_FILE, "reload"),
    (MAINTENANCE_STATE_FILE, "maintenance"),
    (FORMAT_STATE_FILE, "format"),
    (VERIFY_STATE_FILE, "verify"),
    (DELETE_STATE_FILE, "delete"),
    (REGISTER_STATE_FILE, "register"),
    (BATCH_STATE_FILE, "batch"),
    (IMPORT_STATE_FILE, "import"),
    (STAGING_CLEANUP_STATE_FILE, "staging_cleanup"),
    (CLEANING_STATE_FILE, "cleaning"),
)


def _task_log_current_file_kinds() -> dict[str, str]:
    jobs_parent = os.path.abspath(os.fspath(JOBS_DIR))
    return {
        path.name: kind
        for path, kind in TASK_LOG_CURRENT_STATE_FILES
        if (
            os.path.abspath(os.fspath(path.parent)) == jobs_parent
            and re.fullmatch(r"[A-Za-z0-9._-]{1,160}", path.name)
        )
    }


def _task_log_file_kind(name: str, current_files: dict[str, str]) -> tuple[str, bool] | None:
    current_kind = current_files.get(name)
    if current_kind is not None:
        return current_kind, True
    generated = TASK_LOG_HISTORY_NAME_RE.fullmatch(name)
    if generated is not None:
        return generated.group("kind"), False
    for suffix, kind in (
        (".delete.state.json", "delete"),
        (".eject.state.json", "eject"),
        (".reload.state.json", "reload"),
        (".maintenance.state.json", "maintenance"),
    ):
        if name.endswith(suffix):
            job_id = name[:-len(suffix)]
            if ARCHIVE_STATE_NAME_RE.fullmatch(job_id + ".state.json"):
                return kind, False
            return None
    if ARCHIVE_STATE_NAME_RE.fullmatch(name):
        return "archive", False
    return None


def _task_log_text(value, *, fallback: str) -> str | None:
    if type(value) is not str:
        return None
    normalized = unicodedata.normalize("NFC", value)
    normalized = re.sub(r"[\x00-\x1f\x7f]+", " ", normalized).strip()
    if not normalized:
        return None
    return _public_job_text(normalized, fallback=fallback)


def _task_log_timestamp(value) -> tuple[str, float] | None:
    if type(value) is not str:
        return None
    raw = value.strip()
    if not raw or len(raw) > 64 or any(ord(character) < 32 for character in raw):
        return None
    parse_value = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(parse_value)
        if parsed.year < 2000:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.astimezone()
        epoch = parsed.timestamp()
    except (OverflowError, OSError, TypeError, ValueError):
        return None
    if epoch > time.time() + 86400:
        return None
    return parsed.isoformat(timespec="seconds"), epoch


def _task_log_status(value) -> str | None:
    if type(value) is not str:
        return None
    status = value.strip().lower().replace("-", "_")
    aliases = {
        "pending": "queued",
        "waiting": "queued",
        "queued": "queued",
        "active": "running",
        "in_progress": "running",
        "running": "running",
        "passed": "passed",
        "success": "passed",
        "succeeded": "passed",
        "completed": "passed",
        "done": "passed",
        "failed": "failed",
        "error": "failed",
        "interrupted": "failed",
        "paused": "paused",
        "cancelled": "cancelled",
        "canceled": "cancelled",
    }
    if status in {"", "none"}:
        return None
    return aliases.get(status, "unknown")


def _read_task_log_state(jobs_fd: int, name: str) -> tuple[dict, float] | None:
    flags = (
        os.O_RDONLY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    try:
        descriptor = os.open(name, flags, dir_fd=jobs_fd)
    except OSError:
        return None
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid not in {0, os.geteuid()}
            or info.st_mode & 0o022
            or info.st_size < 2
            or info.st_size > TASK_LOG_MAX_STATE_BYTES
        ):
            return None
        chunks: list[bytes] = []
        remaining = int(info.st_size)
        while remaining:
            chunk = os.read(descriptor, min(remaining, 128 * 1024))
            if not chunk:
                return None
            chunks.append(chunk)
            remaining -= len(chunk)
        if os.fstat(descriptor).st_size != info.st_size:
            return None
        payload = b"".join(chunks)
    except OSError:
        return None
    finally:
        os.close(descriptor)
    try:
        state = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(state, dict):
        return None
    return state, float(info.st_mtime)


def _normalize_task_log_state(source: dict, kind: str, file_mtime: float) -> tuple[dict, float] | None:
    job_id = source.get("job_id")
    status = _task_log_status(source.get("status"))
    if (
        type(job_id) is not str
        or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id)
        or status is None
    ):
        return None
    public: dict = {"job_id": job_id, "kind": kind, "status": status}
    phase = source.get("phase")
    if type(phase) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", phase):
        public["phase"] = phase

    timestamp_epochs: list[float] = []
    for field in TASK_LOG_TIMESTAMP_FIELDS:
        normalized = _task_log_timestamp(source.get(field))
        if normalized is None:
            continue
        public[field], epoch = normalized
        timestamp_epochs.append(epoch)

    message = _task_log_text(source.get("message"), fallback="任务状态已更新")
    error = _task_log_text(
        source.get("error"),
        fallback="任务失败；原始错误含本机路径，已从 Web 日志隐藏",
    )
    if message is not None:
        public["message"] = message
    if error is not None:
        public["error"] = error

    media_serial = source.get("media_serial")
    if type(media_serial) is not str and isinstance(source.get("media"), dict):
        media_serial = source["media"].get("media_serial")
    if type(media_serial) is str and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", media_serial):
        public["media_serial"] = media_serial

    for field in (
        "cleaning_manufacturer", "cleaning_manufacture_date",
        "cleaning_barcode", "cleaning_media_type", "drive_serial",
    ):
        value = _task_log_text(source.get(field), fallback="未读取到")
        if value is not None:
            public[field] = value[:96]

    for field in TASK_LOG_COUNT_FIELDS:
        value = source.get(field)
        if type(value) is int and value >= 0:
            public[field] = value
    if "total_files" not in public and isinstance(source.get("files"), list):
        public["total_files"] = len(source["files"])
    if isinstance(source.get("results"), list):
        results = source["results"]
        public.setdefault("completed_files", len(results))
        result_statuses = [
            _task_log_status(item.get("status"))
            for item in results
            if isinstance(item, dict)
        ]
        public.setdefault("passed_files", sum(value == "passed" for value in result_statuses))
        public.setdefault("failed_files", sum(value == "failed" for value in result_statuses))

    for field in (
        "requires_manual_review", "needs_recovery", "format_started",
        "destructive_window_entered", "cleaning_remaining_estimated",
        "cleaning_estimated_exhausted", "cleaning_expired", "cleaning_invalid",
        "capacity_exhausted", "verified_written_files",
    ):
        if type(source.get(field)) is bool:
            public[field] = source[field]
    verification_mode = source.get("verification_mode")
    if verification_mode in {"quick", "full"}:
        public["verification_mode"] = verification_mode
    target_type = source.get("target_type")
    if target_type in {"file", "directory"}:
        public["target_type"] = target_type
    import_mode = source.get("import_mode")
    if import_mode in ("copy", "zip"):
        public["import_mode"] = import_mode
    archive_filename = source.get("archive_filename")
    if type(archive_filename) is str:
        try:
            public["archive_filename"] = normalize_import_archive_filename(
                archive_filename,
                archive_filename,
            )
        except ValueError:
            pass
    if kind == "import" and import_mode == "zip":
        compression_level = source.get("compression_level")
        if compression_level in IMPORT_COMPRESSION_LEVELS:
            public["compression_level"] = compression_level
            expected_format, expected_deflate_level = IMPORT_COMPRESSION_PUBLIC_PROFILES[
                compression_level
            ]
            compression_format = source.get("compression_format")
            if compression_format == expected_format:
                public["compression_format"] = compression_format
            compression_engine = source.get("compression_engine")
            if compression_engine == "python-zipfile":
                public["compression_engine"] = compression_engine
            compression_deflate_level = source.get("compression_deflate_level")
            if (
                type(compression_deflate_level) is int
                and compression_deflate_level == expected_deflate_level
            ):
                public["compression_deflate_level"] = compression_deflate_level

    try:
        fallback_time = min(max(float(file_mtime), 0.0), time.time() + 86400)
        fallback_latest = datetime.fromtimestamp(fallback_time).astimezone().isoformat(timespec="seconds")
    except (OverflowError, OSError, TypeError, ValueError):
        fallback_time = 0.0
        fallback_latest = datetime.fromtimestamp(0).astimezone().isoformat(timespec="seconds")
    latest_epoch = max(timestamp_epochs, default=fallback_time)
    if timestamp_epochs:
        latest_value = datetime.fromtimestamp(latest_epoch).astimezone().isoformat(timespec="seconds")
    else:
        latest_value = fallback_latest
    public["latest_at"] = latest_value
    return public, latest_epoch


def _task_log_history_record_digest(record: dict) -> str:
    payload = json.dumps(
        record,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _task_log_history_filename(kind: str, job_id: str) -> str:
    if kind not in {item[1] for item in TASK_LOG_CURRENT_STATE_FILES}:
        raise ValueError("任务日志类型无效")
    if type(job_id) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id):
        raise ValueError("任务日志任务标识无效")
    identity = hashlib.sha256(f"{kind}\0{job_id}".encode("utf-8")).hexdigest()
    return f".task-log-v1-{kind}-{identity}.json"


def _open_task_log_directory() -> int:
    flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    descriptor = os.open(JOBS_DIR, flags)
    info = os.fstat(descriptor)
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid not in {0, os.geteuid()}
        or info.st_mode & 0o022
    ):
        os.close(descriptor)
        raise RuntimeError("任务日志目录 authority 不可信")
    return descriptor


def _read_task_log_history(
    jobs_fd: int,
    name: str,
    kind: str,
) -> tuple[dict, float, os.stat_result] | None:
    matched = TASK_LOG_HISTORY_NAME_RE.fullmatch(name)
    if matched is None or matched.group("kind") != kind:
        return None
    flags = (
        os.O_RDONLY
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    try:
        descriptor = os.open(name, flags, dir_fd=jobs_fd)
    except OSError:
        return None
    try:
        before = os.fstat(descriptor)
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_uid not in {0, os.geteuid()}
            or stat.S_IMODE(before.st_mode) != 0o440
            or before.st_size < 2
            or before.st_size > TASK_LOG_HISTORY_MAX_BYTES
        ):
            return None
        chunks: list[bytes] = []
        remaining = int(before.st_size)
        while remaining:
            chunk = os.read(descriptor, min(remaining, 64 * 1024))
            if not chunk:
                return None
            chunks.append(chunk)
            remaining -= len(chunk)
        if os.read(descriptor, 1):
            return None
        after = os.fstat(descriptor)
        if (
            before.st_dev,
            before.st_ino,
            before.st_mode,
            before.st_nlink,
            before.st_size,
            before.st_mtime_ns,
            before.st_ctime_ns,
        ) != (
            after.st_dev,
            after.st_ino,
            after.st_mode,
            after.st_nlink,
            after.st_size,
            after.st_mtime_ns,
            after.st_ctime_ns,
        ):
            return None
        raw = b"".join(chunks)
    except OSError:
        return None
    finally:
        os.close(descriptor)
    try:
        envelope = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(envelope, dict) or set(envelope) != {
        "schema_version", "kind", "archived_at", "source_mtime",
        "record_sha256", "job",
    }:
        return None
    if (
        type(envelope.get("schema_version")) is not int
        or envelope["schema_version"] != TASK_LOG_HISTORY_SCHEMA_VERSION
        or envelope.get("kind") != kind
        or type(envelope.get("record_sha256")) is not str
        or not re.fullmatch(r"[0-9a-f]{64}", envelope["record_sha256"])
        or type(envelope.get("source_mtime")) not in {int, float}
        or isinstance(envelope.get("source_mtime"), bool)
        or not 0 <= float(envelope["source_mtime"]) <= time.time() + 86400
    ):
        return None
    archived_at = _task_log_timestamp(envelope.get("archived_at"))
    if archived_at is None or archived_at[0] != envelope.get("archived_at"):
        return None
    record = envelope.get("job")
    if not isinstance(record, dict):
        return None
    if _task_log_history_record_digest(record) != envelope["record_sha256"]:
        return None
    try:
        expected_name = _task_log_history_filename(kind, record.get("job_id"))
    except ValueError:
        return None
    if name != expected_name:
        return None
    normalized = _normalize_task_log_state(record, kind, float(envelope["source_mtime"]))
    if normalized is None:
        return None
    normalized_record, sort_time = normalized
    if normalized_record != record or record.get("status") not in {"passed", "failed", "cancelled"}:
        return None
    return record, sort_time, before


def _write_task_log_history(jobs_fd: int, record: dict, source_mtime: float) -> str:
    if record.get("status") not in {"passed", "failed", "cancelled"}:
        raise ValueError("只能归档终态任务日志")
    kind = str(record.get("kind") or "")
    name = _task_log_history_filename(kind, record.get("job_id"))
    envelope = {
        "schema_version": TASK_LOG_HISTORY_SCHEMA_VERSION,
        "kind": kind,
        "archived_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "source_mtime": float(source_mtime),
        "record_sha256": _task_log_history_record_digest(record),
        "job": record,
    }
    payload = (
        json.dumps(envelope, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode("utf-8")
    if len(payload) > TASK_LOG_HISTORY_MAX_BYTES:
        raise RuntimeError("规范化任务日志超过大小上限")
    temp_name = f".task-log-write-{os.getpid()}-{uuid.uuid4().hex}.tmp"
    flags = (
        os.O_WRONLY
        | os.O_CREAT
        | os.O_EXCL
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    descriptor = os.open(temp_name, flags, 0o600, dir_fd=jobs_fd)
    linked = False
    try:
        offset = 0
        while offset < len(payload):
            written = os.write(descriptor, payload[offset:])
            if written <= 0:
                raise OSError("任务日志写入没有进展")
            offset += written
        os.fchmod(descriptor, 0o440)
        os.fsync(descriptor)
        try:
            os.link(
                temp_name,
                name,
                src_dir_fd=jobs_fd,
                dst_dir_fd=jobs_fd,
                follow_symlinks=False,
            )
            linked = True
        except FileExistsError:
            existing = _read_task_log_history(jobs_fd, name, kind)
            if existing is None or existing[0].get("job_id") != record.get("job_id"):
                raise RuntimeError("任务日志历史文件发生受控名称冲突")
        finally:
            os.unlink(temp_name, dir_fd=jobs_fd)
        os.fsync(jobs_fd)
        if linked:
            published = _read_task_log_history(jobs_fd, name, kind)
            if published is None or published[0] != record:
                raise RuntimeError("任务日志历史发布后校验失败")
        return name
    finally:
        try:
            os.unlink(temp_name, dir_fd=jobs_fd)
        except FileNotFoundError:
            pass
        os.close(descriptor)


def _archive_task_log_current_at(
    jobs_fd: int,
    name: str,
    kind: str,
    *,
    replacement_job_id: str | None = None,
    cutoff: float | None = None,
) -> str | None:
    loaded = _read_task_log_state(jobs_fd, name)
    if loaded is None:
        return None
    source, file_mtime = loaded
    if source.get("job_id") == replacement_job_id:
        return None
    normalized = _normalize_task_log_state(source, kind, file_mtime)
    if normalized is None:
        return None
    record, sort_time = normalized
    if record.get("status") not in {"passed", "failed", "cancelled"}:
        return None
    if cutoff is not None and sort_time < cutoff:
        return None
    return _write_task_log_history(jobs_fd, record, file_mtime)


def _task_log_current_binding(path: Path) -> tuple[str, str] | None:
    candidate = os.path.abspath(os.fspath(path))
    jobs_parent = os.path.abspath(os.fspath(JOBS_DIR))
    for current_path, kind in TASK_LOG_CURRENT_STATE_FILES:
        if (
            os.path.abspath(os.fspath(current_path.parent)) == jobs_parent
            and os.path.abspath(os.fspath(current_path)) == candidate
        ):
            return current_path.name, kind
    return None


def _archive_task_log_before_current_replacement(path: Path, replacement: dict) -> None:
    binding = _task_log_current_binding(path)
    if binding is None:
        return
    name, kind = binding
    replacement_job_id = replacement.get("job_id") if isinstance(replacement, dict) else None
    with TASK_LOG_LOCK:
        try:
            jobs_fd = _open_task_log_directory()
        except FileNotFoundError:
            return
        try:
            _archive_task_log_current_at(
                jobs_fd,
                name,
                kind,
                replacement_job_id=(
                    replacement_job_id if type(replacement_job_id) is str else None
                ),
                cutoff=(
                    None
                    if kind == "cleaning"
                    else time.time() - TASK_LOG_RETENTION_SECONDS
                ),
            )
        finally:
            os.close(jobs_fd)


def _delete_expired_task_log_history(
    jobs_fd: int,
    name: str,
    kind: str,
    cutoff: float,
) -> bool:
    loaded = _read_task_log_history(jobs_fd, name, kind)
    if loaded is None:
        return False
    record, sort_time, frozen = loaded
    if sort_time >= cutoff:
        return False
    if _task_log_unresolved_blocker(record) and _task_log_blocker_is_current(jobs_fd, record):
        return False
    try:
        current = os.stat(name, dir_fd=jobs_fd, follow_symlinks=False)
    except OSError:
        return False
    if (
        not stat.S_ISREG(current.st_mode)
        or current.st_nlink != 1
        or current.st_uid not in {0, os.geteuid()}
        or stat.S_IMODE(current.st_mode) != 0o440
        or (
            current.st_dev,
            current.st_ino,
            current.st_size,
            current.st_mtime_ns,
            current.st_ctime_ns,
        ) != (
            frozen.st_dev,
            frozen.st_ino,
            frozen.st_size,
            frozen.st_mtime_ns,
            frozen.st_ctime_ns,
        )
    ):
        return False
    os.unlink(name, dir_fd=jobs_fd)
    os.fsync(jobs_fd)
    return True


def _task_log_unresolved_blocker(record: dict) -> bool:
    return bool(
        record.get("requires_manual_review") is True
        or record.get("needs_recovery") is True
    )


def _task_log_blocker_is_current(jobs_fd: int, record: dict) -> bool:
    kind = record.get("kind")
    job_id = record.get("job_id")
    for name, current_kind in _task_log_current_file_kinds().items():
        if current_kind != kind:
            continue
        loaded = _read_task_log_state(jobs_fd, name)
        if loaded is None:
            return False
        current = _normalize_task_log_state(loaded[0], current_kind, loaded[1])
        return bool(
            current is not None
            and current[0].get("job_id") == job_id
            and (
                current[0].get("status") in {"queued", "running"}
                or _task_log_unresolved_blocker(current[0])
            )
        )
    return False


def _maintain_task_log_history() -> None:
    cutoff = time.time() - TASK_LOG_RETENTION_SECONDS
    with TASK_LOG_LOCK:
        try:
            jobs_fd = _open_task_log_directory()
        except FileNotFoundError:
            return
        try:
            current_files = _task_log_current_file_kinds()
            for name, kind in current_files.items():
                _archive_task_log_current_at(
                    jobs_fd,
                    name,
                    kind,
                    cutoff=None if kind == "cleaning" else cutoff,
                )
            try:
                names = os.listdir(jobs_fd)
            except OSError:
                return
            for name in names:
                if type(name) is not str:
                    continue
                matched = TASK_LOG_HISTORY_NAME_RE.fullmatch(name)
                if matched is None:
                    continue
                if matched.group("kind") == "cleaning":
                    # Cleaning can happen months apart.  Keep this tiny
                    # maintenance history so the device page can always show
                    # the latest three uses, independent of the 30-day job-log
                    # presentation window.
                    continue
                _delete_expired_task_log_history(
                    jobs_fd,
                    name,
                    matched.group("kind"),
                    cutoff,
                )
        finally:
            os.close(jobs_fd)


def _write_current_task_state(path: Path, state: dict) -> None:
    _archive_task_log_before_current_replacement(path, state)
    atomic_json_file(path, state)


def _read_cleaning_state_strict() -> dict | None:
    """Read the session latch without treating corruption as an empty state."""
    if os.path.abspath(os.fspath(CLEANING_STATE_FILE.parent)) != os.path.abspath(os.fspath(JOBS_DIR)):
        raise RuntimeError("清洁记录状态文件必须位于任务目录")
    try:
        jobs_fd = _open_task_log_directory()
    except FileNotFoundError:
        return None
    try:
        try:
            os.stat(CLEANING_STATE_FILE.name, dir_fd=jobs_fd, follow_symlinks=False)
        except FileNotFoundError:
            return None
        loaded = _read_task_log_state(jobs_fd, CLEANING_STATE_FILE.name)
        if loaded is None:
            raise RuntimeError("清洁记录状态文件不可信")
        source, file_mtime = loaded
        normalized = _normalize_task_log_state(source, "cleaning", file_mtime)
        if normalized is None:
            raise RuntimeError("清洁记录状态内容无效")
        return source
    finally:
        os.close(jobs_fd)


def _cleaning_observation_details(status: dict) -> dict:
    media = status.get("media") if isinstance(status, dict) else None
    raw = media.get("cleaning") if isinstance(media, dict) else None
    details: dict = {}
    if isinstance(raw, dict):
        serial = raw.get("media_serial")
        if type(serial) is str and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", serial):
            details["media_serial"] = serial
        for field in (
            "cleaning_manufacturer", "cleaning_manufacture_date",
            "cleaning_barcode", "cleaning_media_type",
        ):
            value = raw.get(field)
            if type(value) is str:
                normalized = unicodedata.normalize("NFC", value)
                normalized = re.sub(r"[\x00-\x1f\x7f]+", " ", normalized).strip()
                if normalized:
                    details[field] = normalized[:96]
        for field in (
            "cleaning_used_count", "cleaning_remaining_count", "cleaning_max_uses",
        ):
            value = raw.get(field)
            if type(value) is int and 0 <= value <= 1_000_000:
                details[field] = value
        for field in (
            "cleaning_remaining_estimated", "cleaning_estimated_exhausted",
            "cleaning_expired", "cleaning_invalid",
        ):
            if type(raw.get(field)) is bool:
                details[field] = raw[field]
    device = status.get("device") if isinstance(status, dict) else None
    drive_serial = device.get("serial") if isinstance(device, dict) else None
    if type(drive_serial) is str and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", drive_serial):
        details["drive_serial"] = drive_serial
    return details


def _cleaning_observed_at(value: str | None) -> str:
    normalized = _task_log_timestamp(value)
    if normalized is not None:
        return normalized[0]
    return datetime.now().astimezone().isoformat(timespec="seconds")


def record_cleaning_observation(status: dict, observed_at: str | None = None) -> dict | None:
    """Project one physical cleaning session into the persistent task log."""
    media = status.get("media") if isinstance(status, dict) else None
    media_state = str(media.get("state") or "unknown") if isinstance(media, dict) else "unknown"
    generated_at = status.get("generated_at") if isinstance(status, dict) else None
    stamp = _cleaning_observed_at(observed_at or generated_at)
    details = _cleaning_observation_details(status)

    with CLEANING_LOG_LOCK:
        current = _read_cleaning_state_strict()
        current_active = bool(
            isinstance(current, dict)
            and _task_log_status(current.get("status")) == "running"
        )

        if media_state == "cleaning":
            incoming_serial = details.get("media_serial")
            current_serial = current.get("media_serial") if current_active else None
            incoming_used = details.get("cleaning_used_count")
            current_used = current.get("cleaning_used_count") if current_active else None
            started = _task_log_timestamp(current.get("started_at")) if current_active else None
            observed = _task_log_timestamp(stamp)
            active_seconds = (
                max(0.0, observed[1] - started[1])
                if started is not None and observed is not None
                else 0.0
            )
            # A cleaner can be ejected and reinserted between two 5-second
            # observations.  Its load counter then provides the only boundary.
            # Keep a grace period so the first load's counter can settle without
            # splitting one physical cleaning into two records.
            inferred_reinsert = bool(
                current_active
                and type(current_serial) is str
                and current_serial == incoming_serial
                and type(current_used) is int
                and type(incoming_used) is int
                and incoming_used > current_used
                and active_seconds >= CLEANING_COUNTER_ROLLOVER_MIN_SECONDS
            )
            if (
                current_active
                and (
                    (
                        type(current_serial) is str
                        and type(incoming_serial) is str
                        and current_serial != incoming_serial
                    )
                    or inferred_reinsert
                )
            ):
                completed = {
                    **current,
                    "status": "passed",
                    "phase": "recorded",
                    "updated_at": stamp,
                    "completed_at": stamp,
                    "message": "清洁带使用已记录",
                }
                _write_current_task_state(CLEANING_STATE_FILE, completed)
                current = completed
                current_active = False

            if not current_active:
                job_id = (
                    "cleaning-"
                    + datetime.now().astimezone().strftime("%Y%m%dT%H%M%S")
                    + "-"
                    + uuid.uuid4().hex[:8]
                )
                state = {
                    "job_id": job_id,
                    "status": "running",
                    "phase": "cleaning",
                    "created_at": stamp,
                    "started_at": stamp,
                    "updated_at": stamp,
                    "message": "检测到清洁带，正在记录本次使用",
                    **details,
                }
                _write_current_task_state(CLEANING_STATE_FILE, state)
                return state

            updated = dict(current)
            changed = False
            for key, value in details.items():
                previous = updated.get(key)
                if (
                    key == "cleaning_used_count"
                    and type(previous) is int
                    and type(value) is int
                    and value < previous
                ):
                    continue
                if (
                    key == "cleaning_remaining_count"
                    and type(previous) is int
                    and type(value) is int
                    and value > previous
                ):
                    continue
                if (
                    key == "cleaning_max_uses"
                    and type(previous) is int
                    and type(value) is int
                    and value != previous
                ):
                    continue
                if type(previous) is bool and previous and value is False:
                    continue
                if updated.get(key) != value:
                    updated[key] = value
                    changed = True
            if changed:
                updated["updated_at"] = stamp
                _write_current_task_state(CLEANING_STATE_FILE, updated)
                return updated
            return current

        # Transient/unknown states do not prove that a cleaning session ended.
        # Empty media or a Ready data tape do.
        if current_active and media_state in {"empty", "ready"}:
            completed = {
                **current,
                "status": "passed",
                "phase": "recorded",
                "updated_at": stamp,
                "completed_at": stamp,
                "message": "清洁带使用已记录",
            }
            _write_current_task_state(CLEANING_STATE_FILE, completed)
            return completed
        return current


def cleaning_media_monitor_loop() -> None:
    last_error = ""
    last_error_at = 0.0
    while True:
        try:
            snapshot = get_status(force=True)
            record_cleaning_observation(snapshot)
            maybe_auto_mount_known_media(snapshot)
            last_error = ""
        except Exception as exc:
            now = time.monotonic()
            error = type(exc).__name__
            if error != last_error or now - last_error_at >= 60:
                print(f"cleaning media observer failed: {error}", flush=True)
                last_error = error
                last_error_at = now
        time.sleep(CLEANING_MONITOR_INTERVAL_SECONDS)


def task_log_maintenance_loop() -> None:
    while True:
        try:
            _maintain_task_log_history()
        except Exception as exc:
            print(f"task log maintenance failed: {type(exc).__name__}", flush=True)
        time.sleep(TASK_LOG_MAINTENANCE_INTERVAL_SECONDS)


def task_logs_snapshot(
    limit: int = TASK_LOG_DEFAULT_LIMIT,
    *,
    kind_filter: str | None = None,
) -> dict:
    if type(limit) is not int or not 1 <= limit <= TASK_LOG_MAX_LIMIT:
        raise ValueError(f"limit 必须是 1 到 {TASK_LOG_MAX_LIMIT} 的整数")
    if kind_filter not in {None, "cleaning"}:
        raise ValueError("任务日志类型筛选无效")
    try:
        # Query-time maintenance is a fallback for workers that reached a
        # terminal current state between background maintenance intervals.
        _maintain_task_log_history()
    except (OSError, RuntimeError, TypeError, ValueError):
        # Log availability must not mutate or weaken current job authority.
        # The snapshot below still returns every independently readable source.
        pass
    cutoff = time.time() - TASK_LOG_RETENTION_SECONDS
    generated_at = datetime.now().astimezone().isoformat(timespec="seconds")
    empty = {
        "generated_at": generated_at,
        "jobs": [],
        "count": 0,
        "total": 0,
        "limit": limit,
        "has_more": False,
        "source_available": False,
        "retention_days": None if kind_filter == "cleaning" else TASK_LOG_RETENTION_DAYS,
    }
    directory_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    try:
        jobs_fd = os.open(JOBS_DIR, directory_flags)
    except OSError:
        return empty
    try:
        directory_info = os.fstat(jobs_fd)
        if (
            not stat.S_ISDIR(directory_info.st_mode)
            or directory_info.st_uid not in {0, os.geteuid()}
            or directory_info.st_mode & 0o022
        ):
            return empty
        current_files = _task_log_current_file_kinds()
        current_candidates: list[tuple[int, str, str, int, bool]] = []
        history_candidates: list[tuple[int, str, str, int, bool]] = []
        try:
            names = os.listdir(jobs_fd)
        except OSError:
            return empty
        for name in names:
            if type(name) is not str:
                continue
            classified = _task_log_file_kind(name, current_files)
            if classified is None:
                continue
            kind, current = classified
            if kind_filter is not None and kind != kind_filter:
                continue
            try:
                info = os.stat(name, dir_fd=jobs_fd, follow_symlinks=False)
            except OSError:
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            candidate = (int(info.st_mtime_ns), name, kind, int(info.st_size), current)
            (current_candidates if current else history_candidates).append(candidate)
        current_candidates.sort(reverse=True)
        history_candidates.sort(reverse=True)
        history_scan_limit = min(
            TASK_LOG_MAX_HISTORY_SCAN,
            max(TASK_LOG_MIN_HISTORY_SCAN, limit * 8),
        )
        candidates = current_candidates + history_candidates[:history_scan_limit]

        deduplicated: dict[str, tuple[dict, float]] = {}
        read_bytes = 0
        for _mtime_ns, name, kind, candidate_size, current in candidates:
            generated_history = TASK_LOG_HISTORY_NAME_RE.fullmatch(name) is not None
            candidate_limit = (
                TASK_LOG_HISTORY_MAX_BYTES if generated_history else TASK_LOG_MAX_STATE_BYTES
            )
            if (
                candidate_size < 2
                or candidate_size > candidate_limit
                or read_bytes + candidate_size > TASK_LOG_MAX_READ_BYTES
            ):
                continue
            read_bytes += candidate_size
            if generated_history:
                loaded_history = _read_task_log_history(jobs_fd, name, kind)
                if loaded_history is None:
                    continue
                record, sort_time, _history_identity = loaded_history
            else:
                loaded = _read_task_log_state(jobs_fd, name)
                if loaded is None:
                    continue
                source, file_mtime = loaded
                normalized = _normalize_task_log_state(source, kind, file_mtime)
                if normalized is None:
                    continue
                record, sort_time = normalized
            if (
                sort_time < cutoff
                and not (kind_filter == "cleaning" and record.get("kind") == "cleaning")
                and not (
                    (current and record.get("status") in {"queued", "running"})
                    or _task_log_unresolved_blocker(record)
                )
            ):
                continue
            existing = deduplicated.get(record["job_id"])
            if existing is None:
                deduplicated[record["job_id"]] = record, sort_time
                continue
            existing_record, existing_time = existing
            if sort_time >= existing_time:
                if record["kind"] == existing_record["kind"]:
                    record = {**existing_record, **record}
                deduplicated[record["job_id"]] = record, sort_time
            elif record["kind"] == existing_record["kind"]:
                deduplicated[record["job_id"]] = ({**record, **existing_record}, existing_time)
        ordered = sorted(
            deduplicated.values(),
            key=lambda item: (item[1], item[0]["job_id"]),
            reverse=True,
        )
    finally:
        os.close(jobs_fd)

    total = len(ordered)
    jobs = [record for record, _sort_time in ordered[:limit]]
    return {
        "generated_at": generated_at,
        "jobs": jobs,
        "count": len(jobs),
        "total": total,
        "limit": limit,
        "has_more": total > len(jobs),
        "source_available": True,
        "retention_days": None if kind_filter == "cleaning" else TASK_LOG_RETENTION_DAYS,
    }


def cleaning_history_snapshot() -> dict:
    """Return only the three most recent cleaning sessions for device status."""
    return task_logs_snapshot(3, kind_filter="cleaning")


def _task_log_limit_from_query(query: str) -> int:
    values = parse_qs(query, keep_blank_values=True).get("limit")
    if values is None:
        return TASK_LOG_DEFAULT_LIMIT
    if len(values) != 1 or not re.fullmatch(r"[0-9]{1,4}", values[0]):
        raise ValueError(f"limit 必须是 1 到 {TASK_LOG_MAX_LIMIT} 的整数")
    limit = int(values[0])
    if not 1 <= limit <= TASK_LOG_MAX_LIMIT:
        raise ValueError(f"limit 必须是 1 到 {TASK_LOG_MAX_LIMIT} 的整数")
    return limit


def _normalize_tape_search_text(value: str) -> str:
    normalized = unicodedata.normalize("NFKC", value).replace("\\", "/").casefold()
    return re.sub(r"\s+", " ", normalized).strip()


def _validated_tape_search_query(query: str) -> tuple[str, tuple[str, ...]]:
    if type(query) is not str:
        raise ValueError("搜索词无效")
    raw = query.strip()
    if (
        not raw
        or len(raw) > TAPE_SEARCH_MAX_QUERY_CHARS
        or len(raw.encode("utf-8")) > TAPE_SEARCH_MAX_QUERY_BYTES
        or any(ord(character) < 32 or ord(character) == 127 for character in raw)
    ):
        raise ValueError(f"搜索词必须为 1 到 {TAPE_SEARCH_MAX_QUERY_CHARS} 个有效字符")
    normalized = _normalize_tape_search_text(raw)
    if not normalized:
        raise ValueError("搜索词不能为空")
    return raw, tuple(normalized.split(" "))


def _tape_search_public_text(value: object, *, maximum: int = 256) -> str | None:
    if type(value) is not str:
        return None
    text = unicodedata.normalize("NFC", value).strip()
    if not text or len(text) > maximum or any(
        ord(character) < 32 or ord(character) == 127 for character in text
    ):
        return None
    return text


def _catalog_file_search_entries() -> tuple[list[dict], int, int]:
    """Read one lock-consistent, offline snapshot of every cartridge catalog."""
    entries: list[dict] = []
    scanned_file_count = 0
    with tape_catalog.catalog_lock(CHECKSUM_DIR):
        media_root = Path(CHECKSUM_DIR) / "media"
        try:
            media_fd = tape_catalog._open_directory_no_follow(media_root)
        except FileNotFoundError:
            return [], 0, 0
        try:
            media_info = os.fstat(media_fd)
            if (
                not stat.S_ISDIR(media_info.st_mode)
                or media_info.st_uid not in {0, os.geteuid()}
                or media_info.st_mode & 0o022
            ):
                raise RuntimeError("磁带目录索引根目录不可信")
            media_names = sorted(os.listdir(media_fd))
            for media_serial in media_names:
                try:
                    serial = tape_catalog.safe_media_serial(media_serial)
                except ValueError as exc:
                    raise RuntimeError("磁带目录索引含无效介质目录") from exc
                named = os.stat(media_serial, dir_fd=media_fd, follow_symlinks=False)
                if not stat.S_ISDIR(named.st_mode):
                    raise RuntimeError("磁带目录索引含非目录介质项")
                child_fd = os.open(
                    media_serial,
                    os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0)
                    | getattr(os, "O_NOFOLLOW", 0),
                    dir_fd=media_fd,
                )
                try:
                    held = os.fstat(child_fd)
                    current = os.stat(media_serial, dir_fd=media_fd, follow_symlinks=False)
                    if (
                        (held.st_dev, held.st_ino) != (current.st_dev, current.st_ino)
                        or held.st_uid not in {0, os.geteuid()}
                        or held.st_mode & 0o022
                    ):
                        raise RuntimeError("磁带目录索引介质目录不可信")
                finally:
                    os.close(child_fd)

                volume_path = tape_catalog.volume_path(serial, CHECKSUM_DIR)
                try:
                    volume_info = os.lstat(volume_path)
                except FileNotFoundError:
                    volume = {"media_serial": serial}
                else:
                    if not stat.S_ISREG(volume_info.st_mode) or volume_info.st_nlink != 1:
                        raise RuntimeError("磁带卷索引不是可信普通文件")
                    volume = tape_catalog.read_json(volume_path)
                    if not volume or volume.get("media_serial") != serial:
                        raise RuntimeError("磁带卷索引损坏或介质身份不一致")

                record_paths = tape_catalog._iter_record_paths(serial, CHECKSUM_DIR)
                scanned_file_count += len(record_paths)
                records_by_path: dict[str, dict] = {}
                for record_path in record_paths:
                    record = tape_catalog.read_json(record_path)
                    if not record:
                        raise RuntimeError("磁带文件目录索引损坏")
                    try:
                        tape_path = tape_catalog.safe_tape_path(record.get("tape_path"))
                    except (TypeError, ValueError) as exc:
                        raise RuntimeError("磁带文件目录索引路径无效") from exc
                    size = record.get("size")
                    catalog_state = record.get("catalog_state")
                    present_on_last_sync = record.get("present_on_last_sync")
                    if (
                        record.get("record_type") != "media-sha256"
                        or record.get("media_serial") != serial
                        or record.get("tape_path") != tape_path
                        or record.get("name") != Path(tape_path).name
                        or type(size) is not int
                        or size < 0
                        or catalog_state not in {"present", "untracked", "missing", "logically-deleted"}
                        or (present_on_last_sync is not None and type(present_on_last_sync) is not bool)
                    ):
                        raise RuntimeError("磁带文件目录索引字段无效")
                    previous = records_by_path.get(tape_path)
                    if previous is not None:
                        if previous != record:
                            raise RuntimeError("同一磁带路径存在冲突目录记录")
                        continue
                    records_by_path[tape_path] = record
                    if (
                        present_on_last_sync is not True
                        or catalog_state not in {"present", "untracked"}
                    ):
                        continue
                    name = Path(tape_path).name
                    entries.append({
                        "media_serial": serial,
                        "tape_serial": _tape_search_public_text(volume.get("tape_serial"), maximum=64),
                        "barcode": _tape_search_public_text(volume.get("barcode"), maximum=64),
                        "volume_name": _tape_search_public_text(volume.get("volume_name")),
                        "catalog_synced_at": _tape_search_public_text(
                            volume.get("last_catalog_sync_at") or volume.get("catalog_updated_at"),
                            maximum=64,
                        ),
                        "tape_path": tape_path,
                        "name": name,
                        "size": size,
                        "archived_at": _tape_search_public_text(
                            record.get("archived_at") or record.get("completed_at"),
                            maximum=64,
                        ),
                        "_normalized_path": _normalize_tape_search_text(tape_path),
                        "_normalized_name": _normalize_tape_search_text(name),
                    })
        finally:
            os.close(media_fd)
    return entries, len(media_names), scanned_file_count


def catalog_file_search(query: str, *, limit: int = TAPE_SEARCH_DEFAULT_LIMIT, offset: int = 0) -> dict:
    raw_query, terms = _validated_tape_search_query(query)
    if type(limit) is not int or not 1 <= limit <= TAPE_SEARCH_MAX_LIMIT:
        raise ValueError(f"limit 必须是 1 到 {TAPE_SEARCH_MAX_LIMIT} 的整数")
    if type(offset) is not int or not 0 <= offset <= TAPE_SEARCH_MAX_OFFSET:
        raise ValueError(f"offset 必须是 0 到 {TAPE_SEARCH_MAX_OFFSET} 的整数")
    normalized_query = _normalize_tape_search_text(raw_query)
    entries, media_count, scanned_file_count = _catalog_file_search_entries()
    matches: list[tuple[tuple, dict]] = []
    for entry in entries:
        normalized_path = entry["_normalized_path"]
        if not all(term in normalized_path for term in terms):
            continue
        normalized_name = entry["_normalized_name"]
        if normalized_name == normalized_query:
            rank = 0
        elif normalized_name.startswith(normalized_query):
            rank = 1
        elif normalized_query in normalized_name:
            rank = 2
        elif normalized_query in normalized_path:
            rank = 3
        else:
            rank = 4
        public = {key: value for key, value in entry.items() if not key.startswith("_")}
        matches.append(((rank, normalized_path, entry["media_serial"], entry["tape_path"]), public))
    matches.sort(key=lambda item: item[0])
    total = len(matches)
    page = [item for _rank, item in matches[offset:offset + limit]]
    matching_tapes_by_serial: dict[str, dict] = {}
    for _rank, item in matches:
        serial = item["media_serial"]
        summary = matching_tapes_by_serial.get(serial)
        if summary is None:
            summary = {
                "media_serial": serial,
                "tape_serial": item["tape_serial"],
                "barcode": item["barcode"],
                "volume_name": item["volume_name"],
                "catalog_synced_at": item["catalog_synced_at"],
                "match_count": 0,
            }
            matching_tapes_by_serial[serial] = summary
        summary["match_count"] += 1
    matching_tapes = list(matching_tapes_by_serial.values())
    return {
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "query": raw_query,
        "results": page,
        "count": len(page),
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": offset + len(page) < total,
        "matching_tape_count": len(matching_tapes),
        "matching_tapes": matching_tapes,
        "scanned_media_count": media_count,
        "scanned_file_count": scanned_file_count,
        "searchable_file_count": len(entries),
        "semantics": "Unicode NFKC 与大小写折叠；空格分词且全部词必须命中完整磁带路径；仅搜索最近目录同步仍存在的文件",
    }


def _tape_search_parameters_from_query(query: str) -> tuple[str, int, int]:
    try:
        values = parse_qs(
            query,
            keep_blank_values=True,
            strict_parsing=True,
            max_num_fields=3,
        )
    except ValueError as exc:
        raise ValueError("搜索参数无效") from exc
    if set(values) - {"q", "limit", "offset"} or len(values.get("q", [])) != 1:
        raise ValueError("搜索参数无效")
    raw_query = values["q"][0]

    def integer(name: str, default: int, maximum: int) -> int:
        supplied = values.get(name)
        if supplied is None:
            return default
        if len(supplied) != 1 or not re.fullmatch(r"[0-9]{1,5}", supplied[0]):
            raise ValueError(f"{name} 参数无效")
        result = int(supplied[0])
        minimum = 1 if name == "limit" else 0
        if not minimum <= result <= maximum:
            raise ValueError(f"{name} 参数超出范围")
        return result

    return (
        raw_query,
        integer("limit", TAPE_SEARCH_DEFAULT_LIMIT, TAPE_SEARCH_MAX_LIMIT),
        integer("offset", 0, TAPE_SEARCH_MAX_OFFSET),
    )


def progress_snapshot() -> dict:
    """Return worker-published state only; never inspect LTFS or the tape device."""
    archive = archive_job_snapshot()
    maintenance_snapshot_fn = globals().get("maintenance_job_snapshot")
    maintenance_snapshot = (
        maintenance_snapshot_fn()
        if callable(maintenance_snapshot_fn)
        else {"status": "none"}
    )
    snapshot = {
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "task_control": public_task_control(),
        "archive_job": public_job_state(archive),
        "eject_job": public_job_state(eject_job_snapshot()),
        "reload_job": public_job_state(reload_job_snapshot()),
        "maintenance_job": public_job_state(maintenance_snapshot),
        "format_job": public_job_state(format_job_snapshot()),
        "verify_job": public_job_state(verify_job_snapshot()),
        "delete_job": public_delete_job_state(delete_job_snapshot()),
        "register_job": public_register_job_state(register_job_snapshot()),
        "batch_job": public_batch_job_state(batch_job_snapshot()),
        "import_job": public_job_state(import_job_snapshot()),
        "staging_cleanup_job": public_staging_cleanup_job_state(staging_cleanup_job_snapshot()),
        "polling_semantics": "仅读取本地任务状态文件，不访问 LTFS 或磁带设备",
    }
    snapshot['tape_capacity'] = tape_capacity_snapshot(archive, jobs=snapshot.values())
    return snapshot


def default_format_labels(candidate: dict) -> tuple[str, str]:
    compact = re.sub(r"[^A-Za-z0-9]", "", candidate["media_serial"]).upper()
    if len(compact) < 6:
        raise RuntimeError("介质序列号无法生成 LTFS 标签")
    tape_serial = compact[:6]
    barcode = re.sub(r"[^A-Za-z0-9]", "", str(candidate.get("barcode") or "")).upper()
    if not barcode:
        barcode = tape_serial
    return tape_serial, f"LTO{candidate['media_generation']}-{compact}-{barcode}"


def normalize_format_barcode(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("条码必须是字符串")
    value = value.strip().upper()
    if not re.fullmatch(r"[A-Z0-9]{6}", value):
        raise ValueError("条码须为 6 个英文字母或数字")
    return value


def normalize_format_volume_name(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("卷标必须是字符串")
    value = value.strip(' ')
    if value and not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", value):
        raise ValueError("卷标须为 1–64 个英文字母、数字或 . _ -，不支持空格及中文")
    return value.upper()


def create_format_preflight(client_ip: str) -> dict:
    require_write_mode()
    with TAPE_CONTROL_LOCK, tape_start_lock(), DEVICE_PROBE_LOCK:
        if any_tape_job_active() or register_job_active() or import_job_active():
            raise RuntimeError("另一个磁带任务正在运行，不能格式化")
        current = format_job_snapshot()
        if MAINTENANCE_FLAG.exists():
            raise RuntimeError("设备处于维护模式")
        lock_fd = acquire_operation_lock()
        try:
            candidate = inspect_format_candidate()
        finally:
            release_operation_lock(lock_fd)
        if current.get("media_serial") == candidate["media_serial"]:
            if current.get("requires_manual_review") is True:
                raise RuntimeError("该介质存在结果不确定的格式化记录，禁止再次格式化")
            # A successful format is still a valid new-format candidate.  The
            # destructive confirmation in the format dialog is the explicit
            # guard against accidentally erasing the cartridge; do not block
            # a user who intentionally wants to format it again.
        tape_serial, default_volume_name = default_format_labels(candidate)
        default_barcode = re.sub(r"[^A-Za-z0-9]", "", str(candidate.get("barcode") or tape_serial)).upper()
        if not re.fullmatch(r"[A-Z0-9]{6}", default_barcode):
            default_barcode = tape_serial
        token = secrets.token_urlsafe(32)
        now = time.monotonic()
        with FORMAT_PREFLIGHT_LOCK:
            for old, record in list(FORMAT_PREFLIGHTS.items()):
                if record["expires"] <= now:
                    FORMAT_PREFLIGHTS.pop(old, None)
            while len(FORMAT_PREFLIGHTS) >= 32:
                FORMAT_PREFLIGHTS.pop(next(iter(FORMAT_PREFLIGHTS)))
            FORMAT_PREFLIGHTS[token] = {
                "client_ip": str(client_ip),
                "media_serial": candidate["media_serial"],
                "expires": now + FORMAT_PREFLIGHT_TTL_SECONDS,
            }
        return {**candidate, "tape_serial": tape_serial, "default_barcode": default_barcode, "default_volume_name": default_volume_name,
                "preflight_token": token, "expires_in_seconds": FORMAT_PREFLIGHT_TTL_SECONDS}


def start_format_job(data: dict, client_ip: str) -> dict:
    require_write_mode()
    if data.get("confirm") is not True:
        raise ValueError("必须明确确认不可逆格式化")
    requested_barcode = normalize_format_barcode(data.get("barcode", ""))
    requested_volume_name = normalize_format_volume_name(data.get("volume_name", ""))
    token = str(data.get("preflight_token") or "")
    confirmation = str(data.get("confirmation") or "")
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK, DEVICE_PROBE_LOCK:
        with FORMAT_PREFLIGHT_LOCK:
            record = FORMAT_PREFLIGHTS.get(token)
        if not record or record["expires"] <= time.monotonic():
            raise ValueError("格式化预检已失效，请重新预检")
        if record["client_ip"] != str(client_ip):
            raise ValueError("格式化预检与当前客户端不匹配")
        if confirmation != "确认清空":
            raise ValueError("确认短语不正确")
        if any_tape_job_active() or register_job_active() or import_job_active():
            raise RuntimeError("另一个磁带任务正在运行，不能格式化")
        if MAINTENANCE_FLAG.exists():
            raise RuntimeError("设备处于维护模式")
        lock_fd = acquire_operation_lock()
        try:
            candidate = inspect_format_candidate()
            if candidate["media_serial"] != record["media_serial"]:
                raise RuntimeError("介质已更换，拒绝格式化")
            tape_serial, default_volume_name = default_format_labels(candidate)
            tape_serial = requested_barcode or tape_serial
            volume_name = requested_volume_name or default_volume_name
            created = datetime.now().astimezone().isoformat(timespec="seconds")
            job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
            unit = f"fnos-tape-format-{job_id.lower()}"
            JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
            spec_path = JOBS_DIR / f"{job_id}.format.json"
            spec = {
                "job_id": job_id,
                "unit": unit + ".service",
                "created_at": created,
                "media_serial": candidate["media_serial"],
                "drive_serial": EXPECTED_DRIVE_SERIAL,
                "tape_serial": tape_serial,
                "volume_name": volume_name,
                "state_file": str(FORMAT_STATE_FILE),
            }
            atomic_json_file(spec_path, spec)
            state = {**spec, "status": "queued", "phase": "queued", "updated_at": created, "format_started": False, "requires_manual_review": False}
            _write_current_task_state(FORMAT_STATE_FILE, state)
            atomic_json_file(MAINTENANCE_FLAG, {"job_id": job_id, "operation": "format", "created_at": created})
            command = [
                "systemd-run", "--unit=" + unit, "--collect",
                "--property=Type=exec", "--property=NoNewPrivileges=yes",
                "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
                "--property=ProtectSystem=strict", "--property=ReadWritePaths=" + f"{JOBS_DIR} {CHECKSUM_DIR} /run",
                "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
                "--property=RestrictSUIDSGID=yes", "--property=LockPersonality=yes",
                "--property=MemoryDenyWriteExecute=yes", "--property=TimeoutStopSec=900",
                "--property=RuntimeMaxSec=2400",
                "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
                "--setenv=TAPE_MONITOR_EXPECTED_DRIVE_SERIAL=" + str(EXPECTED_DRIVE_SERIAL),
                *(["--setenv=" + name + "=" + value for name, value in zip(
                    ("TAPE_MONITOR_ST_DEVICE", "TAPE_MONITOR_NST_DEVICE", "TAPE_MONITOR_SG_DEVICE"),
                    configured_devices(),
                )] if configured_devices() is not None else []),
                "--setenv=TAPE_MONITOR_LTFS_MOUNT=" + str(TAPE_MOUNT_DIR),
                "--setenv=TAPE_MONITOR_LTFS_SERVICE=" + str(LTFS_SERVICE),
                "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
                "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
                "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(CHECKSUM_DIR),
                "--setenv=TAPE_MONITOR_FORMAT_STATE=" + str(FORMAT_STATE_FILE),
                "--setenv=TAPE_MONITOR_MAINTENANCE_FLAG=" + str(MAINTENANCE_FLAG),
                "--working-directory=" + str(APP_DIR),
                "/usr/bin/python3", str(FORMAT_WORKER), str(spec_path),
            ]
            started = run(command, timeout=20)
            with FORMAT_PREFLIGHT_LOCK:
                FORMAT_PREFLIGHTS.pop(token, None)
            if not started["ok"]:
                state.update({"status": "failed", "phase": "launch-failed", "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"), "error": "启动格式化任务失败：" + started["output"], "requires_manual_review": bool(started["timed_out"])})
                _write_current_task_state(FORMAT_STATE_FILE, state)
                if not started["timed_out"]:
                    try:
                        marker = json.loads(MAINTENANCE_FLAG.read_text(encoding="utf-8"))
                        if marker.get("job_id") == job_id:
                            MAINTENANCE_FLAG.unlink(missing_ok=True)
                    except (OSError, ValueError, json.JSONDecodeError):
                        pass
                raise RuntimeError(state["error"])
            return {**state, "launcher": started}
        finally:
            release_operation_lock(lock_fd)


def _paths_overlap(left: str, right: str) -> bool:
    return left == right or left.startswith(right + "/") or right.startswith(left + "/")


def _staging_only_registration_scope(names: list[str]) -> list[str]:
    """Admit NAS-only hashing without touching the tape or changing its queue."""
    reservation = task_control_snapshot()
    if reservation.get("status") in {"pause-requested", "paused", "resuming", "blocked"}:
        raise RuntimeError("原任务已保留，请先继续或释放，再登记新文件")
    snapshots = {key: snapshot() for key, snapshot in (
        ("archive", archive_job_snapshot), ("verify", verify_job_snapshot),
        ("batch", batch_job_snapshot), ("cleanup", staging_cleanup_job_snapshot),
        ("eject", eject_job_snapshot), ("reload", reload_job_snapshot),
        ("delete", delete_job_snapshot), ("format", format_job_snapshot),
        ("import", import_job_snapshot), ("register", register_job_snapshot),
    )}
    if any(job.get("requires_manual_review") is True for job in snapshots.values()):
        raise RuntimeError("有任务需要人工复核，暂时不能登记新文件")
    active = lambda job: job.get("status") in {"queued", "running"}
    if any(active(snapshots[key]) for key in ("archive", "eject", "reload", "delete", "format", "import", "register")):
        raise RuntimeError("当前写带、设备或暂存任务不允许并行登记")
    protected = set()
    batch = snapshots["batch"]
    if active(batch):
        if batch.get("phase") not in {"starting-verify", "verifying", "starting-cleanup", "cleaning", "starting-eject"}:
            raise RuntimeError("仅在原队列的回读及后续阶段允许独立登记")
        spec = _trusted_batch_workflow_spec(batch["job_id"])
        if not spec["options"]["verify"]:
            raise RuntimeError("原队列不是回读队列")
        protected.update(path[len("Archive/"):] if spec.get("workflow_kind") == "verify" and path.startswith("Archive/")
                         else path for path in spec["names"])
    if active(snapshots["cleanup"]) and not (active(batch) and batch.get("phase") == "cleaning"
                                              and batch.get("cleanup_job_id") == snapshots["cleanup"].get("job_id")):
        raise RuntimeError("独立暂存清理期间暂不登记")
    verify = snapshots["verify"]
    if active(verify):
        job_id = str(verify.get("job_id") or "")
        if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id):
            raise RuntimeError("回读任务身份无效")
        spec = _read_trusted_json_file(JOBS_DIR / f"{job_id}.verify.json")
        if spec.get("job_id") != job_id or not isinstance(spec.get("items"), list) or not spec["items"]:
            raise RuntimeError("无法确认原回读队列范围")
        try:
            for item in spec["items"]:
                path = staging_cleanup.canonical_tape_path(item["tape_path"])
                if path.startswith("Archive/"):
                    protected.add(safe_staging_path(path[len("Archive/"):]))
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError("无法确认原回读队列范围") from exc
    if any(_paths_overlap(name, old) for name in names for old in protected):
        raise RuntimeError("待登记文件属于原回读队列，不能在运行期间重新登记")
    return sorted(protected)


def _independent_registration_active() -> bool:
    job = register_job_snapshot()
    if job.get("status") not in {"queued", "running"} or job.get("staging_only") is not True:
        return False
    job_id = str(job.get("job_id") or "")
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id):
        return False
    try:
        spec = _read_trusted_json_file(JOBS_DIR / f"{job_id}.register.json")
        return spec.get("job_id") == job_id and spec.get("staging_only") is True
    except (OSError, ValueError, RuntimeError):
        return False


def register_operation_lock_is_free() -> bool:
    try:
        with tape_catalog.FileLockLease(REGISTER_LOCK, mode=0o660) as lease:
            fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            lease.require_live()
        return True
    except (OSError, RuntimeError):
        return False


def start_register_batch_job(
    raw_names: list[str],
    source_labels: list[str] | None = None,
    *,
    batch_workflow_job_id: str | None = None,
) -> dict:
    if not isinstance(raw_names, list) or not raw_names:
        raise ValueError("没有待登记的队列文件")
    if len(raw_names) > REGISTER_QUEUE_MAX_FILES:
        raise ValueError(f"一次最多登记 {REGISTER_QUEUE_MAX_FILES} 个文件")
    if not all(isinstance(value, str) for value in raw_names):
        raise ValueError("待登记文件名必须是字符串")
    names = [safe_staging_path(value) for value in raw_names]
    if len(set(names)) != len(names):
        raise ValueError("待登记队列包含重复文件")
    if sum(len(name.encode("utf-8")) for name in names) > REGISTER_QUEUE_MAX_PATH_BYTES:
        raise ValueError("待登记文件路径总长度超过安全上限")
    if source_labels is not None and len(source_labels) != len(names):
        raise ValueError("登记来源信息数量不匹配")

    with TAPE_CONTROL_LOCK, tape_start_lock(), STAGING_LOCK:
        if MAINTENANCE_FLAG.exists():
            raise RuntimeError("系统维护中，暂时不能登记队列文件")
        staging_only = batch_workflow_job_id is None
        protected_names = _staging_only_registration_scope(names) if staging_only else []
        if not staging_only:
            _ensure_no_conflicting_tape_job(ignore_batch_job_id=batch_workflow_job_id)
        if import_job_active():
            raise RuntimeError("飞牛文件夹导入任务正在运行，暂时不能登记其他文件")
        current = register_job_snapshot()
        if register_job_active(current):
            raise RuntimeError(f"暂存登记任务 {current.get('job_id')} 正在运行")
        if not REGISTER_WORKER.is_file():
            raise RuntimeError("手工复制文件登记 worker 不存在")

        items = []
        for index, name in enumerate(names):
            source = staging_payload_path(STAGING_DIR, name)
            sidecar = staging_sidecar_path(STAGING_DIR, name)
            try:
                assert_safe_regular_file(STAGING_DIR, name)
            except (FileNotFoundError, NotADirectoryError, ValueError):
                raise FileNotFoundError(f"待登记的 staging 文件不存在或不是普通文件：{name}")
            if sidecar.exists():
                try:
                    with open_staging_sidecar_no_follow(STAGING_DIR, name) as opened:
                        metadata = json.load(opened[0])
                    if tape_catalog.safe_sha256(metadata.get("sha256")) and metadata_matches_stat(metadata, source.lstat()):
                        tape_catalog.record_staging(metadata, CHECKSUM_DIR)
                        raise ValueError(f"该文件已经完成 SHA-256 登记：{name}")
                except ValueError as exc:
                    if str(exc).startswith("该文件已经完成 SHA-256 登记："):
                        raise
                except (OSError, TypeError, json.JSONDecodeError):
                    pass
                raise RuntimeError(f"staging 元数据已存在但不可信，请人工检查：{name}")
            info = source.lstat()
            if info.st_size < 0 or info.st_size > staging_max_file_bytes():
                raise ValueError(f"文件超过单文件暂存上限：{name}")
            items.append({
                "name": name,
                "relative_path": name,
                "source": str((source_labels or [])[index] if source_labels is not None else "手工复制到 staging")[:512],
                "expected_size": info.st_size,
                "expected_mtime_ns": info.st_mtime_ns,
                "expected_dev": info.st_dev,
                "expected_ino": info.st_ino,
            })

        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-register-{job_id.lower()}"
        created = datetime.now().astimezone().isoformat(timespec="seconds")
        results_file = JOBS_DIR / f"{job_id}.register-results.json"
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "staging_only": staging_only,
            "protected_names": protected_names,
            "created_at": created,
            "state_file": str(REGISTER_STATE_FILE),
            "results_file": str(results_file),
            "name": names[0],
            "names": names,
            "items": items,
        }
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.register.json"
        atomic_json_file(spec_path, spec)
        state = {
            "job_id": job_id,
            "unit": unit + ".service",
            "staging_only": staging_only,
            "created_at": created,
            "status": "queued",
            "phase": "queued",
            "updated_at": created,
            "current_name": names[0],
            "current_bytes": 0,
            "current_size": items[0]["expected_size"],
            "processed_bytes": 0,
            "total_bytes": sum(item["expected_size"] for item in items),
            "total_files": len(items),
            "completed_files": 0,
            "failed_files": 0,
            "skipped_files": 0,
        }
        _write_current_task_state(REGISTER_STATE_FILE, state)
        writable = f"{STAGING_DIR} {JOBS_DIR} {CHECKSUM_DIR} /run"
        command = [
            "systemd-run", "--unit=" + unit, "--collect",
            "--property=Type=exec", "--property=NoNewPrivileges=yes",
            "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
            "--property=ProtectSystem=strict", "--property=ReadWritePaths=" + writable,
            "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
            "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
            "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
            "--property=Nice=10", "--property=IOSchedulingClass=best-effort",
            "--property=IOSchedulingPriority=7", "--property=RuntimeMaxSec=172800",
            "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
            "--setenv=TAPE_MONITOR_STAGING_DIR=" + str(STAGING_DIR),
            "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
            "--setenv=TAPE_MONITOR_REGISTER_STATE=" + str(REGISTER_STATE_FILE),
            "--setenv=TAPE_MONITOR_REGISTER_LOCK=" + str(REGISTER_LOCK),
            "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(CHECKSUM_DIR),
            "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
            "--setenv=TAPE_MONITOR_STAGING_OPERATION_LOCK=" + str(STAGING_OPERATION_LOCK),
            "--working-directory=" + str(APP_DIR),
            "/usr/bin/python3", str(REGISTER_WORKER), str(spec_path),
        ]
        started = run(command, timeout=20)
        if not started["ok"]:
            state.update({"status": "failed", "phase": "launch-failed", "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"), "error": "启动 SHA-256 登记失败：" + started["output"]})
            _write_current_task_state(REGISTER_STATE_FILE, state)
            raise RuntimeError(state["error"])
        return {**state, "launcher": started}


def start_register_job(raw_name: str, source_label: str = "") -> dict:
    return start_register_batch_job([raw_name], [source_label or "手工复制到 staging"])


def folder_import_preflight(raw_path: str) -> dict:
    """Perform a bounded, advisory scan used only for the >100-file prompt."""
    source_dir, _source_root = validate_import_directory(
        raw_path,
        IMPORT_ROOTS,
        (APP_DIR, STAGING_DIR, TAPE_MOUNT_DIR),
    )
    source_device = source_dir.lstat().st_dev
    file_count = 0
    total_bytes = 0
    skipped_hidden = 0
    extension_stats: dict[str, dict[str, int]] = {}

    def result(*, lower_bound: bool, compression_recommended: bool) -> dict:
        extensions = [
            {
                "extension": extension,
                "file_count": counts["file_count"],
                "total_bytes": counts["total_bytes"],
            }
            for extension, counts in sorted(extension_stats.items())
        ]
        return {
            "file_count": file_count,
            "file_count_is_lower_bound": lower_bound,
            "total_bytes": total_bytes,
            "total_bytes_is_lower_bound": lower_bound,
            "skipped_hidden": skipped_hidden,
            "compression_recommended": compression_recommended,
            "recommendation_threshold": IMPORT_COMPRESSION_RECOMMEND_FILES,
            "supported_compression_levels": list(IMPORT_COMPRESSION_LEVELS),
            "file_type_stats": {
                "sampled_files": file_count,
                "sampled_bytes": total_bytes,
                "complete": not lower_bound,
                "extensions": extensions,
            },
        }

    def fail(error: OSError) -> None:
        raise RuntimeError(f"读取飞牛源目录失败：{error}") from error

    for directory, dirnames, filenames in os.walk(source_dir, followlinks=False, onerror=fail):
        current = Path(directory)
        current_info = current.lstat()
        if stat.S_ISLNK(current_info.st_mode) or not stat.S_ISDIR(current_info.st_mode):
            raise RuntimeError("飞牛源目录在预检期间不再是普通目录")
        if current_info.st_dev != source_device:
            raise RuntimeError("飞牛源目录包含其他挂载点，默认不跨文件系统导入")
        kept_dirs = []
        for name in dirnames:
            child = current / name
            info = child.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise RuntimeError("飞牛源目录包含符号链接目录，已拒绝导入")
            if name.startswith("."):
                skipped_hidden += 1
                continue
            if not stat.S_ISDIR(info.st_mode):
                raise RuntimeError("飞牛源目录包含非目录项")
            safe_staging_path(name)
            kept_dirs.append(name)
        dirnames[:] = kept_dirs
        for name in filenames:
            path = current / name
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise RuntimeError("飞牛源目录包含符号链接文件，已拒绝导入")
            if name.startswith("."):
                skipped_hidden += 1
                continue
            if not stat.S_ISREG(info.st_mode):
                raise RuntimeError("飞牛源目录包含非普通文件，已拒绝导入")
            if info.st_dev != source_device:
                raise RuntimeError("飞牛源文件位于其他文件系统，已拒绝导入")
            if info.st_size > staging_max_file_bytes():
                raise RuntimeError(
                    f"文件超过单文件 {tape_settings.format_limit(staging_max_file_bytes())}暂存上限"
                )
            safe_staging_path(name)
            file_count += 1
            total_bytes += info.st_size
            extension = unicodedata.normalize("NFC", path.suffix).casefold()
            counts = extension_stats.setdefault(
                extension,
                {"file_count": 0, "total_bytes": 0},
            )
            counts["file_count"] += 1
            counts["total_bytes"] += info.st_size
            if file_count > IMPORT_COMPRESSION_RECOMMEND_FILES:
                return result(lower_bound=True, compression_recommended=True)
    if not file_count:
        raise RuntimeError("指定文件夹中没有可导入的普通文件")
    return result(lower_bound=False, compression_recommended=False)


def start_import_job(
    raw_path: str,
    import_mode: str = "copy",
    raw_archive_name: object = None,
    raw_compression_level: object = _IMPORT_COMPRESSION_UNSET,
) -> dict:
    if not isinstance(import_mode, str) or import_mode not in {"copy", "zip"}:
        raise ValueError("导入方式必须是 copy 或 zip")
    compression_level = normalize_import_compression_level(
        raw_compression_level,
        import_mode,
    )
    with TAPE_CONTROL_LOCK, tape_start_lock(), staging_operation_lock(), STAGING_LOCK:
        if MAINTENANCE_FLAG.exists():
            raise RuntimeError("系统维护中，暂时不能导入文件夹")
        _ensure_no_conflicting_tape_job()
        current = import_job_snapshot()
        if import_job_active(current):
            raise RuntimeError(f"飞牛文件夹导入任务 {current.get('job_id')} 正在运行")
        if register_job_active():
            raise RuntimeError("单文件 SHA-256 登记任务正在运行，暂时不能导入文件夹")
        if not IMPORT_WORKER.is_file():
            raise RuntimeError("飞牛文件夹导入 worker 不存在")
        source_dir, source_root = validate_import_directory(
            raw_path,
            IMPORT_ROOTS,
            (APP_DIR, STAGING_DIR, TAPE_MOUNT_DIR),
        )
        destination_root = safe_staging_path(source_dir.name)
        if import_mode == "copy" and raw_archive_name is not None and raw_archive_name != "":
            raise ValueError("仅压缩导入可以指定压缩后文件名")
        archive_filename = (
            normalize_import_archive_filename(raw_archive_name, source_dir.name + ".zip")
            if import_mode == "zip"
            else ""
        )
        destination = staging_payload_path(STAGING_DIR, destination_root)
        destination_sidecar = staging_sidecar_path(STAGING_DIR, destination_root)
        if destination.exists() or destination.is_symlink() or destination_sidecar.exists() or destination_sidecar.is_symlink():
            raise FileExistsError("暂存区已存在同名文件或文件夹，请先调整源文件夹名称")
        info = source_dir.stat()
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-import-{job_id.lower()}"
        created = datetime.now().astimezone().isoformat(timespec="seconds")
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": created,
            "state_file": str(IMPORT_STATE_FILE),
            "source_dir": str(source_dir),
            "source_root": str(source_root),
            "source_identity": [info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns],
            "destination_root": destination_root,
            "import_mode": import_mode,
            **({"archive_filename": archive_filename} if import_mode == "zip" else {}),
            **({"compression_level": compression_level} if import_mode == "zip" else {}),
            "max_file_bytes": staging_max_file_bytes(),
            "max_total_bytes": STAGING_MAX_TOTAL_BYTES,
            "min_free_bytes": STAGING_MIN_FREE_BYTES,
        }
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.import.json"
        atomic_json_file(spec_path, spec)
        state = {
            **spec,
            "status": "queued",
            "phase": "queued",
            "updated_at": created,
            "current_bytes": 0,
            "total_bytes": 0,
            "completed_files": 0,
            "total_files": 0,
        }
        _write_current_task_state(IMPORT_STATE_FILE, state)
        writable = f"{STAGING_DIR} {JOBS_DIR} {CHECKSUM_DIR} /run"
        command = [
            "systemd-run", "--unit=" + unit, "--collect",
            "--property=Type=exec", "--property=NoNewPrivileges=yes",
            "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
            "--property=ProtectSystem=strict", "--property=ReadWritePaths=" + writable,
            "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
            "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
            "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
            "--property=Nice=10", "--property=IOSchedulingClass=best-effort",
            "--property=IOSchedulingPriority=7", "--property=RuntimeMaxSec=172800",
            "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
            "--setenv=TAPE_MONITOR_STAGING_DIR=" + str(STAGING_DIR),
            "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
            "--setenv=TAPE_MONITOR_IMPORT_STATE=" + str(IMPORT_STATE_FILE),
            "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(CHECKSUM_DIR),
            "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
            "--setenv=TAPE_MONITOR_STAGING_OPERATION_LOCK=" + str(STAGING_OPERATION_LOCK),
            "--working-directory=" + str(APP_DIR),
            "/usr/bin/python3", str(IMPORT_WORKER), str(spec_path),
        ]
        started = run(command, timeout=20)
        if not started["ok"]:
            state.update({
                "status": "failed",
                "phase": "launch-failed",
                "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "error": "启动飞牛文件夹导入失败：" + started["output"],
            })
            _write_current_task_state(IMPORT_STATE_FILE, state)
            raise RuntimeError(state["error"])
        return {**state, "launcher": started}


def _prepare_archive_root() -> None:
    """Ensure Archive exists without granting the long-lived Web unit LTFS writes."""
    require_write_mode()
    try:
        archive_root.validate_archive_root(TAPE_MOUNT_DIR)
        return
    except FileNotFoundError:
        pass
    if not ARCHIVE_ROOT_WORKER.is_file() or ARCHIVE_ROOT_WORKER.is_symlink():
        raise RuntimeError("Archive 根目录初始化 helper 不存在或不可信")
    unit = f"fnos-tape-prepare-root-{uuid.uuid4().hex[:12]}.service"
    prepared = run(_archive_root_worker_launch_command(unit), timeout=330)
    try:
        archive_root.validate_archive_root(TAPE_MOUNT_DIR)
    except (FileNotFoundError, OSError, RuntimeError, ValueError) as exc:
        detail = str(prepared.get("output") or "").strip()[-1200:]
        if not prepared.get("ok") and detail:
            raise RuntimeError(f"初始化 LTFS Archive 根目录失败：{detail}") from exc
        raise RuntimeError("初始化 LTFS Archive 根目录后安全复核失败") from exc


def _archive_root_worker_launch_command(
    unit: str,
    *,
    after_ltfs: bool = False,
    wait: bool = True,
) -> list[str]:
    if not re.fullmatch(r"fnos-tape-prepare-root-[a-f0-9]{12}\.service", str(unit or "")):
        raise ValueError("Archive 根目录 helper unit 标识无效")
    staged_worker = _stage_archive_root_worker()
    command = [
        "systemd-run",
        "--unit=" + unit[:-len(".service")],
        "--collect",
        "--property=Type=exec",
        "--property=NoNewPrivileges=yes",
        "--property=CapabilityBoundingSet=",
        "--property=PrivateDevices=yes",
        "--property=PrivateNetwork=yes",
        "--property=PrivateTmp=yes",
        "--property=ProtectHome=yes",
        "--property=ProtectSystem=strict",
        "--property=ReadWritePaths=" + str(TAPE_MOUNT_DIR),
        "--property=ReadOnlyPaths=" + str(ARCHIVE_ROOT_RUNTIME_DIR),
        "--property=ProtectKernelTunables=yes",
        "--property=ProtectKernelModules=yes",
        "--property=ProtectKernelLogs=yes",
        "--property=ProtectControlGroups=yes",
        "--property=RestrictSUIDSGID=yes",
        "--property=LockPersonality=yes",
        "--property=MemoryDenyWriteExecute=yes",
        "--property=RestrictRealtime=yes",
        "--property=UMask=0022",
        "--property=RuntimeMaxSec=300",
    ]
    if wait:
        command.extend(("--wait", "--pipe"))
    else:
        # LTFS may take minutes to load a cartridge. A queued dependent helper
        # must not hold the HTTP request until that service becomes active.
        command.append("--no-block")
    if after_ltfs:
        command.extend((
            "--property=After=" + LTFS_SERVICE,
            "--property=Requires=" + LTFS_SERVICE,
        ))
    command.extend([
        "--setenv=TAPE_MONITOR_MOUNT_DIR=" + str(TAPE_MOUNT_DIR),
        "--setenv=PYTHONDONTWRITEBYTECODE=1",
        "--working-directory=" + str(ARCHIVE_ROOT_RUNTIME_DIR),
        "/usr/bin/python3",
        str(staged_worker),
    ])
    return command


def _stage_archive_root_worker() -> Path:
    """Copy only the two trusted helper modules behind inaccessible FnOS parents."""
    runtime = ARCHIVE_ROOT_RUNTIME_DIR
    if not runtime.is_absolute() or runtime.name != "fnos-tape-archive-root-runtime":
        raise RuntimeError("Archive helper 运行目录无效")
    try:
        runtime.mkdir(mode=0o700, parents=False, exist_ok=True)
    except FileNotFoundError as exc:
        raise RuntimeError("Archive helper 运行目录父路径不存在") from exc
    runtime_info = runtime.lstat()
    if (
        not stat.S_ISDIR(runtime_info.st_mode)
        or runtime_info.st_uid != os.geteuid()
        or runtime_info.st_gid != os.getegid()
        or runtime_info.st_mode & (0o7000 | stat.S_IWGRP | stat.S_IRWXO)
    ):
        raise RuntimeError("Archive helper 运行目录身份不可信")
    os.chmod(runtime, 0o700)
    sources = (ARCHIVE_ROOT_WORKER, APP_DIR / "archive_root.py")
    staged: dict[str, Path] = {}
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    for source in sources:
        source_fd = os.open(source, flags)
        temp = runtime / f".{source.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
        temp_fd = -1
        try:
            source_info = os.fstat(source_fd)
            if (
                not stat.S_ISREG(source_info.st_mode)
                or source_info.st_uid != os.geteuid()
                or source_info.st_nlink != 1
                or source_info.st_mode & (0o7000 | stat.S_IWGRP | stat.S_IWOTH)
            ):
                raise RuntimeError(f"Archive helper 源文件身份不可信：{source.name}")
            temp_fd = os.open(
                temp,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0),
                0o500,
            )
            while True:
                block = os.read(source_fd, 1024 * 1024)
                if not block:
                    break
                view = memoryview(block)
                while view:
                    written = os.write(temp_fd, view)
                    if written <= 0:
                        raise OSError("Archive helper 运行副本写入失败")
                    view = view[written:]
            os.fsync(temp_fd)
            os.fchmod(temp_fd, 0o500 if source == ARCHIVE_ROOT_WORKER else 0o400)
            os.close(temp_fd)
            temp_fd = -1
            target = runtime / source.name
            os.replace(temp, target)
            staged[source.name] = target
        finally:
            if temp_fd >= 0:
                os.close(temp_fd)
            os.close(source_fd)
            temp.unlink(missing_ok=True)
    os.chmod(runtime, 0o500)
    return staged[ARCHIVE_ROOT_WORKER.name]


def _schedule_archive_root_after_mount() -> dict:
    """Queue Archive initialization behind a successful LTFS activation."""
    if READ_ONLY:
        return {"skipped": True, "reason": READ_ONLY_REASON}
    if not ARCHIVE_ROOT_WORKER.is_file() or ARCHIVE_ROOT_WORKER.is_symlink():
        raise RuntimeError("Archive 根目录初始化 helper 不存在或不可信")
    unit = f"fnos-tape-prepare-root-{uuid.uuid4().hex[:12]}.service"
    started = run(
        _archive_root_worker_launch_command(unit, after_ltfs=True, wait=False),
        timeout=15,
    )
    if not started.get("ok"):
        raise RuntimeError(
            "LTFS 挂载已启动，但 Archive 根目录初始化任务未能排队："
            + str(started.get("output") or "systemd-run failed")
        )
    return {"unit": unit, **started}


def _archive_worker_launch_command(unit: str, spec_path: Path) -> list[str]:
    if not re.fullmatch(r"fnos-tape-archive-[a-z0-9._-]{8,100}\.service", str(unit or "")):
        raise ValueError("归档 transient unit 标识无效")
    if (
        not spec_path.is_absolute()
        or os.path.abspath(os.fspath(spec_path.parent)) != os.path.abspath(os.fspath(JOBS_DIR))
        or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}\.spec\.json", spec_path.name)
    ):
        raise ValueError("归档任务 spec 路径无效")
    writable = f"{STAGING_DIR} {JOBS_DIR} {TAPE_MOUNT_DIR} {CHECKSUM_DIR}"
    return [
        "systemd-run",
        "--unit=" + unit[:-len(".service")],
        "--collect",
        "--property=Type=exec",
        "--property=NoNewPrivileges=yes",
        "--property=PrivateTmp=yes",
        "--property=ProtectHome=yes",
        "--property=ProtectSystem=strict",
        "--property=ReadWritePaths=" + writable,
        "--property=ProtectKernelTunables=yes",
        "--property=ProtectKernelModules=yes",
        "--property=ProtectControlGroups=yes",
        "--property=RestrictSUIDSGID=yes",
        "--property=LockPersonality=yes",
        "--property=MemoryDenyWriteExecute=yes",
        "--property=TimeoutStopSec=900",
        "--property=Nice=10",
        "--property=IOSchedulingClass=best-effort",
        "--property=IOSchedulingPriority=6",
        "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
        "--setenv=TAPE_MONITOR_STAGING_DIR=" + str(STAGING_DIR),
        "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
        "--setenv=TAPE_MONITOR_MOUNT_DIR=" + str(TAPE_MOUNT_DIR),
        "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(CHECKSUM_DIR),
        "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
        "--setenv=TAPE_MONITOR_STAGING_OPERATION_LOCK=" + str(STAGING_OPERATION_LOCK),
        "--working-directory=" + str(APP_DIR),
        "/usr/bin/python3",
        str(ARCHIVE_WORKER),
        str(spec_path),
    ]


def start_archive_job(
    raw_names: list,
    verification_mode: str = "quick",
    *,
    batch_workflow_job_id: str | None = None,
) -> dict:
    require_write_mode()
    if not isinstance(verification_mode, str) or verification_mode not in {"quick", "full"}:
        raise ValueError("校验模式必须是 quick 或 full")
    with TAPE_CONTROL_LOCK, tape_start_lock(), ARCHIVE_START_LOCK, TAPE_BROWSE_LOCK:
        _ensure_no_conflicting_tape_job(ignore_batch_job_id=batch_workflow_job_id)
        if import_job_active() or register_job_active():
            raise RuntimeError("暂存区导入或 SHA-256 登记任务正在运行")
        batch_authority = _archive_workflow_authority(batch_workflow_job_id, "write")
        if MAINTENANCE_FLAG.exists():
            raise RuntimeError("设备处于维护模式")
        if not ltfs_is_mounted():
            raise RuntimeError("LTFS 尚未挂载")
        if not ARCHIVE_WORKER.is_file():
            raise RuntimeError("归档 worker 不存在")
        current = archive_job_snapshot()
        if archive_job_active(current):
            raise RuntimeError(f"归档任务 {current.get('job_id')} 正在运行")
        names = [safe_staging_path(str(value)) for value in raw_names]
        if not names:
            raise ValueError("没有选择待归档文件")
        if len(names) > 1000 or len(set(names)) != len(names):
            raise ValueError("文件列表重复或数量超过 1000")
        # A freshly formatted tape has no Archive directory. Creating it after
        # freezing the old v1 root-stat fingerprint changed root mtime/nlink and
        # falsely looked like a remount. Prepare and validate it first; v2 also
        # binds the session to stable LTFS service activation evidence.
        media = mounted_media_identity()
        if tape_access_policy(media)["read_only"]:
            raise RuntimeError(tape_access_policy(media)["reason"])
        _prepare_archive_root()
        eligible_names = set(staging_snapshot()["eligible_files"])
        file_specs = []
        for name in names:
            source = staging_payload_path(STAGING_DIR, name)
            meta = staging_sidecar_path(STAGING_DIR, name)
            try:
                assert_safe_regular_file(STAGING_DIR, name)
            except (FileNotFoundError, NotADirectoryError, ValueError):
                raise FileNotFoundError(f"暂存文件不存在或元数据缺失：{name}")
            if not meta.is_file() or meta.is_symlink():
                raise FileNotFoundError(f"暂存文件不存在或元数据缺失：{name}")
            try:
                metadata = json.loads(meta.read_text(encoding="utf-8"))
            except (OSError, ValueError, json.JSONDecodeError) as exc:
                raise ValueError(f"暂存元数据无效：{name}") from exc
            if name not in eligible_names:
                raise ValueError(f"该文件不可写入当前磁带，可能已存在同名目标或元数据无效：{name}")
            source_info = source.lstat()
            if not metadata_matches_stat(metadata, source_info):
                raise ValueError(f"暂存文件身份与 SHA-256 元数据不一致：{name}")
            if verification_mode == "full" and source_info.st_size == 0:
                raise ValueError("O_DIRECT 完整回读不支持零字节文件；可改用 quick 归档")
            file_specs.append({
                "path": name,
                "size": source_info.st_size,
                "sha256": tape_catalog.safe_sha256(metadata.get("sha256")),
                "stat_dev": source_info.st_dev,
                "stat_ino": source_info.st_ino,
                "stat_mtime_ns": source_info.st_mtime_ns,
            })
        if batch_authority is not None:
            selection = batch_authority[1]["archive_selection"]
            if (names != batch_authority[1]["names"] or file_specs != selection["file_specs"]
                or media.get("media_serial") != selection["media_serial"] or verification_mode != "quick"):
                raise RuntimeError("文件或当前磁带与写入队列建立时不一致，请重新建立队列")
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-archive-{job_id.lower()}"
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "files": names,
            "file_specs": file_specs,
            "verification_mode": verification_mode,
            "media": media,
        }
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.spec.json"
        state_path = JOBS_DIR / f"{job_id}.state.json"
        atomic_json_file(spec_path, spec)
        state = {
            **spec,
            "status": "queued",
            "phase": "queued",
            "updated_at": spec["created_at"],
            "current_bytes": 0,
            "current_size": file_specs[0]["size"],
            "processed_bytes": 0,
            "total_bytes": sum(item["size"] for item in file_specs),
            "total_files": len(file_specs),
            "completed_files": 0,
            "results": [],
        }
        atomic_json_file(state_path, state)
        command = _archive_worker_launch_command(spec["unit"], spec_path)
        _bind_archive_workflow_child(batch_workflow_job_id, "write", job_id)
        started = run(command, timeout=20)
        if not started["ok"]:
            try:
                observed = _read_trusted_json_file(state_path)
            except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
                observed = None
            worker_advanced = bool(
                isinstance(observed, dict)
                and observed.get("job_id") == job_id
                and observed.get("unit") == spec["unit"]
                and observed.get("status") in {"queued", "running", "passed", "failed"}
                and type(observed.get("phase")) is str
                and type(observed.get("started_at")) is str
                and bool(observed.get("started_at"))
                and observed.get("requested_files") == spec["files"]
                and observed.get("verification_mode") == spec["verification_mode"]
                and observed.get("media_serial") == spec["media"].get("media_serial")
                and type(observed.get("results")) is list
            )
            observed_is_initial = bool(
                isinstance(observed, dict)
                and observed.get("job_id") == job_id
                and observed.get("unit") == spec["unit"]
                and observed.get("status") == "queued"
                and observed.get("phase") == "queued"
                and "started_at" not in observed
                and observed.get("results") == []
            )
            if worker_advanced:
                # systemd-run --collect may report failure only after the exact
                # unit already ran and disappeared.  Worker state is the durable
                # authority and must never be overwritten by launcher outcome.
                state = observed
            elif observed_is_initial and _transient_unit_absence_proven(spec["unit"]):
                stamp = datetime.now().astimezone().isoformat(timespec="seconds")
                state.update({
                    "status": "failed",
                    "phase": "launch-failed",
                    "failed_at": stamp,
                    "updated_at": stamp,
                    "requires_manual_review": False,
                    "error": "启动归档任务失败，且已证明 exact worker unit 未创建",
                })
                atomic_json_file(state_path, state)
                raise RuntimeError(state["error"])
            elif observed_is_initial:
                # systemd-run timing out does not prove the unit failed to
                # start. Keep one blocking job identity until unit+lock evidence
                # converges; never launch a replacement from this path.
                state.update({
                    "status": "queued",
                    "phase": "launch-uncertain",
                    "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                    "requires_manual_review": False,
                    "message": "归档 worker 启动结果待 exact systemd unit 与操作锁确认",
                })
                state.pop("failed_at", None)
                state.pop("error", None)
                atomic_json_file(state_path, state)
        return {**state, "launcher": started}


def staging_checksum_references() -> dict[str, dict]:
    """Return trusted live staging sidecars as possible expected hashes for same-path tape files."""
    references: dict[str, dict] = {}
    if not STAGING_DIR.is_dir():
        return references
    for relative, source, source_stat in iter_staging_files(STAGING_DIR):
        try:
            with open_staging_sidecar_no_follow(STAGING_DIR, relative) as opened:
                metadata = json.load(opened[0])
            size = int(metadata.get("size", -1))
            digest = tape_catalog.safe_sha256(metadata.get("sha256"))
            if not metadata_matches_stat(metadata, source_stat):
                continue
            tape_path = tape_catalog.safe_tape_path(str(metadata.get("tape_path") or f"Archive/{relative}"))
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            continue
        references[tape_path] = {
            "record_type": "staging-readback-reference",
            "name": source.name,
            "tape_path": tape_path,
            "size": size,
            "sha256": digest,
            "expected_sha_source": "staging-registration",
            "staging_name": relative,
            "staging_registered_at": metadata.get("registered_at") or metadata.get("uploaded_at"),
            "catalog_state": "staging-reference",
        }
    return references


def _trusted_archive_spec(job_id: str) -> dict:
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", str(job_id or "")):
        raise ValueError("归档任务标识无效")
    spec = _read_trusted_json_file(JOBS_DIR / f"{job_id}.spec.json")
    if set(spec) != {
        "job_id", "unit", "created_at", "files", "file_specs",
        "verification_mode", "media",
    }:
        raise ValueError("归档任务快照 schema 无效")
    if (
        spec.get("job_id") != job_id
        or spec.get("unit") != f"fnos-tape-archive-{job_id.lower()}.service"
        or type(spec.get("created_at")) is not str
        or not spec["created_at"]
        or spec.get("verification_mode") not in {"quick", "full"}
        or type(spec.get("media")) is not dict
        or type(spec.get("files")) is not list
        or type(spec.get("file_specs")) is not list
        or not spec["files"]
        or len(spec["files"]) > 1000
        or len(spec["files"]) != len(spec["file_specs"])
    ):
        raise ValueError("归档任务快照字段无效")
    normalized_files = [safe_staging_path(value) for value in spec["files"]]
    if normalized_files != spec["files"] or len(set(normalized_files)) != len(normalized_files):
        raise ValueError("归档任务文件队列无效")
    normalized_specs = []
    for expected_path, item in zip(normalized_files, spec["file_specs"]):
        if type(item) is not dict or set(item) != {
            "path", "size", "sha256", "stat_dev", "stat_ino", "stat_mtime_ns",
        }:
            raise ValueError("归档文件身份快照 schema 无效")
        if (
            item.get("path") != expected_path
            or type(item.get("size")) is not int
            or item["size"] < 0
            or type(item.get("stat_dev")) is not int
            or item["stat_dev"] < 0
            or type(item.get("stat_ino")) is not int
            or item["stat_ino"] <= 0
            or type(item.get("stat_mtime_ns")) is not int
            or item["stat_mtime_ns"] < 0
        ):
            raise ValueError("归档文件身份快照字段无效")
        normalized = dict(item)
        normalized["sha256"] = tape_catalog.safe_sha256(item.get("sha256"))
        normalized_specs.append(normalized)
    return {**spec, "files": normalized_files, "file_specs": normalized_specs}


def _legacy_proof_orphan_candidate(media: dict, tape_path: str, reference: dict) -> dict | None:
    """Recover only the exact file that reached the historical proof-schema fault.

    In the affected worker, that exception was reachable only after the current
    item had been renamed, synced, read to EOF and matched its frozen SHA-256.  Its
    final state retained ``completed_files`` for the items before the fault, so
    ``completed_files + 1`` identifies the only safe orphan candidate.  This
    avoids guessing merely because a same-size pathname happens to exist.
    """
    canonical = staging_cleanup.canonical_tape_path(tape_path)
    if not canonical.startswith("Archive/"):
        return None
    relative = staging_cleanup.canonical_staging_path(canonical[len("Archive/"):])
    if not staging_reference_matches_record(reference, {
        "tape_path": canonical,
        "size": reference.get("size"),
        "sha256": reference.get("sha256"),
    }):
        return None
    try:
        names = sorted(
            (
                path.name
                for path in JOBS_DIR.iterdir()
                if ARCHIVE_SPEC_NAME_RE.fullmatch(path.name)
            ),
            reverse=True,
        )[:TASK_LOG_MAX_HISTORY_SCAN]
    except OSError:
        return None
    for filename in names:
        match = ARCHIVE_SPEC_NAME_RE.fullmatch(filename)
        if match is None:
            continue
        job_id = match.group("job_id")
        try:
            spec = _trusted_archive_spec(job_id)
            if (
                spec["verification_mode"] != "full"
                or spec["media"].get("media_serial") != media.get("media_serial")
                or relative not in spec["files"]
            ):
                continue
            index = spec["files"].index(relative) + 1
            frozen = spec["file_specs"][index - 1]
            state = _read_trusted_json_file(JOBS_DIR / f"{job_id}.state.json")
            completed_files = state.get("completed_files")
            if (
                state.get("job_id") != job_id
                or state.get("status") != "failed"
                or state.get("error") != ARCHIVE_LEGACY_PROOF_ERROR
                or state.get("verification_mode") != "full"
                or state.get("media_serial") != media.get("media_serial")
                or state.get("requested_files") != spec["files"]
                or type(completed_files) is not int
                or completed_files < 0
                or index != completed_files + 1
                or state.get("total_files") != len(spec["files"])
                or type(state.get("results")) is not list
                or len(state["results"]) != completed_files
                or frozen["size"] != reference.get("size")
                or frozen["sha256"] != reference.get("sha256")
            ):
                continue
            with open_regular_file_no_follow(STAGING_DIR, relative) as source_opened:
                source_info = source_opened[1]
                if (
                    source_info.st_dev,
                    source_info.st_ino,
                    source_info.st_size,
                    source_info.st_mtime_ns,
                ) != (
                    frozen["stat_dev"], frozen["stat_ino"], frozen["size"], frozen["stat_mtime_ns"],
                ):
                    continue
            with open_regular_file_no_follow(TAPE_MOUNT_DIR, canonical) as target_opened:
                target_identity = staging_cleanup.StrictIdentity.from_stat(target_opened[1])
            if not target_identity.regular_single_link() or target_identity.size != frozen["size"]:
                continue
            completed_at = str(state.get("failed_at") or state.get("updated_at") or spec["created_at"])
            return {
                "record_type": "media-sha256",
                "media_serial": media["media_serial"],
                "tape_path": canonical,
                "size": frozen["size"],
                "sha256": frozen["sha256"],
                "archive_job_id": job_id,
                "archive_generation_id": f"{job_id}:{index}",
                "archived_at": completed_at,
                "completed_at": completed_at,
                "catalog_state": "present",
                "present_on_last_sync": True,
                "last_seen_at": completed_at,
                "verification_mode": "full",
                "quick_verified": True,
                "full_readback_verified": False,
                "full_readback_verified_at": None,
                "verified": False,
                "readback_sha256": None,
                "readback_io_mode": None,
                "cleanup_proof": None,
                "last_verification": None,
                "write_status": "passed",
                "readback_status": "pending",
                "proof_status": "pending",
                "legacy_orphan_recovered": True,
                "legacy_failure": ARCHIVE_LEGACY_PROOF_ERROR,
                "staging_name": relative,
            }
        except (
            FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError,
            UnicodeDecodeError, json.JSONDecodeError,
        ):
            continue
    return None


def _recover_legacy_proof_orphan(media: dict, tape_path: str, reference: dict) -> dict | None:
    candidate = _legacy_proof_orphan_candidate(media, tape_path, reference)
    if candidate is None:
        return None
    relative = candidate.pop("staging_name")
    with staging_operation_lock(), STAGING_LOCK:
        # Revalidate all mutable authorities after acquiring the staging lease.
        refreshed_references = staging_checksum_references()
        refreshed = refreshed_references.get(tape_path)
        if not staging_reference_matches_record(refreshed, candidate):
            raise RuntimeError("legacy orphan staging identity changed before recovery")
        current_path = tape_catalog.media_record_path(media["media_serial"], tape_path, CHECKSUM_DIR)
        current_record = tape_catalog.read_json(current_path)
        if current_record:
            if current_record.get("catalog_state") == "logically-deleted":
                raise RuntimeError("legacy orphan record was logically deleted")
            for key in ("media_serial", "tape_path", "size", "sha256", "archive_generation_id"):
                if current_record.get(key) not in {None, "", candidate.get(key)}:
                    raise RuntimeError("legacy orphan catalog identity conflicts with frozen archive evidence")
        with open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
            sidecar_stream, sidecar_info = sidecar_opened
            sidecar_payload = sidecar_stream.read(MAX_DELETE_STATE_BYTES + 1)
            sidecar_identity = staging_cleanup.StrictIdentity.from_stat(sidecar_info)
        if len(sidecar_payload) > MAX_DELETE_STATE_BYTES or not sidecar_identity.regular_single_link():
            raise RuntimeError("legacy orphan sidecar is not a bounded regular file")
        metadata = json.loads(sidecar_payload.decode("utf-8"))
        with open_regular_file_no_follow(STAGING_DIR, relative) as source_opened:
            source_info = source_opened[1]
        if (
            not isinstance(metadata, dict)
            or metadata.get("state") not in {"staged", "archived"}
            or not metadata_matches_stat(metadata, source_info)
            or metadata.get("size") != candidate["size"]
            or str(metadata.get("sha256") or "").lower() != candidate["sha256"]
            or any(metadata.get(key) not in {None, candidate.get(key)} for key in (
                "archive_job_id", "archive_generation_id",
            ))
            or any(metadata.get(key) is not None for key in (
                "cleanup_schema_version", "cleanup_assurance", "cleanup_proof_digest", "cleanup_media_serial",
            ))
        ):
            raise RuntimeError("legacy orphan sidecar conflicts with frozen archive evidence")
        with open_regular_file_no_follow(TAPE_MOUNT_DIR, tape_path) as target_opened:
            target_identity = staging_cleanup.StrictIdentity.from_stat(target_opened[1])
        if not target_identity.regular_single_link() or target_identity.size != candidate["size"]:
            raise RuntimeError("legacy orphan tape target changed before recovery")
        tape_catalog.record_media_file(media, candidate, CHECKSUM_DIR)
        metadata.update({
            "state": "archived",
            "state_label": "已写入磁带，等待受限 namespace 完整回读证明",
            "tape_path": tape_path,
            "archive_job_id": candidate["archive_job_id"],
            "archive_generation_id": candidate["archive_generation_id"],
            "archived_at": candidate["archived_at"],
            "verification_mode": "full",
            "quick_verified": True,
            "full_readback_verified": False,
            "verified": False,
            "write_status": "passed",
            "readback_status": "pending",
            "proof_status": "pending",
            "legacy_orphan_recovered": True,
        })
        atomic_json_file(staging_sidecar_path(STAGING_DIR, relative), metadata)
        tape_catalog.record_staging(metadata, CHECKSUM_DIR)
        record = tape_catalog.read_json(current_path)
        if not staging_cleanup.strict_present_record(record):
            raise RuntimeError("legacy orphan generation was not durably recorded")
        return record


def mounted_tape_record_status(record: dict) -> dict:
    """Check only LTFS index metadata; never read file payload bytes here."""
    try:
        relative = tape_catalog.safe_tape_path(str(record.get("tape_path") or ""))
        current = TAPE_MOUNT_DIR.resolve()
        for component in Path(relative).parts:
            current = current / component
            info = current.lstat()
            if stat.S_ISLNK(info.st_mode):
                return {"available": False, "reason": "路径包含符号链接"}
        if not stat.S_ISREG(info.st_mode):
            return {"available": False, "reason": "不是普通文件"}
        if not os.access(current, os.R_OK):
            return {"available": False, "reason": "文件不可读"}
        return {
            "available": True,
            "reason": None,
            "current_size": info.st_size,
            "size_matches_catalog": info.st_size == int(record.get("size", -1)),
        }
    except (FileNotFoundError, NotADirectoryError):
        return {"available": False, "reason": "当前磁带文件系统中不存在"}
    except (OSError, TypeError, ValueError) as exc:
        return {"available": False, "reason": f"无法读取当前磁带目录项：{exc}"}


def full_readback_actionable(record: dict) -> bool:
    return type(record.get("size")) is int and record["size"] > 0


def full_readback_display_state(record: dict) -> dict:
    """Show current-generation O_DIRECT size/SHA completion independently of cleanup."""
    last = record.get("last_verification") if isinstance(record.get("last_verification"), dict) else {}

    try:
        expected_sha = tape_catalog.safe_sha256(record.get("sha256"), required=False)
    except ValueError:
        expected_sha = None
    try:
        record_size = int(record.get("size", -1))
    except (TypeError, ValueError):
        record_size = -1
    if record_size == 0:
        return {
            "full_readback_state": "unsupported",
            "full_readback_label": "零字节文件不支持 O_DIRECT 完整回读",
            "full_readback_at": None,
        }

    def matching_hash(value: object) -> bool:
        try:
            return bool(expected_sha) and tape_catalog.safe_sha256(value, required=False) == expected_sha
        except ValueError:
            return False

    def timestamp(value: object) -> float | None:
        if not value:
            return None
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except (TypeError, ValueError, OverflowError):
            return None

    last_at_text = last.get("verified_at") or last.get("completed_at")
    last_at = timestamp(last_at_text)
    generation_times = [
        timestamp(record.get("completed_at")),
        timestamp(record.get("archived_at")),
    ]
    generation_at = max((value for value in generation_times if value is not None), default=None)
    last_size = last.get("expected_size", record_size)
    last_actual_size = last.get("actual_size", record_size)
    last_generation_applies = bool(
        matching_hash(last.get("expected_sha256"))
        and type(last_size) is int
        and last_size == record_size
    )
    last_applies = bool(
        last
        and last_at is not None
        and (generation_at is None or last_at >= generation_at)
        and last_generation_applies
    )
    last_passed = bool(
        last_applies
        and last.get("readback_io_mode") == "o_direct"
        and last.get("readback_status") == "passed"
        and last.get("full_readback_verified") is True
        and matching_hash(last.get("readback_sha256"))
        and type(last_actual_size) is int
        and last_actual_size == record_size
    )
    top_level_passed = bool(
        record.get("full_readback_verified") is True
        and str(record.get("verification_mode") or "") == "full"
        and record.get("readback_status") == "passed"
        and record.get("readback_io_mode") == "o_direct"
        and matching_hash(record.get("readback_sha256"))
        and type(record.get("stat_size")) is int
        and record.get("stat_size") == record_size
    )
    passed = top_level_passed or last_passed
    if passed:
        verified_at = record.get("full_readback_verified_at") or last_at_text or record.get("completed_at") or record.get("archived_at")
        return {
            "full_readback_state": "passed",
            "full_readback_label": "O_DIRECT 完整回读与 SHA-256 通过",
            "full_readback_at": verified_at,
        }

    last_failed = bool(
        last_applies
        and last.get("status") != "paused"
        and last.get("readback_io_mode") == "o_direct"
        and (
            last.get("readback_status") == "failed"
            or last.get("full_readback_verified") is False
            or str(last.get("status") or "").lower() == "failed"
        )
    )
    if last_failed:
        mismatch = bool(
            last.get("readback_sha256")
            and last.get("expected_sha256")
            and last.get("readback_sha256") != last.get("expected_sha256")
        )
        return {
            "full_readback_state": "failed",
            "full_readback_label": "完整回读不匹配" if mismatch else "完整回读失败",
            "full_readback_at": last_at_text,
        }
    return {
        "full_readback_state": "pending",
        "full_readback_label": "等待完整回读",
        "full_readback_at": None,
    }


CHECKSUM_PUBLIC_FILE_FIELDS = frozenset({
    "name", "tape_path", "size", "current_size", "size_matches_catalog",
    "present_on_current_media", "full_readback_state", "full_readback_label",
    "full_readback_at", "can_full_verify", "can_verify", "can_logical_delete",
    "staging_cleanup_proof_ready", "staging_copy_present",
})


def public_checksum_file(record: dict) -> dict:
    return {key: record[key] for key in CHECKSUM_PUBLIC_FILE_FIELDS if key in record}


def staging_cleanup_sidecar_binding_ready(
    reference: dict,
    record: dict,
    proof: dict,
    media_serial: str,
) -> bool:
    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        return False
    try:
        relative = staging_cleanup.canonical_staging_path(reference.get("staging_name"))
        tape_path = staging_cleanup.canonical_tape_path(record.get("tape_path"))
        with open_regular_file_no_follow(STAGING_DIR, relative) as payload_opened:
            payload_identity = staging_cleanup.StrictIdentity.from_stat(payload_opened[1])
        with open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
            sidecar_stream, sidecar_info = sidecar_opened
            sidecar_identity = staging_cleanup.StrictIdentity.from_stat(sidecar_info)
            sidecar_payload = sidecar_stream.read(MAX_DELETE_STATE_BYTES + 1)
        if (
            len(sidecar_payload) > MAX_DELETE_STATE_BYTES
            or not payload_identity.regular_single_link()
            or not sidecar_identity.regular_single_link()
            or payload_identity.mode & 0o022
            or sidecar_identity.mode & 0o022
            or payload_identity.dev != sidecar_identity.dev
            or payload_identity.size != record.get("size")
            or reference.get("size") != record.get("size")
            or reference.get("sha256") != record.get("sha256")
        ):
            return False
        metadata = json.loads(sidecar_payload.decode("utf-8"))
        if not isinstance(metadata, dict):
            return False
        recorded_relative = metadata.get("staging_relative_path") or metadata.get("relative_path")
        return bool(
            metadata.get("state") == "archived"
            and staging_cleanup.canonical_staging_path(recorded_relative) == relative
            and staging_cleanup.canonical_tape_path(metadata.get("tape_path") or f"Archive/{relative}") == tape_path
            and metadata.get("archive_generation_id") == record.get("archive_generation_id")
            and type(metadata.get("cleanup_schema_version")) is int
            and metadata["cleanup_schema_version"] == staging_cleanup.PROOF_VERSION
            and metadata.get("cleanup_assurance") == staging_cleanup.CLEANUP_PROOF_ASSURANCE
            and metadata.get("cleanup_media_serial") == media_serial
            and metadata.get("cleanup_proof_digest") == staging_cleanup.proof_digest(proof)
            and metadata.get("size") == payload_identity.size
            and metadata.get("sha256") == record.get("sha256")
            and metadata.get("stat_dev") == payload_identity.dev
            and metadata.get("stat_ino") == payload_identity.ino
            and metadata.get("stat_mtime_ns") == payload_identity.mtime_ns
        )
    except (FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError, json.JSONDecodeError):
        return False


def staging_reference_matches_record(reference: object, record: object) -> bool:
    """Whether a live staging reference is the same payload expected by this tape record."""
    try:
        if not isinstance(reference, dict) or not isinstance(record, dict):
            return False
        relative = staging_cleanup.canonical_staging_path(reference.get("staging_name"))
        tape_path = staging_cleanup.canonical_tape_path(record.get("tape_path"))
        return bool(
            tape_path == f"Archive/{relative}"
            and reference.get("tape_path") == tape_path
            and type(reference.get("size")) is int
            and reference.get("size") == record.get("size")
            and reference.get("sha256") == record.get("sha256")
        )
    except (TypeError, ValueError):
        return False


def freeze_staging_cleanup_binding(reference: dict, record: dict) -> dict | None:
    """Freeze the exact payload and sidecar identities required by the verify worker."""
    if not staging_reference_matches_record(reference, record):
        raise ValueError("staging reference does not match the tape record")
    relative = staging_cleanup.canonical_staging_path(reference.get("staging_name"))
    with open_regular_file_no_follow(STAGING_DIR, relative) as payload_opened, \
         open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
        payload_identity = staging_cleanup.StrictIdentity.from_stat(payload_opened[1])
        sidecar_stream, sidecar_info = sidecar_opened
        sidecar_identity = staging_cleanup.StrictIdentity.from_stat(sidecar_info)
        sidecar_payload = sidecar_stream.read(MAX_DELETE_STATE_BYTES + 1)
    if (
        len(sidecar_payload) > MAX_DELETE_STATE_BYTES
        or not payload_identity.regular_single_link()
        or not sidecar_identity.regular_single_link()
        or payload_identity.mode & 0o022
        or sidecar_identity.mode & 0o022
        or payload_identity.dev != sidecar_identity.dev
    ):
        raise RuntimeError("staging payload or sidecar is not eligible for proof binding")
    metadata = json.loads(sidecar_payload.decode("utf-8"))
    if not isinstance(metadata, dict) or not metadata_matches_stat(metadata, payload_opened[1]):
        raise RuntimeError("staging sidecar no longer matches the payload")
    recorded_relative = metadata.get("staging_relative_path") or metadata.get("relative_path")
    if (
        metadata.get("state") != "archived"
        or staging_cleanup.canonical_staging_path(recorded_relative) != relative
        or staging_cleanup.canonical_tape_path(
            metadata.get("tape_path") or f"Archive/{relative}"
        ) != staging_cleanup.canonical_tape_path(record.get("tape_path"))
        or metadata.get("archive_job_id") != record.get("archive_job_id")
        or metadata.get("archive_generation_id") != record.get("archive_generation_id")
        or metadata.get("size") != record.get("size")
        or str(metadata.get("sha256") or "").lower() != record.get("sha256")
    ):
        # A later staged file may legitimately have the same path/size/SHA as an
        # older strict tape generation.  It is valid expected-hash context, but
        # must never be mistaken for cleanup authority for that old generation.
        return None
    return {
        "staging_name": relative,
        "staging_identity": payload_identity.as_dict(),
        "sidecar_identity": sidecar_identity.as_dict(),
        "sidecar_sha256": hashlib.sha256(sidecar_payload).hexdigest(),
    }


def checksum_area_snapshot(media_serial: str | None = None) -> dict:
    current_media = tape_catalog.get_current_media(CHECKSUM_DIR)
    if ltfs_is_mounted() and current_media.get("media_serial"):
        current_media = mounted_media_identity()
    selected = media_serial or current_media.get("media_serial")
    catalog = tape_catalog.catalog_snapshot(selected, CHECKSUM_DIR)
    mounted = ltfs_is_mounted()
    current_matches = bool(
        mounted
        and selected
        and current_media.get("media_serial") == selected
        and current_media.get("present") is not False
    )
    catalog_record_count = len(catalog["files"])
    available_records = []
    staging_references = staging_checksum_references() if current_matches else {}
    if current_matches:
        records_by_path = {
            str(record.get("tape_path") or ""): dict(record)
            for record in catalog["files"]
            if record.get("tape_path")
        }
        for tape_path, reference in staging_references.items():
            existing = records_by_path.get(tape_path)
            if existing and existing.get("catalog_state") == "logically-deleted":
                continue
            try:
                existing_sha = tape_catalog.safe_sha256((existing or {}).get("sha256"), required=False)
            except ValueError:
                existing_sha = None
            if not existing_sha:
                records_by_path[tape_path] = {**(existing or {}), **reference}
        for original in sorted(records_by_path.values(), key=lambda item: str(item.get("tape_path") or "")):
            record = dict(original)
            try:
                record["sha256"] = tape_catalog.safe_sha256(record.get("sha256"))
                eligible = record.get("catalog_state") != "logically-deleted"
            except ValueError:
                eligible = False
            file_status = mounted_tape_record_status(record) if eligible else {"available": False, "reason": "缺少 SHA-256 或已逻辑删除"}
            if not file_status["available"]:
                continue
            record.update(file_status)
            record.update(full_readback_display_state(record))
            reference = staging_references.get(record.get("tape_path"))
            record["staging_copy_present"] = staging_reference_matches_record(reference, record)
            record["staging_cleanup_proof_ready"] = False
            proof = record.get("cleanup_proof")
            if (
                staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                and record["staging_copy_present"]
                and isinstance(proof, dict)
            ):
                try:
                    sidecar_ready = staging_cleanup_sidecar_binding_ready(
                        reference,
                        record,
                        proof,
                        str(selected),
                    )
                    record["staging_cleanup_proof_ready"] = (
                        sidecar_ready
                        and staging_cleanup.validate_readback_proof_binding(
                            record,
                            proof,
                            media_serial=str(selected),
                            tape_path=record["tape_path"],
                        )
                    )
                except (OSError, RuntimeError, TypeError, ValueError):
                    record["staging_cleanup_proof_ready"] = False
            record["present_on_current_media"] = True
            record["can_full_verify"] = full_readback_actionable(record)
            record["can_verify"] = record["can_full_verify"]
            record["can_logical_delete"] = True
            available_records.append(public_checksum_file(record))
    catalog["files"] = available_records
    return {
        **catalog,
        "catalog_record_count": catalog_record_count,
        "staging_reference_count": len(staging_references),
        "available_record_count": len(available_records),
        "selected_media_serial": selected,
        "media_serial": selected,
        "current_media": current_media or None,
        "ltfs_mounted": mounted,
        "mounted": mounted,
        "current_media_matches": current_matches,
        "verify_job": public_job_state(verify_job_snapshot()),
        "delete_job": public_delete_job_state(delete_job_snapshot()),
        "cleanup_proof_issuance_enabled": staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED,
        "cleanup_proof_issuance_reason": staging_cleanup.CLEANUP_PROOF_DISABLED_REASON,
        "semantics": {
            "full_verify": "使用 O_DIRECT 顺序回读完整文件并比对持久 SHA-256；当前代际与暂存身份精确绑定时可生成清理授权",
        },
    }


def _ensure_no_conflicting_tape_job(
    *,
    ignore_archive_job_id: str | None = None,
    ignore_batch_job_id: str | None = None,
    allow_paused_media_control: bool = False,
    allow_staging_registration: bool = False,
) -> None:
    reservation = task_control_snapshot()
    if reservation and reservation.get("status") in {"pause-requested", "paused", "resuming", "blocked"}:
        if not allow_paused_media_control or public_task_control().get("status") != "paused":
            raise RuntimeError("原任务队列已保留，请先继续或释放当前任务")
    if any_tape_job_active(
        ignore_archive_job_id=ignore_archive_job_id,
        ignore_batch_job_id=ignore_batch_job_id,
    ):
        raise RuntimeError("另一个磁带任务正在运行")
    if (register_job_active() and not (allow_staging_registration and _independent_registration_active())) or import_job_active():
        raise RuntimeError("暂存区登记或导入任务正在运行")
    if MAINTENANCE_FLAG.exists():
        raise RuntimeError("设备处于维护模式")


def task_control_snapshot() -> dict:
    try:
        state = _read_trusted_json_file(JOBS_DIR / "task-control.json", maximum=16 * 1024 * 1024)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError, TypeError):
        return {"status": "blocked", "message": "暂停任务记录不可读，需要人工复核"}
    if (state.get("schema_version") != 1 or type(state.get("kind")) is not str or state.get("kind") not in {"archive", "verify"}
        or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", str(state.get("job_id") or ""))
        or type(state.get("status")) is not str or state.get("status") not in {"pause-requested", "paused", "resuming", "running", "released", "completed", "blocked"}):
        return {"status": "blocked", "message": "暂停任务记录无效，需要人工复核"}
    return state


def _task_control_state_path(kind: str, job_id: str) -> Path:
    if kind not in {"archive", "verify"} or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", str(job_id or "")):
        raise ValueError("任务标识无效")
    return _archive_state_file(job_id) if kind == "archive" else VERIFY_STATE_FILE


def _task_control_child(reservation: dict) -> dict:
    state = _read_trusted_json_file(_task_control_state_path(reservation["kind"], reservation["job_id"]))
    if state.get("job_id") != reservation["job_id"] or state.get("unit") != reservation["unit"]:
        raise RuntimeError("原任务身份已变化")
    return state


def _task_pause_holds(job_id: str | None) -> bool:
    state = task_control_snapshot()
    if state.get("status") == "blocked":
        return True
    return bool(state.get("status") in {"pause-requested", "paused", "resuming"} and job_id in {
        state.get("job_id"), (state.get("batch") or {}).get("job_id"),
        (state.get("origin_archive") or {}).get("job_id"),
    })


def public_task_control() -> dict:
    state = task_control_snapshot()
    if not state or state.get("status") in {"released", "completed", "running"}:
        return {"status": "none"}
    public = {k: state[k] for k in ("status", "kind", "job_id", "media_serial", "requested_at", "message") if k in state}
    try:
        child = _task_control_child(state)
        if state["status"] in {"pause-requested", "paused"} and child.get("status") in {"paused", "passed"}:
            # Local state only in this read-only projection. Resume/eject admission
            # separately proves process absence and holds operation/staging locks.
            public["status"] = "paused"
            public["message"] = "任务已暂停；可安全退带，装入同一序列号磁带后继续，或释放剩余队列"
        elif child.get("status") == "failed":
            public.update(status="blocked", message="任务停止时发生错误，请先在任务日志复核")
        if child.get("requires_manual_review") is True:
            public.update(status="blocked", message="任务存在未复核的异常，不能直接继续或释放")
    except (KeyError, OSError, ValueError, RuntimeError):
        public.update(status="blocked", message="暂停任务身份无法确认，请查看任务日志")
    return public


def _store_task_control(state: dict, **updates) -> dict:
    state = {**state, **updates, "updated_at": datetime.now().astimezone().isoformat(timespec="seconds")}
    _durable_json_file(JOBS_DIR / "task-control.json", state)
    return state


def _write_pause_command(kind: str, job_id: str, spec: dict, action: str) -> None:
    _durable_json_file(JOBS_DIR / f"{job_id}.control.json", {
        "schema_version": 1, "kind": kind, "job_id": job_id,
        "spec_sha256": tape_verify_worker.task_spec_digest(spec), "action": action,
        "requested_at": datetime.now().astimezone().isoformat(timespec="seconds"),
    })


def _pause_parents(reservation: dict, *, release: bool = False, restore: bool = False) -> None:
    for key, path in (("batch", BATCH_STATE_FILE), ("origin_archive", None)):
        saved = reservation.get(key)
        if not saved:
            continue
        target = path or _archive_state_file(saved["job_id"])
        current = _read_trusted_json_file(target)
        if current.get("job_id") != saved["job_id"]:
            raise RuntimeError("暂停任务的父队列身份已变化")
        updates = dict(saved) if restore else {
            **current, "status": "cancelled" if release else "paused",
            "phase": "released" if release else "paused",
            "message": "剩余队列已释放；没有删除文件或执行后续操作" if release else "任务队列已保留，等待继续",
        }
        updates["updated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
        if key == "batch":
            if batch_job_snapshot().get("job_id") != saved["job_id"] or current.get("status") not in {"queued", "running", "paused"}:
                raise RuntimeError("暂停父队列状态无效")
            _write_current_task_state(BATCH_STATE_FILE, updates)
        else:
            _write_current_task_state(target, updates)


def request_task_pause(kind: str, job_id: str) -> dict:
    with BATCH_ORCHESTRATION_LOCK, ARCHIVE_ORCHESTRATION_LOCK, TAPE_CONTROL_LOCK, tape_start_lock():
        path = _task_control_state_path(kind, job_id)
        current = task_control_snapshot()
        if current.get("status") in {"pause-requested", "paused", "resuming", "blocked"}:
            if current.get("kind") == kind and current.get("job_id") == job_id:
                return public_task_control()
            raise RuntimeError("另一个暂停队列尚未释放")
        job = _read_trusted_json_file(path)
        if (job.get("job_id") != job_id or job.get("status") not in {"queued", "running"}
            or job.get("pause_supported") is not True or job.get("requires_manual_review") is True
            or (kind == "archive" and job.get("phase") in ARCHIVE_AUTO_VERIFY_PHASES)):
            raise RuntimeError("当前任务不支持安全暂停；旧版运行进程需自然结束后再启用此功能")
        spec = _trusted_archive_spec(job_id) if kind == "archive" else _read_trusted_json_file(JOBS_DIR / f"{job_id}.verify.json")
        if spec.get("job_id") != job_id or job.get("unit") != spec.get("unit"):
            raise RuntimeError("任务与冻结队列不一致")
        batch = batch_job_snapshot()
        parent = batch if batch.get("status") == "running" and batch.get("archive_job_id" if kind == "archive" else "verify_job_id") == job_id else None
        origin = None
        if kind == "verify" and job.get("origin_archive_job_id"):
            origin = _read_trusted_json_file(_archive_state_file(job["origin_archive_job_id"]))
            if origin.get("status") != "running" or origin.get("phase") not in ARCHIVE_AUTO_VERIFY_PHASES:
                raise RuntimeError("自动回读父任务状态不一致")
        reservation = _store_task_control({
            "schema_version": 1, "status": "pause-requested", "kind": kind,
            "job_id": job_id, "unit": job["unit"], "media_serial": job["media_serial"],
            "spec_sha256": tape_verify_worker.task_spec_digest(spec),
            "requested_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "batch": parent, "origin_archive": origin,
            "message": "等待当前文件完整写入后暂停" if kind == "archive" else "正在停止回读；未完成文件将从头校验",
        })
        # Reservation is committed first so a crash can never advance follow-ups.
        _pause_parents(reservation)
        _write_pause_command(kind, job_id, spec, "pause")
        return public_task_control()


def continue_or_release_task(kind: str, job_id: str, *, release: bool = False) -> dict:
    if kind == "archive" and not release:
        require_write_mode()
    with BATCH_ORCHESTRATION_LOCK, ARCHIVE_ORCHESTRATION_LOCK, TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
        reservation = task_control_snapshot()
        if reservation.get("kind") != kind or reservation.get("job_id") != job_id or public_task_control().get("status") != "paused":
            raise RuntimeError("任务尚未安全暂停，或原任务身份已变化")
        job = _task_control_child(reservation)
        if job.get("requires_manual_review") is True or not _transient_unit_absence_proven(reservation["unit"]):
            raise RuntimeError("原读写进程尚未完全退出，请稍后重试")
        with operation_lock(), staging_operation_lock():
            if any_tape_job_active(ignore_archive_job_id=(reservation.get("origin_archive") or {}).get("job_id")) or register_job_active() or import_job_active():
                raise RuntimeError("另一个任务正在运行，请稍后重试")
            if release:
                _pause_parents(reservation, release=True)
                if job["status"] == "paused":
                    _write_current_task_state(_task_control_state_path(kind, job_id), {
                        **job, "status": "cancelled", "phase": "released", "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                        "message": "剩余任务已释放；磁带和暂存文件均保留", "pending_auto_verify": False,
                    })
                _store_task_control(reservation, status="released")
                return {"status": "released", "job_id": job_id}
            if MAINTENANCE_FLAG.exists():
                raise RuntimeError("设备处于维护模式")
            media = mounted_media_identity()
            if media["media_serial"] != reservation["media_serial"]:
                raise RuntimeError("请装入并挂载原磁带：" + reservation["media_serial"])
            if job["status"] == "passed":
                _pause_parents(reservation, restore=True)
                _store_task_control(reservation, status="completed")
                return {"status": "running", "job_id": job_id}
            spec_path = JOBS_DIR / (f"{job_id}.spec.json" if kind == "archive" else f"{job_id}.verify.json")
            old_spec = _trusted_archive_spec(job_id) if kind == "archive" else _read_trusted_json_file(spec_path)
            if tape_verify_worker.task_spec_digest(old_spec) != reservation["spec_sha256"]:
                raise RuntimeError("暂停期间原任务快照已变化")
            spec = {**old_spec, "media": media} if kind == "archive" else {
                **old_spec, "mount_session_id": media["mount_session_id"],
                "proof_namespace": ensure_proof_namespace(media["mount_session_id"], create=True),
            }
            # Validate every unfinished source/generation before changing durable state.
            completed = {r["tape_path"] for r in job.get("results", []) if kind == "archive" or r.get("status") == "passed"}
            if kind == "archive":
                for item in spec["file_specs"]:
                    if "Archive/" + item["path"] in completed:
                        continue
                    with open_regular_file_no_follow(STAGING_DIR, item["path"]) as opened:
                        if stat_identity(opened[1]) != (item["stat_dev"], item["stat_ino"], item["size"], item["stat_mtime_ns"]):
                            raise RuntimeError("待写入暂存文件在暂停期间已变化")
            else:
                for item in spec["items"]:
                    record = tape_catalog.read_json(tape_catalog.media_record_path(media["media_serial"], item["tape_path"], CHECKSUM_DIR))
                    if not record or record.get("size") != item["size"] or record.get("sha256") != item["sha256"] or record.get("catalog_state") != "present":
                        raise RuntimeError("回读目标在暂停期间已变化")
                    if item.get("generation_fingerprint") is not None and staging_cleanup.archive_generation_fingerprint(record) != item["generation_fingerprint"]:
                        raise RuntimeError("回读目标归档代次已变化")
            checkpoint = {"schema_version": 1, "kind": kind, "job_id": job_id,
                "resume_id": uuid.uuid4().hex,
                "spec_sha256": tape_verify_worker.task_spec_digest(spec), "previous_spec": old_spec,
                "previous_state": job, "resumed_at": datetime.now().astimezone().isoformat(timespec="seconds")}
            origin_spec = (_trusted_archive_spec(reservation["origin_archive"]["job_id"])
                           if reservation.get("origin_archive") else None)
            if origin_spec is not None:
                if origin_spec["media"]["media_serial"] != media["media_serial"]:
                    raise RuntimeError("原归档父任务介质已变化")
                checkpoint["origin_previous_spec"] = origin_spec
            checkpoint_path = JOBS_DIR / f"{job_id}.resume.json"
            _durable_json_file(JOBS_DIR / f"{job_id}.resume-{uuid.uuid4().hex}.json", checkpoint)
            _durable_json_file(checkpoint_path, checkpoint)
            checkpoint_sha = hashlib.sha256((json.dumps(checkpoint, ensure_ascii=False, indent=2) + "\n").encode()).hexdigest()
            tape_verify_worker.read_resume_checkpoint(job_id, kind, spec, checkpoint_sha,
                                                     jobs_dir=JOBS_DIR, mount_dir=TAPE_MOUNT_DIR, checksum_dir=CHECKSUM_DIR)
            # Persist an intent before replacing spec/state. An interruption here
            # stays blocked, never guessed as permission to relaunch a worker.
            reservation = _store_task_control(reservation, status="resuming", resume_checkpoint_sha256=checkpoint_sha,
                                              message="正在恢复原队列；请勿重复启动")
            _durable_json_file(spec_path, spec)
            if origin_spec is not None:
                _durable_json_file(JOBS_DIR / f"{origin_spec['job_id']}.spec.json", {**origin_spec, "media": media})
            _write_pause_command(kind, job_id, spec, "run")
            launch_state = {**job, "status": "queued", "phase": "queued", "updated_at": checkpoint["resumed_at"], "resume_requested_at": checkpoint["resumed_at"]}
            launch_state.pop("started_at", None)
            _write_current_task_state(_task_control_state_path(kind, job_id), launch_state)
            if kind == "archive":
                command = _archive_worker_launch_command(spec["unit"], spec_path) + [checkpoint_sha]
            else:
                spec_sha = hashlib.sha256((json.dumps(spec, ensure_ascii=False, indent=2) + "\n").encode()).hexdigest()
                command = _verify_worker_launch_command(spec["unit"][:-8], spec_path, spec_sha, spec["proof_namespace"], checkpoint_sha)
        # Archive worker takes non-blocking locks: release them before launch,
        # while retaining the cross-process start lock and the durable reservation.
        started = run(command, timeout=20)
        if not started["ok"]:
            observed = _task_control_child(reservation)
            if not (observed.get("started_at") and observed.get("resume_checkpoint_sha256") == checkpoint_sha):
                if not observed.get("started_at") and _transient_unit_absence_proven(reservation["unit"]):
                    _durable_json_file(spec_path, old_spec)
                    if origin_spec is not None:
                        _durable_json_file(JOBS_DIR / f"{origin_spec['job_id']}.spec.json", origin_spec)
                    _write_current_task_state(_task_control_state_path(kind, job_id), job)
                    _write_pause_command(kind, job_id, old_spec, "pause")
                    _store_task_control(reservation, status="paused", message="继续启动失败，原暂停队列已保留")
                raise RuntimeError("继续任务启动结果未确认，已保留原队列且阻止后续任务")
        _pause_parents(reservation, restore=True)
        _store_task_control(reservation, status="running")
        return {"status": "running", "job_id": job_id}


def reconcile_task_control() -> None:
    """Recover admission bookkeeping, never guess that a worker may be started."""
    if task_control_snapshot().get("status") not in {"pause-requested", "resuming"}:
        return
    with BATCH_ORCHESTRATION_LOCK, ARCHIVE_ORCHESTRATION_LOCK, TAPE_CONTROL_LOCK, tape_start_lock():
        reservation = task_control_snapshot()
        if reservation.get("status") not in {"pause-requested", "resuming"}:
            return
        kind, job_id = reservation["kind"], reservation["job_id"]
        job = _task_control_child(reservation)
        spec_path = JOBS_DIR / (f"{job_id}.spec.json" if kind == "archive" else f"{job_id}.verify.json")
        if reservation["status"] == "pause-requested":
            _pause_parents(reservation)
            if job.get("status") in {"queued", "running"}:
                spec = _read_trusted_json_file(spec_path)
                if job.get("pause_supported") is not True or tape_verify_worker.task_spec_digest(spec) != reservation["spec_sha256"]:
                    raise RuntimeError("暂停恢复时原任务身份已变化")
                control = tape_verify_worker.read_task_control(job_id, kind, spec, jobs_dir=JOBS_DIR)
                if control is None:
                    _write_pause_command(kind, job_id, spec, "pause")
            elif job.get("status") in {"paused", "passed"} and _transient_unit_absence_proven(reservation["unit"]):
                with operation_lock(), staging_operation_lock():
                    _store_task_control(reservation, status="paused", message="任务已安全暂停，原队列已保留")
            return
        resume_sha = reservation.get("resume_checkpoint_sha256")
        if not isinstance(resume_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", resume_sha):
            raise RuntimeError("继续任务缺少冻结快照")
        if job.get("started_at") and job.get("resume_checkpoint_sha256") == resume_sha:
            _pause_parents(reservation, restore=True)
            _store_task_control(reservation, status="running")
            return
        if job.get("started_at") or job.get("status") != "queued" or not _transient_unit_absence_proven(reservation["unit"]):
            return
        with operation_lock(), staging_operation_lock():
            path = JOBS_DIR / f"{job_id}.resume.json"
            checkpoint = _read_trusted_json_file(path, maximum=16 * 1024 * 1024)
            payload = (json.dumps(checkpoint, ensure_ascii=False, indent=2) + "\n").encode()
            if (hashlib.sha256(payload).hexdigest() != resume_sha or checkpoint.get("job_id") != job_id
                or checkpoint.get("kind") != kind or checkpoint.get("previous_state", {}).get("status") != "paused"
                or job.get("resume_requested_at") != checkpoint.get("resumed_at")
                or job.get("results") != checkpoint["previous_state"].get("results")):
                raise RuntimeError("继续任务恢复快照或初始状态已变化")
            # No start publication means the worker could not have entered IO.
            # Exact unit absence + all locks exclude a delayed/parallel launch.
            old_spec = checkpoint["previous_spec"]
            _durable_json_file(spec_path, old_spec)
            origin = checkpoint.get("origin_previous_spec")
            if origin:
                _durable_json_file(JOBS_DIR / f"{origin['job_id']}.spec.json", origin)
            _write_current_task_state(_task_control_state_path(kind, job_id), checkpoint["previous_state"])
            _write_pause_command(kind, job_id, old_spec, "pause")
            _store_task_control(reservation, status="paused", message="未启动的继续请求已恢复为暂停；可以重试或释放")


def create_directory_download_token(raw_path: str, client_ip: str) -> dict:
    path = tape_directory_download.validate_download_directory_path(raw_path)
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
        _ensure_no_conflicting_tape_job()
        media = mounted_media_identity()
        lock_fd = acquire_operation_lock()
        try:
            with tape_directory_download.build_download_plan(
                TAPE_MOUNT_DIR,
                path,
                str(media["media_serial"]),
                mount_id_reader=DOWNLOAD_MOUNT_ID_READER,
            ) as plan:
                token = secrets.token_urlsafe(32)
                clock = time.monotonic()
                record = {
                    "client_ip": str(client_ip),
                    "media_serial": str(media["media_serial"]),
                    "path": path,
                    "target_identity": plan.target_identity,
                    "snapshot_digest": plan.snapshot_digest,
                    "file_count": plan.file_count,
                    "directory_count": plan.directory_count,
                    "logical_bytes": plan.logical_bytes,
                    "filename": plan.archive_root + ".zip",
                    "expires": clock + DOWNLOAD_TOKEN_TTL_SECONDS,
                }
        finally:
            release_operation_lock(lock_fd)
    with DOWNLOAD_TOKEN_LOCK:
        for old_token, old_record in list(DOWNLOAD_TOKENS.items()):
            if old_record["expires"] <= clock:
                DOWNLOAD_TOKENS.pop(old_token, None)
        while len(DOWNLOAD_TOKENS) >= 32:
            DOWNLOAD_TOKENS.pop(next(iter(DOWNLOAD_TOKENS)))
        DOWNLOAD_TOKENS[token] = record
    return {
        "token": token,
        "path": path,
        "filename": record["filename"],
        "file_count": record["file_count"],
        "directory_count": record["directory_count"],
        "logical_bytes": record["logical_bytes"],
        "expires_in_seconds": DOWNLOAD_TOKEN_TTL_SECONDS,
    }


def consume_directory_download_token(raw_token: str, client_ip: str) -> dict:
    token = str(raw_token or "")
    if not token or len(token) > 128:
        raise ValueError("目录下载令牌无效")
    clock = time.monotonic()
    with DOWNLOAD_TOKEN_LOCK:
        record = DOWNLOAD_TOKENS.get(token)
        if not record or record["expires"] <= clock or record["client_ip"] != str(client_ip):
            if record and record["expires"] <= clock:
                DOWNLOAD_TOKENS.pop(token, None)
            raise ValueError("目录下载令牌无效或已过期")
        DOWNLOAD_TOKENS.pop(token, None)
        return dict(record)


def _playback_file_identity(info: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        int(info.st_dev), int(info.st_ino), int(info.st_mode), int(info.st_nlink),
        int(info.st_size), int(info.st_mtime_ns),
    )


def _raise_if_playback_cancelled(cancelled=None) -> None:
    if cancelled is not None and cancelled():
        raise RuntimeError("播放准备已取消")


def _read_playback_bytes(stream, start: int, length: int, cancelled=None) -> bytes:
    if start < 0 or length < 0:
        raise ValueError("播放预读范围无效")
    _raise_if_playback_cancelled(cancelled)
    stream.seek(start)
    result = bytearray()
    while len(result) < length:
        _raise_if_playback_cancelled(cancelled)
        chunk = stream.read(min(1024 * 1024, length - len(result)))
        if not chunk:
            raise OSError("磁带文件预读未完成")
        result.extend(chunk)
    _raise_if_playback_cancelled(cancelled)
    return bytes(result)


def _read_playback_direct_bytes(
    relative: str,
    start: int,
    length: int,
    expected_identity: tuple[int, int, int, int, int, int],
    cancelled=None,
) -> bytes:
    """Read one aligned readiness window with O_DIRECT into page-aligned RAM."""
    if start < 0 or length <= 0:
        raise ValueError("播放就绪读取范围无效")
    alignment = tape_verify_worker.DIRECT_IO_ALIGNMENT
    aligned_start = start - (start % alignment)
    prefix = start - aligned_start
    required = prefix + length
    requested = ((required + alignment - 1) // alignment) * alignment
    _raise_if_playback_cancelled(cancelled)
    with tape_verify_worker.open_regular_file_direct_no_follow(
        TAPE_MOUNT_DIR, relative
    ) as opened:
        file_fd, info = opened
        if _playback_file_identity(info) != tuple(expected_identity):
            raise RuntimeError("播放文件在就绪读取期间发生变化")
        os.lseek(file_fd, aligned_start, os.SEEK_SET)
        buffer = mmap.mmap(-1, requested)
        view = memoryview(buffer)
        try:
            read_bytes = 0
            chunk_bytes = max(alignment, (1024 * 1024 // alignment) * alignment)
            while read_bytes < requested:
                _raise_if_playback_cancelled(cancelled)
                window_bytes = min(chunk_bytes, requested - read_bytes)
                window = view[read_bytes:read_bytes + window_bytes]
                try:
                    received = os.readv(file_fd, [window])
                finally:
                    window.release()
                if received <= 0:
                    break
                read_bytes += received
                if received < window_bytes:
                    break
            if read_bytes < required:
                raise OSError("磁带文件 O_DIRECT 就绪读取未完成")
            _raise_if_playback_cancelled(cancelled)
            return bytes(view[prefix:required])
        finally:
            view.release()
            buffer.close()


def _run_playback_disc_command(argv: list[str], timeout: float) -> str:
    try:
        result = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"光盘结构准备命令无法完成：{Path(argv[0]).name}") from exc
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip().splitlines()
        suffix = f"：{detail[-1][:240]}" if detail else ""
        raise RuntimeError(
            f"光盘结构准备命令失败：{Path(argv[0]).name}{suffix}"
        )
    return result.stdout.strip()


def _disc_child_directory(parent: Path, expected_name: str) -> Path | None:
    try:
        entries = list(os.scandir(parent))
    except OSError:
        return None
    for entry in entries:
        if entry.name.casefold() != expected_name.casefold():
            continue
        try:
            if entry.is_dir(follow_symlinks=False):
                return Path(entry.path)
        except OSError:
            continue
    return None


def _read_disc_file_window(path: Path, start: int, length: int, cancelled=None) -> int:
    _raise_if_playback_cancelled(cancelled)
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    file_fd = os.open(path, flags)
    try:
        info = os.fstat(file_fd)
        if not stat.S_ISREG(info.st_mode):
            return 0
        os.lseek(file_fd, start, os.SEEK_SET)
        remaining = min(length, max(0, int(info.st_size) - start))
        total = 0
        while total < remaining:
            _raise_if_playback_cancelled(cancelled)
            chunk = os.read(file_fd, min(1024 * 1024, remaining - total))
            if not chunk:
                break
            total += len(chunk)
        return total
    finally:
        os.close(file_fd)


def _disc_contiguous_physical_window(path: Path, start: int, length: int) -> int:
    """Map one mounted disc-file window back to its byte offset in the ISO."""
    if start < 0 or length <= 0:
        raise ValueError("光盘文件映射范围无效")
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    file_fd = os.open(path, flags)
    try:
        info = os.fstat(file_fd)
        if not stat.S_ISREG(info.st_mode) or start + length > int(info.st_size):
            raise ValueError("光盘文件映射超出主影片范围")
        block_size_buffer = array("i", [0])
        fcntl.ioctl(
            file_fd,
            PLAYBACK_FIGETBSZ_IOCTL,
            block_size_buffer,
            True,
        )
        block_size = int(block_size_buffer[0])
        if (
            block_size < 512
            or block_size > 1024 * 1024
            or block_size & (block_size - 1)
        ):
            raise OSError("光盘文件系统返回了无效块大小")

        first_logical_block = start // block_size
        last_logical_block = (start + length - 1) // block_size
        first_physical_block: int | None = None
        for logical_block in range(first_logical_block, last_logical_block + 1):
            mapped_block = array("i", [logical_block])
            fcntl.ioctl(file_fd, PLAYBACK_FIBMAP_IOCTL, mapped_block, True)
            physical_block = int(mapped_block[0])
            if physical_block <= 0:
                raise OSError("光盘主影片存在未映射的数据块")
            if first_physical_block is None:
                first_physical_block = physical_block
            elif physical_block != first_physical_block + (
                logical_block - first_logical_block
            ):
                raise OSError("光盘主影片预读窗口不是连续数据块")
        if first_physical_block is None:
            raise OSError("光盘主影片未返回物理数据块")
        return first_physical_block * block_size + start % block_size
    finally:
        os.close(file_fd)


def _prepare_infuse_disc_structure(stream, cancelled=None) -> dict:
    """Warm BDMV metadata and map its main-stream edges into the source ISO."""
    _raise_if_playback_cancelled(cancelled)
    runtime_info = os.lstat(PLAYBACK_DISC_RUNTIME_ROOT)
    if not stat.S_ISDIR(runtime_info.st_mode) or stat.S_ISLNK(runtime_info.st_mode):
        raise RuntimeError("光盘结构准备运行目录不安全")
    mount_dir = PLAYBACK_DISC_RUNTIME_ROOT / f"fnos-tape-disc-{uuid.uuid4().hex}"
    mount_dir.mkdir(mode=0o700)
    loop_device = ""
    mounted = False
    primary_failed = False
    cleanup_errors: list[str] = []
    try:
        source = f"/proc/{os.getpid()}/fd/{stream.fileno()}"
        loop_device = _run_playback_disc_command(
            [PLAYBACK_LOSETUP, "--find", "--show", "--read-only", source],
            30,
        ).splitlines()[-1].strip()
        if not re.fullmatch(r"/dev/loop\d+", loop_device):
            raise RuntimeError("光盘结构准备未获得有效只读 loop 设备")
        _run_playback_disc_command(
            [
                PLAYBACK_MOUNT,
                "-o",
                "ro,nosuid,nodev,noexec",
                loop_device,
                str(mount_dir),
            ],
            PLAYBACK_DISC_PREPARE_TIMEOUT_SECONDS,
        )
        mounted = True
        _raise_if_playback_cancelled(cancelled)

        bdmv = _disc_child_directory(mount_dir, "BDMV")
        if bdmv is None:
            return {
                "bdmv": False,
                "metadata_files": 0,
                "metadata_bytes": 0,
                "main_stream": "",
                "main_stream_size": 0,
                "main_head_bytes": 0,
                "main_tail_bytes": 0,
                "main_head_iso_offset": None,
                "main_tail_iso_offset": None,
            }

        metadata_candidates: list[tuple[Path, int]] = []
        for current, directory_names, file_names in os.walk(bdmv, followlinks=False):
            _raise_if_playback_cancelled(cancelled)
            current_path = Path(current)
            relative = current_path.relative_to(bdmv)
            if relative.parts and relative.parts[0].casefold() in {"stream", "ssif"}:
                directory_names[:] = []
                continue
            directory_names[:] = sorted(
                name
                for name in directory_names
                if name.casefold() not in {"stream", "ssif"}
            )
            for name in sorted(file_names):
                path = current_path / name
                try:
                    info = path.lstat()
                except OSError:
                    continue
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_size < 0
                    or info.st_size > PLAYBACK_DISC_METADATA_MAX_FILE_BYTES
                ):
                    continue
                metadata_candidates.append((path, int(info.st_size)))

        metadata_files = 0
        metadata_bytes = 0
        for path, size in metadata_candidates:
            _raise_if_playback_cancelled(cancelled)
            if metadata_bytes + size > PLAYBACK_DISC_METADATA_MAX_TOTAL_BYTES:
                break
            read_bytes = _read_disc_file_window(path, 0, size, cancelled)
            if read_bytes != size:
                raise OSError("光盘 BDMV 元数据预读未完成")
            metadata_files += 1
            metadata_bytes += read_bytes

        stream_dir = _disc_child_directory(bdmv, "STREAM")
        main_stream_path: Path | None = None
        main_stream_size = 0
        if stream_dir is not None:
            for entry in os.scandir(stream_dir):
                _raise_if_playback_cancelled(cancelled)
                if not entry.name.casefold().endswith(".m2ts"):
                    continue
                try:
                    info = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISREG(info.st_mode) and info.st_size > main_stream_size:
                    main_stream_path = Path(entry.path)
                    main_stream_size = int(info.st_size)

        main_head_bytes = 0
        main_tail_bytes = 0
        main_head_iso_offset: int | None = None
        main_tail_iso_offset: int | None = None
        main_stream_name = ""
        if main_stream_path is not None and main_stream_size > 0:
            _raise_if_playback_cancelled(cancelled)
            main_stream_name = main_stream_path.name
            main_head_probe_bytes = min(
                main_stream_size,
                PLAYBACK_DISC_MAIN_HEAD_BYTES,
            )
            main_head_iso_offset = _disc_contiguous_physical_window(
                main_stream_path,
                0,
                main_head_probe_bytes,
            )
            tail_start = max(0, main_stream_size - PLAYBACK_DISC_MAIN_TAIL_BYTES)
            main_tail_probe_bytes = main_stream_size - tail_start
            main_tail_iso_offset = _disc_contiguous_physical_window(
                main_stream_path,
                tail_start,
                main_tail_probe_bytes,
            )
            _raise_if_playback_cancelled(cancelled)
            source_size = int(os.fstat(stream.fileno()).st_size)
            if (
                main_head_iso_offset < 0
                or main_tail_iso_offset < 0
                or main_head_iso_offset + main_head_probe_bytes > source_size
                or main_tail_iso_offset + main_tail_probe_bytes > source_size
            ):
                raise OSError("光盘主影片映射超出 ISO 文件范围")

            # Infuse probes up to one bounded open Range after either edge.  The
            # extra bytes make those startup probes entirely RAM-backed instead
            # of opening Infuse first and seeking the tape afterwards.
            desired_main_head_end = min(
                source_size,
                main_head_iso_offset
                + main_head_probe_bytes
                + PLAYBACK_OPEN_RANGE_MAX_BYTES,
            )
            direct_alignment = max(
                1,
                int(tape_verify_worker.DIRECT_IO_ALIGNMENT),
            )
            if desired_main_head_end < source_size:
                desired_main_head_end = min(
                    source_size,
                    (
                        (desired_main_head_end + direct_alignment - 1)
                        // direct_alignment
                    )
                    * direct_alignment,
                )
            main_head_bytes = desired_main_head_end - main_head_iso_offset
            main_tail_bytes = min(
                source_size - main_tail_iso_offset,
                main_tail_probe_bytes + PLAYBACK_OPEN_RANGE_MAX_BYTES,
            )
        _raise_if_playback_cancelled(cancelled)
        return {
            "bdmv": True,
            "metadata_files": metadata_files,
            "metadata_bytes": metadata_bytes,
            "main_stream": main_stream_name,
            "main_stream_size": main_stream_size,
            "main_head_bytes": main_head_bytes,
            "main_tail_bytes": main_tail_bytes,
            "main_head_iso_offset": main_head_iso_offset,
            "main_tail_iso_offset": main_tail_iso_offset,
        }
    except BaseException:
        primary_failed = True
        raise
    finally:
        if mounted:
            try:
                _run_playback_disc_command([PLAYBACK_UMOUNT, str(mount_dir)], 60)
                mounted = False
            except RuntimeError as exc:
                cleanup_errors.append(str(exc))
        if loop_device and not mounted:
            try:
                _run_playback_disc_command([PLAYBACK_LOSETUP, "--detach", loop_device], 30)
            except RuntimeError as exc:
                cleanup_errors.append(str(exc))
        if not mounted:
            try:
                mount_dir.rmdir()
            except OSError as exc:
                cleanup_errors.append(f"光盘结构准备目录未清理：{exc}")
        if cleanup_errors:
            message = "；".join(cleanup_errors)
            if primary_failed:
                print(f"Playback disc cleanup warning: {message}", flush=True)
            else:
                raise RuntimeError(message)


def playback_memory_cache_put(etag: str, start: int, data: bytes) -> None:
    """Keep a bounded RAM startup window that can also seed the disk cache."""
    global PLAYBACK_MEMORY_CACHE_BYTES
    payload = bytes(data)
    if not payload or len(payload) > PLAYBACK_MEMORY_CACHE_MAX_BYTES:
        return
    key = (str(etag), int(start), int(start) + len(payload) - 1)
    with PLAYBACK_MEMORY_CACHE_LOCK:
        previous = PLAYBACK_MEMORY_CACHE.pop(key, None)
        if previous is not None:
            PLAYBACK_MEMORY_CACHE_BYTES -= len(previous)
        while (
            PLAYBACK_MEMORY_CACHE
            and PLAYBACK_MEMORY_CACHE_BYTES + len(payload) > PLAYBACK_MEMORY_CACHE_MAX_BYTES
        ):
            _old_key, old_payload = PLAYBACK_MEMORY_CACHE.popitem(last=False)
            PLAYBACK_MEMORY_CACHE_BYTES -= len(old_payload)
        PLAYBACK_MEMORY_CACHE[key] = payload
        PLAYBACK_MEMORY_CACHE_BYTES += len(payload)


def playback_memory_cache_get(etag: str, start: int, end: int) -> bytes | None:
    """Return one fully covered byte range, joining adjacent RAM windows if needed."""
    if start < 0 or end < start:
        return None
    with PLAYBACK_MEMORY_CACHE_LOCK:
        matches = [
            (key, payload)
            for key, payload in PLAYBACK_MEMORY_CACHE.items()
            if key[0] == str(etag) and key[1] <= end and key[2] >= start
        ]
        matches.sort(key=lambda item: (item[0][1], -item[0][2]))
        cursor = start
        pieces: list[bytes] = []
        touched: list[tuple[str, int, int]] = []
        while cursor <= end:
            covering = [item for item in matches if item[0][1] <= cursor <= item[0][2]]
            if not covering:
                return None
            key, payload = max(covering, key=lambda item: item[0][2])
            piece_end = min(end, key[2])
            offset = cursor - key[1]
            pieces.append(payload[offset:offset + piece_end - cursor + 1])
            touched.append(key)
            cursor = piece_end + 1
        for key in touched:
            if key in PLAYBACK_MEMORY_CACHE:
                PLAYBACK_MEMORY_CACHE.move_to_end(key)
        return b"".join(pieces)


def playback_memory_cache_prefix(etag: str, start: int, end: int) -> bytes | None:
    """Return the longest contiguous cached window beginning exactly at start."""
    if start < 0 or end < start:
        return None
    with PLAYBACK_MEMORY_CACHE_LOCK:
        matches = [
            (key, payload)
            for key, payload in PLAYBACK_MEMORY_CACHE.items()
            if key[0] == str(etag) and key[1] <= end and key[2] >= start
        ]
        matches.sort(key=lambda item: (item[0][1], -item[0][2]))
        cursor = start
        pieces: list[bytes] = []
        touched: list[tuple[str, int, int]] = []
        while cursor <= end:
            covering = [item for item in matches if item[0][1] <= cursor <= item[0][2]]
            if not covering:
                break
            key, payload = max(covering, key=lambda item: item[0][2])
            piece_end = min(end, key[2])
            offset = cursor - key[1]
            pieces.append(payload[offset:offset + piece_end - cursor + 1])
            touched.append(key)
            cursor = piece_end + 1
        for key in touched:
            if key in PLAYBACK_MEMORY_CACHE:
                PLAYBACK_MEMORY_CACHE.move_to_end(key)
        return b"".join(pieces) if pieces else None


def playback_disc_prepared_get(etag: str) -> dict | None:
    with PLAYBACK_DISC_PREPARED_LOCK:
        summary = PLAYBACK_DISC_PREPARED.get(str(etag))
        if summary is None:
            return None
        PLAYBACK_DISC_PREPARED.move_to_end(str(etag))
        return dict(summary)


def playback_disc_prepared_put(etag: str, summary: dict) -> None:
    with PLAYBACK_DISC_PREPARED_LOCK:
        PLAYBACK_DISC_PREPARED[str(etag)] = dict(summary)
        PLAYBACK_DISC_PREPARED.move_to_end(str(etag))
        while len(PLAYBACK_DISC_PREPARED) > 16:
            PLAYBACK_DISC_PREPARED.popitem(last=False)


def clear_playback_memory_cache() -> None:
    global PLAYBACK_MEMORY_CACHE_BYTES
    with PLAYBACK_MEMORY_CACHE_LOCK:
        PLAYBACK_MEMORY_CACHE.clear()
        PLAYBACK_MEMORY_CACHE_BYTES = 0
    with PLAYBACK_DISC_PREPARED_LOCK:
        PLAYBACK_DISC_PREPARED.clear()


def playback_memory_cache_windows(etag: str) -> list[tuple[int, bytes]]:
    """Return a stable copy of every RAM window belonging to one media file."""
    with PLAYBACK_MEMORY_CACHE_LOCK:
        return [
            (int(key[1]), bytes(payload))
            for key, payload in PLAYBACK_MEMORY_CACHE.items()
            if key[0] == str(etag)
        ]


def _remove_stale_web_transcode_directory(
    cache_root_fd: int,
    name: str,
) -> None:
    """Remove one validated flat HLS directory left by an old monitor process."""
    directory_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    directory_fd = os.open(name, directory_flags, dir_fd=cache_root_fd)
    try:
        info = os.fstat(directory_fd)
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            raise RuntimeError("遗留网页转码目录身份或权限不安全")
        with os.scandir(directory_fd) as entries:
            for entry in entries:
                if not re.fullmatch(
                    r"(?:index\.m3u8(?:\.tmp)?|init\.mp4(?:\.tmp)?|ffmpeg\.log|"
                    r"segment-[0-9]{8}\.(?:ts|m4s)(?:\.tmp)?)",
                    entry.name,
                ):
                    raise RuntimeError("网页转码目录包含未知对象，已拒绝启动")
                child = entry.stat(follow_symlinks=False)
                if (
                    not stat.S_ISREG(child.st_mode)
                    or child.st_nlink != 1
                    or child.st_uid != os.geteuid()
                ):
                    raise RuntimeError("遗留网页转码文件身份不安全")
                os.unlink(entry.name, dir_fd=directory_fd)
    finally:
        os.close(directory_fd)
    os.rmdir(name, dir_fd=cache_root_fd)


def initialize_playback_disk_cache() -> None:
    """Validate the private cache root and remove files left by an old process."""
    if PLAYBACK_DISK_CACHE_REQUIRED and not PLAYBACK_DISK_CACHE_ENABLED:
        raise RuntimeError("播放磁盘缓存配置无效")
    if not PLAYBACK_DISK_CACHE_ENABLED:
        return
    cache_root = Path(os.path.abspath(os.fspath(PLAYBACK_DISK_CACHE_DIR)))
    if not cache_root.is_absolute() or cache_root == Path("/"):
        raise RuntimeError("播放磁盘缓存目录必须是安全的绝对路径")
    try:
        cache_root.mkdir(mode=0o700)
    except FileExistsError:
        pass
    root_info = cache_root.lstat()
    if (
        not stat.S_ISDIR(root_info.st_mode)
        or stat.S_ISLNK(root_info.st_mode)
        or root_info.st_uid != os.geteuid()
        or stat.S_IMODE(root_info.st_mode) != 0o700
    ):
        raise RuntimeError("播放磁盘缓存目录身份或权限不安全")
    directory_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_CLOEXEC", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    directory_fd = os.open(cache_root, directory_flags)
    try:
        rebound = os.fstat(directory_fd)
        if (rebound.st_dev, rebound.st_ino) != (root_info.st_dev, root_info.st_ino):
            raise RuntimeError("播放磁盘缓存目录在检查期间发生变化")
        with os.scandir(directory_fd) as entries:
            for entry in entries:
                if re.fullmatch(r"transcode-[0-9a-f]{32}", entry.name):
                    entry_info = entry.stat(follow_symlinks=False)
                    if not stat.S_ISDIR(entry_info.st_mode):
                        raise RuntimeError("遗留网页转码对象不是安全目录")
                    _remove_stale_web_transcode_directory(
                        directory_fd,
                        entry.name,
                    )
                    continue
                if not re.fullmatch(r"playback-[0-9a-f]{32}\.cache", entry.name):
                    raise RuntimeError("播放磁盘缓存目录包含未知对象，已拒绝启动")
                info = entry.stat(follow_symlinks=False)
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_nlink != 1
                    or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o600
                ):
                    raise RuntimeError("遗留播放缓存文件身份或权限不安全")
                os.unlink(entry.name, dir_fd=directory_fd)
    finally:
        os.close(directory_fd)


class PlaybackDiskCacheSession:
    """One tape-backed, sparse-range-aware playback cache on FnOS storage."""

    def __init__(self, record: dict):
        size = record.get("size")
        identity = record.get("identity")
        if type(size) is not int or size <= 0:
            raise ValueError("播放缓存文件大小无效")
        if size > PLAYBACK_DISK_CACHE_MAX_BYTES:
            raise RuntimeError("影片超过播放临时缓存上限")
        if not isinstance(identity, (tuple, list)) or len(identity) != 6:
            raise ValueError("播放缓存文件身份无效")

        self.etag = str(record["etag"])
        self.media_serial = str(record["media_serial"])
        self.relative = str(record["path"])
        self.filename = str(record["filename"])
        self.identity = tuple(int(value) for value in identity)
        self.size = size
        self.prefetch_offset = max(
            0,
            min(size, int(record.get("prefetch_offset", 0) or 0)),
        )
        self.cache_name = f"playback-{uuid.uuid4().hex}.cache"
        self.cache_path = PLAYBACK_DISK_CACHE_DIR / self.cache_name
        self._condition = threading.Condition()
        self._ranges: list[tuple[int, int]] = []
        self._leases: set[str] = set()
        self._requested_offset: int | None = None
        self._worker_cursor: int | None = self.prefetch_offset
        self._active_readers = 0
        self._last_activity = time.monotonic()
        self._stop_requested = False
        self._stop_reason = ""
        self._worker_running = False
        self._ready = False
        self._stopped = False
        self._error = ""
        self._status = "allocating"
        self._started_at = datetime.now().astimezone().isoformat(timespec="seconds")
        self._completed_at: str | None = None
        self._ready_event = threading.Event()
        self._thread = threading.Thread(
            target=self._worker,
            name=f"playback-cache-{uuid.uuid4().hex[:8]}",
            daemon=True,
        )
        self._directory_fd = -1
        self._cache_fd = -1

        directory_flags = (
            os.O_RDONLY
            | getattr(os, "O_DIRECTORY", 0)
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0)
        )
        try:
            usage = shutil.disk_usage(PLAYBACK_DISK_CACHE_DIR)
            if usage.free < size + PLAYBACK_DISK_CACHE_RESERVE_BYTES:
                raise RuntimeError("飞牛磁盘剩余空间不足，无法建立影片临时缓存")
            self._directory_fd = os.open(PLAYBACK_DISK_CACHE_DIR, directory_flags)
            self._cache_fd = os.open(
                self.cache_name,
                os.O_RDWR
                | os.O_CREAT
                | os.O_EXCL
                | getattr(os, "O_CLOEXEC", 0)
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
                dir_fd=self._directory_fd,
            )
            # FnOS ACL normalization can create a regular file as 0700 even
            # when open(2) requested 0600.  The private 0700 parent prevents
            # exposure; normalize the held inode before accepting its identity.
            os.fchmod(self._cache_fd, 0o600)
            cache_info = os.fstat(self._cache_fd)
            if (
                not stat.S_ISREG(cache_info.st_mode)
                or cache_info.st_nlink != 1
                or cache_info.st_uid != os.geteuid()
                or stat.S_IMODE(cache_info.st_mode) != 0o600
            ):
                raise RuntimeError("播放临时缓存文件身份或权限不安全")
            allocator = getattr(os, "posix_fallocate", None)
            if allocator is None:
                os.ftruncate(self._cache_fd, size)
            else:
                try:
                    allocator(self._cache_fd, 0, size)
                except OSError as exc:
                    if exc.errno not in {errno.ENOSYS, errno.EOPNOTSUPP, errno.ENOTSUP}:
                        raise
                    os.ftruncate(self._cache_fd, size)
            if os.fstat(self._cache_fd).st_size != size:
                raise RuntimeError("播放临时缓存空间预留不完整")
            for start, payload in playback_memory_cache_windows(self.etag):
                if start < 0 or start >= size or not payload:
                    continue
                data = payload[:size - start]
                self._write_cache(start, data)
                with self._condition:
                    self._merge_range_locked(start, start + len(data))
            with self._condition:
                self._status = "prepared"
        except BaseException:
            self._destroy_cache_file()
            raise

    def matches(self, record: dict) -> bool:
        return bool(
            self.etag == str(record.get("etag"))
            and self.media_serial == str(record.get("media_serial"))
            and self.relative == str(record.get("path"))
            and self.identity == tuple(record.get("identity") or ())
            and self.size == record.get("size")
        )

    def start(self, timeout: float = 60.0) -> None:
        self._thread.start()
        if not self._ready_event.wait(timeout=max(0.1, timeout)):
            self.request_stop("startup-timeout")
            raise RuntimeError("播放缓存后台读带任务启动超时")
        with self._condition:
            if not self._ready:
                raise RuntimeError(self._error or "播放缓存后台读带任务启动失败")

    def join(self, timeout: float | None = None) -> None:
        if self._thread.ident is not None:
            self._thread.join(timeout=timeout)

    def is_alive(self) -> bool:
        return self._thread.is_alive()

    def request_stop(self, reason: str = "requested") -> None:
        with self._condition:
            self._stop_requested = True
            self._stop_reason = str(reason or "requested")
            self._condition.notify_all()

    def touch(self) -> None:
        with self._condition:
            self._last_activity = time.monotonic()
            self._condition.notify_all()

    def add_lease(self, lease_id: str) -> None:
        lease = str(lease_id or "")
        if not lease:
            raise ValueError("播放缓存租约无效")
        with self._condition:
            if self._stopped or self._cache_fd < 0:
                raise RuntimeError("影片临时缓存会话已结束")
            self._leases.add(lease)
            self._last_activity = time.monotonic()
            self._condition.notify_all()

    def release_lease(self, lease_id: str, reason: str) -> tuple[bool, int, bool]:
        lease = str(lease_id or "")
        with self._condition:
            owned = lease in self._leases
            if owned:
                self._leases.remove(lease)
            remaining = len(self._leases)
            stop_requested = bool(owned and remaining == 0)
            if stop_requested:
                self._stop_requested = True
                self._stop_reason = str(reason or "client-release")
            self._last_activity = time.monotonic()
            self._condition.notify_all()
            return owned, remaining, stop_requested

    def has_lease(self, lease_id: str) -> bool:
        """Return whether this cache still owns a client playback lease."""
        lease = str(lease_id or "")
        with self._condition:
            return bool(lease and lease in self._leases and not self._stopped)

    @contextmanager
    def reader(self, start: int, end: int):
        with self._condition:
            if self._stopped or self._cache_fd < 0:
                raise RuntimeError("影片临时缓存会话已结束")
            self._active_readers += 1
            self._last_activity = time.monotonic()
            self._request_offset_locked(start)
            self._condition.notify_all()
        try:
            yield self
        finally:
            with self._condition:
                self._active_readers = max(0, self._active_readers - 1)
                self._last_activity = time.monotonic()
                self._condition.notify_all()

    def is_cached(self, start: int, end: int) -> bool:
        with self._condition:
            return self._range_cached_locked(start, end + 1)

    def read_when_available(self, offset: int, maximum: int, cancelled=None) -> bytes:
        if offset < 0 or maximum <= 0 or offset >= self.size:
            raise ValueError("播放缓存读取范围无效")
        maximum = min(maximum, self.size - offset)
        while True:
            with self._condition:
                self._last_activity = time.monotonic()
                contiguous_end = self._contiguous_end_locked(offset)
                if contiguous_end > offset:
                    read_size = min(maximum, contiguous_end - offset)
                    cache_fd = self._cache_fd
                    if cache_fd < 0:
                        raise RuntimeError("影片临时缓存已回收")
                    break
                if self._error:
                    raise RuntimeError(self._error)
                if self._stop_requested or self._stopped:
                    raise RuntimeError("影片临时缓存会话已结束")
                self._request_offset_locked(offset)
                self._condition.notify_all()
                self._condition.wait(timeout=0.25)
            if cancelled is not None and cancelled():
                raise ConnectionResetError("播放客户端在等待缓存时已断开")
        payload = os.pread(cache_fd, read_size, offset)
        if len(payload) != read_size:
            raise OSError("影片临时缓存读取不完整")
        return payload

    def send_cached_range(self, connection, start: int, end: int, cancelled=None) -> int:
        """Send an already cached range with kernel zero-copy when available.

        The duplicated descriptor keeps the exact cache inode stable while the
        worker remains protected by ``reader()``.  Unsupported sendfile paths
        return the number already sent so the HTTP handler can continue with
        the ordinary bounded pread/write fallback.
        """
        if start < 0 or end < start or end >= self.size:
            raise ValueError("播放缓存发送范围无效")
        sender = getattr(os, "sendfile", None)
        if sender is None:
            return 0
        with self._condition:
            if self._cache_fd < 0 or not self._range_cached_locked(start, end + 1):
                return 0
            cache_fd = os.dup(self._cache_fd)
        output_fd = connection.fileno()
        offset = start
        remaining = end - start + 1
        deadline = time.monotonic() + PLAYBACK_SOCKET_TIMEOUT_SECONDS
        unsupported = {
            errno.EINVAL,
            errno.ENOSYS,
            errno.EOPNOTSUPP,
            errno.ENOTSUP,
        }
        try:
            while remaining:
                if cancelled is not None and cancelled():
                    raise ConnectionResetError("播放客户端在缓存发送期间已断开")
                try:
                    sent = sender(
                        output_fd,
                        cache_fd,
                        offset,
                        min(16 * 1024 * 1024, remaining),
                    )
                except BlockingIOError:
                    now = time.monotonic()
                    if now >= deadline:
                        raise TimeoutError("播放缓存发送超时")
                    select.select([], [connection], [], min(0.25, deadline - now))
                    continue
                except InterruptedError:
                    continue
                except OSError as exc:
                    if exc.errno in unsupported:
                        return offset - start
                    raise
                if sent is None:
                    sent = 0
                if sent <= 0:
                    raise OSError("播放缓存零拷贝发送未完成")
                offset += sent
                remaining -= sent
                deadline = time.monotonic() + PLAYBACK_SOCKET_TIMEOUT_SECONDS
            return offset - start
        finally:
            os.close(cache_fd)

    def snapshot(self) -> dict:
        with self._condition:
            cached_bytes = sum(end - start for start, end in self._ranges)
            return {
                "enabled": True,
                "active": bool(self._worker_running and not self._stopped),
                "status": self._status,
                "filename": self.filename,
                "size": self.size,
                "cached_bytes": cached_bytes,
                "cached_percent": round(cached_bytes * 100 / self.size, 2),
                "active_readers": self._active_readers,
                "active_leases": len(self._leases),
                "worker_cursor": self._worker_cursor,
                "idle_cleanup_seconds": PLAYBACK_DISK_CACHE_IDLE_SECONDS,
                "started_at": self._started_at,
                "completed_at": self._completed_at,
                "error": self._error or None,
            }

    def _request_offset_locked(self, offset: int) -> None:
        if self._contiguous_end_locked(offset) > offset:
            return
        cursor = self._worker_cursor
        if (
            cursor is None
            or offset < cursor
            or offset > cursor + PLAYBACK_DISK_CACHE_SEEK_THRESHOLD_BYTES
        ):
            self._requested_offset = offset

    def _range_cached_locked(self, start: int, end: int) -> bool:
        return self._contiguous_end_locked(start) >= end

    def _contiguous_end_locked(self, offset: int) -> int:
        for start, end in self._ranges:
            if start <= offset < end:
                return end
            if start > offset:
                break
        return offset

    def _first_gap_locked(self) -> int:
        cursor = 0
        for start, end in self._ranges:
            if start > cursor:
                return cursor
            cursor = max(cursor, end)
            if cursor >= self.size:
                return self.size
        return cursor

    def _all_cached_locked(self) -> bool:
        return bool(
            self._ranges
            and self._ranges[0][0] == 0
            and self._ranges[0][1] >= self.size
        )

    def _merge_range_locked(self, start: int, end: int) -> None:
        if end <= start:
            return
        merged: list[tuple[int, int]] = []
        for old_start, old_end in sorted((*self._ranges, (start, end))):
            if not merged or old_start > merged[-1][1]:
                merged.append((old_start, old_end))
            else:
                merged[-1] = (merged[-1][0], max(merged[-1][1], old_end))
        self._ranges = merged

    def _write_cache(self, start: int, payload: bytes) -> None:
        written = 0
        while written < len(payload):
            count = os.pwrite(self._cache_fd, payload[written:], start + written)
            if count <= 0:
                raise OSError("影片临时缓存写入未完成")
            written += count

    def _worker(self) -> None:
        failure = ""
        try:
            with playback_stream_turn(), tape_playback_lock(), TAPE_BROWSE_LOCK:
                _ensure_no_conflicting_tape_job()
                media = mounted_media_identity()
                if str(media.get("media_serial")) != self.media_serial:
                    raise RuntimeError("播放缓存绑定的磁带已更换")
                relative, target = safe_tape_relative_path(self.relative)
                if target.is_symlink() or not target.is_file():
                    raise FileNotFoundError("播放缓存源文件不存在")
                with open_regular_file_no_follow(TAPE_MOUNT_DIR, relative) as opened:
                    stream, info = opened
                    if _playback_file_identity(info) != self.identity:
                        raise RuntimeError("播放文件在缓存启动前发生变化")
                    with self._condition:
                        self._worker_running = True
                        self._status = "starting"
                        self._condition.notify_all()
                    self._copy_from_tape(stream)
        except BaseException as exc:
            failure = str(exc) or type(exc).__name__
            with self._condition:
                self._error = failure
                self._status = "failed"
        finally:
            with self._condition:
                if not self._ready_event.is_set():
                    self._ready_event.set()
                self._worker_running = False
                self._stopped = True
                if not failure:
                    self._status = "reclaimed"
                self._condition.notify_all()
                while self._active_readers:
                    self._condition.wait(timeout=0.25)
            self._destroy_cache_file()
            with self._condition:
                self._ranges.clear()
                self._worker_cursor = None
                self._condition.notify_all()
            if failure:
                print(f"Playback cache failed: {failure}", flush=True)
            else:
                print(
                    f"Playback cache reclaimed: reason={self._stop_reason or 'completed'}",
                    flush=True,
                )

    def _copy_from_tape(self, stream) -> None:
        cursor = self.prefetch_offset
        position: int | None = None
        while True:
            with self._condition:
                now = time.monotonic()
                idle = now - self._last_activity
                if self._stop_requested:
                    return
                if self._active_readers == 0 and idle >= PLAYBACK_DISK_CACHE_IDLE_SECONDS:
                    self._stop_requested = True
                    self._stop_reason = "idle-timeout"
                    return
                requested = self._requested_offset
                self._requested_offset = None
                if requested is not None and self._contiguous_end_locked(requested) == requested:
                    cursor = requested
                    position = None
                    self._status = "seeking"
                if self._all_cached_locked():
                    if self._active_readers == 0 and PLAYBACK_DISK_CACHE_RESERVE_BYTES > 0:
                        try:
                            free_bytes = shutil.disk_usage(PLAYBACK_DISK_CACHE_DIR).free
                        except OSError:
                            free_bytes = PLAYBACK_DISK_CACHE_RESERVE_BYTES
                        if free_bytes < PLAYBACK_DISK_CACHE_RESERVE_BYTES:
                            self._stop_requested = True
                            self._stop_reason = "disk-pressure"
                            return
                    if not self._ready:
                        self._ready = True
                        self._ready_event.set()
                    if self._completed_at is None:
                        self._completed_at = datetime.now().astimezone().isoformat(
                            timespec="seconds"
                        )
                    self._status = "complete"
                    self._worker_cursor = self.size
                    wait_for = max(
                        0.05,
                        min(1.0, PLAYBACK_DISK_CACHE_IDLE_SECONDS - idle),
                    )
                    self._condition.wait(timeout=wait_for)
                    continue
                if cursor >= self.size:
                    cursor = self._first_gap_locked()
                    position = None
                self._worker_cursor = cursor
                self._condition.notify_all()

            if position != cursor:
                stream.seek(cursor)
                position = cursor
            payload = stream.read(
                min(PLAYBACK_DISK_CACHE_CHUNK_BYTES, self.size - cursor)
            )
            if not payload:
                raise OSError("磁带影片在连续缓存期间提前结束")
            self._write_cache(cursor, payload)
            range_start = cursor
            cursor += len(payload)
            position = cursor
            with self._condition:
                self._merge_range_locked(range_start, cursor)
                self._worker_cursor = cursor
                self._status = "caching"
                if not self._ready:
                    self._ready = True
                    self._ready_event.set()
                self._condition.notify_all()

    def _destroy_cache_file(self) -> None:
        cache_fd, self._cache_fd = self._cache_fd, -1
        directory_fd, self._directory_fd = self._directory_fd, -1
        if cache_fd >= 0:
            try:
                os.close(cache_fd)
            except OSError:
                pass
        if directory_fd >= 0:
            try:
                try:
                    info = os.stat(
                        self.cache_name,
                        dir_fd=directory_fd,
                        follow_symlinks=False,
                    )
                except FileNotFoundError:
                    info = None
                if (
                    info is not None
                    and stat.S_ISREG(info.st_mode)
                    and info.st_uid == os.geteuid()
                ):
                    os.unlink(self.cache_name, dir_fd=directory_fd)
            finally:
                os.close(directory_fd)


def ensure_playback_disk_cache(record: dict) -> PlaybackDiskCacheSession | None:
    """Return the single physical-drive cache session, creating it if needed."""
    global PLAYBACK_DISK_CACHE_SESSION
    if not PLAYBACK_DISK_CACHE_ENABLED:
        return None
    try:
        with PLAYBACK_DISK_CACHE_MANAGER_LOCK:
            current = PLAYBACK_DISK_CACHE_SESSION
            if current is not None and current.matches(record) and current.is_alive():
                current.touch()
                return current
            if current is not None:
                current.request_stop("replaced")
                current.join(timeout=30)
                if current.is_alive():
                    raise RuntimeError("上一部影片的临时缓存仍在回收，请稍后重试")
                PLAYBACK_DISK_CACHE_SESSION = None
            session = PlaybackDiskCacheSession(record)
            try:
                session.start()
            except BaseException:
                session.request_stop("startup-failed")
                session.join(timeout=5)
                raise
            PLAYBACK_DISK_CACHE_SESSION = session
            return session
    except (OSError, RuntimeError, ValueError) as exc:
        if PLAYBACK_DISK_CACHE_REQUIRED:
            raise RuntimeError(f"无法建立影片临时缓存：{exc}") from exc
        print(f"Playback disk cache unavailable; using direct mode: {exc}", flush=True)
        return None


def playback_disk_cache_for_record(record: dict) -> PlaybackDiskCacheSession | None:
    with PLAYBACK_DISK_CACHE_MANAGER_LOCK:
        current = PLAYBACK_DISK_CACHE_SESSION
        if current is None or not current.matches(record) or not current.is_alive():
            return None
        current.touch()
        return current


def playback_disk_cache_snapshot() -> dict:
    if not PLAYBACK_DISK_CACHE_ENABLED:
        return {"enabled": False, "active": False, "status": "disabled"}
    with PLAYBACK_DISK_CACHE_MANAGER_LOCK:
        current = PLAYBACK_DISK_CACHE_SESSION
        if current is None:
            return {"enabled": True, "active": False, "status": "idle"}
        return current.snapshot()


def stop_playback_disk_cache(reason: str = "service-stop", timeout: float = 30.0) -> None:
    global PLAYBACK_DISK_CACHE_SESSION
    with PLAYBACK_DISK_CACHE_MANAGER_LOCK:
        current = PLAYBACK_DISK_CACHE_SESSION
        if current is None:
            return
        current.request_stop(reason)
        current.join(timeout=timeout)
        if not current.is_alive():
            PLAYBACK_DISK_CACHE_SESSION = None


def release_playback_disk_cache_lease(
    release_record: dict,
    *,
    reason: str = "client-release",
    timeout: float = 5.0,
) -> dict:
    """Release one browser/player lease without stopping a newer playback."""
    global PLAYBACK_DISK_CACHE_SESSION
    cache_name = str(release_record.get("cache_name") or "")
    lease_id = str(release_record.get("lease_id") or "")
    if not cache_name or not lease_id:
        return {
            "lease_released": True,
            "cache_release_requested": False,
            "cache_released": True,
            "remaining_leases": 0,
        }
    with PLAYBACK_DISK_CACHE_MANAGER_LOCK:
        current = PLAYBACK_DISK_CACHE_SESSION
        if current is None or current.cache_name != cache_name or not current.is_alive():
            return {
                "lease_released": True,
                "cache_release_requested": False,
                "cache_released": True,
                "remaining_leases": 0,
            }
        owned, remaining, stop_requested = current.release_lease(lease_id, reason)
    if stop_requested:
        current.join(timeout=max(0.0, timeout))
    cache_released = not current.is_alive()
    if cache_released:
        with PLAYBACK_DISK_CACHE_MANAGER_LOCK:
            if PLAYBACK_DISK_CACHE_SESSION is current:
                PLAYBACK_DISK_CACHE_SESSION = None
    return {
        "lease_released": owned,
        "cache_release_requested": stop_requested,
        "cache_released": cache_released,
        "remaining_leases": remaining,
    }


def _prepare_playback_file(
    stream,
    *,
    relative: str,
    identity: tuple[int, int, int, int, int, int],
    size: int,
    suffix: str,
    player: str,
    etag: str,
    cancelled=None,
) -> dict:
    _raise_if_playback_cancelled(cancelled)
    prepared_bytes = 0
    reused_memory_bytes = 0
    prepared_ranges = 0
    ready_offset = 0
    ready_bytes_count = 0
    prefetch_offset = 0
    ready_io_mode = "buffered"
    disc_summary = {
        "bdmv": False,
        "metadata_files": 0,
        "metadata_bytes": 0,
        "main_stream": "",
        "main_stream_size": 0,
        "main_head_bytes": 0,
        "main_tail_bytes": 0,
        "main_head_iso_offset": None,
        "main_tail_iso_offset": None,
    }
    strategy = "file-head"
    if player == "infuse" and suffix in {".iso", ".img"}:
        strategy = "iso-direct-memory"
        head_bytes = min(size, PLAYBACK_INFUSE_ISO_HEAD_BYTES)
        head = playback_memory_cache_get(etag, 0, head_bytes - 1)
        if head is None:
            head = _read_playback_bytes(stream, 0, head_bytes, cancelled)
            playback_memory_cache_put(etag, 0, head)
            prepared_bytes += len(head)
        else:
            reused_memory_bytes += len(head)
        prepared_ranges += 1

        tail_start = max(head_bytes, size - PLAYBACK_INFUSE_ISO_TAIL_BYTES)
        if tail_start < size:
            tail = playback_memory_cache_get(etag, tail_start, size - 1)
            if tail is None:
                tail = _read_playback_bytes(
                    stream, tail_start, size - tail_start, cancelled
                )
                playback_memory_cache_put(etag, tail_start, tail)
                prepared_bytes += len(tail)
            else:
                reused_memory_bytes += len(tail)
            prepared_ranges += 1

        disc_summary = playback_disc_prepared_get(etag) or {}
        disc_reused = bool(disc_summary)
        if not disc_summary:
            disc_summary = _prepare_infuse_disc_structure(stream, cancelled)
            playback_disc_prepared_put(etag, disc_summary)
        disc_metadata_bytes = int(disc_summary.get("metadata_bytes", 0) or 0)
        if disc_reused:
            reused_memory_bytes += disc_metadata_bytes
        else:
            prepared_bytes += disc_metadata_bytes
        for offset_key, length_key in (
            ("main_head_iso_offset", "main_head_bytes"),
            ("main_tail_iso_offset", "main_tail_bytes"),
        ):
            _raise_if_playback_cancelled(cancelled)
            raw_offset = disc_summary.get(offset_key)
            window_bytes = int(disc_summary.get(length_key, 0) or 0)
            if not isinstance(raw_offset, int) or raw_offset < 0 or window_bytes <= 0:
                continue
            window_end = raw_offset + window_bytes - 1
            window = playback_memory_cache_get(etag, raw_offset, window_end)
            if window is None:
                window = _read_playback_bytes(
                    stream, raw_offset, window_bytes, cancelled
                )
                if len(window) != window_bytes:
                    raise OSError("光盘主影片关键区间预读未完成")
                playback_memory_cache_put(etag, raw_offset, window)
                prepared_bytes += len(window)
            else:
                reused_memory_bytes += len(window)
            prepared_ranges += 1
        if disc_summary.get("bdmv"):
            strategy = "iso-udf-direct-memory"

        # All known startup probes are now available from bounded RAM.  For a
        # BDMV image, leave the physical tape exactly after the cached main-stream
        # prefix, not after the generic ISO header.  Infuse can then consume RAM
        # and continue as one sequential tape read without a second long seek.
        ready_offset = head_bytes
        main_head_offset = disc_summary.get("main_head_iso_offset")
        main_head_window = int(disc_summary.get("main_head_bytes", 0) or 0)
        if (
            disc_summary.get("bdmv")
            and isinstance(main_head_offset, int)
            and main_head_offset >= 0
            and main_head_window > 0
            and main_head_offset + main_head_window < size
        ):
            ready_offset = main_head_offset + main_head_window
        if ready_offset < size:
            _raise_if_playback_cancelled(cancelled)
            ready_bytes = min(PLAYBACK_INFUSE_ISO_READY_BYTES, size - ready_offset)
            ready = _read_playback_direct_bytes(
                relative, ready_offset, ready_bytes, identity, cancelled
            )
            playback_memory_cache_put(etag, ready_offset, ready)
            prepared_bytes += len(ready)
            prepared_ranges += 1
            ready_io_mode = "o_direct"
            ready_bytes_count = len(ready)
        prefetch_offset = min(size, ready_offset + ready_bytes_count)
    else:
        head_bytes = min(size, PLAYBACK_PREPARE_BYTES)
        head = _read_playback_bytes(stream, 0, head_bytes, cancelled)
        if PLAYBACK_DISK_CACHE_ENABLED:
            playback_memory_cache_put(etag, 0, head)
        prepared_bytes = len(head)
        prepared_ranges = 1
        ready_bytes_count = len(head)
        prefetch_offset = len(head)
    _raise_if_playback_cancelled(cancelled)
    return {
        "strategy": strategy,
        "prepared_bytes": prepared_bytes,
        "reused_memory_bytes": reused_memory_bytes,
        "prepared_ranges": prepared_ranges,
        "ready_offset": ready_offset,
        "ready_bytes": ready_bytes_count,
        "prefetch_offset": prefetch_offset,
        "ready_io_mode": ready_io_mode,
        "disc_structure_ready": bool(disc_summary.get("bdmv")),
        "disc_metadata_files": int(disc_summary.get("metadata_files", 0) or 0),
        "disc_main_stream": str(disc_summary.get("main_stream", "")),
        "disc_main_stream_size": int(disc_summary.get("main_stream_size", 0) or 0),
        "disc_main_head_iso_offset": disc_summary.get("main_head_iso_offset"),
        "disc_main_tail_iso_offset": disc_summary.get("main_tail_iso_offset"),
        "memory_only": True,
    }


def begin_playback_preparation(relative: str, client_ip: str, player: str) -> dict:
    request_id = secrets.token_urlsafe(24)
    clock = time.monotonic()
    record = {
        "request_id": request_id,
        "client_ip": str(client_ip),
        "path": str(relative),
        "filename": Path(relative).name,
        "size": 0,
        "media_serial": "",
        "player": str(player),
        "phase": "waiting",
        "started_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "updated_at": clock,
        "expires": clock + PLAYBACK_TOKEN_TTL_SECONDS,
        "cancel_event": threading.Event(),
    }
    with PLAYBACK_PENDING_LOCK:
        for old_id, old_record in list(PLAYBACK_PENDING.items()):
            if old_record.get("expires", 0) <= clock:
                PLAYBACK_PENDING.pop(old_id, None)
        if any(
            item.get("client_ip") == str(client_ip)
            for item in PLAYBACK_PENDING.values()
        ):
            raise RuntimeError("当前浏览器已有影片正在准备，请稍候或返回播放页取消")
        PLAYBACK_PENDING[request_id] = record
    return record


def update_playback_preparation(record: dict, **fields) -> None:
    request_id = str(record.get("request_id") or "")
    with PLAYBACK_PENDING_LOCK:
        current = PLAYBACK_PENDING.get(request_id)
        if current is not record:
            return
        current.update(fields)
        current["updated_at"] = time.monotonic()


def finish_playback_preparation(record: dict) -> None:
    request_id = str(record.get("request_id") or "")
    with PLAYBACK_PENDING_LOCK:
        if PLAYBACK_PENDING.get(request_id) is record:
            PLAYBACK_PENDING.pop(request_id, None)


def playback_pending_for_client(client_ip: str) -> dict | None:
    client = str(client_ip)
    clock = time.monotonic()
    with PLAYBACK_PENDING_LOCK:
        for old_id, old_record in list(PLAYBACK_PENDING.items()):
            if old_record.get("expires", 0) <= clock:
                PLAYBACK_PENDING.pop(old_id, None)
        records = list(PLAYBACK_PENDING.values())
        own = [item for item in records if item.get("client_ip") == client]
        if own:
            record = max(own, key=lambda item: float(item.get("updated_at", 0)))
            cancel_event = record.get("cancel_event")
            return {
                "active": True,
                "resumable": False,
                "preparing": True,
                "cancellable": True,
                "cancel_requested": bool(
                    isinstance(cancel_event, threading.Event) and cancel_event.is_set()
                ),
                "phase": str(record.get("phase") or "preparing"),
                "media_serial": str(record.get("media_serial") or ""),
                "path": str(record.get("path") or ""),
                "filename": str(record.get("filename") or ""),
                "size": int(record.get("size") or 0),
                "player": str(record.get("player") or "web"),
                "started_at": str(record.get("started_at") or ""),
                "message": "影片正在准备播放链接，返回本页后仍可查看或取消",
            }
        if records:
            return {
                "active": True,
                "resumable": False,
                "preparing": True,
                "cancellable": False,
                "phase": "other-client",
                "message": "另一台局域网客户端正在准备影片",
            }
    return None


def cancel_playback_preparation(client_ip: str) -> dict:
    client = str(client_ip)
    with PLAYBACK_PENDING_LOCK:
        own = [
            item for item in PLAYBACK_PENDING.values()
            if item.get("client_ip") == client
        ]
        if not own:
            return {"active": False, "cancel_requested": False}
        record = max(own, key=lambda item: float(item.get("updated_at", 0)))
        cancel_event = record.get("cancel_event")
        if not isinstance(cancel_event, threading.Event):
            return {"active": False, "cancel_requested": False}
        cancel_event.set()
        record["phase"] = "cancelling"
        record["updated_at"] = time.monotonic()
        return {"active": True, "cancel_requested": True}


def playback_cooldown_snapshot() -> dict | None:
    with PLAYBACK_ACTIVITY_LOCK:
        active_requests = PLAYBACK_ACTIVE_REQUESTS
        last_activity = PLAYBACK_LAST_ACTIVITY_MONOTONIC
    remaining = max(
        0.0,
        PLAYBACK_ACTIVITY_GRACE_SECONDS - (time.monotonic() - last_activity),
    ) if last_activity > 0 else 0.0
    if not active_requests and remaining <= 0:
        return None
    return {
        "active": True,
        "resumable": False,
        "preparing": False,
        "cancellable": False,
        "cooling_down": True,
        "active_requests": int(active_requests),
        "retry_after_seconds": max(1, int(math.ceil(remaining))),
        "message": "播放读取正在结束，目录将在释放后自动恢复",
    }


def create_playback_token(raw_path: str, client_ip: str, player: str = "web") -> dict:
    relative, _target = safe_tape_relative_path(raw_path)
    suffix = Path(relative).suffix.casefold()
    if not relative or suffix not in PLAYBACK_MEDIA_EXTENSIONS:
        raise ValueError("请选择支持的媒体文件")
    normalized_player = str(player or "web").strip().casefold()
    if normalized_player not in {"web", "infuse"}:
        raise ValueError("未知的播放方式")
    pending = begin_playback_preparation(
        relative,
        str(client_ip),
        normalized_player,
    )
    try:
        return _create_playback_token(
            relative,
            str(client_ip),
            normalized_player,
            pending,
        )
    finally:
        finish_playback_preparation(pending)


def _create_playback_token(
    raw_path: str,
    client_ip: str,
    player: str,
    pending: dict,
) -> dict:
    relative, _target = safe_tape_relative_path(raw_path)
    suffix = Path(relative).suffix.casefold()
    if not relative or suffix not in PLAYBACK_MEDIA_EXTENSIONS:
        raise ValueError("请选择支持的媒体文件")
    player = str(player or "web").strip().casefold()
    if player not in {"web", "infuse"}:
        raise ValueError("未知的播放方式")
    cancel_event = pending.get("cancel_event")
    cancelled = (
        cancel_event.is_set
        if isinstance(cancel_event, threading.Event)
        else lambda: False
    )
    update_playback_preparation(pending, phase="waiting-for-drive")
    with playback_request_activity(), playback_stream_turn(cancelled=cancelled):
        with TAPE_CONTROL_LOCK, tape_playback_lock(), TAPE_BROWSE_LOCK:
            _raise_if_playback_cancelled(cancelled)
            _ensure_no_conflicting_tape_job()
            media = mounted_media_identity()
            with open_regular_file_no_follow(TAPE_MOUNT_DIR, relative) as opened:
                stream, info = opened
                if info.st_size <= 0:
                    raise ValueError("空文件不能播放")
                identity = _playback_file_identity(info)
                media_serial = str(media["media_serial"])
                update_playback_preparation(
                    pending,
                    phase="preparing",
                    media_serial=media_serial,
                    size=int(info.st_size),
                )
                etag = '"' + hashlib.sha256(
                    (
                        media_serial + "\0" + relative + "\0"
                        + "\0".join(str(value) for value in identity)
                    ).encode("utf-8")
                ).hexdigest() + '"'
                preparation = _prepare_playback_file(
                    stream,
                    relative=relative,
                    identity=identity,
                    size=int(info.st_size),
                    suffix=suffix,
                    player=player,
                    etag=etag,
                    cancelled=cancelled,
                )
                prepared_at = datetime.now().astimezone().isoformat(timespec="seconds")
    _raise_if_playback_cancelled(cancelled)
    update_playback_preparation(pending, phase="starting-cache")
    token = secrets.token_urlsafe(32)
    release_token = secrets.token_urlsafe(32)
    lease_id = secrets.token_urlsafe(24)
    clock = time.monotonic()
    record = {
        "client_ip": str(client_ip),
        "media_serial": media_serial,
        "path": relative,
        "filename": Path(relative).name,
        "identity": identity,
        "size": int(info.st_size),
        "content_type": PLAYBACK_CONTENT_TYPES.get(
            suffix,
            mimetypes.guess_type(relative)[0] or "application/octet-stream",
        ),
        "player": player,
        "preparation": preparation["strategy"],
        "prepared_bytes": preparation["prepared_bytes"],
        "reused_memory_bytes": preparation["reused_memory_bytes"],
        "prepared_ranges": preparation["prepared_ranges"],
        "ready_offset": preparation["ready_offset"],
        "ready_bytes": preparation["ready_bytes"],
        "prefetch_offset": preparation["prefetch_offset"],
        "ready_io_mode": preparation["ready_io_mode"],
        "disc_structure_ready": preparation["disc_structure_ready"],
        "disc_metadata_files": preparation["disc_metadata_files"],
        "disc_main_stream": preparation["disc_main_stream"],
        "disc_main_stream_size": preparation["disc_main_stream_size"],
        "disc_main_head_iso_offset": preparation["disc_main_head_iso_offset"],
        "disc_main_tail_iso_offset": preparation["disc_main_tail_iso_offset"],
        "memory_only": preparation["memory_only"],
        "prepared_at": prepared_at,
        "etag": etag,
        "expires": clock + PLAYBACK_TOKEN_TTL_SECONDS,
    }
    disk_cache = ensure_playback_disk_cache(record)
    cache_name = ""
    if disk_cache is not None:
        disk_cache.add_lease(lease_id)
        cache_name = disk_cache.cache_name
    try:
        _raise_if_playback_cancelled(cancelled)
    except BaseException:
        if disk_cache is not None:
            release_playback_disk_cache_lease({
                "cache_name": cache_name,
                "lease_id": lease_id,
            }, reason="preparation-cancelled")
        raise
    record["cache_name"] = cache_name
    record["lease_id"] = lease_id
    record["issued_at"] = clock
    record["memory_only"] = disk_cache is None
    record["disk_cache"] = (
        disk_cache.snapshot()
        if disk_cache is not None
        else {"enabled": False, "active": False, "status": "disabled"}
    )
    with PLAYBACK_TOKEN_LOCK:
        for old_token, old_record in list(PLAYBACK_TOKENS.items()):
            if old_record["expires"] <= clock:
                PLAYBACK_TOKENS.pop(old_token, None)
        for old_token, old_record in list(PLAYBACK_RELEASE_TOKENS.items()):
            if old_record["expires"] <= clock:
                PLAYBACK_RELEASE_TOKENS.pop(old_token, None)
        while len(PLAYBACK_TOKENS) >= 64:
            PLAYBACK_TOKENS.pop(next(iter(PLAYBACK_TOKENS)))
        while len(PLAYBACK_RELEASE_TOKENS) >= 64:
            PLAYBACK_RELEASE_TOKENS.pop(next(iter(PLAYBACK_RELEASE_TOKENS)))
        PLAYBACK_TOKENS[token] = record
        PLAYBACK_RELEASE_TOKENS[release_token] = {
            "playback_token": token,
            "client_ip": str(client_ip),
            "cache_name": cache_name,
            "lease_id": lease_id,
            "expires": clock + PLAYBACK_TOKEN_TTL_SECONDS,
        }
    update_playback_preparation(pending, phase="ready")
    return {
        "token": token,
        "release_token": release_token,
        "media_serial": media_serial,
        "path": relative,
        "filename": record["filename"],
        "size": record["size"],
        "content_type": record["content_type"],
        "prepared": True,
        "player": record["player"],
        "preparation": record["preparation"],
        "prepared_bytes": record["prepared_bytes"],
        "reused_memory_bytes": record["reused_memory_bytes"],
        "prepared_ranges": record["prepared_ranges"],
        "ready_offset": record["ready_offset"],
        "ready_bytes": record["ready_bytes"],
        "prefetch_offset": record["prefetch_offset"],
        "ready_io_mode": record["ready_io_mode"],
        "disc_structure_ready": record["disc_structure_ready"],
        "disc_metadata_files": record["disc_metadata_files"],
        "disc_main_stream": record["disc_main_stream"],
        "disc_main_stream_size": record["disc_main_stream_size"],
        "disc_main_head_iso_offset": record["disc_main_head_iso_offset"],
        "disc_main_tail_iso_offset": record["disc_main_tail_iso_offset"],
        "memory_only": record["memory_only"],
        "disk_cache": record["disk_cache"],
        "prepared_at": record["prepared_at"],
        "expires_in_seconds": PLAYBACK_TOKEN_TTL_SECONDS,
    }


def playback_session_for_client(
    client_ip: str,
    *,
    token_hint: str = "",
    release_token_hint: str = "",
) -> dict:
    """Recover an active playback lease for the same LAN client.

    The endpoint using this function performs the same-origin/LAN admission
    check.  Looking up a session never touches LTFS or the tape: it only reads
    the in-memory token tables and the current disk-cache state.
    """
    client = str(client_ip)
    clock = time.monotonic()
    token_hint = str(token_hint or "")
    release_token_hint = str(release_token_hint or "")
    token_pattern = re.compile(r"[A-Za-z0-9_-]{32,128}")
    if token_hint and token_pattern.fullmatch(token_hint) is None:
        raise ValueError("播放会话凭证无效")
    if release_token_hint and token_pattern.fullmatch(release_token_hint) is None:
        raise ValueError("播放会话释放凭证无效")
    if bool(token_hint) != bool(release_token_hint):
        raise ValueError("播放会话凭证必须成对提供")

    pending = playback_pending_for_client(client)
    with PLAYBACK_DISK_CACHE_MANAGER_LOCK:
        current = PLAYBACK_DISK_CACHE_SESSION
        if current is None or not current.is_alive():
            if pending is not None:
                return pending
            cooldown = playback_cooldown_snapshot()
            return cooldown or {"active": False, "resumable": False}
        cache_name = current.cache_name
        disk_cache = current.snapshot()

        with PLAYBACK_TOKEN_LOCK:
            for old_token, old_record in list(PLAYBACK_TOKENS.items()):
                if old_record.get("expires", 0) <= clock:
                    PLAYBACK_TOKENS.pop(old_token, None)
            for old_token, old_record in list(PLAYBACK_RELEASE_TOKENS.items()):
                if old_record.get("expires", 0) <= clock:
                    PLAYBACK_RELEASE_TOKENS.pop(old_token, None)

            if token_hint:
                token_items = [(token_hint, PLAYBACK_TOKENS.get(token_hint))]
                release_items = [(
                    release_token_hint,
                    PLAYBACK_RELEASE_TOKENS.get(release_token_hint),
                )]
            else:
                token_items = list(reversed(PLAYBACK_TOKENS.items()))
                release_items = list(reversed(PLAYBACK_RELEASE_TOKENS.items()))

            for playback_token, record in token_items:
                if not record or record.get("client_ip") != client:
                    continue
                if record.get("expires", 0) <= clock or not current.matches(record):
                    continue
                record_cache_name = str(record.get("cache_name") or "")
                if record_cache_name and record_cache_name != cache_name:
                    continue
                record_lease_id = str(record.get("lease_id") or "")
                for release_token, release_record in release_items:
                    if not release_record or release_record.get("client_ip") != client:
                        continue
                    if release_record.get("expires", 0) <= clock:
                        continue
                    if str(release_record.get("cache_name") or "") != cache_name:
                        continue
                    lease_id = str(release_record.get("lease_id") or "")
                    if record_lease_id and lease_id != record_lease_id:
                        continue
                    if not current.has_lease(lease_id):
                        continue
                    expires_in = max(
                        0,
                        int(min(record["expires"], release_record["expires"]) - clock),
                    )
                    return {
                        "active": True,
                        "resumable": True,
                        "token": playback_token,
                        "release_token": release_token,
                        "media_serial": str(record.get("media_serial") or ""),
                        "path": str(record.get("path") or ""),
                        "filename": str(record.get("filename") or ""),
                        "size": int(record.get("size") or 0),
                        "content_type": str(record.get("content_type") or ""),
                        "player": str(record.get("player") or "web"),
                        "preparation": str(record.get("preparation") or ""),
                        "infuse_error": record.get("infuse_error"),
                        "disk_cache": disk_cache,
                        "expires_in_seconds": expires_in,
                    }

        if pending is not None:
            return pending
        return {
            "active": True,
            "resumable": False,
            "disk_cache": disk_cache,
            "message": "检测到播放缓存，但当前浏览器无法恢复该会话",
        }


def resolve_playback_token(raw_token: str, client_ip: str) -> dict:
    token = str(raw_token or "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token):
        raise ValueError("播放令牌无效")
    clock = time.monotonic()
    with PLAYBACK_TOKEN_LOCK:
        record = PLAYBACK_TOKENS.get(token)
        if (
            not record
            or record["expires"] <= clock
            or record["client_ip"] != str(client_ip)
        ):
            if record and record["expires"] <= clock:
                PLAYBACK_TOKENS.pop(token, None)
            raise ValueError("播放令牌无效、已过期或客户端已变化")
        return dict(record)


def consume_playback_release_token(raw_token: str, client_ip: str) -> dict:
    token = str(raw_token or "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token):
        raise ValueError("播放缓存释放凭证无效")
    clock = time.monotonic()
    with PLAYBACK_TOKEN_LOCK:
        record = PLAYBACK_RELEASE_TOKENS.get(token)
        if (
            not record
            or record.get("expires", 0) <= clock
            or record.get("client_ip") != str(client_ip)
        ):
            if record and record.get("expires", 0) <= clock:
                PLAYBACK_RELEASE_TOKENS.pop(token, None)
            raise ValueError("播放缓存释放凭证无效、已过期或客户端已变化")

        release_client = str(record.get("client_ip") or "")
        release_cache = str(record.get("cache_name") or "")
        release_lease = str(record.get("lease_id") or "")
        if not release_lease:
            raise ValueError("播放缓存释放凭证关联的租约无效")

        # New records carry the exact playback token.  For release records
        # issued before this field existed, recover the single matching token
        # by the already-unique client/cache/lease tuple.
        playback_token = str(record.get("playback_token") or "")
        if playback_token:
            candidates = [(playback_token, PLAYBACK_TOKENS.get(playback_token))]
        else:
            candidates = [
                (candidate_token, candidate)
                for candidate_token, candidate in PLAYBACK_TOKENS.items()
                if (
                    candidate.get("client_ip") == release_client
                    and str(candidate.get("cache_name") or "") == release_cache
                    and str(candidate.get("lease_id") or "") == release_lease
                )
            ]
            if len(candidates) != 1:
                raise ValueError("播放缓存释放凭证无法唯一关联播放会话")

        playback_token, playback_record = candidates[0]
        if (
            not playback_record
            or playback_record.get("expires", 0) <= clock
            or playback_record.get("client_ip") != release_client
            or str(playback_record.get("cache_name") or "") != release_cache
            or str(playback_record.get("lease_id") or "") != release_lease
        ):
            if playback_record and playback_record.get("expires", 0) <= clock:
                PLAYBACK_TOKENS.pop(playback_token, None)
                PLAYBACK_RELEASE_TOKENS.pop(token, None)
            raise ValueError("播放缓存释放凭证与播放会话不匹配")

        # Revoke both authorities while holding the same lock, so a source URL
        # cannot remain usable after its cache lease has been released.
        PLAYBACK_TOKENS.pop(playback_token, None)
        PLAYBACK_RELEASE_TOKENS.pop(token, None)
        return dict(record)


def resolve_infuse_lease(raw_token: str, client_ip: str) -> dict:
    """Validate without consuming the release authority (retry must retain it)."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", str(raw_token or "")):
        raise ValueError("Infuse 会话凭证无效")
    with PLAYBACK_TOKEN_LOCK:
        lease = PLAYBACK_RELEASE_TOKENS.get(raw_token)
        record = PLAYBACK_TOKENS.get((lease or {}).get("playback_token", ""))
        now = time.monotonic()
        if (
            not lease or not record
            or min(lease.get("expires", 0), record.get("expires", 0)) <= now
            or lease.get("client_ip") != str(client_ip)
            or record.get("client_ip") != str(client_ip)
            or not lease.get("lease_id")
            or lease.get("lease_id") != record.get("lease_id")
            or lease.get("cache_name") != record.get("cache_name")
        ):
            raise ValueError("Infuse 会话无效、已过期或客户端已变化")
        return dict(record)


def infuse_startup_windows(record: dict) -> list[tuple[int, int]]:
    """Half-open, merged startup ranges, not a whole-file percentage gate."""
    size = int(record["size"])
    window = 256 * 1024 * 1024
    ranges = [(0, min(size, window))]
    main = record.get("disc_main_head_iso_offset")
    if record.get("disc_structure_ready") and type(main) is int and 0 <= main < size:
        ranges.append((main, min(size, main + window)))
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        elif end > start:
            merged.append((start, end))
    return merged


def infuse_startup_status(raw_token: str, client_ip: str) -> dict:
    record = resolve_infuse_lease(raw_token, client_ip)
    cache = playback_disk_cache_for_record(record)
    if cache is None:
        raise RuntimeError("Infuse 启动缓存已结束，请重新建立播放会话")
    windows = infuse_startup_windows(record)
    with cache._condition:
        if cache._error or cache._stop_requested or cache._stopped:
            raise RuntimeError(cache._error or "Infuse 启动缓存已结束")
        if not cache.has_lease(record["lease_id"]):
            raise ValueError("Infuse 缓存租约已失效")
        total = sum(end - start for start, end in windows)
        cached = sum(max(0, min(end, b) - max(start, a))
                     for start, end in windows for a, b in cache._ranges)
        for start, end in windows:
            gap = cache._contiguous_end_locked(start)
            if gap < end:
                # The worker remains the sole tape reader. Request the first
                # missing byte, not the already-cached head of the file.
                cache._request_offset_locked(gap)
                break
        cache._last_activity = time.monotonic()
        cache._condition.notify_all()
    return {"ready": total > 0 and cached >= total,
            "cached_bytes": cached, "total_bytes": total,
            "disk_cache": cache.snapshot()}


def infuse_error_text(value, limit: int = 300) -> str:
    if not isinstance(value, str):
        raise ValueError("Infuse 错误字段必须是文本")
    # Never persist callback URLs, capabilities, or multiline log injection.
    value = re.sub(r"(?:https?|infuse)://[^\s]+", "[URL omitted]", value, flags=re.I)
    value = re.sub(r"[A-Za-z0-9_-]{32,}", "[redacted]", value)
    return " ".join(value.split())[:limit]


def record_infuse_error(data: dict, client_ip: str) -> dict:
    allowed = {"release_token", "error_code", "error_message", "error_domain"}
    if "release_token" not in data or not set(data).issubset(allowed):
        raise ValueError("Infuse 错误报告字段无效")
    release_token = str(data.get("release_token") or "")
    record = resolve_infuse_lease(release_token, client_ip)
    cache = playback_disk_cache_for_record(record)
    preserved = cache is not None and cache.has_lease(record["lease_id"])
    detail = {key: infuse_error_text(data.get(key, ""))
              for key in ("error_code", "error_message", "error_domain")}
    detail["reported_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    with PLAYBACK_TOKEN_LOCK:
        lease = PLAYBACK_RELEASE_TOKENS.get(release_token)
        current = PLAYBACK_TOKENS.get((lease or {}).get("playback_token", ""))
        if not current or current.get("lease_id") != record["lease_id"]:
            raise ValueError("Infuse 会话已结束")
        current["infuse_error"] = detail
    print("Infuse playback error: " + json.dumps({
        "filename": record["filename"], "cache_preserved": preserved, **detail,
    }, ensure_ascii=False), flush=True)
    return {"cache_preserved": preserved, "error": detail}


def discard_internal_playback(
    playback_token: str,
    release_token: str,
    *,
    client_ip: str = "127.0.0.1",
) -> None:
    """Revoke a server-owned source URL and release its disk-cache lease."""
    release_record = None
    with PLAYBACK_TOKEN_LOCK:
        record = PLAYBACK_TOKENS.get(str(playback_token))
        if record and record.get("client_ip") == str(client_ip):
            PLAYBACK_TOKENS.pop(str(playback_token), None)
        candidate = PLAYBACK_RELEASE_TOKENS.get(str(release_token))
        if candidate and candidate.get("client_ip") == str(client_ip):
            release_record = PLAYBACK_RELEASE_TOKENS.pop(
                str(release_token),
                None,
            )
    if release_record is not None:
        release_playback_disk_cache_lease(
            release_record,
            reason="web-transcode-finished",
            timeout=10.0,
        )


def build_web_transcode_command(
    input_source: str,
    output_directory: Path,
    scope: str,
    *,
    audio_track: int = 0,
    audio_codec: str = "",
    subtitle_track: int = -1,
    subtitle_codec: str = "",
    start_position_seconds: float = 0.0,
    delivery_mode: str = "gpu-transcode",
    video_codec: str = "",
) -> list[str]:
    """Build a private HLS command; public output stays below 8 Mbps."""
    normalized_scope = str(scope or "").strip().casefold()
    if normalized_scope not in {"lan", "public-transcode"}:
        raise ValueError("网页转码访问范围无效")
    normalized_delivery_mode = str(delivery_mode or "").strip().casefold()
    if normalized_delivery_mode not in {"gpu-transcode", "lan-remux"}:
        raise ValueError("网页媒体传送模式无效")
    normalized_video_codec = str(video_codec or "").strip().casefold()
    normalized_audio_codec = str(audio_codec or "").strip().casefold()
    normalized_subtitle_codec = str(subtitle_codec or "").strip().casefold()
    bitmap_subtitle_codecs = {
        "hdmv_pgs_subtitle",
        "dvd_subtitle",
        "dvb_subtitle",
        "xsub",
    }
    if normalized_delivery_mode == "lan-remux":
        if normalized_scope != "lan":
            raise ValueError("无转码封装只允许在局域网使用")
        if normalized_video_codec not in WEB_TRANSCODE_LAN_REMUX_VIDEO_CODECS:
            raise ValueError("当前视频编码不支持局域网无转码封装")
        if (
            subtitle_track >= 0
            and normalized_subtitle_codec in bitmap_subtitle_codecs
        ):
            raise ValueError("位图字幕需要视频转码后才能叠加")
    if normalized_scope == "public-transcode":
        video_bitrate = WEB_TRANSCODE_PUBLIC_VIDEO_BITRATE
        audio_bitrate = WEB_TRANSCODE_PUBLIC_AUDIO_BITRATE
        if WEB_TRANSCODE_PUBLIC_ESTIMATED_TOTAL_BITRATE >= WEB_TRANSCODE_PUBLIC_TOTAL_LIMIT:
            raise RuntimeError("公网转码配置超过 8 Mbps 安全上限")
    else:
        video_bitrate = WEB_TRANSCODE_LAN_VIDEO_BITRATE
        audio_bitrate = WEB_TRANSCODE_LAN_AUDIO_BITRATE
    output = Path(output_directory)
    segment_template = output / (
        "segment-%08d.m4s"
        if normalized_delivery_mode == "lan-remux"
        else "segment-%08d.ts"
    )
    playlist = output / "index.m3u8"
    scale_filter = (
        "scale_cuda="
        "w='min(1920,iw)':h='min(1080,ih)':"
        "force_original_aspect_ratio=decrease:"
        "force_divisible_by=2:format=nv12"
    )
    command = [
        os.fspath(WEB_TRANSCODE_FFMPEG),
        "-hide_banner",
        "-nostdin",
        "-loglevel",
        "warning",
    ]
    if normalized_delivery_mode == "gpu-transcode":
        command.extend([
            "-hwaccel",
            "cuda",
            "-hwaccel_output_format",
            "cuda",
        ])
    start_position = max(0.0, float(start_position_seconds or 0.0))
    if start_position > 0:
        command.extend(["-ss", f"{start_position:.3f}"])
    command.extend(["-i", str(input_source)])
    if normalized_delivery_mode == "lan-remux":
        command.extend(["-map", "0:v:0"])
    elif subtitle_track >= 0 and normalized_subtitle_codec in bitmap_subtitle_codecs:
        command.extend([
            "-filter_complex",
            (
                f"[0:v:0]scale_cuda=format=yuv420p[main];"
                f"[0:s:{int(subtitle_track)}]format=yuva420p,"
                "hwupload_cuda[sub];"
                "[main][sub]overlay_cuda=eof_action=pass:repeatlast=1,"
                f"{scale_filter}[v]"
            ),
            "-map",
            "[v]",
        ])
    else:
        command.extend([
            "-map",
            "0:v:0",
            "-vf",
            scale_filter,
        ])
    if audio_track >= 0:
        command.extend(["-map", f"0:a:{int(audio_track)}?"])
    command.extend(["-sn", "-dn"])
    if normalized_delivery_mode == "lan-remux":
        command.extend(["-c:v", "copy"])
        if normalized_video_codec == "hevc":
            # Apple HLS requires HEVC in fMP4 with an hvc1 sample entry.
            command.extend(["-tag:v", "hvc1"])
        if audio_track >= 0:
            if normalized_audio_codec == "aac":
                command.extend(["-c:a", "copy"])
            else:
                command.extend([
                    "-c:a",
                    "aac",
                    "-b:a",
                    str(WEB_TRANSCODE_LAN_REMUX_AUDIO_BITRATE),
                    "-ac",
                    "2",
                ])
        command.extend(["-avoid_negative_ts", "make_zero"])
    else:
        command.extend([
            "-noautoscale",
            "-c:v",
            "h264_nvenc",
            "-preset",
            "p4",
            "-tune",
            "hq",
            "-profile:v",
            "high",
            "-rc",
            "cbr",
            "-b:v",
            str(video_bitrate),
            "-maxrate",
            str(video_bitrate),
            "-bufsize",
            str(video_bitrate * 2),
            "-spatial-aq",
            "1",
            "-temporal-aq",
            "1",
            "-forced-idr",
            "1",
            "-force_key_frames",
            f"expr:gte(t,n_forced*{WEB_TRANSCODE_SEGMENT_SECONDS})",
        ])
        if audio_track >= 0:
            command.extend([
                "-c:a",
                "aac",
                "-b:a",
                str(audio_bitrate),
                "-ac",
                "2",
            ])
    command.extend([
        "-f",
        "hls",
        "-hls_time",
        str(WEB_TRANSCODE_SEGMENT_SECONDS),
        "-hls_list_size",
        "0",
        "-hls_playlist_type",
        "event",
    ])
    if normalized_delivery_mode == "lan-remux":
        command.extend([
            "-hls_segment_type",
            "fmp4",
            "-hls_fmp4_init_filename",
            "init.mp4",
        ])
    else:
        command.extend(["-hls_segment_type", "mpegts"])
    command.extend([
        "-hls_flags",
        "independent_segments+temp_file",
        "-hls_segment_filename",
        os.fspath(segment_template),
        os.fspath(playlist),
    ])
    return command


def web_transcode_delivery_mode(
    scope: str,
    relative: str,
    video_codec: str,
    *,
    subtitle_track: int = -1,
    subtitle_codec: str = "",
) -> str:
    """Select lossless LAN remux only when the browser HLS path can use it."""
    normalized_scope = str(scope or "").strip().casefold()
    suffix = Path(str(relative or "")).suffix.casefold()
    normalized_video_codec = str(video_codec or "").strip().casefold()
    normalized_subtitle_codec = str(subtitle_codec or "").strip().casefold()
    bitmap_subtitle_codecs = {
        "hdmv_pgs_subtitle",
        "dvd_subtitle",
        "dvb_subtitle",
        "xsub",
    }
    bitmap_subtitle_selected = bool(
        int(subtitle_track) >= 0
        and normalized_subtitle_codec in bitmap_subtitle_codecs
    )
    if (
        normalized_scope == "lan"
        and suffix not in {".iso", ".img"}
        and normalized_video_codec in WEB_TRANSCODE_LAN_REMUX_VIDEO_CODECS
        and int(subtitle_track) < 0
        and not bitmap_subtitle_selected
    ):
        return "lan-remux"
    return "gpu-transcode"


def _media_track_language(value: str) -> str:
    language = str(value or "").strip().casefold()
    return {
        "chi": "中文",
        "zho": "中文",
        "zh": "中文",
        "chs": "简体中文",
        "zh-cn": "简体中文",
        "cht": "繁体中文",
        "zh-tw": "繁体中文",
        "yue": "粤语",
        "eng": "英语",
        "en": "英语",
        "jpn": "日语",
        "ja": "日语",
        "kor": "韩语",
        "ko": "韩语",
        "fra": "法语",
        "fre": "法语",
        "deu": "德语",
        "ger": "德语",
        "spa": "西班牙语",
    }.get(language, language.upper() if language else "")


def _media_codec_label(codec: str) -> str:
    normalized = str(codec or "").strip().casefold()
    return {
        "hdmv_pgs_subtitle": "PGS",
        "dvd_subtitle": "DVD 位图",
        "dvb_subtitle": "DVB 位图",
        "subrip": "SRT",
        "ass": "ASS",
        "ssa": "SSA",
        "webvtt": "WebVTT",
        "dts": "DTS",
        "truehd": "TrueHD",
        "eac3": "E-AC-3",
        "ac3": "AC-3",
        "aac": "AAC",
        "flac": "FLAC",
        "pcm_bluray": "PCM",
    }.get(normalized, normalized.upper() if normalized else "未知编码")


def _media_track_label(kind: str, ordinal: int, stream: dict) -> str:
    tags = stream.get("tags") if isinstance(stream.get("tags"), dict) else {}
    language = _media_track_language(str(tags.get("language") or ""))
    title = str(tags.get("title") or "").strip()
    codec = _media_codec_label(str(stream.get("codec_name") or ""))
    details: list[str] = []
    if title:
        details.append(title)
    if language and language not in title:
        details.append(language)
    details.append(codec)
    if kind == "audio":
        layout = str(stream.get("channel_layout") or "").strip()
        channels = int(stream.get("channels") or 0)
        if layout:
            details.append(layout)
        elif channels:
            details.append(f"{channels} 声道")
    prefix = "音轨" if kind == "audio" else "字幕"
    return f"{prefix} {ordinal + 1} · " + " · ".join(details)


def _default_subtitle_track(relative: str, tracks: list[dict]) -> int:
    tracks = [track for track in tracks if track.get("selectable")]
    if not tracks:
        return -1
    simplified = ("简体", "简中", "简", "chs", "zh-cn", "simplified")
    traditional = ("繁体", "繁中", "繁", "cht", "zh-tw", "traditional")
    for track in tracks:
        searchable = " ".join((
            str(track.get("label") or ""),
            str(track.get("title") or ""),
            str(track.get("language") or ""),
        )).casefold()
        if any(token in searchable for token in simplified) and not any(
            token in searchable for token in traditional
        ):
            return int(track["track"])
    filename = Path(relative).name.casefold()
    unknown_bitmap = [
        track for track in tracks
        if track.get("bitmap") and not track.get("language") and not track.get("title")
    ]
    if ("繁简" in filename or "简繁" in filename) and len(unknown_bitmap) >= 2:
        # Common Blu-ray authoring order is Traditional followed by Simplified.
        return int(unknown_bitmap[1]["track"])
    return int(tracks[0]["track"])


def probe_web_transcode_media(input_source: str, relative: str) -> dict:
    """Return bounded, display-safe stream metadata for track selection."""
    try:
        ffprobe_target = WEB_TRANSCODE_FFPROBE.resolve(strict=True)
        ffprobe_info = ffprobe_target.stat()
    except OSError as exc:
        raise RuntimeError("飞牛 FFprobe 媒体分析器不存在或不可信") from exc
    if (
        not stat.S_ISREG(ffprobe_info.st_mode)
        or ffprobe_info.st_uid not in {0, os.geteuid()}
        or ffprobe_info.st_mode & 0o022
        or not os.access(ffprobe_target, os.X_OK)
    ):
        raise RuntimeError("飞牛 FFprobe 媒体分析器身份或权限不可信")
    completed = subprocess.run(
        [
            os.fspath(ffprobe_target),
            "-v",
            "error",
            "-probesize",
            "100M",
            "-analyzeduration",
            "100M",
            "-show_entries",
            (
                "format=duration:"
                "stream=index,codec_type,codec_name,duration,channels,channel_layout:"
                "stream_tags=language,title"
            ),
            "-of",
            "json",
            str(input_source),
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=90,
        check=False,
    )
    if completed.returncode != 0:
        detail = completed.stderr.strip().splitlines()
        raise RuntimeError(
            "媒体音轨与字幕分析失败"
            + (f"：{detail[-1][:300]}" if detail else "")
        )
    try:
        payload = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("媒体音轨与字幕分析结果无效") from exc
    streams = payload.get("streams")
    if not isinstance(streams, list):
        streams = []
    video_codec = ""
    audio_tracks: list[dict] = []
    subtitle_tracks: list[dict] = []
    bitmap_codecs = {
        "hdmv_pgs_subtitle",
        "dvd_subtitle",
        "dvb_subtitle",
        "xsub",
    }
    for stream in streams[:128]:
        if not isinstance(stream, dict):
            continue
        kind = str(stream.get("codec_type") or "").casefold()
        if kind == "video" and not video_codec:
            video_codec = str(stream.get("codec_name") or "").casefold()
            continue
        if kind not in {"audio", "subtitle"}:
            continue
        target = audio_tracks if kind == "audio" else subtitle_tracks
        ordinal = len(target)
        tags = stream.get("tags") if isinstance(stream.get("tags"), dict) else {}
        codec = str(stream.get("codec_name") or "").casefold()
        record = {
            "track": ordinal,
            "stream_index": int(stream.get("index") or 0),
            "codec": codec,
            "language": str(tags.get("language") or "")[:32],
            "title": str(tags.get("title") or "")[:160],
            "label": _media_track_label(kind, ordinal, stream)[:240],
        }
        if kind == "audio":
            record["channels"] = int(stream.get("channels") or 0)
            record["channel_layout"] = str(stream.get("channel_layout") or "")[:64]
        else:
            record["bitmap"] = codec in bitmap_codecs
            record["selectable"] = codec in bitmap_codecs
            if not record["selectable"]:
                record["label"] += " · 当前版本暂不烧录文本字幕"
        target.append(record)
    duration_value = payload.get("format", {}).get("duration")
    try:
        duration = max(0.0, float(duration_value))
    except (TypeError, ValueError):
        duration = 0.0
    return {
        "duration_seconds": round(duration, 3),
        "video_codec": video_codec,
        "audio_tracks": audio_tracks,
        "subtitle_tracks": subtitle_tracks,
        "default_audio_track": 0 if audio_tracks else -1,
        "default_subtitle_track": _default_subtitle_track(relative, subtitle_tracks),
    }


def _largest_safe_disc_media(root: Path) -> Path:
    """Choose the largest regular BDMV/video payload from a read-only ISO."""
    candidates: list[tuple[int, Path]] = []
    bdmv = _disc_child_directory(root, "BDMV")
    stream_root = _disc_child_directory(bdmv, "STREAM") if bdmv else None
    roots = [stream_root] if stream_root else [root]
    for search_root in roots:
        if search_root is None:
            continue
        for current, directory_names, file_names in os.walk(
            search_root,
            followlinks=False,
        ):
            current_path = Path(current)
            directory_names[:] = [
                name
                for name in directory_names
                if not (current_path / name).is_symlink()
            ]
            for name in file_names:
                suffix = Path(name).suffix.casefold()
                if suffix not in PLAYBACK_MEDIA_EXTENSIONS or suffix in {".iso", ".img"}:
                    continue
                path = current_path / name
                try:
                    info = path.lstat()
                except OSError:
                    continue
                if stat.S_ISREG(info.st_mode) and info.st_size > 0:
                    candidates.append((int(info.st_size), path))
    if not candidates:
        raise RuntimeError("ISO 中未找到可转码的影片数据")
    return max(candidates, key=lambda item: item[0])[1]


class WebTranscodeProcessError(RuntimeError):
    """A non-zero FFmpeg exit that may qualify for one local-cache retry."""

    def __init__(self, return_code: int):
        self.return_code = int(return_code)
        super().__init__(
            f"飞牛 GPU 转码进程退出，代码 {self.return_code}"
        )


def _read_web_transcode_log_tail(log_path: Path) -> str:
    """Return a concise, bounded and token-redacted FFmpeg failure summary."""
    path = Path(log_path)
    descriptor = -1
    try:
        before = path.lstat()
        if (
            not stat.S_ISREG(before.st_mode)
            or stat.S_ISLNK(before.st_mode)
            or before.st_nlink != 1
            or before.st_uid != os.geteuid()
            or before.st_mode & 0o077
        ):
            return ""
        descriptor = os.open(
            path,
            os.O_RDONLY
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0),
        )
        opened = os.fstat(descriptor)
        if (
            (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)
            or not stat.S_ISREG(opened.st_mode)
            or opened.st_nlink != 1
            or opened.st_uid != os.geteuid()
            or opened.st_mode & 0o077
        ):
            return ""
        start = max(0, opened.st_size - WEB_TRANSCODE_LOG_TAIL_BYTES)
        payload = os.pread(
            descriptor,
            min(WEB_TRANSCODE_LOG_TAIL_BYTES, opened.st_size - start),
            start,
        )
    except (OSError, ValueError):
        return ""
    finally:
        if descriptor >= 0:
            try:
                os.close(descriptor)
            except OSError:
                pass
    decoded = payload.decode("utf-8", errors="replace")
    decoded = re.sub(
        r"(?i)(token=)[^&\s\"'<>]+",
        r"\1[REDACTED]",
        decoded,
    )
    decoded = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", decoded)
    decoded = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", " ", decoded)
    lines = [" ".join(line.split()) for line in decoded.splitlines()]
    lines = [line for line in lines if line]

    # FFmpeg's hardware-filter negotiation failure may print tens of thousands
    # of pixel-format names on ``src:``/``dst:`` lines.  Those lists hid the
    # useful error in the Web UI, so retain only the diagnostic lines that tell
    # an operator what actually failed.
    diagnostic_markers = (
        "reconfiguring filter graph",
        "impossible to convert",
        "failed to configure output pad",
        "error reinitializing filters",
        "error while filtering",
        "failed to inject frame",
        "task finished with error code",
        "terminating thread with return code",
        "error initializing output stream",
        "error opening output",
        "cannot load libcuda",
        "no capable devices found",
        "conversion failed",
        "decoder failed",
    )
    diagnostics = [
        line
        for line in lines
        if any(marker in line.casefold() for marker in diagnostic_markers)
    ]
    if diagnostics:
        detail = " | ".join(diagnostics[-8:])
    else:
        detail = " | ".join(lines[-6:])
    if len(detail) > WEB_TRANSCODE_LOG_TAIL_CHARS:
        detail = detail[-WEB_TRANSCODE_LOG_TAIL_CHARS:]
    return detail


class WebTranscodeSession:
    """One IP-bound HLS derivative backed by the single physical tape reader."""

    def __init__(
        self,
        relative: str,
        client_ip: str,
        scope: str,
        *,
        force_gpu: bool = False,
    ):
        if not isinstance(force_gpu, bool):
            raise ValueError("强制 GPU 转码标记无效")
        self.session_id = uuid.uuid4().hex
        self.access_token = secrets.token_urlsafe(32)
        self.relative = str(relative)
        self.filename = Path(relative).name
        self.client_ip = str(client_ip)
        self.scope = str(scope)
        # Public playback is always GPU-transcoded.  On LAN this flag is a
        # one-way compatibility fallback when the browser explicitly rejects
        # the lossless HLS remux codec.  It is intentionally kept on the same
        # session so the already-running source cache lease is retained.
        self.force_gpu = bool(force_gpu or self.scope == "public-transcode")
        self.output_name = f"transcode-{self.session_id}"
        self.output_dir = PLAYBACK_DISK_CACHE_DIR / self.output_name
        self.started_monotonic = time.monotonic()
        self.last_activity = self.started_monotonic
        self.started_at = datetime.now().astimezone().isoformat(timespec="seconds")
        self.ready_at = ""
        self.completed_at = ""
        self.status = "queued"
        self.error = ""
        self.source_playback_token = ""
        self.source_release_token = ""
        self.source_cache_name = ""
        self.source_size = 0
        self.source_cache_percent = 0.0
        self.duration_seconds = 0.0
        self.video_codec = ""
        self.audio_tracks: list[dict] = []
        self.subtitle_tracks: list[dict] = []
        self.selected_audio_track = -1
        self.selected_audio_codec = ""
        self.selected_subtitle_track = -1
        self.selected_subtitle_codec = ""
        self.delivery_mode = "gpu-transcode" if self.force_gpu else "pending"
        self.media_probe_ready = False
        self._selection_confirmed = False
        self.generation = 0
        self.assets_generation = -1
        self.timeline_offset_seconds = 0.0
        self.process: subprocess.Popen | None = None
        self.loop_device = ""
        self.mount_dir: Path | None = None
        self.iso_mounted = False
        self._condition = threading.Condition()
        self._stop_event = threading.Event()
        self._selection_event = threading.Event()
        self._switch_event = threading.Event()
        self._thread = threading.Thread(
            target=self._worker,
            name=f"web-transcode-{self.session_id[:8]}",
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def join(self, timeout: float | None = None) -> None:
        if self._thread.ident is not None:
            self._thread.join(timeout=timeout)

    def is_alive(self) -> bool:
        return self._thread.is_alive()

    def request_stop(self, reason: str = "requested") -> None:
        self._stop_event.set()
        with self._condition:
            if self.status not in {"failed", "stopped"}:
                self.status = "stopping"
            self._condition.notify_all()
        process = self.process
        if process is not None and process.poll() is None:
            try:
                process.terminate()
            except OSError:
                pass

    def matches(self, relative: str, client_ip: str, scope: str) -> bool:
        return bool(
            self.relative == str(relative)
            and self.client_ip == str(client_ip)
            and self.scope == str(scope)
        )

    def authorized(
        self,
        session_id: str,
        access_token: str,
        client_ip: str,
        scope: str,
    ) -> bool:
        return bool(
            secrets.compare_digest(self.session_id, str(session_id or ""))
            and secrets.compare_digest(self.access_token, str(access_token or ""))
            and self.client_ip == str(client_ip)
            and self.scope == str(scope)
        )

    def touch(self) -> None:
        with self._condition:
            self.last_activity = time.monotonic()
            self._condition.notify_all()

    def force_gpu_delivery(self) -> dict:
        """Switch an active LAN remux generation to GPU without dropping cache."""
        process = None
        with self._condition:
            if self.force_gpu:
                self.last_activity = time.monotonic()
                return self.snapshot()
            if self.status in {"failed", "stopped", "stopping"}:
                raise RuntimeError("网页播放会话已结束，不能切换 GPU 兼容播放")
            self.force_gpu = True
            self.delivery_mode = "gpu-transcode"
            self.last_activity = time.monotonic()
            if self.status in {"transcoding", "ready", "complete", "switching"}:
                self.generation += 1
                self.completed_at = ""
                self.error = ""
                self.status = "switching"
                self._switch_event.set()
                process = self.process
            self._condition.notify_all()
            snapshot = self.snapshot()
        if process is not None and process.poll() is None:
            try:
                process.terminate()
            except OSError:
                pass
        return snapshot

    def configure_tracks(
        self,
        audio_track: int,
        subtitle_track: int,
        position_seconds: float = 0.0,
    ) -> dict:
        process = None
        with self._condition:
            if self.status not in {"selecting", "transcoding", "ready", "complete"}:
                raise RuntimeError("GPU 转码当前不能切换音轨、字幕或播放位置")
            audio_ids = {int(track["track"]) for track in self.audio_tracks}
            if int(audio_track) not in audio_ids and not (
                int(audio_track) == -1 and not audio_ids
            ):
                raise ValueError("所选音轨不存在")
            subtitle_by_id = {
                int(track["track"]): track
                for track in self.subtitle_tracks
                if track.get("selectable")
            }
            if int(subtitle_track) != -1 and int(subtitle_track) not in subtitle_by_id:
                raise ValueError("所选字幕不存在或浏览器转码暂不支持")
            try:
                target_position = float(position_seconds)
            except (TypeError, ValueError) as exc:
                raise ValueError("播放位置无效") from exc
            if not math.isfinite(target_position) or target_position < 0:
                raise ValueError("播放位置无效")
            if self.duration_seconds > 0:
                target_position = min(target_position, self.duration_seconds)
            self.selected_audio_track = int(audio_track)
            self.selected_subtitle_track = int(subtitle_track)
            selected_audio = next((
                track for track in self.audio_tracks
                if int(track["track"]) == self.selected_audio_track
            ), None)
            self.selected_audio_codec = str(
                (selected_audio or {}).get("codec") or ""
            )
            selected_subtitle = subtitle_by_id.get(self.selected_subtitle_track)
            self.selected_subtitle_codec = str(
                (selected_subtitle or {}).get("codec") or ""
            )
            self.delivery_mode = (
                "gpu-transcode"
                if self.force_gpu
                else web_transcode_delivery_mode(
                    self.scope,
                    self.relative,
                    self.video_codec,
                    subtitle_track=self.selected_subtitle_track,
                    subtitle_codec=self.selected_subtitle_codec,
                )
            )
            self._selection_confirmed = True
            self.last_activity = time.monotonic()
            if self.status == "selecting":
                self.timeline_offset_seconds = target_position
                self._selection_event.set()
            else:
                self.timeline_offset_seconds = target_position
                self.generation += 1
                self.completed_at = ""
                self.error = ""
                self.status = "switching"
                self._switch_event.set()
                process = self.process
            self._condition.notify_all()
            snapshot = self.snapshot()
        if process is not None and process.poll() is None:
            try:
                process.terminate()
            except OSError:
                pass
        return snapshot

    def _generated_duration_seconds(self) -> float:
        playlist = self.output_dir / "index.m3u8"
        try:
            payload = playlist.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            return 0.0
        if len(payload) > 2 * 1024 * 1024:
            return 0.0
        total = 0.0
        for match in re.finditer(r"^#EXTINF:([0-9]+(?:\.[0-9]+)?)", payload, re.MULTILINE):
            try:
                total += float(match.group(1))
            except ValueError:
                continue
        return round(total, 3)

    def snapshot(self, *, resumable: bool = True) -> dict:
        with self._condition:
            playlist_ready = bool(
                self.status in {"ready", "complete"}
                and self.assets_generation == self.generation
                and (self.output_dir / "index.m3u8").is_file()
            )
            generated_duration = self.timeline_offset_seconds
            if self.assets_generation == self.generation:
                generated_duration += self._generated_duration_seconds()
            if self.duration_seconds > 0:
                generated_duration = min(generated_duration, self.duration_seconds)
            return {
                "active": self.status not in {"failed", "stopped"},
                "resumable": bool(resumable),
                "session_id": self.session_id if resumable else "",
                "token": self.access_token if resumable else "",
                "scope": self.scope,
                "public_transcode_only": self.scope == "public-transcode",
                "path": self.relative,
                "filename": self.filename,
                "size": self.source_size,
                "status": self.status,
                "playlist_ready": playlist_ready,
                "playlist": (
                    f"/api/tape/transcode/{self.session_id}/index.m3u8"
                    f"?token={quote(self.access_token, safe='')}"
                    f"&generation={self.generation}"
                    if playlist_ready and resumable
                    else ""
                ),
                "source_cache_percent": round(self.source_cache_percent, 2),
                "duration_seconds": self.duration_seconds,
                "generated_duration_seconds": round(generated_duration, 3),
                "timeline_offset_seconds": round(self.timeline_offset_seconds, 3),
                "delivery_mode": self.delivery_mode,
                "force_gpu": self.force_gpu,
                "generation": self.generation,
                "track_selection_ready": self.media_probe_ready,
                "track_selection_confirmed": self._selection_confirmed,
                "track_selection_configurable": bool(
                    self.media_probe_ready
                    and self.status in {"selecting", "transcoding", "ready", "complete"}
                ),
                "audio_tracks": [dict(track) for track in self.audio_tracks],
                "subtitle_tracks": [dict(track) for track in self.subtitle_tracks],
                "selected_audio_track": self.selected_audio_track,
                "selected_subtitle_track": self.selected_subtitle_track,
                "video_bitrate": (
                    WEB_TRANSCODE_PUBLIC_VIDEO_BITRATE
                    if self.scope == "public-transcode"
                    else WEB_TRANSCODE_LAN_VIDEO_BITRATE
                ),
                "audio_bitrate": (
                    WEB_TRANSCODE_PUBLIC_AUDIO_BITRATE
                    if self.scope == "public-transcode"
                    else WEB_TRANSCODE_LAN_AUDIO_BITRATE
                ),
                "public_total_limit": WEB_TRANSCODE_PUBLIC_TOTAL_LIMIT,
                "started_at": self.started_at,
                "ready_at": self.ready_at or None,
                "completed_at": self.completed_at or None,
                "error": self.error or None,
            }

    def validated_asset(self, filename: str, generation: int) -> Path:
        if not re.fullmatch(
            r"index\.m3u8|init\.mp4|segment-[0-9]{8}\.(?:ts|m4s)",
            filename,
        ):
            raise FileNotFoundError("网页转码文件不存在")
        with self._condition:
            if int(generation) != self.generation:
                raise ValueError("网页转码链接已被新的播放位置或轨道替代")
            if self.assets_generation != self.generation:
                raise FileNotFoundError("网页转码分片尚未就绪")
        directory = self.output_dir.lstat()
        if (
            not stat.S_ISDIR(directory.st_mode)
            or stat.S_ISLNK(directory.st_mode)
            or directory.st_uid != os.geteuid()
            or stat.S_IMODE(directory.st_mode) != 0o700
        ):
            raise RuntimeError("网页转码目录身份或权限不安全")
        path = self.output_dir / filename
        info = path.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.geteuid()
        ):
            raise RuntimeError("网页转码文件身份不安全")
        self.touch()
        return path

    def _set_status(self, status: str, *, error: str = "") -> None:
        with self._condition:
            self.status = str(status)
            if error:
                self.error = str(error)
            if status == "ready" and not self.ready_at:
                self.ready_at = datetime.now().astimezone().isoformat(timespec="seconds")
            if status == "complete" and not self.completed_at:
                self.completed_at = datetime.now().astimezone().isoformat(timespec="seconds")
            self._condition.notify_all()

    def _prepare_output_directory(self) -> None:
        if not PLAYBACK_DISK_CACHE_ENABLED:
            raise RuntimeError("网页兼容播放需要启用飞牛影片临时缓存")
        if not WEB_TRANSCODE_ENABLED:
            raise RuntimeError("网页 GPU 转码当前未启用")
        try:
            ffmpeg_target = WEB_TRANSCODE_FFMPEG.resolve(strict=True)
            ffmpeg_info = ffmpeg_target.stat()
        except OSError as exc:
            raise RuntimeError("飞牛 FFmpeg 转码器不存在或不可信") from exc
        if (
            not stat.S_ISREG(ffmpeg_info.st_mode)
            or ffmpeg_info.st_uid not in {0, os.geteuid()}
            or ffmpeg_info.st_mode & 0o022
            or not os.access(ffmpeg_target, os.X_OK)
        ):
            raise RuntimeError("飞牛 FFmpeg 转码器身份或权限不可信")
        if self.output_dir.exists():
            raise RuntimeError("网页转码目录已存在")
        self.output_dir.mkdir(mode=0o700)
        self.output_dir.chmod(0o700)
        info = self.output_dir.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or stat.S_ISLNK(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            raise RuntimeError("无法建立安全的网页转码目录")

    def _source_disk_cache(self) -> PlaybackDiskCacheSession:
        pending = begin_playback_preparation(
            self.relative,
            "127.0.0.1",
            "web",
        )
        pending["cancel_event"] = self._stop_event
        try:
            playback = _create_playback_token(
                self.relative,
                "127.0.0.1",
                "web",
                pending,
            )
        finally:
            finish_playback_preparation(pending)
        self.source_playback_token = str(playback["token"])
        self.source_release_token = str(playback["release_token"])
        self.source_size = int(playback["size"])
        record = resolve_playback_token(
            self.source_playback_token,
            "127.0.0.1",
        )
        cache = playback_disk_cache_for_record(record)
        if cache is None:
            raise RuntimeError("飞牛影片临时缓存未建立，不能安全转码")
        self.source_cache_name = cache.cache_name
        return cache

    def _wait_for_complete_iso(self, cache: PlaybackDiskCacheSession) -> str:
        self._set_status("caching-iso")
        while not self._stop_event.wait(0.5):
            cache.touch()
            snapshot = cache.snapshot()
            with self._condition:
                self.source_cache_percent = float(
                    snapshot.get("cached_percent", 0) or 0
                )
            if snapshot.get("status") == "complete":
                break
            if snapshot.get("status") in {"failed", "reclaimed"}:
                raise RuntimeError(
                    str(snapshot.get("error") or "ISO 临时缓存提前结束")
                )
            if time.monotonic() - self.started_monotonic >= WEB_TRANSCODE_MAX_SECONDS:
                raise TimeoutError("ISO 网页转码准备超过最长保留时间")
        if self._stop_event.is_set():
            raise InterruptedError("网页转码已取消")
        return self._mount_iso_source(cache.cache_path)

    def _mount_iso_source(self, cache_path: Path) -> str:
        runtime_info = os.lstat(PLAYBACK_DISC_RUNTIME_ROOT)
        if not stat.S_ISDIR(runtime_info.st_mode) or stat.S_ISLNK(runtime_info.st_mode):
            raise RuntimeError("ISO 网页转码运行目录不安全")
        mount_dir = PLAYBACK_DISC_RUNTIME_ROOT / f"fnos-tape-web-{self.session_id}"
        mount_dir.mkdir(mode=0o700)
        self.mount_dir = mount_dir
        self.loop_device = _run_playback_disc_command(
            [
                PLAYBACK_LOSETUP,
                "--find",
                "--show",
                "--read-only",
                os.fspath(cache_path),
            ],
            30,
        ).splitlines()[-1].strip()
        if not re.fullmatch(r"/dev/loop[0-9]+", self.loop_device):
            raise RuntimeError("ISO 网页转码未获得有效只读 loop 设备")
        _run_playback_disc_command(
            [
                PLAYBACK_MOUNT,
                "-o",
                "ro,nosuid,nodev,noexec",
                self.loop_device,
                os.fspath(mount_dir),
            ],
            PLAYBACK_DISC_PREPARE_TIMEOUT_SECONDS,
        )
        self.iso_mounted = True
        return os.fspath(_largest_safe_disc_media(mount_dir))

    def _cleanup_iso_mount(self) -> None:
        mount_dir = self.mount_dir
        loop_device = self.loop_device
        if mount_dir is not None and self.iso_mounted:
            try:
                _run_playback_disc_command(
                    [PLAYBACK_UMOUNT, os.fspath(mount_dir)],
                    60,
                )
            except RuntimeError as exc:
                print(f"Web transcode ISO unmount warning: {exc}", flush=True)
                return
            self.iso_mounted = False
        if loop_device:
            try:
                _run_playback_disc_command(
                    [PLAYBACK_LOSETUP, "--detach", loop_device],
                    30,
                )
            except RuntimeError as exc:
                print(f"Web transcode loop detach warning: {exc}", flush=True)
                return
            self.loop_device = ""
        if mount_dir is not None:
            try:
                mount_dir.rmdir()
            except OSError as exc:
                print(f"Web transcode mount cleanup warning: {exc}", flush=True)
            else:
                self.mount_dir = None

    def _cleanup_output_directory(self) -> None:
        try:
            root_fd = os.open(
                PLAYBACK_DISK_CACHE_DIR,
                os.O_RDONLY
                | getattr(os, "O_DIRECTORY", 0)
                | getattr(os, "O_CLOEXEC", 0)
                | getattr(os, "O_NOFOLLOW", 0),
            )
        except OSError:
            return
        try:
            try:
                _remove_stale_web_transcode_directory(
                    root_fd,
                    self.output_name,
                )
            except FileNotFoundError:
                pass
            except (OSError, RuntimeError) as exc:
                print(f"Web transcode cache cleanup warning: {exc}", flush=True)
        finally:
            os.close(root_fd)

    def _reset_transcode_assets(self) -> None:
        """Remove only files created by FFmpeg inside this private session dir."""
        directory = self.output_dir.lstat()
        if (
            not stat.S_ISDIR(directory.st_mode)
            or stat.S_ISLNK(directory.st_mode)
            or directory.st_uid != os.geteuid()
            or stat.S_IMODE(directory.st_mode) != 0o700
        ):
            raise RuntimeError("网页转码目录身份或权限不安全")
        allowed = re.compile(
            r"(?:index\.m3u8(?:\.tmp)?|init\.mp4(?:\.tmp)?|ffmpeg\.log|"
            r"segment-[0-9]{8}\.(?:ts|m4s)(?:\.tmp)?)"
        )
        for entry in self.output_dir.iterdir():
            if allowed.fullmatch(entry.name) is None:
                raise RuntimeError("网页转码目录包含未知文件，拒绝重置")
            info = entry.lstat()
            if (
                not stat.S_ISREG(info.st_mode)
                or stat.S_ISLNK(info.st_mode)
                or info.st_uid != os.geteuid()
                or info.st_nlink != 1
            ):
                raise RuntimeError("网页转码临时文件身份不安全")
            entry.unlink()
        with self._condition:
            self.assets_generation = -1

    def _stop_process(self) -> None:
        process = self.process
        if process is None or process.poll() is not None:
            return
        try:
            process.terminate()
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        except OSError:
            pass

    def _completed_cache_input_source(
        self,
        cache: PlaybackDiskCacheSession,
    ) -> str:
        """Return the held cache path only after its complete state is proven."""
        snapshot = cache.snapshot()
        with self._condition:
            self.source_cache_percent = float(
                snapshot.get("cached_percent", 0) or 0
            )
        if snapshot.get("status") != "complete":
            return ""
        cache_path = Path(cache.cache_path)
        try:
            info = cache_path.lstat()
        except OSError as exc:
            raise RuntimeError("已完成的影片临时缓存不可读") from exc
        expected_size = int(getattr(cache, "size", 0) or 0)
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_ISLNK(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
            or (expected_size > 0 and info.st_size != expected_size)
        ):
            raise RuntimeError("已完成的影片临时缓存身份不安全")
        return os.fspath(cache_path)

    def _ffmpeg_failure_message(self, log_path: Path, return_code: int) -> str:
        process_label = (
            "原码流封装"
            if self.delivery_mode == "lan-remux"
            else "GPU 转码"
        )
        base = f"飞牛 {process_label}进程退出，代码 {int(return_code)}"
        detail = _read_web_transcode_log_tail(log_path)
        if detail:
            print(f"Web transcode FFmpeg stderr tail: {detail}", flush=True)
            return f"{base}：{detail}"
        print("Web transcode FFmpeg stderr tail: unavailable", flush=True)
        return base

    def _monitor_process(
        self,
        cache: PlaybackDiskCacheSession,
        generation: int,
    ) -> str:
        ready = False
        while True:
            if self._stop_event.is_set():
                raise InterruptedError("网页转码已取消")
            if self._switch_event.is_set():
                self._stop_process()
                return "switch"
            process = self.process
            if process is None:
                raise RuntimeError("网页转码进程没有启动")
            return_code = process.poll()
            cache.touch()
            cache_snapshot = cache.snapshot()
            with self._condition:
                self.source_cache_percent = float(
                    cache_snapshot.get("cached_percent", 0) or 0
                )
            if not ready:
                playlist = self.output_dir / "index.m3u8"
                segment_pattern = (
                    "segment-*.m4s"
                    if self.delivery_mode == "lan-remux"
                    else "segment-*.ts"
                )
                segment_ready = any(self.output_dir.glob(segment_pattern))
                if playlist.is_file() and segment_ready:
                    with self._condition:
                        if (
                            generation == self.generation
                            and not self._switch_event.is_set()
                        ):
                            ready = True
                            self.assets_generation = generation
                            self.status = "ready"
                            if not self.ready_at:
                                self.ready_at = datetime.now().astimezone().isoformat(
                                    timespec="seconds"
                                )
                            self._condition.notify_all()
            if return_code is not None:
                if self._switch_event.is_set():
                    return "switch"
                if return_code != 0:
                    raise WebTranscodeProcessError(return_code)
                if not ready:
                    raise RuntimeError("飞牛 GPU 转码未生成可播放分片")
                with self._condition:
                    if (
                        generation != self.generation
                        or self._switch_event.is_set()
                    ):
                        return "switch"
                    self.status = "complete"
                    self.completed_at = datetime.now().astimezone().isoformat(
                        timespec="seconds"
                    )
                    self._condition.notify_all()
                return "complete"
            if self._stop_event.wait(0.5):
                raise InterruptedError("网页转码已取消")
            now = time.monotonic()
            if now - self.started_monotonic >= WEB_TRANSCODE_MAX_SECONDS:
                raise TimeoutError("网页转码超过最长保留时间")
            with self._condition:
                idle = now - self.last_activity
            if idle >= WEB_TRANSCODE_IDLE_SECONDS:
                raise InterruptedError("网页转码长时间无客户端访问，已自动结束")
            try:
                free_bytes = shutil.disk_usage(PLAYBACK_DISK_CACHE_DIR).free
            except OSError:
                free_bytes = PLAYBACK_DISK_CACHE_RESERVE_BYTES
            if free_bytes < PLAYBACK_DISK_CACHE_RESERVE_BYTES:
                raise RuntimeError("飞牛磁盘达到保留空间下限，网页转码已停止")

    def _retain_completed_assets(self, cache: PlaybackDiskCacheSession) -> str:
        while True:
            if self._stop_event.is_set():
                return "stopped"
            if self._switch_event.is_set():
                return "switch"
            cache.touch()
            now = time.monotonic()
            if now - self.started_monotonic >= WEB_TRANSCODE_MAX_SECONDS:
                return "expired"
            with self._condition:
                if now - self.last_activity >= WEB_TRANSCODE_IDLE_SECONDS:
                    return "idle"
            if self._stop_event.wait(0.25):
                return "stopped"

    def _wait_for_track_selection(self, cache: PlaybackDiskCacheSession) -> None:
        self._set_status("selecting")
        while not self._selection_event.wait(0.5):
            if self._stop_event.is_set():
                raise InterruptedError("网页转码已取消")
            cache.touch()
            snapshot = cache.snapshot()
            with self._condition:
                self.source_cache_percent = float(
                    snapshot.get("cached_percent", 0) or 0
                )
                idle = time.monotonic() - self.last_activity
            if snapshot.get("status") in {"failed", "reclaimed"}:
                raise RuntimeError(str(snapshot.get("error") or "影片临时缓存提前结束"))
            if time.monotonic() - self.started_monotonic >= WEB_TRANSCODE_MAX_SECONDS:
                raise TimeoutError("网页转码超过最长保留时间")
            if idle >= WEB_TRANSCODE_IDLE_SECONDS:
                raise InterruptedError("等待音轨与字幕选择超时，已自动结束")
        if self._stop_event.is_set():
            raise InterruptedError("网页转码已取消")

    def _worker(self) -> None:
        failure = ""
        cancelled = False
        log_stream = None
        try:
            self._set_status("preparing")
            self._prepare_output_directory()
            cache = self._source_disk_cache()
            suffix = Path(self.relative).suffix.casefold()
            if suffix in {".iso", ".img"}:
                input_source = self._wait_for_complete_iso(cache)
            else:
                input_source = (
                    f"http://127.0.0.1:{PORT}/api/tape/play?token="
                    f"{quote(self.source_playback_token, safe='')}"
                )
            if self._stop_event.is_set():
                raise InterruptedError("网页转码已取消")
            self._set_status("probing")
            media = probe_web_transcode_media(input_source, self.relative)
            with self._condition:
                self.duration_seconds = float(media["duration_seconds"])
                self.video_codec = str(media.get("video_codec") or "").casefold()
                self.audio_tracks = list(media["audio_tracks"])
                self.subtitle_tracks = list(media["subtitle_tracks"])
                self.selected_audio_track = int(media["default_audio_track"])
                self.selected_subtitle_track = int(media["default_subtitle_track"])
                selected_audio = next((
                    track for track in self.audio_tracks
                    if int(track["track"]) == self.selected_audio_track
                ), None)
                self.selected_audio_codec = str(
                    (selected_audio or {}).get("codec") or ""
                )
                selected_subtitle = next((
                    track for track in self.subtitle_tracks
                    if int(track["track"]) == self.selected_subtitle_track
                ), None)
                self.selected_subtitle_codec = str(
                    (selected_subtitle or {}).get("codec") or ""
                )
                self.delivery_mode = (
                    "gpu-transcode"
                    if self.force_gpu
                    else web_transcode_delivery_mode(
                        self.scope,
                        self.relative,
                        self.video_codec,
                        subtitle_track=self.selected_subtitle_track,
                        subtitle_codec=self.selected_subtitle_codec,
                    )
                )
                self.media_probe_ready = True
            self._wait_for_track_selection(cache)
            local_cache_retry_used = False
            while not self._stop_event.is_set():
                with self._condition:
                    generation = self.generation
                    audio_track = self.selected_audio_track
                    audio_codec = self.selected_audio_codec
                    subtitle_track = self.selected_subtitle_track
                    subtitle_codec = self.selected_subtitle_codec
                    start_position = self.timeline_offset_seconds
                    delivery_mode = self.delivery_mode
                    video_codec = self.video_codec
                    self._switch_event.clear()
                self._reset_transcode_assets()
                log_path = self.output_dir / "ffmpeg.log"
                log_stream = log_path.open("xb")
                os.fchmod(log_stream.fileno(), 0o600)
                process_input_source = input_source
                if suffix not in {".iso", ".img"}:
                    completed_cache_source = self._completed_cache_input_source(cache)
                    if completed_cache_source:
                        process_input_source = completed_cache_source
                command = build_web_transcode_command(
                    process_input_source,
                    self.output_dir,
                    self.scope,
                    audio_track=audio_track,
                    audio_codec=audio_codec,
                    subtitle_track=subtitle_track,
                    subtitle_codec=subtitle_codec,
                    start_position_seconds=start_position,
                    delivery_mode=delivery_mode,
                    video_codec=video_codec,
                )
                with self._condition:
                    if (
                        generation != self.generation
                        or self._switch_event.is_set()
                    ):
                        log_stream.close()
                        log_stream = None
                        continue
                    self.status = "transcoding"
                    self.error = ""
                    self.process = subprocess.Popen(
                        command,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=log_stream,
                        close_fds=True,
                    )
                    self._condition.notify_all()
                try:
                    outcome = self._monitor_process(cache, generation)
                except WebTranscodeProcessError as exc:
                    self._stop_process()
                    with self._condition:
                        self.process = None
                    try:
                        log_stream.flush()
                    except OSError:
                        pass
                    log_stream.close()
                    log_stream = None
                    failure_detail = self._ffmpeg_failure_message(
                        log_path,
                        exc.return_code,
                    )
                    completed_cache_source = ""
                    if (
                        suffix not in {".iso", ".img"}
                        and process_input_source == input_source
                        and not local_cache_retry_used
                    ):
                        completed_cache_source = self._completed_cache_input_source(
                            cache
                        )
                    if completed_cache_source:
                        local_cache_retry_used = True
                        print(
                            "Web transcode retrying once from complete local cache: "
                            f"return_code={exc.return_code}",
                            flush=True,
                        )
                        continue
                    raise RuntimeError(failure_detail) from exc
                self._stop_process()
                with self._condition:
                    self.process = None
                log_stream.close()
                log_stream = None
                if outcome == "switch":
                    continue
                if self._retain_completed_assets(cache) == "switch":
                    continue
                break
        except InterruptedError:
            cancelled = True
        except BaseException as exc:
            failure = str(exc) or type(exc).__name__
            print(f"Web transcode failed: {failure}", flush=True)
        finally:
            self._stop_process()
            if log_stream is not None:
                try:
                    log_stream.close()
                except OSError:
                    pass
            self._cleanup_iso_mount()
            if self.source_playback_token or self.source_release_token:
                discard_internal_playback(
                    self.source_playback_token,
                    self.source_release_token,
                )
                self.source_playback_token = ""
                self.source_release_token = ""
            self._cleanup_output_directory()
            if failure:
                self._set_status("failed", error=failure)
            else:
                self._set_status("stopped")
            if cancelled:
                print("Web transcode stopped by request or idle timeout", flush=True)


def start_web_transcode(
    relative: str,
    client_ip: str,
    scope: str,
    *,
    force_gpu: bool = False,
) -> dict:
    global WEB_TRANSCODE_CURRENT
    if not isinstance(force_gpu, bool):
        raise ValueError("强制 GPU 转码标记无效")
    safe_relative, _target = safe_tape_relative_path(relative)
    suffix = Path(safe_relative).suffix.casefold()
    if not safe_relative or suffix not in PLAYBACK_MEDIA_EXTENSIONS:
        raise ValueError("请选择支持的媒体文件")
    normalized_scope = str(scope or "").strip().casefold()
    if normalized_scope not in {"lan", "public-transcode"}:
        raise ValueError("网页转码访问范围无效")
    if not WEB_TRANSCODE_ENABLED:
        raise RuntimeError("网页 GPU 转码当前未启用")
    with WEB_TRANSCODE_SESSION_LOCK:
        current = WEB_TRANSCODE_CURRENT
        if current is not None and current.is_alive():
            if current.matches(safe_relative, client_ip, normalized_scope):
                if force_gpu:
                    return current.force_gpu_delivery()
                current.touch()
                return current.snapshot()
            raise RuntimeError("另一部影片正在网页播放或转码，请先结束当前播放")
        session = WebTranscodeSession(
            safe_relative,
            str(client_ip),
            normalized_scope,
            force_gpu=force_gpu,
        )
        WEB_TRANSCODE_CURRENT = session
        session.start()
        return session.snapshot()


def web_transcode_session_for_client(
    client_ip: str,
    scope: str,
    *,
    session_id: str = "",
    access_token: str = "",
) -> dict:
    session_value = str(session_id or "")
    token_value = str(access_token or "")
    if bool(session_value) != bool(token_value):
        raise ValueError("网页转码会话凭证必须成对提供")
    if session_value and re.fullmatch(r"[0-9a-f]{32}", session_value) is None:
        raise ValueError("网页转码会话编号无效")
    if token_value and re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token_value) is None:
        raise ValueError("网页转码会话凭证无效")
    with WEB_TRANSCODE_SESSION_LOCK:
        current = WEB_TRANSCODE_CURRENT
        if current is None:
            return {"active": False, "resumable": False}
        if session_value and current.authorized(
            session_value,
            token_value,
            client_ip,
            scope,
        ):
            current.touch()
            return current.snapshot(resumable=True)
        if (
            not session_value
            and current.client_ip == str(client_ip)
            and current.scope == str(scope)
        ):
            # Recoverability matters after navigation or browser storage loss.
            # The page has already passed the same-origin admission check and
            # the session remains bound to the exact effective client IP.
            current.touch()
            return current.snapshot(resumable=True)
        if current.is_alive():
            return {
                "active": True,
                "resumable": False,
                "status": current.status,
                "message": "另一客户端正在进行网页播放或 GPU 转码",
            }
        return {"active": False, "resumable": False}


def configure_web_transcode(
    session_id: str,
    access_token: str,
    client_ip: str,
    scope: str,
    audio_track: int,
    subtitle_track: int,
    position_seconds: float = 0.0,
) -> dict:
    with WEB_TRANSCODE_SESSION_LOCK:
        current = WEB_TRANSCODE_CURRENT
        if current is None or not current.is_alive():
            raise RuntimeError("网页转码会话已结束")
        if not current.authorized(
            session_id,
            access_token,
            client_ip,
            scope,
        ):
            raise ValueError("网页转码会话凭证无效、已过期或客户端已变化")
        current.touch()
        return current.configure_tracks(
            int(audio_track),
            int(subtitle_track),
            float(position_seconds),
        )


def stop_web_transcode(
    session_id: str,
    access_token: str,
    client_ip: str,
    scope: str,
    *,
    timeout: float = 15.0,
) -> dict:
    global WEB_TRANSCODE_CURRENT
    with WEB_TRANSCODE_SESSION_LOCK:
        current = WEB_TRANSCODE_CURRENT
        if current is None:
            return {"stopped": True, "cache_released": True}
        if not current.authorized(
            session_id,
            access_token,
            client_ip,
            scope,
        ):
            raise ValueError("网页转码会话凭证无效、已过期或客户端已变化")
        current.request_stop("client-release")
    current.join(timeout=max(0.0, timeout))
    stopped = not current.is_alive()
    if stopped:
        with WEB_TRANSCODE_SESSION_LOCK:
            if WEB_TRANSCODE_CURRENT is current:
                WEB_TRANSCODE_CURRENT = None
    return {"stopped": stopped, "cache_released": stopped}


def stop_current_web_transcode(
    reason: str = "service-stop",
    *,
    timeout: float = 20.0,
) -> None:
    global WEB_TRANSCODE_CURRENT
    with WEB_TRANSCODE_SESSION_LOCK:
        current = WEB_TRANSCODE_CURRENT
    if current is None:
        return
    current.request_stop(reason)
    current.join(timeout=max(0.0, timeout))
    if not current.is_alive():
        with WEB_TRANSCODE_SESSION_LOCK:
            if WEB_TRANSCODE_CURRENT is current:
                WEB_TRANSCODE_CURRENT = None


def resolve_web_transcode_asset(
    session_id: str,
    access_token: str,
    client_ip: str,
    scope: str,
    filename: str,
    raw_generation: str = "",
) -> tuple[Path, int]:
    with WEB_TRANSCODE_SESSION_LOCK:
        current = WEB_TRANSCODE_CURRENT
        if current is None or not current.authorized(
            session_id,
            access_token,
            client_ip,
            scope,
        ):
            raise ValueError("网页转码链接无效、已过期或客户端已变化")
        if raw_generation:
            if re.fullmatch(r"0|[1-9][0-9]{0,8}", raw_generation) is None:
                raise ValueError("网页转码分片代次无效")
            generation = int(raw_generation)
        else:
            generation = current.generation
        return current.validated_asset(filename, generation), generation


def parse_http_byte_range(value: str | None, size: int) -> tuple[int, int, bool]:
    """Parse one RFC 9110 byte range; multipart ranges are intentionally refused."""
    if type(size) is not int or size < 0:
        raise ValueError("媒体文件大小无效")
    raw = str(value or "").strip()
    if not raw:
        return 0, max(0, size - 1), False
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", raw, re.I)
    if match is None or size == 0:
        raise ValueError("播放 Range 无效或不受支持")
    first, last = match.groups()
    if not first and not last:
        raise ValueError("播放 Range 不能为空")
    if first:
        start = int(first)
        if start >= size:
            raise ValueError("播放 Range 超出文件大小")
        end = min(int(last), size - 1) if last else size - 1
        if end < start:
            raise ValueError("播放 Range 起止位置无效")
    else:
        suffix = int(last)
        if suffix <= 0:
            raise ValueError("播放 Range 后缀长度无效")
        start = max(0, size - suffix)
        end = size - 1
    return start, end, True


@contextmanager
def playback_request_activity():
    global PLAYBACK_ACTIVE_REQUESTS, PLAYBACK_LAST_ACTIVITY_MONOTONIC
    with PLAYBACK_ACTIVITY_LOCK:
        PLAYBACK_ACTIVE_REQUESTS += 1
        PLAYBACK_LAST_ACTIVITY_MONOTONIC = time.monotonic()
    try:
        yield
    finally:
        with PLAYBACK_ACTIVITY_LOCK:
            PLAYBACK_ACTIVE_REQUESTS = max(0, PLAYBACK_ACTIVE_REQUESTS - 1)
            PLAYBACK_LAST_ACTIVITY_MONOTONIC = time.monotonic()


def playback_client_disconnected(connection) -> bool:
    """Detect a LAN HTTP peer that closed while waiting for the tape reader."""
    try:
        readable, _writable, _exceptional = select.select([connection], [], [], 0)
        if not readable:
            return False
        flags = socket.MSG_PEEK | getattr(socket, "MSG_DONTWAIT", 0)
        return connection.recv(1, flags) == b""
    except (BlockingIOError, InterruptedError):
        return False
    except OSError:
        return True


@contextmanager
def playback_stream_turn(cancelled=None):
    """Serialize physical tape reads without truncating an active HTTP response."""
    global PLAYBACK_STREAM_ACTIVE, PLAYBACK_WAITING_STREAMS
    acquired = False
    with PLAYBACK_STREAM_STATE_LOCK:
        PLAYBACK_WAITING_STREAMS += 1
    try:
        if cancelled is None:
            PLAYBACK_STREAM_LOCK.acquire()
            acquired = True
        else:
            while not acquired:
                if cancelled():
                    raise ConnectionResetError("播放客户端在等待磁带时已断开")
                acquired = PLAYBACK_STREAM_LOCK.acquire(timeout=0.25)
        with PLAYBACK_STREAM_STATE_LOCK:
            PLAYBACK_WAITING_STREAMS = max(0, PLAYBACK_WAITING_STREAMS - 1)
            PLAYBACK_STREAM_ACTIVE = True
        if cancelled is not None and cancelled():
            raise ConnectionResetError("播放客户端在磁带读取前已断开")
        yield
    finally:
        with PLAYBACK_STREAM_STATE_LOCK:
            if not acquired:
                PLAYBACK_WAITING_STREAMS = max(0, PLAYBACK_WAITING_STREAMS - 1)
            else:
                PLAYBACK_STREAM_ACTIVE = False
        if acquired:
            PLAYBACK_STREAM_LOCK.release()


def playback_activity_snapshot() -> dict:
    with PLAYBACK_ACTIVITY_LOCK:
        active_requests = PLAYBACK_ACTIVE_REQUESTS
        last_activity = PLAYBACK_LAST_ACTIVITY_MONOTONIC
    disk_cache = playback_disk_cache_snapshot()
    recent = bool(
        active_requests
        or disk_cache.get("active")
        or (
            last_activity > 0
            and time.monotonic() - last_activity < PLAYBACK_ACTIVITY_GRACE_SECONDS
        )
    )
    with PLAYBACK_STREAM_STATE_LOCK:
        waiting_streams = PLAYBACK_WAITING_STREAMS
        stream_active = PLAYBACK_STREAM_ACTIVE
    return {
        "active": recent,
        "active_requests": active_requests,
        "stream_active": stream_active,
        "queued_requests": waiting_streams,
        "disk_cache": disk_cache,
    }


def _durable_json_file(path: Path, data: dict) -> None:
    atomic_json_file(path, data)


def _read_trusted_json_file(path: Path, maximum: int = MAX_DELETE_STATE_BYTES) -> dict:
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid not in {0, os.geteuid()}
            or info.st_mode & 0o022
            or info.st_size < 1
            or info.st_size > maximum
        ):
            raise ValueError("受控 JSON 文件身份、权限或大小无效")
        payload = os.read(fd, maximum + 1)
        if len(payload) != info.st_size:
            raise ValueError("受控 JSON 文件读取不完整")
    finally:
        os.close(fd)
    value = json.loads(payload.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("受控 JSON 必须是对象")
    return value


def _validate_delete_medium_and_worker() -> dict:
    require_write_mode()
    if not DELETE_WORKER.is_file() or DELETE_WORKER.is_symlink():
        raise RuntimeError("磁带目录删除 worker 不存在或不可信")
    media = mounted_media_identity()
    if str(media.get("write_protect")) != "0" or str(media.get("worm")) != "0":
        raise RuntimeError("当前介质为写保护或 WORM，不能从 LTFS 目录删除")
    # The monitor intentionally sees LTFS read-only under ProtectSystem=strict.
    # Actual write access is checked by the separately sandboxed delete worker,
    # before it enters the destructive window. Do not widen monitor permissions.
    return media


def _delete_conflict_detail(exc: Exception, fallback: str) -> str:
    """Expose known admission failures, not arbitrary exception/launcher output."""
    reason = str(exc)
    public_reasons = {
        READ_ONLY_REASON,
        "另一个磁带或暂存任务正在启动",
        "另一个磁带操作正在运行",
        "另一个磁带任务正在运行",
        "暂存区登记或导入任务正在运行",
        "设备处于维护模式",
        "LTFS 尚未挂载",
        "磁带目录删除 worker 不存在或不可信",
        "当前介质为写保护或 WORM，不能从 LTFS 目录删除",
        "当前 LTFS 缺少已绑定的物理介质序列号，请安全卸载后从 Web 重新挂载",
        "当前介质已更换，请重新预检",
        "目标目录树在预检后发生变化，请重新预检",
        "校验目录中没有该文件的持久 SHA-256，禁止从 Web 删除",
    }
    if reason.startswith("LTFS 挂载代际已变化："):
        reason = "LTFS 挂载会话已变化，请重新确认挂载状态后预检"
    elif reason not in public_reasons:
        reason = ""
    print(f"delete admission blocked: {type(exc).__name__}: {reason or fallback}", flush=True)
    return f"{fallback}：{reason}" if reason else fallback


def create_directory_delete_preflight(raw_path: str, client_ip: str) -> dict:
    """Build one medium-bound, metadata-only, short-lived delete preview."""
    require_write_mode()
    path = tape_directory_delete.validate_managed_directory_path(raw_path)
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
        _ensure_no_conflicting_tape_job()
        media = _validate_delete_medium_and_worker()
        lock_fd = acquire_operation_lock()
        try:
            snapshot = tape_directory_delete.build_directory_snapshot(
                TAPE_MOUNT_DIR,
                path,
                mount_id_reader=DELETE_MOUNT_ID_READER,
            )
        finally:
            release_operation_lock(lock_fd)
        token = secrets.token_urlsafe(32)
        clock = time.monotonic()
        with DELETE_PREFLIGHT_LOCK:
            for old_token, record in list(DELETE_PREFLIGHTS.items()):
                if record["expires"] <= clock:
                    DELETE_PREFLIGHTS.pop(old_token, None)
            while len(DELETE_PREFLIGHTS) >= 32:
                DELETE_PREFLIGHTS.pop(next(iter(DELETE_PREFLIGHTS)))
            DELETE_PREFLIGHTS[token] = {
                "client_ip": str(client_ip),
                "media_serial": media["media_serial"],
                "path": path,
                "snapshot": snapshot,
                "expires": clock + DELETE_PREFLIGHT_TTL_SECONDS,
            }
    return {
        "preflight_token": token,
        "expires_in_seconds": DELETE_PREFLIGHT_TTL_SECONDS,
        "media_serial": media["media_serial"],
        "volume_name": media.get("volume_name"),
        "path": path,
        "confirmation_phrase": "确认删除",
        "file_count": snapshot["file_count"],
        "directory_count": snapshot["directory_count"],
        "logical_bytes": snapshot["total_bytes"],
        "tree_digest": snapshot["tree_digest"],
        "physical_erase_performed": False,
        "capacity_reclaimed": False,
        "warning": "只会从 LTFS 当前目录树移除该目录及其内容；原物理数据不会擦除，磁带可写容量不会回收。",
    }


def start_tape_directory_delete_job(data: dict, client_ip: str) -> dict:
    require_write_mode()
    if data.get("confirm") is not True:
        raise ValueError("必须明确确认 LTFS 目录递归删除")
    token = str(data.get("preflight_token") or "")
    path = tape_directory_delete.validate_managed_directory_path(str(data.get("path") or ""))
    if str(data.get("confirmation") or "") != "确认删除":
        raise ValueError("删除确认短语不正确")
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
        with DELETE_PREFLIGHT_LOCK:
            preflight = DELETE_PREFLIGHTS.get(token)
        if not preflight or preflight["expires"] <= time.monotonic():
            raise ValueError("目录删除预检已失效，请重新预检")
        if preflight["client_ip"] != str(client_ip):
            raise ValueError("目录删除预检与当前客户端不匹配")
        if preflight["path"] != path:
            raise ValueError("目录删除路径与预检不一致")
        _ensure_no_conflicting_tape_job()
        media = _validate_delete_medium_and_worker()
        if media.get("media_serial") != preflight["media_serial"]:
            raise RuntimeError("当前介质已更换，请重新预检")
        lock_fd = acquire_operation_lock()
        try:
            tape_directory_delete.assert_snapshot_current(
                TAPE_MOUNT_DIR,
                preflight["snapshot"],
                mount_id_reader=DELETE_MOUNT_ID_READER,
            )
        finally:
            release_operation_lock(lock_fd)
        with DELETE_PREFLIGHT_LOCK:
            DELETE_PREFLIGHTS.pop(token, None)

        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-delete-{job_id.lower()}"
        created = datetime.now().astimezone().isoformat(timespec="seconds")
        history_state_file = JOBS_DIR / f"{job_id}.delete.state.json"
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": created,
            "target_type": "directory",
            "state_file": str(DELETE_STATE_FILE),
            "history_state_file": str(history_state_file),
            "media_serial": media["media_serial"],
            "tape_path": path,
            "snapshot": preflight["snapshot"],
        }
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.delete.json"
        _durable_json_file(spec_path, spec)
        state = {
            "job_id": job_id,
            "unit": unit + ".service",
            "status": "queued",
            "phase": "queued",
            "target_type": "directory",
            "created_at": created,
            "updated_at": created,
            "media_serial": media["media_serial"],
            "file_count": preflight["snapshot"]["file_count"],
            "directory_count": preflight["snapshot"]["directory_count"],
            "logical_bytes": preflight["snapshot"]["total_bytes"],
            "tree_digest": preflight["snapshot"]["tree_digest"],
            "destructive_window_entered": False,
            "requires_manual_review": False,
        }
        _durable_json_file(history_state_file, state)
        _write_current_task_state(DELETE_STATE_FILE, state)
        writable = f"{JOBS_DIR} {CHECKSUM_DIR} {TAPE_MOUNT_DIR} {OPERATION_LOCK}"
        command = [
            "systemd-run", "--unit=" + unit, "--collect",
            "--property=Type=exec", "--property=NoNewPrivileges=yes",
            "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
            "--property=ProtectSystem=strict", "--property=ReadWritePaths=" + writable,
            "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
            "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
            "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
            "--property=TimeoutStopSec=900", "--property=RuntimeMaxSec=7200",
            "--working-directory=" + str(APP_DIR),
            "/usr/bin/python3", str(DELETE_WORKER), str(spec_path),
        ]
        started = run(command, timeout=20)
        if not started["ok"]:
            state.update({
                "status": "failed",
                "phase": "launch-failed",
                "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "error": "启动磁带目录递归删除失败：" + started["output"],
            })
            _durable_json_file(history_state_file, state)
            _write_current_task_state(DELETE_STATE_FILE, state)
            raise RuntimeError(state["error"])
        return {**state, "launcher": started}


def _stage_offline_staging_cleanup_runtime() -> dict:
    """Stage a capability-free worker and private bind targets under /run."""
    runtime = STAGING_CLEANUP_RUNTIME_DIR
    if (
        not runtime.is_absolute()
        or runtime.name != "fnos-tape-staging-cleanup-runtime"
        or runtime.parent != Path("/run")
    ):
        raise RuntimeError("暂存清理离线运行目录无效")
    try:
        runtime.mkdir(mode=0o700, parents=False, exist_ok=True)
    except FileNotFoundError as exc:
        raise RuntimeError("暂存清理离线运行目录父路径不存在") from exc
    runtime_info = runtime.lstat()
    if (
        not stat.S_ISDIR(runtime_info.st_mode)
        or runtime_info.st_uid != os.geteuid()
        or runtime_info.st_gid != os.getegid()
        or runtime_info.st_mode & (0o7000 | stat.S_IWGRP | stat.S_IRWXO)
    ):
        raise RuntimeError("暂存清理离线运行目录身份不可信")
    os.chmod(runtime, 0o700)
    aliases = {
        "staging": runtime / "staging",
        "jobs": runtime / "jobs",
        "checksums": runtime / "checksums",
    }
    for alias in aliases.values():
        if alias.is_mount():
            raise RuntimeError("暂存清理离线 bind 目标仍在挂载")
        alias.mkdir(mode=0o700, exist_ok=True)
        info = alias.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or stat.S_ISLNK(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_gid != os.getegid()
            or info.st_mode & (0o7000 | stat.S_IWGRP | stat.S_IRWXO)
        ):
            raise RuntimeError("暂存清理离线 bind 目标不可信")
        os.chmod(alias, 0o700)

    sources = (
        STAGING_CLEANUP_WORKER,
        APP_DIR / "staging_cleanup.py",
        APP_DIR / "tape_catalog.py",
        APP_DIR / "ltfs_physical_read.py",
        APP_DIR / "proof_namespace_runtime.py",
        APP_DIR / "staging_paths.py",
    )
    staged = {}
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    for source in sources:
        source_fd = os.open(source, flags)
        temp = runtime / f".{source.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
        temp_fd = -1
        try:
            source_info = os.fstat(source_fd)
            if (
                not stat.S_ISREG(source_info.st_mode)
                or source_info.st_uid != os.geteuid()
                or source_info.st_nlink != 1
                or source_info.st_mode & (0o7000 | stat.S_IWGRP | stat.S_IWOTH)
            ):
                raise RuntimeError(f"暂存清理离线源文件不可信：{source.name}")
            temp_fd = os.open(
                temp,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0),
                0o400,
            )
            while True:
                block = os.read(source_fd, 1024 * 1024)
                if not block:
                    break
                view = memoryview(block)
                while view:
                    written = os.write(temp_fd, view)
                    if written <= 0:
                        raise OSError("暂存清理离线运行副本写入失败")
                    view = view[written:]
            os.fsync(temp_fd)
            os.fchmod(temp_fd, 0o500 if source == STAGING_CLEANUP_WORKER else 0o400)
            os.close(temp_fd)
            temp_fd = -1
            target = runtime / source.name
            os.replace(temp, target)
            staged[source.name] = target
        finally:
            if temp_fd >= 0:
                os.close(temp_fd)
            os.close(source_fd)
            temp.unlink(missing_ok=True)
    os.chmod(runtime, 0o500)
    return {
        "runtime": runtime,
        "worker": staged[STAGING_CLEANUP_WORKER.name],
        **aliases,
    }


def _staging_cleanup_candidates(*, create_namespace: bool = False, allowed_names: set[str] | None = None) -> tuple[dict, list[dict]]:
    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        raise RuntimeError(staging_cleanup.CLEANUP_PROOF_DISABLED_REASON)
    mounted = ltfs_is_mounted()
    if mounted:
        media = mounted_media_identity()
        media_serial = str(media.get("media_serial") or "")
        if media.get("present") is not True or not media_serial:
            raise RuntimeError("当前挂载磁带缺少可信物理介质身份")
        proof_namespace = ensure_proof_namespace(
            str(media.get("mount_session_id") or ""),
            create=create_namespace,
        )
    else:
        media = {
            "present": False,
            "media_serial": None,
            "mount_session_id": None,
        }
        media_serial = ""
        proof_namespace = None
    candidates = []
    for relative, scanned_identity in staging_cleanup.iter_staging_bounded(
            STAGING_DIR,
            max_entries=STAGING_CLEANUP_MAX_ENTRIES,
            max_depth=STAGING_CLEANUP_MAX_DEPTH,
            max_path_bytes=STAGING_CLEANUP_MAX_PATH_BYTES,
        ):
            if allowed_names is not None and relative not in allowed_names:
                continue
            if not scanned_identity.regular_single_link() or scanned_identity.mode & 0o022:
                continue
            try:
                with open_regular_file_no_follow(STAGING_DIR, relative) as opened:
                    payload_identity = staging_cleanup.StrictIdentity.from_stat(opened[1])
                if payload_identity != scanned_identity:
                    continue
                with open_staging_sidecar_no_follow(STAGING_DIR, relative) as opened:
                    sidecar_stream, sidecar_info = opened
                    sidecar_identity = staging_cleanup.StrictIdentity.from_stat(sidecar_info)
                    sidecar_payload = sidecar_stream.read(MAX_DELETE_STATE_BYTES + 1)
                if (
                    len(sidecar_payload) > MAX_DELETE_STATE_BYTES
                    or not sidecar_identity.regular_single_link()
                    or sidecar_identity.mode & 0o022
                    or sidecar_identity.dev != payload_identity.dev
                ):
                    continue
                metadata = json.loads(sidecar_payload.decode("utf-8"))
                if not isinstance(metadata, dict) or metadata.get("state") != "archived":
                    continue
                recorded_relative = metadata.get("staging_relative_path") or metadata.get("relative_path")
                if staging_cleanup.canonical_staging_path(recorded_relative) != relative:
                    continue
                if type(metadata.get("size")) is not int or metadata["size"] != payload_identity.size:
                    continue
                if any(
                    type(metadata.get(key)) is not int or metadata[key] != expected
                    for key, expected in (
                        ("stat_dev", payload_identity.dev),
                        ("stat_ino", payload_identity.ino),
                        ("stat_mtime_ns", payload_identity.mtime_ns),
                    )
                ):
                    continue
                digest = tape_catalog.safe_sha256(metadata.get("sha256"))
                tape_path = staging_cleanup.canonical_tape_path(metadata.get("tape_path") or f"Archive/{relative}")
                cleanup_media_serial = tape_catalog.safe_media_serial(
                    metadata.get("cleanup_media_serial")
                )
                record_path = tape_catalog.media_record_path(
                    cleanup_media_serial, tape_path, CHECKSUM_DIR
                )
                record = _read_trusted_json_file(record_path)
                if not staging_cleanup.strict_present_record(record):
                    continue
                if (
                    record.get("media_serial") != cleanup_media_serial
                    or record.get("tape_path") != tape_path
                ):
                    continue
                if record.get("size") != payload_identity.size or record.get("sha256") != digest:
                    continue
                if record.get("archive_generation_id") and metadata.get("archive_generation_id") != record.get("archive_generation_id"):
                    continue
                if record.get("archive_job_id") and metadata.get("archive_job_id") != record.get("archive_job_id"):
                    continue
                proof = record.get("cleanup_proof")
                if not isinstance(proof, dict):
                    continue
                current_proof_digest = staging_cleanup.proof_digest(proof)
                if (
                    type(metadata.get("cleanup_schema_version")) is not int
                    or metadata["cleanup_schema_version"] != staging_cleanup.PROOF_VERSION
                    or metadata.get("cleanup_assurance") != staging_cleanup.CLEANUP_PROOF_ASSURANCE
                    or metadata.get("cleanup_media_serial") != cleanup_media_serial
                    or metadata.get("cleanup_proof_digest") != current_proof_digest
                    or metadata.get("archive_generation_id") != record.get("archive_generation_id")
                ):
                    continue
                validation_mode = (
                    "mounted-target"
                    if mounted and cleanup_media_serial == media_serial
                    else "offline-proof"
                )
                if validation_mode == "mounted-target":
                    context = proof_namespace_target_context(proof_namespace, tape_path)
                    proof_valid = staging_cleanup.validate_readback_proof(
                        record,
                        proof,
                        media_serial=cleanup_media_serial,
                        tape_path=tape_path,
                        mount_session_id=media["mount_session_id"],
                        current_proof_namespace=proof_namespace,
                        root_mount_id=context["root_mount_id"],
                        target_mount_id=context["target_mount_id"],
                        mount_root_identity=staging_cleanup.StrictIdentity.from_mapping(context["mount_root_identity"]),
                        target_identity=staging_cleanup.StrictIdentity.from_mapping(context["target_identity"]),
                    )
                else:
                    # An offline authorization can only consume a durable proof
                    # previously issued by a full O_DIRECT readback. Cleanup
                    # never creates or upgrades this proof.
                    proof_valid = staging_cleanup.validate_readback_proof_binding(
                        record,
                        proof,
                        media_serial=cleanup_media_serial,
                        tape_path=tape_path,
                    )
                if not proof_valid:
                    continue
                candidates.append({
                    "name": relative,
                    "size": payload_identity.size,
                    "sha256": digest,
                    "staging_identity": payload_identity.as_dict(),
                    "sidecar_identity": sidecar_identity.as_dict(),
                    "sidecar_sha256": hashlib.sha256(sidecar_payload).hexdigest(),
                    "media_serial": cleanup_media_serial,
                    "tape_path": tape_path,
                    "generation_fingerprint": staging_cleanup.archive_generation_fingerprint(record),
                    "archive_generation_id": record["archive_generation_id"],
                    "proof_digest": current_proof_digest,
                    "proof_version": staging_cleanup.PROOF_VERSION,
                    "proof_assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
                    "mount_session_id": (
                        media["mount_session_id"]
                        if mounted
                        else None
                    ),
                    "validation_mode": validation_mode,
                })
                if len(candidates) > STAGING_CLEANUP_MAX_FILES:
                    raise RuntimeError("可清理文件超过单次安全上限，请分批处理")
            except (FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError, json.JSONDecodeError):
                continue
    return media, candidates


def create_staging_cleanup_preflight(
    session_id: str,
    *,
    allow_trusted_proxy_without_cookie: bool = False,
    batch_workflow_job_id: str | None = None,
) -> dict:
    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        raise RuntimeError(staging_cleanup.CLEANUP_PROOF_DISABLED_REASON)
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
        batch_spec = _batch_cleanup_authority(batch_workflow_job_id)[1] if batch_workflow_job_id else None
        _ensure_no_conflicting_tape_job(ignore_batch_job_id=batch_workflow_job_id,
                                        allow_staging_registration=bool(batch_workflow_job_id))
        current_cleanup = staging_cleanup_job_snapshot()
        if current_cleanup.get("requires_manual_review") is True:
            raise RuntimeError("已有暂存清理事务需要人工复核")
        frozen_cleanup_state = _freeze_staging_cleanup_state_for_admission()
        lock_fd = acquire_operation_lock()
        try:
            with staging_operation_lock(wait_seconds=10 if batch_workflow_job_id else 0) as staging_lease, STAGING_LOCK:
                _converge_safe_pretransaction_cleanup_state_locked(
                    lock_fd,
                    staging_lease,
                    frozen_cleanup_state,
                )
                _ensure_no_conflicting_tape_job(ignore_batch_job_id=batch_workflow_job_id,
                                                allow_staging_registration=bool(batch_workflow_job_id))
                # Mounted-target candidates use the current session's keeper.
                # When LTFS is unmounted every candidate must consume an
                # already durable offline proof and no keeper is created.
                candidate_options = {"allowed_names": _batch_cleanup_allowed_names(batch_workflow_job_id, batch_spec)} if batch_spec else {}
                media, candidates = _staging_cleanup_candidates(create_namespace=True, **candidate_options)
                if batch_spec:
                    candidates = _batch_cleanup_items(batch_workflow_job_id, candidates)
                proof_namespace = (
                    ensure_proof_namespace(media["mount_session_id"], create=False)
                    if media.get("mount_session_id")
                    else None
                )
        finally:
            release_operation_lock(lock_fd)
        if not candidates and not batch_spec:
            raise RuntimeError("当前没有同时满足当前代际完整回读证明和精确身份绑定的暂存副本")
        digest = staging_cleanup.candidate_digest(candidates)
        media_serials = sorted({item["media_serial"] for item in candidates})
        mounted_count = sum(
            item["validation_mode"] == "mounted-target" for item in candidates
        )
        offline_count = len(candidates) - mounted_count
        token = secrets.token_urlsafe(32)
        moment = time.monotonic()
        with STAGING_CLEANUP_PREFLIGHT_LOCK:
            for old, record in list(STAGING_CLEANUP_PREFLIGHTS.items()):
                if record["expires"] <= moment:
                    STAGING_CLEANUP_PREFLIGHTS.pop(old, None)
            while len(STAGING_CLEANUP_PREFLIGHTS) >= 32:
                STAGING_CLEANUP_PREFLIGHTS.pop(next(iter(STAGING_CLEANUP_PREFLIGHTS)))
            STAGING_CLEANUP_PREFLIGHTS[token] = {
                "session_id": str(session_id),
                "batch_workflow_job_id": batch_workflow_job_id,
                "allow_trusted_proxy_without_cookie": bool(
                    allow_trusted_proxy_without_cookie
                ),
                "expires": moment + STAGING_CLEANUP_PREFLIGHT_TTL_SECONDS,
                "runtime_media_serial": media.get("media_serial"),
                "runtime_mount_session_id": media.get("mount_session_id"),
                "media_serials": media_serials,
                "candidate_digest": digest,
                "items": candidates,
                "proof_namespace": proof_namespace,
            }
        return {
            "preflight_token": token,
            "expires_in_seconds": STAGING_CLEANUP_PREFLIGHT_TTL_SECONDS,
            "current_media_serial": media.get("media_serial"),
            "media_serials": media_serials,
            "media_count": len(media_serials),
            "mounted_validation_count": mounted_count,
            "offline_validation_count": offline_count,
            "file_count": len(candidates),
            "retained_files": len(candidate_options["allowed_names"]) - len(candidates) if batch_spec else 0,
            "total_bytes": sum(item["size"] for item in candidates),
            "confirmation_phrase": "确认删除",
            "warning": "只删除飞牛暂存区副本，不修改磁带内容。已挂载的当前磁带文件会再次核对 LTFS 目标；LTFS 未挂载或属于其他磁带时，仅接受此前 O_DIRECT 完整回读签发且与介质序列号、归档代次、路径、SHA-256 和暂存身份精确绑定的持久清理授权。",
        }


def _exact_json_equal(left: object, right: object) -> bool:
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return set(left) == set(right) and all(
            _exact_json_equal(left[key], right[key]) for key in left
        )
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _exact_json_equal(a, b) for a, b in zip(left, right)
        )
    return left == right


def _read_staging_cleanup_state_raw() -> dict:
    with open_regular_file_no_follow(JOBS_DIR, STAGING_CLEANUP_STATE_FILE.name) as opened:
        stream, info = opened
        if info.st_size > MAX_DELETE_STATE_BYTES:
            raise RuntimeError("暂存清理状态超过安全上限")
        payload = stream.read(MAX_DELETE_STATE_BYTES + 1)
    if len(payload) > MAX_DELETE_STATE_BYTES:
        raise RuntimeError("暂存清理状态超过安全上限")
    value = json.loads(payload.decode("utf-8"))
    if not isinstance(value, dict):
        raise RuntimeError("暂存清理状态 schema 无效")
    return value


def _freeze_staging_cleanup_state_for_admission() -> dict | None:
    try:
        return _read_staging_cleanup_state_raw()
    except FileNotFoundError:
        return None
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, RuntimeError) as exc:
        raise RuntimeError("暂存清理状态 authority 无法安全读取") from exc


def _converge_safe_pretransaction_cleanup_state_locked(
    operation_lease: tape_catalog.FileLockLease,
    staging_lease: tape_catalog.FileLockLease,
    frozen_state: dict | None,
) -> dict:
    """Durably clear only an exact, proven pre-transaction false blocker.

    Callers already hold the global start lock plus the operation and staging
    flocks.  The public snapshot deliberately does not write worker authority,
    so this locked admission point is the only place that may turn the old
    empty/no-journal ``manual-review`` failure into a retryable terminal state.
    """
    operation_lease.require_live()
    staging_lease.require_live()
    with STAGING_CLEANUP_SNAPSHOT_LOCK:
        try:
            current_state = _read_staging_cleanup_state_raw()
        except FileNotFoundError:
            current_state = None
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, RuntimeError) as exc:
            raise RuntimeError("暂存清理状态 authority 无法安全读取") from exc
        if not _exact_json_equal(current_state, frozen_state):
            raise RuntimeError("暂存清理状态在锁交接期间发生变化")

        if frozen_state is None:
            if not _safe_empty_staging_cleanup_quarantine(normalize=True):
                raise RuntimeError("暂存清理历史事务未闭合，需要人工复核")
            try:
                _read_staging_cleanup_state_raw()
            except FileNotFoundError:
                pass
            except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, RuntimeError) as exc:
                raise RuntimeError("暂存清理状态在收敛期间发生变化") from exc
            else:
                raise RuntimeError("暂存清理状态在收敛期间发生变化")
            operation_lease.require_live()
            staging_lease.require_live()
            return {"status": "none", "job_id": None, "requires_manual_review": False}

        raw = frozen_state

        is_pretransaction_manual = (
            raw.get("status") == "failed"
            and raw.get("phase") == "manual-review"
            and raw.get("requires_manual_review") is True
        )
        if not is_pretransaction_manual:
            if not _safe_empty_staging_cleanup_quarantine(normalize=True):
                raise RuntimeError("暂存清理历史事务未闭合，需要人工复核")
            operation_lease.require_live()
            staging_lease.require_live()
            return raw

        job_id = raw.get("job_id")
        unit = raw.get("unit")
        created_at = raw.get("created_at")
        launch_nonce = raw.get("launch_nonce")
        try:
            created_moment = datetime.fromisoformat(created_at) if type(created_at) is str else None
        except ValueError:
            created_moment = None
        if (
            type(job_id) is not str
            or not re.fullmatch(r"[A-Za-z0-9._-]{8,80}", job_id)
            or type(unit) is not str
            or unit != f"fnos-tape-staging-cleanup-{job_id.lower()}.service"
            or created_moment is None
            or created_moment.tzinfo is None
            or type(launch_nonce) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", launch_nonce)
            or not _transient_unit_absence_proven(unit)
            or not _staging_cleanup_pretransaction_artifacts_absent(job_id)
            or not _safe_empty_staging_cleanup_quarantine(normalize=True)
        ):
            raise RuntimeError("暂存清理历史事务未闭合，需要人工复核")

        # Normalize may touch only proven-empty private directories.  Re-read
        # the authority after that work and require an exact content CAS before
        # replacing the state.  The start lock and both flocks exclude every
        # legitimate cross-process writer during this comparison/write window.
        try:
            current = _read_staging_cleanup_state_raw()
        except (FileNotFoundError, OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, RuntimeError) as exc:
            raise RuntimeError("暂存清理状态在收敛期间发生变化") from exc
        if not _exact_json_equal(current, raw):
            raise RuntimeError("暂存清理状态在收敛期间发生变化")

        updated = dict(raw)
        updated.update({
            "status": "failed",
            "phase": "startup-validation",
            "requires_manual_review": False,
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "error": "暂存清理在事务启动前失败，未移动或删除暂存文件；可重新预检",
        })
        operation_lease.require_live()
        staging_lease.require_live()
        _write_current_task_state(STAGING_CLEANUP_STATE_FILE, updated)
        try:
            published = _read_staging_cleanup_state_raw()
        except (FileNotFoundError, OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, RuntimeError) as exc:
            raise RuntimeError("暂存清理状态收敛结果无法安全复核") from exc
        if not _exact_json_equal(published, updated):
            raise RuntimeError("暂存清理状态收敛结果发生变化")
        operation_lease.require_live()
        staging_lease.require_live()
        return updated


def _controlled_entry_absent(path: Path) -> bool:
    try:
        parent_fd = tape_catalog._open_directory_no_follow(path.parent)
    except FileNotFoundError:
        return True
    try:
        try:
            os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            return True
        return False
    finally:
        os.close(parent_fd)


def _staging_cleanup_launch_generation_intact(
    expected_state: dict,
    journal_path: Path,
) -> bool:
    try:
        return (
            _exact_json_equal(_read_staging_cleanup_state_raw(), expected_state)
            and _controlled_entry_absent(journal_path)
            and _controlled_entry_absent(
                STAGING_DIR / ".staging-cleanup-quarantine" / expected_state["job_id"]
            )
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, RuntimeError):
        return False


def start_staging_cleanup_job(
    data: dict,
    session_id: str | None,
    *,
    trusted_proxy_without_cookie: bool = False,
    batch_workflow_job_id: str | None = None,
) -> dict:
    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        raise RuntimeError(staging_cleanup.CLEANUP_PROOF_DISABLED_REASON)
    if set(data) != {"confirm", "preflight_token", "confirmation"}:
        raise ValueError("暂存清理执行请求字段无效")
    if data.get("confirm") is not True or data.get("confirmation") != "确认删除":
        raise ValueError("暂存清理确认短语不正确")
    token = str(data.get("preflight_token") or "")
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
        with STAGING_CLEANUP_PREFLIGHT_LOCK:
            preflight = STAGING_CLEANUP_PREFLIGHTS.pop(token, None)
        if not preflight or preflight["expires"] <= time.monotonic():
            raise ValueError("暂存清理预检已失效，请重新预检")
        if preflight.get("batch_workflow_job_id") != batch_workflow_job_id:
            raise ValueError("暂存清理预检与批处理授权不匹配")
        batch_spec = _batch_cleanup_authority(batch_workflow_job_id)[1] if batch_workflow_job_id else None
        session_matches = bool(
            session_id and preflight["session_id"] == str(session_id)
        )
        proxy_fallback_matches = bool(
            not session_id
            and trusted_proxy_without_cookie
            and preflight.get("allow_trusted_proxy_without_cookie") is True
        )
        if not session_matches and not proxy_fallback_matches:
            raise ValueError("暂存清理预检与当前客户端不匹配")
        _ensure_no_conflicting_tape_job(ignore_batch_job_id=batch_workflow_job_id,
                                        allow_staging_registration=bool(batch_workflow_job_id))
        frozen_cleanup_state = _freeze_staging_cleanup_state_for_admission()
        if not STAGING_CLEANUP_WORKER.is_file() or STAGING_CLEANUP_WORKER.is_symlink():
            raise RuntimeError("暂存清理 worker 不存在或不可信")
        lock_fd = acquire_operation_lock()
        try:
            with staging_operation_lock(wait_seconds=10 if batch_workflow_job_id else 0) as staging_lease, STAGING_LOCK:
                _converge_safe_pretransaction_cleanup_state_locked(
                    lock_fd,
                    staging_lease,
                    frozen_cleanup_state,
                )
                _ensure_no_conflicting_tape_job(ignore_batch_job_id=batch_workflow_job_id,
                                                allow_staging_registration=bool(batch_workflow_job_id))
                candidate_options = {"allowed_names": _batch_cleanup_allowed_names(batch_workflow_job_id, batch_spec)} if batch_spec else {}
                media, current_items = _staging_cleanup_candidates(**candidate_options)
                if batch_spec:
                    current_items = _batch_cleanup_items(batch_workflow_job_id, current_items)
                if not current_items:
                    raise RuntimeError("当前没有获得本次清理授权的暂存副本")
                current_namespace = (
                    ensure_proof_namespace(media["mount_session_id"], create=False)
                    if media.get("mount_session_id")
                    else None
                )
                current_digest = staging_cleanup.candidate_digest(current_items)
                if media.get("media_serial") != preflight["runtime_media_serial"]:
                    raise RuntimeError("物理介质已更换，拒绝清理暂存副本")
                if media.get("mount_session_id") != preflight["runtime_mount_session_id"]:
                    raise RuntimeError("LTFS 挂载状态已变化，请重新预检")
                if sorted({item["media_serial"] for item in current_items}) != preflight["media_serials"]:
                    raise RuntimeError("清理授权介质集合已变化，请重新预检")
                if current_digest != preflight["candidate_digest"] or current_items != preflight["items"]:
                    raise RuntimeError("清理候选在预检后发生变化，请重新预检")
                if current_namespace != preflight["proof_namespace"]:
                    raise RuntimeError("proof namespace 在预检后发生变化，请重新完整回读")
                mounted_validation = any(
                    item["validation_mode"] == "mounted-target"
                    for item in current_items
                )
                namespace_runtime = current_namespace is not None
                if mounted_validation and not namespace_runtime:
                    raise RuntimeError("暂存清理挂载验证上下文不一致")
                offline_runtime = (
                    None
                    if namespace_runtime
                    else _stage_offline_staging_cleanup_runtime()
                )
                job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
                unit = f"fnos-tape-staging-cleanup-{job_id.lower()}"
                launch_nonce = secrets.token_hex(32)
                created = datetime.now().astimezone().isoformat(timespec="seconds")
                journal_path = JOBS_DIR / f"{job_id}.staging-cleanup.journal.json"
                worker_staging_dir = (
                    STAGING_DIR if namespace_runtime else offline_runtime["staging"]
                )
                worker_jobs_dir = (
                    JOBS_DIR if namespace_runtime else offline_runtime["jobs"]
                )
                worker_checksum_dir = (
                    CHECKSUM_DIR if namespace_runtime else offline_runtime["checksums"]
                )
                worker_state_file = worker_jobs_dir / STAGING_CLEANUP_STATE_FILE.name
                worker_journal_path = worker_jobs_dir / journal_path.name
                spec = {
                    "job_id": job_id,
                    "unit": unit + ".service",
                    "created_at": created,
                    "state_file": str(worker_state_file),
                    "journal_file": str(worker_journal_path),
                    "launch_nonce": launch_nonce,
                    "candidate_digest": current_digest,
                    "proof_namespace": current_namespace,
                    "items": current_items,
                }
                JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
                spec_path = JOBS_DIR / f"{job_id}.staging-cleanup.json"
                worker_spec_path = worker_jobs_dir / spec_path.name
                _durable_json_file(spec_path, spec)
                spec_payload = (json.dumps(spec, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
                spec_sha256 = hashlib.sha256(spec_payload).hexdigest()
                state = {
                    "job_id": job_id,
                    "unit": unit + ".service",
                    "launch_nonce": launch_nonce,
                    "status": "queued",
                    "phase": "waiting-for-locks",
                    "created_at": created,
                    "updated_at": created,
                    "total_files": len(current_items),
                    "total_bytes": sum(item["size"] for item in current_items),
                    "completed_files": 0,
                    "processed_bytes": 0,
                    "freed_bytes": 0,
                    "requires_manual_review": False,
                }
                _write_current_task_state(STAGING_CLEANUP_STATE_FILE, state)
                if batch_spec:
                    # Persist the exact child before launch. After a restart we
                    # observe this generation, never adopt or launch a latest job.
                    parent, _ = _batch_cleanup_authority(batch_workflow_job_id)
                    per_file = batch_spec.get("cleanup_mode") == "per-file"
                    _write_batch_workflow_state(
                        batch_workflow_job_id, phase="cleaning", current_stage="cleanup",
                        cleanup_job_id=job_id, cleanup_candidate_digest=current_digest,
                        cleanup_launch_nonce=launch_nonce,
                        cleanup_files=parent.get("cleanup_files", 0) if per_file else len(current_items),
                        cleanup_retained_files=parent.get("cleanup_retained_files", 0) if per_file else len(batch_spec["names"]) - len(current_items),
                        cleanup_current_files=len(current_items),
                        message=f"正在安全清理本批次 {len(current_items)} 个已回读暂存副本",
                    )
                writable = f"{worker_staging_dir} {worker_jobs_dir} {worker_checksum_dir} {OPERATION_LOCK.parent} {STAGING_OPERATION_LOCK.parent}"
                worker_app_dir = APP_DIR if namespace_runtime else offline_runtime["runtime"]
                worker_path = STAGING_CLEANUP_WORKER if namespace_runtime else offline_runtime["worker"]
                command = [
                    "systemd-run", "--unit=" + unit, "--collect",
                    "--property=Type=exec", "--property=NoNewPrivileges=yes",
                    "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
                    "--property=ProtectSystem=strict", "--property=ReadWritePaths=" + writable,
                    "--property=ReadOnlyPaths=" + str(TAPE_MOUNT_DIR),
                    "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
                    "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
                    "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
                    "--property=RestrictAddressFamilies=AF_UNIX",
                    "--property=Nice=10", "--property=IOSchedulingClass=best-effort",
                    "--property=IOSchedulingPriority=7", "--property=TimeoutStopSec=900",
                    "--property=RuntimeMaxSec=172800", "--property=Restart=on-abnormal",
                    "--setenv=TAPE_MONITOR_APP_DIR=" + str(worker_app_dir),
                    "--setenv=TAPE_MONITOR_STAGING_DIR=" + str(worker_staging_dir),
                    "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(worker_jobs_dir),
                    "--setenv=TAPE_MONITOR_STAGING_CLEANUP_STATE=" + str(worker_state_file),
                    "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(worker_checksum_dir),
                    "--setenv=TAPE_MONITOR_LTFS_MOUNT=" + str(TAPE_MOUNT_DIR),
                    "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
                    "--setenv=TAPE_MONITOR_STAGING_OPERATION_LOCK=" + str(STAGING_OPERATION_LOCK),
                    "--setenv=TAPE_MONITOR_LTFS_SERVICE=" + LTFS_SERVICE,
                    "--setenv=TAPE_MONITOR_PROOF_HIDDEN_ROOT=" + str(PROOF_HIDDEN_ROOT),
                    "--setenv=PYTHONDONTWRITEBYTECODE=1",
                    "--working-directory=" + str(worker_app_dir),
                ]
                if namespace_runtime:
                    command.extend([
                        "--property=CapabilityBoundingSet=CAP_SYS_ADMIN CAP_SYS_CHROOT CAP_SETPCAP",
                        "--property=AmbientCapabilities=CAP_SYS_ADMIN CAP_SYS_CHROOT CAP_SETPCAP",
                        "--property=BindsTo=" + current_namespace["unit"],
                        "--property=After=" + current_namespace["unit"],
                        *_mount_namespace_worker_argv(
                            current_namespace["keeper_main_pid"],
                            worker_path,
                            worker_spec_path,
                            spec_sha256,
                        ),
                    ])
                else:
                    command.extend([
                        "--property=CapabilityBoundingSet=",
                        "--property=AmbientCapabilities=",
                        "--property=BindPaths=" + str(STAGING_DIR) + ":" + str(worker_staging_dir),
                        "--property=BindPaths=" + str(JOBS_DIR) + ":" + str(worker_jobs_dir),
                        "--property=BindPaths=" + str(CHECKSUM_DIR) + ":" + str(worker_checksum_dir),
                        "/usr/bin/python3",
                        str(worker_path),
                        str(worker_spec_path),
                        spec_sha256,
                    ])
                started = run(command, timeout=20)
                if not started["ok"]:
                    absence_proven = _transient_unit_absence_proven(unit + ".service")
                    generation_intact = _staging_cleanup_launch_generation_intact(
                        state,
                        journal_path,
                    )
                    if absence_proven and generation_intact:
                        state.update({
                            "status": "failed",
                            "phase": "launch-failed",
                            "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                            "requires_manual_review": False,
                            "error": "启动暂存清理失败，且已证明未进入清理事务",
                        })
                        _write_current_task_state(STAGING_CLEANUP_STATE_FILE, state)
                        raise RuntimeError(state["error"])
                    try:
                        current = _read_staging_cleanup_state_raw()
                    except Exception as exc:
                        raise RuntimeError(
                            "启动暂存清理结果不确定，状态 authority 不可读，已阻止后续任务"
                        ) from exc
                    if current.get("job_id") != job_id:
                        raise RuntimeError(
                            "启动暂存清理结果不确定，状态已切换到其他代次，未覆盖当前 authority"
                        )
                    if (
                        current.get("status") == "passed"
                        and not _staging_cleanup_artifacts_require_manual(job_id)
                    ):
                        return {**current, "launcher": started, "launcher_reconciled": True}
                    if current.get("requires_manual_review") is not True:
                        current.update({
                            "status": "failed",
                            "phase": "launch-uncertain" if generation_intact else "manual-review",
                            "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                            "requires_manual_review": True,
                            "error": "启动暂存清理结果不确定，事务代次或 artifacts 已变化",
                        })
                        _write_current_task_state(STAGING_CLEANUP_STATE_FILE, current)
                    raise RuntimeError("启动暂存清理结果不确定，已阻止后续任务")
                return {**state, "launcher": started}
        finally:
            release_operation_lock(lock_fd)


def _normalize_verify_paths(raw_paths: str | list[str]) -> list[str]:
    values = [raw_paths] if isinstance(raw_paths, str) else raw_paths
    if not isinstance(values, list) or not values:
        raise ValueError("回读校验队列不能为空")
    if len(values) > VERIFY_QUEUE_MAX_FILES:
        raise ValueError(f"单次最多校验 {VERIFY_QUEUE_MAX_FILES} 个文件")
    paths = []
    seen = set()
    total_path_bytes = 0
    for value in values:
        if not isinstance(value, str):
            raise ValueError("回读校验路径必须是字符串")
        tape_path = tape_catalog.safe_tape_path(value)
        if tape_path in seen:
            raise ValueError("回读校验队列包含重复路径")
        seen.add(tape_path)
        total_path_bytes += len(tape_path.encode("utf-8"))
        if total_path_bytes > VERIFY_QUEUE_MAX_PATH_BYTES:
            raise ValueError("回读校验路径总长度超过限制")
        paths.append(tape_path)
    return paths


def pending_full_verify_paths(projection: dict) -> list[str]:
    return [
        record["tape_path"]
        for record in projection.get("files", [])
        if record.get("can_full_verify") is True
        and (
            record.get("full_readback_state") != "passed"
            or (
                record.get("staging_copy_present") is True
                and record.get("staging_cleanup_proof_ready") is not True
            )
        )
    ]


def _verify_worker_launch_command(unit: str, spec_path: Path, spec_sha256: str, proof_namespace: dict, resume_sha256: str | None = None) -> list[str]:
    writable = f"{JOBS_DIR} {CHECKSUM_DIR} {STAGING_DIR} {OPERATION_LOCK.parent} {STAGING_OPERATION_LOCK.parent}"
    return [
        "systemd-run", "--unit=" + unit, "--collect",
        "--property=Type=exec", "--property=NoNewPrivileges=yes",
        "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
        "--property=ProtectSystem=strict", "--property=ReadWritePaths=" + writable,
        "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
        "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
        "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
        "--property=Nice=10", "--property=IOSchedulingClass=best-effort",
        "--property=IOSchedulingPriority=7", "--property=TimeoutStopSec=900",
        "--property=RuntimeMaxSec=172800",
        "--property=CapabilityBoundingSet=CAP_SYS_ADMIN CAP_SYS_CHROOT CAP_SETPCAP",
        "--property=AmbientCapabilities=CAP_SYS_ADMIN CAP_SYS_CHROOT CAP_SETPCAP",
        "--property=RestrictAddressFamilies=AF_UNIX",
        "--property=BindsTo=" + proof_namespace["unit"],
        "--property=After=" + proof_namespace["unit"],
        "--working-directory=" + str(APP_DIR),
        "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
        "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
        "--setenv=TAPE_MONITOR_VERIFY_STATE=" + str(VERIFY_STATE_FILE),
        "--setenv=TAPE_MONITOR_LTFS_MOUNT=" + str(TAPE_MOUNT_DIR),
        "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(CHECKSUM_DIR),
        "--setenv=TAPE_MONITOR_STAGING_DIR=" + str(STAGING_DIR),
        "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
        "--setenv=TAPE_MONITOR_STAGING_OPERATION_LOCK=" + str(STAGING_OPERATION_LOCK),
        "--setenv=TAPE_MONITOR_LTFS_SERVICE=" + LTFS_SERVICE,
        "--setenv=TAPE_MONITOR_PROOF_HIDDEN_ROOT=" + str(PROOF_HIDDEN_ROOT),
        *_mount_namespace_worker_argv(proof_namespace["keeper_main_pid"], VERIFY_WORKER, spec_path, spec_sha256, *([resume_sha256] if resume_sha256 else [])),
    ]


def start_verify_job(
    raw_paths: str | list[str] | None,
    *,
    origin_archive_job_id: str | None = None,
    batch_workflow_job_id: str | None = None,
) -> dict:
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK, operation_lock():
        if origin_archive_job_id is not None:
            if not re.fullmatch(
                r"\d{8}T\d{6}-[0-9a-f]{8}",
                str(origin_archive_job_id or ""),
            ):
                raise ValueError("自动完整回读归档任务标识无效")
            origin = archive_job_snapshot()
            if (
                origin.get("job_id") != origin_archive_job_id
                or origin.get("status") != "running"
                or origin.get("phase") not in ARCHIVE_AUTO_VERIFY_PHASES
                or origin.get("verification_mode") != "full"
            ):
                raise RuntimeError("自动完整回读归档交接状态无效")
        _ensure_no_conflicting_tape_job(
            ignore_archive_job_id=origin_archive_job_id,
            ignore_batch_job_id=batch_workflow_job_id,
            allow_staging_registration=bool(batch_workflow_job_id),
        )
        if not VERIFY_WORKER.is_file() or VERIFY_WORKER.is_symlink():
            raise RuntimeError("回读校验 worker 不存在")
        explicit_paths = None if raw_paths is None else _normalize_verify_paths(raw_paths)
        media = mounted_media_identity()
        batch_authority = _archive_workflow_authority(batch_workflow_job_id, "verify")
        if batch_authority is not None:
            parent, frozen_batch = batch_authority
            if frozen_batch.get("cleanup_mode") == "per-file":
                plan = _per_file_plan(parent, frozen_batch)
                authorized = [plan["items"][parent["verify_queue_completed_files"]]["tape_path"]]
                expected_serial = plan["media_serial"]
            else:
                authorized = _selected_batch_written_paths(parent, frozen_batch)
                expected_serial = frozen_batch["archive_selection"]["media_serial"]
            if explicit_paths != authorized or media.get("media_serial") != expected_serial:
                raise RuntimeError("回读范围或介质与本批次成功写入的文件不一致")
        proof_namespace = ensure_proof_namespace(media["mount_session_id"], create=True)
        if raw_paths is None:
            projection = checksum_area_snapshot(media["media_serial"])
            raw_paths = pending_full_verify_paths(projection)
            if not raw_paths:
                raise RuntimeError("当前磁带没有需要完整回读校验的文件")
        tape_paths = explicit_paths if explicit_paths is not None else _normalize_verify_paths(raw_paths)
        if origin_archive_job_id is not None:
            # Repeat the complete hand-off validation while all tape admission
            # locks are held.  This closes the gap between the orchestrator's
            # preflight and child launch if the mount or any frozen authority
            # changed in between.
            origin = archive_job_snapshot()
            _origin_media, authorized_paths = _archive_auto_verify_paths(origin)
            if tape_paths != authorized_paths:
                raise RuntimeError("自动完整回读路径与归档交接队列不一致")
        staging_references = staging_checksum_references()
        items = []
        deferred_bindings = []
        for tape_path in tape_paths:
            record_path = tape_catalog.media_record_path(media["media_serial"], tape_path, CHECKSUM_DIR)
            record = tape_catalog.read_json(record_path)
            if record and record.get("catalog_state") == "logically-deleted":
                raise RuntimeError(f"文件已从磁带目录逻辑删除，不能启动回读校验：{tape_path}")
            try:
                expected_sha = tape_catalog.safe_sha256((record or {}).get("sha256"), required=False)
            except ValueError:
                expected_sha = None
            staging_reference = staging_references.get(tape_path)
            pending_legacy_recovery = bool(
                isinstance(record, dict)
                and record.get("legacy_orphan_recovered") is True
                and record.get("write_status") == "passed"
                and record.get("readback_status") == "pending"
                and record.get("proof_status") == "pending"
                and record.get("cleanup_proof") is None
            )
            if (
                staging_reference
                and (
                    not staging_cleanup.strict_present_record(record)
                    or pending_legacy_recovery
                )
            ):
                recovered = _recover_legacy_proof_orphan(media, tape_path, staging_reference)
                if recovered is not None:
                    record = recovered
                    # Recovery promoted the exact frozen archive generation.  Do
                    # not fall through to the weaker staging-reference overlay,
                    # which would erase record_type/catalog_state and suppress the
                    # proof generation fingerprint.
                    expected_sha = tape_catalog.safe_sha256(record.get("sha256"))
            reference = None
            if not expected_sha:
                reference = staging_references.get(tape_path)
                if not reference:
                    raise RuntimeError(f"当前介质账本和已登记 staging 中都没有可信 SHA-256：{tape_path}")
                record = {**(record or {}), **reference}
                expected_sha = reference["sha256"]
            availability = mounted_tape_record_status(record)
            if not availability["available"]:
                reason = str(availability.get("reason") or "不可用")
                raise RuntimeError(f"当前磁带文件系统中没有可回读的目标文件：{tape_path}（{reason}）")
            size = int(record.get("size", -1))
            if size < 0:
                raise RuntimeError(f"回读目标缺少可信文件大小：{tape_path}")
            if size == 0:
                raise ValueError("O_DIRECT 完整回读不支持零字节文件")
            generation_fingerprint = None
            if staging_cleanup.strict_present_record(record):
                try:
                    generation_fingerprint = staging_cleanup.archive_generation_fingerprint(record)
                except ValueError:
                    generation_fingerprint = None
            cleanup_binding = (
                freeze_staging_cleanup_binding(staging_reference, record)
                if (
                    generation_fingerprint is not None
                    and staging_reference_matches_record(staging_reference, record)
                )
                else None
            )
            cleanup_binding_required = cleanup_binding is not None
            items.append({
                "tape_path": tape_path,
                "size": size,
                "sha256": expected_sha,
                "generation_fingerprint": generation_fingerprint,
                "cleanup_binding_required": cleanup_binding_required,
                "cleanup_binding": cleanup_binding,
            })
            if reference:
                deferred_bindings.append((tape_path, record, expected_sha))

        if batch_authority is not None:
            expected = ({item["tape_path"]: item for item in plan["items"]}
                        if frozen_batch.get("cleanup_mode") == "per-file" else
                        {"Archive/" + item["path"]: item for item in frozen_batch["archive_selection"]["file_specs"]})
            if any(item["size"] != expected[item["tape_path"]]["size"]
                   or item["sha256"] != expected[item["tape_path"]]["sha256"]
                   or (frozen_batch.get("cleanup_mode") == "per-file" and item["generation_fingerprint"] != expected[item["tape_path"]]["generation_fingerprint"])
                   for item in items):
                raise RuntimeError("回读目标与本批次冻结的内容身份不一致")
        for tape_path, record, expected_sha in deferred_bindings:
            tape_catalog.record_media_file(
                media,
                {
                    **record,
                    "sha256": expected_sha,
                    "catalog_state": "present",
                    "present_on_last_sync": True,
                    "last_seen_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                    "expected_sha_source": "staging-registration",
                    "binding_note": "当前 LTFS 路径存在；期望 SHA-256 来自同路径已登记 staging 文件",
                },
                CHECKSUM_DIR,
            )
        operation_lock_parent = OPERATION_LOCK.parent
        operation_lock_parent.mkdir(parents=True, exist_ok=True, mode=0o750)
        if operation_lock_parent.is_symlink() or not operation_lock_parent.is_dir():
            raise RuntimeError("磁带操作锁目录不可信")
        writable = f"{JOBS_DIR} {CHECKSUM_DIR} {STAGING_DIR} {operation_lock_parent} {STAGING_OPERATION_LOCK.parent}"
        first = items[0]
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-verify-{job_id.lower()}"
        created = datetime.now().astimezone().isoformat(timespec="seconds")
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": created,
            "state_file": str(VERIFY_STATE_FILE),
            "media_serial": media["media_serial"],
            "mount_session_id": media["mount_session_id"],
            "proof_namespace": proof_namespace,
            "readback_io_mode": "o_direct",
            "items": items,
        }
        if origin_archive_job_id is not None:
            spec["origin_archive_job_id"] = origin_archive_job_id
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.verify.json"
        _durable_json_file(spec_path, spec)
        spec_sha256 = hashlib.sha256(
            (json.dumps(spec, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        ).hexdigest()
        state = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": created,
            "updated_at": created,
            "status": "queued",
            "phase": "queued",
            "media_serial": media["media_serial"],
            "tape_path": first["tape_path"],
            "current_index": 1,
            "current_bytes": 0,
            "current_size": first["size"],
            "processed_bytes": 0,
            "total_bytes": sum(item["size"] for item in items),
            "total_files": len(items),
            "completed_files": 0,
            "passed_files": 0,
            "failed_files": 0,
            "spec_sha256": spec_sha256,
            "readback_io_mode": "o_direct",
        }
        if origin_archive_job_id is not None:
            state["origin_archive_job_id"] = origin_archive_job_id
        _write_current_task_state(VERIFY_STATE_FILE, state)
        _bind_archive_workflow_child(batch_workflow_job_id, "verify", job_id)
        command = _verify_worker_launch_command(unit, spec_path, spec_sha256, proof_namespace)
        started = run(command, timeout=20)
        if not started["ok"]:
            try:
                observed = _read_trusted_json_file(VERIFY_STATE_FILE)
            except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
                observed = None
            expected_unit = unit + ".service"
            worker_advanced = bool(
                isinstance(observed, dict)
                and observed.get("job_id") == job_id
                and observed.get("unit") == expected_unit
                and observed.get("status") in {"queued", "running", "passed", "failed"}
                and type(observed.get("phase")) is str
                and type(observed.get("started_at")) is str
                and bool(observed.get("started_at"))
                and observed.get("media_serial") == media["media_serial"]
                and observed.get("readback_io_mode") == "o_direct"
                and observed.get("origin_archive_job_id") == origin_archive_job_id
                and type(observed.get("results")) is list
            )
            observed_is_initial = bool(
                isinstance(observed, dict)
                and observed.get("job_id") == job_id
                and observed.get("unit") == expected_unit
                and observed.get("status") == "queued"
                and observed.get("phase") == "queued"
                and observed.get("spec_sha256") == spec_sha256
                and "started_at" not in observed
                and "results" not in observed
            )
            if worker_advanced:
                state = observed
            elif observed_is_initial and _transient_unit_absence_proven(expected_unit):
                state.update({
                    "status": "failed",
                    "phase": "launch-failed",
                    "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                    "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                    "requires_manual_review": False,
                    "error": "启动回读校验失败，且已证明 worker 未启动",
                })
                _write_current_task_state(VERIFY_STATE_FILE, state)
                raise RuntimeError(state["error"])
            elif observed_is_initial:
                # A timed-out/ambiguous systemd-run may still have created the
                # exact unit. Preserve one non-terminal child identity until
                # unit+lock evidence converges; never launch a replacement.
                state.update({
                    "status": "queued",
                    "phase": "launch-uncertain",
                    "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                    "requires_manual_review": False,
                    "message": "回读校验启动结果待 systemd 与操作锁确认",
                })
                state.pop("failed_at", None)
                state.pop("error", None)
                _write_current_task_state(VERIFY_STATE_FILE, state)
        return {**state, "launcher": started}


def _archive_state_file(job_id: str) -> Path:
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", str(job_id or "")):
        raise ValueError("归档任务标识无效")
    return JOBS_DIR / f"{job_id}.state.json"


def _stable_json_sha256(value: object) -> str:
    return hashlib.sha256(
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()


def _ensure_manual_review_resolution_idle(job_id: str, *, release_only: bool = False) -> None:
    archive = archive_job_snapshot()
    if (
        archive.get("job_id") != job_id
        or archive.get("status") != "failed"
        or archive.get("requires_manual_review") is not True
    ):
        raise RuntimeError("待复核归档任务已变化，请刷新页面")
    other_jobs = (
        reload_job_snapshot(),
        eject_job_snapshot(),
        maintenance_job_snapshot(),
        format_job_snapshot(),
        verify_job_snapshot(),
        delete_job_snapshot(),
        register_job_snapshot(),
        import_job_snapshot(),
        staging_cleanup_job_snapshot(),
    )
    if any(
        job.get("status") in {"queued", "running"}
        or (not release_only and job.get("requires_manual_review") is True)
        for job in other_jobs
    ):
        raise RuntimeError("存在其他运行中或待人工复核的任务")
    if MAINTENANCE_FLAG.exists():
        raise RuntimeError("设备处于维护模式")
    if release_only:
        # A failed queue can be reviewed after its failed child. A live queue
        # must not race this explicit abandonment of that child.
        if batch_job_snapshot().get("status") in {"queued", "running"}:
            raise RuntimeError("批处理队列仍在运行，请等待队列停止后复核")
        if playback_activity_snapshot().get("active"):
            raise RuntimeError("播放或缓存任务仍在运行，请先停止后复核")
        for path in JOBS_DIR.iterdir():
            if not ARCHIVE_STATE_NAME_RE.fullmatch(path.name):
                continue
            other = _read_trusted_json_file(path)
            if other.get("job_id") != job_id and other.get("status") in {"queued", "running"}:
                raise RuntimeError("其他归档任务仍在运行，请稍后复核")


def _strict_archive_release_review(job_id: str) -> tuple[dict, dict, dict]:
    """Release a stopped failed job without making any claims about tape data.

    Deliberately never traverse LTFS, require its old mount session, remove a
    partial file, or issue a SCSI command. Faulted/unmounted media must not
    prevent the operator from ending a dead task and using safe eject.
    """
    state = _read_trusted_json_file(_archive_state_file(job_id))
    spec = _trusted_archive_spec(job_id)
    if not (
        state.get("job_id") == job_id
        and state.get("unit") == spec["unit"]
        and state.get("status") == "failed"
        and state.get("requires_manual_review") is True
        and state.get("requested_files") == spec["files"]
        and state.get("verification_mode") == spec["verification_mode"]
        and state.get("media_serial") == spec["media"].get("media_serial")
        and type(state.get("results")) is list
        and type(state.get("completed_files")) is int
        and 0 <= state["completed_files"] <= len(spec["files"])
    ):
        raise RuntimeError("待解除任务与冻结归档记录不一致，未修改任务")
    if not _transient_unit_absence_proven(spec["unit"]):
        raise RuntimeError("原归档进程尚未确认退出，不能解除占用")
    verify_id = state.get("verify_job_id")
    if verify_id:
        _archive_state_file(verify_id)  # Validate before constructing a unit name.
        if not _transient_unit_absence_proven(f"fnos-tape-verify-{verify_id.lower()}.service"):
            raise RuntimeError("关联回读进程尚未确认退出，不能解除占用")
    evidence = {
        "kind": "archive",
        "job_id": job_id,
        "media_serial": state["media_serial"],
        "resolution": "release-failed-task",
        "total_files": len(spec["files"]),
        "recorded_completed_files": state["completed_files"],
        "failed_phase": state.get("failed_phase") or state.get("phase"),
        "failure": _public_job_text(state.get("error"), fallback="详见任务日志中的原始错误"),
        "media_result": "unverified",
        "worker_exit_confirmed": True,
        "state_sha256": _stable_json_sha256(state),
        "spec_sha256": _stable_json_sha256(spec),
    }
    return state, spec, evidence


def _ensure_batch_manual_review_resolution_idle(job_id: str) -> None:
    batch = batch_job_snapshot()
    if (
        batch.get("job_id") != job_id
        or batch.get("status") != "failed"
        or batch.get("phase") != "failed"
        or batch.get("requires_manual_review") is not True
    ):
        raise RuntimeError("待复核批处理队列已变化，请刷新页面")
    other_jobs = (
        archive_job_snapshot(),
        eject_job_snapshot(),
        maintenance_job_snapshot(),
        format_job_snapshot(),
        verify_job_snapshot(),
        delete_job_snapshot(),
        register_job_snapshot(),
        import_job_snapshot(),
        staging_cleanup_job_snapshot(),
    )
    if any(
        job.get("status") in {"queued", "running"}
        or job.get("requires_manual_review") is True
        for job in other_jobs
    ):
        raise RuntimeError("存在其他运行中或待人工复核的任务")
    for field, unit_prefix in (
        ("register_job_id", "fnos-tape-register-"),
        ("archive_job_id", "fnos-tape-archive-"),
        ("verify_job_id", "fnos-tape-verify-"),
        ("eject_job_id", "fnos-tape-eject-"),
    ):
        child_job_id = batch.get(field)
        if child_job_id and not _transient_unit_absence_proven(
            f"{unit_prefix}{child_job_id.lower()}.service"
        ):
            raise RuntimeError("批处理子任务尚未确认完全退出，请稍后重试")
    if MAINTENANCE_FLAG.exists():
        raise RuntimeError("设备处于维护模式")


def _archive_review_staging_authority(relative: str, frozen: dict) -> tuple[dict, object]:
    try:
        with open_regular_file_no_follow(STAGING_DIR, relative) as opened:
            payload_info = opened[1]
            payload_identity = staging_cleanup.StrictIdentity.from_stat(payload_info)
        with open_staging_sidecar_no_follow(STAGING_DIR, relative) as opened:
            sidecar_payload = opened[0].read(MAX_DELETE_STATE_BYTES + 1)
            sidecar_identity = staging_cleanup.StrictIdentity.from_stat(opened[1])
    except (FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError) as exc:
        raise RuntimeError("归档复核所需的暂存文件或登记信息缺失、不可信") from exc
    if (
        not payload_identity.regular_single_link()
        or not sidecar_identity.regular_single_link()
        or len(sidecar_payload) > MAX_DELETE_STATE_BYTES
        or (
            payload_identity.dev,
            payload_identity.ino,
            payload_identity.size,
            payload_identity.mtime_ns,
        ) != (
            frozen["stat_dev"],
            frozen["stat_ino"],
            frozen["size"],
            frozen["stat_mtime_ns"],
        )
    ):
        raise RuntimeError("归档复核所需的暂存文件身份已变化")
    try:
        metadata = json.loads(sidecar_payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("归档复核所需的暂存登记信息已损坏") from exc
    if (
        type(metadata) is not dict
        or not metadata_matches_stat(metadata, payload_info)
        or metadata.get("size") != frozen["size"]
        or str(metadata.get("sha256") or "").lower() != frozen["sha256"]
    ):
        raise RuntimeError("归档复核所需的暂存登记信息与冻结任务不一致")
    return metadata, payload_identity


def _archive_review_target_absent(tape_path: str) -> None:
    try:
        with open_regular_file_no_follow(TAPE_MOUNT_DIR, tape_path):
            pass
    except (FileNotFoundError, NotADirectoryError):
        return
    except (OSError, TypeError, ValueError) as exc:
        raise RuntimeError("无法安全确认未完成的磁带目标是否残留") from exc
    raise RuntimeError("未完成的磁带目标仍然存在，不能解除人工复核")


def _strict_archive_verified_capacity_review(
    job_id: str,
    state: dict,
    spec: dict,
) -> tuple[dict, dict, dict]:
    results = state.get("results")
    completed = len(results) if type(results) is list else -1
    total_files = len(spec["files"])
    expected_unwritten_bytes = sum(
        item["size"] for item in spec["file_specs"][completed:]
    ) if 0 <= completed <= total_files else -1
    expected_verified_bytes = sum(
        item["size"] for item in spec["file_specs"][:completed]
    ) if 0 <= completed <= total_files else -1
    expected_proof = (
        "passed"
        if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
        else "not-authorized"
    )
    if not (
        state.get("job_id") == job_id
        and state.get("unit") == spec["unit"]
        and state.get("status") == "failed"
        and state.get("phase") == "capacity-exhausted-manual-review"
        and state.get("requires_manual_review") is True
        and state.get("needs_recovery") is False
        and state.get("capacity_exhausted") is True
        and state.get("failed_phase") == "writing"
        and state.get("write_status") == "failed"
        and state.get("readback_status") == "passed"
        and state.get("proof_status") == expected_proof
        and state.get("full_readback_verified") is True
        and state.get("verified_written_files") is True
        and state.get("verified") is False
        and state.get("pending_auto_verify") is False
        and state.get("mutation_started") is False
        and state.get("mutation_target") is None
        and state.get("requested_files") == spec["files"]
        and state.get("verification_mode") == spec["verification_mode"] == "full"
        and state.get("media_serial") == spec["media"].get("media_serial")
        and 0 < completed < total_files
        and state.get("completed_files") == completed
        and state.get("total_files") == total_files
        and state.get("verify_target_files") == completed
        and state.get("verified_files") == completed
        and state.get("verified_bytes") == expected_verified_bytes
        and state.get("passed_files") == completed
        and state.get("failed_files") == 0
        and state.get("unwritten_files") == total_files - completed
        and state.get("unwritten_bytes") == expected_unwritten_bytes
        and state.get("skipped_files") == total_files - completed
        and state.get("capacity_failed_index") == completed + 1
        and state.get("capacity_failed_file") == spec["files"][completed]
        and type(state.get("capacity_partial_bytes")) is int
        and 0 <= state["capacity_partial_bytes"] <= spec["file_specs"][completed]["size"]
        and type(state.get("capacity_error")) is str
        and "[Errno 28]" in state["capacity_error"]
        and "No space left on device" in state["capacity_error"]
        and type(state.get("verification_completed_at")) is str
        and state["verification_completed_at"]
        and re.fullmatch(
            r"\d{8}T\d{6}-[0-9a-f]{8}",
            str(state.get("verify_job_id") or ""),
        )
    ):
        raise RuntimeError("写满后已校验的人工复核状态不可信")
    if not _transient_unit_absence_proven(spec["unit"]):
        raise RuntimeError("无法证明原归档 worker 已完全退出")

    media = mounted_media_identity()
    frozen_media = spec["media"]
    try:
        frozen_guard = staging_cleanup.strict_mount_session_guard(
            frozen_media.get("mount_session_guard")
        )
        current_guard = staging_cleanup.strict_mount_session_guard(
            media.get("mount_session_guard")
        )
    except (TypeError, ValueError) as exc:
        raise RuntimeError("归档复核无法确认 LTFS 挂载会话身份") from exc
    if (
        media.get("media_serial") != frozen_media.get("media_serial")
        or media.get("mount_session_id") != frozen_media.get("mount_session_id")
        or current_guard != frozen_guard
    ):
        raise RuntimeError("当前不是原物理磁带或原 LTFS 挂载会话")

    partial_root = ARCHIVE_ROOT_DIR / ".hermes-partials" / job_id
    try:
        os.lstat(partial_root)
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise RuntimeError("无法确认 LTFS 临时写入目录状态") from exc
    else:
        raise RuntimeError("LTFS 临时写入目录仍然存在，不能解除人工复核")

    cleanup_fields = (
        "cleanup_schema_version", "cleanup_assurance", "cleanup_proof_digest",
        "cleanup_media_serial", "cleanup_proof",
    )
    for index, (relative, frozen) in enumerate(
        zip(spec["files"], spec["file_specs"]), 1
    ):
        tape_path = f"Archive/{relative}"
        generation_id = f"{job_id}:{index}"
        metadata, _payload_identity = _archive_review_staging_authority(relative, frozen)
        record_path = tape_catalog.media_record_path(
            media["media_serial"], tape_path, CHECKSUM_DIR
        )
        try:
            record = tape_catalog.read_json(record_path)
        except (
            OSError, RuntimeError, TypeError, ValueError,
            UnicodeDecodeError, json.JSONDecodeError,
        ) as exc:
            raise RuntimeError("归档复核无法安全读取磁带 catalog") from exc
        if index <= completed:
            result = results[index - 1]
            if type(result) is not dict or any(
                result.get(key) != expected for key, expected in (
                    ("media_serial", media["media_serial"]),
                    ("tape_path", tape_path),
                    ("size", frozen["size"]),
                    ("sha256", frozen["sha256"]),
                    ("archive_job_id", job_id),
                    ("archive_generation_id", generation_id),
                    ("write_status", "passed"),
                    ("readback_status", "passed"),
                    ("proof_status", expected_proof),
                    ("quick_verified", True),
                    ("full_readback_verified", True),
                    ("verified", True),
                    ("readback_io_mode", "o_direct"),
                    ("physical_media_read_verified", False),
                    ("readback_sha256", frozen["sha256"]),
                )
            ):
                raise RuntimeError("已校验文件的归档结果与冻结任务不一致")
            try:
                with open_regular_file_no_follow(TAPE_MOUNT_DIR, tape_path) as opened:
                    target_identity = staging_cleanup.StrictIdentity.from_stat(opened[1])
            except (
                FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError,
            ) as exc:
                raise RuntimeError("已校验文件在当前磁带上缺失或不可信") from exc
            if (
                not target_identity.regular_single_link()
                or target_identity.size != frozen["size"]
                or not staging_cleanup.strict_present_record(record)
                or any(record.get(key) != expected for key, expected in (
                    ("media_serial", media["media_serial"]),
                    ("tape_path", tape_path),
                    ("size", frozen["size"]),
                    ("sha256", frozen["sha256"]),
                    ("archive_job_id", job_id),
                    ("archive_generation_id", generation_id),
                    ("write_status", "passed"),
                    ("readback_status", "passed"),
                    ("proof_status", expected_proof),
                    ("full_readback_verified", True),
                    ("verified", True),
                    ("readback_io_mode", "o_direct"),
                    ("physical_media_read_verified", False),
                    ("readback_sha256", frozen["sha256"]),
                ))
                or any(metadata.get(key) != expected for key, expected in (
                    ("state", "archived"),
                    ("tape_path", tape_path),
                    ("archive_job_id", job_id),
                    ("archive_generation_id", generation_id),
                    ("write_status", "passed"),
                    ("readback_status", "passed"),
                    ("proof_status", expected_proof),
                    ("full_readback_verified", True),
                    ("verified", True),
                    ("readback_io_mode", "o_direct"),
                    ("physical_media_read_verified", False),
                    ("readback_sha256", frozen["sha256"]),
                ))
            ):
                raise RuntimeError("已校验文件、catalog 或暂存登记的代际不一致")
            if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
                proof = record.get("cleanup_proof")
                if (
                    type(proof) is not dict
                    or not staging_cleanup.validate_readback_proof_binding(
                        record,
                        proof,
                        media_serial=media["media_serial"],
                        tape_path=tape_path,
                    )
                    or metadata.get("cleanup_schema_version")
                    != staging_cleanup.PROOF_VERSION
                    or metadata.get("cleanup_assurance")
                    != staging_cleanup.CLEANUP_PROOF_ASSURANCE
                    or metadata.get("cleanup_media_serial") != media["media_serial"]
                    or metadata.get("cleanup_proof_digest")
                    != staging_cleanup.proof_digest(proof)
                ):
                    raise RuntimeError("已校验文件的清理证明绑定无效")
            elif any(record.get(key) not in {None, ""} for key in cleanup_fields) \
                    or any(metadata.get(key) not in {None, ""} for key in cleanup_fields):
                raise RuntimeError("未授权模式下出现了意外的清理证明")
        else:
            _archive_review_target_absent(tape_path)
            if record:
                raise RuntimeError("未写入文件出现磁带 catalog 记录，不能自动解除")
            if (
                metadata.get("state") != "staged"
                or any(metadata.get(key) not in {None, ""} for key in (
                    "tape_path", "archive_job_id", "archive_generation_id",
                    *cleanup_fields,
                ))
            ):
                raise RuntimeError("未写入文件的暂存登记状态不再是原始待写入状态")

    usage = shutil.disk_usage(TAPE_MOUNT_DIR)
    evidence = {
        "kind": "archive",
        "job_id": job_id,
        "media_serial": media["media_serial"],
        "mount_session_id": media["mount_session_id"],
        "resolution": "capacity-exhausted-after-verified-prefix",
        "completed_files": completed,
        "completed_bytes": expected_verified_bytes,
        "verified_files": completed,
        "verified_bytes": expected_verified_bytes,
        "pending_files": total_files - completed,
        "pending_bytes": expected_unwritten_bytes,
        "failed_file": spec["files"][completed],
        "discarded_partial_bytes": state["capacity_partial_bytes"],
        "capacity_free_bytes": usage.free,
        "requires_full_readback": False,
        "verification_completed": True,
        "verification_result": "passed",
        "verification_completed_at": state["verification_completed_at"],
        "verify_job_id": state["verify_job_id"],
        "state_sha256": _stable_json_sha256(state),
        "spec_sha256": _stable_json_sha256(spec),
    }
    return state, spec, evidence


def _strict_archive_capacity_review(job_id: str) -> tuple[dict, dict, dict]:
    state_path = _archive_state_file(job_id)
    try:
        state = _read_trusted_json_file(state_path)
        spec = _trusted_archive_spec(job_id)
    except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("待复核归档任务的 state 或冻结 spec 缺失、不可信") from exc
    if state.get("phase") == "capacity-exhausted-manual-review":
        return _strict_archive_verified_capacity_review(job_id, state, spec)
    results = state.get("results")
    completed = len(results) if type(results) is list else -1
    if not (
        state.get("job_id") == job_id
        and state.get("unit") == spec["unit"]
        and state.get("status") == "failed"
        and state.get("phase") == "recovery-manual-review"
        and state.get("requires_manual_review") is True
        and state.get("needs_recovery") is True
        and state.get("failed_phase") == "writing"
        and state.get("write_status") == "failed"
        and state.get("mutation_started") is True
        and "recovery_attempt" not in state
        and type(state.get("error")) is str
        and "[Errno 28]" in state["error"]
        and "No space left on device" in state["error"]
        and state.get("requested_files") == spec["files"]
        and state.get("verification_mode") == spec["verification_mode"]
        and state.get("media_serial") == spec["media"].get("media_serial")
        and 0 <= completed < len(spec["files"])
        and state.get("completed_files") == completed
        and state.get("total_files") == len(spec["files"])
        and state.get("current_index") == completed + 1
        and state.get("current_file") == spec["files"][completed]
        and state.get("current_size") == spec["file_specs"][completed]["size"]
        and type(state.get("current_bytes")) is int
        and 0 <= state["current_bytes"] < state["current_size"]
        and state.get("mutation_target") == f"Archive/{spec['files'][completed]}"
    ):
        raise RuntimeError("当前人工复核状态不是可自动确认的磁带容量耗尽场景")
    if not _transient_unit_absence_proven(spec["unit"]):
        raise RuntimeError("无法证明原归档 worker 已完全退出")

    media = mounted_media_identity()
    frozen_media = spec["media"]
    try:
        frozen_guard = staging_cleanup.strict_mount_session_guard(
            frozen_media.get("mount_session_guard")
        )
        current_guard = staging_cleanup.strict_mount_session_guard(
            media.get("mount_session_guard")
        )
    except (TypeError, ValueError) as exc:
        raise RuntimeError("归档复核无法确认 LTFS 挂载会话身份") from exc
    if (
        media.get("media_serial") != frozen_media.get("media_serial")
        or media.get("mount_session_id") != frozen_media.get("mount_session_id")
        or current_guard != frozen_guard
    ):
        raise RuntimeError("当前不是原物理磁带或原 LTFS 挂载会话")

    partial_root = ARCHIVE_ROOT_DIR / ".hermes-partials" / job_id
    try:
        os.lstat(partial_root)
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise RuntimeError("无法确认 LTFS 临时写入目录状态") from exc
    else:
        raise RuntimeError("LTFS 临时写入目录仍然存在，不能解除人工复核")

    completed_bytes = 0
    pending_bytes = 0
    expected_readback = "pending" if spec["verification_mode"] == "full" else "not-requested"
    expected_proof = expected_readback
    for index, (relative, frozen) in enumerate(zip(spec["files"], spec["file_specs"]), 1):
        tape_path = f"Archive/{relative}"
        generation_id = f"{job_id}:{index}"
        metadata, _payload_identity = _archive_review_staging_authority(relative, frozen)
        record_path = tape_catalog.media_record_path(media["media_serial"], tape_path, CHECKSUM_DIR)
        try:
            record = tape_catalog.read_json(record_path)
        except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("归档复核无法安全读取磁带 catalog") from exc
        cleanup_fields = (
            "cleanup_schema_version", "cleanup_assurance", "cleanup_proof_digest",
            "cleanup_media_serial", "cleanup_proof",
        )
        if index <= completed:
            result = results[index - 1]
            if type(result) is not dict or any(result.get(key) != expected for key, expected in (
                ("media_serial", media["media_serial"]),
                ("tape_path", tape_path),
                ("size", frozen["size"]),
                ("sha256", frozen["sha256"]),
                ("archive_job_id", job_id),
                ("archive_generation_id", generation_id),
                ("write_status", "passed"),
                ("readback_status", expected_readback),
                ("proof_status", expected_proof),
                ("quick_verified", True),
                ("full_readback_verified", False),
                ("verified", False),
            )):
                raise RuntimeError("已完成文件的归档 state 与冻结任务不一致")
            try:
                with open_regular_file_no_follow(TAPE_MOUNT_DIR, tape_path) as opened:
                    target_identity = staging_cleanup.StrictIdentity.from_stat(opened[1])
            except (FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError) as exc:
                raise RuntimeError("已完成文件在当前磁带上缺失或不可信") from exc
            if (
                not target_identity.regular_single_link()
                or target_identity.size != frozen["size"]
                or result.get("stat_size") != target_identity.size
                or result.get("stat_mtime_ns") != target_identity.mtime_ns
                or not staging_cleanup.strict_present_record(record)
                or any(record.get(key) != expected for key, expected in (
                    ("media_serial", media["media_serial"]),
                    ("tape_path", tape_path),
                    ("size", frozen["size"]),
                    ("sha256", frozen["sha256"]),
                    ("archive_job_id", job_id),
                    ("archive_generation_id", generation_id),
                    ("write_status", "passed"),
                    ("readback_status", expected_readback),
                    ("proof_status", expected_proof),
                    ("quick_verified", True),
                    ("full_readback_verified", False),
                    ("verified", False),
                ))
                or any(record.get(key) not in {None, ""} for key in cleanup_fields)
                or any(metadata.get(key) != expected for key, expected in (
                    ("state", "archived"),
                    ("tape_path", tape_path),
                    ("archive_job_id", job_id),
                    ("archive_generation_id", generation_id),
                    ("write_status", "passed"),
                    ("readback_status", expected_readback),
                    ("proof_status", expected_proof),
                    ("quick_verified", True),
                    ("full_readback_verified", False),
                    ("verified", False),
                ))
                or any(metadata.get(key) not in {None, ""} for key in cleanup_fields)
            ):
                raise RuntimeError("已完成文件、catalog 或暂存登记的归档代际不一致")
            completed_bytes += frozen["size"]
        else:
            _archive_review_target_absent(tape_path)
            if record:
                raise RuntimeError("未完成文件已存在磁带 catalog 记录，不能自动解除")
            if (
                metadata.get("state") != "staged"
                or any(metadata.get(key) not in {None, ""} for key in (
                    "tape_path", "archive_job_id", "archive_generation_id",
                    *cleanup_fields,
                ))
            ):
                raise RuntimeError("未完成文件的暂存登记状态不再是原始待写入状态")
            pending_bytes += frozen["size"]

    usage = shutil.disk_usage(TAPE_MOUNT_DIR)
    remaining_current_bytes = state["current_size"] - state["current_bytes"]
    if usage.free >= remaining_current_bytes:
        raise RuntimeError("当前 LTFS 容量状态与写满错误不一致，不能自动解除")
    evidence = {
        "kind": "archive",
        "job_id": job_id,
        "media_serial": media["media_serial"],
        "mount_session_id": media["mount_session_id"],
        "resolution": "capacity-exhausted-partial-absent",
        "completed_files": completed,
        "completed_bytes": completed_bytes,
        "pending_files": len(spec["files"]) - completed,
        "pending_bytes": pending_bytes,
        "failed_file": spec["files"][completed],
        "discarded_partial_bytes": state["current_bytes"],
        "capacity_free_bytes": usage.free,
        "requires_full_readback": bool(
            spec["verification_mode"] == "full" and completed > 0
        ),
        "state_sha256": _stable_json_sha256(state),
        "spec_sha256": _stable_json_sha256(spec),
    }
    return state, spec, evidence


def _strict_batch_manual_review(job_id: str) -> tuple[dict, dict, dict]:
    state = batch_job_snapshot()
    if (
        state.get("job_id") != job_id
        or state.get("status") != "failed"
        or state.get("phase") != "failed"
        or state.get("requires_manual_review") is not True
        or type(state.get("error")) is not str
        or not state["error"]
    ):
        raise RuntimeError("当前批处理队列不是可确认解除的人工复核状态")
    try:
        spec = _trusted_batch_workflow_spec(job_id)
    except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("待复核批处理队列的冻结 spec 缺失、不可信") from exc
    if (
        state.get("created_at") != spec["created_at"]
        or state.get("total_files") != len(spec["names"])
        or state.get("write_requested") is not spec["options"]["write"]
        or state.get("verify_requested") is not spec["options"]["verify"]
        or state.get("eject_requested") is not spec["options"]["eject"]
        or state.get("cleanup_requested", False) is not spec["options"].get("cleanup", False)
        or state.get("workflow_kind", "register") != spec.get("workflow_kind", "register")
    ):
        raise RuntimeError("批处理队列状态与冻结 spec 不一致")

    stage_labels = {
        "register": "登记",
        "write": "写入",
        "verify": "回读校验",
        "cleanup": "自动清理暂存",
        "eject": "退带",
        "completed": "收尾",
    }
    requested_stages = [] if spec.get("workflow_kind") == "archive" else ["register"]
    requested_stages.extend(
        stage
        for stage, option in (
            ("write", "write"),
            ("verify", "verify"),
            ("cleanup", "cleanup"),
            ("eject", "eject"),
        )
        if spec["options"].get(option, False)
    )
    completed_stages = list(state["completed_stages"])
    if any(stage not in requested_stages for stage in completed_stages):
        raise RuntimeError("批处理队列已完成阶段与冻结选项不一致")
    pending_stages = [
        stage for stage in requested_stages if stage not in completed_stages
    ]
    evidence = {
        "kind": "batch",
        "job_id": job_id,
        "resolution": "stop-queue-and-unlock-web",
        "total_files": len(spec["names"]),
        "failed_stage": state["current_stage"],
        "failed_stage_label": stage_labels[state["current_stage"]],
        "completed_stages": completed_stages,
        "completed_stage_labels": [stage_labels[stage] for stage in completed_stages],
        "pending_stages": pending_stages,
        "pending_stage_labels": [stage_labels[stage] for stage in pending_stages],
        "queue_error": _public_job_text(
            state["error"], fallback="批处理队列结果需要人工复核"
        ),
        "state_sha256": _stable_json_sha256(state),
        "spec_sha256": _stable_json_sha256(spec),
    }
    return state, spec, evidence


def create_manual_review_preflight(
    kind: str, job_id: str, session_id: str, *, release_only: bool = False,
) -> dict:
    if kind not in {"archive", "batch"}:
        raise ValueError("当前只支持归档或批处理队列的安全复核解除")
    if not session_id:
        raise ValueError("缺少有效 Web 会话")
    if type(release_only) is not bool or (release_only and kind != "archive"):
        raise ValueError("仅解除占用模式只适用于失败归档任务")
    if kind == "batch":
        with (
            BATCH_ORCHESTRATION_LOCK,
            BATCH_START_LOCK,
            TAPE_CONTROL_LOCK,
            tape_start_lock(),
            TAPE_BROWSE_LOCK,
            operation_lock(),
            staging_operation_lock(),
        ):
            _ensure_batch_manual_review_resolution_idle(job_id)
            _state, _spec, evidence = _strict_batch_manual_review(job_id)
    else:
        with (
            BATCH_ORCHESTRATION_LOCK,
            ARCHIVE_ORCHESTRATION_LOCK,
            TAPE_CONTROL_LOCK,
            tape_start_lock(),
            ARCHIVE_START_LOCK,
            TAPE_BROWSE_LOCK,
            operation_lock(),
            staging_operation_lock(),
        ):
            _ensure_manual_review_resolution_idle(job_id, release_only=release_only)
            review = _strict_archive_release_review if release_only else _strict_archive_capacity_review
            _state, _spec, evidence = review(job_id)
    token = secrets.token_urlsafe(32)
    moment = time.monotonic()
    with MANUAL_REVIEW_PREFLIGHT_LOCK:
        for old, record in list(MANUAL_REVIEW_PREFLIGHTS.items()):
            if record["expires"] <= moment:
                MANUAL_REVIEW_PREFLIGHTS.pop(old, None)
        while len(MANUAL_REVIEW_PREFLIGHTS) >= 32:
            MANUAL_REVIEW_PREFLIGHTS.pop(next(iter(MANUAL_REVIEW_PREFLIGHTS)))
        MANUAL_REVIEW_PREFLIGHTS[token] = {
            "session_id": session_id,
            "job_id": job_id,
            "kind": kind,
            "release_only": release_only,
            "state_sha256": evidence["state_sha256"],
            "evidence_sha256": _stable_json_sha256(evidence),
            "expires": moment + MANUAL_REVIEW_PREFLIGHT_TTL_SECONDS,
        }
    return {
        **evidence,
        "preflight_token": token,
        "expires_in_seconds": MANUAL_REVIEW_PREFLIGHT_TTL_SECONDS,
        "confirmation_phrase": "确认复核",
        "warning": (
            "确认后仅解除失败任务占用，随后可使用安全退带。任务仍为失败，磁带内容与残留文件未验证；"
            "原始错误、校验结果、暂存文件和磁带残留均保留，不会自动重试、清理文件或签发清理授权。"
            if release_only
            else
            "解除后批处理队列会保持失败终态，只关闭 Web 人工复核锁。"
            "系统不会自动继续写入、回读校验或退带；所有未完成阶段需要稍后手动执行。"
            if kind == "batch"
            else
            "解除只关闭本次人工复核阻断，不会把失败任务标记为成功。"
            "已写入文件的 O_DIRECT 与 SHA-256 校验结果、现有清理授权会原样保留，"
            "未写入文件继续留在暂存区。"
            if evidence.get("verification_completed") is True
            else
            "解除只关闭本次人工复核阻断，不会把失败任务标记为成功，不会为暂存清理签发授权。"
            "已完成文件仍按原校验模式保留，未完成文件继续留在暂存区。"
        ),
    }


def _write_manual_review_evidence_file(path: Path, payload: dict) -> None:
    try:
        existing = _read_trusted_json_file(path)
    except FileNotFoundError:
        _durable_json_file(path, payload)
        return
    if not _exact_json_equal(existing, payload):
        raise RuntimeError("已有人工复核审计文件与当前证据冲突")


def _resolve_batch_manual_review(preflight: dict) -> dict:
    job_id = preflight["job_id"]
    with (
        BATCH_ORCHESTRATION_LOCK,
        BATCH_START_LOCK,
        TAPE_CONTROL_LOCK,
        tape_start_lock(),
        TAPE_BROWSE_LOCK,
        operation_lock(),
        staging_operation_lock(),
    ):
        _ensure_batch_manual_review_resolution_idle(job_id)
        state, _spec, evidence = _strict_batch_manual_review(job_id)
        if (
            evidence["state_sha256"] != preflight["state_sha256"]
            or _stable_json_sha256(evidence) != preflight["evidence_sha256"]
        ):
            raise RuntimeError("人工复核证据在确认前已变化，请重新预检")
        reviewed_at = datetime.now().astimezone().isoformat(timespec="seconds")
        backup_path = JOBS_DIR / (
            f"{job_id}.batch-manual-review-original-"
            f"{evidence['state_sha256'][:16]}.json"
        )
        _write_manual_review_evidence_file(backup_path, state)
        audit = {
            "schema_version": 1,
            "kind": "batch",
            "job_id": job_id,
            "reviewed_at": reviewed_at,
            "confirmation": "确认复核",
            "evidence": evidence,
            "original_state_file": backup_path.name,
        }
        audit_sha256 = _stable_json_sha256(audit)
        audit_payload = {**audit, "audit_sha256": audit_sha256}
        audit_path = JOBS_DIR / f"{job_id}.batch-manual-review-resolution.json"
        _write_manual_review_evidence_file(audit_path, audit_payload)

        pending_labels = evidence["pending_stage_labels"]
        pending_text = "、".join(pending_labels) if pending_labels else "无"
        resolved = dict(state)
        resolved.update({
            "status": "failed",
            "phase": "manual-review-resolved",
            "updated_at": reviewed_at,
            "requires_manual_review": False,
            "reviewed_at": reviewed_at,
            "review_resolution": evidence["resolution"],
            "review_audit_file": audit_path.name,
            "review_audit_sha256": audit_sha256,
            "message": (
                "人工复核已完成，批处理队列保持停止并已解除 Web 锁；"
                f"未完成阶段（{pending_text}）需手动执行"
            ),
        })
        _write_current_task_state(BATCH_STATE_FILE, resolved)
        published = batch_job_snapshot()
        if not _exact_json_equal(published, resolved):
            raise RuntimeError("批处理队列人工复核解除状态未能可靠持久化")
        with MANUAL_REVIEW_PREFLIGHT_LOCK:
            for old, record in list(MANUAL_REVIEW_PREFLIGHTS.items()):
                if record.get("job_id") == job_id:
                    MANUAL_REVIEW_PREFLIGHTS.pop(old, None)
    return {
        "job": public_batch_job_state(resolved),
        "review": {
            key: evidence[key]
            for key in (
                "kind", "job_id", "resolution", "total_files",
                "failed_stage", "failed_stage_label", "completed_stages",
                "completed_stage_labels", "pending_stages", "pending_stage_labels",
            )
        },
    }


def resolve_manual_review(data: dict, session_id: str) -> dict:
    if set(data) != {"confirm", "preflight_token", "confirmation"}:
        raise ValueError("人工复核确认请求包含未知字段")
    if data.get("confirm") is not True or data.get("confirmation") != "确认复核":
        raise ValueError("人工复核确认短语不正确")
    token = str(data.get("preflight_token") or "")
    with MANUAL_REVIEW_PREFLIGHT_LOCK:
        preflight = MANUAL_REVIEW_PREFLIGHTS.pop(token, None)
    if not preflight or preflight["expires"] <= time.monotonic():
        raise ValueError("人工复核预检已失效，请重新核对")
    if not session_id or preflight["session_id"] != session_id:
        raise ValueError("人工复核预检与当前 Web 会话不匹配")

    if preflight.get("kind") == "batch":
        return _resolve_batch_manual_review(preflight)
    if preflight.get("kind") != "archive":
        raise ValueError("人工复核预检类型无效")

    job_id = preflight["job_id"]
    release_only = preflight.get("release_only") is True
    with (
        BATCH_ORCHESTRATION_LOCK,
        ARCHIVE_ORCHESTRATION_LOCK,
        TAPE_CONTROL_LOCK,
        tape_start_lock(),
        ARCHIVE_START_LOCK,
        TAPE_BROWSE_LOCK,
        operation_lock(),
        staging_operation_lock(),
    ):
        _ensure_manual_review_resolution_idle(job_id, release_only=release_only)
        review = _strict_archive_release_review if release_only else _strict_archive_capacity_review
        state, _spec, evidence = review(job_id)
        if (
            evidence["state_sha256"] != preflight["state_sha256"]
            or _stable_json_sha256(evidence) != preflight["evidence_sha256"]
        ):
            raise RuntimeError("人工复核证据在确认前已变化，请重新预检")
        reviewed_at = datetime.now().astimezone().isoformat(timespec="seconds")
        backup_path = JOBS_DIR / (
            f"{job_id}.manual-review-original-{evidence['state_sha256'][:16]}.json"
        )
        _write_manual_review_evidence_file(backup_path, state)
        audit = {
            "schema_version": 1,
            "job_id": job_id,
            "reviewed_at": reviewed_at,
            "confirmation": "确认复核",
            "evidence": evidence,
            "original_state_file": backup_path.name,
        }
        audit_sha256 = _stable_json_sha256(audit)
        audit_payload = {**audit, "audit_sha256": audit_sha256}
        audit_path = JOBS_DIR / f"{job_id}.manual-review-resolution.json"
        _write_manual_review_evidence_file(audit_path, audit_payload)

        resolved = dict(state)
        verification_completed = evidence.get("verification_completed") is True
        if release_only:
            resolved.update({
                "status": "failed",
                "phase": "manual-review-resolved",
                "updated_at": reviewed_at,
                "requires_manual_review": False,
                "needs_recovery": False,
                "pending_auto_verify": False,
                "reviewed_at": reviewed_at,
                "review_resolution": evidence["resolution"],
                "review_audit_file": audit_path.name,
                "review_audit_sha256": audit_sha256,
                "message": "已解除失败任务占用，可安全退带；磁带内容未验证，错误记录与文件均保留",
            })
        else:
            resolved.update({
                "status": "failed",
                "phase": "manual-review-resolved",
                "updated_at": reviewed_at,
                "requires_manual_review": False,
                "needs_recovery": False,
                "mutation_started": False,
                "mutation_target": None,
                "current_file": None,
                "current_index": evidence["completed_files"],
                "current_bytes": 0,
                "current_size": 0,
                "pending_auto_verify": False,
                "readback_status": (
                    state.get("readback_status")
                    if verification_completed
                    else (
                        "pending"
                        if evidence["requires_full_readback"]
                        else "not-requested"
                    )
                ),
                "proof_status": (
                    state.get("proof_status")
                    if verification_completed
                    else (
                        "pending"
                        if evidence["requires_full_readback"]
                        else "not-requested"
                    )
                ),
                "reviewed_at": reviewed_at,
                "review_resolution": evidence["resolution"],
                "review_audit_file": audit_path.name,
                "review_audit_sha256": audit_sha256,
                "message": (
                    (
                        f"人工复核已完成并解除阻断：确认 {evidence['verified_files']} 个已写入文件"
                        "的 O_DIRECT 与 SHA-256 校验通过，"
                        f"{evidence['pending_files']} 个文件未写入并保留在暂存区"
                    )
                    if verification_completed
                    else (
                        f"人工复核已完成并解除阻断：确认 {evidence['completed_files']} 个文件已提交，"
                        f"{evidence['pending_files']} 个文件未写入并保留在暂存区"
                    )
                ),
            })
        _write_current_task_state(_archive_state_file(job_id), resolved)
        published = _read_trusted_json_file(_archive_state_file(job_id))
        if not _exact_json_equal(published, resolved):
            raise RuntimeError("人工复核解除状态未能可靠持久化")
        with MANUAL_REVIEW_PREFLIGHT_LOCK:
            for old, record in list(MANUAL_REVIEW_PREFLIGHTS.items()):
                if record.get("job_id") == job_id:
                    MANUAL_REVIEW_PREFLIGHTS.pop(old, None)
    return {
        "job": public_job_state(resolved),
        "review": {
            key: evidence[key]
            for key in (
                "kind", "job_id", "media_serial", "resolution",
                "completed_files", "completed_bytes", "pending_files",
                "pending_bytes", "requires_full_readback",
            )
            if key in evidence
        } | {
            key: evidence[key]
            for key in (
                "verified_files", "verified_bytes", "verification_completed",
                "verification_result", "verification_completed_at", "verify_job_id",
                "media_result", "recorded_completed_files", "worker_exit_confirmed",
            )
            if key in evidence
        },
    }


LEGACY_ARCHIVE_SIDECAR_AUTHORITY_ERROR = "catalog directory owner or mode is not trusted"


def _promote_legacy_archive_sidecar_authority_recovery(state: dict) -> dict:
    """Promote only the known pre-catalog FnOS sidecar-owner regression.

    Older workers had already committed one LTFS rename but then called the
    root-only catalog atomic writer for an ``allen``-owned staging sidecar.
    The existing one-shot recovery worker can safely converge that state after
    O_DIRECT size/SHA verification; no other manual-review failure is admitted.
    """
    if not isinstance(state, dict):
        return state
    traceback_text = state.get("traceback")
    results = state.get("results")
    if not (
        state.get("status") == "failed"
        and state.get("phase") == "recovery-manual-review"
        and state.get("requires_manual_review") is True
        and state.get("needs_recovery") is True
        and state.get("error") == LEGACY_ARCHIVE_SIDECAR_AUTHORITY_ERROR
        and state.get("failed_phase") == "verifying-written-metadata"
        and state.get("write_status") == "written"
        and state.get("mutation_started") is True
        and state.get("mutation_committed") is not True
        and state.get("verification_mode") == "full"
        and "recovery_attempt" not in state
        and type(results) is list
        and type(state.get("completed_files")) is int
        and state.get("completed_files") == len(results)
        and type(traceback_text) is str
        and "commit_archived_item" in traceback_text
        and "tape_catalog.atomic_json" in traceback_text
        and LEGACY_ARCHIVE_SIDECAR_AUTHORITY_ERROR in traceback_text
    ):
        return state
    job_id = str(state.get("job_id") or "")
    try:
        state_path = _archive_state_file(job_id)
        current = _read_trusted_json_file(state_path)
        spec = _trusted_archive_spec(job_id)
    except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return state
    next_index = len(results)
    if (
        not _exact_json_equal(current, state)
        or next_index >= len(spec.get("files", []))
        or state.get("unit") != spec.get("unit")
        or state.get("requested_files") != spec.get("files")
        or state.get("total_files") != len(spec.get("files", []))
        or state.get("media_serial") != spec.get("media", {}).get("media_serial")
        or state.get("mutation_target") != f"Archive/{spec['files'][next_index]}"
        or not _transient_unit_absence_proven(str(spec.get("unit") or ""))
        or not operation_lock_is_free()
        or not staging_operation_lock_is_free()
    ):
        return state
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    pending = dict(current)
    pending.update({
        "status": "queued",
        "phase": ARCHIVE_RECOVERY_PENDING_PHASE,
        "updated_at": stamp,
        "requires_manual_review": False,
        "legacy_recovery_promoted_at": stamp,
        "recovery_reason": "legacy-staging-sidecar-owner-regression",
        "recovery_source_error": LEGACY_ARCHIVE_SIDECAR_AUTHORITY_ERROR,
        "message": "已确认旧版 sidecar 权限误判，正在自动恢复同一归档任务",
    })
    pending.pop("failed_at", None)
    pending.pop("error", None)
    atomic_json_file(state_path, pending)
    try:
        published = _read_trusted_json_file(state_path)
    except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return state
    return pending if _exact_json_equal(published, pending) else state


def _archive_interrupted_recovery_preflight(state: dict) -> tuple[dict, dict, Path]:
    """Revalidate every durable authority before the sole writable-worker retry."""
    job_id = str(state.get("job_id") or "")
    state_path = _archive_state_file(job_id)
    try:
        current = _read_trusted_json_file(state_path)
        spec = _trusted_archive_spec(job_id)
    except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ArchiveRecoveryManualReview("归档恢复 state 或冻结 spec 缺失、损坏或不可信") from exc
    spec_path = JOBS_DIR / f"{job_id}.spec.json"
    if (
        current.get("job_id") != job_id
        or not (
            (
                current.get("status") == "failed"
                and current.get("phase") == "worker-interrupted"
            )
            or (
                current.get("status") == "queued"
                and current.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
            )
        )
        or "recovery_attempt" in current
        or current.get("requested_files") != spec["files"]
        or current.get("verification_mode") != spec["verification_mode"]
        or current.get("media_serial") != spec["media"].get("media_serial")
        or current.get("unit") not in {None, spec["unit"]}
        or type(current.get("results")) is not list
        or len(current["results"]) > len(spec["files"])
    ):
        raise ArchiveRecoveryManualReview("中断归档状态不满足一次性恢复契约")
    if not ARCHIVE_WORKER.is_file() or ARCHIVE_WORKER.is_symlink():
        raise ArchiveRecoveryManualReview("归档恢复 worker 缺失或身份不可信")
    if not ltfs_is_mounted():
        raise ArchiveRecoveryDeferred("LTFS 暂未挂载")
    try:
        media = mounted_media_identity()
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        raise ArchiveRecoveryDeferred("暂时无法确认当前物理介质身份") from exc
    if media.get("media_serial") != spec["media"].get("media_serial"):
        raise ArchiveRecoveryDeferred("正在等待归档对应的原物理介质")
    if media.get("mount_session_id") != spec["media"].get("mount_session_id"):
        # A remount/reboot invalidates the frozen LTFS namespace generation.
        # Do not silently reuse writable authority across sessions merely
        # because MAM serial matches; a future recovery workflow may establish
        # a fresh O_DIRECT/LP1B generation explicitly.
        raise ArchiveRecoveryManualReview("原物理介质已重新挂载，归档恢复会话代际失效")
    if not operation_lock_is_free():
        raise ArchiveRecoveryDeferred("归档恢复前磁带操作锁仍被占用")
    if not _transient_unit_absence_proven(spec["unit"]):
        raise ArchiveRecoveryDeferred("归档恢复前无法证明原 transient unit 已不存在")

    for index, (relative, frozen) in enumerate(zip(spec["files"], spec["file_specs"]), 1):
        tape_path = f"Archive/{relative}"
        generation_id = f"{job_id}:{index}"
        try:
            with open_regular_file_no_follow(STAGING_DIR, relative) as source_opened:
                source_info = source_opened[1]
        except (FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError) as exc:
            raise ArchiveRecoveryManualReview("归档恢复所需 staging payload 缺失或不可信") from exc
        if (
            source_info.st_dev,
            source_info.st_ino,
            source_info.st_size,
            source_info.st_mtime_ns,
        ) != (
            frozen["stat_dev"], frozen["stat_ino"], frozen["size"], frozen["stat_mtime_ns"],
        ):
            raise ArchiveRecoveryManualReview("归档恢复前 staging payload 身份已变化")
        try:
            with open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
                sidecar_stream, sidecar_info = sidecar_opened
                sidecar_payload = sidecar_stream.read(MAX_DELETE_STATE_BYTES + 1)
        except (FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError) as exc:
            raise ArchiveRecoveryManualReview("归档恢复所需 staging sidecar 缺失或不可信") from exc
        if (
            len(sidecar_payload) > MAX_DELETE_STATE_BYTES
            or not staging_cleanup.StrictIdentity.from_stat(sidecar_info).regular_single_link()
        ):
            raise ArchiveRecoveryManualReview("归档恢复 sidecar 不是受控普通文件")
        try:
            metadata = json.loads(sidecar_payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ArchiveRecoveryManualReview("归档恢复 sidecar JSON 已损坏") from exc
        if (
            type(metadata) is not dict
            or metadata.get("state") not in {"staged", "archived"}
            or not metadata_matches_stat(metadata, source_info)
            or metadata.get("size") != frozen["size"]
            or str(metadata.get("sha256") or "").lower() != frozen["sha256"]
            or any(metadata.get(key) is not None for key in (
                "cleanup_schema_version", "cleanup_assurance", "cleanup_proof_digest", "cleanup_media_serial",
            ))
        ):
            raise ArchiveRecoveryManualReview("归档恢复 sidecar 与冻结 source 不一致")
        if metadata["state"] == "archived" and (
            metadata.get("tape_path") != tape_path
            or metadata.get("archive_job_id") != job_id
            or metadata.get("archive_generation_id") != generation_id
        ):
            raise ArchiveRecoveryManualReview("归档恢复 sidecar 属于其他归档代际")
        if metadata["state"] == "staged" and any(
            metadata.get(key) not in {None, "", expected}
            for key, expected in (
                ("tape_path", tape_path),
                ("archive_job_id", job_id),
                ("archive_generation_id", generation_id),
            )
        ):
            raise ArchiveRecoveryManualReview("未提交的归档 sidecar 含冲突代际")

        try:
            record_path = tape_catalog.media_record_path(media["media_serial"], tape_path, CHECKSUM_DIR)
            record = tape_catalog.read_json(record_path)
        except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ArchiveRecoveryManualReview("归档恢复 catalog authority 无法安全读取") from exc
        if record and (
            not staging_cleanup.strict_present_record(record)
            or any(record.get(key) != expected for key, expected in (
                ("media_serial", media["media_serial"]),
                ("tape_path", tape_path),
                ("size", frozen["size"]),
                ("sha256", frozen["sha256"]),
                ("archive_job_id", job_id),
                ("archive_generation_id", generation_id),
            ))
            or record.get("cleanup_proof") is not None
        ):
            raise ArchiveRecoveryManualReview("归档恢复 catalog 含冲突或已授权的代际")

    for index, result in enumerate(current["results"], 1):
        frozen = spec["file_specs"][index - 1]
        if type(result) is not dict or any(result.get(key) != expected for key, expected in (
            ("media_serial", media["media_serial"]),
            ("tape_path", f"Archive/{spec['files'][index - 1]}"),
            ("size", frozen["size"]),
            ("sha256", frozen["sha256"]),
            ("archive_job_id", job_id),
            ("archive_generation_id", f"{job_id}:{index}"),
        )):
            raise ArchiveRecoveryManualReview("归档恢复 state results 不是冻结队列的前缀")
    return current, spec, spec_path


def _recover_interrupted_archive_job(
    state: dict,
    *,
    allow_legacy_sidecar_promotion: bool = False,
) -> dict:
    ordinary_recovery = bool(
        (
            (
                state.get("status") == "failed"
                and state.get("phase") == "worker-interrupted"
            )
            or (
                state.get("status") == "queued"
                and state.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
            )
        )
        and "recovery_attempt" not in state
    )
    legacy_candidate = bool(
        allow_legacy_sidecar_promotion
        and state.get("status") == "failed"
        and state.get("phase") == "recovery-manual-review"
        and state.get("error") == LEGACY_ARCHIVE_SIDECAR_AUTHORITY_ERROR
        and "recovery_attempt" not in state
    )
    if not (ordinary_recovery or legacy_candidate):
        return state
    with TAPE_CONTROL_LOCK, tape_start_lock(), ARCHIVE_START_LOCK, TAPE_BROWSE_LOCK:
        if legacy_candidate:
            # Promote the exact historical false-positive before the generic
            # conflict check: a failed manual-review archive is itself a
            # blocker, whereas its same-job recovery-pending form is the
            # narrowly supported ignore case.  The cross-process start lock
            # already excludes competing admissions here.
            state = _promote_legacy_archive_sidecar_authority_recovery(state)
            if not (
                state.get("status") == "queued"
                and state.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
                and "recovery_attempt" not in state
            ):
                return state
        try:
            _ensure_no_conflicting_tape_job(ignore_archive_job_id=str(state.get("job_id") or ""))
        except RuntimeError as exc:
            raise ArchiveRecoveryDeferred("其他磁带任务暂时阻止归档恢复") from exc
        if import_job_active() or register_job_active() or MAINTENANCE_FLAG.exists():
            raise ArchiveRecoveryDeferred("暂存任务或维护状态暂时阻止归档恢复")
        current, spec, spec_path = _archive_interrupted_recovery_preflight(state)
        requested_at = datetime.now().astimezone().isoformat(timespec="seconds")
        current.update({
            "status": "queued",
            "phase": "recovery-relaunching",
            "updated_at": requested_at,
            "recovery_attempt": 1,
            "recovery_requested_at": requested_at,
            "recovery_reason": current.get("recovery_reason") or "worker-interrupted",
            "requires_manual_review": False,
        })
        current.pop("failed_at", None)
        current.pop("error", None)
        atomic_json_file(_archive_state_file(spec["job_id"]), current)
        started = run(_archive_worker_launch_command(spec["unit"], spec_path), timeout=20)
        if started["ok"]:
            return {**current, "launcher": started}

        try:
            observed = _read_trusted_json_file(_archive_state_file(spec["job_id"]))
        except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
            observed = {}
        if (
            observed.get("job_id") == spec["job_id"]
            and observed.get("recovery_attempt") == 1
            and observed.get("phase") != "recovery-relaunching"
        ):
            return {**observed, "launcher": started}
        absence_proven = _transient_unit_absence_proven(spec["unit"])
        current.update({
            "status": "failed" if absence_proven else "queued",
            "phase": "recovery-manual-review" if absence_proven else "recovery-launch-uncertain",
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "requires_manual_review": bool(absence_proven),
        })
        if absence_proven:
            current["failed_at"] = current["updated_at"]
            current["error"] = "一次性归档恢复 worker 启动失败，且已证明 unit 未启动"
        else:
            current["message"] = "一次性归档恢复启动结果待 systemd 与操作锁确认"
        atomic_json_file(_archive_state_file(spec["job_id"]), current)
        return {**current, "launcher": started}


def _mark_archive_recovery_manual_review(state: dict, reason: str) -> dict:
    """Close automatic retry while keeping the orphan visible and blocking."""
    job_id = str(state.get("job_id") or "")
    path = _archive_state_file(job_id)
    try:
        with TAPE_CONTROL_LOCK, tape_start_lock():
            try:
                current = _read_trusted_json_file(path)
            except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
                return dict(state)
            unresolved = bool(
                current.get("job_id") == job_id
                and "recovery_attempt" not in current
                and (
                    (
                        current.get("status") == "failed"
                        and current.get("phase") in {
                            "worker-interrupted", "recovery-manual-review",
                        }
                    )
                    or (
                        current.get("status") == "queued"
                        and current.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
                    )
                )
            )
            if not unresolved:
                return current
            stamp = datetime.now().astimezone().isoformat(timespec="seconds")
            candidate = dict(current)
            candidate.update({
                "status": "failed",
                "phase": "recovery-manual-review",
                "failed_at": stamp,
                "updated_at": stamp,
                "requires_manual_review": True,
                "error": _public_job_text(
                    str(reason), fallback="归档恢复证据冲突，需要人工复核"
                ),
            })
            atomic_json_file(path, candidate)
            published = _read_trusted_json_file(path)
            return candidate if _exact_json_equal(published, candidate) else published
    except TapeStartLockBusy:
        return archive_job_snapshot()


def _write_archive_orchestration_state(job_id: str, expected_phases: set[str], **updates) -> dict:
    path = _archive_state_file(job_id)
    current = _read_trusted_json_file(path)
    if (
        current.get("job_id") != job_id
        or current.get("status") != "running"
        or current.get("phase") not in expected_phases
        or current.get("verification_mode") != "full"
    ):
        raise RuntimeError("归档自动完整回读状态在编排期间发生变化")
    current.update(updates)
    current["updated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    atomic_json_file(path, current)
    return current


def _archive_verify_target_count(state: dict, spec: dict) -> int:
    """Validate a full-write or proven ENOSPC-prefix hand-off."""
    results = state.get("results")
    total_files = len(spec["files"])
    if not (
        state.get("status") == "running"
        and state.get("phase") in ARCHIVE_AUTO_VERIFY_PHASES
        and state.get("verification_mode") == "full"
        and state.get("readback_status") in {"pending", "running", "passed"}
        and state.get("proof_status") in {"pending", "passed", "not-authorized"}
        and state.get("requested_files") == spec["files"]
        and state.get("total_files") == total_files
        and type(results) is list
        and state.get("completed_files") == len(results)
    ):
        raise RuntimeError("归档自动完整回读交接 schema 无效")
    completed = len(results)
    if state.get("capacity_exhausted") is not True:
        if (
            state.get("write_status") != "passed"
            or completed != total_files
        ):
            raise RuntimeError("归档自动完整回读完整队列无效")
        return completed

    if not (0 < completed < total_files):
        raise RuntimeError("磁带写满后的自动回读前缀长度无效")
    failed_spec = spec["file_specs"][completed]
    partial_bytes = state.get("capacity_partial_bytes")
    expected_unwritten_bytes = sum(
        item["size"] for item in spec["file_specs"][completed:]
    )
    capacity_error = state.get("capacity_error")
    if not (
        state.get("write_status") == "failed"
        and state.get("failed_phase") == "writing"
        and state.get("capacity_failed_index") == completed + 1
        and state.get("capacity_failed_file") == spec["files"][completed]
        and type(partial_bytes) is int
        and 0 <= partial_bytes <= failed_spec["size"]
        and type(capacity_error) is str
        and "[Errno 28]" in capacity_error
        and "No space left on device" in capacity_error
        and state.get("verify_target_files") == completed
        and state.get("unwritten_files") == total_files - completed
        and state.get("unwritten_bytes") == expected_unwritten_bytes
        and state.get("skipped_files") == total_files - completed
        and state.get("pending_auto_verify") is True
        and state.get("mutation_started") is False
        and state.get("mutation_target") is None
        and state.get("needs_recovery") is False
        and state.get("requires_manual_review") is False
    ):
        raise RuntimeError("磁带写满后的自动完整回读交接证据无效")
    return completed


def _archive_auto_verify_paths(state: dict) -> tuple[dict, list[str]]:
    job_id = str(state.get("job_id") or "")
    spec = _trusted_archive_spec(job_id)
    target_count = _archive_verify_target_count(state, spec)
    if state.get("readback_status") not in {"pending", "running"}:
        raise RuntimeError("归档自动完整回读尚未处于可启动状态")
    media = mounted_media_identity()
    frozen_media = spec["media"]
    if (
        frozen_media.get("media_serial") != media.get("media_serial")
        or frozen_media.get("mount_session_id") != media.get("mount_session_id")
        or state.get("media_serial") != media.get("media_serial")
    ):
        raise RuntimeError("归档自动完整回读对应的介质或挂载会话已变化")
    staging_references = staging_checksum_references()
    paths = []
    for index, (relative, frozen, result) in enumerate(
        zip(
            spec["files"][:target_count],
            spec["file_specs"][:target_count],
            state["results"],
        ),
        1,
    ):
        tape_path = f"Archive/{relative}"
        generation_id = f"{job_id}:{index}"
        if (
            type(result) is not dict
            or result.get("name") != relative
            or result.get("tape_path") != tape_path
            or result.get("media_serial") != media["media_serial"]
            or result.get("size") != frozen["size"]
            or result.get("sha256") != frozen["sha256"]
            or result.get("archive_job_id") != job_id
            or result.get("archive_generation_id") != generation_id
            or result.get("catalog_state") != "present"
            or result.get("present_on_last_sync") is not True
            or result.get("write_status") != "passed"
            or result.get("readback_status") != "pending"
            or result.get("proof_status") != "pending"
            or result.get("quick_verified") is not True
            or result.get("full_readback_verified") is not False
            or result.get("verified") is not False
        ):
            raise RuntimeError("归档自动完整回读文件交接记录无效")
        record_path = tape_catalog.media_record_path(media["media_serial"], tape_path, CHECKSUM_DIR)
        record = tape_catalog.read_json(record_path)
        if (
            not staging_cleanup.strict_present_record(record)
            or any(record.get(key) != expected for key, expected in (
                ("media_serial", media["media_serial"]),
                ("tape_path", tape_path),
                ("size", frozen["size"]),
                ("sha256", frozen["sha256"]),
                ("archive_job_id", job_id),
                ("archive_generation_id", generation_id),
                ("write_status", "passed"),
                ("readback_status", "pending"),
                ("proof_status", "pending"),
            ))
            or record.get("full_readback_verified") is not False
            or record.get("verified") is not False
            or "cleanup_proof" in record
        ):
            raise RuntimeError("归档基础 catalog 与自动完整回读交接不一致")
        reference = staging_references.get(tape_path)
        if not staging_reference_matches_record(reference, record):
            raise RuntimeError("归档 staging 身份与自动完整回读交接不一致")
        with open_regular_file_no_follow(STAGING_DIR, relative) as source_opened:
            source_info = source_opened[1]
            if (
                source_info.st_dev,
                source_info.st_ino,
                source_info.st_size,
                source_info.st_mtime_ns,
            ) != (
                frozen["stat_dev"], frozen["stat_ino"], frozen["size"], frozen["stat_mtime_ns"],
            ):
                raise RuntimeError("归档 staging payload 在自动完整回读前发生变化")
        with open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
            sidecar_metadata = json.load(sidecar_opened[0])
        if (
            type(sidecar_metadata) is not dict
            or sidecar_metadata.get("state") != "archived"
            or sidecar_metadata.get("archive_job_id") != job_id
            or sidecar_metadata.get("archive_generation_id") != generation_id
            or sidecar_metadata.get("size") != frozen["size"]
            or str(sidecar_metadata.get("sha256") or "").lower() != frozen["sha256"]
            or sidecar_metadata.get("readback_status") != "pending"
            or sidecar_metadata.get("proof_status") != "pending"
            or any(sidecar_metadata.get(key) is not None for key in (
                "cleanup_schema_version", "cleanup_assurance", "cleanup_proof_digest", "cleanup_media_serial",
            ))
        ):
            raise RuntimeError("归档 staging sidecar 与自动完整回读交接不一致")
        availability = mounted_tape_record_status(record)
        if (
            availability.get("available") is not True
            or availability.get("size_matches_catalog") is not True
        ):
            raise RuntimeError("归档磁带目标在自动完整回读前不可用或大小变化")
        paths.append(tape_path)
    if state.get("capacity_exhausted") is True:
        partial_root = ARCHIVE_ROOT_DIR / ".hermes-partials" / job_id
        try:
            os.lstat(partial_root)
        except FileNotFoundError:
            pass
        except OSError as exc:
            raise RuntimeError("无法确认磁带写满后的临时写入目录状态") from exc
        else:
            raise RuntimeError("磁带写满后的临时写入目录仍然存在")
        for relative, frozen in zip(
            spec["files"][target_count:],
            spec["file_specs"][target_count:],
        ):
            tape_path = f"Archive/{relative}"
            metadata, _payload_identity = _archive_review_staging_authority(
                relative, frozen
            )
            _archive_review_target_absent(tape_path)
            record_path = tape_catalog.media_record_path(
                media["media_serial"], tape_path, CHECKSUM_DIR
            )
            if tape_catalog.read_json(record_path):
                raise RuntimeError("磁带写满后未写入文件出现 catalog 记录")
            if (
                metadata.get("state") != "staged"
                or any(metadata.get(key) not in {None, ""} for key in (
                    "tape_path", "archive_job_id", "archive_generation_id",
                    "cleanup_schema_version", "cleanup_assurance",
                    "cleanup_proof_digest", "cleanup_media_serial", "cleanup_proof",
                ))
            ):
                raise RuntimeError("磁带写满后未写入文件的暂存登记状态已变化")
    return media, paths


def _archive_verify_child_matches(state: dict, verify: dict) -> bool:
    """Bind a recoverable child to the exact parent, spec and frozen queue."""
    try:
        parent_job_id = str(state.get("job_id") or "")
        child_job_id = str(verify.get("job_id") or "")
        expected_child_job_id = state.get("verify_job_id")
        if (
            not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", parent_job_id)
            or not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", child_job_id)
            or verify.get("origin_archive_job_id") != parent_job_id
            or verify.get("readback_io_mode") != "o_direct"
            or (
                expected_child_job_id is not None
                and (
                    type(expected_child_job_id) is not str
                    or expected_child_job_id != child_job_id
                )
            )
        ):
            return False
        spec = _read_trusted_json_file(JOBS_DIR / f"{child_job_id}.verify.json")
        archive_spec = _trusted_archive_spec(parent_job_id)
        target_count = _archive_verify_target_count(state, archive_spec)
        if set(spec) != {
            "job_id", "unit", "created_at", "state_file", "media_serial",
            "mount_session_id", "proof_namespace", "readback_io_mode", "items",
            "origin_archive_job_id",
        }:
            return False
        if (
            spec.get("job_id") != child_job_id
            or spec.get("unit") != f"fnos-tape-verify-{child_job_id.lower()}.service"
            or verify.get("unit") != spec["unit"]
            or type(spec.get("created_at")) is not str
            or not spec["created_at"]
            or os.path.abspath(str(spec.get("state_file") or ""))
            != os.path.abspath(os.fspath(VERIFY_STATE_FILE))
            or spec.get("media_serial") != state.get("media_serial")
            or spec.get("media_serial") != archive_spec["media"].get("media_serial")
            or spec.get("mount_session_id") != archive_spec["media"].get("mount_session_id")
            or spec.get("readback_io_mode") != "o_direct"
            or spec.get("origin_archive_job_id") != parent_job_id
            or type(spec.get("items")) is not list
            or type(state.get("results")) is not list
            or len(spec["items"]) != len(state["results"])
            or len(spec["items"]) != target_count
        ):
            return False
        staging_cleanup.strict_proof_namespace(
            spec.get("proof_namespace"),
            spec["mount_session_id"],
        )
        for item, archived in zip(spec["items"], state["results"]):
            if type(item) is not dict or set(item) != {
                "tape_path", "size", "sha256", "generation_fingerprint",
                "cleanup_binding_required", "cleanup_binding",
            } or type(archived) is not dict:
                return False
            generation_record = {
                "record_type": "media-sha256",
                "media_serial": archived.get("media_serial"),
                "tape_path": archived.get("tape_path"),
                "size": archived.get("size"),
                "sha256": archived.get("sha256"),
                "archive_generation_id": archived.get("archive_generation_id"),
                "catalog_state": "present",
                "present_on_last_sync": True,
            }
            binding = item.get("cleanup_binding")
            if (
                item.get("tape_path") != archived.get("tape_path")
                or item.get("size") != archived.get("size")
                or item.get("sha256") != archived.get("sha256")
                or item.get("generation_fingerprint")
                != staging_cleanup.archive_generation_fingerprint(generation_record)
                or item.get("cleanup_binding_required") is not True
                or type(binding) is not dict
                or set(binding) != {
                    "staging_name", "staging_identity", "sidecar_identity",
                    "sidecar_sha256",
                }
                or item["tape_path"]
                != f"Archive/{staging_cleanup.canonical_staging_path(binding.get('staging_name'))}"
            ):
                return False
            staging_cleanup.StrictIdentity.from_mapping(binding.get("staging_identity"))
            staging_cleanup.StrictIdentity.from_mapping(binding.get("sidecar_identity"))
            tape_catalog.safe_sha256(binding.get("sidecar_sha256"))
        return True
    except (
        FileNotFoundError, NotADirectoryError, OSError, TypeError, ValueError,
        UnicodeDecodeError, json.JSONDecodeError,
    ):
        return False


def _archive_cleanup_proof_commit_complete(state: dict, verify: dict) -> list[dict]:
    target_count = _archive_verify_target_count(
        state, _trusted_archive_spec(str(state.get("job_id") or ""))
    )
    if (
        verify.get("origin_archive_job_id") != state.get("job_id")
        or verify.get("status") != "passed"
        or verify.get("phase") != "completed"
        or verify.get("readback_io_mode") != "o_direct"
        or verify.get("readback_status") != "passed"
        or verify.get("proof_status") != "passed"
        or verify.get("full_readback_verified") is not True
        or verify.get("physical_media_read_verified") is not False
        or verify.get("verified") is not True
        or verify.get("failed_files") not in {None, 0}
        or verify.get("completed_files") != target_count
        or verify.get("passed_files") != target_count
        or type(verify.get("results")) is not list
        or len(verify["results"]) != target_count
    ):
        raise RuntimeError("自动完整回读 child 终态 schema 无效")
    media_serial = tape_catalog.safe_media_serial(str(state.get("media_serial") or ""))
    merged = []
    child_results = {
        item.get("tape_path"): item
        for item in verify["results"]
        if type(item) is dict and type(item.get("tape_path")) is str
    }
    if len(child_results) != len(verify["results"]):
        raise RuntimeError("自动完整回读 child 文件结果重复或无效")
    for archived in state["results"]:
        tape_path = archived["tape_path"]
        child = child_results.get(tape_path)
        record_path = tape_catalog.media_record_path(media_serial, tape_path, CHECKSUM_DIR)
        record = tape_catalog.read_json(record_path)
        if not record:
            raise FileNotFoundError("自动完整回读 catalog 提交暂不可见")
        proof = record.get("cleanup_proof") if isinstance(record, dict) else None
        last_verification = (
            record.get("last_verification")
            if isinstance(record, dict) and isinstance(record.get("last_verification"), dict)
            else {}
        )
        record_readback_status = record.get("readback_status") or last_verification.get("readback_status")
        record_proof_status = record.get("proof_status") or last_verification.get("proof_status")
        record_io_mode = record.get("readback_io_mode") or last_verification.get("readback_io_mode")
        if (
            type(child) is not dict
            or child.get("status") != "passed"
            or child.get("verified") is not True
            or child.get("full_readback_verified") is not True
            or child.get("readback_status") != "passed"
            or child.get("proof_status") != "passed"
            or child.get("readback_io_mode") != "o_direct"
            or child.get("physical_media_read_verified") is not False
            or child.get("actual_size") != archived.get("size")
            or child.get("readback_sha256") != archived.get("sha256")
            or not staging_cleanup.strict_present_record(record)
            or any(record.get(key) != archived.get(key) for key in (
                "media_serial", "tape_path", "size", "sha256",
                "archive_job_id", "archive_generation_id",
            ))
            or record.get("verification_mode") != "full"
            or record.get("full_readback_verified") is not True
            or record.get("verified") is not True
            or record_readback_status != "passed"
            or record_proof_status != "passed"
            or record_io_mode != "o_direct"
            or record.get("physical_media_read_verified") is not False
            or record.get("readback_sha256") != archived.get("sha256")
            or type(proof) is not dict
            or proof.get("proof_version") != staging_cleanup.PROOF_VERSION
            or proof.get("assurance") != staging_cleanup.CLEANUP_PROOF_ASSURANCE
            or proof.get("readback_io_mode") != "o_direct"
        ):
            raise RuntimeError("自动完整回读未提交当前归档代际的 O_DIRECT proof")
        # Issuance already required the child KeeperGuard and isolated
        # namespace. Parent finalization validates the durable generation/SHA
        # binding only, so a short-lived keeper exit cannot turn a committed
        # authorization into a manual-review blocker. Cleanup later performs a
        # fresh current namespace/target validation under the operation lock.
        if not staging_cleanup.validate_readback_proof_binding(
            record,
            proof,
            media_serial=media_serial,
            tape_path=tape_path,
        ):
            raise RuntimeError("自动完整回读 proof 的代际、大小或 SHA-256 绑定无效")
        relative = staging_cleanup.canonical_staging_path(tape_path[len("Archive/"):])
        with open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
            metadata = json.load(sidecar_opened[0])
        if (
            type(metadata) is not dict
            or metadata.get("state") != "archived"
            or metadata.get("archive_job_id") != archived.get("archive_job_id")
            or metadata.get("archive_generation_id") != archived.get("archive_generation_id")
            or metadata.get("cleanup_schema_version") != staging_cleanup.PROOF_VERSION
            or metadata.get("cleanup_assurance") != staging_cleanup.CLEANUP_PROOF_ASSURANCE
            or metadata.get("cleanup_media_serial") != media_serial
            or metadata.get("cleanup_proof_digest") != staging_cleanup.proof_digest(proof)
            or metadata.get("readback_status") != "passed"
            or metadata.get("proof_status") != "passed"
            or metadata.get("readback_io_mode") != "o_direct"
            or metadata.get("physical_media_read_verified") is not False
        ):
            raise RuntimeError("自动完整回读 proof 未绑定到当前 staging sidecar")
        merged.append({
            **archived,
            "verification_mode": "full",
            "quick_verified": True,
            "full_readback_verified": True,
            "verified": True,
            "readback_status": "passed",
            "proof_status": "passed",
            "readback_io_mode": "o_direct",
            "physical_media_read_verified": False,
            "cleanup_assurance": staging_cleanup.CLEANUP_PROOF_ASSURANCE,
            "readback_sha256": record.get("readback_sha256"),
            "full_readback_verified_at": record.get("full_readback_verified_at"),
        })
    return merged


def _archive_proof_commit_complete(state: dict, verify: dict) -> list[dict]:
    """Accept the exact O_DIRECT readback commit under the active cleanup policy."""
    if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED:
        return _archive_cleanup_proof_commit_complete(state, verify)
    target_count = _archive_verify_target_count(
        state, _trusted_archive_spec(str(state.get("job_id") or ""))
    )
    if (
        verify.get("origin_archive_job_id") != state.get("job_id")
        or verify.get("status") != "passed"
        or verify.get("phase") != "completed"
        or verify.get("readback_io_mode") != "o_direct"
        or verify.get("readback_status") != "passed"
        or verify.get("proof_status") != "not-authorized"
        or verify.get("full_readback_verified") is not True
        or verify.get("physical_media_read_verified") is not False
        or verify.get("verified") is not True
        or verify.get("failed_files") not in {None, 0}
        or verify.get("completed_files") != target_count
        or verify.get("passed_files") != target_count
        or type(verify.get("results")) is not list
        or len(verify["results"]) != target_count
    ):
        raise RuntimeError("自动 O_DIRECT 完整回读 child 终态 schema 无效")
    media_serial = tape_catalog.safe_media_serial(str(state.get("media_serial") or ""))
    child_results = {
        item.get("tape_path"): item
        for item in verify["results"]
        if type(item) is dict and type(item.get("tape_path")) is str
    }
    if len(child_results) != len(verify["results"]):
        raise RuntimeError("自动 O_DIRECT 完整回读 child 文件结果重复或无效")

    merged = []
    for archived in state["results"]:
        tape_path = archived["tape_path"]
        child = child_results.get(tape_path)
        record_path = tape_catalog.media_record_path(media_serial, tape_path, CHECKSUM_DIR)
        record = tape_catalog.read_json(record_path)
        if not record:
            raise FileNotFoundError("自动完整回读 catalog 提交暂不可见")
        last_verification = (
            record.get("last_verification")
            if isinstance(record, dict) and isinstance(record.get("last_verification"), dict)
            else {}
        )
        record_readback_status = record.get("readback_status") or last_verification.get("readback_status")
        record_proof_status = record.get("proof_status") or last_verification.get("proof_status")
        record_io_mode = record.get("readback_io_mode") or last_verification.get("readback_io_mode")
        record_readback_sha = record.get("readback_sha256") or last_verification.get("readback_sha256")
        if (
            type(child) is not dict
            or child.get("status") != "passed"
            or child.get("verified") is not True
            or child.get("full_readback_verified") is not True
            or child.get("readback_status") != "passed"
            or child.get("proof_status") != "not-authorized"
            or child.get("readback_io_mode") != "o_direct"
            or child.get("physical_media_read_verified") is not False
            or child.get("actual_size") != archived.get("size")
            or child.get("readback_sha256") != archived.get("sha256")
            or "cleanup_proof" in child
            or not staging_cleanup.strict_present_record(record)
            or any(record.get(key) != archived.get(key) for key in (
                "media_serial", "tape_path", "size", "sha256",
                "archive_job_id", "archive_generation_id",
            ))
            or record.get("verification_mode") != "full"
            or record.get("full_readback_verified") is not True
            or record.get("verified") is not True
            or record_readback_status != "passed"
            or record_proof_status != "not-authorized"
            or record_io_mode != "o_direct"
            or record.get("physical_media_read_verified") is not False
            or record_readback_sha != archived.get("sha256")
            or "cleanup_proof" in record
        ):
            raise RuntimeError("自动完整回读未提交当前归档代际的 O_DIRECT size/SHA 结果")

        relative = staging_cleanup.canonical_staging_path(tape_path[len("Archive/"):])
        with open_staging_sidecar_no_follow(STAGING_DIR, relative) as sidecar_opened:
            metadata = json.load(sidecar_opened[0])
        if (
            type(metadata) is not dict
            or metadata.get("state") != "archived"
            or metadata.get("archive_job_id") != archived.get("archive_job_id")
            or metadata.get("archive_generation_id") != archived.get("archive_generation_id")
            or metadata.get("size") != archived.get("size")
            or str(metadata.get("sha256") or "").lower() != archived.get("sha256")
            or any(metadata.get(key) is not None for key in (
                "cleanup_schema_version", "cleanup_assurance", "cleanup_proof_digest", "cleanup_media_serial",
            ))
        ):
            raise RuntimeError("自动完整回读 staging sidecar 不再绑定当前归档代际或仍含清理授权")
        merged.append({
            **archived,
            "verification_mode": "full",
            "quick_verified": True,
            "full_readback_verified": True,
            "verified": True,
            "readback_status": "passed",
            "proof_status": "not-authorized",
            "readback_io_mode": "o_direct",
            "physical_media_read_verified": False,
            "physical_read_evidence": child.get("physical_read_evidence"),
            "readback_sha256": record_readback_sha,
            "full_readback_verified_at": record.get("full_readback_verified_at"),
        })
    return merged


def reconcile_archive_verify_orchestration() -> dict:
    """Advance one durable archive hand-off; safe to call after service restart."""
    if not ARCHIVE_ORCHESTRATION_LOCK.acquire(blocking=False):
        return archive_job_snapshot()
    try:
        state = archive_job_snapshot()
        if _task_pause_holds(state.get("job_id")):
            return state
        ordinary_recovery = bool(
            (
                (
                    state.get("status") == "failed"
                    and state.get("phase") == "worker-interrupted"
                )
                or (
                    state.get("status") == "queued"
                    and state.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
                )
            )
            and "recovery_attempt" not in state
        )
        legacy_sidecar_recovery = bool(
            state.get("status") == "failed"
            and state.get("phase") == "recovery-manual-review"
            and state.get("error") == LEGACY_ARCHIVE_SIDECAR_AUTHORITY_ERROR
            and "recovery_attempt" not in state
        )
        if ordinary_recovery or legacy_sidecar_recovery:
            try:
                return _recover_interrupted_archive_job(
                    state,
                    allow_legacy_sidecar_promotion=legacy_sidecar_recovery,
                )
            except TapeStartLockBusy:
                # A peer monitor may be between the exact promotion CAS and
                # recovery_attempt publication.  Never translate normal lease
                # contention into a durable manual-review write; simply
                # project whatever authority that peer has now published.
                return archive_job_snapshot()
            except ArchiveRecoveryManualReview as exc:
                return _mark_archive_recovery_manual_review(state, str(exc))
            except ArchiveRecoveryDeferred:
                # A transient mount/unit/lock mismatch is rechecked on the next
                # background pass.  The retry budget is consumed only after the
                # recovery intent is durably written.
                return archive_job_snapshot()
            except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                return _mark_archive_recovery_manual_review(
                    state,
                    "归档恢复 authority 无法安全确认，需要人工复核",
                )
        if (
            state.get("status") != "running"
            or state.get("phase") not in ARCHIVE_AUTO_VERIFY_PHASES
            or state.get("verification_mode") != "full"
        ):
            return state
        job_id = state["job_id"]
        capacity_exhausted = state.get("capacity_exhausted") is True
        verify = verify_job_snapshot()
        candidate_is_bound_to_origin = bool(
            verify.get("origin_archive_job_id") == job_id
            and verify.get("status") in {"queued", "running", "passed", "failed"}
        )
        if candidate_is_bound_to_origin and not _archive_verify_child_matches(state, verify):
            return _write_archive_orchestration_state(
                job_id,
                set(ARCHIVE_AUTO_VERIFY_PHASES),
                status="failed",
                phase="auto-verify-failed",
                failed_at=datetime.now().astimezone().isoformat(timespec="seconds"),
                readback_status="failed",
                proof_status=(
                    "pending" if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                    else "not-authorized"
                ),
                readback_io_mode="o_direct",
                full_readback_verified=False,
                verified=False,
                pending_auto_verify=False,
                requires_manual_review=True,
                error="自动完整回读 child 与父任务或冻结队列不匹配",
            )
        if candidate_is_bound_to_origin:
            if verify.get("status") in {"queued", "running"}:
                return _write_archive_orchestration_state(
                    job_id,
                    set(ARCHIVE_AUTO_VERIFY_PHASES),
                    phase="auto-verifying",
                    verify_job_id=verify.get("job_id"),
                    readback_status="running",
                    proof_status=(
                        "pending" if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                        else "not-authorized"
                    ),
                    readback_io_mode="o_direct",
                    pending_auto_verify=True,
                )
            if verify.get("status") == "passed":
                try:
                    merged_results = _archive_proof_commit_complete(state, verify)
                except (FileNotFoundError, NotADirectoryError, OSError) as exc:
                    previous_retry_count = state.get("proof_commit_retry_count", 0)
                    if type(previous_retry_count) is not int or previous_retry_count < 0:
                        previous_retry_count = 0
                    retry_count = previous_retry_count + 1
                    if retry_count >= ARCHIVE_PROOF_COMMIT_MAX_RETRIES:
                        stamp = datetime.now().astimezone().isoformat(timespec="seconds")
                        return _write_archive_orchestration_state(
                            job_id,
                            set(ARCHIVE_AUTO_VERIFY_PHASES),
                            status="failed",
                            phase="auto-verify-failed",
                            failed_at=stamp,
                            verify_job_id=verify.get("job_id"),
                            readback_status="passed",
                            proof_status=(
                                "failed"
                                if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                                else "not-authorized"
                            ),
                            readback_io_mode="o_direct",
                            full_readback_verified=True,
                            physical_media_read_verified=False,
                            verified=False,
                            pending_auto_verify=False,
                            requires_manual_review=True,
                            proof_commit_retry_count=retry_count,
                            proof_commit_retry_at=stamp,
                            error=(
                                "O_DIRECT 完整回读已通过，但连续读取已提交的 catalog/sidecar 状态 "
                                f"失败 {retry_count} 次，需要人工复核"
                            ),
                        )
                    return _write_archive_orchestration_state(
                        job_id,
                        set(ARCHIVE_AUTO_VERIFY_PHASES),
                        phase="auto-verifying",
                        verify_job_id=verify.get("job_id"),
                        readback_status="passed",
                        proof_status=(
                            "pending"
                            if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                            else "not-authorized"
                        ),
                        readback_io_mode="o_direct",
                        full_readback_verified=True,
                        physical_media_read_verified=False,
                        verified=False,
                        pending_auto_verify=True,
                        requires_manual_review=False,
                        proof_commit_retry_count=retry_count,
                        proof_commit_retry_at=datetime.now().astimezone().isoformat(timespec="seconds"),
                        message="O_DIRECT 完整回读已通过，正在重试读取已提交的 catalog/sidecar 状态",
                    )
                except Exception as exc:
                    return _write_archive_orchestration_state(
                        job_id,
                        set(ARCHIVE_AUTO_VERIFY_PHASES),
                        status="failed",
                        phase="auto-verify-failed",
                        failed_at=datetime.now().astimezone().isoformat(timespec="seconds"),
                        verify_job_id=verify.get("job_id"),
                        readback_status="passed",
                        proof_status=(
                            "failed"
                            if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                            else "not-authorized"
                        ),
                        readback_io_mode="o_direct",
                        full_readback_verified=True,
                        physical_media_read_verified=False,
                        verified=False,
                        pending_auto_verify=False,
                        requires_manual_review=True,
                        error=f"自动完整回读提交校验失败：{exc}",
                    )
                completion_stamp = (
                    verify.get("completed_at")
                    or datetime.now().astimezone().isoformat(timespec="seconds")
                )
                proof_status = (
                    "passed"
                    if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                    else "not-authorized"
                )
                if capacity_exhausted:
                    verified_files = len(merged_results)
                    verified_bytes = sum(
                        int(item.get("size", 0)) for item in merged_results
                    )
                    unwritten_files = int(state.get("unwritten_files", 0))
                    return _write_archive_orchestration_state(
                        job_id,
                        set(ARCHIVE_AUTO_VERIFY_PHASES),
                        status="failed",
                        phase="capacity-exhausted-manual-review",
                        failed_at=completion_stamp,
                        verification_completed_at=completion_stamp,
                        verify_job_id=verify.get("job_id"),
                        readback_status="passed",
                        proof_status=proof_status,
                        readback_io_mode="o_direct",
                        full_readback_verified=True,
                        physical_media_read_verified=False,
                        verified=False,
                        verified_written_files=True,
                        verified_files=verified_files,
                        verified_bytes=verified_bytes,
                        passed_files=verified_files,
                        failed_files=0,
                        skipped_files=unwritten_files,
                        pending_auto_verify=False,
                        needs_recovery=False,
                        requires_manual_review=True,
                        results=merged_results,
                        error=(
                            "磁带空间不足，批量写入未全部完成；已写入文件的 "
                            "O_DIRECT 完整回读与 SHA-256 校验已通过，需要人工复核"
                        ),
                        message=(
                            f"磁带写满：已写入并校验通过 {verified_files} 个文件，"
                            f"其余 {unwritten_files} 个文件未写入并保留在暂存区；"
                            "请根据校验结果人工复核"
                        ),
                    )
                return _write_archive_orchestration_state(
                    job_id,
                    set(ARCHIVE_AUTO_VERIFY_PHASES),
                    status="passed",
                    phase=(
                        "completed"
                        if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                        else "completed-without-cleanup-proof"
                    ),
                    completed_at=completion_stamp,
                    verify_job_id=verify.get("job_id"),
                    readback_status="passed",
                    proof_status=proof_status,
                    readback_io_mode="o_direct",
                    full_readback_verified=True,
                    physical_media_read_verified=False,
                    verified=True,
                    pending_auto_verify=False,
                    requires_manual_review=False,
                    results=merged_results,
                )
            child_readback_passed = bool(
                verify.get("readback_status") == "passed"
                and verify.get("full_readback_verified") is True
            )
            return _write_archive_orchestration_state(
                job_id,
                set(ARCHIVE_AUTO_VERIFY_PHASES),
                status="failed",
                phase="auto-verify-failed",
                failed_at=verify.get("failed_at") or datetime.now().astimezone().isoformat(timespec="seconds"),
                verify_job_id=verify.get("job_id"),
                readback_status="passed" if child_readback_passed else "failed",
                proof_status=(
                    "not-authorized"
                    if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                    else ("failed" if verify.get("proof_status") == "failed" else "pending")
                ),
                readback_io_mode="o_direct",
                full_readback_verified=child_readback_passed,
                physical_media_read_verified=False,
                verified=False,
                pending_auto_verify=False,
                requires_manual_review=(
                    capacity_exhausted
                    or verify.get("requires_manual_review") is True
                ),
                error=str(verify.get("error") or "自动完整回读失败，请查看日志"),
            )

        if state.get("verify_job_id") is not None:
            # Once the child id was durably recorded, a different/missing global
            # latest state must never cause a replacement child to be launched.
            return _write_archive_orchestration_state(
                job_id,
                set(ARCHIVE_AUTO_VERIFY_PHASES),
                status="failed",
                phase="auto-verify-failed",
                failed_at=datetime.now().astimezone().isoformat(timespec="seconds"),
                readback_status="failed",
                proof_status=(
                    "pending" if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                    else "not-authorized"
                ),
                readback_io_mode="o_direct",
                full_readback_verified=False,
                verified=False,
                pending_auto_verify=False,
                requires_manual_review=True,
                error="已绑定的自动完整回读 child 状态缺失或被其他任务替换",
            )

        # No bound child exists.  Validate the complete writable-stage commit
        # before admitting exactly those paths to the proof namespace.
        try:
            _media, paths = _archive_auto_verify_paths(state)
            if state.get("phase") != "auto-verify-launching":
                state = _write_archive_orchestration_state(
                    job_id,
                    set(ARCHIVE_AUTO_VERIFY_PHASES),
                    phase="auto-verify-launching",
                    readback_status="pending",
                    proof_status="pending",
                    readback_io_mode="o_direct",
                    pending_auto_verify=True,
                )
            child = start_verify_job(paths, origin_archive_job_id=job_id)
            return _write_archive_orchestration_state(
                job_id,
                set(ARCHIVE_AUTO_VERIFY_PHASES),
                phase="auto-verifying",
                verify_job_id=child["job_id"],
                readback_status="running",
                proof_status=(
                    "pending"
                    if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                    else "not-authorized"
                ),
                readback_io_mode="o_direct",
                pending_auto_verify=True,
            )
        except Exception as exc:
            return _write_archive_orchestration_state(
                job_id,
                set(ARCHIVE_AUTO_VERIFY_PHASES),
                status="failed",
                phase="auto-verify-failed",
                failed_at=datetime.now().astimezone().isoformat(timespec="seconds"),
                readback_status="failed",
                proof_status="pending",
                readback_io_mode="o_direct",
                full_readback_verified=False,
                verified=False,
                pending_auto_verify=False,
                requires_manual_review=capacity_exhausted,
                error=(
                    f"磁带写满后，已写入文件的自动完整回读启动失败：{exc}"
                    if capacity_exhausted
                    else f"写带已完成；自动完整回读启动失败：{exc}"
                ),
            )
    finally:
        ARCHIVE_ORCHESTRATION_LOCK.release()


def archive_orchestration_loop() -> None:
    while True:
        try:
            reconcile_archive_verify_orchestration()
        except Exception as exc:
            print(f"archive verification orchestration failed: {type(exc).__name__}", flush=True)
        time.sleep(ARCHIVE_ORCHESTRATION_INTERVAL_SECONDS)


def start_tape_delete_job(data: dict) -> dict:
    require_write_mode()
    if data.get("confirm") is not True:
        raise ValueError("必须明确确认 LTFS 逻辑删除")
    raw_path = str(data.get("path") or "")
    tape_path = tape_directory_delete.validate_managed_file_path(raw_path)
    if str(data.get("confirmation") or "") != "确认删除":
        raise ValueError("删除确认短语不正确")
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
        _ensure_no_conflicting_tape_job()
        media = _validate_delete_medium_and_worker()
        record_path = tape_catalog.media_record_path(media["media_serial"], tape_path, CHECKSUM_DIR)
        record = tape_catalog.read_json(record_path)
        if not record or not record.get("sha256"):
            raise RuntimeError("校验目录中没有该文件的持久 SHA-256，禁止从 Web 删除")
        availability = mounted_tape_record_status(record)
        if not availability["available"]:
            raise RuntimeError("当前磁带文件系统中没有可删除的普通文件：" + str(availability.get("reason") or "不可用"))
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-delete-{job_id.lower()}"
        created = datetime.now().astimezone().isoformat(timespec="seconds")
        history_state_file = JOBS_DIR / f"{job_id}.delete.state.json"
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": created,
            "target_type": "file",
            "state_file": str(DELETE_STATE_FILE),
            "history_state_file": str(history_state_file),
            "media_serial": media["media_serial"],
            "tape_path": tape_path,
            "size": int(record["size"]),
            "sha256": record["sha256"],
        }
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.delete.json"
        _durable_json_file(spec_path, spec)
        state = {
            "job_id": job_id,
            "unit": unit + ".service",
            "target_type": "file",
            "status": "queued",
            "phase": "queued",
            "created_at": created,
            "updated_at": created,
            "media_serial": media["media_serial"],
            "file_count": 1,
            "directory_count": 0,
            "logical_bytes": int(record["size"]),
            "destructive_window_entered": False,
            "requires_manual_review": False,
        }
        _durable_json_file(history_state_file, state)
        _write_current_task_state(DELETE_STATE_FILE, state)
        writable = f"{JOBS_DIR} {CHECKSUM_DIR} {TAPE_MOUNT_DIR} {OPERATION_LOCK}"
        command = [
            "systemd-run", "--unit=" + unit, "--collect",
            "--property=Type=exec", "--property=NoNewPrivileges=yes",
            "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
            "--property=ProtectSystem=strict", "--property=ReadWritePaths=" + writable,
            "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
            "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
            "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
            "--property=TimeoutStopSec=900", "--property=RuntimeMaxSec=7200",
            "--working-directory=" + str(APP_DIR),
            "/usr/bin/python3", str(DELETE_WORKER), str(spec_path),
        ]
        started = run(command, timeout=20)
        if not started["ok"]:
            state.update({"status": "failed", "phase": "launch-failed", "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"), "error": "启动磁带目录删除失败：" + started["output"]})
            _durable_json_file(history_state_file, state)
            _write_current_task_state(DELETE_STATE_FILE, state)
            raise RuntimeError(state["error"])
        return {**state, "launcher": started}


def _exact_recovery_pending_media_control() -> dict | None:
    """Return the sole frozen recovery that may control media positioning."""
    # Promote a freshly detected interrupted worker before scanning all archive
    # generations; unlike archive_job_snapshot, this scan must detect multiple
    # blockers rather than selecting only the newest one.
    archive_job_snapshot()
    try:
        state_paths = [
            path for path in JOBS_DIR.iterdir()
            if ARCHIVE_STATE_NAME_RE.fullmatch(path.name)
        ]
    except OSError as exc:
        raise RuntimeError("无法安全枚举归档恢复状态") from exc
    candidates = []
    other_active = []
    for path in state_paths:
        try:
            state = _read_trusted_json_file(path)
        except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("存在无法安全读取的归档状态，禁止恢复介质控制") from exc
        active = bool(
            state.get("status") in {"queued", "running"}
            or state.get("requires_manual_review") is True
        )
        is_candidate = bool(
            state.get("status") == "queued"
            and state.get("phase") == ARCHIVE_RECOVERY_PENDING_PHASE
            and "recovery_attempt" not in state
        )
        if active and not is_candidate:
            other_active.append(state.get("job_id"))
        if not is_candidate:
            continue
        job_id = str(state.get("job_id") or "")
        try:
            spec = _trusted_archive_spec(job_id)
        except (OSError, RuntimeError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("归档恢复状态缺少可信冻结 spec") from exc
        if (
            state.get("unit") != spec["unit"]
            or state.get("requested_files") != spec["files"]
            or state.get("verification_mode") != spec["verification_mode"]
            or state.get("media_serial") != spec["media"].get("media_serial")
            or type(state.get("results")) is not list
        ):
            raise RuntimeError("归档恢复状态与冻结 spec 不一致")
        candidates.append({"state": state, "spec": spec})
    if len(candidates) > 1 or other_active:
        raise RuntimeError("存在多个活动或待恢复归档任务，禁止介质控制")
    return candidates[0] if candidates else None


def _require_recovery_media_control_idle(context: dict) -> None:
    state = context["state"]
    spec = context["spec"]
    if (
        any_tape_job_active(ignore_archive_job_id=state["job_id"])
        or register_job_active()
        or import_job_active()
    ):
        raise RuntimeError("另一个磁带任务正在运行，禁止恢复介质控制")
    if not _transient_unit_absence_proven(spec["unit"]):
        raise RuntimeError("原归档 worker unit 尚未确认退出")
    if not operation_lock_is_free():
        raise RuntimeError("磁带操作锁仍被占用")


def start_maintenance_job(data: dict) -> dict:
    """Admit one physical retension for the exact known cartridge in the drive."""
    if set(data) != {"confirm", "media_serial"} or data.get("confirm") is not True:
        raise ValueError("必须明确确认回带维护，并提供介质序列号")
    serial = tape_catalog.safe_media_serial(str(data.get("media_serial") or ""))
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK, DEVICE_PROBE_LOCK:
        _ensure_no_conflicting_tape_job()
        if playback_activity_snapshot().get("active"):
            raise RuntimeError("播放或缓存任务运行中，不能回带")
        if not MAINTENANCE_WORKER.is_file() or MAINTENANCE_WORKER.is_symlink():
            raise RuntimeError("回带 worker 不存在或不可信")
        if ltfs_is_mounted() or ltfs_service_activity()["active"] not in {"inactive", "failed"}:
            raise RuntimeError("LTFS 已挂载或正在切换状态，请先安全卸载")
        known = known_media_catalog_record(serial)
        if known is None:
            raise RuntimeError("该介质尚未完成磁带目录登记，拒绝执行回带")
        devices = run(["lsscsi", "-g"], timeout=8)
        if not devices["ok"] or not any(re.search(r"\btape\b", line, re.I) for line in devices["output"].splitlines()):
            raise RuntimeError("未检测到磁带机")
        _st, nst_device, sg_device = detect_devices(devices["output"])
        tape_reload_worker.require_drive(sg_device, EXPECTED_DRIVE_SERIAL)
        media = inspect_media_identity()
        if media.get("media_serial") != serial:
            raise RuntimeError(f"当前磁带与所选介质不一致：实际 {media.get('media_serial') or 'unknown'}")
        created = datetime.now().astimezone().isoformat(timespec="seconds")
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-maintenance-{job_id.lower()}"
        history_path = JOBS_DIR / f"{job_id}.maintenance.state.json"
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": created,
            "drive_serial": EXPECTED_DRIVE_SERIAL,
            "nst_device": nst_device,
            "sg_device": sg_device,
            "media_serial": serial,
            "state_file": str(MAINTENANCE_STATE_FILE),
        }
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.maintenance.json"
        atomic_json_file(spec_path, spec)
        spec_sha256 = hashlib.sha256(spec_path.read_bytes()).hexdigest()
        state = {
            **spec,
            "status": "queued",
            "phase": "queued",
            "created_at": created,
            "updated_at": created,
            "media_serial": serial,
            "retension_attempted": False,
            "travel_attempted": False,
            "requires_manual_review": False,
            "message": "已建立回带任务，等待设备锁",
        }
        atomic_json_file(history_path, state)
        _write_current_task_state(MAINTENANCE_STATE_FILE, state)
        command = [
            "systemd-run", "--unit=" + unit, "--collect", "--property=Type=exec",
            "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes",
            "--property=ProtectHome=yes", "--property=ProtectSystem=strict",
            "--property=ReadWritePaths=" + f"{JOBS_DIR} {CHECKSUM_DIR} {OPERATION_LOCK.parent} {STAGING_OPERATION_LOCK.parent} /run",
            "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
            "--property=ProtectControlGroups=yes", "--property=RestrictSUIDSGID=yes",
            "--property=LockPersonality=yes", "--property=MemoryDenyWriteExecute=yes",
            "--property=Restart=no", "--property=TimeoutStopSec=900",
            "--property=RuntimeMaxSec=172800",
            "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
            "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
            "--setenv=TAPE_MONITOR_MAINTENANCE_STATE=" + str(MAINTENANCE_STATE_FILE),
            "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(CHECKSUM_DIR),
            "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
            "--setenv=TAPE_MONITOR_STAGING_OPERATION_LOCK=" + str(STAGING_OPERATION_LOCK),
            "--setenv=TAPE_MONITOR_MAINTENANCE_FLAG=" + str(MAINTENANCE_FLAG),
            "--setenv=TAPE_MONITOR_LTFS_MOUNT=" + str(TAPE_MOUNT_DIR),
            "--setenv=TAPE_MONITOR_LTFS_SERVICE=" + LTFS_SERVICE,
            "--working-directory=" + str(APP_DIR),
            "/usr/bin/python3", str(MAINTENANCE_WORKER), str(spec_path), spec_sha256,
        ]
        started = run(command, timeout=20)
        if not started["ok"]:
            observed = maintenance_job_snapshot()
            if observed.get("job_id") == job_id and observed.get("status") in {"running", "passed", "failed"}:
                state = observed
            elif observed.get("job_id") == job_id and observed.get("status") == "queued":
                # The worker may advance between this read and a replacement.
                # Keep the original queued authority untouched; reconciliation
                # will settle the exact unit without risking a second command.
                state = {**observed, "message": "回带任务启动结果待确认；系统不会自动重复提交"}
            else:
                raise RuntimeError("回带任务启动状态与冻结任务不一致，需要检查任务日志")
        return {**state, "launcher": started}


def start_reload_job(data: dict) -> dict:
    """Admit a single mechanical LOAD only for an idle, initializing-required drive."""
    if set(data) != {"confirm"} or data.get("confirm") is not True:
        raise ValueError("必须明确确认重新装载磁带")
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK, DEVICE_PROBE_LOCK:
        _ensure_no_conflicting_tape_job(allow_paused_media_control=True)
        if playback_activity_snapshot().get("active"):
            raise RuntimeError("播放或缓存任务运行中，不能重新装载")
        if not RELOAD_WORKER.is_file() or RELOAD_WORKER.is_symlink():
            raise RuntimeError("重新装载 worker 不存在或不可信")
        with operation_lock(), staging_operation_lock():
            if ltfs_is_mounted() or ltfs_service_activity()["active"] not in {"inactive", "failed"}:
                raise RuntimeError("LTFS 已挂载或正在切换状态，不能重新装载")
            devices = run(["lsscsi", "-g"], timeout=8)
            if not devices["ok"] or not any(re.search(r"\btape\b", line, re.I) for line in devices["output"].splitlines()):
                raise RuntimeError("未检测到磁带机")
            _st, _nst, sg_device = detect_devices(devices["output"])
            tape_reload_worker.require_drive(sg_device, EXPECTED_DRIVE_SERIAL)
            ready = run(["sg_turs", "-v", sg_device], timeout=8)
            if not tape_reload_worker.reloadable_ready_result(ready):
                raise RuntimeError("磁带已取走、已就绪或仍在装载；当前不能重新装载")
            created = datetime.now().astimezone().isoformat(timespec="seconds")
            job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
            unit = f"fnos-tape-reload-{job_id.lower()}"
            spec = {"job_id": job_id, "unit": unit + ".service", "created_at": created,
                    "drive_serial": EXPECTED_DRIVE_SERIAL, "sg_device": sg_device}
            JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
            spec_path = JOBS_DIR / f"{job_id}.reload.json"
            history_path = JOBS_DIR / f"{job_id}.reload.state.json"
            atomic_json_file(spec_path, spec)
            digest = hashlib.sha256(spec_path.read_bytes()).hexdigest()
            state = {**spec, "status": "queued", "phase": "queued", "updated_at": created,
                     "load_attempted": False, "message": "正在准备重新装载磁带"}
            atomic_json_file(history_path, state)
            _write_current_task_state(RELOAD_STATE_FILE, state)
            command = [
                "systemd-run", "--unit=" + unit, "--collect", "--property=Type=exec",
                "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes",
                "--property=ProtectHome=yes", "--property=ProtectSystem=strict",
                "--property=ReadWritePaths=" + f"{JOBS_DIR} {OPERATION_LOCK} {STAGING_OPERATION_LOCK}",
                "--property=Restart=no", "--property=RuntimeMaxSec=600", "--property=TimeoutStopSec=150",
                "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
                "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
                "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
                "--setenv=TAPE_MONITOR_STAGING_OPERATION_LOCK=" + str(STAGING_OPERATION_LOCK),
                "--setenv=TAPE_MONITOR_MAINTENANCE_FLAG=" + str(MAINTENANCE_FLAG),
                "--setenv=TAPE_MONITOR_LTFS_MOUNT=" + str(TAPE_MOUNT_DIR),
                "--setenv=TAPE_MONITOR_LTFS_SERVICE=" + LTFS_SERVICE,
                "--working-directory=" + str(APP_DIR), "/usr/bin/python3", str(RELOAD_WORKER), str(spec_path), digest,
            ]
            started = run(command, timeout=20)
            if not started["ok"]:
                # Do not declare the launch absent on a timeout: the unit might
                # have started. Reconciliation settles it without another LOAD.
                state.update(phase="launch-uncertain", message="正在确认装载任务启动状态，请勿重复提交")
                atomic_json_file(history_path, state)
                _write_current_task_state(RELOAD_STATE_FILE, state)
            _set_auto_mount_state("waiting", "等待重新装载完成后识别已知磁带", armed=True, retry_after_monotonic=0.0)
            with CACHE_LOCK:
                CACHE["generation"] += 1
                CACHE["at"] = 0.0
                CACHE["data"] = None
            return state


def start_eject_job(*, batch_workflow_job_id: str | None = None) -> dict:
    """Queue one serialized safe-unmount, unlock and physical unload job."""
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK, DEVICE_PROBE_LOCK:
        batch_authority = _archive_workflow_authority(batch_workflow_job_id, "eject")
        recovery = _exact_recovery_pending_media_control()
        if recovery is None:
            _ensure_no_conflicting_tape_job(ignore_batch_job_id=batch_workflow_job_id, allow_paused_media_control=True,
                                            allow_staging_registration=bool(batch_workflow_job_id))
        else:
            _require_recovery_media_control_idle(recovery)
        if not EJECT_WORKER.is_file():
            raise RuntimeError("退带 worker 不存在")

        lsscsi = run(["lsscsi", "-g"], timeout=8)
        if not lsscsi["ok"] or not any(re.search(r"\btape\b", line, re.I) for line in lsscsi["output"].splitlines()):
            raise RuntimeError("未检测到磁带机")
        st_dev, nst_dev, sg_dev = detect_devices(lsscsi["output"])
        mounted = ltfs_is_mounted()
        if mounted:
            media = mounted_media_identity()
        else:
            media = inspect_media_identity()
            tape_catalog.set_current_media(media, CHECKSUM_DIR)
            ready = run(["sg_turs", "-v", sg_dev], timeout=8)
            if not ready["ok"]:
                lowered = ready["output"].lower()
                if "medium not present" in lowered or "no medium" in lowered:
                    raise RuntimeError("未插入磁带，不能执行退带")
                raise RuntimeError("无法确认磁带处于可退带状态：" + (ready["output"] or f"rc={ready['returncode']}"))
        if (
            recovery is not None
            and media.get("media_serial") == recovery["spec"]["media"].get("media_serial")
        ):
            raise RuntimeError("当前是待恢复的原磁带，禁止通过恢复通道退带")
        if batch_authority is not None:
            parent, frozen_batch = batch_authority
            expected_serial = (_per_file_plan(parent, frozen_batch)["media_serial"]
                               if frozen_batch.get("cleanup_mode") == "per-file"
                               else frozen_batch["archive_selection"]["media_serial"])
            if media.get("media_serial") != expected_serial:
                raise RuntimeError("当前磁带与本批次介质不一致，未执行退带")

        created = datetime.now().astimezone().isoformat(timespec="seconds")
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        unit = f"fnos-tape-eject-{job_id.lower()}"
        history_state_file = JOBS_DIR / f"{job_id}.eject.state.json"
        spec = {
            "job_id": job_id,
            "unit": unit + ".service",
            "created_at": created,
            "drive_serial": EXPECTED_DRIVE_SERIAL,
            "st_device": st_dev,
            "nst_device": nst_dev,
            "sg_device": sg_dev,
            "ltfs_service": LTFS_SERVICE,
            "mountpoint": str(TAPE_MOUNT_DIR),
            "maintenance_flag": str(MAINTENANCE_FLAG),
            "state_file": str(history_state_file),
            "latest_state_file": str(EJECT_STATE_FILE),
            "was_mounted": mounted,
            "media": media,
        }
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        spec_path = JOBS_DIR / f"{job_id}.eject.json"
        atomic_json_file(spec_path, spec)
        state = {
            "job_id": job_id,
            "unit": spec["unit"],
            "status": "queued",
            "phase": "queued",
            "created_at": created,
            "updated_at": created,
            "drive_serial": EXPECTED_DRIVE_SERIAL,
            "media_serial": media["media_serial"],
            "was_mounted": mounted,
        }
        atomic_json_file(history_state_file, state)
        _write_current_task_state(EJECT_STATE_FILE, state)
        _bind_archive_workflow_child(batch_workflow_job_id, "eject", job_id)
        writable = f"{JOBS_DIR} {CHECKSUM_DIR} /run"
        command = [
            "systemd-run",
            "--unit=" + unit,
            "--collect",
            "--property=Type=exec",
            "--property=NoNewPrivileges=yes",
            "--property=PrivateTmp=yes",
            "--property=ProtectHome=yes",
            "--property=ProtectSystem=strict",
            "--property=ReadWritePaths=" + writable,
            "--property=ProtectKernelTunables=yes",
            "--property=ProtectKernelModules=yes",
            "--property=RestrictSUIDSGID=yes",
            "--property=LockPersonality=yes",
            "--property=MemoryDenyWriteExecute=yes",
            "--property=TimeoutStopSec=900",
            "--property=RuntimeMaxSec=1800",
            "--setenv=TAPE_MONITOR_APP_DIR=" + str(APP_DIR),
            "--setenv=TAPE_MONITOR_JOBS_DIR=" + str(JOBS_DIR),
            "--setenv=TAPE_MONITOR_EJECT_STATE=" + str(EJECT_STATE_FILE),
            "--setenv=TAPE_MONITOR_CHECKSUM_DIR=" + str(CHECKSUM_DIR),
            "--setenv=TAPE_MONITOR_OPERATION_LOCK=" + str(OPERATION_LOCK),
            "--setenv=TAPE_MONITOR_MAINTENANCE_FLAG=" + str(MAINTENANCE_FLAG),
            "--working-directory=" + str(APP_DIR),
            "/usr/bin/python3",
            str(EJECT_WORKER),
            str(spec_path),
        ]
        started = run(command, timeout=20)
        if not started["ok"]:
            state.update({
                "status": "failed",
                "phase": "launch-failed",
                "failed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "error": "启动退带任务失败：" + started["output"],
            })
            atomic_json_file(history_state_file, state)
            _write_current_task_state(EJECT_STATE_FILE, state)
            raise RuntimeError(state["error"])
        return {**state, "launcher": started}


def _batch_workflow_spec_path(job_id: str) -> Path:
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", str(job_id or "")):
        raise ValueError("批处理队列标识无效")
    return JOBS_DIR / f"{job_id}.batch.json"


def _validate_verify_selection(selection: dict) -> dict:
    if not isinstance(selection, dict) or set(selection) != {"media_serial", "items"}:
        raise RuntimeError("回读队列冻结范围无效")
    tape_catalog.safe_media_serial(selection["media_serial"])
    items = selection["items"]
    if not isinstance(items, list) or len(items) > REGISTER_QUEUE_MAX_FILES:
        raise RuntimeError("回读队列冻结文件数无效")
    paths = []
    for item in items:
        if (not isinstance(item, dict) or set(item) != {"tape_path", "size", "sha256", "generation_fingerprint"}
            or type(item["size"]) is not int or item["size"] <= 0
            or type(item["tape_path"]) is not str or tape_catalog.safe_tape_path(item["tape_path"]) != item["tape_path"]):
            raise RuntimeError("回读队列冻结文件身份无效")
        tape_catalog.safe_sha256(item["sha256"])
        tape_catalog.safe_sha256(item["generation_fingerprint"])
        paths.append(item["tape_path"])
    if len(set(paths)) != len(paths) or sum(len(p.encode("utf-8")) for p in paths) > REGISTER_QUEUE_MAX_PATH_BYTES:
        raise RuntimeError("回读队列路径范围无效")
    return selection


def _freeze_verify_selection(paths: list[str], media_serial: str) -> dict:
    items = []
    for path in paths:
        record = _read_trusted_json_file(tape_catalog.media_record_path(media_serial, path, CHECKSUM_DIR))
        if not staging_cleanup.strict_present_record(record) or not mounted_tape_record_status(record)["available"]:
            raise RuntimeError("回读目标缺少当前归档代际或不可用：" + path)
        items.append({"tape_path": path, "size": record["size"], "sha256": record["sha256"],
                      "generation_fingerprint": staging_cleanup.archive_generation_fingerprint(record)})
    return _validate_verify_selection({"media_serial": media_serial, "items": items})


def start_verify_batch_workflow(raw_paths: list[str], raw_options: dict, media_serial: str) -> dict:
    if (not isinstance(raw_options, dict) or set(raw_options) != {"cleanup", "eject"}
        or any(type(v) is not bool for v in raw_options.values()) or not isinstance(raw_paths, list)):
        raise ValueError("回读后续任务选项无效")
    paths = _normalize_verify_paths(raw_paths)
    serial = tape_catalog.safe_media_serial(media_serial)
    with BATCH_START_LOCK, TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK, operation_lock(), staging_operation_lock():
        _ensure_no_conflicting_tape_job()
        media = mounted_media_identity()
        if media["media_serial"] != serial:
            raise RuntimeError("当前磁带已变化，请刷新后重新建立回读队列")
        pending = pending_full_verify_paths(checksum_area_snapshot(serial))
        if set(paths) != set(pending):
            raise RuntimeError("待回读文件已变化，请刷新清单后重新确认")
        selection = _freeze_verify_selection(paths, serial)
        sources = {}
        if raw_options["cleanup"]:
            references = staging_checksum_references()
            for item in selection["items"]:
                path = item["tape_path"]
                record = _read_trusted_json_file(tape_catalog.media_record_path(serial, path, CHECKSUM_DIR))
                if not path.startswith("Archive/") or not staging_reference_matches_record(references.get(path), record):
                    continue
                name = path[len("Archive/"):]
                with open_regular_file_no_follow(STAGING_DIR, name) as opened:
                    info = opened[1]
                sources[name] = {"size": info.st_size, "stat_dev": info.st_dev,
                                 "stat_ino": info.st_ino, "stat_mtime_ns": info.st_mtime_ns}
        created = datetime.now().astimezone().isoformat(timespec="seconds")
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        options = {"write": False, "verify": True, **raw_options}
        spec = {"schema_version": BATCH_WORKFLOW_SCHEMA_VERSION, "job_id": job_id, "created_at": created,
                "workflow_kind": "verify", "cleanup_mode": "per-file", "names": paths,
                "options": options, "verify_selection": selection}
        if raw_options["cleanup"]:
            spec["cleanup_sources"] = sources
        state = {"schema_version": BATCH_WORKFLOW_SCHEMA_VERSION, "job_id": job_id,
                 "created_at": created, "updated_at": created, "status": "queued", "phase": "queued",
                 "workflow_kind": "verify", "cleanup_mode": "per-file", "media_serial": serial,
                 "total_files": len(paths), "completed_stages": [], "current_stage": "verify",
                 "capacity_exhausted": False, "deferred_error_count": 0, "requires_manual_review": False,
                 "message": f"已建立回读队列，共 {len(paths)} 个文件",
                 **{k + "_requested": v for k, v in options.items()}}
        atomic_json_file(_batch_workflow_spec_path(job_id), spec)
        _write_current_task_state(BATCH_STATE_FILE, state)
        return state


def _per_file_plan_path(job_id: str) -> Path:
    _batch_workflow_spec_path(job_id)  # Validate before composing a controlled path.
    return JOBS_DIR / f"{job_id}.verify-plan.json"


def _per_file_plan(state: dict, spec: dict) -> dict:
    path = _per_file_plan_path(state["job_id"])
    raw = _read_trusted_json_file(path, maximum=16 * 1024 * 1024)
    if (set(raw) != {"schema_version", "job_id", "batch_spec_sha256", "selection"}
        or raw["schema_version"] != 1 or raw["job_id"] != state["job_id"]
        or raw["batch_spec_sha256"] != tape_verify_worker.task_spec_digest(spec)
        or tape_verify_worker.task_spec_digest(raw) != state.get("verify_plan_sha256")):
        raise RuntimeError("逐文件回读计划与冻结队列不一致")
    selection = _validate_verify_selection(raw["selection"])
    cursor = state.get("verify_queue_completed_files")
    if (type(cursor) is not int or not 0 <= cursor <= len(selection["items"])
        or state.get("verify_queue_total_files") != len(selection["items"])
        or state.get("verify_queue_total_bytes") != sum(i["size"] for i in selection["items"])
        or state.get("verify_queue_completed_bytes") != sum(i["size"] for i in selection["items"][:cursor])
        or state.get("media_serial") != selection["media_serial"]):
        raise RuntimeError("逐文件回读进度与冻结计划不一致")
    return selection


def _prepare_per_file_plan(state: dict, spec: dict) -> dict:
    if state.get("verify_plan_sha256"):
        _per_file_plan(state, spec)
        return state
    path = _per_file_plan_path(state["job_id"])
    try:
        raw = _read_trusted_json_file(path, maximum=16 * 1024 * 1024)
        if (raw.get("job_id") != state["job_id"] or raw.get("schema_version") != 1
            or raw.get("batch_spec_sha256") != tape_verify_worker.task_spec_digest(spec)):
            raise RuntimeError("已有回读计划与原队列不一致")
        selection = _validate_verify_selection(raw["selection"])
    except FileNotFoundError:
        media = mounted_media_identity()
        if spec.get("workflow_kind") == "verify":
            selection = spec["verify_selection"]
            if selection["media_serial"] != media["media_serial"]:
                raise RuntimeError("请装入建立回读队列时的原磁带")
        else:
            archive = _trusted_archive_spec(state["archive_job_id"])
            if archive["media"]["media_serial"] != media["media_serial"]:
                raise RuntimeError("当前磁带与本批次写入介质不一致，不能建立回读计划")
            paths = (_selected_batch_written_paths(state, spec) if spec.get("workflow_kind") == "archive"
                     else pending_full_verify_paths(checksum_area_snapshot(media["media_serial"])))
            selection = _freeze_verify_selection(paths, media["media_serial"])
        raw = {"schema_version": 1, "job_id": state["job_id"],
               "batch_spec_sha256": tape_verify_worker.task_spec_digest(spec), "selection": selection}
        _durable_json_file(path, raw)
    state = _write_batch_workflow_state(state["job_id"], verify_plan_sha256=tape_verify_worker.task_spec_digest(raw),
        media_serial=selection["media_serial"], verify_queue_total_files=len(selection["items"]),
        verify_queue_total_bytes=sum(i["size"] for i in selection["items"]),
        verify_queue_completed_files=0, verify_queue_completed_bytes=0, verify_history=[],
        cleanup_files=0, cleanup_retained_files=0)
    _per_file_plan(state, spec)
    return state


def _per_file_stage_prefix(spec: dict) -> list[str]:
    kind = spec.get("workflow_kind", "register")
    return [] if kind == "verify" else ["write"] if kind == "archive" else ["register", "write"]


def _per_file_child_authority(job_id: str, stage: str) -> tuple[dict, dict]:
    state, spec = batch_job_snapshot(), _trusted_batch_workflow_spec(job_id)
    if (state.get("job_id") != job_id or state.get("status") != "running"
        or state.get("cleanup_mode") != "per-file" or spec.get("cleanup_mode") != "per-file"
        or state.get("phase") != {"verify": "starting-verify", "eject": "starting-eject"}[stage]
        or state.get("current_stage") != stage or state.get(stage + "_job_id") is not None
        or state.get("requires_manual_review") is not False or _task_pause_holds(job_id)
        or state.get("created_at") != spec["created_at"] or state.get("total_files") != len(spec["names"])
        or any(state.get(k + "_requested", False) is not spec["options"].get(k, False)
               for k in ("write", "verify", "cleanup", "eject")) or not spec["options"][stage]):
        raise RuntimeError("逐文件回读子任务授权已变化")
    plan = _per_file_plan(state, spec)
    prefix = _per_file_stage_prefix(spec)
    if stage == "eject":
        prefix += ["verify"] + (["cleanup"] if spec["options"]["cleanup"] else [])
        if state["verify_queue_completed_files"] != len(plan["items"]):
            raise RuntimeError("回读队列未全部完成，不能退带")
    elif state["verify_queue_completed_files"] >= len(plan["items"]):
        raise RuntimeError("回读队列已完成")
    if state.get("completed_stages") != prefix:
        raise RuntimeError("回读前序阶段尚未完成")
    return state, spec


def _per_file_verified_child(state: dict, spec: dict) -> tuple[dict, dict]:
    plan = _per_file_plan(state, spec)
    index = state["verify_queue_completed_files"]
    if index >= len(plan["items"]):
        raise RuntimeError("逐文件回读游标已结束")
    item = plan["items"][index]
    child = verify_job_snapshot()
    job_id = state.get("verify_job_id")
    if not job_id or child.get("job_id") != job_id:
        raise RuntimeError("逐文件回读子任务 authority 已变化")
    child_spec = _read_trusted_json_file(JOBS_DIR / f"{job_id}.verify.json")
    if (child_spec.get("job_id") != job_id or child.get("unit") != child_spec.get("unit")
        or child_spec.get("media_serial") != plan["media_serial"] or len(child_spec.get("items", [])) != 1
        or any(child_spec["items"][0].get(k) != v for k, v in item.items())):
        raise RuntimeError("逐文件回读子任务不属于当前冻结目标")
    if (child.get("status") != "passed" or child.get("readback_io_mode") != "o_direct"
        or child.get("full_readback_verified") is not True or child.get("requires_manual_review") is True
        or child.get("completed_files") != 1 or child.get("failed_files", 0) != 0):
        raise RuntimeError("当前文件完整回读尚未通过")
    return child, item


def _per_file_cleanup_authority(job_id: str) -> tuple[dict, dict]:
    state, spec = batch_job_snapshot(), _trusted_batch_workflow_spec(job_id)
    if (state.get("job_id") != job_id or state.get("status") != "running"
        or state.get("phase") != "starting-cleanup" or state.get("current_stage") != "cleanup"
        or state.get("requires_manual_review") is not False or _task_pause_holds(job_id)
        or spec.get("cleanup_mode") != "per-file" or state.get("cleanup_mode") != "per-file"
        or state.get("cleanup_requested") is not True or not spec["options"]["cleanup"]
        or state.get("cleanup_job_id") is not None or state.get("created_at") != spec["created_at"]
        or state.get("total_files") != len(spec["names"])
        or any(state.get(k + "_requested", False) is not spec["options"].get(k, False) for k in ("write", "verify", "eject"))
        or state.get("completed_stages") != _per_file_stage_prefix(spec)):
        raise RuntimeError("逐文件清理未获授权或前序阶段不一致")
    _per_file_verified_child(state, spec)
    return state, spec


def _batch_cleanup_allowed_names(job_id: str, spec: dict) -> set[str]:
    if spec.get("cleanup_mode") != "per-file":
        return set(spec["names"])
    state, _ = _per_file_cleanup_authority(job_id)
    plan = _per_file_plan(state, spec)
    path = plan["items"][state["verify_queue_completed_files"]]["tape_path"]
    name = path[len("Archive/"):] if path.startswith("Archive/") else None
    return {name} if name in spec.get("cleanup_sources", {}) else set()


def _per_file_cleanup_items(job_id: str, candidates: list[dict]) -> list[dict]:
    state, spec = _per_file_cleanup_authority(job_id)
    child, expected = _per_file_verified_child(state, spec)
    allowed = _batch_cleanup_allowed_names(job_id, spec)
    plan = _per_file_plan(state, spec)
    written = None
    if spec.get("workflow_kind") != "verify":
        if not state.get("archive_job_id") or expected["tape_path"] not in set(_batch_archive_written_paths(state)):
            return []
        archive_spec = _trusted_archive_spec(state["archive_job_id"])
        written = next((i for i in archive_spec["file_specs"] if 'Archive/' + i['path'] == expected['tape_path']), None)
        if not written:
            return []
    selected = []
    for candidate in candidates:
        name = candidate["name"]
        if (name not in allowed or candidate["tape_path"] != expected["tape_path"]
            or candidate["media_serial"] != plan["media_serial"]
            or any(candidate[k] != expected[k] for k in ("size", "sha256", "generation_fingerprint"))):
            continue
        source, identity = spec["cleanup_sources"][name], candidate["staging_identity"]
        if (written and any(source[k] != written[k] for k in source)) or any(
            identity[k] != source[f] for k, f in (("dev", "stat_dev"), ("ino", "stat_ino"), ("size", "size"), ("mtime_ns", "stat_mtime_ns"))):
            continue
        record = _read_trusted_json_file(tape_catalog.media_record_path(plan["media_serial"], expected["tape_path"], CHECKSUM_DIR))
        proof = record.get("cleanup_proof") or {}
        if (staging_cleanup.archive_generation_fingerprint(record) != expected["generation_fingerprint"]
            or staging_cleanup.proof_digest(proof) != candidate["proof_digest"]
            or proof.get("verification_job_id") != child["job_id"]
            or (written and record.get("archive_job_id") != state["archive_job_id"])):
            continue
        selected.append(candidate)
    return selected


def _per_file_advance(state: dict, *, cleaned: bool = False, retained: bool = False) -> dict:
    spec = _trusted_batch_workflow_spec(state["job_id"])
    child, item = _per_file_verified_child(state, spec)
    current = batch_job_snapshot()
    if current != state or state.get("status") != "running" or _task_pause_holds(state["job_id"]):
        raise RuntimeError("推进逐文件回读时原队列已变化")
    history = list(state.get("verify_history", []))
    if len(history) != state["verify_queue_completed_files"]:
        raise RuntimeError("已完成回读记录与队列进度不一致")
    history.append({"verify_job_id": child["job_id"], "cleanup_job_id": state.get("cleanup_job_id"),
                    "cleanup": "cleaned" if cleaned else "retained" if retained else "not-applicable"})
    updated = {k: v for k, v in state.items() if k not in {
        "verify_job_id", "cleanup_job_id", "cleanup_candidate_digest", "cleanup_launch_nonce", "cleanup_current_files"}}
    updated.update(phase="starting-verify", current_stage="verify", verify_history=history,
        verify_queue_completed_files=state["verify_queue_completed_files"] + 1,
        verify_queue_completed_bytes=state["verify_queue_completed_bytes"] + item["size"],
        cleanup_files=state.get("cleanup_files", 0) + int(cleaned),
        cleanup_retained_files=state.get("cleanup_retained_files", 0) + int(retained),
        updated_at=datetime.now().astimezone().isoformat(timespec="seconds"),
        message=f"已回读 {len(history)}/{state['verify_queue_total_files']} 个文件；准备继续下一文件")
    _write_current_task_state(BATCH_STATE_FILE, updated)
    return updated


def _per_file_complete(state: dict, spec: dict) -> dict:
    plan = _per_file_plan(state, spec)
    if state["verify_queue_completed_files"] != len(plan["items"]):
        raise RuntimeError("回读计划尚未结束")
    completed = _per_file_stage_prefix(spec) + ["verify"] + (["cleanup"] if spec["options"]["cleanup"] else [])
    state = _write_batch_workflow_state(state["job_id"], completed_stages=completed,
        message="全部文件已回读，逐文件清理阶段已结束")
    if spec["options"]["eject"]:
        return _write_batch_workflow_state(state["job_id"], phase="starting-eject", current_stage="eject", message="前序任务完成，准备安全退带")
    return _batch_finish(state)


def _batch_workflow_options(raw: dict) -> dict:
    if (
        not isinstance(raw, dict)
        or set(raw) not in ({"write", "verify", "eject"}, {"write", "verify", "cleanup", "eject"})
        or any(type(value) is not bool for value in raw.values())
    ):
        raise ValueError("后续任务选项无效")
    options = {**raw, "cleanup": raw.get("cleanup", False)}
    if options["cleanup"] and not (options["write"] and options["verify"]):
        raise ValueError("自动清理暂存必须同时勾选写入和完整回读校验")
    return options


def _trusted_batch_workflow_spec(job_id: str) -> dict:
    spec = _read_trusted_json_file(_batch_workflow_spec_path(job_id))
    if set(spec) - {"cleanup_sources", "workflow_kind", "archive_selection", "cleanup_mode", "verify_selection"} != {
        "schema_version", "job_id", "created_at", "names", "options",
    }:
        raise RuntimeError("批处理队列冻结 spec 结构无效")
    names = spec.get("names")
    options = spec.get("options")
    if (
        spec.get("schema_version") != BATCH_WORKFLOW_SCHEMA_VERSION
        or spec.get("job_id") != job_id
        or type(spec.get("created_at")) is not str
        or not isinstance(names, list)
        or not 1 <= len(names) <= REGISTER_QUEUE_MAX_FILES
        or any(type(name) is not str or safe_staging_path(name) != name for name in names)
        or len(set(names)) != len(names)
        or sum(len(name.encode("utf-8")) for name in names) > REGISTER_QUEUE_MAX_PATH_BYTES
    ):
        raise RuntimeError("批处理队列冻结 spec 内容无效")
    kind = spec.get("workflow_kind", "register")
    if type(kind) is not str or kind not in {"register", "archive", "verify"}:
        raise RuntimeError("批处理队列类型无效")
    if kind == "verify":
        if (type(options) is not dict or set(options) != {"write", "verify", "cleanup", "eject"}
            or any(type(v) is not bool for v in options.values()) or options["write"] or not options["verify"]
            or spec.get("cleanup_mode") != "per-file"):
            raise RuntimeError("回读队列选项无效")
        _validate_verify_selection(spec.get("verify_selection"))
        if names != [item["tape_path"] for item in spec["verify_selection"]["items"]]:
            raise RuntimeError("回读队列文件范围无效")
    else:
        options = _batch_workflow_options(options)
    if "cleanup_mode" in spec and spec["cleanup_mode"] != "per-file":
        raise RuntimeError("自动清理执行模式无效")
    if kind == "archive":
        selection = spec.get("archive_selection")
        if not options["write"] or not isinstance(selection, dict) or set(selection) != {"media_serial", "file_specs"}:
            raise RuntimeError("写入队列缺少冻结的文件与介质授权")
        tape_catalog.safe_media_serial(selection["media_serial"])
        items = selection["file_specs"]
        if not isinstance(items, list) or len(items) != len(names):
            raise RuntimeError("写入队列冻结文件范围无效")
        for name, item in zip(names, items):
            if (not isinstance(item, dict)
                or set(item) != {"path", "sha256", "size", "stat_dev", "stat_ino", "stat_mtime_ns"}
                or item["path"] != name
                or any(type(item[key]) is not int or item[key] < 0 for key in ("size", "stat_dev", "stat_ino", "stat_mtime_ns"))):
                raise RuntimeError("写入队列冻结文件身份无效")
            tape_catalog.safe_sha256(item["sha256"])
    elif "archive_selection" in spec:
        raise RuntimeError("登记队列不能携带独立写入授权")
    if kind != "verify" and "verify_selection" in spec:
        raise RuntimeError("非回读入口不能携带独立回读授权")
    if options["cleanup"]:
        sources = spec.get("cleanup_sources")
        if (
            not isinstance(sources, dict)
            or (set(sources) != set(names) if kind != "verify" else not set(sources) <= {
                path[len("Archive/"):] for path in names if path.startswith("Archive/")})
            or any(
                type(item) is not dict or set(item) != {"size", "stat_dev", "stat_ino", "stat_mtime_ns"}
                or any(type(value) is not int or value < 0 for value in item.values())
                for item in sources.values()
            )
        ):
            raise RuntimeError("自动清理缺少建立队列时冻结的暂存文件身份")
    elif "cleanup_sources" in spec:
        raise RuntimeError("未授权自动清理的队列不能携带清理文件身份")
    return spec


def _write_batch_workflow_state(job_id: str, **updates) -> dict:
    current = batch_job_snapshot()
    if current.get("job_id") != job_id or current.get("status") not in {"queued", "running"}:
        raise RuntimeError("批处理队列 authority 已变化")
    next_state = dict(current)
    next_state.update(updates)
    next_state["updated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    _write_current_task_state(BATCH_STATE_FILE, next_state)
    return next_state


def _archive_workflow_authority(job_id: str | None, stage: str) -> tuple[dict, dict] | None:
    if job_id is None:
        return None
    spec = _trusted_batch_workflow_spec(job_id)
    if spec.get("cleanup_mode") == "per-file" and stage in {"verify", "eject"}:
        return _per_file_child_authority(job_id, stage)
    if spec.get("workflow_kind", "register") != "archive":
        return None
    state = batch_job_snapshot()
    phase, child_field = {"write": ("starting-archive", "archive_job_id"),
                          "verify": ("starting-verify", "verify_job_id"),
                          "eject": ("starting-eject", "eject_job_id")}[stage]
    if (state.get("job_id") != job_id or state.get("workflow_kind") != "archive"
        or state.get("status") != "running" or state.get("phase") != phase
        or state.get("current_stage") != stage or state.get(child_field) is not None
        or state.get("requires_manual_review") is not False
        or state.get("created_at") != spec["created_at"]
        or state.get("total_files") != len(spec["names"])
        or any(state.get(key + "_requested", False) is not spec["options"].get(key, False)
               for key in ("write", "verify", "cleanup", "eject"))):
        raise RuntimeError("写入队列子任务授权已变化")
    if not spec["options"][stage]:
        raise RuntimeError("该后续操作未获授权")
    expected_completed = [] if stage == "write" else ["write"]
    if stage == "eject":
        expected_completed += [key for key in ("verify", "cleanup") if spec["options"][key]]
    if state.get("completed_stages") != expected_completed:
        raise RuntimeError("前序任务尚未完成，不能启动后续操作")
    return state, spec


def _bind_archive_workflow_child(job_id: str | None, stage: str, child_id: str) -> None:
    if _archive_workflow_authority(job_id, stage) is None:
        return
    phase, field = {"write": ("writing", "archive_job_id"), "verify": ("verifying", "verify_job_id"),
                    "eject": ("ejecting", "eject_job_id")}[stage]
    # Persist before systemd-run: a lost reply/restart cannot adopt a different
    # job or start the same stage twice. Existing workers/specs stay unchanged.
    _write_batch_workflow_state(job_id, phase=phase, **{field: child_id})


def _selected_batch_written_paths(state: dict, spec: dict) -> list[str]:
    archive = _batch_bound_archive_snapshot(state.get("archive_job_id"))
    if archive.get("status") != "passed" and not _archive_capacity_failure_is_safe(archive):
        raise RuntimeError("写入子任务尚未安全结束，不能启动回读")
    archive_spec = _trusted_archive_spec(state.get("archive_job_id"))
    if (archive_spec["files"] != spec["names"]
        or archive_spec["file_specs"] != spec["archive_selection"]["file_specs"]
        or archive_spec["media"].get("media_serial") != spec["archive_selection"]["media_serial"]):
        raise RuntimeError("写入子任务与本批次选中文件不一致")
    return _batch_archive_written_paths(state)


def start_archive_batch_workflow(raw_names: list[str], raw_options: dict, media_serial: str, *, per_file_cleanup: bool = False) -> dict:
    require_write_mode()
    if (not isinstance(raw_options, dict) or set(raw_options) != {"verify", "cleanup", "eject"}
        or any(type(value) is not bool for value in raw_options.values())):
        raise ValueError("写入后续任务选项无效")
    if type(media_serial) is not str:
        raise ValueError("必须指定当前介质序列号")
    serial = tape_catalog.safe_media_serial(media_serial)
    return start_register_batch_workflow(
        raw_names, {"write": True, **raw_options},
        workflow_kind="archive", expected_media_serial=serial,
        per_file_cleanup=per_file_cleanup,
    )


def _freeze_selected_archive(names: list[str], expected_media_serial: str, verify: bool) -> dict:
    """Read metadata only; never re-register or widen the user's selection."""
    media = mounted_media_identity()
    if media.get("media_serial") != expected_media_serial:
        raise RuntimeError("当前磁带已变化，请刷新后重新选择文件")
    eligible = set(staging_snapshot().get("eligible_files", []))
    items = []
    for name in names:
        if name not in eligible:
            raise ValueError(f"文件不可写入当前磁带，请重新选择：{name}")
        with open_regular_file_no_follow(STAGING_DIR, name) as opened:
            info = opened[1]
            with open_staging_sidecar_no_follow(STAGING_DIR, name) as sidecar:
                metadata = json.load(sidecar[0])
            if not metadata_matches_stat(metadata, info):
                raise ValueError(f"暂存文件身份与已登记元数据不一致：{name}")
        if verify and info.st_size == 0:
            raise ValueError("完整回读不支持零字节文件，请取消该文件或取消回读")
        items.append({"path": name, "sha256": tape_catalog.safe_sha256(metadata.get("sha256")),
                      "size": info.st_size, "stat_dev": info.st_dev, "stat_ino": info.st_ino,
                      "stat_mtime_ns": info.st_mtime_ns})
    return {"media_serial": expected_media_serial, "file_specs": items}


def start_register_batch_workflow(raw_names: list[str], raw_options: dict, *,
                                  workflow_kind: str = "register", expected_media_serial: str | None = None,
                                  per_file_cleanup: bool = False) -> dict:
    if workflow_kind not in {"register", "archive"}:
        raise ValueError("批处理队列类型无效")
    if not isinstance(raw_names, list) or not raw_names:
        raise ValueError("没有待登记的队列文件")
    if len(raw_names) > REGISTER_QUEUE_MAX_FILES or not all(isinstance(value, str) for value in raw_names):
        raise ValueError("待登记文件队列无效")
    names = [safe_staging_path(value) for value in raw_names]
    if len(set(names)) != len(names):
        raise ValueError("待登记队列包含重复文件")
    if sum(len(name.encode("utf-8")) for name in names) > REGISTER_QUEUE_MAX_PATH_BYTES:
        raise ValueError("待登记文件路径总长度超过安全上限")
    options = _batch_workflow_options(raw_options)
    if options["write"]:
        require_write_mode()

    with BATCH_START_LOCK, TAPE_CONTROL_LOCK, tape_start_lock(), STAGING_LOCK:
        _ensure_no_conflicting_tape_job()
        if import_job_active() or register_job_active():
            raise RuntimeError("暂存区登记或导入任务正在运行")
        if MAINTENANCE_FLAG.exists():
            raise RuntimeError("设备处于维护模式")
        if (options["write"] or options["verify"]) and not ltfs_is_mounted():
            raise RuntimeError("勾选写入或回读校验前必须先挂载 LTFS")
        selection = (_freeze_selected_archive(names, expected_media_serial, options["verify"])
                     if workflow_kind == "archive" else None)
        cleanup_sources = {}
        for name in names:
            try:
                assert_safe_regular_file(STAGING_DIR, name)
                if options["cleanup"]:
                    with open_regular_file_no_follow(STAGING_DIR, name) as opened:
                        info = opened[1]
                    cleanup_sources[name] = {
                        "size": info.st_size, "stat_dev": info.st_dev,
                        "stat_ino": info.st_ino, "stat_mtime_ns": info.st_mtime_ns,
                    }
            except (FileNotFoundError, NotADirectoryError, ValueError):
                raise FileNotFoundError(f"待登记的 staging 文件不存在或不是普通文件：{name}")

        created = datetime.now().astimezone().isoformat(timespec="seconds")
        job_id = datetime.now().astimezone().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        spec = {
            "schema_version": BATCH_WORKFLOW_SCHEMA_VERSION,
            "job_id": job_id,
            "created_at": created,
            "names": names,
            "options": options,
        }
        if options["cleanup"]:
            spec["cleanup_sources"] = cleanup_sources
            if per_file_cleanup:
                spec["cleanup_mode"] = "per-file"
        if selection is not None:
            spec.update(workflow_kind="archive", archive_selection=selection)
            if options["cleanup"]:
                spec["cleanup_sources"] = {
                    item["path"]: {key: item[key] for key in ("size", "stat_dev", "stat_ino", "stat_mtime_ns")}
                    for item in selection["file_specs"]
                }
        state = {
            "schema_version": BATCH_WORKFLOW_SCHEMA_VERSION,
            "job_id": job_id,
            "status": "queued",
            "phase": "queued",
            "created_at": created,
            "updated_at": created,
            "total_files": len(names),
            "write_requested": options["write"],
            "verify_requested": options["verify"],
            "cleanup_requested": options["cleanup"],
            "eject_requested": options["eject"],
            "completed_stages": [],
            "current_stage": "register",
            "capacity_exhausted": False,
            "deferred_error_count": 0,
            "requires_manual_review": False,
            "message": f"已建立批处理队列，准备登记 {len(names)} 个文件",
        }
        if selection is not None:
            state.update(workflow_kind="archive", current_stage="write",
                         message=f"已建立写入队列，准备写入所选 {len(names)} 个文件")
        if spec.get("cleanup_mode") == "per-file":
            state["cleanup_mode"] = "per-file"
        for field, snapshot in (
            ("baseline_register_job_id", register_job_snapshot()),
            ("baseline_archive_job_id", archive_job_snapshot()),
            ("baseline_verify_job_id", verify_job_snapshot()),
            ("baseline_eject_job_id", eject_job_snapshot()),
        ):
            previous_id = snapshot.get("job_id")
            if type(previous_id) is str and re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", previous_id):
                state[field] = previous_id
        JOBS_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        atomic_json_file(_batch_workflow_spec_path(job_id), spec)
        _write_current_task_state(BATCH_STATE_FILE, state)
        return state


def _batch_completed_stages(state: dict, *stages: str) -> list[str]:
    completed = [
        value for value in state.get("completed_stages", [])
        if value in {"register", "write", "verify", "cleanup", "eject"}
    ]
    for stage in stages:
        if stage not in completed:
            completed.append(stage)
    return completed


def _batch_finish(state: dict) -> dict:
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    errors = []
    if state.get("deferred_error_count", 0) > 0:
        unwritten = int(state.get("unwritten_files", 0))
        errors.append(f"磁带空间不足，{unwritten} 个文件未写入并保留在暂存区")
    retained = int(state.get("cleanup_retained_files", 0))
    if state.get("cleanup_requested") is True and retained:
        errors.append(f"{retained} 个本批次文件未自动清理（未写入、缺少回读授权或身份已变化）")
    if errors:
        return _write_batch_workflow_state(
            state["job_id"],
            status="failed",
            phase="completed-with-errors",
            current_stage="completed",
            completed_at=stamp,
            failed_at=stamp,
            requires_manual_review=False,
            error="；".join(errors) + "；已完成所选后续任务",
            message="队列已走完；" + "；".join(errors),
        )
    return _write_batch_workflow_state(
        state["job_id"],
        status="passed",
        phase="completed",
        current_stage="completed",
        completed_at=stamp,
        requires_manual_review=False,
        message=(("回读任务队列" if state.get("workflow_kind") == "verify" else "写入任务队列" if state.get("workflow_kind") == "archive" else "一键登记批处理队列")
                 + "已全部完成" + (f"，已清理 {state.get('cleanup_files', 0)} 个暂存副本"
                                    if state.get("cleanup_requested") is True else "")),
    )


def _batch_fail(state: dict, error: str, *, requires_manual_review: bool = False) -> dict:
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    return _write_batch_workflow_state(
        state["job_id"],
        status="failed",
        phase="failed",
        failed_at=stamp,
        requires_manual_review=requires_manual_review,
        error=str(error),
        message="批处理队列已停止",
    )


def _batch_advance_after_stage(state: dict, stage: str) -> dict:
    completed = _batch_completed_stages(state, stage)
    if stage == "register" and state.get("write_requested") is True:
        return _write_batch_workflow_state(
            state["job_id"], phase="starting-archive", current_stage="write",
            completed_stages=completed, message="登记全部完成，准备写入全部文件",
        )
    if stage in {"register", "write"} and state.get("verify_requested") is True:
        return _write_batch_workflow_state(
            state["job_id"], phase="starting-verify", current_stage="verify",
            completed_stages=completed, message="写入阶段结束，准备完整回读校验",
        )
    if stage == "verify" and state.get("cleanup_requested") is True:
        return _write_batch_workflow_state(
            state["job_id"], phase="starting-cleanup", current_stage="cleanup",
            completed_stages=completed, message="完整回读结束，准备安全清理本批次暂存副本",
        )
    if stage in {"register", "write", "verify", "cleanup"} and state.get("eject_requested") is True:
        return _write_batch_workflow_state(
            state["job_id"], phase="starting-eject", current_stage="eject",
            completed_stages=completed, message="前序任务完成，准备安全退带",
        )
    updated = _write_batch_workflow_state(
        state["job_id"], completed_stages=completed,
    )
    return _batch_finish(updated)


def _batch_cleanup_authority(job_id: str) -> tuple[dict, dict]:
    """Internal-only admission: an opted-in, frozen batch after full readback."""
    state = batch_job_snapshot()
    spec = _trusted_batch_workflow_spec(job_id)
    if spec.get("cleanup_mode") == "per-file":
        return _per_file_cleanup_authority(job_id)
    if (
        state.get("job_id") != job_id or state.get("status") != "running"
        or state.get("phase") != "starting-cleanup" or state.get("current_stage") != "cleanup"
        or state.get("requires_manual_review") is not False
        or state.get("cleanup_requested") is not True
        or spec["options"].get("cleanup") is not True
        or any(state.get(key + "_requested") is not spec["options"].get(key) for key in ("write", "verify", "eject"))
        or state.get("created_at") != spec["created_at"]
        or state.get("total_files") != len(spec["names"])
        or state.get("workflow_kind", "register") != spec.get("workflow_kind", "register")
        or state.get("completed_stages") != (["write", "verify"] if spec.get("workflow_kind") == "archive" else ["register", "write", "verify"])
        or state.get("verify_deferred_to_manual") is True
        or state.get("cleanup_job_id") is not None
    ):
        raise RuntimeError("本批次尚未完成写入和完整回读，或未授权自动清理")
    return state, spec


def _batch_cleanup_items(job_id: str, candidates: list[dict]) -> list[dict]:
    """Intersect valid proofs with this batch's exact source and archive child.

    Candidate construction and the unchanged transaction worker still validate
    the full proof, sidecar, current staging identity, namespace, and catalog CAS.
    Names alone, quick verification, or a previous batch's proof never authorize
    automatic deletion here.
    """
    state, batch_spec = _batch_cleanup_authority(job_id)
    if batch_spec.get("cleanup_mode") == "per-file":
        return _per_file_cleanup_items(job_id, candidates)
    if not state.get("archive_job_id"):
        return []
    archive = _batch_bound_archive_snapshot(state["archive_job_id"])
    if archive.get("status") != "passed" and not _archive_capacity_failure_is_safe(archive):
        raise RuntimeError("绑定的写入子任务未安全结束，不能自动清理")
    paths = set(_batch_archive_written_paths(state))
    if not paths:
        return []
    verify = verify_job_snapshot()
    if (
        not state.get("verify_job_id") or verify.get("job_id") != state["verify_job_id"]
        or verify.get("status") != "passed" or verify.get("readback_io_mode") != "o_direct"
        or verify.get("full_readback_verified") is not True
        or verify.get("proof_status") != "passed" or verify.get("requires_manual_review") is True
    ):
        raise RuntimeError("绑定的完整回读子任务未通过或未签发清理授权")
    archive_spec = _trusted_archive_spec(state["archive_job_id"])
    frozen = {item["path"]: item for item in archive_spec["file_specs"]}
    selected = []
    for item in candidates:
        name = item["name"]
        source = batch_spec["cleanup_sources"].get(name)
        written = frozen.get(name)
        if not source or not written or item["tape_path"] not in paths:
            continue
        identity = item["staging_identity"]
        if (
            any(source[key] != written[key] for key in source)
            or any(identity[key] != source[frozen_key] for key, frozen_key in (
                ("dev", "stat_dev"), ("ino", "stat_ino"), ("mtime_ns", "stat_mtime_ns"), ("size", "size")
            ))
            or item["size"] != written["size"] or item["sha256"] != written["sha256"]
            or item["media_serial"] != archive_spec["media"].get("media_serial")
        ):
            continue
        record = _read_trusted_json_file(tape_catalog.media_record_path(
            item["media_serial"], item["tape_path"], CHECKSUM_DIR,
        ))
        proof = record.get("cleanup_proof") or {}
        if (
            record.get("archive_job_id") != state["archive_job_id"]
            or record.get("archive_generation_id") != item["archive_generation_id"]
            or staging_cleanup.archive_generation_fingerprint(record) != item["generation_fingerprint"]
            or staging_cleanup.proof_digest(proof) != item["proof_digest"]
            or proof.get("verification_job_id") != state["verify_job_id"]
        ):
            continue
        selected.append(item)
    return selected


def _batch_cleanup_snapshot(state: dict) -> dict:
    child = staging_cleanup_job_snapshot()
    job_id = state.get("cleanup_job_id")
    if not job_id or child.get("job_id") != job_id:
        raise RuntimeError("自动清理子任务 authority 已变化，禁止重新启动或退带")
    spec = _read_trusted_json_file(JOBS_DIR / f"{job_id}.staging-cleanup.json")
    if (
        spec.get("job_id") != job_id or child.get("unit") != spec.get("unit")
        or spec.get("candidate_digest") != state.get("cleanup_candidate_digest")
        or spec.get("launch_nonce") != state.get("cleanup_launch_nonce")
        or child.get("launch_nonce") != state.get("cleanup_launch_nonce")
        or staging_cleanup.candidate_digest(spec.get("items", [])) != state.get("cleanup_candidate_digest")
    ):
        raise RuntimeError("自动清理子任务与冻结候选不一致，已阻止后续任务")
    return child


def _register_job_matches_batch(job: dict, spec: dict) -> bool:
    job_id = str(job.get("job_id") or "")
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id):
        return False
    try:
        frozen = _read_trusted_json_file(JOBS_DIR / f"{job_id}.register.json", maximum=256 * 1024)
    except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return frozen.get("names") == spec["names"]


def _archive_capacity_failure_is_safe(job: dict) -> bool:
    return bool(
        job.get("status") == "failed"
        and job.get("phase") == "capacity-exhausted"
        and job.get("capacity_exhausted") is True
        and job.get("requires_manual_review") is False
        and job.get("needs_recovery") is False
        and job.get("mutation_started") is False
        and job.get("mutation_committed") is True
        and type(job.get("unwritten_files")) is int
        and job["unwritten_files"] > 0
        and type(job.get("completed_files")) is int
        and job["completed_files"] >= 0
    )


class BatchArchiveSnapshotUnavailable(RuntimeError):
    """The exact bound archive state could not be read at this instant."""


class BatchArchiveAuthorityMismatch(RuntimeError):
    """The exact archive state is readable but violates its frozen authority."""


def _batch_bound_archive_snapshot(raw_job_id: str) -> dict:
    """Read the archive child already bound to a batch, never a global latest job."""
    job_id = str(raw_job_id or "")
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id):
        raise BatchArchiveAuthorityMismatch("绑定的归档任务 ID 无效")
    try:
        spec = _trusted_archive_spec(job_id)
        state_path = _archive_state_file(job_id)
        state = _read_trusted_json_file(state_path)
    except (OSError, TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BatchArchiveSnapshotUnavailable("绑定的归档任务状态暂时不可读") from exc

    requested = state.get("requested_files", state.get("files"))
    if (
        state.get("job_id") != job_id
        or state.get("unit") != spec["unit"]
        or state.get("verification_mode") != spec["verification_mode"]
        or requested != spec["files"]
        or state.get("status") not in {"queued", "running", "passed", "failed", "paused", "cancelled"}
        or type(state.get("phase")) is not str
        or not state["phase"]
        or type(state.get("results")) is not list
        or (
            state.get("media_serial") is not None
            and state.get("media_serial") != spec["media"].get("media_serial")
        )
    ):
        raise BatchArchiveAuthorityMismatch("绑定归档任务的 state 与冻结 spec 不一致")
    if state.get("status") == "running" and state.get("phase") in ARCHIVE_AUTO_VERIFY_PHASES:
        return state
    reconciled = reconcile_active_job(state, state_path)
    if reconciled.get("job_id") != job_id:
        raise BatchArchiveAuthorityMismatch("绑定归档任务在状态收敛后发生变化")
    return reconciled


def _batch_archive_written_paths(state: dict) -> list[str]:
    """Return the ordered, fully committed files from this batch's archive child."""
    archive_job_id = str(state.get("archive_job_id") or "")
    archive = _batch_bound_archive_snapshot(archive_job_id)
    spec = _trusted_archive_spec(archive_job_id)
    results = archive.get("results")
    if type(results) is not list or len(results) > len(spec["file_specs"]):
        raise BatchArchiveAuthorityMismatch("绑定归档任务的结果队列无效")
    paths = []
    for index, result in enumerate(results):
        frozen = spec["file_specs"][index]
        expected_path = f"Archive/{frozen['path']}"
        if (
            type(result) is not dict
            or result.get("archive_job_id") != archive_job_id
            or result.get("name") != frozen["path"]
            or result.get("tape_path") != expected_path
            or result.get("size") != frozen["size"]
            or result.get("sha256") != frozen["sha256"]
            or result.get("write_status") != "passed"
            or result.get("quick_verified") is not True
        ):
            raise BatchArchiveAuthorityMismatch("绑定归档任务的已写入结果与冻结队列不一致")
        paths.append(expected_path)
    return paths


def _defer_unavailable_batch_archive(state: dict) -> dict:
    failures = int(state.get("archive_snapshot_failures", 0)) + 1
    archive_job_id = str(state.get("archive_job_id") or "")
    expected_unit = f"fnos-tape-archive-{archive_job_id.lower()}.service"
    if (
        failures >= 12
        and _transient_unit_absence_proven(expected_unit)
        and operation_lock_is_free()
    ):
        return _batch_fail(
            state,
            f"写入子任务状态持续不可读（期望任务 {archive_job_id}，已重试 {failures} 次）",
            requires_manual_review=True,
        )
    return _write_batch_workflow_state(
        state["job_id"],
        archive_snapshot_failures=failures,
        message=f"正在等待已绑定的写入任务状态恢复（第 {failures} 次）",
    )


def recover_batch_workflow_archive_authority_failure(
    raw_batch_job_id: str,
    raw_archive_job_id: str,
    *,
    defer_verify: bool = False,
) -> dict:
    """Recover only the proven historical false-positive archive authority failure.

    This is an operator-only maintenance entry point.  It is intentionally not
    exposed through HTTP and must be run while the monitor service is stopped.
    """
    batch_job_id = str(raw_batch_job_id or "")
    archive_job_id = str(raw_archive_job_id or "")
    job_pattern = r"\d{8}T\d{6}-[0-9a-f]{8}"
    if not re.fullmatch(job_pattern, batch_job_id) or not re.fullmatch(job_pattern, archive_job_id):
        raise ValueError("批处理队列或归档任务标识无效")
    if type(defer_verify) is not bool:
        raise ValueError("回读延期选项无效")

    with (
        BATCH_START_LOCK,
        TAPE_CONTROL_LOCK,
        tape_start_lock(),
        TAPE_BROWSE_LOCK,
        operation_lock(),
        staging_operation_lock(),
        STAGING_LOCK,
    ):
        state = batch_job_snapshot()
        if (
            state.get("job_id") != batch_job_id
            or state.get("status") != "failed"
            or state.get("phase") != "failed"
            or state.get("current_stage") != "write"
            or state.get("requires_manual_review") is not True
            or state.get("archive_job_id") != archive_job_id
            or state.get("error") != "写入子任务 authority 已变化"
        ):
            raise RuntimeError("当前批处理队列不满足精确恢复条件")
        workflow_spec = _trusted_batch_workflow_spec(batch_job_id)
        archive = _batch_bound_archive_snapshot(archive_job_id)
        archive_spec = _trusted_archive_spec(archive_job_id)
        written_paths = _batch_archive_written_paths(state)
        if (
            archive.get("status") != "passed"
            or archive.get("phase") != "completed"
            or archive.get("write_status") != "passed"
            or archive.get("verification_mode") != "quick"
            or archive.get("completed_files") != len(archive_spec["files"])
            or len(written_paths) != len(archive_spec["files"])
            or archive_spec.get("created_at", "") < state.get("created_at", "")
        ):
            raise RuntimeError("绑定归档任务尚未形成完整、可信的写入终态")
        media = mounted_media_identity()
        if media.get("media_serial") != archive_spec["media"].get("media_serial"):
            raise RuntimeError("当前挂载介质不是该归档任务绑定的物理磁带")
        for label, child in (
            ("登记", register_job_snapshot()),
            ("回读", verify_job_snapshot()),
            ("退带", eject_job_snapshot()),
            ("回带", maintenance_job_snapshot()),
            ("删除", delete_job_snapshot()),
            ("格式化", format_job_snapshot()),
            ("导入", import_job_snapshot()),
            ("暂存清理", staging_cleanup_job_snapshot()),
        ):
            if child.get("status") in {"queued", "running"}:
                raise RuntimeError(f"{label}任务仍在运行，不能恢复批处理队列")
            if child.get("requires_manual_review") is True:
                raise RuntimeError(f"{label}任务仍需人工复核，不能恢复批处理队列")

        completed = _batch_completed_stages(state, "write")
        stamp = datetime.now().astimezone().isoformat(timespec="seconds")
        recovered = dict(state)
        recovered.update({
            "status": "running",
            "updated_at": stamp,
            "completed_stages": completed,
            "requires_manual_review": False,
            "authority_recovered_at": stamp,
            "authority_recovery_reason": "exact-bound-archive-terminal-state",
        })
        recovered.pop("failed_at", None)
        recovered.pop("error", None)
        if workflow_spec["options"]["verify"] and defer_verify:
            recovered.update({
                "status": "passed",
                "phase": "completed-with-deferred-verify",
                "current_stage": "completed",
                "completed_at": stamp,
                "verify_deferred_to_manual": True,
                "message": "登记和写入已完成；回读校验已按操作员要求延期，请稍后手动启动",
            })
        elif workflow_spec["options"]["verify"]:
            recovered.update({
                "phase": "starting-verify",
                "current_stage": "verify",
                "message": f"已确认写入任务 {archive_job_id} 完成，准备回读校验本批文件",
            })
        elif workflow_spec["options"]["eject"]:
            recovered.update({
                "phase": "starting-eject",
                "current_stage": "eject",
                "message": f"已确认写入任务 {archive_job_id} 完成，准备安全退带",
            })
        else:
            recovered.update({
                "status": "passed",
                "phase": "completed",
                "current_stage": "completed",
                "completed_at": stamp,
                "message": "已确认写入完成，批处理队列全部完成",
            })
        _write_current_task_state(BATCH_STATE_FILE, recovered)
        return recovered


def reconcile_batch_workflow() -> dict:
    """Advance the durable registration/write/readback/cleanup/eject queue."""
    if not BATCH_ORCHESTRATION_LOCK.acquire(blocking=False):
        return batch_job_snapshot()
    try:
        state = batch_job_snapshot()
        if _task_pause_holds(state.get("job_id")):
            return state
        if state.get("status") not in {"queued", "running"}:
            return state
        phase = state.get("phase")
        try:
            spec = _trusted_batch_workflow_spec(state["job_id"])
            phase = state["phase"]
            job_id = state["job_id"]
            selected_workflow = spec.get("workflow_kind") == "archive"
            per_file = spec.get("cleanup_mode") == "per-file"
            strict_children = selected_workflow or per_file
            if (state.get("cleanup_mode") != spec.get("cleanup_mode") or
                state.get("workflow_kind", "register") != spec.get("workflow_kind", "register") or any(
                state.get(key + "_requested", False) is not spec["options"].get(key, False)
                for key in ("write", "verify", "cleanup", "eject")
            )):
                return _batch_fail(state, "批处理队列选项与冻结授权不一致", requires_manual_review=True)

            if phase == "queued":
                if spec.get("workflow_kind") == "verify":
                    return _write_batch_workflow_state(job_id, status="running", phase="starting-verify",
                        current_stage="verify", message="准备启动回读任务队列")
                if selected_workflow:
                    return _write_batch_workflow_state(
                        job_id, status="running", phase="starting-archive",
                        current_stage="write", message=f"准备写入所选 {len(spec['names'])} 个文件",
                    )
                return _write_batch_workflow_state(
                    job_id, status="running", phase="starting-register",
                    current_stage="register", message="准备启动 SHA-256 登记任务",
                )

            if phase == "starting-register":
                register = register_job_snapshot()
                if (
                    register.get("job_id") != state.get("baseline_register_job_id")
                    and register.get("status") in {"queued", "running", "passed", "failed"}
                    and _register_job_matches_batch(register, spec)
                ):
                    return _write_batch_workflow_state(
                        job_id, phase="registering", register_job_id=register["job_id"],
                        message="正在登记全部文件",
                    )
                register = start_register_batch_job(
                    spec["names"], batch_workflow_job_id=job_id,
                )
                return _write_batch_workflow_state(
                    job_id, phase="registering", register_job_id=register["job_id"],
                    message="正在登记全部文件",
                )

            if phase == "registering":
                register = register_job_snapshot()
                if register.get("job_id") != state.get("register_job_id"):
                    return _batch_fail(state, "登记子任务 authority 已变化", requires_manual_review=True)
                if register.get("status") in {"queued", "running"}:
                    return state
                if register.get("status") != "passed":
                    return _batch_fail(
                        state,
                        "登记子任务失败：" + str(register.get("error") or register.get("message") or register.get("phase") or "未知错误"),
                        requires_manual_review=False,
                    )
                return _batch_advance_after_stage(state, "register")

            if phase == "starting-archive":
                archive = archive_job_snapshot()
                if (
                    not selected_workflow
                    and
                    archive.get("status") in {"queued", "running", "passed", "failed"}
                    and archive.get("verification_mode") == "quick"
                    and archive.get("job_id") != state.get("baseline_archive_job_id")
                    and archive.get("job_id") != state.get("archive_job_id")
                    and state.get("archive_job_id") is None
                    and archive.get("created_at", "") >= state.get("created_at", "")
                ):
                    return _write_batch_workflow_state(
                        job_id, phase="writing", archive_job_id=archive["job_id"],
                        message="正在写入全部文件",
                    )
                names = spec["names"] if selected_workflow else list(staging_snapshot().get("eligible_files", []))
                if not names:
                    return _batch_advance_after_stage(state, "write")
                archive = start_archive_job(
                    names, "quick", batch_workflow_job_id=job_id,
                )
                return _write_batch_workflow_state(
                    job_id, phase="writing", archive_job_id=archive["job_id"],
                    message=f"正在写入 {len(names)} 个文件",
                )

            if phase == "writing":
                try:
                    archive = _batch_bound_archive_snapshot(state.get("archive_job_id"))
                except BatchArchiveSnapshotUnavailable:
                    return _defer_unavailable_batch_archive(state)
                except BatchArchiveAuthorityMismatch as exc:
                    return _batch_fail(
                        state,
                        f"写入子任务 authority 校验失败（期望任务 {state.get('archive_job_id')}）：{exc}",
                        requires_manual_review=True,
                    )
                if state.get("archive_snapshot_failures", 0):
                    state = _write_batch_workflow_state(
                        job_id,
                        archive_snapshot_failures=0,
                        message="已恢复读取绑定的写入任务状态",
                    )
                if archive.get("status") in {"queued", "running"}:
                    return state
                if archive.get("status") == "passed":
                    return _batch_advance_after_stage(state, "write")
                if _archive_capacity_failure_is_safe(archive):
                    deferred = _write_batch_workflow_state(
                        job_id,
                        capacity_exhausted=True,
                        unwritten_files=int(archive["unwritten_files"]),
                        deferred_error_count=1,
                        message=(
                            f"磁带空间不足，已跳过其余 {archive['unwritten_files']} 个文件；"
                            "继续执行所选后续任务"
                        ),
                    )
                    return _batch_advance_after_stage(deferred, "write")
                return _batch_fail(
                    state,
                    "写入子任务失败：" + str(archive.get("error") or archive.get("message") or archive.get("phase") or "未知错误"),
                    requires_manual_review=False,
                )

            if phase == "starting-verify":
                if per_file:
                    state = _prepare_per_file_plan(state, spec)
                    plan = _per_file_plan(state, spec)
                    cursor = state["verify_queue_completed_files"]
                    if cursor == len(plan["items"]):
                        return _per_file_complete(state, spec)
                    path = plan["items"][cursor]["tape_path"]
                    verify = start_verify_job([path], batch_workflow_job_id=job_id)
                    return _write_batch_workflow_state(job_id, phase="verifying", verify_job_id=verify["job_id"],
                        message=f"正在回读第 {cursor + 1}/{len(plan['items'])} 个文件")
                verify = verify_job_snapshot()
                if (
                    not selected_workflow
                    and
                    verify.get("status") in {"queued", "running", "passed", "failed"}
                    and verify.get("origin_archive_job_id") is None
                    and verify.get("job_id") != state.get("baseline_verify_job_id")
                    and state.get("verify_job_id") is None
                    and verify.get("created_at", "") >= state.get("created_at", "")
                ):
                    return _write_batch_workflow_state(
                        job_id, phase="verifying", verify_job_id=verify["job_id"],
                        message="正在完整回读校验全部待校验文件",
                    )
                try:
                    paths = _selected_batch_written_paths(state, spec) if selected_workflow else None
                    if selected_workflow and not paths:
                        return _batch_advance_after_stage(state, "verify")
                    verify = start_verify_job(paths, batch_workflow_job_id=job_id)
                except RuntimeError as exc:
                    if str(exc) == "当前磁带没有需要完整回读校验的文件":
                        return _batch_advance_after_stage(state, "verify")
                    raise
                return _write_batch_workflow_state(
                    job_id, phase="verifying", verify_job_id=verify["job_id"],
                    message=f"正在完整回读校验 {verify.get('total_files', 0)} 个文件",
                )

            if phase == "verifying":
                verify = verify_job_snapshot()
                if verify.get("job_id") != state.get("verify_job_id"):
                    return _batch_fail(state, "回读子任务 authority 已变化", requires_manual_review=True)
                if verify.get("status") in {"queued", "running"}:
                    return state
                if verify.get("status") != "passed":
                    return _batch_fail(
                        state,
                        "回读校验失败：" + str(verify.get("error") or verify.get("message") or verify.get("phase") or "未知错误"),
                        requires_manual_review=verify.get("requires_manual_review") is True,
                    )
                if per_file:
                    child, _ = _per_file_verified_child(state, spec)
                    if not _transient_unit_absence_proven(child["unit"]):
                        return state
                    if spec["options"]["cleanup"]:
                        return _write_batch_workflow_state(job_id, phase="starting-cleanup", current_stage="cleanup",
                            message="当前文件已完整回读通过，准备清理它的暂存副本")
                    return _per_file_advance(state)
                return _batch_advance_after_stage(state, "verify")

            if phase == "starting-cleanup":
                # Use the same preflight, exact-identity checks and transactional
                # worker as manual cleanup. This private argument is never taken
                # from an HTTP request and only bypasses this exact parent batch.
                preflight = create_staging_cleanup_preflight(job_id, batch_workflow_job_id=job_id)
                if not preflight["file_count"]:
                    with STAGING_CLEANUP_PREFLIGHT_LOCK:
                        STAGING_CLEANUP_PREFLIGHTS.pop(preflight["preflight_token"], None)
                    if per_file:
                        return _per_file_advance(state, retained=bool(preflight["retained_files"]))
                    state = _write_batch_workflow_state(
                        job_id, cleanup_files=0, cleanup_retained_files=preflight["retained_files"],
                        message="本批次没有可自动清理的已回读暂存副本，未删除任何文件",
                    )
                    return _batch_advance_after_stage(state, "cleanup")
                start_staging_cleanup_job(
                    {"confirm": True, "confirmation": "确认删除", "preflight_token": preflight["preflight_token"]},
                    job_id, batch_workflow_job_id=job_id,
                )
                return batch_job_snapshot()

            if phase == "cleaning":
                try:
                    cleanup = _batch_cleanup_snapshot(state)
                except (OSError, RuntimeError, TypeError, ValueError) as exc:
                    return _batch_fail(state, str(exc), requires_manual_review=True)
                if cleanup.get("requires_manual_review") is True:
                    return _batch_fail(state, "自动清理事务需要人工复核", requires_manual_review=True)
                if cleanup.get("status") in {"queued", "running"}:
                    return state
                if cleanup.get("status") != "passed":
                    return _batch_fail(state, "自动清理失败：" + str(cleanup.get("error") or cleanup.get("phase")))
                if per_file:
                    if not _transient_unit_absence_proven(cleanup["unit"]):
                        return state
                    if cleanup.get("completed_files") != 1 or state.get("cleanup_current_files") != 1:
                        return _batch_fail(state, "逐文件清理完成数量异常", requires_manual_review=True)
                    return _per_file_advance(state, cleaned=True)
                return _batch_advance_after_stage(state, "cleanup")

            if phase == "starting-eject":
                eject = eject_job_snapshot()
                if (
                    not strict_children
                    and
                    eject.get("status") in {"queued", "running", "passed", "failed"}
                    and eject.get("job_id") != state.get("baseline_eject_job_id")
                    and state.get("eject_job_id") is None
                    and eject.get("created_at", "") >= state.get("created_at", "")
                ):
                    return _write_batch_workflow_state(
                        job_id, phase="ejecting", eject_job_id=eject["job_id"],
                        message="正在安全退带",
                    )
                eject = start_eject_job(batch_workflow_job_id=job_id)
                return _write_batch_workflow_state(
                    job_id, phase="ejecting", eject_job_id=eject["job_id"],
                    message="正在安全退带",
                )

            if phase == "ejecting":
                eject = eject_job_snapshot()
                if eject.get("job_id") != state.get("eject_job_id"):
                    return _batch_fail(state, "退带子任务 authority 已变化", requires_manual_review=True)
                if eject.get("status") in {"queued", "running"}:
                    return state
                if eject.get("status") != "passed":
                    return _batch_fail(
                        state,
                        "退带失败：" + str(eject.get("error") or eject.get("message") or eject.get("phase") or "未知错误"),
                        requires_manual_review=False,
                    )
                return _batch_advance_after_stage(state, "eject")
            return _batch_fail(state, "批处理队列阶段无效", requires_manual_review=True)
        except TapeStartLockBusy:
            return batch_job_snapshot()
        except Exception as exc:
            current = batch_job_snapshot()
            if current.get("status") not in {"queued", "running"}:
                return current
            if phase == "starting-verify" and current.get("cleanup_mode") == "per-file" and current.get("phase") == "verifying":
                # Child binding is committed before launch; a lost launch reply
                # must not create a second child or advance cleanup blindly.
                child = verify_job_snapshot()
                if child.get("job_id") == current.get("verify_job_id") and child.get("status") in {"queued", "running", "passed"}:
                    return current
            if current.get("phase") == "cleaning" and (phase == "starting-cleanup" or current.get("cleanup_mode") != "per-file"):
                # Launch may have succeeded even if the caller lost its reply.
                # Preserve the bound generation and never start a second worker.
                try:
                    cleanup = _batch_cleanup_snapshot(current)
                    if cleanup.get("status") in {"queued", "running", "passed"} and not cleanup.get("requires_manual_review"):
                        return current
                    return _batch_fail(current, f"自动清理失败：{exc}", requires_manual_review=cleanup.get("requires_manual_review") is True)
                except Exception:
                    return _batch_fail(current, f"自动清理启动状态不确定：{exc}", requires_manual_review=True)
            return _batch_fail(current, f"批处理队列推进失败：{exc}", requires_manual_review=current.get("cleanup_mode") == "per-file")
    finally:
        BATCH_ORCHESTRATION_LOCK.release()


def batch_orchestration_loop() -> None:
    while True:
        try:
            reconcile_task_control()
            reconcile_batch_workflow()
        except Exception as exc:
            print(f"batch workflow orchestration failed: {type(exc).__name__}", flush=True)
        time.sleep(BATCH_ORCHESTRATION_INTERVAL_SECONDS)


def known_media_catalog_record(media_serial: str) -> dict | None:
    """Return a trusted volume record only after at least one catalog sync."""
    try:
        serial = tape_catalog.safe_media_serial(media_serial)
        record = tape_catalog.read_json(
            tape_catalog.volume_path(serial, CHECKSUM_DIR)
        )
    except (OSError, RuntimeError, TypeError, ValueError):
        return None
    synced_at = record.get("last_catalog_sync_at")
    if record.get("media_serial") != serial or type(synced_at) is not str:
        return None
    try:
        datetime.fromisoformat(synced_at.replace("Z", "+00:00"))
    except ValueError:
        return None
    return record


def _set_auto_mount_state(
    phase: str,
    message: str,
    *,
    media_serial: str | None = None,
    known_media: bool | None = None,
    retry_after_monotonic: float | None = None,
    armed: bool | None = None,
) -> dict:
    with AUTO_MOUNT_STATE_LOCK:
        changed = any((
            AUTO_MOUNT_STATE.get("phase") != phase,
            AUTO_MOUNT_STATE.get("message") != message,
            AUTO_MOUNT_STATE.get("media_serial") != media_serial,
            AUTO_MOUNT_STATE.get("known_media") is not known_media,
        ))
        AUTO_MOUNT_STATE.update({
            "enabled": AUTO_MOUNT_KNOWN_MEDIA_ENABLED,
            "phase": phase,
            "message": message,
            "media_serial": media_serial,
            "known_media": known_media,
        })
        if retry_after_monotonic is not None:
            AUTO_MOUNT_STATE["retry_after_monotonic"] = retry_after_monotonic
        if armed is not None:
            AUTO_MOUNT_STATE["armed"] = armed
        if changed or AUTO_MOUNT_STATE.get("updated_at") is None:
            AUTO_MOUNT_STATE["updated_at"] = datetime.now().astimezone().isoformat(
                timespec="seconds"
            )
        return dict(AUTO_MOUNT_STATE)


def auto_mount_status_snapshot() -> dict:
    with AUTO_MOUNT_STATE_LOCK:
        return {
            key: AUTO_MOUNT_STATE.get(key)
            for key in (
                "enabled", "phase", "known_media", "media_serial",
                "message", "updated_at",
            )
        }


def status_with_auto_mount(force: bool = False) -> dict:
    status = get_status(force=force)
    public = dict(status)
    public["media"] = {
        **(status.get("media") or {}),
        "auto_mount": auto_mount_status_snapshot(),
    }
    public["playback"] = playback_activity_snapshot()
    return public


def maybe_auto_mount_known_media(
    status: dict,
    *,
    now_monotonic: float | None = None,
) -> dict:
    """Start LTFS for an idle, Ready cartridge with a trusted catalog history."""
    media = status.get("media") if isinstance(status, dict) else None
    media = media if isinstance(media, dict) else {}
    if not AUTO_MOUNT_KNOWN_MEDIA_ENABLED:
        return _set_auto_mount_state(
            "disabled", "已知磁带自动挂载已关闭",
            retry_after_monotonic=0.0, armed=False,
        )
    if media.get("ltfs_mounted"):
        return _set_auto_mount_state(
            "mounted", "LTFS 已挂载", retry_after_monotonic=0.0, armed=False
        )

    state = str(media.get("state") or "unknown")
    if state in {"empty", "inserted", "loading", "ejected", "cleaning"}:
        messages = {
            "empty": "等待插入已知磁带",
            "inserted": "磁带已插入，等待介质 Ready 后自动识别",
            "loading": "磁带正在装载，Ready 后将自动识别",
            "ejected": "磁带尚未取出，等待手动重新装载",
            "cleaning": "清洁带不执行 LTFS 自动挂载",
        }
        return _set_auto_mount_state(
            "waiting", messages[state], retry_after_monotonic=0.0,
            armed=state != "cleaning",
        )
    if (
        state != "ready"
        or media.get("maintenance")
        or media.get("ltfs_transitioning")
    ):
        return _set_auto_mount_state("waiting", "等待磁带机进入可挂载状态")
    if any_tape_job_active() or register_job_active() or import_job_active():
        return _set_auto_mount_state("busy", "磁带任务运行中，自动挂载正在等待")

    moment = time.monotonic() if now_monotonic is None else now_monotonic
    with AUTO_MOUNT_STATE_LOCK:
        armed = AUTO_MOUNT_STATE.get("armed") is True
        retry_after = float(AUTO_MOUNT_STATE.get("retry_after_monotonic") or 0.0)
    if not armed:
        return _set_auto_mount_state(
            "suppressed",
            "本次磁带已处理；取出后重新插入才会再次自动挂载",
        )
    if moment < retry_after:
        return auto_mount_status_snapshot()
    _set_auto_mount_state(
        "identifying",
        "正在识别磁带并核对本地目录账本",
        retry_after_monotonic=moment + AUTO_MOUNT_RETRY_SECONDS,
    )
    try:
        result = control_ltfs_service("start", known_media_only=True)
    except AutoMountUnknownMedia as exc:
        return _set_auto_mount_state(
            "unknown",
            "当前磁带不在已知目录账本中，请手动挂载或格式化",
            media_serial=exc.media_serial,
            known_media=False,
            armed=False,
        )
    except TapeStartLockBusy:
        return _set_auto_mount_state("busy", "其他任务正在启动，自动挂载将稍后重试")
    except Exception as exc:
        print(f"known-media auto mount deferred: {type(exc).__name__}", flush=True)
        return _set_auto_mount_state(
            "retrying", "自动挂载暂未启动，将稍后重试"
        )
    mounted_media = result.get("media") if isinstance(result, dict) else None
    serial = mounted_media.get("media_serial") if isinstance(mounted_media, dict) else None
    return _set_auto_mount_state(
        "mounting",
        f"已识别已知磁带 {serial}，正在自动挂载 LTFS",
        media_serial=serial,
        known_media=True,
        armed=False,
    )


def control_ltfs_service(action: str, *, known_media_only: bool = False) -> dict:
    if action not in {"start", "stop"}:
        raise ValueError("无效的 LTFS 服务操作")
    if known_media_only and action != "start":
        raise ValueError("已知磁带限制仅适用于 LTFS 挂载")
    with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK, DEVICE_PROBE_LOCK:
        recovery = _exact_recovery_pending_media_control()
        if recovery is None:
            if any_tape_job_active() or register_job_active() or import_job_active():
                raise RuntimeError("另一个磁带任务正在运行，不能改变 LTFS 挂载状态")
        else:
            _require_recovery_media_control_idle(recovery)
        if MAINTENANCE_FLAG.exists():
            raise RuntimeError("设备处于维护模式")
        media = None
        if action == "start":
            if recovery is not None and ltfs_is_mounted():
                raise RuntimeError("LTFS 已挂载，待恢复任务无需再次启动挂载")
            lock_fd = acquire_operation_lock()
            try:
                media = inspect_media_identity()
                if (
                    known_media_only
                    and known_media_catalog_record(str(media.get("media_serial") or "")) is None
                ):
                    raise AutoMountUnknownMedia(str(media.get("media_serial") or ""))
                positioned_at = datetime.now().astimezone().isoformat(timespec="seconds")
                # MAM identity is authoritative even when this is not the
                # recovery cartridge.  Persist the unmounted cartridge before
                # rejecting it so the next snapshot can offer the narrowly
                # scoped eject action.  Clear session/request fields that
                # set_current_media would otherwise merge from the cartridge
                # previously recorded in current-media.json.
                media.update({
                    "present": True,
                    "mounted": False,
                    "mount_session_id": None,
                    "mount_session_guard": None,
                    "mount_session_source": None,
                    "mount_session_guard_migrated_at": None,
                    "mount_requested_at": None,
                    "unmount_requested_at": None,
                    "positioned_at": positioned_at,
                })
                if (
                    recovery is not None
                    and media.get("media_serial")
                    != recovery["spec"]["media"].get("media_serial")
                ):
                    media["recovery_mismatch_detected_at"] = positioned_at
                    tape_catalog.set_current_media(media, CHECKSUM_DIR)
                    raise RuntimeError("当前不是待恢复的原磁带，请先安全退带")
                media["mount_requested_at"] = positioned_at
                tape_catalog.set_current_media(media, CHECKSUM_DIR)
                if READ_ONLY and str(media.get("write_protect")) != "1":
                    raise RuntimeError("只读模式要求磁带物理写保护：请安全退带，拨到锁定位置后重新插入")
            finally:
                release_operation_lock(lock_fd)
        elif recovery is not None:
            if not ltfs_is_mounted():
                raise RuntimeError("LTFS 尚未挂载，无需执行恢复卸载")
            mounted_media = mounted_media_identity()
            if (
                mounted_media.get("media_serial")
                == recovery["spec"]["media"].get("media_serial")
            ):
                raise RuntimeError("当前是待恢复的原磁带，禁止通过恢复通道卸载")
        result = run(["systemctl", action, "--no-block", LTFS_SERVICE], timeout=15)
        if not result["ok"]:
            raise RuntimeError(result["output"] or f"systemctl {action} failed")
        archive_root_initializer = None
        if action == "start" and not tape_access_policy(media)["read_only"]:
            archive_root_initializer = _schedule_archive_root_after_mount()
        with CACHE_LOCK:
            CACHE["generation"] += 1
            CACHE["at"] = 0.0
            CACHE["data"] = None
        if action == "stop":
            current_media = tape_catalog.get_current_media(CHECKSUM_DIR)
            if current_media.get("media_serial"):
                current_media.update({
                    "mounted": False,
                    "unmount_requested_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                })
                tape_catalog.set_current_media(current_media, CHECKSUM_DIR)
        return {
            "ok": True,
            "action": action,
            "service": LTFS_SERVICE,
            "media": media,
            "archive_root_initializer": archive_root_initializer,
            "message": (
                ("只读 LTFS 挂载已启动" if tape_access_policy(media)["read_only"] else "LTFS 挂载和归档目录初始化任务已启动")
                if action == "start"
                else "LTFS 正在安全卸载"
            ),
        }


def staging_inline_delete_policy(name: str, metadata: dict, file_size: int) -> tuple[bool, str | None]:
    """Permit only ordinary staged/registered files on the inline DELETE path."""
    archived_reason = "已归档暂存副本只能通过双重确认的安全清理流程删除"
    if not isinstance(metadata, dict):
        return False, archived_reason
    state = metadata.get("state", "staged")
    if (
        state not in {"staged", "registered"}
        or any(metadata.get(key) not in (None, "") for key in (
            "archive_generation_id", "archive_job_id",
        ))
    ):
        return False, archived_reason
    try:
        current = tape_catalog.get_current_media(CHECKSUM_DIR)
    except (OSError, TypeError, ValueError):
        return False, archived_reason
    serial = str(current.get("media_serial") or "") if current.get("present") is not False else ""
    if not serial:
        return True, None
    try:
        tape_path = tape_catalog.safe_tape_path(
            str(metadata.get("tape_path") or f"Archive/{safe_staging_path(name)}")
        )
        record = tape_catalog.read_json(
            tape_catalog.media_record_path(serial, tape_path, CHECKSUM_DIR)
        )
        if not record:
            return True, None
        if not staging_cleanup.strict_present_record(record):
            return False, archived_reason
        metadata_sha = tape_catalog.safe_sha256(metadata.get("sha256"))
        record_sha = tape_catalog.safe_sha256(record.get("sha256"))
    except FileNotFoundError:
        return True, None
    except (OSError, TypeError, ValueError):
        return False, archived_reason
    if (
        record.get("size") == int(file_size)
        and record_sha == metadata_sha
    ):
        return False, archived_reason
    return True, None


_TAPE_CAPACITY_CACHE_LOCK = threading.Lock()
_TAPE_CAPACITY_CACHE: dict = {}


def tape_capacity_snapshot(archive: dict, *, jobs=(), probe_idle: bool = False) -> dict:
    """Progress requests do arithmetic only; idle staging requests may refresh."""
    key = tape_capacity.mount_key(TAPE_MOUNT_DIR)
    media = tape_catalog.get_current_media(CHECKSUM_DIR) or {}
    serial = media.get('media_serial') if media.get('present') is not False else None
    pending = {'state': 'pending', 'media_serial': serial}
    if not key or not serial or MAINTENANCE_FLAG.exists():
        with _TAPE_CAPACITY_CACHE_LOCK:
            _TAPE_CAPACITY_CACHE.clear()
        return {'state': 'unavailable', 'media_serial': serial}
    # A new job or additional written bytes invalidates any older idle snapshot.
    stamp = (key, serial, archive.get('job_id'), archive.get('capacity_written_bytes'),
             archive.get('capacity_exhausted'))
    with _TAPE_CAPACITY_CACHE_LOCK:
        if _TAPE_CAPACITY_CACHE.get('key') != stamp:
            _TAPE_CAPACITY_CACHE.clear()
        cached = _TAPE_CAPACITY_CACHE.get('value')
        cached_at = _TAPE_CAPACITY_CACHE.get('at', 0)
    estimate = tape_capacity.from_job(archive, serial, key)
    if archive.get('status') in ('queued', 'running'):
        # Old in-flight workers without a baseline must not inherit stale data.
        return estimate or pending
    fallback = dict(cached) if cached else estimate or pending
    busy = any(isinstance(j, dict) and (j.get('status') in ('queued', 'running')
               or j.get('requires_manual_review')) for j in jobs)
    if not probe_idle or busy or playback_activity_snapshot().get('active'):
        return fallback
    if cached and time.monotonic() - cached_at < 30:
        return fallback
    try:
        with tape_start_lock(), operation_lock():
            maintenance_snapshot_fn = globals().get("maintenance_job_snapshot")
            maintenance_snapshot = (
                maintenance_snapshot_fn()
                if callable(maintenance_snapshot_fn)
                else {"status": "none"}
            )
            current_jobs = (archive_job_snapshot(), verify_job_snapshot(), eject_job_snapshot(),
                            reload_job_snapshot(), delete_job_snapshot(), format_job_snapshot(),
                            maintenance_snapshot,
                            batch_job_snapshot(), staging_cleanup_job_snapshot(),
                            register_job_snapshot(), import_job_snapshot())
            if any(j.get('status') in ('queued', 'running') or j.get('requires_manual_review')
                   for j in current_jobs):
                return fallback
            if MAINTENANCE_FLAG.exists() or playback_activity_snapshot().get('active'):
                return fallback
            current_media = tape_catalog.get_current_media(CHECKSUM_DIR) or {}
            if (current_media.get('media_serial') != serial or current_media.get('present') is False
                    or tape_capacity.mount_key(TAPE_MOUNT_DIR) != key):
                return pending
            value = tape_capacity.capture(TAPE_MOUNT_DIR, serial)
            if value:
                result = tape_capacity.public_snapshot(value)
                with _TAPE_CAPACITY_CACHE_LOCK:
                    _TAPE_CAPACITY_CACHE.update(key=stamp, value=result, at=time.monotonic())
                return result
    except (OSError, RuntimeError):
        pass
    return fallback


def staging_snapshot() -> dict:
    STAGING_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
    entries = []
    for relative, path, file_stat in iter_staging_files(STAGING_DIR):
        meta_path = staging_sidecar_path(STAGING_DIR, relative)
        metadata = {}
        try:
            with open_staging_sidecar_no_follow(STAGING_DIR, relative) as opened:
                metadata = json.load(opened[0])
        except (OSError, ValueError, json.JSONDecodeError):
            pass
        metadata_valid = False
        registered_sha = ""
        try:
            registered_sha = tape_catalog.safe_sha256(metadata.get("sha256"))
            recorded_relative = metadata.get("staging_relative_path") or metadata.get("relative_path") or relative
            metadata_valid = (
                metadata_matches_stat(metadata, file_stat)
                and safe_staging_path(str(recorded_relative)) == relative
            )
        except (ValueError, TypeError):
            metadata_valid = False
        if metadata_valid:
            state = metadata.get("state", "staged")
            state_label = metadata.get("state_label") or (
                "已写入磁带并读回校验" if state == "archived" else "已暂存，等待写入磁带"
            )
        elif meta_path.exists():
            state = "metadata-error"
            state_label = "元数据异常，禁止写带"
        else:
            state = "unregistered"
            if file_stat.st_size > staging_max_file_bytes():
                limit_bytes = staging_max_file_bytes()
                state_label = f"手工复制，超过单文件 {tape_settings.format_limit(limit_bytes)} 上限"
            else:
                state_label = "手工复制，待计算 SHA-256；完成后可勾选写入"
        strict_staging_identity = bool(
            metadata_valid
            and state == "archived"
            and stat.S_ISREG(file_stat.st_mode)
            and file_stat.st_nlink == 1
            and not (file_stat.st_mode & 0o022)
            and all(
                type(metadata.get(key)) is int and metadata[key] == expected
                for key, expected in (
                    ("stat_dev", file_stat.st_dev),
                    ("stat_ino", file_stat.st_ino),
                    ("stat_mtime_ns", file_stat.st_mtime_ns),
                )
            )
        )
        registerable = state == "unregistered" and 0 <= file_stat.st_size <= staging_max_file_bytes()
        entries.append({
            "name": relative,
            "basename": path.name,
            "staging_relative_path": relative,
            "size": file_stat.st_size,
            "sha256": registered_sha,
            "uploaded_at": metadata.get("uploaded_at", datetime.fromtimestamp(file_stat.st_mtime).astimezone().isoformat(timespec="seconds")),
            "state": state,
            "state_label": state_label,
            "tape_path": metadata.get("tape_path", ""),
            "archived_at": metadata.get("archived_at", ""),
            "registered": metadata_valid,
            "_archive_marked": bool(
                metadata.get("state") == "archived"
                or any(metadata.get(key) not in (None, "") for key in (
                    "archive_generation_id", "archive_job_id",
                ))
            ),
            "strict_staging_identity": strict_staging_identity,
            "cleanup_eligible": False,
            "cleanup_needs_readback": False,
            "cleanup_media_serial": None,
            "cleanup_validation_mode": None,
            "_cleanup_binding": {
                "schema_version": metadata.get("cleanup_schema_version"),
                "assurance": metadata.get("cleanup_assurance"),
                "media_serial": metadata.get("cleanup_media_serial"),
                "proof_digest": metadata.get("cleanup_proof_digest"),
                "archive_generation_id": metadata.get("archive_generation_id"),
            },
            "registerable": registerable,
            "register_blocked_reason": (
                None if registerable or state != "unregistered"
                else f"文件超过单文件 {tape_settings.format_limit(staging_max_file_bytes())}上限"
            ),
        })
    # Stable total order: newest first, canonical NFC relative path ascending on ties.
    entries.sort(key=lambda item: item["name"])
    entries.sort(key=lambda item: item["uploaded_at"], reverse=True)
    mounted = ltfs_is_mounted()
    mount_identity_deferred = False
    mount_identity_error = ""
    if mounted:
        try:
            current_media = mounted_media_identity()
        except RuntimeError as exc:
            # During format/eject/mount transitions the FUSE mount can remain
            # visible for a short time while the LTFS unit has no stable
            # InvocationID.  Keep the staging endpoint readable and disable
            # tape writes until the next poll sees a stable session.
            if MAINTENANCE_FLAG.exists():
                mounted = False
                current_media = {}
                mount_identity_deferred = True
                mount_identity_error = str(exc)
            else:
                raise
    else:
        current_media = {}
    current_media_serial = str(current_media.get("media_serial") or "") if current_media.get("present") is not False else ""
    for item in entries:
        target_path = tape_catalog.safe_tape_path(str(item.get("tape_path") or f"Archive/{item['name']}"))
        item.update({
            "target_tape_path": target_path,
            "current_media_serial": current_media_serial or None,
            "on_current_media": False,
            "eligible_for_current_media": False,
            "selected_by_default": False,
            "write_conflict": False,
            "write_blocked_reason": None,
        })
        if staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED and item["strict_staging_identity"]:
            try:
                binding = item["_cleanup_binding"]
                cleanup_media_serial = tape_catalog.safe_media_serial(
                    binding.get("media_serial")
                )
                # A mounted copy on the same medium is revalidated against the
                # live LTFS target below.  Every other copy, including all
                # copies while LTFS is unmounted, can consume its durable v4
                # O_DIRECT readback authorization without touching a drive.
                if not (mounted and cleanup_media_serial == current_media_serial):
                    cleanup_record = _read_trusted_json_file(
                        tape_catalog.media_record_path(
                            cleanup_media_serial, target_path, CHECKSUM_DIR
                        )
                    )
                    cleanup_proof = cleanup_record.get("cleanup_proof")
                    proof_valid = bool(
                        staging_cleanup.strict_present_record(cleanup_record)
                        and cleanup_record.get("media_serial") == cleanup_media_serial
                        and cleanup_record.get("tape_path") == target_path
                        and cleanup_record.get("size") == item["size"]
                        and cleanup_record.get("sha256") == item["sha256"]
                        and isinstance(cleanup_proof, dict)
                        and binding.get("schema_version") == staging_cleanup.PROOF_VERSION
                        and binding.get("assurance") == staging_cleanup.CLEANUP_PROOF_ASSURANCE
                        and binding.get("proof_digest") == staging_cleanup.proof_digest(cleanup_proof)
                        and binding.get("archive_generation_id") == cleanup_record.get("archive_generation_id")
                        and staging_cleanup.validate_readback_proof_binding(
                            cleanup_record,
                            cleanup_proof,
                            media_serial=cleanup_media_serial,
                            tape_path=target_path,
                        )
                    )
                    if proof_valid:
                        item["cleanup_eligible"] = True
                        item["cleanup_media_serial"] = cleanup_media_serial
                        item["cleanup_validation_mode"] = "offline-proof"
                        item["cleanup_proof_state"] = "ready"
            except (FileNotFoundError, OSError, RuntimeError, TypeError, ValueError, json.JSONDecodeError):
                pass
        if not mounted or not current_media_serial or not item["registered"]:
            continue
        file_status = mounted_tape_record_status({
            "tape_path": target_path,
            "size": item["size"],
        })
        if file_status["available"]:
            media_record = tape_catalog.read_json(
                tape_catalog.media_record_path(current_media_serial, target_path, CHECKSUM_DIR)
            )
            try:
                current_sha = tape_catalog.safe_sha256(media_record.get("sha256"), required=False)
            except ValueError:
                current_sha = None
            same_size = int(file_status.get("current_size", -1)) == int(item["size"])
            same_hash = bool(current_sha and current_sha == item["sha256"])
            if same_size and same_hash:
                item["on_current_media"] = True
                item["state_label"] = "当前磁带已存在"
                proof = media_record.get("cleanup_proof")
                proof_valid = False
                if (
                    staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                    and item["strict_staging_identity"]
                    and isinstance(proof, dict)
                ):
                    try:
                        binding = item["_cleanup_binding"]
                        proof_valid = (
                            binding.get("schema_version") == staging_cleanup.PROOF_VERSION
                            and binding.get("assurance") == staging_cleanup.CLEANUP_PROOF_ASSURANCE
                            and binding.get("media_serial") == current_media_serial
                            and binding.get("proof_digest") == staging_cleanup.proof_digest(proof)
                            and binding.get("archive_generation_id") == media_record.get("archive_generation_id")
                            and staging_cleanup.validate_readback_proof_binding(
                                media_record,
                                proof,
                                media_serial=current_media_serial,
                                tape_path=target_path,
                            )
                        )
                    except (OSError, RuntimeError, TypeError, ValueError):
                        proof_valid = False
                item["cleanup_eligible"] = proof_valid
                item["cleanup_media_serial"] = (
                    current_media_serial if proof_valid else None
                )
                item["cleanup_validation_mode"] = (
                    "mounted-target" if proof_valid else None
                )
                item["cleanup_needs_readback"] = bool(
                    staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                    and
                    item["strict_staging_identity"]
                    and staging_cleanup.strict_present_record(media_record)
                    and not proof_valid
                )
                item["cleanup_proof_state"] = (
                    "ready" if proof_valid
                    else (
                        "not-authorized"
                        if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                        else "missing"
                    )
                )
            else:
                item["write_conflict"] = True
                item["write_blocked_reason"] = "当前磁带存在同名文件，禁止覆盖"
                item["state_label"] = (
                    "当前磁带存在同名文件，可在回读校验区使用暂存 SHA 校验"
                    if same_size else "当前磁带存在同名但大小不同的文件，禁止覆盖"
                )
        elif file_status.get("reason") == "当前磁带文件系统中不存在":
            item["eligible_for_current_media"] = True
            item["selected_by_default"] = item["state"] != "archived"
            item["state_label"] = (
                "已写入其他磁带，可勾选写入当前磁带"
                if item["state"] == "archived" else "等待写入当前磁带"
            )
        else:
            item["write_blocked_reason"] = str(file_status.get("reason") or "无法确认当前磁带目标路径")
    usage = shutil.disk_usage(STAGING_DIR)
    used = sum(item["size"] for item in entries)
    pending = [item for item in entries if item["registered"] and item["state"] != "archived"]
    eligible = [item for item in entries if item["eligible_for_current_media"]]
    unregistered = [item for item in entries if not item["registered"]]
    job = archive_job_snapshot()
    eject = eject_job_snapshot()
    maintenance = maintenance_job_snapshot()
    verify = verify_job_snapshot()
    delete = delete_job_snapshot()
    register = register_job_snapshot()
    batch = batch_job_snapshot()
    import_job = import_job_snapshot()
    cleanup = staging_cleanup_job_snapshot()
    format_state = format_job_snapshot()
    try:
        recovery_control_context = _exact_recovery_pending_media_control()
    except RuntimeError:
        recovery_control_context = None
    recovery_media_control = None
    if recovery_control_context is not None:
        expected_recovery_media = str(
            recovery_control_context["spec"]["media"].get("media_serial") or ""
        )
        positioned_media = (
            current_media
            if mounted
            else tape_catalog.get_current_media(CHECKSUM_DIR)
        )
        positioned_serial = str(
            positioned_media.get("media_serial") or ""
        ) if positioned_media.get("present") is not False else ""
        wrong_positioned_media = bool(
            positioned_serial and positioned_serial != expected_recovery_media
        )
        recovery_media_control = {
            "job_id": recovery_control_context["state"]["job_id"],
            "expected_media_serial": expected_recovery_media,
            "positioned_media_serial": positioned_serial or None,
            "can_mount": bool(not mounted and not wrong_positioned_media),
            "can_stop": bool(mounted and wrong_positioned_media),
            "can_eject": wrong_positioned_media,
        }
    active = archive_job_active(job)
    ejecting = eject_job_active(eject)
    verifying = verify_job_active(verify)
    deleting = delete_job_active(delete)
    registering = register_job_active(register)
    batching = batch_job_active(batch)
    importing = import_job_active(import_job)
    cleaning = staging_cleanup_job_active(cleanup)
    maintaining = maintenance_job_active(maintenance)
    manual_review = next((
        (label, state)
        for label, state in (
            ("归档", job),
            ("退带", eject),
            ("回带维护", maintenance),
            ("回读校验", verify),
            ("目录移除", delete),
            ("SHA-256 登记", register),
            ("批处理队列", batch),
            ("飞牛文件夹导入", import_job),
            ("暂存清理", cleanup),
            ("格式化", format_state),
        )
        if state.get("status") == "failed"
        and state.get("requires_manual_review") is True
    ), None)
    active_register_names = private_register_job_names(register) if registering else set()
    for item in entries:
        if item["name"] not in active_register_names:
            continue
        item["registration_queued"] = True
        item["registerable"] = False
        item["state_label"] = (
            "正在计算 SHA-256"
            if item["name"] == (register.get("current_name") or register.get("name"))
            else "已加入 SHA-256 登记队列"
        )
    cleanup_eligible = [item for item in entries if item["cleanup_eligible"]]
    cleanup_needs_readback = [item for item in entries if item["cleanup_needs_readback"]]
    for item in entries:
        protected_inline_delete = bool(
            item["_archive_marked"] or item["on_current_media"]
        )
        item["inline_delete_allowed"] = not protected_inline_delete
        item["inline_delete_blocked_reason"] = (
            "已归档暂存副本只能通过双重确认的安全清理流程删除"
            if protected_inline_delete else None
        )
        item.pop("_archive_marked", None)
        item.pop("_cleanup_binding", None)
    access = tape_access_policy(tape_catalog.get_current_media(CHECKSUM_DIR) if mounted else {})
    enabled = not access["read_only"] and mounted and bool(current_media_serial) and not MAINTENANCE_FLAG.exists() and manual_review is None and not any((batching, active, ejecting, maintaining, verifying, deleting, registering, importing, cleaning)) and bool(eligible)
    if access["read_only"]:
        reason = access["reason"]
    elif manual_review is not None:
        label, blocked_job = manual_review
        reason = f"{label}任务 {blocked_job.get('job_id') or '—'} 需要人工复核，相关操作已阻断；请查看任务日志"
    elif batching:
        reason = f"批处理队列 {batch.get('job_id')} 正在运行"
    elif ejecting:
        reason = f"退带任务 {eject.get('job_id')} 正在运行"
    elif maintaining:
        reason = f"回带任务 {maintenance.get('job_id')} 正在运行"
    elif verifying:
        reason = f"回读校验任务 {verify.get('job_id')} 正在运行"
    elif deleting:
        reason = f"磁带目录删除任务 {delete.get('job_id')} 正在运行"
    elif cleaning:
        reason = f"暂存清理任务 {cleanup.get('job_id')} 正在运行"
    elif importing:
        reason = f"飞牛文件夹导入任务 {import_job.get('job_id')} 正在运行"
    elif registering:
        reason = f"SHA-256 登记任务 {register.get('job_id')} 正在运行"
    elif MAINTENANCE_FLAG.exists():
        reason = "设备处于维护模式"
    elif not mounted:
        reason = "LTFS 尚未挂载"
    elif active:
        reason = f"归档任务 {job.get('job_id')} 正在运行"
    elif not current_media_serial:
        reason = "当前挂载磁带缺少物理介质身份，禁止写入"
    elif not eligible:
        reason = "当前磁带没有可新增写入的暂存文件"
    else:
        reason = f"LTFS 已就绪，可选择 {len(eligible)} 个文件写入当前磁带；同名目标不会覆盖"
    return {
        "files": entries,
        "count": len(entries),
        "pending_count": len(pending),
        "pending_files": [item["name"] for item in pending],
        "eligible_count": len(eligible),
        "eligible_files": [item["name"] for item in eligible],
        "cleanup_eligible_count": len(cleanup_eligible),
        "cleanup_eligible_bytes": sum(item["size"] for item in cleanup_eligible),
        "cleanup_needs_readback_count": len(cleanup_needs_readback),
        "cleanup_proof_issuance_enabled": staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED,
        "cleanup_proof_issuance_reason": staging_cleanup.CLEANUP_PROOF_DISABLED_REASON,
        "current_media_serial": current_media_serial or None,
        "unregistered_count": len(unregistered),
        "used_bytes": used,
        "quota_bytes": STAGING_MAX_TOTAL_BYTES,
        "max_file_bytes": staging_max_file_bytes(),
        "disk_free_bytes": usage.free,
        "disk_total_bytes": usage.total,
        "disk_used_bytes": usage.used,
        "tape_capacity": tape_capacity_snapshot(job, probe_idle=True,
            jobs=(job, eject, maintenance, verify, delete, register, batch, import_job, cleanup, format_state)),
        "ltfs_mounted": mounted,
        "staging_read_deferred": mount_identity_deferred,
        "staging_read_deferred_reason": mount_identity_error or None,
        "access": access,
        "tape_write_enabled": enabled,
        "tape_write_reason": reason,
        "recovery_media_control_allowed": recovery_media_control is not None,
        "recovery_media_control": recovery_media_control,
        "archive_job": public_job_state(job),
        "eject_job": public_job_state(eject),
        "reload_job": public_job_state(reload_job_snapshot()),
        "maintenance_job": public_job_state(maintenance),
        "verify_job": public_job_state(verify),
        "delete_job": public_delete_job_state(delete),
        "register_job": public_register_job_state(register),
        "batch_job": public_batch_job_state(batch),
        "import_job": public_job_state(import_job),
        "staging_cleanup_job": public_staging_cleanup_job_state(cleanup),
        "format_job": public_job_state(format_state),
        "staging_path": str(STAGING_DIR),
        "import_roots": [str(path) for path in IMPORT_ROOTS],
        "safety": "浏览器文件夹和飞牛路径导入都会保留相对目录结构并逐文件登记 SHA-256；写带、回读校验、暂存清理、目录删除与退带任务互斥并串行执行。",
    }


HTML = r'''<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark">
<title>FnOS 磁带机监控</title>
<style>
:root{--cds-bg:#161616;--cds-layer:#262626;--cds-layer2:#393939;--cds-text:#f4f4f4;--cds-muted:#c6c6c6;--cds-dim:#8d8d8d;--cds-border:#393939;--cds-blue:#78a9ff;--cds-blue-strong:#0f62fe;--cds-green:#42be65;--cds-yellow:#f1c21b;--cds-red:#fa4d56}
*{box-sizing:border-box}body{margin:0;background:var(--cds-bg);color:var(--cds-text);font-family:"IBM Plex Sans","PingFang SC","Microsoft YaHei",system-ui,-apple-system,sans-serif;letter-spacing:.16px}.mast{height:48px;background:#0d0d0d;border-bottom:1px solid var(--cds-border);display:flex;align-items:center;padding:0 24px;position:sticky;top:0;z-index:5}.brand{font-size:15px;font-weight:600}.brand span{color:var(--cds-blue)}.mast .safe{margin-left:auto;font-size:12px;color:var(--cds-muted)}main{max-width:1440px;margin:auto;padding:32px}.hero{display:grid;grid-template-columns:2fr 1fr;gap:1px;background:var(--cds-border);margin-bottom:1px}.hero>div{background:var(--cds-layer);padding:32px}.eyebrow,.label{font-size:12px;color:var(--cds-muted);letter-spacing:.32px;text-transform:uppercase}.title{font-size:clamp(32px,5vw,52px);font-weight:300;margin:16px 0 8px;line-height:1.1}.subtitle{font-family:"IBM Plex Mono",ui-monospace,monospace;color:var(--cds-muted);font-size:14px}.health{display:flex;flex-direction:column;justify-content:space-between;min-height:180px}.health-value{font-size:32px;font-weight:300}.health-value.healthy{color:var(--cds-green)}.health-value.warning{color:var(--cds-yellow)}.health-value.critical{color:var(--cds-red)}.dot{width:10px;height:10px;background:currentColor;display:inline-block;margin-right:10px}.summary{color:var(--cds-muted);line-height:1.5}.toolbar{display:flex;align-items:center;background:var(--cds-layer2);padding:0 16px;height:48px;margin-bottom:24px}.time{font-family:ui-monospace,monospace;font-size:12px;color:var(--cds-muted)}button{margin-left:auto;height:48px;border:0;border-left:1px solid #161616;background:var(--cds-blue-strong);color:white;padding:0 24px;font-size:14px;cursor:pointer;border-radius:0}button:hover{background:#0353e9}button:disabled{background:#525252;cursor:wait}.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:1px;background:var(--cds-border);margin-bottom:24px}.tile{background:var(--cds-layer);padding:20px;min-height:152px}.metric{font-size:22px;font-weight:300;margin:20px 0 8px}.metric.good{color:var(--cds-green)}.metric.warn{color:var(--cds-yellow)}.metric.bad{color:var(--cds-red)}.helper{font-size:13px;color:var(--cds-muted);line-height:1.45}.panels{display:grid;grid-template-columns:1fr 1fr;gap:16px}.panel{background:var(--cds-layer);border-top:2px solid var(--cds-blue-strong)}.panel h2{font-size:18px;font-weight:400;margin:0;padding:16px;border-bottom:1px solid var(--cds-border)}.rows{padding:0 16px}.row{display:grid;grid-template-columns:160px 1fr;gap:16px;padding:12px 0;border-bottom:1px solid var(--cds-border);font-size:13px}.row:last-child{border-bottom:0}.key{color:var(--cds-muted)}.value{font-family:ui-monospace,monospace;overflow-wrap:anywhere}.badge{display:inline-flex;align-items:center;padding:4px 8px;border-radius:20px;font-size:12px}.badge.ok{color:var(--cds-green);background:#0e3e20}.badge.warn{color:var(--cds-yellow);background:#433a08}.badge.bad{color:var(--cds-red);background:#4a1015}details{background:var(--cds-layer);border-top:1px solid var(--cds-border)}summary{cursor:pointer;padding:16px;color:var(--cds-blue);font-size:14px}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#0d0d0d;color:#d6e4ff;margin:0;padding:16px;font:12px/1.6 ui-monospace,SFMono-Regular,Menlo,monospace;max-height:320px;overflow:auto}.footer{color:var(--cds-dim);font-size:12px;padding:24px 0 8px}.skeleton{animation:pulse 1.2s infinite}@keyframes pulse{50%{opacity:.45}}@media(max-width:960px){main{padding:16px}.hero{grid-template-columns:1fr}.grid{grid-template-columns:1fr 1fr}.panels{grid-template-columns:1fr}}@media(max-width:560px){.grid{grid-template-columns:1fr}.row{grid-template-columns:1fr;gap:4px}.mast{padding:0 16px}.mast .safe{display:none}.hero>div{padding:24px}}
</style>
</head>
<body>
<header class="mast"><div class="brand"><span>IBM</span> Tape Monitor · FnOS</div><div class="safe">只读模式 · 无介质操作</div></header>
<main>
<section class="hero"><div><div class="eyebrow">SCSI SEQUENTIAL-ACCESS DEVICE</div><h1 class="title" id="model">正在读取设备…</h1><div class="subtitle" id="identity">—</div></div><div class="health"><div><div class="label">总体状态</div><div class="health-value skeleton" id="health">加载中</div></div><div class="summary" id="summary">正在读取驱动与设备状态。</div></div></section>
<div class="toolbar"><div class="time" id="time">最后更新：—</div><button id="refresh" type="button">立即刷新</button></div>
<section class="grid">
<div class="tile"><div class="label">磁带介质</div><div class="metric" id="media">—</div><div class="helper" id="mediaHelp">检查 Test Unit Ready</div></div>
<div class="tile"><div class="label">内核驱动</div><div class="metric" id="drivers">—</div><div class="helper" id="driverHelp">st · sg · mpt3sas</div></div>
<div class="tile"><div class="label">SCSI 响应</div><div class="metric" id="latency">—</div><div class="helper" id="latencyHelp">Inquiry / Ready / mt status</div></div>
<div class="tile"><div class="label">TapeAlert</div><div class="metric" id="alerts">—</div><div class="helper" id="alertsHelp">读取 SCSI Log Page 0x2E</div></div>
</section>
<section class="panels">
<div class="panel"><h2>设备与节点</h2><div class="rows" id="deviceRows"></div></div>
<div class="panel"><h2>驱动与 HBA</h2><div class="rows" id="driverRows"></div></div>
<div class="panel"><h2>命令响应</h2><div class="rows" id="commandRows"></div></div>
<div class="panel"><h2>活动告警</h2><div class="rows" id="alertRows"></div></div>
</section>
<details><summary>最近内核事件</summary><pre id="kernel">—</pre></details>
<details><summary>SCSI Inquiry 原始输出</summary><pre id="inquiry">—</pre></details>
<details><summary>磁带状态原始输出</summary><pre id="mtRaw">—</pre></details>
<details><summary>TapeAlert 原始输出</summary><pre id="alertRaw">—</pre></details>
<div class="footer">FnOS Tape Monitor · 每 15 秒自动刷新 · 面板 SCD 字符需人工观察，软件无法直接读取。</div>
</main>
<script>
const $=id=>document.getElementById(id);const esc=v=>String(v??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function badge(ok,label){return `<span class="badge ${ok?'ok':'bad'}">${esc(label)}</span>`}
function row(k,v){return `<div class="row"><div class="key">${esc(k)}</div><div class="value">${v}</div></div>`}
function duration(c){return c.timed_out?'超时':`${c.duration_ms} ms`}
async function load(force=false){const b=$('refresh');b.disabled=true;b.textContent='刷新中…';try{const r=await fetch('/api/status'+(force?'?refresh=1':''),{cache:'no-store'});if(!r.ok)throw new Error(`HTTP ${r.status}`);const d=await r.json();
$('model').textContent=d.device.detected?`${d.device.vendor} ${d.device.model}`:'未检测到磁带机';$('identity').textContent=`Firmware ${d.device.firmware||'—'} · Serial ${d.device.serial||'—'} · ${d.device.sg}`;
$('health').className=`health-value ${d.health}`;$('health').innerHTML=`<span class="dot"></span>${esc(d.health_label)}`;$('summary').textContent=d.summary;$('time').textContent=`最后更新：${new Date(d.generated_at).toLocaleString()}`;
$('media').textContent=d.media.label;$('media').className=`metric ${d.media.state==='ready'?'good':d.media.state==='empty'?'warn':'bad'}`;$('mediaHelp').textContent=d.media.state==='empty'?'设备正常响应，目前没有磁带':d.commands.ready.output.split('\n').slice(-2).join(' · ');
const mods=Object.entries(d.drivers);const loaded=mods.filter(x=>x[1]).length;$('drivers').textContent=`${loaded}/${mods.length} 已加载`;$('drivers').className=`metric ${loaded===mods.length?'good':'bad'}`;$('driverHelp').textContent=mods.map(([k,v])=>`${k}:${v?'OK':'缺失'}`).join(' · ');
const cs=[d.commands.inquiry,d.commands.ready,d.commands.mt];const responsive=cs.filter(c=>!c.timed_out).length;$('latency').textContent=`${responsive}/${cs.length} 响应`;$('latency').className=`metric ${responsive===cs.length?'good':'bad'}`;$('latencyHelp').textContent=`Inquiry ${duration(cs[0])} · TUR ${duration(cs[1])} · mt ${duration(cs[2])}`;
const n=d.active_tapealerts.length;$('alerts').textContent=n?`${n} 条活动告警`:'未发现活动告警';$('alerts').className=`metric ${n?'bad':'good'}`;$('alertsHelp').textContent=d.commands.tapealert.ok?'Log Page 0x2E 读取成功':'TapeAlert页面未正常返回';
const nodes=Object.entries(d.device.nodes).map(([p,x])=>row(p,x.exists?badge(true,`${x.major}:${x.minor} · ${x.mode}`):badge(false,'不存在'))).join('');$('deviceRows').innerHTML=row('厂商',esc(d.device.vendor))+row('型号',esc(d.device.model))+row('固件',esc(d.device.firmware))+row('序列号',esc(d.device.serial))+nodes;
$('driverRows').innerHTML=mods.map(([k,v])=>row(k,badge(v,v?'已加载':'缺失'))).join('')+row('HBA',`<pre>${esc(d.hba.join('\n')||'—')}</pre>`);
$('commandRows').innerHTML=[['SCSI Inquiry',d.commands.inquiry],['Test Unit Ready',d.commands.ready],['mt status',d.commands.mt],['TapeAlert',d.commands.tapealert]].map(([n,c])=>row(n,`${badge(!c.timed_out,c.timed_out?'超时':`返回 ${c.returncode}`)} · ${duration(c)}`)).join('');
$('alertRows').innerHTML=n?d.active_tapealerts.map((x,i)=>row(`Alert ${i+1}`,esc(x))).join(''):row('当前状态',badge(true,'无活动 TapeAlert'))+row('安全模式',esc(d.safety));
$('kernel').textContent=d.kernel_events.join('\n')||'暂无相关内核事件';$('inquiry').textContent=d.commands.inquiry.output||'—';$('mtRaw').textContent=d.commands.mt.output||'—';$('alertRaw').textContent=d.commands.tapealert.output||'—';
}catch(e){$('health').className='health-value critical';$('health').textContent='面板连接失败';$('summary').textContent=e.message;}finally{b.disabled=false;b.textContent='立即刷新'}}
$('refresh').addEventListener('click',()=>load(true));load();setInterval(()=>load(false),15000);
</script>
</body></html>'''


class RestrictedThreadingHTTPServer(ThreadingHTTPServer):
    def verify_request(self, request, client_address) -> bool:
        try:
            address = ipaddress.ip_address(client_address[0])
        except ValueError:
            return False
        return any(address in network for network in ALLOWED_NETWORKS)


class Handler(BaseHTTPRequestHandler):
    server_version = "FnOSTapeMonitor/2.0"

    def local_playback_client_ip(self) -> str | None:
        """Return the effective private client IP, rejecting public-host access."""
        try:
            peer = ipaddress.ip_address(self.client_address[0])
        except ValueError:
            return None
        if not playback_address_is_lan(peer):
            return None
        raw_host = self.headers.get("Host", "").strip()
        parsed_host = urlparse("//" + raw_host)
        hostname = (parsed_host.hostname or "").lower().rstrip(".")
        if (
            not hostname
            or parsed_host.username is not None
            or parsed_host.password is not None
            or parsed_host.path
            or parsed_host.params
            or parsed_host.query
            or parsed_host.fragment
        ):
            return None
        try:
            host_address = ipaddress.ip_address(hostname)
        except ValueError:
            local_host = (
                hostname in PLAYBACK_LOCAL_HOSTS
                or hostname.endswith(".local")
                or "." not in hostname
            )
        else:
            local_host = playback_address_is_lan(host_address)
        if not local_host:
            return None

        effective = peer
        if peer.is_loopback:
            forwarded = self.headers.get("X-Forwarded-For", "").split(",")[-1].strip()
            real_ip = self.headers.get("X-Real-IP", "").strip()
            forwarded_values = [value for value in (forwarded, real_ip) if value]
            resolved: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = []
            for value in forwarded_values:
                try:
                    candidate = ipaddress.ip_address(value)
                except ValueError:
                    return None
                if not playback_address_is_lan(candidate):
                    return None
                resolved.append(candidate)
            if resolved and any(item != resolved[0] for item in resolved[1:]):
                return None
            if resolved:
                effective = resolved[0]
            elif hostname not in {"localhost", "127.0.0.1", "::1"}:
                # A reverse proxy must preserve the real client IP; otherwise
                # public and LAN clients cannot be distinguished safely.
                return None
        return str(effective)

    def playback_post_client_ip(self) -> str | None:
        """Require a same-origin LAN browser request before issuing a token."""
        client_ip = self.local_playback_client_ip()
        if client_ip is None:
            return None
        if self.headers.get("Sec-Fetch-Site", "").strip().lower() not in {
            "", "same-origin",
        }:
            return None
        raw_host = self.headers.get("Host", "").strip()
        origin = self.headers.get("Origin", "").strip()
        if not raw_host or not origin:
            return None
        parsed_host = urlparse("//" + raw_host)
        parsed_origin = urlparse(origin)
        scheme = parsed_origin.scheme.lower()
        if (
            scheme not in {"http", "https"}
            or not parsed_origin.hostname
            or parsed_host.hostname != parsed_origin.hostname
            or parsed_host.username is not None
            or parsed_host.password is not None
            or parsed_host.path
            or parsed_host.params
            or parsed_host.query
            or parsed_host.fragment
            or parsed_origin.username is not None
            or parsed_origin.password is not None
            or parsed_origin.path
            or parsed_origin.params
            or parsed_origin.query
            or parsed_origin.fragment
        ):
            return None
        try:
            default_port = 443 if scheme == "https" else 80
            if (parsed_host.port or default_port) != (parsed_origin.port or default_port):
                return None
        except ValueError:
            return None
        return client_ip

    def trusted_public_playback_client_ip(self) -> str | None:
        """Resolve a client only through the configured loopback public proxy."""
        try:
            peer = ipaddress.ip_address(self.client_address[0])
        except ValueError:
            return None
        if not peer.is_loopback:
            return None
        raw_host = self.headers.get("Host", "").strip()
        parsed_host = urlparse("//" + raw_host)
        hostname = (parsed_host.hostname or "").lower().rstrip(".")
        if (
            not hostname
            or parsed_host.username is not None
            or parsed_host.password is not None
            or parsed_host.path
            or parsed_host.params
            or parsed_host.query
            or parsed_host.fragment
        ):
            return None
        try:
            header_port = parsed_host.port
        except ValueError:
            return None
        forwarded_proto = self.headers.get("X-Forwarded-Proto", "").strip().lower()
        if "," in forwarded_proto or (
            forwarded_proto and forwarded_proto not in {"http", "https"}
        ):
            return None

        forwarded_port_raw = self.headers.get("X-Forwarded-Port", "").strip()
        forwarded_port = None
        if forwarded_port_raw:
            if (
                "," in forwarded_port_raw
                or not forwarded_port_raw.isascii()
                or not forwarded_port_raw.isdigit()
            ):
                return None
            forwarded_port = int(forwarded_port_raw)
            if not 1 <= forwarded_port <= 65535:
                return None

        forwarded_host_raw = self.headers.get("X-Forwarded-Host", "").strip()
        forwarded_hostname = None
        forwarded_host_port = None
        if forwarded_host_raw:
            if "," in forwarded_host_raw:
                return None
            parsed_forwarded_host = urlparse("//" + forwarded_host_raw)
            forwarded_hostname = (
                parsed_forwarded_host.hostname or ""
            ).lower().rstrip(".")
            if (
                not forwarded_hostname
                or parsed_forwarded_host.username is not None
                or parsed_forwarded_host.password is not None
                or parsed_forwarded_host.path
                or parsed_forwarded_host.params
                or parsed_forwarded_host.query
                or parsed_forwarded_host.fragment
            ):
                return None
            try:
                forwarded_host_port = parsed_forwarded_host.port
            except ValueError:
                return None
            if forwarded_hostname != hostname:
                return None

        def origin_matches_proxy(origin: tuple[str, str, int]) -> bool:
            scheme, origin_hostname, origin_port = origin
            if origin_hostname != hostname:
                return False
            if header_port is not None and header_port != origin_port:
                return False
            if header_port is None and origin_port != (443 if scheme == "https" else 80):
                return False
            if forwarded_port is not None and forwarded_port != origin_port:
                return False
            if forwarded_host_port is not None and forwarded_host_port != origin_port:
                return False
            if not forwarded_proto or forwarded_proto == scheme:
                return True
            # FRPS terminates its HTTP vhost on a private clear-text listener and
            # overwrites X-Forwarded-Proto, while preserving the original public
            # HTTPS port/host supplied by OpenResty. The compatibility case stays
            # narrow so public playback remains bound to the configured HTTPS
            # origin and to the authenticated OpenResty path.
            return bool(
                forwarded_proto == "http"
                and scheme == "https"
                and origin_port == 443
                and forwarded_port == 443
                and forwarded_hostname == hostname
            )

        matching_origins = [
            origin
            for origin in TRUSTED_REGISTER_ORIGINS
            if origin_matches_proxy(origin)
        ]
        if len(matching_origins) != 1:
            return None
        scheme, _host, origin_port = matching_origins[0]
        if header_port is not None and header_port != origin_port:
            return None
        if header_port is None and origin_port != (443 if scheme == "https" else 80):
            return None

        real_raw = self.headers.get("X-Real-IP", "").strip()
        xff_values = [
            value.strip()
            for value in self.headers.get("X-Forwarded-For", "").split(",")
            if value.strip()
        ]
        if len(xff_values) > 8:
            return None
        try:
            real = ipaddress.ip_address(real_raw) if real_raw else None
            forwarded = ipaddress.ip_address(xff_values[0]) if xff_values else None
        except ValueError:
            return None
        if real is not None and forwarded is not None and real != forwarded:
            return None
        effective = real or forwarded
        if effective is None or effective.is_unspecified or effective.is_multicast:
            return None
        return str(effective)

    def web_playback_context(self) -> dict | None:
        """Return LAN-direct or trusted-public-transcode-only access context."""
        client_ip = self.local_playback_client_ip()
        if client_ip is not None:
            return {"client_ip": client_ip, "scope": "lan"}
        client_ip = self.trusted_public_playback_client_ip()
        if client_ip is not None:
            return {"client_ip": client_ip, "scope": "public-transcode"}
        return None

    def web_transcode_post_context(self) -> dict | None:
        """Require a same-origin browser POST for either playback scope."""
        context = self.web_playback_context()
        if context is None:
            return None
        if context["scope"] == "lan":
            client_ip = self.playback_post_client_ip()
            if client_ip != context["client_ip"]:
                return None
            return context
        if not self.trusted_cleanup_proxy_request():
            return None
        return context

    def send_bytes(
        self,
        code: int,
        content_type: str,
        body: bytes,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if "Cache-Control" not in (extra_headers or {}):
            self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; media-src 'self' blob:; worker-src 'self' blob:")
        for name, value in (extra_headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def session_identity(self, *, create: bool = False) -> tuple[str | None, str | None]:
        moment = time.monotonic()
        raw = None
        try:
            cookie = SimpleCookie(self.headers.get("Cookie", ""))
            raw = cookie["tape_session"].value if "tape_session" in cookie else None
        except Exception:
            raw = None
        with HTTP_SESSION_LOCK:
            for key, expiry in list(HTTP_SESSIONS.items()):
                if expiry <= moment:
                    HTTP_SESSIONS.pop(key, None)
            if raw and HTTP_SESSIONS.get(raw, 0) > moment:
                HTTP_SESSIONS[raw] = moment + HTTP_SESSION_TTL_SECONDS
                return raw, None
            if not create:
                return None, None
            while len(HTTP_SESSIONS) >= 64:
                HTTP_SESSIONS.pop(next(iter(HTTP_SESSIONS)))
            session_id = secrets.token_urlsafe(32)
            HTTP_SESSIONS[session_id] = moment + HTTP_SESSION_TTL_SECONDS
        header = f"tape_session={session_id}; Path=/; Max-Age={HTTP_SESSION_TTL_SECONDS}; HttpOnly; SameSite=Strict"
        return session_id, header

    def read_json_body(self, maximum: int = 65536) -> dict:
        if self.headers.get("Content-Type", "").split(";", 1)[0].strip().lower() != "application/json":
            raise ValueError("请求必须使用 application/json")
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError as exc:
            raise ValueError("Content-Length 无效") from exc
        if length <= 0 or length > maximum:
            raise ValueError("请求体为空或过大")
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw)
        except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            raise ValueError("JSON 请求体无效") from exc
        if not isinstance(data, dict):
            raise ValueError("JSON 顶层必须是对象")
        return data

    def trusted_cleanup_proxy_request(self) -> bool:
        """Accept an exact configured same-origin request from loopback proxy only."""
        try:
            proxy_address = ipaddress.ip_address(self.client_address[0])
        except ValueError:
            return False
        if not proxy_address.is_loopback:
            return False
        fetch_site = self.headers.get("Sec-Fetch-Site", "").strip().lower()
        if fetch_site and fetch_site != "same-origin":
            return False
        raw_host = self.headers.get("Host", "").strip()
        origin = self.headers.get("Origin", "").strip()
        if not raw_host or not origin:
            return False
        parsed_host = urlparse("//" + raw_host)
        parsed_origin = urlparse(origin)
        if (
            parsed_host.username is not None
            or parsed_host.password is not None
            or parsed_host.path
            or parsed_host.params
            or parsed_host.query
            or parsed_host.fragment
            or parsed_origin.username is not None
            or parsed_origin.password is not None
            or parsed_origin.path
            or parsed_origin.params
            or parsed_origin.query
            or parsed_origin.fragment
        ):
            return False
        scheme = parsed_origin.scheme.lower()
        host = (parsed_origin.hostname or "").lower()
        request_host = (parsed_host.hostname or "").lower()
        if scheme not in {"http", "https"} or not host or request_host != host:
            return False
        try:
            origin_port = parsed_origin.port or (443 if scheme == "https" else 80)
            request_port = parsed_host.port or (443 if scheme == "https" else 80)
        except ValueError:
            return False
        return bool(
            origin_port == request_port
            and (scheme, host, origin_port) in TRUSTED_REGISTER_ORIGINS
        )

    def register_request_guard(self) -> tuple[int, str] | None:
        raw_host = self.headers.get("Host", "").strip()
        parsed_host = urlparse("//" + raw_host)
        request_host = (parsed_host.hostname or "").lower()
        if (
            not request_host
            or parsed_host.username is not None
            or parsed_host.password is not None
            or parsed_host.path
            or parsed_host.params
            or parsed_host.query
            or parsed_host.fragment
        ):
            return 421, "登记请求 Host 不受信任"
        try:
            request_header_port = parsed_host.port
        except ValueError:
            return 421, "登记请求 Host 不受信任"
        local_host = str(self.connection.getsockname()[0]).lower()
        allowed_hosts = {"localhost", "127.0.0.1", "::1", local_host}
        if HOST not in {"", "0.0.0.0", "::"}:
            allowed_hosts.add(HOST.lower())
        local_host_allowed = request_host in allowed_hosts
        origin = self.headers.get("Origin", "").strip()
        normalized_origin = None
        if origin:
            parsed_origin = urlparse(origin)
            origin_scheme = parsed_origin.scheme.lower()
            origin_host = (parsed_origin.hostname or "").lower()
            try:
                origin_port = parsed_origin.port or (443 if origin_scheme == "https" else 80)
            except ValueError:
                return 403, "登记请求 Origin 不受信任"
            request_port = request_header_port or (443 if origin_scheme == "https" else 80)
            if (
                origin_scheme not in {"http", "https"}
                or not origin_host
                or parsed_origin.username is not None
                or parsed_origin.password is not None
                or parsed_origin.path
                or parsed_origin.params
                or parsed_origin.query
                or parsed_origin.fragment
                or origin_host != request_host
                or origin_port != request_port
            ):
                return 403, "登记请求 Origin 不受信任"
            normalized_origin = (origin_scheme, origin_host, origin_port)
        direct_origin_allowed = (
            normalized_origin in DIRECT_REGISTER_ORIGINS
            and self.headers.get("Sec-Fetch-Site", "").lower() in {"", "same-origin"}
            and any(ipaddress.ip_address(self.client_address[0]) in network for network in ALLOWED_NETWORKS)
        )
        if not local_host_allowed and not direct_origin_allowed:
            try:
                proxy_address = ipaddress.ip_address(self.client_address[0])
            except ValueError:
                return 421, "登记请求 Host 不受信任"
            if not proxy_address.is_loopback or normalized_origin not in TRUSTED_REGISTER_ORIGINS:
                return 421, "登记请求 Host 不受信任"
        client = str(self.client_address[0])
        moment = time.monotonic()
        with REGISTER_RATE_LOCK:
            recent = [value for value in REGISTER_RATE_ATTEMPTS.get(client, []) if moment - value < REGISTER_RATE_WINDOW_SECONDS]
            if len(recent) >= REGISTER_RATE_MAX_REQUESTS:
                REGISTER_RATE_ATTEMPTS[client] = recent
                return 429, "登记请求过于频繁，请稍后重试"
            recent.append(moment)
            REGISTER_RATE_ATTEMPTS[client] = recent
        return None

    def send_public_catalog(self, raw_path: str) -> None:
        prefix = "/catalog/"
        pieces = raw_path[len(prefix):].split("/") if raw_path.startswith(prefix) else []
        try:
            if len(pieces) != 2 or not all(pieces):
                raise FileNotFoundError("公开目录链接无效或已撤销")
            media_serial = tape_catalog.safe_media_serial(unquote(pieces[0]))
            token = unquote(pieces[1])
            if not tape_label.public_catalog_token_valid(media_serial, token, CHECKSUM_DIR):
                raise FileNotFoundError("公开目录链接无效或已撤销")
            snapshot = tape_label.catalog_label_snapshot(media_serial, CHECKSUM_DIR)
            template = DIRECTORY_HTML_PATH.read_text(encoding="utf-8")
            placeholder = "__CATALOG_DATA_JSON__"
            if template.count(placeholder) != 1:
                raise RuntimeError("公开目录页面模板占位符无效")
            catalog_json = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
            # 避免 catalog 中的文件名闭合内联 script 标签。
            catalog_json = (
                catalog_json.replace("&", "\\u0026")
                .replace("<", "\\u003c")
                .replace(">", "\\u003e")
                .replace("\u2028", "\\u2028")
                .replace("\u2029", "\\u2029")
            )
            page = template.replace(placeholder, catalog_json).encode("utf-8")
            self.send_bytes(200, "text/html; charset=utf-8", page)
        except (ValueError, FileNotFoundError):
            page = "<!doctype html><meta charset=utf-8><title>目录不可用</title><p>公开目录链接无效或已撤销。</p>"
            self.send_bytes(404, "text/html; charset=utf-8", page.encode("utf-8"))
        except RuntimeError as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except OSError as exc:
            self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": f"读取公开目录页面失败：{exc}"}))

    def send_tape_file(self, raw_path: str) -> None:
        response_started = False
        if self.local_playback_client_ip() is None:
            self.send_bytes(
                403,
                "application/json; charset=utf-8",
                json_bytes({"error": "磁带原文件仅允许通过受信任的局域网访问"}),
            )
            return
        try:
            relative, target = safe_tape_relative_path(raw_path)
            if not relative:
                raise ValueError("必须指定磁带文件路径")
            eject = eject_job_snapshot()
            if eject_job_active(eject):
                raise RuntimeError(f"退带任务 {eject.get('job_id')} 正在运行，暂不允许下载")
            if archive_job_active() or verify_job_active() or delete_job_active() or maintenance_job_active():
                raise RuntimeError("磁带任务运行中，暂不允许下载以避免磁带来回寻道")
            if not ltfs_is_mounted():
                raise RuntimeError("LTFS 尚未挂载")
            if target.is_symlink() or not target.is_file():
                raise FileNotFoundError("磁带文件不存在")
            with TAPE_BROWSE_LOCK:
                eject = eject_job_snapshot()
                if eject_job_active(eject):
                    raise RuntimeError(f"退带任务 {eject.get('job_id')} 正在运行，暂不允许下载")
                if archive_job_active() or verify_job_active() or delete_job_active() or maintenance_job_active():
                    raise RuntimeError("磁带任务运行中，暂不允许下载以避免磁带来回寻道")
                with open_regular_file_no_follow(TAPE_MOUNT_DIR, relative) as opened:
                    stream, file_info = opened
                    content_type = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
                    fallback = target.name.encode("ascii", "ignore").decode() or "download"
                    fallback = fallback.replace('"', "_").replace("\\", "_")
                    encoded = quote(target.name, safe="")
                    self.send_response(200)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Content-Length", str(file_info.st_size))
                    self.send_header("Content-Disposition", f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("X-Content-Type-Options", "nosniff")
                    self.send_header("X-Frame-Options", "DENY")
                    self.send_header("Referrer-Policy", "no-referrer")
                    self.end_headers()
                    response_started = True
                    if self.command == "HEAD":
                        return
                    shutil.copyfileobj(stream, self.wfile, length=4 * 1024 * 1024)
        except ValueError as exc:
            self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except FileNotFoundError as exc:
            self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except RuntimeError as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except (BrokenPipeError, ConnectionResetError):
            pass
        except OSError as exc:
            if response_started:
                return
            try:
                self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": f"读取磁带文件失败：{exc}"}))
            except OSError:
                pass

    def send_tape_playback(self, raw_token: str) -> None:
        response_started = False
        range_started = time.monotonic()
        range_source = "metadata"
        range_outcome = "failed"
        range_start = -1
        range_end = -1
        range_length = 0
        client_ip = self.local_playback_client_ip()
        if client_ip is None:
            self.send_bytes(
                403,
                "application/json; charset=utf-8",
                json_bytes({"error": "磁带播放仅允许通过局域网访问"}),
            )
            return
        try:
            record = resolve_playback_token(raw_token, client_ip)
            range_header = self.headers.get("Range")
            if_range = self.headers.get("If-Range", "").strip()
            if if_range and if_range != record["etag"]:
                range_header = None
            try:
                start, end, partial = parse_http_byte_range(
                    range_header, int(record["size"])
                )
            except ValueError:
                self.send_response(416)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Range", f"bytes */{record['size']}")
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Length", "0")
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.end_headers()
                range_outcome = "unsatisfiable"
                return
            open_ended_range = bool(
                partial
                and re.fullmatch(
                    r"bytes=\d+-", str(range_header or "").strip(), re.I
                )
            )
            disk_cache = playback_disk_cache_for_record(record)
            if self.command != "HEAD" and disk_cache is None:
                disk_cache = ensure_playback_disk_cache(record)
            # Keep open-ended requests bounded only while their full remainder
            # is not yet on disk.  Once cached, returning a normal long Range
            # avoids forcing Infuse through thousands of 8 MiB HTTP requests.
            if open_ended_range and not (
                disk_cache is not None and disk_cache.is_cached(start, end)
            ):
                end = min(end, start + PLAYBACK_OPEN_RANGE_MAX_BYTES - 1)
            length = end - start + 1
            range_start, range_end, range_length = start, end, length

            def send_headers() -> None:
                nonlocal response_started
                filename = str(record["filename"])
                fallback = filename.encode("ascii", "ignore").decode() or "media"
                fallback = fallback.replace('"', "_").replace("\\", "_")
                encoded = quote(filename, safe="")
                self.send_response(206 if partial else 200)
                self.send_header("Content-Type", str(record["content_type"]))
                self.send_header("Content-Length", str(length))
                self.send_header("Accept-Ranges", "bytes")
                if partial:
                    self.send_header(
                        "Content-Range", f"bytes {start}-{end}/{record['size']}"
                    )
                self.send_header(
                    "Content-Disposition",
                    f"inline; filename=\"{fallback}\"; filename*=UTF-8''{encoded}",
                )
                self.send_header("ETag", str(record["etag"]))
                self.send_header(
                    "Cache-Control",
                    "private, "
                    f"max-age={PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS}, "
                    "no-transform",
                )
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("X-Frame-Options", "SAMEORIGIN")
                self.send_header("Referrer-Policy", "no-referrer")
                self.end_headers()
                response_started = True

            @contextmanager
            def validated_stream():
                _ensure_no_conflicting_tape_job()
                media = mounted_media_identity()
                if str(media.get("media_serial")) != record["media_serial"]:
                    raise RuntimeError("播放链接绑定的磁带已更换")
                relative, target = safe_tape_relative_path(record["path"])
                if target.is_symlink() or not target.is_file():
                    raise FileNotFoundError("播放文件不存在")
                with open_regular_file_no_follow(TAPE_MOUNT_DIR, relative) as opened:
                    stream, info = opened
                    if _playback_file_identity(info) != tuple(record["identity"]):
                        raise RuntimeError("播放文件在链接签发后发生变化")
                    yield stream

            if disk_cache is not None:
                if self.command == "HEAD":
                    with playback_request_activity():
                        disk_cache.touch()
                        send_headers()
                    range_source = "disk-cache-metadata"
                    range_outcome = "completed"
                    return
                was_cached = disk_cache.is_cached(start, end)
                range_source = "disk-cache" if was_cached else "disk-cache-wait"
                with playback_request_activity(), disk_cache.reader(start, end):
                    self.connection.settimeout(PLAYBACK_SOCKET_TIMEOUT_SECONDS)
                    offset = start
                    if was_cached:
                        if playback_client_disconnected(self.connection):
                            raise ConnectionResetError(
                                "播放客户端在缓存发送前已断开"
                            )
                        send_headers()
                        self.wfile.flush()
                        sent = disk_cache.send_cached_range(
                            self.connection,
                            start,
                            end,
                            cancelled=lambda: playback_client_disconnected(
                                self.connection
                            ),
                        )
                        if sent:
                            range_source = "disk-cache-sendfile"
                            offset += sent
                    while offset <= end:
                        payload = disk_cache.read_when_available(
                            offset,
                            min(PLAYBACK_DISK_CACHE_CHUNK_BYTES, end - offset + 1),
                            cancelled=lambda: playback_client_disconnected(
                                self.connection
                            ),
                        )
                        if not response_started:
                            if playback_client_disconnected(self.connection):
                                raise ConnectionResetError(
                                    "播放客户端在首批缓存数据就绪前已断开"
                                )
                            send_headers()
                        for chunk_start in range(
                            0, len(payload), PLAYBACK_STREAM_CHUNK_BYTES
                        ):
                            self.wfile.write(
                                payload[
                                    chunk_start:chunk_start + PLAYBACK_STREAM_CHUNK_BYTES
                                ]
                            )
                        offset += len(payload)
                    self.wfile.flush()
                range_outcome = "completed"
                return

            with playback_request_activity(), tape_playback_lock():
                cached = None if self.command == "HEAD" else playback_memory_cache_get(
                    str(record["etag"]), start, end
                )
                if cached is not None or self.command == "HEAD":
                    # Cached bytes do not touch LTFS payload data.  The shared
                    # lifecycle lease prevents eject/unmount/write while allowing
                    # this reply to run beside the one serialized physical reader.
                    with validated_stream():
                        send_headers()
                        if self.command != "HEAD":
                            range_source = "memory"
                            self.wfile.write(cached)
                        range_outcome = "completed"
                        return

                sent = 0
                prefix = playback_memory_cache_prefix(str(record["etag"]), start, end)
                if prefix:
                    # ISO startup bytes were prepared before Infuse was opened.
                    # Send them immediately so the player receives real body data
                    # while the drive transitions into the sequential region.
                    with validated_stream():
                        pass
                    send_headers()
                    self.connection.settimeout(PLAYBACK_SOCKET_TIMEOUT_SECONDS)
                    range_source = "memory+tape" if len(prefix) < length else "memory"
                    for offset in range(0, len(prefix), PLAYBACK_STREAM_CHUNK_BYTES):
                        self.wfile.write(prefix[offset:offset + PLAYBACK_STREAM_CHUNK_BYTES])
                    self.wfile.flush()
                    sent = len(prefix)
                    if sent >= length:
                        range_outcome = "completed"
                        return
                memory_prefix = bytearray(prefix or b"")

                with playback_stream_turn(
                    cancelled=lambda: playback_client_disconnected(self.connection)
                ):
                    with TAPE_BROWSE_LOCK, validated_stream() as stream:
                        # A matching request may have filled the bounded RAM window
                        # while this request was waiting for the single tape reader.
                        remaining_start = start + sent
                        cached = playback_memory_cache_get(
                            str(record["etag"]), remaining_start, end
                        )
                        if cached is not None:
                            if sent == 0:
                                send_headers()
                            self.connection.settimeout(PLAYBACK_SOCKET_TIMEOUT_SECONDS)
                            range_source = (
                                "memory-after-wait"
                                if sent == 0
                                else "memory+after-wait"
                            )
                            for offset in range(
                                0, len(cached), PLAYBACK_STREAM_CHUNK_BYTES
                            ):
                                self.wfile.write(
                                    cached[offset:offset + PLAYBACK_STREAM_CHUNK_BYTES]
                                )
                            self.wfile.flush()
                            range_outcome = "completed"
                            return
                        waited_prefix = playback_memory_cache_prefix(
                            str(record["etag"]), remaining_start, end
                        )
                        if waited_prefix:
                            if sent == 0:
                                send_headers()
                            self.connection.settimeout(PLAYBACK_SOCKET_TIMEOUT_SECONDS)
                            range_source = "memory+tape"
                            for offset in range(
                                0, len(waited_prefix), PLAYBACK_STREAM_CHUNK_BYTES
                            ):
                                self.wfile.write(
                                    waited_prefix[
                                        offset:offset + PLAYBACK_STREAM_CHUNK_BYTES
                                    ]
                                )
                            self.wfile.flush()
                            memory_prefix.extend(waited_prefix)
                            sent += len(waited_prefix)
                            remaining_start = start + sent
                            if sent >= length:
                                range_outcome = "completed"
                                return
                        if playback_client_disconnected(self.connection):
                            raise ConnectionResetError(
                                "播放客户端在磁带读取前已断开"
                            )
                        self.connection.settimeout(PLAYBACK_SOCKET_TIMEOUT_SECONDS)
                        stream.seek(remaining_start)
                        remaining = length - sent
                        capture = (
                            bytearray(memory_prefix)
                            if length <= PLAYBACK_SMALL_RANGE_CACHE_BYTES
                            else None
                        )
                        while remaining:
                            chunk = stream.read(min(PLAYBACK_STREAM_CHUNK_BYTES, remaining))
                            if not chunk:
                                raise OSError("磁带文件在播放期间提前结束")
                            if not response_started:
                                if playback_client_disconnected(self.connection):
                                    raise ConnectionResetError(
                                        "播放客户端在首批磁带数据就绪前已断开"
                                    )
                                send_headers()
                                range_source = "tape"
                            self.wfile.write(chunk)
                            if capture is not None:
                                capture.extend(chunk)
                            remaining -= len(chunk)
                        if capture is not None:
                            playback_memory_cache_put(str(record["etag"]), start, bytes(capture))
                        range_outcome = "completed"
        except (BrokenPipeError, ConnectionResetError):
            range_outcome = "client-disconnected"
        except ValueError as exc:
            self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except FileNotFoundError as exc:
            self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except RuntimeError as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except OSError as exc:
            if isinstance(exc, TimeoutError):
                range_outcome = "socket-timeout"
            elif getattr(exc, "errno", None) is not None:
                range_outcome = f"os-error-{exc.errno}"
            else:
                range_outcome = f"os-error-{type(exc).__name__}"
            if response_started:
                self.close_connection = True
                return
            try:
                self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": f"播放启动失败：{exc}"}))
            except OSError:
                pass
        finally:
            if range_start >= 0:
                elapsed_ms = int((time.monotonic() - range_started) * 1000)
                print(
                    "Playback Range "
                    f"start={range_start} end={range_end} bytes={range_length} "
                    f"source={range_source} outcome={range_outcome} elapsed_ms={elapsed_ms}",
                    flush=True,
                )

    def send_web_transcode_asset(
        self,
        session_id: str,
        filename: str,
        raw_token: str,
        raw_generation: str = "",
    ) -> None:
        """Serve one IP-bound HLS playlist or segment from the private cache."""
        context = self.web_playback_context()
        if context is None:
            self.send_bytes(
                403,
                "application/json; charset=utf-8",
                json_bytes({"error": "网页转码链接只能通过受信任的播放页面访问"}),
            )
            return
        try:
            asset, generation = resolve_web_transcode_asset(
                session_id,
                raw_token,
                str(context["client_ip"]),
                str(context["scope"]),
                filename,
                raw_generation,
            )
            if filename == "index.m3u8":
                payload = asset.read_bytes()
                if len(payload) > 2 * 1024 * 1024:
                    raise RuntimeError("网页转码播放列表异常过大")
                source_lines = payload.decode("utf-8").splitlines()
                if not source_lines or source_lines[0].strip() != "#EXTM3U":
                    raise RuntimeError("网页转码播放列表格式无效")
                lines: list[str] = []
                token_query = quote(str(raw_token), safe="")
                has_start_offset = any(
                    raw_line.strip().startswith("#EXT-X-START:")
                    for raw_line in source_lines
                )
                for index, raw_line in enumerate(source_lines):
                    line = raw_line.strip()
                    if line.startswith("#EXT-X-MAP:"):
                        match = re.fullmatch(
                            r'(#EXT-X-MAP:URI=")([^"?#]+)(".*)',
                            line,
                        )
                        if match is None or match.group(2) != "init.mp4":
                            raise RuntimeError(
                                "网页转码播放列表包含未知初始化资源"
                            )
                        lines.append(
                            f'{match.group(1)}init.mp4?token={token_query}'
                            f'&generation={generation}{match.group(3)}'
                        )
                        continue
                    if not line or line.startswith("#"):
                        lines.append(raw_line)
                        if index == 0 and not has_start_offset:
                            # EVENT playlists are produced faster than real time.
                            # Native HLS clients must begin on the movie timeline,
                            # not chase the moving live edge.
                            lines.append(
                                "#EXT-X-START:TIME-OFFSET=0,PRECISE=YES"
                            )
                        continue
                    segment_name = Path(urlparse(line).path).name
                    if re.fullmatch(
                        r"segment-[0-9]{8}\.(?:ts|m4s)", segment_name
                    ) is None:
                        raise RuntimeError("网页转码播放列表包含未知资源")
                    lines.append(
                        f"{segment_name}?token={token_query}&generation={generation}"
                    )
                body = ("\n".join(lines) + "\n").encode("utf-8")
                content_type = "application/vnd.apple.mpegurl"
                cache_control = "no-store"
            else:
                body = asset.read_bytes()
                if filename == "init.mp4":
                    content_type = "video/mp4"
                elif filename.endswith(".m4s"):
                    content_type = "video/iso.segment"
                else:
                    content_type = "video/mp2t"
                cache_control = (
                    "private, "
                    f"max-age={PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS}, "
                    "no-transform"
                )
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache_control)
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "SAMEORIGIN")
            self.send_header("Referrer-Policy", "no-referrer")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except UnicodeDecodeError:
            self.send_bytes(
                500,
                "application/json; charset=utf-8",
                json_bytes({"error": "网页转码播放列表编码无效"}),
            )
        except ValueError as exc:
            self.send_bytes(
                403,
                "application/json; charset=utf-8",
                json_bytes({"error": str(exc)}),
            )
        except FileNotFoundError:
            self.send_bytes(
                404,
                "application/json; charset=utf-8",
                json_bytes({"error": "网页转码分片尚未生成或已回收"}),
            )
        except RuntimeError as exc:
            self.send_bytes(
                409,
                "application/json; charset=utf-8",
                json_bytes({"error": str(exc)}),
            )
        except OSError as exc:
            self.send_bytes(
                500,
                "application/json; charset=utf-8",
                json_bytes({"error": f"读取网页转码分片失败：{exc}"}),
            )

    def send_tape_directory_zip(self, raw_token: str) -> None:
        if self.command == "HEAD":
            self.send_bytes(405, "application/json; charset=utf-8", json_bytes({"error": "目录下载不支持 HEAD"}))
            return
        response_started = False
        try:
            record = consume_directory_download_token(raw_token, str(self.client_address[0]))
            with TAPE_CONTROL_LOCK, tape_start_lock(), TAPE_BROWSE_LOCK:
                _ensure_no_conflicting_tape_job()
                media = mounted_media_identity()
                if str(media.get("media_serial")) != record["media_serial"]:
                    raise RuntimeError("下载令牌绑定的介质已更换")
                lock_fd = acquire_operation_lock()
                try:
                    _ensure_no_conflicting_tape_job()
                    with tape_directory_download.build_download_plan(
                        TAPE_MOUNT_DIR,
                        record["path"],
                        record["media_serial"],
                        mount_id_reader=DOWNLOAD_MOUNT_ID_READER,
                    ) as plan:
                        if (
                            tuple(record["target_identity"]) != tuple(plan.target_identity)
                            or record["snapshot_digest"] != plan.snapshot_digest
                            or record["file_count"] != plan.file_count
                            or record["directory_count"] != plan.directory_count
                            or record["logical_bytes"] != plan.logical_bytes
                        ):
                            raise RuntimeError("下载目录在预检后发生变化")
                        filename = str(record["filename"])
                        fallback = filename.encode("ascii", "ignore").decode() or "tape-directory.zip"
                        fallback = fallback.replace('"', "_").replace("\\", "_")
                        encoded = quote(filename, safe="")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/zip")
                        self.send_header("Content-Disposition", f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
                        self.send_header("Cache-Control", "no-store")
                        self.send_header("X-Content-Type-Options", "nosniff")
                        self.send_header("X-Frame-Options", "DENY")
                        self.send_header("Referrer-Policy", "no-referrer")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.close_connection = True
                        response_started = True
                        tape_directory_download.stream_zip(
                            plan,
                            self.wfile,
                            mount_id_reader=DOWNLOAD_MOUNT_ID_READER,
                        )
                finally:
                    release_operation_lock(lock_fd)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except ValueError as exc:
            print(f"directory download request rejected: {type(exc).__name__}", flush=True)
            if not response_started:
                self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "目录下载请求无效或已过期"}))
        except RuntimeError as exc:
            print(f"directory download state rejected: {type(exc).__name__}", flush=True)
            if not response_started:
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "当前磁带状态不允许目录下载，请刷新后重试"}))
        except OSError as exc:
            print(f"directory download I/O failed: {type(exc).__name__}", flush=True)
            if not response_started:
                try:
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "目录下载启动失败"}))
                except OSError:
                    pass

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if movie_library.handle_get(self, parsed, _catalog_file_search_entries, CHECKSUM_DIR, WEB_DIR):
            return
        if parsed.path in {"/", "/setup", "/setup/"}:
            try:
                settings = installation_settings_snapshot()
            except (ValueError, RuntimeError, OSError) as exc:
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
                return
            setup_page = parsed.path != "/"
            if settings["setup_required"] != setup_page:
                destination = "/setup" if settings["setup_required"] else "/#settings"
                self.send_bytes(303, "text/plain; charset=utf-8", b"", {"Location": destination})
                return
            if setup_page:
                try:
                    page = (WEB_DIR / "setup.html").read_bytes()
                except OSError:
                    self.send_bytes(503, "text/plain; charset=utf-8", "首次配置页面未安装".encode())
                    return
                self.send_bytes(200, "text/html; charset=utf-8", page)
                return
            try:
                page = HTML_PATH.read_bytes()
            except OSError:
                page = HTML.encode()
            _session_id, set_cookie = self.session_identity(create=True)
            headers = {"Set-Cookie": set_cookie} if set_cookie else None
            self.send_bytes(200, "text/html; charset=utf-8", page, headers)
        elif parsed.path in {"/play", "/play/"}:
            try:
                page = PLAYBACK_HTML_PATH.read_bytes()
            except OSError:
                page = (
                    "<!doctype html><meta charset=utf-8><title>播放页不可用</title>"
                    "<p>磁带播放页尚未安装。</p>"
                ).encode("utf-8")
                self.send_bytes(404, "text/html; charset=utf-8", page)
            else:
                self.send_bytes(200, "text/html; charset=utf-8", page)
        elif parsed.path.startswith("/catalog/"):
            self.send_public_catalog(parsed.path)
        elif parsed.path in {"/qrcode.js", "/qrcode_UTF8.js", "/play.js", "/settings.js"}:
            if parsed.path == "/qrcode.js":
                script_path = QRCODE_JS_PATH
            elif parsed.path == "/qrcode_UTF8.js":
                script_path = QRCODE_UTF8_JS_PATH
            elif parsed.path == "/settings.js":
                script_path = WEB_DIR / "settings.js"
            else:
                script_path = PLAYBACK_JS_PATH
            try:
                script = script_path.read_bytes()
            except OSError:
                self.send_bytes(404, "application/json", b'{"error":"not found"}')
            else:
                self.send_bytes(200, "text/javascript; charset=utf-8", script)
        elif parsed.path in {"/artplayer.js", "/hls.min.js"}:
            script_path = (
                ARTPLAYER_JS_PATH
                if parsed.path == "/artplayer.js"
                else HLS_JS_PATH
            )
            try:
                script = script_path.read_bytes()
            except OSError:
                self.send_bytes(404, "application/json", b'{"error":"not found"}')
            else:
                self.send_bytes(
                    200,
                    "text/javascript; charset=utf-8",
                    script,
                    {"Cache-Control": "no-cache, max-age=0, must-revalidate"},
                )
        elif parsed.path == "/api/status":
            force = "refresh=1" in parsed.query
            self.send_bytes(
                200,
                "application/json; charset=utf-8",
                json_bytes(status_with_auto_mount(force=force)),
            )
        elif parsed.path == "/api/tape/playback-access":
            context = self.web_playback_context()
            allowed = context is not None
            scope = str(context["scope"]) if context else "denied"
            self.send_bytes(
                200,
                "application/json; charset=utf-8",
                json_bytes({
                    "allowed": allowed,
                    "scope": scope,
                    "direct_allowed": scope == "lan",
                    "transcode_allowed": bool(allowed and WEB_TRANSCODE_ENABLED),
                    "public_transcode_only": scope == "public-transcode",
                    "public_video_bitrate": WEB_TRANSCODE_PUBLIC_VIDEO_BITRATE,
                    "public_audio_bitrate": WEB_TRANSCODE_PUBLIC_AUDIO_BITRATE,
                    "public_total_limit": WEB_TRANSCODE_PUBLIC_TOTAL_LIMIT,
                    "message": (
                        "当前为局域网访问，可以原始直读或使用 GPU 兼容播放"
                        if scope == "lan"
                        else (
                            "当前为公网访问，只允许播放飞牛 GPU 压缩后的 8 Mbps 以下视频流"
                            if scope == "public-transcode"
                            else "当前访问来源不受信任，磁带播放已禁用"
                        )
                    ),
                }),
            )
        elif parsed.path == "/api/progress":
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes(progress_snapshot()))
        elif parsed.path == "/api/task-logs":
            try:
                limit = _task_log_limit_from_query(parsed.query)
            except ValueError as exc:
                self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            else:
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes(task_logs_snapshot(limit)),
                )
        elif parsed.path == "/api/cleaning-history":
            self.send_bytes(
                200,
                "application/json; charset=utf-8",
                json_bytes(cleaning_history_snapshot()),
            )
        elif parsed.path == "/api/tape/search":
            try:
                query, limit, offset = _tape_search_parameters_from_query(parsed.query)
                snapshot = catalog_file_search(query, limit=limit, offset=offset)
            except ValueError as exc:
                self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            except RuntimeError as exc:
                print(f"catalog search rejected incomplete index: {type(exc).__name__}", flush=True)
                self.send_bytes(
                    409,
                    "application/json; charset=utf-8",
                    json_bytes({"error": "磁带目录索引不完整，无法可靠搜索"}),
                )
            except OSError as exc:
                print(f"catalog search I/O failed: {type(exc).__name__}", flush=True)
                self.send_bytes(
                    500,
                    "application/json; charset=utf-8",
                    json_bytes({"error": "读取磁带目录索引失败"}),
                )
            else:
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes(snapshot))
        elif parsed.path == "/api/staging":
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes(staging_snapshot()))
        elif parsed.path == "/api/staging/register-job":
            self.send_bytes(
                200,
                "application/json; charset=utf-8",
                json_bytes(public_register_job_state(register_job_snapshot())),
            )
        elif parsed.path == "/api/staging/cleanup-job":
            self.send_bytes(
                200,
                "application/json; charset=utf-8",
                json_bytes(public_staging_cleanup_job_state(staging_cleanup_job_snapshot())),
            )
        elif parsed.path == "/api/tape/job":
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes(public_job_state(archive_job_snapshot())))
        elif parsed.path == "/api/tape/eject-job":
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes(public_job_state(eject_job_snapshot())))
        elif parsed.path == "/api/tape/format-job":
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes(public_job_state(format_job_snapshot())))
        elif parsed.path == "/api/tape/verify-job":
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes(public_job_state(verify_job_snapshot())))
        elif parsed.path == "/api/tape/maintenance":
            try:
                snapshot = tape_maintenance.snapshot(
                    CHECKSUM_DIR,
                    current=tape_catalog.get_current_media(CHECKSUM_DIR),
                    job=public_job_state(maintenance_job_snapshot()),
                )
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes(snapshot))
            except (ValueError, RuntimeError, OSError) as exc:
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        elif parsed.path == "/api/tape/delete-job":
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes(public_delete_job_state(delete_job_snapshot())))
        elif parsed.path == "/api/tape/checksums":
            media_serial = parse_qs(parsed.query).get("media_serial", [None])[0]
            try:
                snapshot = checksum_area_snapshot(media_serial)
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes(snapshot))
            except ValueError as exc:
                self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        elif parsed.path == "/api/installation/settings":
            try:
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes(installation_settings_snapshot()))
            except (ValueError, RuntimeError, OSError) as exc:
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        elif parsed.path == "/api/tape/label":
            media_serial = parse_qs(parsed.query).get("media_serial", [None])[0]
            try:
                label = tape_label.catalog_label_snapshot(media_serial, CHECKSUM_DIR)
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes(label))
            except ValueError as exc:
                self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            except FileNotFoundError as exc:
                self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            except (RuntimeError, OSError) as exc:
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        elif parsed.path == "/api/tape/file":
            raw_path = parse_qs(parsed.query).get("path", [""])[0]
            self.send_tape_file(raw_path)
        elif parsed.path == "/api/tape/play":
            token = parse_qs(parsed.query).get("token", [""])[0]
            self.send_tape_playback(token)
        elif WEB_TRANSCODE_ASSET_PATTERN.fullmatch(parsed.path):
            match = WEB_TRANSCODE_ASSET_PATTERN.fullmatch(parsed.path)
            assert match is not None
            query = parse_qs(parsed.query)
            token = query.get("token", [""])[0]
            generation = query.get("generation", [""])[0]
            self.send_web_transcode_asset(
                match.group(1), match.group(2), token, generation
            )
        elif parsed.path == "/api/tape/directory.zip":
            token = parse_qs(parsed.query).get("token", [""])[0]
            self.send_tape_directory_zip(token)
        elif parsed.path == "/api/tape/browse":
            raw_path = parse_qs(parsed.query).get("path", [""])[0]
            try:
                listing = tape_directory_snapshot(raw_path)
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes(listing))
            except ValueError as exc:
                self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            except FileNotFoundError as exc:
                self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            except NotADirectoryError as exc:
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            except RuntimeError as exc:
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            except OSError as exc:
                self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": f"读取磁带目录失败：{exc}"}))
        elif parsed.path == "/healthz":
            status = get_status()
            self.send_bytes(200, "application/json", json_bytes({"ok": True, "health": status["health"], "generated_at": status["generated_at"]}))
        else:
            self.send_bytes(404, "application/json", b'{"error":"not found"}')

    def do_PUT(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path != "/api/staging/upload":
            self.send_bytes(405, "application/json", b'{"error":"method not allowed"}')
            return
        if self.headers.get("Content-Type", "").split(";", 1)[0].strip().lower() != "application/octet-stream":
            self.send_bytes(415, "application/json; charset=utf-8", json_bytes({"error": "只接受 application/octet-stream"}))
            return
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            length = -1
        if length < 0:
            self.send_bytes(411, "application/json; charset=utf-8", json_bytes({"error": "缺少有效的 Content-Length"}))
            return
        try:
            limit_bytes = staging_max_file_bytes()
        except (ValueError, RuntimeError, OSError) as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            return
        if length > limit_bytes:
            self.send_bytes(413, "application/json; charset=utf-8", json_bytes({"error": f"文件超过单文件 {tape_settings.format_limit(limit_bytes)} 限制"}))
            return
        try:
            query = parse_qs(parsed.query)
            name = safe_staging_path(query.get("path", query.get("name", [""]))[0])
        except ValueError as exc:
            self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            return

        try:
            _ensure_no_conflicting_tape_job()
        except RuntimeError as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            return

        STAGING_DIR.mkdir(parents=True, exist_ok=True, mode=0o750)
        target = staging_payload_path(STAGING_DIR, name)
        meta_target = staging_sidecar_path(STAGING_DIR, name)
        temp = None
        self.connection.settimeout(30)
        try:
            with staging_operation_lock(), STAGING_LOCK:
                _ensure_no_conflicting_tape_job()
                if import_job_active():
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "飞牛文件夹导入任务正在运行，暂时不能上传"}))
                    return
                target = ensure_safe_parent(STAGING_DIR, name)
                temp = target.parent / f".upload-{uuid.uuid4().hex}.part"
                if target.exists():
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "同路径文件已存在，请先重命名"}))
                    return
                current = staging_snapshot()["used_bytes"]
                if current + length > STAGING_MAX_TOTAL_BYTES:
                    quota_label = tape_settings.format_limit(STAGING_MAX_TOTAL_BYTES)
                    self.send_bytes(507, "application/json; charset=utf-8", json_bytes({"error": f"暂存队列超过 {quota_label} 配额"}))
                    return
                if shutil.disk_usage(STAGING_DIR).free - length < STAGING_MIN_FREE_BYTES:
                    self.send_bytes(507, "application/json; charset=utf-8", json_bytes({"error": f"磁盘剩余空间不足，必须保留至少 {tape_settings.format_limit(STAGING_MIN_FREE_BYTES)}"}))
                    return

                digest = hashlib.sha256()
                remaining = length
                with temp.open("xb") as stream:
                    while remaining:
                        chunk = self.rfile.read(min(1024 * 1024, remaining))
                        if not chunk:
                            raise ConnectionError("上传连接提前结束")
                        stream.write(chunk)
                        digest.update(chunk)
                        remaining -= len(chunk)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.chmod(temp, 0o640)
                os.replace(temp, target)
                target_info = target.lstat()
                metadata = {
                    "name": target.name,
                    "staging_relative_path": name,
                    "size": length,
                    "sha256": digest.hexdigest(),
                    "stat_dev": target_info.st_dev,
                    "stat_ino": target_info.st_ino,
                    "stat_mtime_ns": target_info.st_mtime_ns,
                    "uploaded_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                    "state": "staged",
                }
                meta_temp = target.parent / f".meta-{uuid.uuid4().hex}.tmp"
                meta_temp.write_text(json.dumps(metadata, ensure_ascii=False))
                os.chmod(meta_temp, 0o640)
                os.replace(meta_temp, meta_target)
                try:
                    tape_catalog.record_staging(metadata, CHECKSUM_DIR)
                except Exception as exc:
                    target.unlink(missing_ok=True)
                    meta_target.unlink(missing_ok=True)
                    raise OSError(f"持久校验目录写入失败，暂存文件已回滚：{exc}") from exc
            self.send_bytes(201, "application/json; charset=utf-8", json_bytes({"ok": True, "file": metadata}))
        except RuntimeError as exc:
            if temp is not None:
                temp.unlink(missing_ok=True)
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except (ValueError, NotADirectoryError) as exc:
            if temp is not None:
                temp.unlink(missing_ok=True)
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except (OSError, ConnectionError, TimeoutError) as exc:
            if temp is not None:
                temp.unlink(missing_ok=True)
            try:
                self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": f"上传失败：{exc}"}))
            except OSError:
                pass

    def do_DELETE(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path != "/api/staging/file":
            self.send_bytes(405, "application/json", b'{"error":"method not allowed"}')
            return
        try:
            query = parse_qs(parsed.query)
            name = safe_staging_path(query.get("path", query.get("name", [""]))[0])
        except ValueError as exc:
            self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
            return

        target = staging_payload_path(STAGING_DIR, name)
        meta_target = staging_sidecar_path(STAGING_DIR, name)
        try:
            _ensure_no_conflicting_tape_job()
            if archive_job_active():
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "归档任务运行中，暂存文件已锁定"}))
                return
            register = register_job_snapshot()
            if register_job_active(register) and name in private_register_job_names(register):
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "该文件正在计算 SHA-256，暂时不能删除"}))
                return
            if import_job_active():
                self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "飞牛文件夹导入运行中，暂存区已锁定"}))
                return
            with staging_operation_lock(), STAGING_LOCK:
                _ensure_no_conflicting_tape_job()
                if archive_job_active():
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "归档任务运行中，暂存文件已锁定"}))
                    return
                register = register_job_snapshot()
                if register_job_active(register) and name in private_register_job_names(register):
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "该文件正在计算 SHA-256，暂时不能删除"}))
                    return
                if import_job_active():
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "飞牛文件夹导入运行中，暂存区已锁定"}))
                    return
                try:
                    assert_safe_regular_file(STAGING_DIR, name)
                except (FileNotFoundError, NotADirectoryError, ValueError):
                    self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": "暂存文件不存在"}))
                    return
                try:
                    with open_staging_sidecar_no_follow(STAGING_DIR, name) as opened:
                        metadata = json.load(opened[0])
                    delete_allowed, blocked_reason = staging_inline_delete_policy(
                        name,
                        metadata,
                        target.stat().st_size,
                    )
                    if not delete_allowed:
                        self.send_bytes(
                            409,
                            "application/json; charset=utf-8",
                            json_bytes({"error": blocked_reason}),
                        )
                        return
                    tape_catalog.record_staging(metadata, CHECKSUM_DIR)
                except Exception as exc:
                    raise OSError(f"暂存文件缺少可持久保存的 SHA-256 元数据：{exc}") from exc
                size = target.stat().st_size
                target.unlink()
                meta_target.unlink(missing_ok=True)
                tape_catalog.mark_staging_deleted(metadata, CHECKSUM_DIR)
                remove_empty_parents(STAGING_DIR, target.parent)
            self.send_bytes(200, "application/json; charset=utf-8", json_bytes({"ok": True, "deleted": {"name": name, "size": size}}))
        except RuntimeError as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except OSError as exc:
            self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": f"删除失败：{exc}"}))

    def do_HEAD(self) -> None:  # noqa: N802
        self.do_GET()

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path in {
            "/api/staging/register-batch", "/api/staging/register-workflow",
            "/api/tape/archive-workflow", "/api/tape/verify-workflow",
            "/api/tape/task-pause", "/api/tape/task-continue", "/api/tape/task-release",
            "/api/staging/register",
            "/api/tape/reload", "/api/tape/maintenance", "/api/installation/settings",
        }:
            guard = self.register_request_guard()
            if guard is not None:
                code, message = guard
                if parsed.path == "/api/tape/reload":
                    message = message.replace("登记请求", "重新装载请求")
                elif parsed.path == "/api/tape/maintenance":
                    message = message.replace("登记请求", "回带请求")
                self.send_bytes(code, "application/json; charset=utf-8", json_bytes({"error": message}))
                return
        playback_client_ip = None
        web_transcode_context = None
        if parsed.path in {
            "/api/tape/playback-token",
            "/api/tape/playback-session",
            "/api/tape/playback-cancel",
            "/api/tape/playback-release",
            "/api/tape/infuse-ready",
            "/api/tape/infuse-error",
        }:
            playback_client_ip = self.playback_post_client_ip()
            if playback_client_ip is None:
                self.send_bytes(
                    403,
                    "application/json; charset=utf-8",
                    json_bytes({"error": "磁带播放仅允许局域网内的同源页面访问"}),
                )
                return
        if parsed.path in {
            "/api/tape/transcode-start",
            "/api/tape/transcode-session",
            "/api/tape/transcode-configure",
            "/api/tape/transcode-stop",
        }:
            web_transcode_context = self.web_transcode_post_context()
            if web_transcode_context is None:
                self.send_bytes(
                    403,
                    "application/json; charset=utf-8",
                    json_bytes({"error": "网页转码只允许受信任的同源播放页面访问"}),
                )
                return
        try:
            if parsed.path == "/api/installation/settings":
                if not self.headers.get("Origin"):
                    raise ValueError("安装配置只能从同源 Web 页面保存")
                settings = save_installation_settings(self.read_json_body(maximum=4096))
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes({"ok": True, **settings}))
            elif parsed.path == "/api/tape/playback-token":
                data = self.read_json_body(maximum=4096)
                if not set(data).issubset({"path", "player"}) or "path" not in data:
                    raise ValueError("播放请求包含未知字段")
                playback = create_playback_token(
                    str(data.get("path") or ""),
                    str(playback_client_ip),
                    str(data.get("player") or "web"),
                )
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, "playback": playback}),
                )
            elif parsed.path == "/api/tape/playback-session":
                data = self.read_json_body(maximum=4096)
                if not set(data).issubset({"token", "release_token"}):
                    raise ValueError("播放会话恢复请求包含未知字段")
                if bool(data.get("token")) != bool(data.get("release_token")):
                    raise ValueError("播放会话凭证必须成对提供")
                playback = playback_session_for_client(
                    str(playback_client_ip),
                    token_hint=str(data.get("token") or ""),
                    release_token_hint=str(data.get("release_token") or ""),
                )
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, "playback": playback}),
                )
            elif parsed.path == "/api/tape/infuse-ready":
                data = self.read_json_body(maximum=4096)
                if set(data) != {"release_token"}:
                    raise ValueError("Infuse 启动检查字段无效")
                result = infuse_startup_status(str(data.get("release_token") or ""), str(playback_client_ip))
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes({"ok": True, **result}))
            elif parsed.path == "/api/tape/infuse-error":
                result = record_infuse_error(self.read_json_body(maximum=4096), str(playback_client_ip))
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes({"ok": True, **result}))
            elif parsed.path == "/api/tape/playback-cancel":
                data = self.read_json_body(maximum=4096)
                if data:
                    raise ValueError("播放准备取消请求包含未知字段")
                result = cancel_playback_preparation(str(playback_client_ip))
                self.send_bytes(
                    202 if result.get("cancel_requested") else 200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, **result}),
                )
            elif parsed.path == "/api/tape/playback-release":
                data = self.read_json_body(maximum=4096)
                if set(data) != {"release_token"}:
                    raise ValueError("播放缓存释放请求无效")
                release_record = consume_playback_release_token(
                    str(data.get("release_token") or ""),
                    str(playback_client_ip),
                )
                result = release_playback_disk_cache_lease(release_record)
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, **result}),
                )
            elif parsed.path == "/api/tape/transcode-start":
                data = self.read_json_body(maximum=4096)
                if (
                    "path" not in data
                    or not set(data).issubset({"path", "force_gpu"})
                    or (
                        "force_gpu" in data
                        and not isinstance(data.get("force_gpu"), bool)
                    )
                ):
                    raise ValueError("网页转码请求包含未知字段")
                transcode = start_web_transcode(
                    str(data.get("path") or ""),
                    str(web_transcode_context["client_ip"]),
                    str(web_transcode_context["scope"]),
                    **(
                        {"force_gpu": data["force_gpu"]}
                        if "force_gpu" in data
                        else {}
                    ),
                )
                self.send_bytes(
                    202,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, "transcode": transcode}),
                )
            elif parsed.path == "/api/tape/transcode-session":
                data = self.read_json_body(maximum=4096)
                if not set(data).issubset({"session_id", "token"}):
                    raise ValueError("网页转码会话恢复请求包含未知字段")
                transcode = web_transcode_session_for_client(
                    str(web_transcode_context["client_ip"]),
                    str(web_transcode_context["scope"]),
                    session_id=str(data.get("session_id") or ""),
                    access_token=str(data.get("token") or ""),
                )
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, "transcode": transcode}),
                )
            elif parsed.path == "/api/tape/transcode-configure":
                data = self.read_json_body(maximum=4096)
                required = {
                    "session_id", "token", "audio_track", "subtitle_track",
                }
                if (
                    not required.issubset(data)
                    or set(data) - required - {"position_seconds"}
                ):
                    raise ValueError("网页转码音轨与字幕选择请求无效")
                if (
                    isinstance(data.get("audio_track"), bool)
                    or not isinstance(data.get("audio_track"), int)
                    or isinstance(data.get("subtitle_track"), bool)
                    or not isinstance(data.get("subtitle_track"), int)
                ):
                    raise ValueError("网页转码音轨与字幕编号无效")
                position_seconds = data.get("position_seconds", 0.0)
                if (
                    isinstance(position_seconds, bool)
                    or not isinstance(position_seconds, (int, float))
                    or not math.isfinite(float(position_seconds))
                    or float(position_seconds) < 0
                ):
                    raise ValueError("网页转码播放位置无效")
                transcode = configure_web_transcode(
                    str(data.get("session_id") or ""),
                    str(data.get("token") or ""),
                    str(web_transcode_context["client_ip"]),
                    str(web_transcode_context["scope"]),
                    int(data["audio_track"]),
                    int(data["subtitle_track"]),
                    float(position_seconds),
                )
                self.send_bytes(
                    202,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, "transcode": transcode}),
                )
            elif parsed.path == "/api/tape/transcode-stop":
                data = self.read_json_body(maximum=4096)
                if set(data) != {"session_id", "token"}:
                    raise ValueError("网页转码停止请求无效")
                result = stop_web_transcode(
                    str(data.get("session_id") or ""),
                    str(data.get("token") or ""),
                    str(web_transcode_context["client_ip"]),
                    str(web_transcode_context["scope"]),
                )
                self.send_bytes(
                    200 if result.get("stopped") else 202,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, **result}),
                )
            elif parsed.path == "/api/tasks/manual-review-preflight":
                data = self.read_json_body(maximum=4096)
                if not {"kind", "job_id"} <= set(data) or set(data) - {"kind", "job_id", "release_only"}:
                    raise ValueError("人工复核预检请求包含未知字段")
                session_id, set_cookie = self.session_identity(create=True)
                if not session_id:
                    raise RuntimeError("无法建立人工复核 Web 会话")
                preflight = create_manual_review_preflight(
                    str(data.get("kind") or ""),
                    str(data.get("job_id") or ""),
                    session_id,
                    release_only=data.get("release_only", False),
                )
                headers = {"Set-Cookie": set_cookie} if set_cookie else None
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, "preflight": preflight}),
                    headers,
                )
            elif parsed.path == "/api/tasks/manual-review-resolve":
                session_id, _unused = self.session_identity()
                if not session_id:
                    raise ValueError("人工复核 Web 会话已失效，请重新预检")
                result = resolve_manual_review(
                    self.read_json_body(maximum=4096),
                    session_id,
                )
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, **result}),
                )
            elif parsed.path == "/api/staging/cleanup-preflight":
                try:
                    trusted_proxy = self.trusted_cleanup_proxy_request()
                    session_id, set_cookie = self.session_identity()
                    if not session_id and trusted_proxy:
                        session_id, set_cookie = self.session_identity(create=True)
                    if not session_id:
                        raise ValueError("missing session")
                    data = self.read_json_body(maximum=4096)
                    if data:
                        raise ValueError("unexpected fields")
                    preflight = create_staging_cleanup_preflight(
                        session_id,
                        allow_trusted_proxy_without_cookie=trusted_proxy,
                    )
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "暂存清理预检请求无效"}))
                except (FileExistsError, RuntimeError) as exc:
                    # Keep the browser response intentionally generic, but
                    # retain the precise admission failure in the service log
                    # so lock/manual-review/namespace failures are not
                    # misdiagnosed as an empty candidate set.
                    print(
                        "staging cleanup preflight rejected: "
                        f"{type(exc).__name__}: {exc}",
                        flush=True,
                    )
                    message = (
                        staging_cleanup.CLEANUP_PROOF_DISABLED_REASON
                        if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                        else "当前没有符合安全条件的暂存副本；如页面提示，请先执行一键校验"
                    )
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": message}))
                except Exception as exc:
                    print(f"staging cleanup preflight failed: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "暂存清理预检失败"}))
                else:
                    headers = {"Set-Cookie": set_cookie} if set_cookie else None
                    self.send_bytes(
                        200,
                        "application/json; charset=utf-8",
                        json_bytes({"ok": True, "preflight": preflight}),
                        headers,
                    )
            elif parsed.path == "/api/staging/cleanup":
                try:
                    session_id, _unused = self.session_identity()
                    trusted_proxy = self.trusted_cleanup_proxy_request()
                    if not session_id and not trusted_proxy:
                        raise ValueError("missing session")
                    data = self.read_json_body(maximum=4096)
                    job = start_staging_cleanup_job(
                        data,
                        session_id,
                        trusted_proxy_without_cookie=trusted_proxy,
                    )
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "暂存清理请求无效、确认短语错误或预检已失效"}))
                except (FileExistsError, RuntimeError):
                    message = (
                        staging_cleanup.CLEANUP_PROOF_DISABLED_REASON
                        if not staging_cleanup.CLEANUP_PROOF_ISSUANCE_ENABLED
                        else "暂存清理任务当前无法启动，请刷新后重新预检"
                    )
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": message}))
                except Exception as exc:
                    print(f"staging cleanup launch failed: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "暂存清理任务启动失败"}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_staging_cleanup_job_state(job)}))
            elif parsed.path in {"/api/tape/task-pause", "/api/tape/task-continue", "/api/tape/task-release"}:
                try:
                    data = self.read_json_body(maximum=2048)
                    if set(data) != {"confirm", "kind", "job_id"} or data.get("confirm") is not True:
                        raise ValueError("需要二次确认原任务")
                    _task_control_state_path(data.get("kind"), data.get("job_id"))
                    result = (request_task_pause(data["kind"], data["job_id"]) if parsed.path.endswith("task-pause")
                              else continue_or_release_task(data["kind"], data["job_id"], release=parsed.path.endswith("task-release")))
                except (ValueError, TypeError) as exc:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
                except (RuntimeError, OSError) as exc:
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "task_control": result}))
            elif parsed.path in {"/api/staging/register-workflow", "/api/tape/archive-workflow"}:
                try:
                    data = self.read_json_body(maximum=REGISTER_QUEUE_MAX_PATH_BYTES)
                    selected_workflow = parsed.path == "/api/tape/archive-workflow"
                    fields = {"confirm", "names", "options", "media_serial"} if selected_workflow else {"confirm", "names", "options"}
                    if set(data) != fields or data.get("confirm") is not True:
                        raise ValueError("confirmation required")
                    job = (start_archive_batch_workflow(data.get("names"), data.get("options"), data.get("media_serial"), per_file_cleanup=True)
                           if selected_workflow else start_register_batch_workflow(data.get("names"), data.get("options"), per_file_cleanup=True))
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "批处理队列请求无效"}))
                except FileNotFoundError:
                    self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": "待登记文件不存在或不可用"}))
                except (FileExistsError, NotADirectoryError, RuntimeError):
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "批处理队列当前无法启动；勾选写入或校验时请先挂载 LTFS"}))
                except OSError as exc:
                    print(f"register-workflow launch error: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "批处理队列启动失败"}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_batch_job_state(job)}))
            elif parsed.path == "/api/staging/register-batch":
                try:
                    data = self.read_json_body(maximum=REGISTER_QUEUE_MAX_PATH_BYTES)
                    if data.get("confirm") is not True:
                        raise ValueError("confirmation required")
                    job = start_register_batch_job(data.get("names"))
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "登记请求无效"}))
                except FileNotFoundError:
                    self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": "待登记文件不存在或不可用"}))
                except (FileExistsError, NotADirectoryError, RuntimeError):
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "登记任务当前无法启动"}))
                except OSError as exc:
                    print(f"register-batch launch error: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "登记任务启动失败"}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_register_job_state(job)}))
            elif parsed.path == "/api/staging/register":
                try:
                    data = self.read_json_body()
                    if data.get("confirm") is not True:
                        raise ValueError("confirmation required")
                    job = start_register_job(str(data.get("path") or data.get("name") or ""), str(data.get("source") or ""))
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "登记请求无效"}))
                except FileNotFoundError:
                    self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": "待登记文件不存在或不可用"}))
                except (FileExistsError, NotADirectoryError, RuntimeError):
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "登记任务当前无法启动"}))
                except OSError as exc:
                    print(f"register launch error: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "登记任务启动失败"}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_register_job_state(job)}))
            elif parsed.path == "/api/staging/import-path-preflight":
                data = self.read_json_body(maximum=4096)
                if set(data) - {"path"}:
                    raise ValueError("飞牛文件夹导入预检包含未知字段")
                preflight = folder_import_preflight(str(data.get("path") or ""))
                self.send_bytes(
                    200,
                    "application/json; charset=utf-8",
                    json_bytes({"ok": True, "preflight": preflight}),
                )
            elif parsed.path == "/api/staging/import-path":
                data = self.read_json_body()
                if set(data) - {"confirm", "path", "mode", "archive_name", "compression_level"}:
                    raise ValueError("飞牛文件夹导入请求包含未知字段")
                if data.get("confirm") is not True:
                    raise ValueError("必须明确确认从飞牛路径导入整个文件夹")
                job = start_import_job(
                    str(data.get("path") or ""),
                    data.get("mode", "copy"),
                    data.get("archive_name"),
                    (
                        data["compression_level"]
                        if "compression_level" in data
                        else _IMPORT_COMPRESSION_UNSET
                    ),
                )
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/archive":
                data = self.read_json_body()
                if data.get("confirm") is not True:
                    raise ValueError("必须明确确认写入磁带")
                files = data.get("files")
                if not isinstance(files, list):
                    raise ValueError("files 必须是数组")
                verification_mode = data.get("verification_mode", "quick")
                job = start_archive_job(files, verification_mode)
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/download-directory":
                try:
                    data = self.read_json_body()
                    download = create_directory_download_token(
                        str(data.get("path") or ""),
                        str(self.client_address[0]),
                    )
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "目录下载请求无效"}))
                except (FileNotFoundError, NotADirectoryError):
                    self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": "下载目录不存在或不可用"}))
                except RuntimeError:
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": "当前磁带状态不允许目录下载"}))
                except OSError as exc:
                    print(f"directory download preflight failed: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "目录下载准备失败"}))
                else:
                    self.send_bytes(200, "application/json; charset=utf-8", json_bytes({"ok": True, "download": download}))
            elif parsed.path == "/api/tape/reload":
                try:
                    job = start_reload_job(self.read_json_body())
                except ValueError as exc:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
                except (RuntimeError, OSError) as exc:
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/maintenance":
                try:
                    job = start_maintenance_job(self.read_json_body())
                except ValueError as exc:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
                except (RuntimeError, OSError) as exc:
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/eject":
                data = self.read_json_body()
                if data.get("confirm") is not True:
                    raise ValueError("必须明确确认安全退带")
                job = start_eject_job()
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/format-preflight":
                self.read_json_body()
                preflight = create_format_preflight(self.client_address[0])
                self.send_bytes(200, "application/json; charset=utf-8", json_bytes({"ok": True, "preflight": preflight}))
            elif parsed.path == "/api/tape/format":
                data = self.read_json_body()
                job = start_format_job(data, self.client_address[0])
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/delete-directory-preflight":
                try:
                    data = self.read_json_body()
                    preflight = create_directory_delete_preflight(
                        str(data.get("path") or ""),
                        str(self.client_address[0]),
                    )
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "目录移除预检请求无效"}))
                except (FileNotFoundError, NotADirectoryError):
                    self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": "目录不存在或不可用"}))
                except (FileExistsError, RuntimeError) as exc:
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": _delete_conflict_detail(exc, "当前磁带状态不允许目录移除预检")}))
                except Exception as exc:
                    print(f"directory delete preflight failed: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "目录移除预检失败"}))
                else:
                    self.send_bytes(200, "application/json; charset=utf-8", json_bytes({"ok": True, "preflight": preflight}))
            elif parsed.path == "/api/tape/delete-directory":
                try:
                    data = self.read_json_body()
                    job = start_tape_directory_delete_job(data, str(self.client_address[0]))
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "目录移除请求无效"}))
                except (FileNotFoundError, FileExistsError, NotADirectoryError, RuntimeError) as exc:
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": _delete_conflict_detail(exc, "目录移除任务当前无法启动")}))
                except Exception as exc:
                    print(f"directory delete launch failed: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "目录移除任务启动失败"}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_delete_job_state(job)}))
            elif parsed.path == "/api/tape/verify":
                data = self.read_json_body()
                if data.get("confirm") is not True:
                    raise ValueError("必须明确确认完整回读校验")
                job = start_verify_job(str(data.get("path") or ""))
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/verify-workflow":
                data = self.read_json_body(maximum=REGISTER_QUEUE_MAX_PATH_BYTES)
                if set(data) != {"confirm", "paths", "media_serial", "options"} or data.get("confirm") is not True:
                    raise ValueError("必须明确确认回读任务队列")
                job = start_verify_batch_workflow(data["paths"], data["options"], data["media_serial"])
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_batch_job_state(job)}))
            elif parsed.path == "/api/tape/verify-all":
                data = self.read_json_body()
                if data.get("confirm") is not True:
                    raise ValueError("必须明确确认一键完整回读校验")
                job = start_verify_job(None)
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_job_state(job)}))
            elif parsed.path == "/api/tape/delete":
                try:
                    data = self.read_json_body()
                    job = start_tape_delete_job(data)
                except ValueError:
                    self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": "文件移除请求无效"}))
                except (FileNotFoundError, FileExistsError, NotADirectoryError, RuntimeError) as exc:
                    self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": _delete_conflict_detail(exc, "文件移除任务当前无法启动")}))
                except Exception as exc:
                    print(f"file delete launch failed: {type(exc).__name__}", flush=True)
                    self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": "文件移除任务启动失败"}))
                else:
                    self.send_bytes(202, "application/json; charset=utf-8", json_bytes({"ok": True, "job": public_delete_job_state(job)}))
            elif parsed.path in {"/api/tape/mount", "/api/tape/unmount"}:
                data = self.read_json_body()
                if data.get("confirm") is not True:
                    raise ValueError("必须明确确认挂载状态操作")
                action = "start" if parsed.path.endswith("/mount") else "stop"
                result = control_ltfs_service(action)
                self.send_bytes(202, "application/json; charset=utf-8", json_bytes(result))
            else:
                self.send_bytes(405, "application/json; charset=utf-8", json_bytes({"error": "method not allowed"}))
        except (BrokenPipeError, ConnectionResetError):
            pass
        except ValueError as exc:
            self.send_bytes(400, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except FileNotFoundError as exc:
            self.send_bytes(404, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except (FileExistsError, NotADirectoryError) as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except RuntimeError as exc:
            self.send_bytes(409, "application/json; charset=utf-8", json_bytes({"error": str(exc)}))
        except OSError as exc:
            self.send_bytes(500, "application/json; charset=utf-8", json_bytes({"error": f"磁带操作失败：{exc}"}))

    def log_message(self, fmt: str, *args) -> None:
        safe_args = tuple(
            re.sub(
                r"(/play)\?[^\s]*",
                r"\1?[REDACTED]",
                re.sub(
                    r"(/api/tape/search)\?[^\s]*",
                    r"\1?[REDACTED]",
                    re.sub(
                        r"(/api/tape/play\?token=)[^\s]+",
                        r"\1[REDACTED]",
                        re.sub(
                            r"(/api/tape/transcode/[0-9a-f]{32}/[^?\s]+\?token=)[^\s]+",
                            r"\1[REDACTED]",
                            re.sub(
                                r"(/api/tape/directory\.zip\?token=)[^\s]+",
                                r"\1[REDACTED]",
                                str(value),
                            ),
                        ),
                    ),
                ),
            )
            for value in args
        )
        print(f"{self.address_string()} - {fmt % safe_args}", flush=True)


if __name__ == "__main__":
    initialize_playback_disk_cache()
    threading.Thread(
        target=batch_orchestration_loop,
        name="register-batch-orchestrator",
        daemon=True,
    ).start()
    threading.Thread(
        target=archive_orchestration_loop,
        name="archive-proof-orchestrator",
        daemon=True,
    ).start()
    threading.Thread(
        target=task_log_maintenance_loop,
        name="task-log-retention",
        daemon=True,
    ).start()
    threading.Thread(
        target=cleaning_media_monitor_loop,
        name="cleaning-media-observer",
        daemon=True,
    ).start()
    server = RestrictedThreadingHTTPServer((HOST, PORT), Handler)
    print(f"FnOS Tape Monitor listening on http://{HOST}:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_current_web_transcode("service-stop", timeout=20.0)
        stop_playback_disk_cache("service-stop")
        server.server_close()
