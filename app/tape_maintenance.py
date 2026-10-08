#!/usr/bin/env python3
"""Persistent retension schedule for known physical tape media.

The schedule is stored beside the existing checksum catalog.  It intentionally
keeps maintenance history separate from file verification records: a successful
retension is a physical transport operation, not a SHA-256 readback result.
"""
from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
from typing import Any

import tape_catalog


SCHEMA_VERSION = 1
DEFAULT_INTERVAL_DAYS = max(
    1,
    int(os.environ.get("TAPE_MONITOR_RETENSION_INTERVAL_DAYS", "365")),
)
DEFAULT_WARNING_DAYS = max(
    0,
    int(os.environ.get("TAPE_MONITOR_RETENSION_WARNING_DAYS", "30")),
)
STATE_FILENAME = "maintenance.json"


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def state_path(root: Path = tape_catalog.DEFAULT_ROOT) -> Path:
    return Path(root) / STATE_FILENAME


def _parse_time(value: object) -> dt.datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.datetime.now().astimezone().tzinfo)
    return parsed.astimezone()


def _iso(value: dt.datetime | None) -> str | None:
    return value.astimezone().isoformat(timespec="seconds") if value else None


def _empty_state() -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "interval_days": DEFAULT_INTERVAL_DAYS,
        "warning_days": DEFAULT_WARNING_DAYS,
        "media": {},
        "updated_at": now(),
    }


def _read_state(root: Path) -> dict[str, Any]:
    raw = tape_catalog.read_json(state_path(root), _empty_state())
    if not isinstance(raw, dict) or raw.get("schema_version") != SCHEMA_VERSION:
        return _empty_state()
    media = raw.get("media")
    if not isinstance(media, dict):
        media = {}
    cleaned: dict[str, dict[str, Any]] = {}
    for serial, record in media.items():
        try:
            safe_serial = tape_catalog.safe_media_serial(str(serial))
        except ValueError:
            continue
        if not isinstance(record, dict):
            continue
        cleaned[safe_serial] = dict(record)
    interval = raw.get("interval_days", DEFAULT_INTERVAL_DAYS)
    warning = raw.get("warning_days", DEFAULT_WARNING_DAYS)
    if type(interval) is not int or interval < 1 or interval > 3650:
        interval = DEFAULT_INTERVAL_DAYS
    if type(warning) is not int or warning < 0 or warning > interval:
        warning = DEFAULT_WARNING_DAYS
    return {
        "schema_version": SCHEMA_VERSION,
        "interval_days": interval,
        "warning_days": warning,
        "media": cleaned,
        "updated_at": raw.get("updated_at") if isinstance(raw.get("updated_at"), str) else now(),
    }


def _write_state(root: Path, state: dict[str, Any]) -> None:
    state = {
        "schema_version": SCHEMA_VERSION,
        "interval_days": int(state.get("interval_days", DEFAULT_INTERVAL_DAYS)),
        "warning_days": int(state.get("warning_days", DEFAULT_WARNING_DAYS)),
        "media": state.get("media", {}),
        "updated_at": now(),
    }
    tape_catalog.atomic_json(state_path(root), state)


def _latest_archive_time(files: list[dict[str, Any]]) -> tuple[dt.datetime | None, str | None]:
    candidates: list[tuple[dt.datetime, str]] = []
    for record in files:
        for field in ("archived_at", "write_completed_at", "completed_at"):
            parsed = _parse_time(record.get(field))
            if parsed is not None:
                candidates.append((parsed, "archive"))
                break
    if not candidates:
        return None, None
    return max(candidates, key=lambda item: item[0])


def _known_media(root: Path) -> list[str]:
    media_root = Path(root) / "media"
    if not media_root.is_dir():
        return []
    serials: list[str] = []
    for path in sorted(media_root.iterdir(), key=lambda item: item.name):
        if not path.is_dir():
            continue
        try:
            serials.append(tape_catalog.safe_media_serial(path.name))
        except ValueError:
            continue
    return serials


def _baseline(
    serial: str,
    volume: dict[str, Any],
    files: list[dict[str, Any]],
    record: dict[str, Any],
) -> tuple[dt.datetime | None, str | None]:
    retension = _parse_time(record.get("last_retension_at"))
    archived, source = _latest_archive_time(files)
    if retension is not None and (archived is None or retension >= archived):
        return retension, "retension"
    if archived is not None:
        return archived, source
    # A later catalog refresh or eject does not imply transport across the
    # whole reel.  Only the first known appearance is a conservative fallback.
    for field in ("catalog_created_at", "identified_at"):
        parsed = _parse_time(volume.get(field))
        if parsed is not None:
            return parsed, "first_seen"
    return None, None


def _status(due: dt.datetime | None, current: dt.datetime, warning_days: int) -> str:
    if due is None:
        return "untracked"
    if due <= current:
        return "overdue"
    if due <= current + dt.timedelta(days=warning_days):
        return "due_soon"
    return "ok"


def snapshot(root: Path = tape_catalog.DEFAULT_ROOT, *, current: dict | None = None, job: dict | None = None) -> dict:
    """Return all known media with a derived next retension date."""
    root = Path(root)
    with tape_catalog.catalog_lock(root):
        state = _read_state(root)
        interval = int(state["interval_days"])
        warning = int(state["warning_days"])
        media_records = state["media"]
        current_media = dict(current or tape_catalog.read_json(tape_catalog.current_media_path(root), {}))
        current_serial = str(current_media.get("media_serial") or "")
        current_time = dt.datetime.now().astimezone()
        rows: list[dict[str, Any]] = []
        for serial in _known_media(root):
            volume = tape_catalog.read_json(tape_catalog.volume_path(serial, root), {})
            catalog = tape_catalog.catalog_snapshot(serial, root)
            record = media_records.get(serial, {})
            baseline, baseline_source = _baseline(serial, volume, catalog.get("files", []), record)
            due = baseline + dt.timedelta(days=interval) if baseline else None
            status = _status(due, current_time, warning)
            latest_error = record.get("last_error") if isinstance(record.get("last_error"), str) else None
            rows.append({
                "media_serial": serial,
                "tape_serial": volume.get("tape_serial"),
                "barcode": volume.get("barcode"),
                "volume_name": volume.get("volume_name"),
                "media_generation": volume.get("media_generation"),
                "file_count": len(catalog.get("files", [])),
                "baseline_at": _iso(baseline),
                "baseline_source": baseline_source,
                "last_retension_at": _iso(_parse_time(record.get("last_retension_at"))),
                "next_due_at": _iso(due),
                "status": status,
                "last_job_id": record.get("last_job_id"),
                "last_result": record.get("last_result"),
                "last_error": latest_error,
                "is_current": serial == current_serial and current_media.get("present") is not False,
                "mounted": bool(serial == current_serial and current_media.get("mounted")),
            })
    counts = {key: sum(1 for row in rows if row["status"] == key) for key in ("overdue", "due_soon", "ok", "untracked")}
    return {
        "schema_version": SCHEMA_VERSION,
        "interval_days": interval,
        "warning_days": warning,
        "generated_at": now(),
        "rows": rows,
        "counts": counts,
        "due_count": counts["overdue"],
        "current_media": current_media or None,
        "job": dict(job or {"status": "none", "job_id": None}),
        "semantics": "LTFS 两个分区共用 BOT/EOT 端点但属于不同 wrap；回带先核对双分区，再选择容量较大的分区执行：带头 → 逻辑末端 → 带头；默认周期 365 天。",
    }


def record_result(
    media_serial: str,
    *,
    job_id: str,
    status: str,
    at: str | None = None,
    error: str | None = None,
    root: Path = tape_catalog.DEFAULT_ROOT,
) -> None:
    serial = tape_catalog.safe_media_serial(media_serial)
    if not isinstance(job_id, str) or not job_id:
        raise ValueError("invalid maintenance job id")
    if status not in {"passed", "failed"}:
        raise ValueError("invalid maintenance result")
    stamp = at or now()
    if _parse_time(stamp) is None:
        raise ValueError("invalid maintenance timestamp")
    with tape_catalog.catalog_lock(Path(root)):
        state = _read_state(Path(root))
        record = dict(state["media"].get(serial, {}))
        record.update({
            "last_job_id": job_id,
            "last_result": status,
            "last_attempt_at": stamp,
        })
        if status == "passed":
            record.update({"last_retension_at": stamp, "last_error": None})
        else:
            record["last_error"] = str(error or "回带任务失败")[:2000]
        state["media"][serial] = record
        _write_state(Path(root), state)
