"""Advisory LTFS capacity accounting, never used to authorize writes/deletion."""
from __future__ import annotations

from datetime import datetime
import hashlib
from pathlib import Path
import shutil


def mount_key(mount_dir: Path) -> str | None:
    """Kernel metadata only: no stat, directory walk, or device command on LTFS."""
    try:
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        for line in Path('/proc/self/mountinfo').read_text().splitlines():
            fields = line.split()
            if len(fields) > 6 and fields[4] == str(mount_dir) and boot:
                return hashlib.sha256((boot + '|' + '|'.join(fields[:6])).encode()).hexdigest()
    except OSError:
        pass
    return None


def valid(value: object) -> bool:
    return (isinstance(value, dict)
            and all(type(value.get(k)) is int for k in ('total', 'used', 'free'))
            and value['total'] > 0 and 0 <= value['free'] <= value['total']
            and value['used'] == value['total'] - value['free'])


def capture(mount_dir: Path, media_serial: str, *, job_id: str | None = None) -> dict | None:
    """Caller must own the tape operation lock, before any payload write begins."""
    key = mount_key(mount_dir)
    if not key or not media_serial:
        return None
    try:
        usage = shutil.disk_usage(mount_dir)
        result = dict(total=usage.total, used=usage.total - usage.free, free=usage.free,
                      media_serial=media_serial, mount_key=key, job_id=job_id,
                      generated_at=datetime.now().astimezone().isoformat(timespec='seconds'))
        if valid(result) and mount_key(mount_dir) == key:
            return result
    except (OSError, ValueError):
        pass
    # Capacity is optional telemetry; a failed probe must not fail an archive.
    return None


def from_job(job: dict, media_serial: str, key: str) -> dict | None:
    """Derive capacity from persisted writer telemetry, not readback progress."""
    base = job.get('tape_capacity_baseline')
    written = job.get('capacity_written_bytes')
    if (not valid(base) or not key or base.get('mount_key') != key
            or base.get('media_serial') != media_serial or job.get('media_serial') != media_serial
            or not job.get('job_id') or base.get('job_id') != job['job_id']
            or type(written) is not int or written < 0):
        return None
    free = max(0, base['free'] - written)
    if job.get('capacity_exhausted') is True:
        free = 0
    return dict(state='available', total=base['total'], used=base['total'] - free,
                free=free, media_serial=media_serial, generated_at=base.get('generated_at'),
                estimated=True, written_bytes=written)


def public_snapshot(base: dict) -> dict:
    return {**{k: base[k] for k in ('total', 'used', 'free', 'media_serial', 'generated_at')},
            'state': 'available', 'estimated': False}
