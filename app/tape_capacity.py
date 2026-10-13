"""Advisory LTFS capacity accounting, never used to authorize writes/deletion."""
from __future__ import annotations

from datetime import datetime
import hashlib
from pathlib import Path
import shutil


def _mount_record(text: str, mount_dir: Path) -> tuple | None:
    matches = []
    for line in text.splitlines():
        before, separator, after = line.partition(' - ')
        fields, filesystem = before.split(), after.split()
        if len(fields) < 5 or fields[4] != str(mount_dir):
            continue
        if not separator or len(fields) < 6 or len(filesystem) < 3:
            return None
        # Mount/parent IDs and ro/rw/propagation flags differ across systemd
        # namespaces. Device, root, target, filesystem type and source do not.
        matches.append((tuple(fields[:5]), tuple(fields[2:5] + filesystem[:2])))
    # A stacked/ambiguous mount must not select a stale hidden mount by order.
    return matches[0] if len(matches) == 1 else None


def mount_key(mount_dir: Path) -> str | None:
    """Shared host mount identity; reads /proc only, never touches LTFS."""
    try:
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        host_path = Path('/proc/1/mountinfo')
        host = _mount_record(host_path.read_text(), mount_dir)
        local = _mount_record(Path('/proc/self/mountinfo').read_text(), mount_dir)
        if not boot or not host or not local or host[1] != local[1]:
            return None
        # Keep the host's mount ID in the key so a real unmount/remount still
        # invalidates the baseline. Check again for a transition while reading.
        if _mount_record(host_path.read_text(), mount_dir) != host:
            return None
        value = '|'.join((boot, *host[0], *host[1]))
        return 'host-v2:' + hashlib.sha256(value.encode()).hexdigest()
    except OSError:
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
