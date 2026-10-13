"""Offline movie presentation derived from the existing, validated tape catalog.

No movie browsing operation reads LTFS or contacts a metadata provider. Curated
metadata and content-addressed posters are kept separately from checksum records.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import unicodedata

VIDEO_EXTENSIONS = frozenset({'.mkv', '.mp4', '.iso', '.img', '.ts', '.m2ts', '.avi', '.mov', '.m4v', '.wmv'})
EPISODE = re.compile(r'(?i)(?:\bS\d{1,2}E\d{1,3}\b|[._ ]Ep?\d{1,3}[._ ]|第\s*\d+\s*[集季]|全[一二三四五六七八九十\d]+季)')
YEAR = re.compile(r'(?<!\d)((?:19|20)\d{2})(?!\d)')
TECH = re.compile(r'(?i)(?:\s|[._\[(])*(?:4K|[128]K|1080P|2160P|720P|REMUX|BLU.?RAY|BDREMUX|UHD|Criterion|蓝光|原盘|杜比|国英|内封|特效|珍藏版|重制版|完整版|\d+G)(?:.*)$')


def normalized(value: str) -> str:
    return re.sub(r'[^\w\u4e00-\u9fff]', '', unicodedata.normalize('NFKC', value).casefold())


def infer_movie(folder: str, name: str) -> tuple[str, int | None]:
    text = unicodedata.normalize('NFKC', folder or Path(name).stem).strip()
    years = re.findall(r'[（(\[]\s*((?:19|20)\d{2})\s*[）)\]]', text)
    year = int(years[-1]) if years else None
    if year is None and not text.isdigit():
        explicit = re.findall(r'(?:^|[.\s])((?:19|20)\d{2})(?=$|[.\s])', text)
        year = int(explicit[-1]) if explicit else None
    if year is None:
        file_years = YEAR.findall(name)
        year = int(file_years[-1]) if file_years else None
    if year is None:
        years = YEAR.findall(text)
        year = int(years[-1]) if years else None
    text = re.sub(r'^((?:19|20)\d{2})\s+(?=[\u4e00-\u9fff])', '', text)
    text = re.sub(r'[（(\[]\s*(?:19|20)\d{2}\s*[）)\]]', '', text)
    text = re.sub(r'[.\s]+(?:19|20)\d{2}(?:[.\s]|$).*', '', text)
    text = TECH.sub('', text)
    # A bilingual folder starts with its Chinese title. English remains metadata.
    if re.match(r'[\u4e00-\u9fff\d]', text):
        text = re.split(r'[.\s]+(?=[A-Za-z])', text, maxsplit=1)[0]
        text = re.sub(r'\s*[(（](?:番外|导演剪辑版|加长版)[)）]', '', text)
    return text.strip(' ._-[]'), year


def inventory(entries: list[dict]) -> tuple[list[dict], int]:
    folders: dict[str, list[dict]] = defaultdict(list)
    for entry in entries:
        path = Path(entry['tape_path'])
        if path.suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        if any(normalized(part) in {'extras', 'extra', 'sample', 'samples', 'trailers', '花絮', '预告片'} for part in path.parts):
            continue
        parts = path.parts
        folder = parts[1] if len(parts) >= 3 and parts[0].casefold() == 'archive' else (parts[0] if len(parts) > 1 else '')
        key = folder or path.stem
        folders[key].append(entry)
    movies = []
    tv_files = 0
    for folder, files in folders.items():
        if EPISODE.search(folder) or any(EPISODE.search(f['name']) for f in files) or len(files) > 6:
            tv_files += len(files)
            continue
        title, year = infer_movie(folder, files[0]['name'])
        identity = normalized(title) + ':' + str(year or '')
        movies.append({'key': hashlib.sha256(identity.encode()).hexdigest()[:24], 'title': title or folder, 'year': year, 'folder': folder, 'locations': files})
    return movies, tv_files


def load_metadata(root: Path) -> dict:
    path = Path(root) / 'movie-library' / 'metadata.json'
    if not path.exists():
        return {'movies': {}, 'updated_at': None}
    data = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(data, dict) or not isinstance(data.get('movies'), dict):
        raise ValueError('电影资料索引格式无效')
    return data


def snapshot(entries: list[dict], root: Path, media_count: int) -> dict:
    inferred, tv_files = inventory(entries)
    metadata = load_metadata(root)
    grouped: dict[str, dict] = {}
    for item in inferred:
        extra = metadata['movies'].get(item['key'], {})
        if extra.get('kind') == 'tv':
            tv_files += len(item['locations'])
            continue
        identity = str(extra.get('douban_id') or item['key'])
        if identity not in grouped:
            movie = {key: extra[key] for key in ('original_title', 'directors', 'actors', 'genres', 'countries', 'languages', 'release_date', 'runtime', 'synopsis', 'douban_rating', 'douban_votes', 'douban_url', 'imdb_rating', 'imdb_votes', 'imdb_url', 'imdb_id', 'douban_id', 'source_url', 'rating_updated_at', 'imdb_rating_updated_at', 'poster_source', 'poster_source_url', 'match_status') if key in extra}
            movie.update({'id': item['key'], 'title': extra.get('title') or item['title'], 'year': extra.get('year') or item['year'], 'locations': [], 'poster_url': None})
            poster = extra.get('poster_file', '')
            if re.fullmatch(r'[a-f0-9]{64}\.(?:jpg|png|webp|avif)', poster):
                movie['poster_url'] = '/movie-posters/' + poster
            grouped[identity] = movie
        movie = grouped[identity]
        movie['locations'].extend({k: f.get(k) for k in ('media_serial', 'tape_serial', 'barcode', 'volume_name', 'catalog_synced_at', 'tape_path', 'name', 'size', 'archived_at')} for f in item['locations'])
    movies = list(grouped.values())
    for movie in movies:
        unique = {(f['media_serial'], f['tape_path']): f for f in movie['locations']}
        movie['locations'] = sorted(unique.values(), key=lambda f: (f['media_serial'], f['tape_path']))
        movie['tape_count'] = len({f['media_serial'] for f in movie['locations']})
        movie['version_count'] = len(movie['locations'])
    movies.sort(key=lambda m: (m['title'], m['year'] or 0))
    tapes = {f['media_serial']: {'media_serial': f['media_serial'], 'tape_serial': f['tape_serial'], 'volume_name': f['volume_name']} for m in movies for f in m['locations']}
    return {'movies': movies, 'total': len(movies), 'tapes': sorted(tapes.values(), key=lambda t: t['media_serial']), 'scanned_media_count': media_count, 'excluded_episode_files': tv_files, 'metadata_updated_at': metadata.get('updated_at'), 'generated_at': datetime.now().astimezone().isoformat(timespec='seconds')}


def handle_get(handler, parsed, entries_reader, root: Path, web_dir: Path) -> bool:
    """Explicit read-only routes; never expose arbitrary files or remote proxies."""
    if parsed.path == '/api/movies':
        try:
            entries, count, _record_count = entries_reader()
            result = snapshot(entries, root, count)
        except (ValueError, RuntimeError, OSError):
            handler.send_bytes(409, 'application/json; charset=utf-8', json.dumps({'error': '磁带目录或影片资料索引不完整，请刷新或检查目录同步'}).encode())
        else:
            handler.send_bytes(200, 'application/json; charset=utf-8', json.dumps(result, ensure_ascii=False).encode())
        return True
    if parsed.path in {'/movies.js', '/movies.css'}:
        target = Path(web_dir) / parsed.path[1:]
        try:
            body = target.read_bytes()
        except OSError:
            handler.send_bytes(404, 'text/plain; charset=utf-8', b'not found')
        else:
            content_type = 'text/javascript; charset=utf-8' if target.suffix == '.js' else 'text/css; charset=utf-8'
            handler.send_bytes(200, content_type, body)
        return True
    if parsed.path.startswith('/movie-posters/'):
        filename = parsed.path.removeprefix('/movie-posters/')
        if not re.fullmatch(r'[a-f0-9]{64}\.(?:jpg|png|webp|avif)', filename):
            handler.send_bytes(404, 'text/plain', b'not found')
            return True
        try:
            fd = os.open(Path(root) / 'movie-library' / 'posters' / filename, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
            with os.fdopen(fd, 'rb') as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 4 * 1024 * 1024:
                    raise ValueError('invalid poster')
                body = stream.read()
        except (ValueError, OSError):
            handler.send_bytes(404, 'text/plain', b'not found')
        else:
            kind = {'jpg': 'image/jpeg', 'png': 'image/png', 'webp': 'image/webp', 'avif': 'image/avif'}[filename.rsplit('.', 1)[1]]
            handler.send_bytes(200, kind, body, {'Cache-Control': 'private, max-age=86400, immutable'})
        return True
    return False
