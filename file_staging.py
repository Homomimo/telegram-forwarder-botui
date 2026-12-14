"""Persistent Telegram downloads and the media catalog."""

import asyncio
from contextlib import closing
import json
import logging
import os
from pathlib import Path
import re
import secrets
import sqlite3
import stat
import time
from typing import NamedTuple

from pyrogram import errors
from pyrogram.raw import types

from telegram_client import FLOOD_WAIT

from accounts import TDLAccountWait
from channel_input import parse_reference
from monitor_clone import expected_size, media_key

logger = logging.getLogger(__name__)
DOWNLOADS = Path('/downloads')
PAGE_SIZE = 7
PREVIEW_PAGE_SIZE = 24
MAX_ALBUM = 10
MAX_DOWNLOAD_RANGE = 500
MAX_DOWNLOAD_LINKS = 20
ALBUM_WINDOW = 19
PREVIEW_TYPES = frozenset({
    'image/jpeg', 'image/png', 'image/webp', 'image/gif', 'image/avif',
    'video/mp4', 'video/webm', 'video/ogg', 'video/quicktime',
})
FILE_ID = re.compile(r'[1-9]\d{0,18}-[1-9]\d{0,9}')
FILENAME_SEPARATORS = frozenset('/\\:*?"<>|')
TDL_DOWNLOAD_STATS = re.compile(r'\[\s*([0-9]{1,15}(?:\.[0-9]{1,3})?) (B|KB|MB|GB|TB)(?=\s+in\s|;|\])')
TERMINAL_ESCAPE = re.compile(r'\x1b\[[0-?]*[ -/]*[@-~]')
PROGRESS_INTERVAL = 4
DOWNLOAD_PANEL_TIMEOUT = 5


class FileJob(NamedTuple):
    id: int
    kind: str
    state: str
    result: str
    link: str | None
    created_at: float | None
    finished_at: float | None
    plan: dict
    completed: int
    ready: float = 0
    tdl_ready: float = 0


def mounted_downloads():
    if not DOWNLOADS.is_dir() or DOWNLOADS.is_symlink():
        return None
    # A Linux bind mount may have the same device number as its parent.
    try:
        with open('/proc/self/mountinfo', encoding='utf-8') as mounts:
            if any(line.split()[4] == str(DOWNLOADS) for line in mounts):
                return DOWNLOADS
    except FileNotFoundError:
        pass
    return None


def parse_link(link):
    reference = parse_reference(link)
    if reference.post is None:
        raise ValueError('请发送单条 Telegram 帖子链接，例如 https://t.me/c/1234567890/42。')
    return reference.peer, reference.post


def media_info(post):
    try:
        key = media_key(post)
    except ValueError as exc:
        raise ValueError('该消息的媒体类型暂不支持下载。') from exc
    if key.startswith('photo:'):
        return {'name': '照片.jpg', 'mime': 'image/jpeg', 'media_key': key}
    if not key.startswith('document:'):
        raise ValueError('该消息没有可用的图片、视频或文件。')
    doc = post.media.document
    name = next((attr.file_name for attr in doc.attributes if isinstance(attr, types.DocumentAttributeFilename)), '')
    name = name.replace('\\', '/').rsplit('/', 1)[-1]
    return {'name': name or '文件', 'mime': doc.mime_type, 'media_key': key}


def filename_part(value):
    return ''.join('_' if c in FILENAME_SEPARATORS or not c.isprintable() else c for c in value).strip(' .')


def fit_filename(value, limit):
    return value.encode('utf-8')[:limit].decode('utf-8', errors='ignore')


def staged_name(channel, filename, message_id, *, channel_id=None):
    prefix = f'{fit_filename(filename_part(channel), 90)}_'
    if channel_id is not None:
        prefix += f'{channel_id}_'
    prefix += f'{message_id}_'
    name = filename_part(filename) or '文件'
    stem, extension = os.path.splitext(name)
    if len(extension.encode('utf-8')) > 24:
        stem, extension = name, ''
    budget = 240 - len((prefix + extension).encode('utf-8'))
    return (prefix + fit_filename(stem, budget) + extension).rstrip(' .')


def download_name(plan, item):
    channel = item.get('channel', plan.get('channel'))
    title = item.get('title', plan.get('title'))
    channel_id = channel if plan.get('channels', 1) > 1 else None
    return staged_name(title, item['name'], item['mid'], channel_id=channel_id)


def matches_file(status, item):
    # Older catalogs and checkpoints only recorded the expected length.
    return (stat.S_ISREG(status.st_mode) and status.st_size == item['size']
            and ('inode' not in item or status.st_ino == item['inode'])
            and ('mtime_ns' not in item or status.st_mtime_ns == item['mtime_ns']))


def size_label(size):
    if size < 1024:
        return f'{size} B'
    if size < 1024**2:
        return f'{size / 1024:.1f} KB'
    return f'{size / 1024**2:.1f} MB'


def tdl_transfer_bytes(record):
    # The transfer tracker reports cumulative bytes. Ignore resource stats and message counts.
    matches = TDL_DOWNLOAD_STATS.findall(TERMINAL_ESCAPE.sub('', record))
    if not matches:
        return None
    amount, unit = matches[-1]
    return int(float(amount) * 1024 ** ('B', 'KB', 'MB', 'GB', 'TB').index(unit))


class FileStaging:
    def __init__(self, bot, data, root):
        self.bot = bot
        self.root = root
        self.db_path = data / 'file_staging.sqlite3'
        self.wake = asyncio.Event()
        self.worker = None
        self.active = None
        self.active_job = None
        self.progress: dict[int, str] = {}
        self.storage_warning = ''
        self._cleanup_pending = True
        self._schema_ready = False

    @staticmethod
    def _initialize_schema(db):
        # Keep the database on /data and the media under the independently mounted directory.
        db.execute('CREATE TABLE IF NOT EXISTS files(id TEXT PRIMARY KEY, job INTEGER NOT NULL, '
                   'payload TEXT NOT NULL)')
        db.execute('CREATE INDEX IF NOT EXISTS files_by_job ON files(job DESC, id)')
        db.execute('CREATE TABLE IF NOT EXISTS file_cleanup(id TEXT PRIMARY KEY)')
        db.execute('CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, owner INTEGER NOT NULL, '
                   'kind TEXT NOT NULL, state TEXT NOT NULL, payload TEXT NOT NULL, result TEXT NOT NULL DEFAULT \'\', '
                   'ready REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, '
                   'created_at REAL, finished_at REAL, work_token TEXT)')
        db.execute('CREATE INDEX IF NOT EXISTS jobs_by_owner_kind_state ON jobs(owner,kind,state)')
        columns = {row[1] for row in db.execute('PRAGMA table_info(jobs)')}
        if 'created_at' not in columns:
            db.execute('ALTER TABLE jobs ADD COLUMN created_at REAL')
        if 'finished_at' not in columns:
            db.execute('ALTER TABLE jobs ADD COLUMN finished_at REAL')
        if 'work_token' not in columns:
            db.execute('ALTER TABLE jobs ADD COLUMN work_token TEXT')
        db.execute('CREATE TABLE IF NOT EXISTS download_parts(job INTEGER NOT NULL, mid INTEGER NOT NULL, '
                   'payload TEXT NOT NULL, PRIMARY KEY(job, mid))')
        db.execute('CREATE TABLE IF NOT EXISTS file_settings(name TEXT PRIMARY KEY, enabled INTEGER NOT NULL)')

    def connect(self, *, timeout=5):
        db = sqlite3.connect(self.db_path, timeout=timeout)
        if not self._schema_ready:
            try:
                with db:
                    db.execute('BEGIN IMMEDIATE')
                    self._initialize_schema(db)
            except sqlite3.Error:
                db.close()
                raise
            self._schema_ready = True
        return db

    def has_pending(self):
        with closing(self.connect()) as db:
            return db.execute("SELECT 1 FROM jobs WHERE state IN ('pending','working','pausing','sending') LIMIT 1").fetchone() is not None

    def start(self):
        if self.worker is None or self.worker.done():
            self._cleanup_pending = True
            self.worker = asyncio.create_task(self.run())

    def _recover_jobs(self):
        with closing(self.connect(timeout=0)) as db, db:
            # Keep old publication records for verification while preventing any queued send from resuming.
            db.execute("UPDATE jobs SET state='review', result='旧发布任务曾开始发送，请核对目标频道。' "
                       "WHERE kind='publish' AND state='sending'")
            db.execute("UPDATE jobs SET state='failed', result='上传发布功能已移除，任务已取消。' "
                       "WHERE kind='publish' AND state IN ('pending','working')")
            db.execute("UPDATE jobs SET state='pending', payload=CASE WHEN json_valid(payload) "
                       "THEN json_set(payload,'$.verify_items',1) ELSE payload END "
                       "WHERE kind='download' AND state='working'")
            db.execute("UPDATE jobs SET state='paused' WHERE kind='download' AND state='pausing'")

    async def stop(self):
        if self.worker:
            self.worker.cancel()
            await asyncio.gather(self.worker, return_exceptions=True)
            self.worker = None

    def enqueue_download(self, owner, link, *, album=True, plan=None):
        payload = plan if plan is not None else {'link': link, 'album': album}
        with closing(self.connect()) as db, db:
            job = db.execute("INSERT INTO jobs(owner,kind,state,payload,created_at,work_token) "
                             "VALUES(?,'download','pending',?,?,?)",
                             (owner, json.dumps(payload), time.time(), secrets.token_hex(16))).lastrowid
        self.wake.set()
        return job

    def recent(self, owner):
        return self._jobs('WHERE owner=? ORDER BY id DESC LIMIT 5', (owner,))

    def queue_jobs(self, owner, states, limit, offset):
        placeholders = ','.join('?' for _ in states)
        direction = 'ASC' if states == ('pending',) else 'DESC'
        return self._jobs(
            f"WHERE owner=? AND kind='download' AND state IN ({placeholders}) "
            f"ORDER BY id {direction} LIMIT ? OFFSET ?",
            (owner, *states, limit, offset),
        )

    def completed_jobs(self, owner, limit, offset):
        return self._jobs(
            "WHERE owner=? AND kind='download' AND state='done' "
            "ORDER BY finished_at DESC,id DESC LIMIT ? OFFSET ?", (owner, limit, offset),
        )

    def completed_job_ids(self, owner):
        with closing(self.connect()) as db:
            return tuple(job for (job,) in db.execute(
                "SELECT id FROM jobs WHERE owner=? AND kind='download' AND state='done' ORDER BY id", (owner,)))

    def clear_completed_jobs(self, owner, job_ids):
        scope = ("owner=? AND kind='download' AND state='done' "
                 "AND id IN (SELECT value FROM json_each(?))")
        params = (owner, json.dumps(job_ids))
        with closing(self.connect()) as db, db:
            db.execute('DELETE FROM download_parts WHERE job IN (SELECT id FROM jobs WHERE ' + scope + ')', params)
            return db.execute('DELETE FROM jobs WHERE ' + scope, params).rowcount

    def job(self, owner, job):
        rows = self._jobs("WHERE owner=? AND id=? AND kind='download'", (owner, job))
        if not rows:
            raise ValueError('找不到这个下载任务。')
        return rows[0]

    def _jobs(self, clause, params):
        with closing(self.connect()) as db:
            rows = db.execute('SELECT id,kind,state,result,created_at,finished_at,payload,ready,'
                              '(SELECT count(*) FROM download_parts WHERE job=jobs.id '
                              "AND json_extract(download_parts.payload,'$.pending') IS NULL) FROM jobs " + clause, params)
            jobs = []
            for job, kind, state, result, created, finished, payload, ready, completed in rows:
                try:
                    plan = json.loads(payload) if kind == 'download' else {}
                except json.JSONDecodeError:
                    plan = {}
                if not isinstance(plan, dict):
                    plan = {}
                link = plan.get('link')
                if state == 'done':
                    completed = len(plan.get('items', ()))
                tdl_ready = self.bot.tdl_queue.blocked_until if state in ('pending', 'paused', 'failed') else 0
                jobs.append(FileJob(job, kind, state, self.progress.get(job, result) if state == 'working' else result,
                                    link if isinstance(link, str) else None, created, finished, plan, completed, ready,
                                    tdl_ready))
            return jobs

    @staticmethod
    def _queue_paused(db):
        row = db.execute("SELECT enabled FROM file_settings WHERE name='paused'").fetchone()
        return bool(row and row[0])

    def queue_paused(self):
        with closing(self.connect()) as db:
            return self._queue_paused(db)

    def set_queue_paused(self, paused):
        with closing(self.connect()) as db, db:
            if not paused and self._queue_paused(db):
                # Include jobs submitted while paused, even if they have no work directory yet.
                db.execute("UPDATE jobs SET payload=json_set(payload,'$.verify_items',1) "
                           "WHERE kind='download' AND state IN ('pending','working') AND json_valid(payload)")
            db.execute("INSERT OR REPLACE INTO file_settings VALUES('paused',?)", (int(paused),))
        if paused and self.active and not self.active.done() and not self.active.cancelling():
            self.active.cancel()
        self.wake.set()

    def queue_counts(self, owner=None, *, include_failed=False):
        scope, parameters = ('', ()) if owner is None else (' AND owner=?', (owner,))
        with closing(self.connect()) as db:
            terminal = ",'failed'" if include_failed else ""
            return dict(db.execute("SELECT state,count(*) FROM jobs WHERE kind='download' "
                                   f"AND state IN ('pending','working','pausing','paused'{terminal})" + scope +
                                   ' GROUP BY state', parameters))

    def control(self, owner, job, action):
        row = self.job(owner, job)
        destination = self.root / f'relay-job-{job}'
        if action == 'discard':
            if row.state not in ('paused', 'failed') or job == self.active_job:
                raise ValueError('只能放弃已暂停或失败的下载任务。')
            with closing(self.connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                working = self._work_directory(db, job)
                checkpoints = self._download_checkpoints(db, job)
                if db.execute('SELECT 1 FROM files WHERE job=?', (job,)).fetchone():
                    raise ValueError('这个任务已有暂存文件，请从暂存文件列表管理。')
                if working.is_symlink() or destination.is_symlink():
                    raise ValueError('下载目录不可用，请先核对暂存区。')
                if destination.exists():
                    # An interrupted catalog commit can leave the old work directory renamed.
                    # Use the checkpoints to distinguish that case from an unrelated host directory.
                    if working.exists() or not self._matches_checkpoints(destination, checkpoints):
                        raise ValueError('暂存目录与任务记录不匹配，请先核对暂存区。')
                    working = destination
                if working.exists():
                    self._clear_work_directory(working, checkpoints)
                db.execute('DELETE FROM download_parts WHERE job=?', (job,))
                db.execute('DELETE FROM jobs WHERE id=? AND owner=?', (job, owner))
            self.wake.set()
            return job
        if action == 'restart':
            if not row.link and not row.plan.get('items'):
                raise ValueError('此记录缺少下载来源，无法重新下载。')
            plan = dict(row.plan, refresh_items=True) if row.plan.get('items') else row.plan
            if row.state == 'done':
                return self.enqueue_download(owner, row.link, plan=plan)
        if action == 'pause':
            if row.state not in ('pending', 'working'):
                raise ValueError('任务当前不能暂停。')
            state = 'pausing' if row.state == 'working' else 'paused'
            with closing(self.connect()) as db, db:
                db.execute("UPDATE jobs SET state=?,result=CASE WHEN ready>? THEN result ELSE '' END WHERE id=?",
                           (state, time.time(), job))
            if state == 'pausing' and self.active_job == job and not self.active.done() and not self.active.cancelling():
                self.active.cancel()
            return state
        if action not in ('resume', 'restart') or row.state not in ('paused', 'failed'):
            raise ValueError('任务当前不能恢复或重新下载。')
        with closing(self.connect()) as db, db:
            if action == 'restart':
                db.execute('BEGIN IMMEDIATE')
                working = self._work_directory(db, job)
                checkpoints = self._download_checkpoints(db, job)
                if working.is_symlink() or destination.is_symlink():
                    raise ValueError('下载目录不可用，请先核对暂存区。')
                if destination.exists():
                    if working.exists() or not self._matches_checkpoints(destination, checkpoints):
                        raise ValueError('暂存目录与任务记录不匹配，请先核对暂存区。')
                    destination.rename(working)
                if working.exists():
                    self._clear_work_directory(working, checkpoints)
                db.execute('DELETE FROM download_parts WHERE job=?', (job,))
            else:
                plan = dict(row.plan, verify_items=True)
            db.execute("UPDATE jobs SET state='pending',payload=?,result=CASE WHEN ready>? THEN result ELSE '' END,"
                       "attempts=CASE WHEN ? THEN 0 ELSE attempts END,finished_at=NULL WHERE id=?",
                       (json.dumps(plan), time.time(), action == 'restart', job))
        self.wake.set()
        return job

    @staticmethod
    def decode_files(rows):
        return [dict(json.loads(payload), id=file_id) for file_id, payload in rows]

    def files(self, *, preview=False, page=0):
        with closing(self.connect()) as db:
            size = PREVIEW_PAGE_SIZE if preview else PAGE_SIZE
            clause, params = ' WHERE id NOT IN (SELECT id FROM file_cleanup)', ()
            if preview:
                params = tuple(sorted(PREVIEW_TYPES))
                clause += " AND json_extract(payload,'$.mime') IN (" + ','.join('?' for _ in params) + ')'
            total = db.execute('SELECT count(*) FROM files' + clause, params).fetchone()[0]
            page = min(max(0, page), max(0, (total - 1) // size))
            rows = db.execute('SELECT id,payload FROM files' + clause + ' ORDER BY job DESC,id LIMIT ? OFFSET ?',
                              (*params, size, size * page))
            return self.decode_files(rows), page, total

    def get(self, file_id):
        if not FILE_ID.fullmatch(file_id):
            return None
        with closing(self.connect()) as db:
            rows = db.execute('SELECT id,payload FROM files WHERE id=? AND id NOT IN (SELECT id FROM file_cleanup)',
                              (file_id,))
            return next(iter(self.decode_files(rows)), None)

    def open_media(self, item):
        # Refuse symlinks and nonregular files even if the mounted directory was edited on the host.
        fd = os.open(self.media_path(item), os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_BINARY', 0)
                     | getattr(os, 'O_NONBLOCK', 0))
        try:
            status = os.fstat(fd)
            if not matches_file(status, item):
                raise OSError('暂存文件已变化')
            return os.fdopen(fd, 'rb')
        except BaseException:
            os.close(fd)
            raise

    def media_path(self, item):
        file_id = item['id']
        if not FILE_ID.fullmatch(file_id):
            raise OSError('无效的暂存文件 ID')
        name = item.get('storage_name')
        if name is None:
            return self.root / f'relay-{file_id}'
        if not isinstance(name, str) or not name or filename_part(name) != name:
            raise OSError('无效的暂存文件名')
        directory = self.root / f'relay-job-{file_id.partition("-")[0]}'
        if directory.is_symlink():
            raise OSError('暂存目录不可用')
        return directory / name

    def cleanup_candidates(self, ids=None):
        with closing(self.connect()) as db:
            selected = ' AND id IN (SELECT value FROM json_each(?))' if ids is not None else ''
            params = (json.dumps(list(ids)),) if ids is not None else ()
            rows = db.execute('SELECT id,payload FROM files WHERE id NOT IN (SELECT id FROM file_cleanup)'
                              + selected + ' ORDER BY job DESC,id', params)
            return self.decode_files(rows)

    def clean(self, ids):
        ids = tuple(dict.fromkeys(ids))
        with closing(self.connect(timeout=0)) as db, db:
            db.executemany('INSERT OR IGNORE INTO file_cleanup SELECT id FROM files WHERE id=?',
                           [(file_id,) for file_id in ids])
        try:
            removed, failed = self._finish_cleanups(ids)
        except (OSError, sqlite3.Error):
            self._cleanup_pending = True
            self.wake.set()
            raise
        return removed, len(ids) - len(removed) - failed, failed

    def _finish_cleanups(self, ids=None):
        removed, failed = [], 0
        with closing(self.connect(timeout=0)) as db, db:
            query = 'SELECT files.id,files.payload FROM file_cleanup JOIN files USING(id)'
            if ids is not None:
                query += ' WHERE files.id IN (SELECT value FROM json_each(?))'
            params = (json.dumps(ids),) if ids is not None else ()
            for item in self.decode_files(db.execute(query, params)):
                file_id = item['id']
                try:
                    path = self.media_path(item)
                    try:
                        status = path.lstat()
                    except FileNotFoundError:
                        pass  # An earlier cleanup may have unlinked it before its database commit.
                    else:
                        if not matches_file(status, item):
                            raise OSError('暂存文件已变化')
                        path.unlink(missing_ok=True)
                except OSError as exc:
                    logger.warning('暂存文件 %s 未清理，请核对暂存区：%s', file_id, exc)
                    failed += 1
                    db.execute('DELETE FROM file_cleanup WHERE id=?', (file_id,))
                    continue
                db.execute('DELETE FROM files WHERE id=?', (file_id,))
                db.execute('DELETE FROM file_cleanup WHERE id=?', (file_id,))
                removed.append(item)
                if path.parent != self.root:
                    try:
                        path.parent.rmdir()
                    except OSError:
                        pass  # Other downloads from this job may still be present.
        return removed, failed

    async def source(self, link):
        source, mid = parse_link(link)
        client, peer, posts = await self._read_source(source, mid)
        return client, peer, posts

    async def _read_source(self, source, ids):
        clients = [self.bot.client]
        if self.bot.is_user_monitor_active():
            clients.append(self.bot.user_client)
        empty = None
        for client in clients:
            try:
                peer = (await self.bot.get_monitor_channel_peer(client, source) if isinstance(source, int)
                        else await client.get_input_entity(source))
                if not isinstance(peer, types.InputPeerChannel) or (
                        isinstance(source, int) and peer.channel_id != source):
                    continue
                posts = await client.get_messages(peer, ids=ids)
                if posts and (isinstance(ids, int) or any(posts)):
                    return client, peer, posts
                if not isinstance(ids, int):
                    empty = client, peer, []
            except (ValueError, errors.ChannelPrivate, errors.UsernameInvalid, errors.UsernameNotOccupied,
                    errors.PeerIdInvalid, errors.ChannelInvalid):
                continue
        if empty:
            return empty
        raise ValueError('无法读取源频道。请核对链接，并确认 Bot 或 Kurigram 用户会话有读取权限。')

    async def plan(self, *, link=None, source=None, first=None, last=None, single=False):
        anchor = None
        if link:
            client, peer, post = await self.source(link)
            first = last = anchor = post.id
            single = single or link.lower().endswith('?single')
            selected = [post]
            needs_group = bool(post.grouped_id and not single)
        else:
            if not 0 < first <= last < 2**31 or last - first >= MAX_DOWNLOAD_RANGE:
                raise ValueError(f'消息 ID 范围无效，每次最多 {MAX_DOWNLOAD_RANGE} 个 ID（含起止）。')
            needs_group = True

        expanded = set()
        incomplete = False
        if needs_group:
            low, high = max(1, first - ALBUM_WINDOW), min(2**31 - 1, last + ALBUM_WINDOW)
            ids = list(range(low, high + 1))
            if anchor is None:
                client, peer, posts = await self._read_source(source, ids)
            else:
                posts = await client.get_messages(peer, ids=ids)
            available = {item.id: item for item in posts if item and low <= item.id <= high}
            if anchor is not None:
                available[anchor] = post
            selected = [item for mid, item in sorted(available.items()) if first <= mid <= last]
            groups = {}
            for item in available.values():
                if item.grouped_id:
                    groups.setdefault(item.grouped_id, []).append(item.id)
            selected_ids = {item.id for item in selected}
            group_ids = {item.grouped_id for item in selected if item.grouped_id}
            for group in group_ids:
                members = sorted(groups[group])
                if (not 2 <= len(members) <= MAX_ALBUM or
                        members[0] == low < first or members[-1] == high > last):
                    if anchor is None:
                        raise ValueError('无法确认范围内的完整相册，请调整范围或稍后重试。')
                    incomplete = True
                    continue
                expanded.update(mid for mid in members if not first <= mid <= last)
                selected_ids.update(members)
            selected = [available[mid] for mid in sorted(selected_ids)]
        else:
            group_ids = set()

        channel = next((getattr(getattr(item, 'chat', None), 'title', None) for item in selected
                        if getattr(getattr(item, 'chat', None), 'title', None)), None)
        if not channel and selected:
            try:
                channel = getattr(await client.get_entity(peer), 'title', None)
            except (ValueError, errors.ChannelPrivate):
                pass
        channel = channel or self.bot.channel_names.get(peer.channel_id) or str(peer.channel_id)
        items = []
        for item in selected:
            try:
                info = media_info(item)
            except ValueError:
                if item.grouped_id or anchor is not None:
                    raise
                continue
            items.append(dict(info, mid=item.id, group=item.grouped_id, expected=expected_size(item)))
        if not items:
            raise ValueError('此范围内没有可下载的媒体，未创建任务。')
        return dict(link=link, channel=peer.channel_id, title=channel, anchor=anchor, items=items,
                    range=[first, last] if anchor is None else None, groups=len(group_ids),
                    expanded=sorted(expanded), incomplete=incomplete)

    async def plan_links(self, links):
        if not 1 <= len(links) <= MAX_DOWNLOAD_LINKS:
            raise ValueError(f'每次可提交 1–{MAX_DOWNLOAD_LINKS} 条原帖链接。')
        slots = asyncio.Semaphore(4)

        async def read(link):
            async with slots:
                try:
                    plan = await asyncio.wait_for(self.plan(link=link), timeout=8)
                except ValueError as exc:
                    return str(exc)
                except (errors.RPCError, TimeoutError, OSError):
                    return '暂时无法读取源帖，请核对权限或稍后重试。'
                if plan['incomplete']:
                    return '无法确认完整相册。可重试，或在链接末尾加 ?single 下载单项。'
                return plan

        unique_links = dict.fromkeys(links)
        plans = dict(zip(unique_links, await asyncio.gather(*(read(link) for link in unique_links))))
        errors_by_link = [(index, link, plans[link]) for index, link in enumerate(links, 1)
                          if isinstance(plans[link], str)]
        if errors_by_link:
            return None, errors_by_link

        items, albums, channels = {}, set(), set()
        for plan in plans.values():
            channel = plan['channel']
            channels.add(channel)
            for item in plan['items']:
                if plan['groups'] and item['group']:
                    albums.add((channel, item['group']))
                items.setdefault((channel, item['mid']), {**item, 'channel': channel, 'title': plan['title']})
        return dict(links=links, channels=len(channels), groups=len(albums),
                    items=list(items.values())), []

    @staticmethod
    def _checked_item(item, post, *, refresh=False):
        if post is None or post.grouped_id != item['group']:
            raise ValueError('原帖已不可用或相册归属已变化，请重新选择要下载的帖子。')
        current = dict(media_info(post), expected=expected_size(post))
        # Old plans lack the Telegram media key. Still check all recorded metadata.
        if not refresh and any(item[key] != value for key, value in current.items() if key in item):
            raise ValueError(f'原帖 #{item["mid"]} 的附件已变化，请核对原帖后选择「重新下载」。')
        return dict(item, **current)

    async def _refresh_download_items(self, payload, part_ids, finished):
        # Keep the confirmed selection, including the order of a multi-link download.
        ids_by_channel = {}
        for part_id, item in zip(part_ids, payload['items']):
            if part_id in finished:
                continue
            channel = item.get('channel', payload.get('channel'))
            ids_by_channel.setdefault(channel, []).append(item['mid'])

        posts_by_channel = {}
        for channel, ids in ids_by_channel.items():
            _, _, posts = await self._read_source(channel, ids)
            posts_by_channel[channel] = {post.id: post for post in posts if post}

        items = []
        for part_id, item in zip(part_ids, payload['items']):
            if part_id in finished:
                items.append(item)
                continue
            channel = item.get('channel', payload.get('channel'))
            post = posts_by_channel[channel].get(item['mid'])
            items.append(self._checked_item(item, post, refresh=payload.get('refresh_items')))
        return items

    def _work_directory(self, db, job):
        row = db.execute('SELECT work_token FROM jobs WHERE id=?', (job,)).fetchone()
        if row is None:
            raise ValueError('下载任务已不存在。')
        token, = row
        if token is None:
            # Existing jobs keep their original resume path after migration.
            return self.root / f'.relay-job-{job}.work'
        if not re.fullmatch(r'[a-f0-9]{32}', token):
            raise ValueError('下载工作目录标识无效。')
        return self.root / f'.relay-job-{job}-{token}.work'

    @staticmethod
    def _download_checkpoints(db, job):
        return {part: json.loads(record) for part, record in db.execute(
            'SELECT mid,payload FROM download_parts WHERE job=?', (job,)
        )}

    async def _save_download_part(self, job, part_id, record):
        await self._write_download(lambda db: db.execute(
            'INSERT OR REPLACE INTO download_parts VALUES(?,?,?)', (job, part_id, json.dumps(record))
        ))

    @staticmethod
    def _matches_checkpoints(directory, checkpoints):
        if any('pending' in item for item in checkpoints.values()):
            return False
        expected = {item['storage_name']: item for item in checkpoints.values()}
        if not expected or len(expected) != len(checkpoints) or directory.is_symlink() or not directory.is_dir():
            return False
        entries = {path.name: path for path in directory.iterdir()}
        return entries.keys() == expected.keys() and all(
            matches_file(path.lstat(), expected[name])
            for name, path in entries.items()
        )

    @staticmethod
    def _clear_work_directory(directory, checkpoints):
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError('下载目录不可用，请先核对暂存区。')
        expected = {}
        for part_id, checkpoint in checkpoints.items():
            name = checkpoint['storage_name']
            if 'pending' not in checkpoint and 'inode' in checkpoint and not (directory / name).exists():
                name = f'.{part_id}.part'  # Interrupted between the commit and rename.
            expected[name] = checkpoint
        files = list(directory.iterdir())
        for path in files:
            if path.name not in expected or not matches_file(path.lstat(), expected[path.name]):
                raise ValueError(f'下载文件「{directory.name}/{path.name}」未登记或已变化，已保留，请先移出工作目录再重试。')
        for path in files:
            path.unlink()
        directory.rmdir()

    @staticmethod
    def _finish_download_part(working, part_id, checkpoint):
        target = working / checkpoint['storage_name']
        if target.exists() or target.is_symlink():
            if not matches_file(target.lstat(), checkpoint):
                raise ValueError('已下载的文件已变化，请先核对暂存区。')
            return True
        temporary = working / f'.{part_id}.part'
        if 'inode' not in checkpoint or not (temporary.exists() or temporary.is_symlink()):
            return False
        if not matches_file(temporary.lstat(), checkpoint):
            raise ValueError('下载临时文件已变化，请先核对暂存区。')
        temporary.rename(target)
        return True

    async def download(self, job, payload):
        if 'items' not in payload:
            payload = await self.plan(link=payload['link'], single=not payload.get('album', True))
            if payload['incomplete']:
                raise ValueError('无法确认相册的全部文件。你可以重试，或只下载当前这一项。')
            await self._write_download(
                lambda db: db.execute('UPDATE jobs SET payload=? WHERE id=?', (json.dumps(payload), job))
            )

        destination = self.root / f'relay-job-{job}'
        working, checkpoints = await self._write_download(
            lambda db: (self._work_directory(db, job), self._download_checkpoints(db, job))
        )
        if working.is_symlink() or destination.is_symlink():
            raise OSError('下载目录不可用。')
        items = payload['items']
        # Older jobs use message IDs. Multi-link plans use a slot across channels.
        part_ids = list(range(1, len(items) + 1)) if payload.get('links') else [item['mid'] for item in items]
        if destination.exists():
            if working.exists():
                logger.warning('文件任务 %s 的下载目录冲突：%s 与 %s', job, working, destination)
                raise OSError('暂存目录与未完成任务目录冲突。')
            if checkpoints.keys() != set(part_ids) or not self._matches_checkpoints(destination, checkpoints):
                raise ValueError('暂存目录与任务记录不匹配，请先核对暂存区。')
            # The rename succeeded before the catalog transaction. Register the files in place.
            saved = [checkpoints[part_id] for part_id in part_ids]
        else:
            finished = {}
            for part_id, checkpoint in checkpoints.items():
                if 'pending' in checkpoint:
                    continue
                if self._finish_download_part(working, part_id, checkpoint):
                    finished[part_id] = checkpoint
                    continue
                await self._write_download(lambda db: db.execute(
                    'DELETE FROM download_parts WHERE job=? AND mid=?', (job, part_id)
                ))
            # Pin identities for legacy plans before TDL runs. Only an explicit restart
            # may accept replacements once a media key has been observed.
            legacy = any('media_key' not in item for item in items)
            if legacy or payload.get('refresh_items') or payload.get('verify_items') or working.exists():
                items = await self._refresh_download_items(payload, part_ids, finished)
                payload = dict(payload, items=items)
                payload.pop('verify_items', None)
                payload.pop('refresh_items', None)
                await self._write_download(
                    lambda db: db.execute('UPDATE jobs SET payload=? WHERE id=?', (json.dumps(payload), job))
                )
            working.mkdir(mode=0o700, exist_ok=True)
            for index, (part_id, item) in enumerate(zip(part_ids, items)):
                if part_id in finished:
                    continue
                checkpoint = checkpoints.get(part_id)
                record = await self._download_item(job, payload, item, working, index, part_id, checkpoint)
                # Persist the verified file identity before giving it its final name.
                await self._save_download_part(job, part_id, record)
                if not self._finish_download_part(working, part_id, record):
                    raise ValueError('下载临时文件已丢失，请核对暂存区后重试。')
                finished[part_id] = record
            if not self._matches_checkpoints(working, finished):
                raise ValueError('下载工作目录与任务记录不匹配，请先核对暂存区。')
            saved = [finished[part_id] for part_id in part_ids]
            working.rename(destination)

        result = f'下载完成，已暂存 {len(saved)} 项。'
        self.progress[job] = f'已完成 {len(saved)}/{len(items)} 项，正在整理暂存文件…'

        def save_catalog(db):
            db.executemany('INSERT INTO files(id,job,payload) VALUES(?,?,?)',
                           [(item['id'], job, json.dumps(item)) for item in saved])
            db.execute('DELETE FROM download_parts WHERE job=?', (job,))
            self.finish(db, job, 'done', result)

        await self._write_download(save_catalog)
        return result

    async def _download_item(self, job, payload, item, working, index, part_id, checkpoint=None):
        mid = item['mid']
        channel = item.get('channel', payload.get('channel'))
        name = download_name(payload, item)
        target = working / name
        if target.exists() or target.is_symlink():
            raise ValueError('下载工作目录中有未登记的同名文件，已保留，请先核对暂存区。')
        temporary = working / f'.{part_id}.part'
        source = f'https://t.me/c/{channel}/{mid}'
        total = item['expected']
        count = len(payload['items'])
        status = f'已完成 {index}/{count} 项 · 当前第 {index + 1} 项\n{name}'
        self.progress[job] = status + '\n正在等待 TDL 下载…'
        downloaded = 0

        def on_progress(record):
            nonlocal downloaded
            amount = tdl_transfer_bytes(record)
            if amount is None or amount <= downloaded:
                return
            downloaded = amount
            if total:
                shown = size_label(min(downloaded, total))
                self.progress[job] = f'{status}\n{shown} / {size_label(total)} · {min(100, downloaded * 100 // total)}%'
            else:
                self.progress[job] = f'{status}\n已下载 {size_label(downloaded)}'

        async def verify(expected):
            _, _, posts = await self._read_source(channel, [mid])
            post = next((post for post in posts if post and post.id == mid), None)
            return self._checked_item(expected, post)

        def owned_temporary():
            try:
                info = temporary.lstat()
            except FileNotFoundError:
                return False
            if (not checkpoint or 'pending' not in checkpoint or checkpoint['storage_name'] != temporary.name
                    or not matches_file(info, checkpoint)):
                raise ValueError(f'下载文件「{working.name}/{temporary.name}」未登记或已变化，已保留，请先移出工作目录再重试。')
            return True

        if owned_temporary() and checkpoint['pending'] == 'verify':
            # The batch refresh in download() has just checked this unfinished post.
            # Keep the bytes private until both the local and Telegram identities agree.
            if (checkpoint['media_key'] != item.get('media_key') or checkpoint['name'] != name
                    or checkpoint['mime'] != item['mime'] or (total and checkpoint['size'] != total)):
                raise ValueError(f'原帖 #{mid} 的附件已变化，请核对原帖后选择「重新下载」。')
            record = dict(checkpoint, storage_name=name)
            del record['pending']
            return record

        # TDL resolves a mutable message URL. Check after waiting for the shared slot
        # and again before committing the file, even for a fresh or recovered pending job.
        started = transferred = False
        record = None
        try:
            async with self.bot.tdl_queue.slot('文件下载', defer_on_limit=True):
                current = await verify(item)
                if self.bot.tdl_queue.blocked_until > time.time():
                    raise TDLAccountWait
                if owned_temporary():
                    temporary.unlink()
                self.progress[job] = status + '\n正在下载…'
                started = True
                try:
                    await self.bot.tdl.download_media(source, str(temporary), on_progress=on_progress)
                except ValueError:
                    raise ValueError('TDL 无法下载媒体。请核对 TDL 登录、源频道访问权限和暂存空间。') from None
                transferred = True
        finally:
            # A failed or cancelled command can leave a file of any size. Track its
            # actual identity independently of whether it is eligible for verification.
            if started and temporary.exists():
                info = temporary.lstat()
                if stat.S_ISREG(info.st_mode):
                    complete = transferred and info.st_size > 0 and (not total or info.st_size == total)
                    record = dict(id=f'{job}-{part_id}', name=name, storage_name=temporary.name, mime=item['mime'],
                                  size=info.st_size, inode=info.st_ino, mtime_ns=info.st_mtime_ns,
                                  media_key=current['media_key'], link=source + ('?single' if item['group'] else ''),
                                  pending='verify' if complete else 'partial')
                    await self._save_download_part(job, part_id, record)
        if not record or record['pending'] != 'verify':
            raise ValueError('下载文件不完整。')
        await verify(current)
        if not matches_file(temporary.lstat(), record):
            raise ValueError('下载临时文件已变化，请先核对暂存区。')
        record['storage_name'] = name
        del record['pending']
        return record

    @staticmethod
    def finish(db, job, state, result):
        finished_at = time.time() if state in ('done', 'failed') else None
        db.execute('UPDATE jobs SET state=?,result=?,finished_at=? WHERE id=?', (state, result, finished_at, job))

    async def report_progress(self, owner, job):
        last = None
        while True:
            await asyncio.sleep(PROGRESS_INTERVAL)
            text = self.progress.get(job)
            if not text or text == last:
                continue
            try:
                if await asyncio.wait_for(self.bot.admin_panel.file_download_progress(owner, job, text), 5):
                    last = text
            except FLOOD_WAIT as exc:
                await asyncio.sleep(exc.seconds)
            except Exception:
                logger.debug('文件任务 %s 的进度未能刷新', job, exc_info=True)

    async def _retry_storage(self, operation):
        delay = 0.25
        while True:
            try:
                result = operation()
            except sqlite3.Error as exc:
                # A cancelled transfer may still be recording its partial file in
                # finally. If storage is down, leave the file for review on restart
                # instead of making shutdown depend on the disk coming back.
                if asyncio.current_task().cancelling() and (not self.worker or self.worker.cancelling()):
                    raise asyncio.CancelledError from exc
                code = getattr(exc, 'sqlite_errorcode', 0) & 255
                if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_READONLY,
                                sqlite3.SQLITE_FULL, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CANTOPEN):
                    raise
                self.storage_warning = '下载队列正在等待数据盘恢复，恢复后会自动继续。'
                if delay == 0.25:
                    logger.warning('下载队列数据库暂时无法写入（%s），等待后重试',
                                   getattr(exc, 'sqlite_errorname', type(exc).__name__))
                await asyncio.sleep(delay)
                delay = min(delay * 2, 2)
            else:
                if delay != 0.25:
                    self.storage_warning = ''
                    logger.info('下载队列数据库已恢复')
                return result

    async def _write_download(self, operation):
        def transaction():
            with closing(self.connect(timeout=0)) as db, db:
                return operation(db)
        return await self._retry_storage(transaction)

    def _claim_download(self):
        with closing(self.connect(timeout=0)) as db, db:
            if self._queue_paused(db):
                return None, None
            if self.bot.tdl_queue.blocked_until > time.time():
                return None, self.bot.tdl_queue.blocked_until
            row = db.execute("SELECT id,owner,payload,attempts FROM jobs WHERE kind='download' AND state='pending' "
                             'AND ready<=? ORDER BY id LIMIT 1', (time.time(),)).fetchone()
            if row:
                self.finish(db, row[0], 'working', '')
                return row, None
            return None, db.execute(
                "SELECT min(ready) FROM jobs WHERE kind='download' AND state='pending'"
            ).fetchone()[0]

    async def run(self):
        await self._retry_storage(self._recover_jobs)
        while True:
            self.wake.clear()
            if self._cleanup_pending:
                self._cleanup_pending = False
                await self._retry_storage(self._finish_cleanups)
            row, next_ready = await self._retry_storage(self._claim_download)
            if row is None:
                if next_ready is None:
                    await self.wake.wait()
                else:
                    try:
                        await asyncio.wait_for(self.wake.wait(), max(0.01, next_ready - time.time()))
                    except TimeoutError:
                        pass
                continue
            job, owner, raw, attempts = row
            self.progress[job] = '正在读取频道和帖子…'
            reporter = asyncio.create_task(self.report_progress(owner, job))
            retrying = False
            paused = False
            try:
                if not self.bot.admin_panel.allowed(owner):
                    raise ValueError('任务发起人已失去管理员权限。')
                self.active = asyncio.create_task(self.download(job, json.loads(raw)))
                self.active_job = job
                result = await asyncio.shield(self.active)
                completed = True
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
                completed, paused = False, True
                await self._write_download(lambda db: db.execute(
                    "UPDATE jobs SET state=CASE WHEN state='pausing' THEN 'paused' ELSE 'pending' END, "
                    "result='' WHERE id=?", (job,)
                ))
            except TDLAccountWait:
                # The preceding TDL operation received a wait while we were in line.
                # Account waits have their own durable deadline and consume no job retries.
                await self._write_download(lambda db: db.execute(
                    "UPDATE jobs SET state=CASE WHEN state='pausing' THEN 'paused' ELSE 'pending' END WHERE id=?",
                    (job,)
                ))
                continue
            except FLOOD_WAIT as exc:
                completed = False
                result = f'Telegram 限流，要求等待 {exc.seconds} 秒。'
                deadline = time.time() + max(1, exc.seconds)
                retrying = attempts < 3

                def save_wait(db):
                    if retrying:
                        db.execute("UPDATE jobs SET state=CASE WHEN state='pausing' THEN 'paused' ELSE 'pending' END,"
                                   "ready=max(ready,?),attempts=attempts+1,result=? WHERE id=?",
                                   (deadline, result, job))
                    else:
                        self.finish(db, job, 'failed', result)
                        db.execute('UPDATE jobs SET ready=max(ready,?) WHERE id=?', (deadline, job))

                await self._write_download(save_wait)
            except Exception as exc:
                completed = False
                logger.warning('文件任务 %s 未完成（%s）', job, type(exc).__name__)
                result = str(exc)[:360] if isinstance(exc, ValueError) else '下载失败，请核对账号权限和暂存空间。'
                await self._write_download(lambda db: self.finish(db, job, 'failed', result))
            finally:
                if self.active and not self.active.done():
                    if not self.active.cancelling():
                        self.active.cancel()
                    await asyncio.gather(self.active, return_exceptions=True)
                self.active = self.active_job = None
                self.progress.pop(job, None)
                reporter.cancel()
                await asyncio.gather(reporter, return_exceptions=True)
            if self.bot.admin_panel.allowed(owner):
                try:
                    if paused:
                        record = self.job(owner, job)
                        total = len(record.plan.get('items', ()))
                        status = f'⏸ 下载任务 #{job} 已暂停。'
                        if total:
                            status += f'已完成 {record.completed}/{total} 项。'
                        if not await asyncio.wait_for(
                            self.bot.admin_panel.file_download_progress(owner, job, status), DOWNLOAD_PANEL_TIMEOUT
                        ):
                            await asyncio.wait_for(self.bot.client.send_message(owner, status, link_preview=False), 10)
                        continue
                    if not completed:
                        status = result + ' 将自动重试。' if retrying else '下载未完成。\n' + result
                        if await asyncio.wait_for(
                            self.bot.admin_panel.file_download_progress(owner, job, status), DOWNLOAD_PANEL_TIMEOUT
                        ):
                            continue
                        if retrying:
                            continue
                    if completed:
                        if await asyncio.wait_for(
                            self.bot.admin_panel.file_download_ready(owner, job, result), DOWNLOAD_PANEL_TIMEOUT
                        ):
                            continue
                        result += ' 打开「📥 下载暂存」查看文件。'
                    await asyncio.wait_for(self.bot.client.send_message(
                        owner, f'文件任务 #{job}\n{result}', parse_mode=None, link_preview=False), 10)
                except Exception:
                    logger.warning('文件任务 %s 的 Bot 通知未送达', job)
