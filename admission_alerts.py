"""Reconcile listener admission failures independently of the task queue."""
import asyncio
import json
import logging
import os
import re
import shutil
import sqlite3
import tempfile
import time
from asyncio import sleep
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyrogram import errors

import accounts
from telegram_client import AUTOMATIC_CURSOR

logger = logging.getLogger(__name__)
STORAGE_ERRORS = (sqlite3.Error, OSError)
CHINA = timezone(timedelta(hours=8))


def storage_error(exc, *, include_reason=True):
    code = getattr(exc, 'sqlite_errorname', None) or getattr(exc, 'errno', None)
    label = type(exc).__name__
    if code:
        label += f' ({code})'
    if not include_reason:
        return label
    reason = getattr(exc, 'strerror', None) or str(exc)
    reason = re.sub(r'https?://\S+|\b\d+:[\w-]{20,}|[\w-]{40,}', '[已隐藏]', reason)
    reason = re.sub(r'(?i)(token|password|secret|session|api_hash)\s*[:=]\s*\S+', '[已隐藏]', reason)
    return f'{label}：{" ".join(reason.split())[:140]}'


def timestamp(value):
    return datetime.fromtimestamp(value, CHINA).strftime('%Y-%m-%d %H:%M:%S')


def read_only(path):
    uri = path.resolve().as_uri() + '?mode=ro'
    return closing(sqlite3.connect(uri, uri=True, timeout=0.1))


def read_receipts(db, source, target, ids):
    return db.execute(
        'SELECT target_message_id, confirmed_at FROM monitor_messages '
        'WHERE source_chat_id=? AND target_chat_id=? AND target_message_id>0 '
        'AND source_message_id IN (SELECT value FROM json_each(?)) ORDER BY source_message_id',
        (source, target, json.dumps(ids))).fetchall()


def valid_row(row):
    if not isinstance(row, dict) or row.get('mode') not in (
            'monitor_copy', 'monitor_edit', 'listener_cursor', 'queue_start'):
        return False
    for field in ('at', 'confirmed', 'edit_at', 'merged_at'):
        if field == 'merged_at' and field not in row:
            continue
        value = row.get(field)
        if type(value) not in (int, float) or not 0 <= value < 10**11:
            return False
    if not all(isinstance(row.get(field), str) for field in ('error', 'status')):
        return False
    if row['mode'] == 'queue_start':
        return (row.get('source', 0) is None and row.get('target', 0) is None
                and row.get('ids') == [] and row.get('destinations') == [] and not row.get('cursor'))
    for field in ('source', 'target'):
        if type(row.get(field)) is not int or not 0 < row[field] < 2**63:
            return False
    cursor = row.get('cursor', 0)
    if type(cursor) is not int or not 0 <= cursor < 2**31:
        return False
    for field in ('ids', 'destinations'):
        ids = row.get(field)
        if not isinstance(ids, list) or any(type(mid) is not int or not 0 < mid < 2**31 for mid in ids):
            return False
    if row['mode'] == 'listener_cursor':
        return not row['ids'] and not row['destinations']
    if not row['ids'] or (row['mode'] == 'monitor_edit' and len(row['ids']) != 1):
        return False
    return len(row['destinations']) == (len(row['ids']) if row['confirmed'] else 0)


def valid_batch(batch):
    if not isinstance(batch, dict) or not isinstance(batch.get('rows'), list):
        return False
    if type(batch.get('sealed')) is not bool or type(batch.get('closed', False)) is not bool:
        return False
    messages = batch.get('messages')
    if not isinstance(batch.get('damage_checked', {}), dict):
        return False
    if not isinstance(messages, dict) or not isinstance(batch.get('delivered', []), list):
        return False
    if any(not admin.isdecimal() or type(mid) is not int or not 0 < mid < 2**31
           for admin, mid in messages.items()):
        return False
    return all(type(admin) is int and str(admin) in messages for admin in batch.get('delivered', []))


def alert_text(batch):
    rows = batch['rows']
    damage = batch.get('damage', {})
    pending = sum(not row['confirmed'] for row in rows)
    if damage:
        title = f'⚠️ 监听告警 · {sum(damage.values())} 项损坏，需人工核对'
        if pending:
            title += f'，另有 {pending} 项未恢复'
    elif pending:
        title = f'⚠️ 监听入队异常 · {pending} 项仍待核对'
    elif batch.get('damage_checked'):
        title = '监听告警 · 损坏记录已由管理员核对'
    else:
        title = '✅ 监听入队异常已恢复'
    lines = [title + '（北京时间）']
    for name, count in damage.items():
        lines.append(f'已隔离 {count} 项，请检查备份 {name}，再到工作台「监听与存储」确认。')
    for row in rows:
        source, target = row['source'], row['target']
        if row['mode'] == 'queue_start':
            lines.extend(['', '队列启动'])
        elif row['mode'] == 'listener_cursor':
            lines.extend(['', f'监听游标：{source} → {target}'])
        else:
            ids = ','.join(map(str, row['ids']))
            lines.extend(['', f"{row['mode']}：{source}/{ids} → {target}",
                          f"https://t.me/c/{source}/{row['ids'][0]}"])
        lines.extend([f"{timestamp(row['at'])} · {row['error']}", row['status']])
        if row['confirmed']:
            lines.append(f"确认时间 {timestamp(row['confirmed'])}")
            lines.extend(f'https://t.me/c/{target}/{mid}' for mid in row['destinations'])
        if row.get('cursor'):
            lines.append(f"核对时监听进度 #{row['cursor']}")
    if pending:
        lines.append('请检查存储及目标帖。监听进度和重新入队均不能证明已送达。')
    return '\n'.join(lines)


class AdmissionAlerts:
    def __init__(self, bot, map_file):
        self.bot = bot
        self.map_file = Path(map_file)
        self.path = Path(str(map_file) + '.alerts.json')
        self.batches = []
        self.dirty = False
        self.write_error = ''
        self.late_edits = {}
        self.late_cursors = {}
        self.late_merges = {}
        self.queue_ready_at = 0
        self.health = dict(status='等待检测')
        self.last_ok = None
        self.cached_diagnostic = None
        self.lock = asyncio.Lock()
        self.loaded = False
        self.load()

    def load(self):
        # Never replace a file we couldn't read, even if its directory is writable.
        try:
            original = self.path.read_text(encoding='utf-8')
            data = json.loads(original)
            if not isinstance(data, list):
                raise ValueError('告警文件格式异常')
            clean = []
            damaged = []
            for batch in data:
                if not isinstance(batch, dict) or not isinstance(batch.get('rows'), list):
                    replacement = dict(rows=[], sealed=True, messages={}, delivered=[])
                    damaged.append((replacement, 1))
                    clean.append(replacement)
                    continue
                rows = [row for row in batch['rows'] if valid_row(row)]
                lost = len(batch['rows']) - len(rows)
                damage = batch.get('damage', {})
                if not isinstance(damage, dict) or any(
                        not name.startswith(self.path.name + '.damaged-') or len(name) > 255
                        or type(count) is not int or not 0 < count < 2**31 for name, count in damage.items()):
                    damage = {}
                    lost += 1
                if not valid_batch(batch):
                    batch = dict(sealed=True, messages={})
                    lost = max(1, lost)
                if damage:
                    batch['damage'] = damage
                else:
                    batch.pop('damage', None)
                batch['rows'] = rows
                batch.setdefault('delivered', [])
                if lost:
                    damaged.append((batch, lost))
                if lost or damage or any(not row['confirmed'] for row in rows):
                    if batch.pop('closed', False):
                        self.dirty = True
                clean.append(batch)
            if damaged:
                # Keep the original intact until a private backup is flushed.
                with tempfile.NamedTemporaryFile(dir=self.path.parent, prefix=self.path.name + '.damaged-',
                                                 delete=False) as backup:
                    backup.write(original.encode('utf-8'))
                    backup.flush()
                    os.fsync(backup.fileno())
                name = Path(backup.name).name
                for batch, count in damaged:
                    batch.setdefault('damage', {})[name] = count
                    batch['sealed'] = True
                logger.error('已隔离损坏的告警记录，请核对备份 %s', name)
                self.dirty = True
        except FileNotFoundError:
            if self.path.exists():
                self.write_error = '告警备份失败，暂仅保存在内存中'
                return
            clean = []
        except (OSError, ValueError, RecursionError) as exc:
            if not self.write_error:
                logger.exception('告警文件读取失败，保留原文件')
            self.write_error = '无法读取旧告警，暂仅保存在内存中：' + storage_error(exc)
            return
        # Share each unresolved event across all its already-sent notifications.
        # If the second batch has never been sent, a duplicate needs no new message.
        pending = {}
        combined = []
        for batch in clean + self.batches:
            rows = []
            for row in batch['rows']:
                # A new failure after a completed catch-up is a separate event.
                # Apply the recovery before deduplicating by channel.
                if not row['confirmed'] and row['mode'] == 'listener_cursor':
                    recovered = self.late_cursors.get((row['source'], row['target']), 0)
                    if recovered and recovered >= row['at']:
                        row.update(confirmed=recovered, status='游标已恢复并完成补拉，投递结果单独核对')
                        self.dirty = True
                if not row['confirmed']:
                    key = (row['mode'], row['source'], row['target'], tuple(row['ids']), row['edit_at'])
                    if key in pending:
                        self.dirty = True
                        if not batch['messages']:
                            continue
                        row = pending[key]
                    else:
                        pending[key] = row
                rows.append(row)
            if rows or batch.get('damage') or batch.get('damage_checked'):
                batch['rows'] = rows
                combined.append(batch)
        self.batches = combined
        self.loaded = True
        self.write_error = ''
        # Only verified work observed during the read outage can update old records.
        for row in self.pending():
            source, target = row['source'], row['target']
            if row['mode'] == 'monitor_edit':
                key = source, row['ids'][0], target
                if self.late_merges.get(key, -1) >= row['edit_at']:
                    row['merged_at'] = row['edit_at']
                    self.dirty = True
                evidence = self.late_edits.get(key)
                if evidence and evidence[0] >= row['edit_at']:
                    row.update(confirmed=evidence[1], destinations=[evidence[2]], status='已确认编辑同步')
                    self.dirty = True
        self.late_cursors.clear()
        self.late_merges.clear()
        self.late_edits.clear()
        if self.queue_ready_at:
            self.queue_recovered(self.queue_ready_at)

    def save(self):
        if not self.dirty or not self.loaded:
            return
        try:
            accounts.private_write(self.path, self.batches)
        except (OSError, ValueError, TypeError, RecursionError) as exc:
            if not self.write_error:
                logger.exception('监听告警暂未写入磁盘')
            self.write_error = '告警仅保存在内存中：' + storage_error(exc)
        else:
            self.write_error = ''
            self.dirty = False

    def pending(self):
        seen = set()
        for batch in self.batches:
            for row in batch['rows']:
                if not row['confirmed'] and id(row) not in seen:
                    seen.add(id(row))
                    yield row

    def acknowledge_damage(self, backup, owner):
        if not self.loaded or self.lock.locked():
            raise ValueError('告警正在恢复或核对中，请稍后重试。')
        if not isinstance(backup, str) or not any(backup in batch.get('damage', {}) for batch in self.batches):
            raise ValueError('隔离记录已变化，请刷新后核对。')
        # Commit before changing the live view. A failed write must leave the
        # warning open. No backup file is changed by this operation.
        updated = []
        for batch in self.batches:
            if backup in batch.get('damage', {}):
                remaining = batch['damage'].copy()
                count = remaining.pop(backup)
                checked = dict(batch.get('damage_checked', {}))
                checked[backup] = dict(count=count, owner=owner, at=time.time())
                batch = dict(batch, damage=remaining, damage_checked=checked)
            updated.append(batch)
        accounts.private_write(self.path, updated)
        self.batches = updated
        self.dirty = False
        self.write_error = ''
        self.cached_diagnostic = self.snapshot()

    def record(self, mode, source, target, ids, error, edit_at=0):
        for row in self.pending():
            if (row['source'], row['target'], row['mode'], row['ids']) == (source, target, mode, ids):
                if row['error'] == error and row['edit_at'] >= edit_at:
                    return
                row['edit_at'] = max(row['edit_at'], edit_at)
                row['error'] = error
                break
        else:
            if not self.batches or self.batches[-1]['sealed'] or len(self.batches[-1]['rows']) >= 3:
                self.batches.append(dict(rows=[], sealed=False, messages={}))
            self.batches[-1]['rows'].append(dict(
                source=source, target=target, ids=list(ids), mode=mode, at=time.time(),
                error=error, edit_at=edit_at, status='入队失败，等待核对', confirmed=0, destinations=[]))
        self.dirty = True
        self.save()

    def confirm_edit(self, task, mapped):
        if not self.loaded:
            self.remember_edit(task.edit_key, task.last_edit_at, mapped)
        for row in self.pending():
            if (row['mode'] == 'monitor_edit' and row['edit_at'] <= task.last_edit_at
                    and task.edit_key == (row['source'], row['ids'][0], row['target'])):
                row.update(confirmed=time.time(), destinations=[mapped], status='已确认编辑同步')
                self.dirty = True
        self.save()

    def remember_edit(self, key, version, mapped):
        previous = self.late_edits.get(key)
        if not previous or previous[0] <= version:
            self.late_edits[key] = (version, time.time(), mapped)

    def merge_edit(self, key, edit_at):
        # A replay can be folded into an unsent copy. A pre-existing mapping alone
        # cannot prove the clone included this edit.
        if not self.loaded:
            self.late_merges[key] = max(edit_at, self.late_merges.get(key, 0))
        for row in self.pending():
            if (row['mode'] == 'monitor_edit' and row['edit_at'] <= edit_at
                    and key == (row['source'], row['ids'][0], row['target'])):
                row['merged_at'] = row['edit_at']
                self.dirty = True
        self.save()

    def bind_clone(self, task):
        merged = []
        for mid in task.message_ids:
            key = task.source_chat_id, mid, task.target_chat_id
            if key in self.late_merges:
                merged.append([mid, self.late_merges[key]])
        for row in self.pending():
            if (row['mode'] == 'monitor_edit' and row.get('merged_at') == row['edit_at']
                    and row['source'] == task.source_chat_id and row['target'] == task.target_chat_id
                    and row['ids'][0] in task.message_ids):
                merged.append([row['ids'][0], row['edit_at']])
        if merged:
            task.auto_tdl_attempt['merged_edits'] = merged

    def confirm_clone(self, task, pairs):
        # Only called with verified receipts for this exact persisted attempt.
        merged = task.auto_tdl_attempt.get('merged_edits')
        if not merged:
            return
        if not self.loaded:
            for mid, version in merged:
                if mid in pairs:
                    self.remember_edit((task.source_chat_id, mid, task.target_chat_id), version, pairs[mid])
        for row in self.pending():
            if row['mode'] != 'monitor_edit' or row['source'] != task.source_chat_id or row['target'] != task.target_chat_id:
                continue
            mid = row['ids'][0]
            if mid in pairs and any(src == mid and version >= row['edit_at'] for src, version in merged):
                row.update(confirmed=time.time(), destinations=[pairs[mid]], status='已确认包含编辑的转发回执')
                self.dirty = True
        self.save()

    def cursor_recovered(self, source, target):
        if not self.loaded:
            self.late_cursors[source, target] = time.time()
        for row in self.pending():
            if row['mode'] == 'listener_cursor' and row['source'] == source and row['target'] == target:
                row.update(confirmed=time.time(), status='游标已恢复并完成补拉，投递结果单独核对')
                self.dirty = True
        self.save()

    def queue_recovered(self, ready_at):
        self.queue_ready_at = ready_at
        for row in self.pending():
            if row['mode'] == 'queue_start' and row['at'] <= ready_at:
                row.update(confirmed=ready_at, status='持久化队列已启动，投递结果单独核对')
                self.dirty = True
        self.save()

    def check_mapping(self, db, row):
        source, target, ids = row['source'], row['target'], row['ids']
        if row['mode'] == 'monitor_copy':
            receipts = read_receipts(db, source, target, ids)
            if len(receipts) == len(ids):
                row.update(confirmed=max(date for _, date in receipts),
                           destinations=[mid for mid, _ in receipts], status='已确认转发映射')
                return True
            if receipts:
                row['status'] = f'仅确认 {len(receipts)}/{len(ids)} 项映射，需核对相册'
                return True
        elif db.execute('SELECT 1 FROM monitor_pruned_ids WHERE source_chat_id=? AND source_message_id=? '
                        'AND target_chat_id=?', (source, ids[0], target)).fetchone():
            if not read_receipts(db, source, target, ids):
                row['status'] = '目标帖映射已清理，请人工核对编辑'
                return True
        return False

    def check_queue(self, db, row):
        journal = self.bot.task_queue.journal
        states = journal.monitor_states(row['source'], row['target'], row['ids'], row['mode'], row['edit_at'],
                                        connection=db)
        if 'review' in states:
            row['status'] = '队列中有待人工核对的任务'
        elif states:
            row['status'] = '找到相关队列任务，尚未确认送达'
        elif row.get('merged_at') == row['edit_at']:
            row['status'] = '编辑已合并，尚未确认对应的转发回执'
        elif row['mode'] == 'monitor_edit':
            row['status'] = '未确认编辑同步，请核对目标内容'
        else:
            row['status'] = '未找到队列任务或完整映射，请核对是否漏转'

    def check_rows(self, previous):
        # Work only on copies. Limit lock waits to one per database per pass,
        # even if many alerts have changed for the same channel.
        rows = [row.copy() for row in previous]
        posts = []
        for row in rows:
            if row['mode'] == 'queue_start':
                row['status'] = '等待持久化队列启动'
            elif row['mode'] == 'listener_cursor':
                row['status'] = '等待监听游标恢复并完成补拉'
            else:
                posts.append(row)
        if not posts:
            return rows
        needs_queue = []
        mapped = 0
        try:
            if self.map_file.exists():
                with read_only(self.map_file) as db:
                    for row in posts:
                        if not self.check_mapping(db, row):
                            needs_queue.append(row)
                        mapped += 1
            else:
                needs_queue = posts
        except STORAGE_ERRORS as exc:
            for row in posts[mapped:]:
                row['status'] = '映射核对失败：' + storage_error(exc)

        journal = self.bot.task_queue.journal
        cursors = {}
        checked = 0
        try:
            with read_only(journal.path) as db:
                for row in needs_queue:
                    self.check_queue(db, row)
                    checked += 1
                for old, row in zip(previous, rows):
                    if old['status'] == row['status'] or not row['ids']:
                        continue
                    source = row['source']
                    if source not in cursors:
                        cursors[source] = journal.channel_post_id(AUTOMATIC_CURSOR, source, connection=db)
        except STORAGE_ERRORS as exc:
            for row in needs_queue[checked:]:
                row['status'] = '队列核对失败：' + storage_error(exc)
        for old, row in zip(previous, rows):
            if old['status'] != row['status']:
                row.pop('cursor', None)
                if row['ids'] and row['source'] in cursors:
                    row['cursor'] = cursors[row['source']]
        return rows

    async def refresh(self, admins, timeout):
        async with self.lock:
            if not self.loaded:
                self.load()
            pending = list(self.pending())
            if pending:
                previous = [row.copy() for row in pending]
                checked = await asyncio.to_thread(self.check_rows, previous)
                for row, old, result in zip(pending, previous, checked):
                    # A newer edit or a verified receipt may have arrived during I/O.
                    if row == old and result != old:
                        row.pop('cursor', None)
                        row.update(result)
                        self.dirty = True
            self.save()
            completed = []
            for batch in self.batches.copy():
                if batch.get('closed'):
                    completed.append(batch)
                    continue
                batch['sealed'] = True
                try:
                    text = alert_text(batch)
                    if batch.get('text') != text:
                        batch.update(text=text, delivered=[])
                        self.dirty = True
                    await self.update_admins(batch, admins, timeout)
                except Exception:
                    logger.exception('本批监听通知失败，保留重试并继续处理其他通知')
                    continue
                # An edit may finish while the Telegram request is in flight.
                # Delivery of the previous text must not close the new version.
                if (not batch.get('damage') and all(row['confirmed'] for row in batch['rows'])
                        and text == alert_text(batch)
                        and set(admins) <= set(batch['delivered'])):
                    batch['closed'] = True
                    self.dirty = True
                    completed.append(batch)
                self.save()
            for batch in completed[:-20]:
                self.batches.remove(batch)
                self.dirty = True
            self.save()

    async def update_admins(self, batch, admins, timeout):
        text = batch['text']
        missing = []
        for admin in admins:
            if admin in batch['delivered']:
                continue
            mid = batch['messages'].get(str(admin))
            if not mid:
                missing.append(admin)
                continue
            try:
                await asyncio.wait_for(self.bot.client.edit_message(admin, mid, text, link_preview=False), timeout)
            except errors.MessageNotModified:
                pass
            except (errors.MessageIdInvalid, errors.MessageEditTimeExpired):
                missing.append(admin)
                continue
            except Exception:
                logger.exception('更新监听告警失败，将重试')
                continue
            batch['delivered'].append(admin)
            self.dirty = True
        if missing:
            sent = await self.bot.notify_admins(text, recipients=missing)
            for admin, mid in sent.items():
                batch['messages'][str(admin)] = mid
                batch['delivered'].append(admin)
                self.dirty = True

    def probe_storage(self):
        health = {}
        folder = self.map_file.parent
        try:
            health['free'] = shutil.disk_usage(folder).free
            with tempfile.TemporaryFile(dir=folder) as probe:
                probe.write(b'1')
                probe.flush()
            health['status'] = '目录可写'
        except OSError as exc:
            health.update(status=storage_error(exc), failed=True)

        # Separate read-only connections cannot create missing databases or wait
        # on the listener's connection. The mapping database is initialized lazily.
        databases = [('queue', self.bot.task_queue.journal.path, 'SELECT id FROM jobs LIMIT 1'),
                     ('mapping', self.map_file, 'SELECT source_message_id FROM monitor_messages LIMIT 1')]
        for name, path, query in databases:
            try:
                if not path.exists():
                    health[name] = '文件不存在或尚未初始化'
                    if name == 'queue':
                        health['failed'] = True
                    continue
                with read_only(path) as db:
                    db.execute(query).fetchone()
                health[name] = '可读取'
            except STORAGE_ERRORS as exc:
                health[name] = storage_error(exc)
                health['failed'] = True
        health['at'] = time.time()
        return health

    async def check_storage(self):
        health = await asyncio.to_thread(self.probe_storage)
        if not self.health.get('at') or health['at'] >= self.health['at']:
            self.health = health
            if not health.get('failed'):
                self.last_ok = health
            # Publish a complete snapshot for the HTTP thread. Never iterate
            # over live batches there if the event loop cannot respond.
            self.cached_diagnostic = self.snapshot()

    async def watch(self, admins, timeout):
        while True:
            try:
                await self.check_storage()
                await self.refresh(admins, timeout)
            except Exception:
                logger.exception('监听异常核对失败，将重试')
            await sleep(30)

    def snapshot(self):
        rows = [row for batch in reversed(self.batches) for row in reversed(batch['rows'])]
        pending = list(reversed(list(self.pending())))
        resolved = [row for row in rows if row['confirmed']]
        persistence = '已保存' if self.batches else '暂无记录'
        if self.dirty:
            persistence = '等待写入'
        damage = {}
        for batch in self.batches:
            for name, count in batch.get('damage', {}).items():
                damage[name] = damage.get(name, 0) + count
        warning = self.write_error
        if damage:
            warning = f'{warning} 已隔离 {sum(damage.values())} 项损坏记录，需人工核对。'.strip()
        visible = pending[:20] + resolved[:max(0, 20 - len(pending))]
        return dict(health=self.health, last_ok=self.last_ok, warning=warning, persistence=persistence,
                    damage=damage, pending=len(pending), rows=[row.copy() for row in visible])
