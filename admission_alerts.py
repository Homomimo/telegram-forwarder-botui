"""Reconcile listener admission failures independently of the task queue."""
import asyncio
import json
import logging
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


def storage_error(exc):
    reason = getattr(exc, 'strerror', None) or str(exc)
    reason = re.sub(r'https?://\S+|\b\d+:[\w-]{20,}|[\w-]{40,}', '[已隐藏]', reason)
    reason = re.sub(r'(?i)(token|password|secret|session|api_hash)\s*[:=]\s*\S+', '[已隐藏]', reason)
    code = getattr(exc, 'sqlite_errorname', None) or getattr(exc, 'errno', None)
    label = type(exc).__name__
    if code:
        label += f' ({code})'
    return f'{label}：{" ".join(reason.split())[:140]}'


def timestamp(value):
    return datetime.fromtimestamp(value, CHINA).strftime('%Y-%m-%d %H:%M:%S')


def alert_text(rows):
    pending = sum(not row['confirmed'] for row in rows)
    title = f'⚠️ 监听入队异常 · {pending} 项仍待核对' if pending else '✅ 监听入队异常已恢复'
    lines = [title + '（北京时间）']
    for row in rows:
        source, target = row['source'], row['target']
        if row['mode'] == 'listener_cursor':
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
        self.health = dict(status='等待检测')
        self.lock = asyncio.Lock()
        self.loaded = False
        self.load()

    def load(self):
        # Never replace a file we couldn't read, even if its directory is writable.
        try:
            data = json.loads(self.path.read_text(encoding='utf-8'))
            if not isinstance(data, list):
                raise ValueError('告警文件格式异常')
            required = {'source', 'target', 'mode', 'confirmed', 'error', 'at', 'status', 'edit_at', 'destinations'}
            for batch in data:
                if not isinstance(batch, dict) or not isinstance(batch.get('messages'), dict):
                    raise ValueError('告警消息记录异常')
                if not isinstance(batch.get('rows'), list) or 'sealed' not in batch:
                    raise ValueError('告警批次异常')
                for row in batch['rows']:
                    if not isinstance(row, dict) or not required <= row.keys():
                        raise ValueError('告警明细异常')
                    if not isinstance(row.get('ids'), list) or (not row['ids'] and row['mode'] != 'listener_cursor'):
                        raise ValueError('告警源帖异常')
        except FileNotFoundError:
            data = []
        except (OSError, ValueError) as exc:
            if not self.write_error:
                logger.exception('告警文件读取失败，保留原文件')
            self.write_error = '无法读取旧告警，暂仅保存在内存中：' + storage_error(exc)
            return
        # Keep both notification histories so every already-sent message can be updated.
        self.batches[:0] = data
        self.loaded = True
        self.write_error = ''

    def save(self):
        if not self.dirty or not self.loaded:
            return
        try:
            accounts.private_write(self.path, self.batches)
        except OSError as exc:
            if not self.write_error:
                logger.exception('监听告警暂未写入磁盘')
            self.write_error = '告警仅保存在内存中：' + storage_error(exc)
        else:
            self.write_error = ''
            self.dirty = False

    def pending(self):
        for batch in self.batches:
            for row in batch['rows']:
                if not row['confirmed']:
                    yield row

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
        for row in self.pending():
            if (row['mode'] == 'monitor_edit' and row['edit_at'] <= task.last_edit_at
                    and task.edit_key == (row['source'], row['ids'][0], row['target'])):
                row.update(confirmed=time.time(), destinations=[mapped], status='已确认编辑同步')
                self.dirty = True
        self.save()

    def merge_edit(self, key, edit_at):
        # A replay can be folded into an unsent copy. A pre-existing mapping alone
        # cannot prove the clone included this edit.
        for row in self.pending():
            if (row['mode'] == 'monitor_edit' and row['edit_at'] <= edit_at
                    and key == (row['source'], row['ids'][0], row['target'])):
                row['merged_at'] = row['edit_at']
                self.dirty = True
        self.save()

    def bind_clone(self, task):
        merged = []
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
        for row in self.pending():
            if row['mode'] != 'monitor_edit' or row['source'] != task.source_chat_id or row['target'] != task.target_chat_id:
                continue
            mid = row['ids'][0]
            if mid in pairs and [mid, row['edit_at']] in merged:
                row.update(confirmed=time.time(), destinations=[pairs[mid]], status='已确认包含编辑的转发回执')
                self.dirty = True
        self.save()

    def cursor_recovered(self, source, target):
        for row in self.pending():
            if row['mode'] == 'listener_cursor' and row['source'] == source and row['target'] == target:
                row.update(confirmed=time.time(), status='游标已恢复并完成补拉，投递结果单独核对')
                self.dirty = True
        self.save()

    def check(self, row):
        source, target, ids = row['source'], row['target'], row['ids']
        if row['mode'] == 'listener_cursor':
            row['status'] = '等待监听游标恢复并完成补拉'
            return
        journal = self.bot.task_queue.journal
        if row['mode'] == 'monitor_copy':
            receipts = self.bot.monitor_message_map().receipts(source, target, ids)
            if len(receipts) == len(ids):
                row.update(confirmed=max(date for _, date in receipts),
                           destinations=[mid for mid, _ in receipts], status='已确认转发映射')
                return
            if receipts:
                row['status'] = f'仅确认 {len(receipts)}/{len(ids)} 项映射，需核对相册'
                return
        states = journal.monitor_states(source, target, ids, row['mode'], row['edit_at'])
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

    async def refresh(self, admins, timeout):
        async with self.lock:
            if not self.loaded:
                self.load()
            unavailable = None
            for row in self.pending():
                previous = row.copy()
                if not unavailable:
                    try:
                        self.check(row)
                    except STORAGE_ERRORS as exc:
                        # Avoid paying SQLite's lock timeout for every affected post.
                        unavailable = '核对失败：' + storage_error(exc)
                if unavailable:
                    row['status'] = unavailable
                elif row['status'] != previous['status']:
                    try:
                        row['cursor'] = self.bot.task_queue.journal.channel_post_id(AUTOMATIC_CURSOR, row['source'])
                    except STORAGE_ERRORS:
                        row.pop('cursor', None)
                if previous != row:
                    self.dirty = True
            self.save()
            completed = []
            for batch in self.batches.copy():
                if batch.get('closed'):
                    completed.append(batch)
                    continue
                batch['sealed'] = True
                text = alert_text(batch['rows'])
                if batch.get('text') != text:
                    batch.update(text=text, delivered=[])
                    self.dirty = True
                await self.update_admins(batch, admins, timeout)
                # An edit may finish while the Telegram request is in flight.
                # Delivery of the previous text must not close the new version.
                if (all(row['confirmed'] for row in batch['rows']) and text == alert_text(batch['rows'])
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
                uri = path.resolve().as_uri() + '?mode=ro'
                with closing(sqlite3.connect(uri, uri=True, timeout=0.1)) as db:
                    db.execute(query).fetchone()
                health[name] = '可读取'
            except STORAGE_ERRORS as exc:
                health[name] = storage_error(exc)
                health['failed'] = True
        health['at'] = time.time()
        return health

    async def watch(self, admins, timeout):
        while True:
            try:
                self.health = await asyncio.to_thread(self.probe_storage)
                await self.refresh(admins, timeout)
            except Exception:
                logger.exception('监听异常核对失败，将重试')
            await sleep(30)

    def snapshot(self):
        rows = [row for batch in reversed(self.batches) for row in reversed(batch['rows'])]
        pending = [row for row in rows if not row['confirmed']]
        resolved = [row for row in rows if row['confirmed']]
        persistence = '已保存' if rows else '暂无记录'
        if self.dirty:
            persistence = '等待写入'
        return dict(health=self.health, warning=self.write_error, persistence=persistence, pending=len(pending),
                    rows=pending[:20] + resolved[:max(0, 20 - len(pending))])
