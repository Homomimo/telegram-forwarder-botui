"""Durable target-channel markers for confirmed missing automatic copies."""

import asyncio
import hashlib
import json
import logging
import secrets
import sqlite3
import tempfile
import time
from contextlib import nullcontext
from dataclasses import replace

from pyrogram import errors
from pyrogram.raw import functions, types

import accounts
import relay_delivery
from clone_receipts import Uncertain
from forward_records import post_url
from monitor_clone import AlbumNotReady, media_key, receipt_pairs, source_posts, upload_batch, uploaded_media_key
from task_journal import SyncWriteDeferred
from telegram_client import FLOOD_WAIT, input_media

logger = logging.getLogger(__name__)
COPY_WAIT = (*FLOOD_WAIT, errors.SlowmodeWait)
REJECTED = (*COPY_WAIT, errors.ChatWriteForbidden, errors.ChatAdminRequired, errors.ChannelPrivate,
            errors.ChatForwardsRestricted, errors.MessageIdInvalid, errors.MessageAuthorRequired,
            errors.FileReferenceExpired, errors.FileReferenceInvalid, errors.MediaNewInvalid,
            errors.MediaPrevInvalid, errors.MessageEditTimeExpired, errors.MediaInvalid)


def init_db(db):
    db.execute('CREATE TABLE IF NOT EXISTS review_marker_targets(target INTEGER PRIMARY KEY)')
    db.execute('CREATE TABLE IF NOT EXISTS review_markers('
               'job INTEGER PRIMARY KEY, source INTEGER NOT NULL, target INTEGER NOT NULL, '
               'mid INTEGER, phase TEXT NOT NULL, payload TEXT NOT NULL, UNIQUE(target,mid))')
    db.execute('CREATE INDEX IF NOT EXISTS review_markers_channels ON review_markers(source,target)')
    db.execute("CREATE INDEX IF NOT EXISTS review_markers_dismissed ON review_markers(source,target) "
               "WHERE phase='dismissed'")


def marker_text(job):
    return f'⏳ 待核对转发任务 #{job}\n内容待补齐。'


def fingerprint(post, key):
    entities = [entity.write().hex() for entity in post.entities or ()]
    return hashlib.sha256(json.dumps([post.raw_text or '', entities, key]).encode()).hexdigest()


def unpack(row):
    if row:
        job, source, target, mid, phase, payload = row
        return dict(json.loads(payload), job=job, source=source, target=target, mid=mid, phase=phase)


class ReviewPlaceholders:
    def __init__(self, bot, *, tdl_fallback):
        self.bot = bot
        self.tdl_fallback = tdl_fallback
        self.target_locks = {}

    def target_lock(self, task):
        return self.target_locks.setdefault(task.target_chat_id, asyncio.Lock())

    @property
    def db(self):
        return self.bot.monitor_message_map().db

    @property
    def journal(self):
        return self.bot.task_queue.journal

    def enabled(self, target):
        return self.db.execute('SELECT 1 FROM review_marker_targets WHERE target=?', (target,)).fetchone() is not None

    def set_enabled(self, target, enabled):
        with self.db as db:
            if enabled:
                db.execute('INSERT OR IGNORE INTO review_marker_targets VALUES(?)', (target,))
            else:
                db.execute('DELETE FROM review_marker_targets WHERE target=?', (target,))

    def get(self, job):
        return unpack(self.db.execute('SELECT * FROM review_markers WHERE job=?', (job,)).fetchone())

    def find(self, source, message, target):
        return unpack(self.db.execute(
            "SELECT * FROM review_markers WHERE source=? AND target=? AND phase NOT IN ('done','dismissed') "
            "AND EXISTS (SELECT 1 FROM json_each(payload,'$.members') WHERE value=?) ORDER BY job LIMIT 1",
            (source, target, message),
        ).fetchone())

    def change(self, record, phase, *, mid=None, **updates):
        payload = {key: value for key, value in record.items()
                   if key not in ('job', 'source', 'target', 'mid', 'phase')}
        with self.db as db:
            changed = db.execute('UPDATE review_markers SET mid=?,phase=?,payload=? WHERE job=? AND phase=?',
                                 (record['mid'] if mid is None else mid, phase, json.dumps({**payload, **updates}),
                                  record['job'], record['phase'])).rowcount
            if changed != 1:
                raise ValueError('占位任务状态已改变，请刷新后重试。')
        return self.get(record['job'])

    def reject_write(self, record, phase, error):
        # Commit the new wait together with the phase before the worker schedules it.
        retry_at = time.time() + max(1, error.seconds) if isinstance(error, COPY_WAIT) else 0
        self.change(record, phase, retry_at=max(record.get('retry_at', 0), retry_at))

    def sync_write(self, task, *, forwarding=False):
        if task is not None and task.flood_marker in ('scheduled', 'automatic'):
            return self.bot.task_queue.sync_write(task, forwarding=forwarding)
        return nullcontext()

    @staticmethod
    def members(task):
        return sorted(set(task.album_event_ids or task.message_ids or ()) | dict(task.copy_receipts or ()).keys())

    def can_create(self, task, *, manual=False, rejected=None):
        maps = self.bot.monitor_message_map()
        members = self.members(task)
        states = {maps.copy_state(task.source_chat_id, mid, task.target_chat_id).value for mid in members}
        if not states or 'completed' in states:
            return False
        if not manual and states != {'pending'}:
            if not rejected or set(members) != rejected.keys() or not maps.owns_rejected_copy(
                    task.source_chat_id, task.target_chat_id, rejected):
                return False
        if task.copy_receipts or (manual and self.confirmed_members(task)):
            return False
        return not any(self.find(task.source_chat_id, mid, task.target_chat_id) for mid in self.members(task))

    def confirmed_members(self, task):
        maps = self.bot.monitor_message_map()
        mapped = {mid: dest for mid in self.members(task)
                  if (dest := maps.get(task.source_chat_id, mid, task.target_chat_id)) is not None}
        return dict(task.copy_receipts or ()) | mapped

    def require_idle(self, task):
        if self.bot.task_queue.active_copy(task):
            raise ValueError('该源帖仍有投递操作在执行，请等回执后再核对。')

    async def dismiss_review(self, task):
        lock = self.target_lock(task)
        if lock.locked():
            raise ValueError('该目标频道正在处理占位任务，请稍后再试。')
        async with lock:
            if self.bot._stopping:
                raise ValueError('Bot 正在停止，请稍后重试。')
            self.require_idle(task)
            record = self.get(task.job_id)
            if (not record or task.boundary_review or not self.journal.review(task.job_id)
                    or not self.journal.review_held(task.job_id)):
                raise ValueError('该占位任务已离开待核对队列，请刷新。')
            if record['phase'] not in ('done', 'dismissed'):
                # Persist the decision before removing the queue entry, so restart cannot retry publication.
                self.change(record, 'dismissed', grouped_id=task.grouped_id)
            self.journal.finish_held_review(task.job_id)

    def claim(self, task, phase='new', *, state='review'):
        self.journal.hold_review(task, state=state)
        task.delivery_recorded = True
        payload = dict(members=self.members(task), album=task.grouped_id is not None,
                       nonce=secrets.randbits(63) or 1)
        with self.db as db:
            db.execute('INSERT INTO review_markers VALUES(?,?,?,NULL,?,?)',
                       (task.job_id, task.source_chat_id, task.target_chat_id, phase, json.dumps(payload)))
        return self.get(task.job_id)

    async def try_flood_marker(self, task, deadline, client, target, rejected):
        if not self.enabled(task.target_chat_id) or not self.can_create(task, rejected=rejected):
            return None, 0
        if task.grouped_id is not None and len(task.album_event_ids or ()) < 2:
            return None, 0
        task.flood_marker = 'scheduled'
        fixed = task.retry_ready_at if task.retry_ready_at is not None else task.ready_at
        if deadline >= fixed:
            task.retry_reason = 'Telegram 限流，等待补齐占位帖'
        task.retry_ready_at = max(fixed, deadline)
        task.ready_at = max(task.ready_at, deadline)
        try:
            record = self.claim(task, state='wait_marker')
        except (sqlite3.Error, OSError):
            if self.get(task.job_id) is not None:
                raise
            self.journal.release_review_hold(task.job_id)
            task.flood_marker = 'skipped'
            task.delivery_recorded = False
            logger.warning('占位记录未能写入，将按原计划重试转发：任务=%s', task.job_id)
            return None, 0
        try:
            if client is None:
                client = self.bot.client
                if task.observer != 'bot' and self.bot.is_user_monitor_active():
                    client = self.bot.user_client
            if target is None:
                target = await self.bot.get_monitor_channel_peer(client, task.target_chat_id)
            return await self.send_marker(task, record, publisher=(client, target)), 0
        except Exception as exc:
            record = self.get(task.job_id)
            if record['phase'] != 'new':
                logger.warning('限流占位帖 #%s 回执待核对：%s', task.job_id, type(exc).__name__)
                return record, 0
            # The request was either never started or explicitly rejected.
            # Keep the original copy reservation and resume its usual retry.
            with self.db as db:
                db.execute("DELETE FROM review_markers WHERE job=? AND phase='new'", (task.job_id,))
            self.journal.release_review_hold(task.job_id)
            task.flood_marker = 'skipped'
            task.delivery_recorded = False
            delay = max(1, exc.seconds) if isinstance(exc, COPY_WAIT) else 0
            logger.info('限流占位帖 #%s 未发送，恢复原转发重试：%s', task.job_id, type(exc).__name__)
            return None, delay

    async def automatic(self, task):
        record = self.get(task.job_id)
        if record is None:
            if not self.enabled(task.target_chat_id) or not self.can_create(task):
                return None
            task.flood_marker = 'automatic'
            # A new marker has no in-flight request and may be resumed after a restart.
            record = self.claim(task, state='wait_marker')
        elif (record['phase'] != 'new' or not self.enabled(task.target_chat_id)
              or self.bot.automatic_target(task.source_chat_id) != task.target_chat_id
              or self.confirmed_members(task)):
            self.journal.save(task, 'review')
            return record
        try:
            record = await self.send_marker(task, record)
        except SyncWriteDeferred as exc:
            task.status = type(task.status).PENDING
            self.bot.task_queue.defer_until(task, forwarding=exc.forwarding)
            return self.get(task.job_id)
        except COPY_WAIT as exc:
            if task.retries < 2:
                task.status = type(task.status).PENDING
                task.retries += 1
                self.bot.task_queue.defer_until(task, time.time() + max(1, exc.seconds), forwarding=False,
                                                reason='创建占位帖时遇到 Telegram 限流')
                return self.get(task.job_id)
            logger.warning('自动占位帖 #%s 仍受 Telegram 限流，转待核对', task.job_id)
        except Exception:
            logger.warning('未能确认转发占位帖 #%s', task.job_id, exc_info=True)
        self.journal.save(task, 'review')
        return self.get(task.job_id)

    async def confirm_missing(self, task):
        async with self.target_lock(task):
            self.require_idle(task)
            if not self.enabled(task.target_chat_id):
                raise ValueError('该目标频道未启用占位功能。')
            record = self.get(task.job_id)
            if record is None:
                if not self.can_create(task, manual=True):
                    raise ValueError('已有确认送达的成员或关联占位帖。请核对或绑定已有目标帖。')
                record = self.claim(task)
            if record['phase'] != 'new':
                raise ValueError('已有占位记录。请返回详情查看或绑定已发送的占位帖。')
            if self.confirmed_members(task) or any(
                self.bot.monitor_message_map().copy_state(record['source'], mid, record['target']).value == 'completed'
                for mid in record['members']
            ):
                raise ValueError('已有确认送达的成员。请核对并绑定已有目标帖。')
            return await self.send_marker(task, record)

    async def actor(self, client):
        actor = (await client.get_me()).id
        if type(actor) is not int or actor <= 0:
            raise ValueError('无法确认目标帖发布账号。')
        return actor

    async def send_marker(self, task, record, *, publisher=None):
        if publisher is not None:
            client, target = publisher
        else:
            try:
                client, _, target = await self.bot.monitor_route(task)
            except (ValueError, errors.ChannelPrivate):
                client = self.bot.client
                target = await self.bot.get_monitor_channel_peer(client, record['target'])
        actor = await self.actor(client)
        role = 'bot' if client is self.bot.client else 'user'
        request = functions.messages.SendMessage(peer=target, message=marker_text(record['job']),
                                                 random_id=record['nonce'], silent=True, no_webpage=True)
        try:
            with self.sync_write(task):
                record = self.change(record, 'creating', actor=actor, role=role)
                result = await asyncio.wait_for(client(request), 12)
        except REJECTED as exc:
            self.change(record, 'new')
            if publisher is not None or (task.flood_marker == 'automatic' and isinstance(exc, COPY_WAIT)):
                raise
            raise ValueError('Telegram 拒绝发送占位帖，请检查目标频道权限或稍后重试。') from None
        mid = receipt_pairs(result, {record['job']: record['nonce']}).get(record['job'])
        if mid is None:
            raise ValueError('占位帖发送结果待核对。请在目标频道查找并绑定已有占位帖。')
        return self.change(record, 'ready', mid=mid)

    async def original_publisher(self, record):
        client = self.bot.client
        if record.get('role') == 'user':
            if not self.bot.is_user_monitor_active():
                raise ValueError('占位帖由 Kurigram 用户账号发布，请先连接原账号。')
            client = self.bot.user_client
        if await self.actor(client) != record.get('actor'):
            raise ValueError('占位帖发布账号已改变，请恢复原账号。')
        target = await self.bot.get_monitor_channel_peer(client, record['target'])
        return client, target

    async def source(self, task, client, record):
        peer = await self.bot.get_monitor_channel_peer(client, task.source_chat_id)
        posts = await source_posts(client, peer, record['members'], task.grouped_id)
        if [post.id for post in posts] != record['members']:
            raise ValueError('源相册成员已变化，请重新核对任务。')
        return peer, posts

    async def finish(self, task, record, pairs, role, *, source_keys=None, target_keys=None):
        maps = self.bot.monitor_message_map()
        if len(set(pairs.values())) != len(pairs):
            raise ValueError('多个源消息对应同一目标帖，未建立映射。')
        pending = {}
        for source_mid, target_mid in pairs.items():
            other = maps.db.execute(
                'SELECT 1 FROM monitor_messages WHERE target_chat_id=? AND target_message_id=? '
                'AND (source_chat_id!=? OR source_message_id!=?) '
                'UNION ALL SELECT 1 FROM monitor_pruned_targets WHERE target_chat_id=? AND target_message_id=?',
                (record['target'], target_mid, record['source'], source_mid, record['target'], target_mid),
            ).fetchone()
            if other:
                raise ValueError('目标帖已绑定其他源消息或已随旧映射归档。请核对目标帖链接。')
            actual = maps.get(record['source'], source_mid, record['target'])
            if actual is None:
                if maps.copy_state(record['source'], source_mid, record['target']).value == 'completed':
                    raise ValueError('部分记录已归档，不能覆盖已有投递证据。')
                pending[source_mid] = target_mid
            elif actual != target_mid:
                raise ValueError('目标帖与已有映射不一致，未覆盖原映射。')
        phase = 'link_pending' if record['mid'] and (record['album'] or record['mid'] not in pairs.values()) else 'done'
        maps.remember(record['source'], record['target'], pending, role, source_keys, target_keys,
                      album_member=record['album'], repair=(record['job'], record['phase'], phase, pairs))
        await self.bot.task_queue.reconcile_early_edits(task, pairs)
        if phase == 'done':
            self.journal.finish_held_review(record['job'])
        return self.get(record['job'])

    async def update_marker_link(self, record, task=None):
        client, peer = await self.original_publisher(record)
        target = await client.get_messages(peer, ids=record['mid'])
        url = post_url(record['target'], next(iter(record['pairs'].values())))
        text = f'✅ 转发任务 #{record["job"]} 已补齐\n查看目标帖：{url}'
        if not target or target.raw_text not in (marker_text(record['job']), text):
            raise ValueError('正式映射已保存，但占位帖已变化或不可读，暂无法写回链接。')
        if target.raw_text != text:
            try:
                with self.sync_write(task):
                    await client.edit_message(peer, record['mid'], text, parse_mode=None, link_preview=False)
            except errors.MessageNotModified:
                pass
            except COPY_WAIT as exc:
                self.reject_write(record, 'link_pending', exc)
                raise
        self.change(record, 'done')
        self.journal.finish_held_review(record['job'])
        return url

    async def repair(self, task):
        lock = self.target_lock(task)
        if task.flood_marker == 'scheduled' and lock.locked():
            # A repair can release the native lane for TDL and need it back to finish.
            raise SyncWriteDeferred(time.time() + 1)
        async with lock:
            self.require_idle(task)
            record = self.get(task.job_id)
            if not record or not record['mid']:
                raise ValueError('没有可补齐的占位帖。')
            if record['phase'] == 'dismissed':
                raise ValueError('该占位任务已移出待核对队列。')
            if record['phase'] in ('ready', 'link_pending'):
                fixed = task.ready_at if task.retry_ready_at is None else task.retry_ready_at
                ready_at = max(record.get('retry_at', 0), fixed)
                if ready_at > time.time():
                    raise SyncWriteDeferred(ready_at)
            if record['phase'] == 'link_pending':
                return await self.update_marker_link(record, task)
            if self.bot.tdl_monitor is not None and (
                    record['phase'] == 'ready' or record.get('auto_tdl_attempt')):
                return await self.repair_tdl(task, record)
            if record['phase'] not in ('ready', 'editing'):
                raise ValueError('上次发布结果仍待核对，请先核对并绑定已有目标帖。')
            client, target = await self.original_publisher(record)
            current = await client.get_messages(target, ids=record['mid'])
            if not current:
                raise ValueError('占位帖已删除或不可读。')
            if record['phase'] == 'editing':
                return await self.confirm_edit(task, record, current)
            if current.raw_text != marker_text(record['job']) or media_key(current) != 'text':
                raise ValueError('占位帖已被修改，未覆盖已有内容。')
            if self.confirmed_members(task) or any(
                   self.bot.monitor_message_map().copy_state(record['source'], mid, record['target']).value == 'completed'
                   for mid in record['members']):
                raise ValueError('已有送达记录，请核对并绑定正式目标帖。')
            if record['album']:
                self.bot.task_queue.require_album_boundary_confirmation(task, record['members'])
                source = await self.bot.get_monitor_channel_peer(client, record['source'])
                observed, posts = await self.bot.task_queue.read_album_snapshot(
                    task, client, source, expected=record['members'], confirm_extra=True, reader=source_posts,
                )
                return await self.repair_album(task, record, client, source, target, observed, posts)
            source, posts = await self.source(task, client, record)
            post, = posts
            return await self.repair_single(task, record, client, source, target, post)

    async def repair_tdl(self, task, record):
        queue = self.bot.task_queue
        attempt = record.get('auto_tdl_attempt')
        if not attempt:
            client, target = await self.original_publisher(record)
            current = await client.get_messages(target, ids=record['mid'])
            if not current or current.raw_text != marker_text(record['job']) or media_key(current) != 'text':
                raise ValueError('占位帖已被修改或不可读，未发布源帖。')
            ids = record['members']
            observed = None
            if record['album']:
                listener = self.bot.automatic_listener()
                if listener is None or not listener.album_caught_up(record['source']):
                    raise SyncWriteDeferred(time.time() + 1)
                queue.require_album_boundary_confirmation(task, ids)
                reader, peer = await self.bot.monitor_album_reader(task)
                observed, posts = await queue.read_album_snapshot(
                    task, reader, peer, expected=ids, confirm_extra=True,
                )
                ids = [post.id for post in posts]
            if self.confirmed_members(task):
                raise ValueError('已有送达记录，请核对并绑定正式目标帖。')
            maps = self.bot.monitor_message_map()
            for mid in ids:
                state = maps.copy_state(record['source'], mid, record['target']).value
                if state == 'completed' or (mid not in record['members'] and state != 'pending'):
                    raise ValueError('已有送达或待核对成员，请核对目标频道。')
            async with queue.tdl_step(task):
                actor = await self.bot.automatic_publisher_id()
                if actor is None:
                    raise SyncWriteDeferred(time.time() + 5)
                if record['album']:
                    if listener is not self.bot.automatic_listener() or not listener.album_caught_up(record['source']):
                        raise SyncWriteDeferred(time.time() + 1)
                    queue.require_album_boundary_confirmation(task, ids)
                    if queue.observed_album_ids(task).union(record['members']) != observed:
                        raise AlbumNotReady('占位补齐准备期间相册成员已变化')
                edit = record['mid'] if not record['album'] and record['actor'] == actor else None
                clone = replace(task, message_ids=ids, auto_tdl_attempt=None)
                command = relay_delivery.prepare_automatic_clone(
                    self.bot, clone, actor, dict.fromkeys(ids, 0), edit_target=edit,
                )
                with self.sync_write(task, forwarding=edit is None):
                    record = self.change(record, 'publishing', members=ids, auto_tdl_attempt=clone.auto_tdl_attempt)
                    await self.bot.tdl._run_command(command)
                attempt = record['auto_tdl_attempt']
        clone = replace(task, message_ids=record['members'], auto_tdl_attempt=attempt)
        try:
            pairs = relay_delivery.recover_automatic_clone(self.bot, clone)
        except relay_delivery.TDLRateLimited as exc:
            queue.journal.save_sync_wait(task.target_chat_id, exc.ready_at, exc.at, forwarding=exc.forwarding)
            self.change(record, 'ready', auto_tdl_attempt=None)
            raise SyncWriteDeferred(exc.ready_at, forwarding=exc.forwarding) from exc
        if pairs is None:
            self.change(record, 'ready', auto_tdl_attempt=None)
            raise SyncWriteDeferred(time.time() + 5)
        record = await self.finish(task, record, pairs, f'tdl:{pairs.actor}')
        if record['phase'] == 'link_pending':
            return await self.update_marker_link(record, task)
        return post_url(record['target'], record['mid'])

    async def confirm_edit(self, task, record, current):
        if not current or fingerprint(current, media_key(current)) != record['fingerprint']:
            raise ValueError('原地编辑结果尚未核实，请核对占位帖。')
        source_mid, = record['members']
        pairs = {source_mid: record['mid']}
        role = f'{record["role"]}:{record["actor"]}' if self.bot.console_data is not None else record['role']
        await self.finish(task, record, pairs, role, source_keys={source_mid: record['source_key']},
                          target_keys={source_mid: record['target_key']})
        return post_url(record['target'], record['mid'])

    async def edit_single(self, task, record, client, target, post, file, source_key, target_key):
        try:
            with self.sync_write(task):
                record = self.change(record, 'editing', fingerprint=fingerprint(post, target_key),
                                     source_key=source_key, target_key=target_key)
                await client.edit_message(target, record['mid'], post.raw_text or '', file=file,
                                          formatting_entities=post.entities or [], parse_mode=None,
                                          link_preview=isinstance(post.media, types.MessageMediaWebPage))
        except errors.MessageNotModified:
            pass
        except REJECTED as exc:
            self.reject_write(record, 'ready', exc)
            raise
        return await self.confirm_edit(task, record, await client.get_messages(target, ids=record['mid']))

    async def repair_single(self, task, record, client, source, target, post):
        key = media_key(post)
        file = input_media(post.media)
        try:
            return await self.edit_single(task, record, client, target, post, file, key, key)
        except errors.ChatForwardsRestricted:
            if file is None or not self.tdl_fallback:
                raise
        # Uploading media does not change a target post. The existing ownership
        # and size checks run before attempting the in-place edit again.
        with tempfile.TemporaryDirectory(prefix='review-missing-') as directory:
            async with self.bot.task_queue.tdl_step(task):
                media = await upload_batch(self.bot.tdl, client, source, target, record['source'], [post], directory)
            file = media[post.id]
            latest, = await source_posts(client, source, [post.id], None)
            if media_key(latest) != key:
                raise ValueError('准备期间源文件已改变，请重新确认。')
            return await self.edit_single(task, self.get(record['job']), client, target, latest, file, key,
                                          uploaded_media_key(file))

    async def repair_album(self, task, record, client, source, target, observed, posts):
        queue = self.bot.task_queue
        ids = [post.id for post in posts]
        queue.require_album_boundary_confirmation(task, ids)
        if queue.observed_album_ids(task).union(record['members']) != observed:
            raise AlbumNotReady('占位补齐回读期间相册成员已变化')
        # Do not start another album when any original member is already delivered.
        maps = self.bot.monitor_message_map()
        for post in posts:
            state = maps.copy_state(record['source'], post.id, record['target']).value
            if state == 'completed' or (post.id not in record['members'] and state != 'pending'):
                raise ValueError('相册已有送达或待核对成员，请核对并绑定完整目标相册。')
        reserved = {post.id: secrets.randbits(63) or 1 for post in posts}
        request = functions.messages.ForwardMessages(from_peer=source, to_peer=target, drop_author=True,
                                                     id=list(reserved), random_id=list(reserved.values()))
        role = self.bot.monitor_publisher(client)
        try:
            with self.sync_write(task, forwarding=True):
                record = self.change(record, 'publishing', members=list(reserved), nonces=reserved)
                task.message_ids = task.album_event_ids = list(reserved)
                result = await client(request)
        except errors.ChatForwardsRestricted:
            record = self.change(record, 'ready')
            if not self.tdl_fallback:
                raise ValueError('原生转发被拒绝，当前未启用自动转发的 TDL 回退。') from None
            if self.bot.console_data is None or not accounts.summary(self.bot.console_data)['tdl']:
                raise ValueError('原生转发被拒绝，请先在 WebUI 授权 TDL。') from None
            try:
                async with queue.tdl_step(task):
                    queue.require_album_boundary_confirmation(task, ids)
                    if not queue.observed_album_ids(task).issubset(reserved):
                        raise AlbumNotReady('占位补齐准备期间相册成员已变化')
                    with self.sync_write(task, forwarding=True):
                        record = self.change(record, 'publishing', nonces=reserved)
                        pairs = await relay_delivery.clone(self.bot, task, record['source'], list(reserved))
            except Uncertain as exc:
                raise ValueError(str(exc)) from exc
            role = f'tdl:{pairs.actor}'
        except REJECTED as exc:
            self.reject_write(record, 'ready', exc)
            raise
        else:
            pairs = receipt_pairs(result, reserved, allow_short=False)
        record = self.change(record, 'publishing', confirmed=pairs)
        if set(pairs) != set(reserved):
            raise ValueError('相册送达结果不完整，请到目标频道核对并绑定已有相册。')
        record = await self.finish(task, record, pairs, role)
        return await self.update_marker_link(record, task)

    async def bind(self, task, target_mid):
        async with self.target_lock(task):
            self.require_idle(task)
            record = self.get(task.job_id)
            if record and record['phase'] == 'creating':
                client, target = await self.original_publisher(record)
                candidate = await client.get_messages(target, ids=target_mid)
                if not candidate or candidate.raw_text != marker_text(task.job_id) or not getattr(candidate, 'out', False):
                    raise ValueError('该消息无法确认为原账号发出的占位帖。')
                self.change(record, 'ready', mid=target_mid)
                return '已绑定已有占位帖。'
            if record and record['phase'] in ('editing', 'link_pending', 'done', 'dismissed'):
                raise ValueError('该任务需从占位详情核对原地编辑或更新链接。')
            if record and record['mid'] == target_mid:
                raise ValueError('请提供正式目标帖的链接。')
            members = record['members'] if record else self.members(task)
            clients = [self.bot.client]
            if self.bot.is_user_monitor_active():
                clients.append(self.bot.user_client)
            for client in clients:
                try:
                    peer = await self.bot.get_monitor_channel_peer(client, task.target_chat_id)
                    target = await client.get_messages(peer, ids=target_mid)
                    if target is None or not getattr(target, 'out', False):
                        continue
                    _, sources = await self.source(task, client, dict(members=members))
                    targets = await source_posts(client, peer, [target_mid], getattr(target, 'grouped_id', None))
                except (ValueError, errors.ChannelPrivate):
                    continue
                if (len(sources) != len(targets) or (len(sources) > 1) != bool(target.grouped_id)
                        or not all(getattr(post, 'out', False) for post in targets)):
                    continue
                pairs = {a.id: b.id for a, b in zip(sources, targets)}
                proven = self.confirmed_members(task) | {
                    int(mid): dest for mid, dest in (record or {}).get('confirmed', {}).items()
                }
                for mid, confirmed in proven.items():
                    if pairs.get(mid) != confirmed:
                        raise ValueError('目标帖与已取得的成员回执不一致。')
                cutoff = self.db.execute('SELECT migrated_at FROM monitor_legacy_target_cutoffs WHERE target=?',
                                         (task.target_chat_id,)).fetchone()
                if cutoff:
                    for original, candidate in zip(sources, targets):
                        date = getattr(candidate, 'date', None)
                        if original.id not in proven and (date is None or date.timestamp() <= cutoff[0]):
                            raise ValueError('这个频道有旧版本清理过的映射，无法确认该目标帖当时是否已被占用。'
                                             '绑定升级前的帖子需要本任务的送达回执。')
                source_keys, target_keys = {}, {}
                for original, candidate in zip(sources, targets):
                    source_key, target_key = media_key(original), media_key(candidate)
                    if fingerprint(original, source_key) == fingerprint(candidate, target_key):
                        continue
                    if (original.id not in proven or (original.raw_text or '') != (candidate.raw_text or '')
                            or source_key.split(':')[0] != target_key.split(':')[0]):
                        break
                    if source_key != target_key:
                        source_keys[original.id], target_keys[original.id] = source_key, target_key
                else:
                    if record is None:
                        record = self.claim(task, 'binding')
                    role = self.bot.monitor_publisher(client)
                    record = await self.finish(task, record, pairs, role, source_keys=source_keys, target_keys=target_keys)
                    if record['phase'] == 'link_pending':
                        await self.update_marker_link(record)
                    return '已绑定已有目标帖并保存正式映射。'
            raise ValueError('无法核对目标帖的发布账号、内容或完整相册。请检查链接后重试。')
