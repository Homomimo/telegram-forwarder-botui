"""Validate existing target posts and restore confirmed source mappings."""

import asyncio
import hashlib
import json

from pyrogram import errors

from monitor_clone import media_key, source_posts
from relay_delivery import verify_automatic_copy
from telegram_client import FLOOD_WAIT

COPY_WAIT = (*FLOOD_WAIT, errors.SlowmodeWait)
REJECTED = (*COPY_WAIT, errors.ChatWriteForbidden, errors.ChatAdminRequired, errors.ChannelPrivate,
            errors.ChatForwardsRestricted, errors.MessageIdInvalid, errors.MessageAuthorRequired,
            errors.FileReferenceExpired, errors.FileReferenceInvalid, errors.MediaNewInvalid,
            errors.MediaPrevInvalid, errors.MessageEditTimeExpired, errors.MediaInvalid)


def fingerprint(post, key):
    entities = [entity.write().hex() for entity in post.entities or ()]
    return hashlib.sha256(json.dumps([post.raw_text or '', entities, key]).encode()).hexdigest()


class DeliveryReview:
    def __init__(self, bot):
        self.bot = bot
        self.target_locks = {}

    def busy(self, task):
        lock = self.target_locks.get(task.target_chat_id)
        return lock is not None and lock.locked()

    def can_retry(self, task):
        if not task.retry_safe or task.boundary_review or task.auto_tdl_attempt or task.copy_receipts:
            return False
        maps = self.bot.monitor_message_map()
        return all(maps.copy_state(task.source_chat_id, mid, task.target_chat_id).value == 'pending'
                   for mid in self.members(task))

    def target_lock(self, task):
        return self.target_locks.setdefault(task.target_chat_id, asyncio.Lock())

    @property
    def db(self):
        return self.bot.monitor_message_map().db

    @staticmethod
    def members(task):
        return sorted(set(task.album_event_ids or ()) | set(task.message_ids or ()) | dict(task.copy_receipts or ()).keys())

    def confirmed_members(self, task):
        maps = self.bot.monitor_message_map()
        mapped = {mid: dest for mid in self.members(task)
                  if (dest := maps.get(task.source_chat_id, mid, task.target_chat_id)) is not None}
        return dict(task.copy_receipts or ()) | mapped

    def require_idle(self, task):
        if self.bot.task_queue.active_copy(task):
            raise ValueError('该源帖仍有投递操作在执行，请等回执后再核对。')

    async def source(self, task, client, members):
        peer = await self.bot.get_monitor_channel_peer(client, task.source_chat_id)
        posts = await source_posts(client, peer, members, task.grouped_id)
        if [post.id for post in posts] != members:
            raise ValueError('源相册成员已变化，请重新核对任务。')
        return posts

    async def finish(self, task, pairs, role, source_keys, target_keys):
        self.require_idle(task)
        current = self.bot.review_copy_task(task.job_id)
        if (current.message_ids != task.message_ids or current.source_chat_id != task.source_chat_id
                or current.target_chat_id != task.target_chat_id or current.grouped_id != task.grouped_id
                or current.auto_tdl_attempt != task.auto_tdl_attempt or self.members(current) != self.members(task)
                or dict(current.copy_receipts or ()) != dict(task.copy_receipts or ())):
            raise ValueError('任务已变化，请重新核对。')
        maps = self.bot.monitor_message_map()
        if len(set(pairs.values())) != len(pairs):
            raise ValueError('多个源消息对应同一目标帖，未建立映射。')
        pending = {}
        for source_mid, target_mid in pairs.items():
            other = maps.db.execute(
                'SELECT 1 FROM monitor_messages WHERE target_chat_id=? AND target_message_id=? '
                'AND (source_chat_id!=? OR source_message_id!=?) '
                'UNION ALL SELECT 1 FROM monitor_pruned_targets WHERE target_chat_id=? AND target_message_id=?',
                (task.target_chat_id, target_mid, task.source_chat_id, source_mid, task.target_chat_id, target_mid),
            ).fetchone()
            if other:
                raise ValueError('目标帖已绑定其他源消息或已随旧映射归档。请核对目标帖链接。')
            actual = maps.get(task.source_chat_id, source_mid, task.target_chat_id)
            if actual is None:
                if maps.copy_state(task.source_chat_id, source_mid, task.target_chat_id).value == 'completed':
                    raise ValueError('部分记录已归档，不能覆盖已有投递证据。')
                pending[source_mid] = target_mid
            elif actual != target_mid:
                raise ValueError('目标帖与已有映射不一致，未覆盖原映射。')
        maps.remember(task.source_chat_id, task.target_chat_id, pending, role, source_keys, target_keys,
                      album_member=task.grouped_id is not None)
        self.bot.forward_log.confirm_copy(task, pairs, '管理员核验')
        queue = self.bot.task_queue
        await queue.reconcile_early_edits(task, pairs)
        queue.journal.discard([task.job_id])
        queue.queue.available.set()

    def check_evidence(self, task, pairs, dates):
        proven = self.confirmed_members(task)
        for mid, confirmed in [*(task.copy_receipts or ()), *proven.items()]:
            if pairs.get(mid) != confirmed:
                raise ValueError('目标帖与已取得的成员回执不一致。')
        cutoff = self.db.execute('SELECT migrated_at FROM monitor_legacy_target_cutoffs WHERE target=?',
                                 (task.target_chat_id,)).fetchone()
        if cutoff:
            for mid, date in dates.items():
                if mid not in proven and (date is None or date <= cutoff[0]):
                    raise ValueError('这个频道有旧版本清理过的映射，无法确认该目标帖当时是否已被占用。'
                                     '绑定升级前的帖子需要本任务的送达回执。')
        return proven

    async def bind_tdl(self, task, members, target_mid):
        rows = await verify_automatic_copy(self.bot, task, members, target_mid)
        pairs = {row['source']: row['target'] for row in rows}
        proven = self.check_evidence(task, pairs, {row['source']: row['date'] for row in rows})
        role = f"tdl:{task.auto_tdl_attempt['actor']}"
        maps = self.bot.monitor_message_map()
        pending = {mid: nonce for mid, nonce in task.auto_tdl_attempt['reserved']
                   if maps.get(task.source_chat_id, mid, task.target_chat_id) is None}
        if not maps.owns_rejected_copy(task.source_chat_id, task.target_chat_id, pending):
            raise ValueError('TDL 原投递记录已变化，未修改映射。')
        source_keys, target_keys = {}, {}
        for row in rows:
            mid = row['source']
            if maps.sender_role(task.source_chat_id, mid, task.target_chat_id) not in (None, role):
                raise ValueError('目标帖与原映射的发布账号不一致。')
            original, candidate = row['source_key'], row['target_key']
            if original != candidate:
                # Matching captions alone do not establish re-uploaded media identity.
                if (mid not in proven or original.partition(':')[0] != candidate.partition(':')[0]
                        or original.rpartition(':')[2] != candidate.rpartition(':')[2]):
                    raise ValueError('无法核对 TDL 媒体内容，媒体标识变化时需要匹配的成员回执。')
                source_keys[mid], target_keys[mid] = original, candidate
        await self.finish(task, pairs, role, source_keys, target_keys)
        return '已绑定已有目标帖并保存正式映射。'

    async def bind(self, task, target_mid):
        async with self.target_lock(task):
            self.require_idle(task)
            members = self.members(task)
            if task.auto_tdl_attempt is not None:
                return await self.bind_tdl(task, members, target_mid)
            clients = [self.bot.client]
            if self.bot.is_user_monitor_active():
                clients.append(self.bot.user_client)
            for client in clients:
                try:
                    peer = await self.bot.get_monitor_channel_peer(client, task.target_chat_id)
                    target = await client.get_messages(peer, ids=target_mid)
                    if target is None or not getattr(target, 'out', False):
                        continue
                    sources = await self.source(task, client, members)
                    targets = await source_posts(client, peer, [target_mid], getattr(target, 'grouped_id', None))
                except (ValueError, errors.ChannelPrivate):
                    continue
                if (len(sources) != len(targets) or (len(sources) > 1) != bool(target.grouped_id)
                        or not all(getattr(post, 'out', False) for post in targets)):
                    continue
                pairs = {a.id: b.id for a, b in zip(sources, targets)}
                dates = {a.id: b.date.timestamp() if getattr(b, 'date', None) else None
                         for a, b in zip(sources, targets)}
                proven = self.check_evidence(task, pairs, dates)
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
                    role = self.bot.monitor_publisher(client)
                    await self.finish(task, pairs, role, source_keys, target_keys)
                    return '已绑定已有目标帖并保存正式映射。'
            raise ValueError('无法核对目标帖的发布账号、内容或完整相册。请检查链接后重试。')
