"""Kurigram transport for the relay's account, message and callback operations."""

import asyncio
from contextlib import contextmanager
from copy import copy
import logging
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum, auto
from pathlib import Path

from pyrogram import Client, enums, errors, utils
from pyrogram.handlers import RawUpdateHandler
from pyrogram.raw import base, functions, types

logger = logging.getLogger(__name__)
FLOOD_WAIT = (errors.FloodWait, errors.FloodPremiumWait)
SERVER_ERRORS = (errors.InternalServerError, errors.ServiceUnavailable)
_UNCHANGED = object()
_NEW_MESSAGES = (types.UpdateNewMessage, types.UpdateNewChannelMessage)
_EDITED_MESSAGES = (types.UpdateEditMessage, types.UpdateEditChannelMessage)
_CALLBACKS = (types.UpdateBotCallbackQuery, types.UpdateInlineBotCallbackQuery)
_ALBUM_QUIET_SECONDS = 0.5
_ALBUM_RETENTION_SECONDS = 60
_DIFFERENCE_LIMIT = 100
_CHANNEL_RECHECK_SECONDS = 15 * 60


class EventKind(Enum):
    NEW_MESSAGE = auto()
    RECOVERED_POST = auto()
    EDITED_MESSAGE = auto()
    ALBUM = auto()
    CALLBACK = auto()


class Button:
    @staticmethod
    def inline(text, data):
        return types.KeyboardButton(text=text, type=types.InlineButtonTypeCallback(data=data))

    @staticmethod
    def url(text, url):
        return types.KeyboardButton(text=text, type=types.InlineButtonTypeUrl(url=url))

    @staticmethod
    def force_reply(*, single_use):
        return types.ReplyKeyboardForceReply(single_use=single_use)


def reply_markup(buttons):
    if isinstance(buttons, types.ReplyKeyboardForceReply):
        return buttons
    return types.ReplyInlineMarkup(rows=[types.KeyboardButtonRow(buttons=row) for row in buttons or []])


def input_media(media):
    """Preserve the stable Telegram media ID and the current file reference."""
    if isinstance(media, types.MessageMediaPhoto) and isinstance(media.photo, types.Photo):
        photo = media.photo
        return types.InputMediaPhoto(
            id=types.InputPhoto(id=photo.id, access_hash=photo.access_hash, file_reference=photo.file_reference),
            spoiler=media.spoiler,
        )
    if isinstance(media, types.MessageMediaDocument) and isinstance(media.document, types.Document):
        document = media.document
        return types.InputMediaDocument(
            id=types.InputDocument(id=document.id, access_hash=document.access_hash,
                                   file_reference=document.file_reference),
            spoiler=media.spoiler,
        )
    return None


class RelayMessage:
    def __init__(self, client, raw, *, chat=None, chat_id=None):
        self.client = client
        self.raw = raw
        self.chat = chat
        self.chat_id = chat_id if chat_id is not None else utils.get_peer_id(raw.peer_id)

    def __getattr__(self, name):
        return getattr(self.raw, name)

    @property
    def raw_text(self):
        return self.raw.message

    text = raw_text

    @property
    def date(self):
        return datetime.fromtimestamp(self.raw.date, tz=timezone.utc)

    @property
    def forward(self):
        return self.raw.fwd_from

    @property
    def reply_to_msg_id(self):
        return getattr(self.raw.reply_to, 'reply_to_msg_id', None)

    async def edit(self, text, **options):
        return await self.client.edit_message(self.chat_id, self.id, text, **options)

    async def delete(self):
        return await self.client.delete_messages(self.chat_id, [self.id])


class MessageEvent:
    def __init__(self, client, messages, chats):
        self.client = client
        self.messages = [RelayMessage(client, msg, chat=chats.get(utils.get_raw_peer_id(msg.peer_id)))
                         for msg in messages]
        self.message = self.messages[0]
        self.chat_id = self.message.chat_id
        self.out = self.message.out
        self.is_channel = isinstance(self.message.peer_id, types.PeerChannel)
        sender = self.message.from_id
        if sender is None and not self.out and isinstance(self.message.peer_id, types.PeerUser):
            sender = self.message.peer_id
        self.sender_id = utils.get_peer_id(sender) if sender is not None else None
        self.raw_text = self.message.raw_text

    async def get_input_chat(self):
        try:
            return await self.client.get_input_entity(self.message.peer_id)
        except ValueError:
            return None

    async def get_reply_message(self):
        if self.message.reply_to_msg_id:
            return await self.client.get_messages(self.chat_id, ids=self.message.reply_to_msg_id)

    async def respond(self, text, **options):
        return await self.client.send_message(self.chat_id, text, **options)


class CallbackEvent:
    def __init__(self, client, update):
        self.client = client
        self.query_id = update.query_id
        self.sender_id = update.user_id
        self.message_id = update.msg_id
        self.data = update.data
        self.via_inline = isinstance(update, types.UpdateInlineBotCallbackQuery)
        self.chat_id = None if self.via_inline else utils.get_peer_id(update.peer)

    async def answer(self, text=None, *, alert=False):
        await self.client(functions.messages.SetBotCallbackAnswer(
            query_id=self.query_id, cache_time=0, alert=alert, message=text,
        ))

    async def respond(self, text, **options):
        return await self.client.send_message(self.chat_id, text, **options)

    async def get_message(self):
        return await self.client.get_messages(self.chat_id, ids=self.message_id)


class _UpdateClient(Client):
    async def handle_updates(self, updates):
        if isinstance(updates, types.UpdatesTooLong):
            self.last_update_time = datetime.now()
            self.on_updates_too_long()
            return
        if isinstance(updates, (types.Updates, types.UpdatesCombined)):
            batch, users, chats = updates.updates, updates.users, updates.chats
        elif isinstance(updates, types.UpdateShort):
            batch, users, chats = [updates.update], [], []
        else:
            return await super().handle_updates(updates)

        watched, remaining = [], []
        for update in batch:
            channel = channel_update_id(update)
            if channel and self.watches_channel(channel):
                watched.append((channel, update))
            else:
                remaining.append(update)
        if watched:
            # Kurigram's optional peer lookup for a new message can raise FloodWait
            # before dispatching the rest of the batch. Raw channel posts already
            # identify their peer. Cache the available peers and admit them first.
            try:
                await self.fetch_peers(users)
                await self.fetch_peers(chats)
            except (sqlite3.Error, OSError, *FLOOD_WAIT):
                logger.exception('缓存 Telegram 实体失败，继续处理频道更新')
            peers = {chat.id: chat for chat in chats}
            album_updates = []
            for channel, update in watched:
                if await self.on_channel_update(channel, update, peers) is not False:
                    album_updates.append(update)
            self.on_update_batch(album_updates, chats)
            if isinstance(updates, types.UpdateShort):
                self.last_update_time = datetime.now()
                return
            updates = copy(updates)
            updates.updates = remaining
        try:
            await super().handle_updates(updates)
        except FLOOD_WAIT as exc:
            logger.warning('处理其余 Telegram 更新时遇到限流，等待 %s 秒', exc.seconds)
        finally:
            self.on_update_batch(remaining, chats)


def channel_update_id(update):
    if not hasattr(update, 'pts'):
        return None
    peer = getattr(getattr(update, 'message', None), 'peer_id', None)
    return getattr(peer, 'channel_id', None) or getattr(update, 'channel_id', None)


@dataclass
class _ChannelUpdates:
    pts: int | None
    post_id: int = 0
    through: int = 0
    cursor_loaded: bool = True
    initial_pts: int | None = None
    bootstrap_since: int | None = None
    stopped_through: int = 0
    ahead: set[int] = field(default_factory=set)
    ahead_posts: dict[int, int] = field(default_factory=dict)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    recovery: asyncio.Task | None = None
    caught_up: bool = False
    checked_at: int = 0
    first_since: int | None = None


@dataclass
class _PendingAlbum:
    messages: dict[int, types.Message] = field(default_factory=dict)
    chats: dict = field(default_factory=dict)
    task: asyncio.Task | None = None
    expires_at: float = 0


AUTOMATIC_CURSOR = 'automatic:shared'


class RelayClient:
    def __init__(self, name, api_id, api_hash, *, session_string=None, workdir=None):
        self._client = _UpdateClient(
            name, api_id=api_id, api_hash=api_hash, session_string=session_string,
            in_memory=workdir is None, workdir=workdir or '.', workers=1,
            skip_updates=True, sleep_threshold=0,
        )
        self._client.on_update_batch = self._handle_update_batch
        self._client.on_updates_too_long = self.resume_channel_updates
        self._client.watches_channel = self._watches_channel
        self._client.on_channel_update = self._receive_channel_update
        # These handlers consume raw TL messages. Avoid the dispatcher's preceding
        # high-level parse, which can perform reply lookups and drop the raw event on failure.
        for update_type in (*_NEW_MESSAGES, *_EDITED_MESSAGES, *_CALLBACKS):
            self._client.dispatcher.update_parsers.pop(update_type, None)
        self._client.add_handler(RawUpdateHandler(self._handle_update))
        self._init_channel_monitor()

    def _init_channel_monitor(self):
        self._handlers = {}
        self._albums: dict[tuple[int, int], _PendingAlbum] = {}
        self._album_tasks: set[asyncio.Task] = set()
        self._watch_channel = None
        self._watch_sources = None
        self._watch_peer = None
        self._update_journal = None
        self._listener_role = ''
        self._channel_updates = {}
        self._cursor_restore = None
        self.cursor_status = None
        self._startup_since = None
        self._difference_requests = asyncio.Semaphore(3)
        self._closing = False

    def watch_channels(self, predicate, journal, role, *, sources, resolve_peer):
        self._watch_channel, self._update_journal, self._listener_role = predicate, journal, role
        self._watch_sources, self._watch_peer = sources, resolve_peer

    def _watches_channel(self, channel):
        return not self._closing and self._watch_channel is not None and self._watch_channel(channel)

    @property
    def channel_listener(self):
        if self._listener_role == 'automatic':
            return AUTOMATIC_CURSOR
        return f'{self._listener_role}:{self.account_id}' if self.account_id is not None else None

    def album_caught_up(self, channel):
        state = self._channel_updates.get((self.channel_listener, channel))
        return self.is_connected() and state is not None and state.caught_up

    def order_ready(self, channel, published):
        """Require continuous PTS and, for merged feeds, a scan past the post's publication second."""
        state = self._channel_updates.get((self.channel_listener, channel))
        if state is None:
            self.resume_channel_updates()
            return False
        if state.lock.locked() or not self._watches_channel(channel):
            return False
        if state.caught_up and not state.ahead and state.through <= (state.pts or 0):
            if not published or state.checked_at > published:
                return True
            if int(datetime.now(timezone.utc).timestamp()) <= published:
                return False
        self._start_channel_recovery(self.channel_listener, channel, state)
        return False

    def resume_channel_updates(self, *, since=None):
        if self._closing or self._update_journal is None or self.account_id is None:
            return
        if self._cursor_restore is not None and not self._cursor_restore.done():
            return
        listener = self.channel_listener
        if since is None:
            since = self._startup_since
        if since is None:
            since = int(datetime.now(timezone.utc).timestamp())
        try:
            self._resume_channel_updates(listener, since)
        except (sqlite3.Error, OSError):
            logger.exception('恢复监听时无法读取频道游标，将重试：监听=%s', listener)
            self._cursor_restore = asyncio.create_task(self._retry_channel_cursors(listener, since))
        else:
            self._startup_since = None

    @contextmanager
    def _cursor_io(self, channel=None, *, initializing=False):
        # Restrict reporting to storage operations. Network errors use the normal recovery path.
        try:
            yield
        except (OSError, sqlite3.Error) as exc:
            if self.cursor_status:
                channels = [channel] if channel is not None else self._watch_sources()
                for source in channels:
                    if initializing or self._watches_channel(source):
                        self.cursor_status(source, exc)
            raise

    def _resume_channel_updates(self, listener, since):
        with self._cursor_io():
            saved = {channel: (pts, stopped, post_id, bootstrap, first_since)
                     for channel, pts, stopped, post_id, bootstrap, first_since
                     in self._update_journal.channel_cursors(listener)}
        for channel in sorted(self._watch_sources()):
            if not self._watches_channel(channel):
                continue
            pts, stopped, post_id, bootstrap, first_since = saved.get(channel, (None, 0, 0, None, None))
            if pts is None:
                with self._cursor_io(channel):
                    stopped = self._update_journal.channel_stop_pts(listener, channel)
                    if stopped:
                        self._update_journal.save_channel_pts(listener, channel, stopped)
                        pts = stopped
                    else:
                        self._update_journal.begin_channel_bootstrap(listener, channel, since)
                        pts, bootstrap, first_since = 0, since, since
            state = self._channel_updates.setdefault((listener, channel), _ChannelUpdates(
                None if pts == 0 and bootstrap is not None else pts, post_id=post_id,
                stopped_through=stopped, bootstrap_since=bootstrap, first_since=first_since,
                cursor_loaded=pts >= stopped,
            ))
            self._start_channel_recovery(listener, channel, state)

    async def _retry_channel_cursors(self, listener, since):
        delay = 1
        while not self._closing:
            await asyncio.sleep(delay)
            if self._closing or listener != self.channel_listener:
                return
            try:
                self._resume_channel_updates(listener, since)
            except (sqlite3.Error, OSError) as exc:
                logger.warning('频道游标恢复待重试：监听=%s 异常=%s', listener, type(exc).__name__)
                delay = min(delay * 2, 60)
            else:
                self._startup_since = None
                return

    def _start_channel_recovery(self, listener, channel, state):
        if state.recovery is None or state.recovery.done():
            state.caught_up = False
            state.recovery = asyncio.create_task(self._recover_channel(listener, channel, state))

    def _recovery_stop_date(self, channel):
        if self._listener_role == 'automatic':
            with self._cursor_io(channel):
                return self._update_journal.tdl_stop_date(channel)
        return None

    def post_boundary(self, channel, *, history_stop_date=None):
        # Finishing a difference page proves PTS continuity, not the publication
        # time of updates that have yet to arrive in the same second.
        state = self._channel_updates.get((self.channel_listener, channel))
        if state is None:
            return None, None
        since = state.bootstrap_since if state.bootstrap_since is not None else state.first_since
        stop_date = history_stop_date if history_stop_date is not None else self._recovery_stop_date(channel)
        if stop_date is not None and stop_date >= (since or 0):
            return stop_date, 'stop'
        return since, 'bootstrap'

    def _save_channel_pts(self, listener, channel, state, pts, post_id=0, *, finish_bootstrap=False):
        pts = max(pts, state.pts or 0)
        covered_posts = (mid for mid, seen in state.ahead_posts.items() if seen <= pts)
        post_id = max(state.post_id, post_id, max(covered_posts, default=0))
        if listener is not None:
            with self._cursor_io(channel):
                self._update_journal.save_channel_pts(listener, channel, pts, post_id, finish_bootstrap=finish_bootstrap)
        if finish_bootstrap:
            state.bootstrap_since = None
        state.post_id = post_id
        self._advance_channel_pts(state, pts)

    @staticmethod
    def _advance_channel_pts(state, pts):
        pts = max(pts, state.pts or 0)
        state.pts = pts
        state.ahead = {seen for seen in state.ahead if seen > pts}
        state.ahead_posts = {mid: seen for mid, seen in state.ahead_posts.items() if seen > pts}

    def observed_channel_cursors(self):
        cursors = []
        for (listener, channel), state in self._channel_updates.items():
            observed = max(state.through, state.pts or 0)
            if observed > state.stopped_through:
                cursors.append((listener, channel, observed))
        return cursors

    def cancel_channel_updates(self, stops):
        for (_, channel), state in self._channel_updates.items():
            pts = stops.get(channel, 0)
            if pts <= state.stopped_through:
                continue
            state.stopped_through = pts
            state.bootstrap_since = None
            # If initialization failed, still load the durable cursor before processing new work.
            if state.cursor_loaded:
                if pts > (state.pts or 0):
                    # The skipped PTS range may contain posts with IDs we never observed.
                    state.post_id = 0
                self._advance_channel_pts(state, pts)
        for album in self._albums.values():
            if album.task is not None:
                album.task.cancel()
        self._albums.clear()

    def _load_channel_pts(self, listener, channel, state):
        saved = self._update_journal.channel_pts(listener, channel)
        state.bootstrap_since = self._update_journal.channel_bootstrap_since(listener, channel)
        state.stopped_through = max(state.stopped_through, self._update_journal.channel_stop_pts(listener, channel))
        if saved is None and state.bootstrap_since is None and not state.stopped_through and self._startup_since is not None:
            # SDK startup can dispatch posts before the caller resumes channel recovery.
            self._update_journal.begin_channel_bootstrap(listener, channel, self._startup_since)
            state.bootstrap_since = self._startup_since
        state.first_since = self._update_journal.channel_first_since(listener, channel)
        state.pts = saved if saved is not None or state.bootstrap_since is not None else state.initial_pts
        skipped = state.stopped_through > (saved or 0)
        if state.stopped_through:
            state.pts = max(state.pts or 0, state.stopped_through)
        state.post_id = 0 if skipped else self._update_journal.channel_post_id(listener, channel)
        if (saved is None or skipped) and state.pts:
            # Retain the first gap across a restart even if admission fails before the next write.
            self._update_journal.save_channel_pts(listener, channel, state.pts, reset_post_id=skipped,
                                                  finish_bootstrap=skipped)
            if skipped:
                state.bootstrap_since = None
        state.cursor_loaded = True
        state.initial_pts = None

    async def _receive_channel_update(self, channel, update, chats):
        if not self._watches_channel(channel):
            return
        listener = self.channel_listener
        state = self._channel_updates.setdefault((listener, channel), _ChannelUpdates(None, cursor_loaded=listener is None))
        pts = update.pts
        if pts:
            state.through = max(state.through, pts)
            if (not state.cursor_loaded or state.pts is None) and not isinstance(update, types.UpdateChannelTooLong):
                baseline = pts - getattr(update, 'pts_count', 0)
                state.initial_pts = baseline if state.initial_pts is None else min(baseline, state.initial_pts)

        async with state.lock:
            if not self._watches_channel(channel):
                return False
            if not state.cursor_loaded:
                if state.recovery is not None and not state.recovery.done():
                    return False
                try:
                    with self._cursor_io(channel):
                        self._load_channel_pts(listener, channel, state)
                except (sqlite3.Error, OSError):
                    logger.exception('读取频道更新游标失败，将重试：监听=%s 来源=%s', self._listener_role, channel)
                    if state.initial_pts is not None:
                        self._start_channel_recovery(listener, channel, state)
                    return False
            if pts and pts <= state.stopped_through:
                return False
            cutoff = None
            initializing = state.pts is None and (state.bootstrap_since is not None or (
                state.recovery is not None and not state.recovery.done()
            ))
            if isinstance(update, types.UpdateChannelTooLong):
                if state.pts is None:
                    if initializing:
                        self._start_channel_recovery(listener, channel, state)
                        return False
                    if not pts:
                        logger.warning('频道差异通知缺少初始游标：监听=%s 来源=%s', self._listener_role, channel)
                        return
                    state.pts = pts  # Telegram supplies the initial cursor when none is known.
            elif pts is not None:
                count = getattr(update, 'pts_count', 0)
                first = state.pts is None and not initializing
                if first:
                    state.pts = pts - count
                contiguous = state.pts is not None and state.pts + count == pts
                try:
                    if (isinstance(update, types.UpdateNewChannelMessage)
                            and isinstance(update.message, types.Message) and update.message.post):
                        since, reason = self.post_boundary(channel)
                        if since is not None and update.message.date <= since:
                            cutoff = since
                    if pts in state.ahead or (state.pts is not None and state.pts + count > pts):
                        return cutoff is None
                    if first:
                        self._save_channel_pts(listener, channel, state, state.pts)
                    if cutoff is None:
                        applied = await self._handle_update(self._client, update, {}, chats)
                    else:
                        applied = await self._dispatch_message(EventKind.NEW_MESSAGE, update.message, chats,
                                                               bootstrap_since=cutoff, boundary_reason=reason)
                    if self._channel_updates.get((listener, channel)) is not state or not self._watches_channel(channel):
                        return False
                    if applied is not False:
                        if pts <= state.stopped_through:
                            return False
                        post_id = 0
                        if isinstance(update, types.UpdateNewChannelMessage) and isinstance(update.message, types.Message):
                            post_id = update.message.id
                        if contiguous:
                            self._save_channel_pts(listener, channel, state, pts, post_id)
                            return cutoff is None
                        # Keep live delivery moving without advancing a gap or an unfinished baseline.
                        if len(state.ahead) < 512:
                            state.ahead.add(pts)
                            if post_id:
                                state.ahead_posts[post_id] = pts
                except (sqlite3.Error, OSError, *FLOOD_WAIT):
                    logger.exception('处理频道实时更新失败：监听=%s 来源=%s pts=%s', self._listener_role, channel, pts)
                    self._start_channel_recovery(listener, channel, state)
                    return False
            else:
                return
            self._start_channel_recovery(listener, channel, state)
            return cutoff is None

    async def _admit_recovered_posts(self, peer, state, messages, chats, pts, stop_cursor, *, history_top=0,
                                     history_stop_id=0, history_stop_date=None, review_gap=False):
        channel = peer.channel_id
        groups = {}
        peer_id = types.PeerChannel(channel_id=channel)
        for message in messages:
            if isinstance(message, types.Message) and message.peer_id == peer_id and message.post:
                key = (message.grouped_id, 0 if message.grouped_id is not None else message.id)
                groups.setdefault(key, {})[message.id] = message
        handler = self._handlers.get(EventKind.RECOVERED_POST)
        dispatched = set()
        since, boundary_reason = self.post_boundary(channel, history_stop_date=history_stop_date)
        for group in sorted(groups.values(), key=min):
            if stop_cursor != state.stopped_through or not self._watches_channel(channel):
                break
            if since is not None and any(message.date < since for message in group.values()):
                continue
            grouped = any(message.grouped_id is not None for message in group.values())
            if not handler or ((history_top or not grouped) and all(mid in state.ahead_posts for mid in group)):
                continue
            event = MessageEvent(self, [group[mid] for mid in sorted(group)], chats)
            event.recovered = True
            event.history_top = history_top
            event.history_stop_id = history_stop_id
            event.source_peer = peer
            event.bootstrap_since = since
            event.boundary_reason = boundary_reason
            event.review_gap = review_gap
            if await handler(event) is False:
                raise OSError('补拉的新帖未持久化')
            if stop_cursor != state.stopped_through:
                break
            admitted = [message.id for message in event.messages]
            state.ahead_posts.update(dict.fromkeys(admitted, pts))
            dispatched.update(admitted)
        return len(groups), dispatched

    async def _recover_channel_history(self, channel, state, peer, after, top, pts, stop_cursor, *,
                                       stop_post_id=0, stop_date=None, review_gap=False):
        for start in range(after + 1, top + 1, _DIFFERENCE_LIMIT):
            async with self._difference_requests:
                if stop_cursor != state.stopped_through or not self._watches_channel(channel):
                    return False
                messages = await asyncio.wait_for(
                    self.get_messages(peer, ids=range(start, min(top + 1, start + _DIFFERENCE_LIMIT))), 15,
                )
                async with state.lock:
                    if stop_cursor != state.stopped_through or not self._watches_channel(channel):
                        return False
                    await self._admit_recovered_posts(
                        peer, state, [message.raw for message in messages if message is not None], {}, pts, stop_cursor,
                        history_top=top, history_stop_id=stop_post_id, history_stop_date=stop_date,
                        review_gap=review_gap,
                    )
        return True

    async def _channel_difference(self, channel, pts):
        return await asyncio.wait_for(self(functions.updates.GetChannelDifference(
            channel=channel, filter=types.ChannelMessagesFilterEmpty(), pts=pts, limit=_DIFFERENCE_LIMIT,
        )), 15)

    async def _first_channel_difference(self, peer_id, channel, state):
        full = await asyncio.wait_for(self(functions.channels.GetFullChannel(channel=channel)), 15)
        info = getattr(full, 'full_chat', None)
        pts = getattr(info, 'pts', None)
        if getattr(info, 'id', None) != peer_id.channel_id or type(pts) is not int or not 0 < pts < 2**31:
            raise ValueError('频道初始游标无效')
        state.through = max(state.through, pts)
        if state.pts is not None:  # A queue stop may have consumed this range while the RPC was pending.
            return state.pts, await self._channel_difference(channel, state.pts)

        since = state.bootstrap_since
        if since is None:
            cursor = min(pts, state.initial_pts) if state.initial_pts is not None else pts
            return cursor, await self._channel_difference(channel, cursor)

        # GetFullChannel may already include an update lost since activation. Seek
        # back to a known older post, widening the window on busy or quiet channels.
        span = _DIFFERENCE_LIMIT
        while True:
            cursor = max(1, pts - span)
            if state.initial_pts is not None:
                cursor = min(cursor, max(1, state.initial_pts))
            result = await self._channel_difference(channel, cursor)
            if (cursor <= state.stopped_through or cursor == 1 or isinstance(result, types.updates.ChannelDifferenceTooLong)
                    or any(isinstance(message, types.Message) and message.peer_id == peer_id and message.post
                           and message.date < since
                           for message in getattr(result, 'new_messages', ()))):
                return cursor, result
            span *= 2

    async def _history_start_at_date(self, peer, state, top, since, stop_cursor):
        for end in range(top, 0, -_DIFFERENCE_LIMIT):
            async with self._difference_requests:
                if stop_cursor != state.stopped_through or not self._watches_channel(peer.channel_id):
                    return None
                messages = await asyncio.wait_for(
                    self.get_messages(peer, ids=range(max(1, end - _DIFFERENCE_LIMIT + 1), end + 1)), 15,
                )
            for message in reversed(messages):
                if message is not None and message.post and message.raw.date < since:
                    return message.id
        return 0

    async def _recover_channel(self, listener, channel, state):
        delay = 1
        while self._watches_channel(channel):
            cursor = state.pts
            checked_at = int(datetime.now(timezone.utc).timestamp())
            try:
                if not state.cursor_loaded:
                    async with state.lock:
                        with self._cursor_io(channel):
                            self._load_channel_pts(listener, channel, state)
                async with self._difference_requests:
                    if not self._watches_channel(channel):
                        return
                    peer_id = types.PeerChannel(channel_id=channel)
                    peer = await asyncio.wait_for(self._watch_peer(channel), 15)
                    if not isinstance(peer, types.InputPeerChannel) or peer.channel_id != channel:
                        raise ValueError('频道实体不匹配')
                    input_channel = types.InputChannel(channel_id=channel, access_hash=peer.access_hash)
                    if state.pts is None:
                        cursor, result = await self._first_channel_difference(peer_id, input_channel, state)
                    else:
                        cursor = state.pts
                        result = await self._channel_difference(input_channel, cursor)
                top = 0
                if isinstance(result, types.updates.ChannelDifferenceTooLong):
                    if (not isinstance(result.dialog, types.Dialog) or result.dialog.peer != peer_id
                            or not 0 <= result.dialog.top_message < 2**31):
                        raise ValueError('频道快照的消息边界无效')
                    top, next_pts = result.dialog.top_message, result.dialog.pts
                    messages, edits, new_posts = result.messages, (), ()
                else:
                    next_pts = result.pts
                    new_posts = messages = getattr(result, 'new_messages', ())
                    edits = getattr(result, 'other_updates', ())
                if next_pts is None or next_pts < cursor:
                    raise ValueError('频道差异回传的游标无效')
                async with state.lock:
                    if not self._watches_channel(channel):
                        return
                    if cursor < state.stopped_through:
                        continue
                    stop_cursor, after = state.stopped_through, state.post_id
                    since = state.bootstrap_since
                    state.through = max(state.through, next_pts)
                if top > after:
                    stop_post_id, stop_date = 0, self._recovery_stop_date(channel)
                    if listener is not None and stop_cursor:
                        with self._cursor_io(channel):
                            _, stop_post_id, observed_stop_date = self._update_journal.channel_stop_boundary(channel)
                        if stop_post_id:
                            after = max(after, stop_post_id)
                        elif observed_stop_date is not None:
                            stop_date = max(stop_date or 0, observed_stop_date)
                    history_since, _ = self.post_boundary(channel, history_stop_date=stop_date)
                    if not after and history_since is not None:
                        after = await self._history_start_at_date(peer, state, top, history_since, stop_cursor)
                        if after is None:
                            continue
                    review_gap = not after and history_since is None and self._listener_role in ('tdl', 'automatic')
                    if after or history_since is not None or review_gap:
                        logger.info('补扫频道历史：监听=%s 来源=%s 消息=%s→%s', self._listener_role, channel, after, top)
                        if not await self._recover_channel_history(channel, state, peer, after, top, next_pts, stop_cursor,
                                                                   stop_post_id=stop_post_id, stop_date=stop_date,
                                                                   review_gap=review_gap):
                            continue
                    else:
                        logger.warning('频道差异已超出保留范围且没有旧帖边界，需核对历史：监听=%s 来源=%s 最新消息=%s',
                                       self._listener_role, channel, top)
                async with state.lock:
                    if not self._watches_channel(channel):
                        return
                    if stop_cursor != state.stopped_through:
                        continue
                    before = state.pts or 0
                    chats = {chat.id: chat for chat in getattr(result, 'chats', ())}
                    group_count, dispatched = await self._admit_recovered_posts(
                        peer, state, new_posts, chats, next_pts, stop_cursor,
                    )
                    candidates = {msg.id: msg for msg in messages
                                  if isinstance(msg, types.Message) and msg.edit_date and msg.peer_id == peer_id
                                  and (since is None or msg.edit_date > since)
                                  and msg.id not in dispatched and (not top or msg.id not in state.ahead_posts)}
                    for edit in edits:
                        if isinstance(edit, types.UpdateEditChannelMessage) and channel_update_id(edit) == channel:
                            if edit.pts <= before or edit.pts in state.ahead:
                                candidates.pop(edit.message.id, None)
                            elif (isinstance(edit.message, types.Message)
                                  and (since is None or (edit.message.edit_date or 0) > since)):
                                candidates[edit.message.id] = edit.message
                    for message in candidates.values():
                        if stop_cursor != state.stopped_through:
                            break
                        if await self._dispatch_message(EventKind.EDITED_MESSAGE, message, chats, recovered=True,
                                                        bootstrap_since=since) is False:
                            raise OSError('补拉的编辑未持久化')
                    if stop_cursor != state.stopped_through:
                        continue
                    caught_up = result.final and max(before, next_pts) >= state.through
                    finish_bootstrap = caught_up and since is not None
                    if next_pts >= before or finish_bootstrap:
                        self._save_channel_pts(listener, channel, state, next_pts, top, finish_bootstrap=finish_bootstrap)
                        state.initial_pts = None
                    if caught_up:
                        state.caught_up = True
                        state.checked_at = checked_at
                        logger.info('已补拉频道差异：监听=%s 来源=%s pts=%s→%s 新帖组=%s 编辑=%s',
                                    self._listener_role, channel, cursor, state.pts, group_count, len(candidates))
                        state.recovery = None
                        if self.cursor_status:
                            self.cursor_status(channel, None)
                        return
                    if state.pts > before:
                        delay = 1
                        continue
            except FLOOD_WAIT as exc:
                logger.warning('频道补拉遇到限流：监听=%s 来源=%s pts=%s 等待=%s 秒',
                               self._listener_role, channel, cursor, exc.seconds)
                await asyncio.sleep(max(1, exc.seconds))
                continue
            except (sqlite3.Error, OSError, ValueError, errors.RPCError) as exc:
                logger.warning('频道补拉待重试：监听=%s 来源=%s pts=%s 异常=%s',
                               self._listener_role, channel, cursor, type(exc).__name__)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

    def on(self, kind):
        def register(handler):
            self._handlers[kind] = handler
            return handler
        return register

    async def _handle_update(self, _client, update, _users, chats):
        if isinstance(update, _CALLBACKS):
            handler = self._handlers.get(EventKind.CALLBACK)
            if handler:
                await handler(CallbackEvent(self, update))
            return
        if isinstance(update, _NEW_MESSAGES):
            kind = EventKind.NEW_MESSAGE
        elif isinstance(update, _EDITED_MESSAGES):
            kind = EventKind.EDITED_MESSAGE
        else:
            return
        return await self._dispatch_message(kind, update.message, chats)

    async def _dispatch_message(self, kind, message, chats, *, recovered=False, bootstrap_since=None,
                                boundary_reason='bootstrap'):
        handler = self._handlers.get(kind)
        if handler and isinstance(message, types.Message):
            if isinstance(message.peer_id, types.PeerChannel) and (kind == EventKind.EDITED_MESSAGE or message.edit_date):
                # An edited snapshot can also arrive as a new-message update.
                # Consume the PTS without replaying an edit from before the stop.
                stopped_at = self._recovery_stop_date(message.peer_id.channel_id)
                if stopped_at is not None and (message.edit_date or 0) < stopped_at:
                    return True
            event = MessageEvent(self, [message], chats)
            event.recovered = recovered
            event.bootstrap_since = bootstrap_since
            event.boundary_reason = boundary_reason
            return await handler(event)

    def _handle_update_batch(self, updates, chats):
        if EventKind.ALBUM not in self._handlers:
            return
        now = asyncio.get_running_loop().time()
        for key, album in list(self._albums.items()):
            if album.task is None and album.expires_at <= now:
                del self._albums[key]
        chats_by_id = {chat.id: chat for chat in chats}
        for update in updates:
            if not isinstance(update, types.UpdateNewChannelMessage):
                continue
            message = update.message
            if (not isinstance(message, types.Message) or not isinstance(message.peer_id, types.PeerChannel)
                    or message.grouped_id is None or not message.post):
                continue
            channel = message.peer_id.channel_id
            listener = self.channel_listener
            state = self._channel_updates.get((listener, channel))
            if self._watch_channel is not None:
                if not self._watches_channel(channel) or state is None or not state.cursor_loaded:
                    continue  # Only aggregate watched updates whose durable cursor is available.
            if update.pts and state and update.pts <= state.stopped_through:
                continue
            key = channel, message.grouped_id
            album = self._albums.setdefault(key, _PendingAlbum())
            if message.id in album.messages:
                continue
            album.messages[message.id] = message
            album.expires_at = now + _ALBUM_RETENTION_SECONDS
            if channel in chats_by_id:
                album.chats[channel] = chats_by_id[channel]
            # Telegram can send members in separate containers. Preserve the old
            # quiet window; the queue still verifies the exact source membership.
            if album.task is not None:
                album.task.cancel()
            album.task = asyncio.create_task(self._emit_album(key))
            self._album_tasks.add(album.task)
            album.task.add_done_callback(self._album_tasks.discard)

    async def _emit_album(self, key):
        await asyncio.sleep(_ALBUM_QUIET_SECONDS)
        # Keep the observed members after the first quiet window. A late update
        # can then publish a larger snapshot for the same queued album.
        album = self._albums[key]
        album.task = None
        if len(album.messages) < 2:
            return
        messages = [album.messages[mid] for mid in sorted(album.messages)]
        try:
            await self._handlers[EventKind.ALBUM](MessageEvent(self, messages, album.chats))
        except Exception:
            logger.exception('处理频道相册更新失败')

    def is_connected(self):
        return self._client.is_connected

    async def start(self, *, bot_token):
        self._closing = False
        self._startup_since = int(datetime.now(timezone.utc).timestamp())
        self._client.bot_token = bot_token
        await self._client.start()

    async def connect(self):
        self._closing = False
        self._startup_since = int(datetime.now(timezone.utc).timestamp())
        if not await self._client.connect():
            self._client.me = None
            return False
        await self(functions.updates.GetState())
        self._client.me = await self._client.get_me()
        if self._client.me is not None and not self._client.me.is_bot:
            await self._client.initialize()
        return True

    async def disconnect(self):
        await self._stop_channel_monitor()
        try:
            if self._client.is_initialized:
                await self._client.terminate(clear_handlers=False)
            if self._client.is_connected:
                await self._client.disconnect()
            elif self._client.storage._conn is not None:
                # A failed connect can leave the storage open before is_connected is set.
                await self._client.storage.close()
        finally:
            tasks = tuple(self._album_tasks)
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self._albums.clear()

    async def _stop_channel_monitor(self):
        self._closing = True
        await self.pause_channel_updates()

    async def pause_channel_updates(self):
        # Keep the user session available for manual work while the other listener runs.
        self._startup_since = None
        self._albums.clear()
        recoveries = list(self._album_tasks)
        recoveries.extend(state.recovery for state in self._channel_updates.values() if state.recovery is not None)
        if self._cursor_restore is not None:
            recoveries.append(self._cursor_restore)
            self._cursor_restore = None
        for task in recoveries:
            task.cancel()
        await asyncio.gather(*recoveries, return_exceptions=True)
        self._channel_updates.clear()

    async def run_until_disconnected(self):
        # Kurigram reconnects internally. Only report a disconnect after its
        # primary session has stayed down across the reconnect grace period.
        connection = getattr(self._client.session, 'connection', None)
        loop = asyncio.get_running_loop()
        recheck_at = loop.time() + _CHANNEL_RECHECK_SECONDS
        while self._client.is_connected:
            session = self._client.session
            reconnected = False
            if session is not None and not session.is_started.is_set():
                try:
                    await asyncio.wait_for(session.is_started.wait(), timeout=30)
                except TimeoutError:
                    return
                reconnected = True
            current = getattr(self._client.session, 'connection', None)
            if reconnected or (connection is not None and current is not connection) or loop.time() >= recheck_at:
                self.resume_channel_updates()
                recheck_at = loop.time() + _CHANNEL_RECHECK_SECONDS
            connection = current
            await asyncio.sleep(1)

    @property
    def disconnected(self):
        return self.run_until_disconnected()

    async def get_me(self):
        return self._client.me or await self._client.get_me()

    @property
    def account_id(self):
        return getattr(self._client.me, 'id', None)

    async def __call__(self, request):
        # The queue owns retry policy. Kurigram treats retries=0 as its default.
        return await self._client.invoke(request, retries=1, sleep_threshold=0, retry_delay=0)

    async def get_input_entity(self, peer):
        if isinstance(peer, base.InputPeer):
            return peer
        if isinstance(peer, base.Peer):
            peer = utils.get_peer_id(peer)
        try:
            resolved = await self._client.resolve_peer(peer)
        except (errors.PeerIdInvalid, errors.ChannelInvalid) as exc:
            raise ValueError('无法解析 Telegram 会话') from exc
        if resolved is None:
            raise ValueError('无法解析 Telegram 会话')
        return resolved

    async def iter_dialogs(self):
        async for dialog in self._client.get_dialogs():
            yield dialog.chat.id

    async def get_entity(self, peer):
        peer = await self.get_input_entity(peer)
        if not isinstance(peer, types.InputPeerChannel):
            return None
        result = await self(functions.channels.GetChannels(id=[
            types.InputChannel(channel_id=peer.channel_id, access_hash=peer.access_hash),
        ]))
        return next((chat for chat in result.chats if chat.id == peer.channel_id), None)

    async def get_messages(self, peer, *, ids):
        peer = await self.get_input_entity(peer)
        chat_id = utils.get_peer_id(peer)
        single = isinstance(ids, int)
        requested = [ids] if single else list(ids)
        found = {}
        for offset in range(0, len(requested), 100):
            batch = [types.InputMessageID(id=mid) for mid in requested[offset:offset + 100]]
            if isinstance(peer, types.InputPeerChannel):
                channel = types.InputChannel(channel_id=peer.channel_id, access_hash=peer.access_hash)
                result = await self(functions.channels.GetMessages(channel=channel, id=batch))
            else:
                result = await self(functions.messages.GetMessages(id=batch))
            chats = {chat.id: chat for chat in getattr(result, 'chats', ())}
            for msg in result.messages:
                if isinstance(msg, types.Message) and utils.get_peer_id(msg.peer_id) == chat_id:
                    found[msg.id] = RelayMessage(self, msg, chat=chats.get(utils.get_raw_peer_id(msg.peer_id)))
        return found.get(ids) if single else [found.get(mid) for mid in requested]

    async def send_message(self, chat, text, *, buttons=None, parse_mode=None, link_preview=True, reply_to=None):
        peer = await self.get_input_entity(chat)
        if parse_mode is not None:
            parsed = await self._client.parser.parse(text, enums.ParseMode(parse_mode))
        else:
            parsed = {'message': text}
        random_id = self._client.rnd_id()
        result = await self(functions.messages.SendMessage(
            peer=peer, random_id=random_id, no_webpage=not link_preview,
            reply_to=types.InputReplyToMessage(reply_to_msg_id=reply_to) if reply_to is not None else None,
            reply_markup=reply_markup(buttons) if buttons is not None else None,
            **parsed,
        ))
        if isinstance(result, types.UpdateShortSentMessage):
            return RelayMessage(self, result, chat_id=utils.get_peer_id(peer))
        updates = getattr(result, 'updates', ())
        target = next((u.id for u in updates if isinstance(u, types.UpdateMessageID) and u.random_id == random_id), None)
        candidates = [u.message for u in updates if isinstance(u, _NEW_MESSAGES)
                      and isinstance(u.message, types.Message) and u.message.out
                      and utils.get_peer_id(u.message.peer_id) == utils.get_peer_id(peer)
                      and (target is None or u.message.id == target)]
        if len(candidates) == 1:
            return RelayMessage(self, candidates[0])
        if target is not None and (message := await self.get_messages(peer, ids=target)) is not None:
            return message
        raise RuntimeError('Telegram 未返回管理消息的 ID')

    async def edit_message(self, chat, mid, text, *, buttons=_UNCHANGED, parse_mode=None, link_preview=True,
                           file=None, formatting_entities=None):
        peer = await self.get_input_entity(chat)
        if parse_mode is not None and formatting_entities is None:
            parsed = await self._client.parser.parse(text, enums.ParseMode(parse_mode))
        else:
            parsed = {'message': text, 'entities': formatting_entities}
        await self(functions.messages.EditMessage(
            peer=peer, id=mid, media=file, no_webpage=not link_preview,
            reply_markup=None if buttons is _UNCHANGED else reply_markup(buttons), **parsed,
        ))

    async def delete_messages(self, chat, mids):
        await self._client.delete_messages(chat, mids)

    async def upload_file(self, path):
        result = await self._client.save_file(path)
        if result is None:
            raise ValueError('Telegram 未返回已上传的文件')
        result.name = Path(path).name
        return result
