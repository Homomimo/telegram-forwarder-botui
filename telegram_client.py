"""Kurigram transport for the relay's account, message and callback operations."""

import asyncio
import logging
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


class EventKind(Enum):
    NEW_MESSAGE = auto()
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
        await super().handle_updates(updates)
        # Kurigram dispatches the container one update at a time. Capture the
        # observed members before the application handlers process them.
        if isinstance(updates, (types.Updates, types.UpdatesCombined)):
            self.on_update_batch(updates.updates, updates.chats)
        elif isinstance(updates, types.UpdateShort):
            self.on_update_batch([updates.update], [])


@dataclass
class _PendingAlbum:
    messages: dict[int, types.Message] = field(default_factory=dict)
    chats: dict = field(default_factory=dict)
    task: asyncio.Task | None = None


class RelayClient:
    def __init__(self, name, api_id, api_hash, *, session_string=None, workdir=None):
        self._client = _UpdateClient(
            name, api_id=api_id, api_hash=api_hash, session_string=session_string,
            in_memory=workdir is None, workdir=workdir or '.', workers=1,
            skip_updates=True, sleep_threshold=0,
        )
        self._client.on_update_batch = self._handle_update_batch
        # These handlers consume raw TL messages. Avoid the dispatcher's preceding
        # high-level parse, which can perform reply lookups and drop the raw event on failure.
        for update_type in (*_NEW_MESSAGES, *_EDITED_MESSAGES, *_CALLBACKS):
            self._client.dispatcher.update_parsers.pop(update_type, None)
        self._client.add_handler(RawUpdateHandler(self._handle_update))
        self._handlers = {}
        self._albums: dict[tuple[int, int], _PendingAlbum] = {}
        self._album_tasks: set[asyncio.Task] = set()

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
        handler = self._handlers.get(kind)
        if handler and isinstance(update.message, types.Message):
            await handler(MessageEvent(self, [update.message], chats))

    def _handle_update_batch(self, updates, chats):
        if EventKind.ALBUM not in self._handlers:
            return
        chats_by_id = {chat.id: chat for chat in chats}
        for update in updates:
            if not isinstance(update, types.UpdateNewChannelMessage):
                continue
            message = update.message
            if (not isinstance(message, types.Message) or not isinstance(message.peer_id, types.PeerChannel)
                    or message.grouped_id is None or not message.post):
                continue
            channel = message.peer_id.channel_id
            key = channel, message.grouped_id
            album = self._albums.setdefault(key, _PendingAlbum())
            album.messages[message.id] = message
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
        album = self._albums.pop(key)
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
        self._client.bot_token = bot_token
        await self._client.start()

    async def connect(self):
        if not await self._client.connect():
            self._client.me = None
            return False
        await self(functions.updates.GetState())
        self._client.me = await self._client.get_me()
        if self._client.me is not None and not self._client.me.is_bot:
            await self._client.initialize()
        return True

    async def disconnect(self):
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

    async def run_until_disconnected(self):
        # Kurigram reconnects internally. Only report a disconnect after its
        # primary session has stayed down across the reconnect grace period.
        while self._client.is_connected:
            session = self._client.session
            if session is not None and not session.is_started.is_set():
                try:
                    await asyncio.wait_for(session.is_started.wait(), timeout=30)
                except TimeoutError:
                    return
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
