"""TDL source transport for the persistent automatic relay queue."""

import asyncio
import json
import logging
import os
import shutil
import sqlite3
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from pyrogram import errors, utils
from pyrogram.raw import functions, types

import accounts
from telegram_client import RelayClient, RelayMessage


logger = logging.getLogger(__name__)


class TDLMonitor(RelayClient):
    def __init__(self, bot, data):
        self._init_channel_monitor()
        self.bot = bot
        self.data = data
        self.session = accounts.tdl_home(data) / ".tdl" / "data" / "default"
        self.process = None
        self._actor = None
        self.pending = {}
        self.serial = 0

    @property
    def account_id(self):
        return self._actor

    def is_connected(self):
        return self._actor is not None and self.process is not None and self.process.returncode is None

    def watched_sources(self):
        return tuple(self._watch_sources())

    def resume_channel_updates(self, *, since=None):
        if since is not None:
            for source in self.watched_sources():
                if self.bot.strict_pairs:
                    configured = self.bot.channel_pairs[source][2]
                else:
                    configured = max(self.bot.legacy_resumed_at, self.bot.legacy_source_since.get(source, 0))
                listener = self.channel_listener if self._listener_role == 'automatic' else 'tdl:pending'
                with self._cursor_io(source, initializing=True):
                    self._update_journal.begin_channel_bootstrap(listener, source, min(since, configured or since))
        super().resume_channel_updates(since=since)

    def cancel_channel_updates(self, stops):
        for state in self._channel_updates.values():
            state.caught_up = False
            if state.recovery is not None:
                state.recovery.cancel()
                state.recovery = None
        super().cancel_channel_updates(stops)

    def _recovery_stop_date(self, channel):
        with self._cursor_io(channel):
            return self._update_journal.tdl_stop_date(channel)

    async def _recover_channel_history(self, channel, state, peer, after, top, pts, stop_cursor, *,
                                       stop_post_id=0, stop_date=None, review_gap=False):
        if not review_gap:
            return await super()._recover_channel_history(
                channel, state, peer, after, top, pts, stop_cursor,
                stop_post_id=stop_post_id, stop_date=stop_date,
            )
        # With no known post ID, paginate available history rather than probing every numeric ID.
        offset = top + 1 if top < 2**31 - 1 else 0
        source = types.PeerChannel(channel_id=channel)
        while True:
            async with self._difference_requests:
                if stop_cursor != state.stopped_through or not self._watches_channel(channel):
                    return False
                page = await self._query("history", channel, offset=offset)
            async with state.lock:
                if stop_cursor != state.stopped_through or not self._watches_channel(channel):
                    return False
                messages = [self._message(source, row) for row in page.get("messages") or ()
                            if row["id"] <= top]
                await self._admit_recovered_posts(
                    peer, state, messages, {}, pts, stop_cursor, history_top=top, review_gap=True,
                )
            next_offset = page.get("next", 0)
            if not next_offset:
                return True
            if offset and next_offset >= offset:
                raise OSError("TDL history cursor did not advance")
            offset = next_offset

    async def run(self):
        started_at = int(time.time())
        while True:
            try:
                self.resume_channel_updates(since=started_at)
                self.session.stat()
                with TemporaryDirectory(prefix="tdl-listener-", dir=self.data) as home:
                    session = Path(home) / ".tdl" / "data" / "default"
                    session.parent.mkdir(mode=0o700, parents=True)
                    # TDL steps and the WebUI's atomic session replacement share this lock.
                    async with self.bot.tdl_queue.slot('监听会话初始化', listener=True):
                        shutil.copyfile(self.session, session)
                        source = self.session.stat()
                    await self._serve(home, source)
            except (OSError, ValueError, sqlite3.Error) as exc:
                logger.warning("[TDL 监听] 等待 TDL 用户会话或重连（%s）", type(exc).__name__)
            await asyncio.sleep(5)

    async def _serve(self, home, source):
        spawn = asyncio.create_task(asyncio.create_subprocess_exec(
            self.bot.tdl.tdl_path, "--reconnect-timeout", "0", "relay-listen",
            env={**os.environ, "HOME": home}, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        ))
        try:
            self.process = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            try:
                self.process = await spawn
            except OSError:
                pass
            else:
                await self._close_process()
            raise
        reader = asyncio.create_task(self._read(self.process.stdout))
        try:
            while not reader.done():
                try:
                    await asyncio.wait_for(asyncio.shield(reader), 5)
                except TimeoutError:
                    current = self.session.stat()
                    if (current.st_dev, current.st_ino) != (source.st_dev, source.st_ino):
                        return  # The WebUI replaced the authoritative session.
                    self.resume_channel_updates()
        finally:
            await self._stop_channel_monitor()
            self._actor = None
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
            for result in self.pending.values():
                if not result.done():
                    result.set_exception(OSError("TDL listener disconnected"))
            await self._close_process()

    async def _close_process(self):
        process, self.process = self.process, None
        process.stdin.close()
        try:
            await asyncio.wait_for(process.wait(), 8)
        except TimeoutError:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()

    async def _read(self, stream):
        async for line in stream:
            message = json.loads(line)
            if "ready" in message:
                self._actor = int(message["ready"])
                self._closing = False
                with self._cursor_io(initializing=True):
                    self._update_journal.seed_tdl_channel_cursors(self.channel_listener)
                self.resume_channel_updates()
                logger.info("[TDL 监听] TDL 会话已就绪")
            elif "wake" in message:
                source = message["wake"]
                if not source:
                    self.resume_channel_updates()
                elif self._watches_channel(source):
                    listener = self.channel_listener
                    if state := self._channel_updates.get((listener, source)):
                        self._start_channel_recovery(listener, source, state)
                    else:
                        self.resume_channel_updates()
            elif (request := self.pending.get(message.get("serial"))) is not None and not request.done():
                request.set_result(message)
        raise OSError("TDL listener closed its output")

    async def _query(self, operation, source, **fields):
        if not self.is_connected():
            raise OSError("TDL listener is offline")
        self.serial += 1
        serial = self.serial
        future = self.pending[serial] = asyncio.get_running_loop().create_future()
        try:
            line = json.dumps(dict(serial=serial, operation=operation, source=source, **fields))
            self.process.stdin.write((line + "\n").encode("ascii"))
            await self.process.stdin.drain()
            reply = await asyncio.wait_for(future, 15)
        finally:
            self.pending.pop(serial, None)
            if not future.done():
                future.cancel()
        if "result" not in reply:
            if seconds := reply.get("retry"):
                raise errors.FloodWait(seconds)
            raise OSError("TDL source query failed")
        return reply["result"]

    async def get_input_entity(self, peer):
        # Access hashes stay in the TDL process. The cursor engine only needs the channel ID.
        channel = peer.channel_id
        return types.InputPeerChannel(channel_id=channel, access_hash=0)

    @staticmethod
    def _message(peer, metadata):
        return types.Message(
            id=metadata["id"], peer_id=peer, post=True, date=metadata["date"], message="",
            grouped_id=metadata.get("group"), edit_date=metadata.get("edited"),
        )

    async def __call__(self, request):
        source = request.channel.channel_id
        if isinstance(request, functions.channels.GetFullChannel):
            result = await self._query("baseline", source)
            return SimpleNamespace(full_chat=SimpleNamespace(id=source, pts=result["pts"]))
        if not isinstance(request, functions.updates.GetChannelDifference):
            raise ValueError("unsupported TDL listener request")
        result = await self._query("difference", source, pts=request.pts)
        peer = types.PeerChannel(channel_id=source)
        rows = result.get("messages") or ()
        if "top" in result:
            dialog = types.Dialog(
                peer=peer, top_message=result["top"], pts=result["pts"], read_inbox_max_id=0,
                read_outbox_max_id=0, unread_count=0, unread_mentions_count=0,
                unread_reactions_count=0, unread_poll_votes_count=0, notify_settings=None,
            )
            return types.updates.ChannelDifferenceTooLong(
                dialog=dialog, messages=[self._message(peer, row) for row in rows], chats=[], users=[],
                final=result["final"],
            )
        fresh, edits = [], []
        for row in rows:
            message = self._message(peer, row)
            if pts := row.get("edit_pts"):
                edits.append(types.UpdateEditChannelMessage(message=message, pts=pts, pts_count=0))
            else:
                fresh.append(message)
        return types.updates.ChannelDifference(
            pts=result["pts"], new_messages=fresh, other_updates=edits, chats=[], users=[], final=result["final"],
        )

    async def get_messages(self, peer, *, ids):
        single = isinstance(ids, int)
        ids = [ids] if single else list(ids)
        source = types.PeerChannel(channel_id=peer.channel_id)
        chat_id = utils.get_peer_id(source)
        messages = {}
        for start in range(0, len(ids), 100):
            result = await self._query("messages", peer.channel_id, ids=ids[start:start+100])
            messages.update({row["id"]: RelayMessage(self, self._message(source, row), chat_id=chat_id)
                             for row in result.get("messages") or ()})
        return messages.get(ids[0]) if single else [messages.get(mid) for mid in ids]
