"""Offline boundary checks for admission, recovery, receipts, and operations."""
import asyncio
import contextlib
import io
import json
import os
import runpy
import sqlite3
import sys
import tempfile
from datetime import datetime, timezone
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from bot_fixture import FakeClient, MonitorHarness, SOURCE, TARGET, app, source
from forward_records import history_list, history_detail
from monitor_clone import read_members
from telegram_client import Button, EventKind, RelayClient


class KurigramTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_raw_dispatch_coalesces_split_album_and_preserves_callback_sender(self):
        client = RelayClient('offline', 1, 'a' * 32)
        sdk = client._client
        await sdk.storage.open()
        self.addAsyncCleanup(sdk.storage.close)
        await sdk.dispatcher.start()
        self.addAsyncCleanup(sdk.dispatcher.stop)
        new_message, album, callback = AsyncMock(), AsyncMock(), AsyncMock()
        client.on(EventKind.NEW_MESSAGE)(new_message)
        client.on(EventKind.ALBUM)(album)
        client.on(EventKind.CALLBACK)(callback)
        callback_received, album_received = asyncio.Event(), asyncio.Event()
        callback.side_effect = lambda _: callback_received.set()
        album.side_effect = lambda _: album_received.set()
        peer = app.types.PeerChannel(channel_id=SOURCE)
        members = [app.types.UpdateNewChannelMessage(
            message=app.types.Message(id=mid, peer_id=peer, post=True, date=1,
                                      message='caption', grouped_id=123),
            pts=index, pts_count=1,
        ) for index, mid in enumerate((18, 15), 1)]
        query = app.types.UpdateBotCallbackQuery(
            query_id=9, user_id=61, peer=app.types.PeerUser(user_id=61),
            msg_id=70, chat_instance=1, data=b'panel:1',
        )
        await sdk.handle_updates(app.types.Updates(
            updates=[members[0]], users=[], chats=[], date=1, seq=1,
        ))
        await asyncio.gather(*client._album_tasks)
        album.assert_not_awaited()
        await sdk.handle_updates(app.types.Updates(
            updates=[members[1], query], users=[], chats=[], date=1, seq=2,
        ))
        await asyncio.wait_for(callback_received.wait(), 2)
        await asyncio.wait_for(album_received.wait(), 2)
        self.assertEqual([call.args[0].message.id for call in new_message.await_args_list], [18, 15])
        observed = album.await_args.args[0].messages
        self.assertEqual([message.id for message in observed], [15, 18])
        self.assertEqual([message.raw_text for message in observed], ['caption', 'caption'])
        event = callback.await_args.args[0]
        self.assertEqual((event.sender_id, event.chat_id, event.message_id, event.data), (61, 61, 70, b'panel:1'))

    async def test_raw_management_and_publish_preserve_markup_and_caller_nonce(self):
        client = RelayClient('offline', 1, 'a' * 32)
        sdk = client._client
        sdk.resolve_peer = AsyncMock(return_value=app.types.InputPeerUser(user_id=61, access_hash=1))
        acknowledgement = app.types.UpdateShortSentMessage(id=70, pts=1, pts_count=1, date=1, out=True)
        sdk.invoke = AsyncMock(return_value=acknowledgement)
        status = await client.send_message(61, 'status', buttons=[[Button.inline('确认', b'panel:1')]], reply_to=69)
        send = sdk.invoke.await_args.args[0]
        self.assertEqual((status.id, status.chat_id, send.reply_to.reply_to_msg_id), (70, 61, 69))
        self.assertEqual(send.reply_markup.rows[0].buttons[0].type.data, b'panel:1')
        self.assertTrue(send.write())
        await status.edit('updated')
        self.assertIsNone(sdk.invoke.await_args.args[0].reply_markup)
        source = app.types.InputPeerChannel(channel_id=SOURCE, access_hash=1)
        target = app.types.InputPeerChannel(channel_id=TARGET, access_hash=2)
        request = app.functions.messages.ForwardMessages(
            from_peer=source, to_peer=target, id=[15, 18], random_id=[200, 201], drop_author=True,
        )
        sdk.invoke.return_value = NS(updates=[
            app.types.UpdateMessageID(id=405, random_id=201),
            app.types.UpdateMessageID(id=401, random_id=200),
        ])
        result = await client(request)
        sdk.invoke.assert_awaited_with(request, retries=1, sleep_threshold=0, retry_delay=0)
        self.assertTrue(request.write())
        self.assertEqual(app.receipt_pairs(result, {15: 200, 18: 201}), {15: 401, 18: 405})


class LiveEditTransportTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.transport = RelayClient('offline-live-edit', 1, 'a' * 32)
        self.sdk = self.transport._client
        await self.sdk.storage.open()
        self.addAsyncCleanup(self.sdk.storage.close)
        await self.sdk.dispatcher.start()
        self.addAsyncCleanup(self.sdk.dispatcher.stop)
        self.sdk.is_connected = True
        self.sdk.me = NS(id=201)
        self.sdk.disconnect = AsyncMock()
        self.bot.user_client = self.transport
        self.bot.user_monitor_running = True
        self.bot.register_monitor_events(self.transport)
        self.journal = self.bot.task_queue.journal
        self.listener = 'user:201'
        self.source_peer = app.types.PeerChannel(channel_id=SOURCE)

    async def asyncTearDown(self):
        self.bot.user_client = None
        await self.transport.disconnect()
        await super().asyncTearDown()

    def message(self, mid, body, *, edited=False):
        return app.types.Message(id=mid, peer_id=self.source_peer, post=True, message=body, date=40,
                                 edit_date=42 if edited else None)

    def edit(self, mid, body, pts):
        return app.types.UpdateEditChannelMessage(message=self.message(mid, body, edited=True), pts=pts, pts_count=1)

    async def feed(self, *updates):
        await self.sdk.handle_updates(app.types.Updates(updates=list(updates), users=[], chats=[], date=45, seq=1))

    def expired_difference(self, pts, top, *messages):
        raw = app.types
        return raw.updates.ChannelDifferenceTooLong(
            dialog=raw.Dialog(peer=self.source_peer, top_message=top, pts=pts, read_inbox_max_id=0,
                              read_outbox_max_id=0, unread_count=0, unread_mentions_count=0,
                              unread_reactions_count=0, unread_poll_votes_count=0,
                              notify_settings=raw.PeerNotifySettings()),
            messages=list(messages), chats=[], users=[], final=True,
        )

    async def test_live_fragment_finishes_an_album_started_by_difference_recovery(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        album = [self.message(mid, 'album member') for mid in (8, 9)]
        for member in album:
            member.grouped_id = 60

        @self.transport.on(EventKind.NEW_MESSAGE)
        async def receive(event):
            return await self.bot.enqueue_monitor_post(event, event.messages, album_member=True)

        self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifference(
            pts=41, new_messages=album[:1], other_updates=[], users=[], chats=[], final=True,
        ))
        with patch.object(app, 'MONITOR_ALBUM_WAIT', 0):
            self.transport.resume_channel_updates()
            await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
            await self.feed(raw.UpdateNewChannelMessage(message=album[1], pts=42, pts_count=1))
            await asyncio.gather(*self.transport._album_tasks)
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 42)
        self.bot.user_monitor_running = False
        self.bot.client.get_messages.return_value = self.event(8, 9, album=60).messages
        while not self.bot.task_queue.queue.empty():
            await self.process()
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [8, 9])

    async def test_restart_verifies_old_waiting_album_even_if_the_difference_is_empty(self):
        raw = app.types
        queue = self.bot.task_queue
        album = self.event(8, 9, album=60)
        with patch.object(app, 'MONITOR_ALBUM_WAIT', 900):
            await self.bot.enqueue_monitor_post(album, album.messages, album_member=True)
        job, _, fields = self.journal.restore()[0]
        self.assertIsNone(fields['album_event_ids'])
        with self.journal.open() as db:
            db.execute("UPDATE jobs SET state='wait_album' WHERE id=?", (job,))
        self.journal.save_channel_pts(self.listener, SOURCE, 42, 9)
        await queue.stop()
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifferenceEmpty(pts=42, final=True))
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        queue._restore()
        self.bot.user_monitor_running = False
        self.bot.client.get_messages.return_value = album.messages
        task = await self.process()
        self.assertEqual((task.job_id, task.status), (job, app.TaskStatus.COMPLETED))
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [8, 9])

    async def test_album_read_cannot_send_a_snapshot_superseded_by_a_live_member(self):
        queue = self.bot.task_queue
        self.bot.user_monitor_running = False
        first = self.event(8, 9, album=60)
        last = self.event(10, album=60)
        reading, release = asyncio.Event(), asyncio.Event()

        async def read(*args, **kwargs):
            reading.set()
            await release.wait()
            return first.messages

        self.bot.client.get_messages.side_effect = read
        with patch.object(app, 'MONITOR_ALBUM_WAIT', 0):
            await self.bot.enqueue_monitor_post(first, first.messages, album_member=True)
            await asyncio.wait_for(queue.queue.available.wait(), 2)
            worker = asyncio.create_task(self.process())
            try:
                await asyncio.wait_for(reading.wait(), 2)
                await self.bot.enqueue_monitor_post(last, last.messages, album_member=True)
                self.assertIn([10], [row['message_ids'] for _, _, row in self.journal.restore()])
            finally:
                release.set()
                first_task = await asyncio.wait_for(worker, 2)
        self.assertEqual(first_task.status, app.TaskStatus.PENDING)
        self.bot.client.forward.assert_not_awaited()

        self.bot.client.get_messages.side_effect = None
        self.bot.client.get_messages.return_value = first.messages + last.messages
        await asyncio.wait_for(queue.queue.available.wait(), 2)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        timer, retry = queue._retry_timers.popitem()
        timer.cancel()
        queue.queue.put_nowait(retry)
        await self.process()
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [8, 9, 10])

    async def restore_waiting_album(self):
        queue = self.bot.task_queue
        album = self.event(8, 9, album=60)
        with patch.object(app, 'MONITOR_ALBUM_WAIT', 900):
            await self.bot.enqueue_monitor_post(album, album.messages, album_member=True)
        (task, _), = queue._albums.values()
        task.retries = 2
        self.journal.save(task, 'wait_album')
        await queue.stop()
        queue._restore()
        self.bot.user_monitor_running = False
        return task, album

    async def test_waiting_album_rechecks_source_when_no_more_updates_arrive(self):
        task, album = await self.restore_waiting_album()
        queue = self.bot.task_queue
        self.bot.client.get_messages.return_value = album.messages[:1]
        with patch.object(app, 'MONITOR_ALBUM_RECHECK', 0):
            waiting = await self.process()
        self.assertTrue(waiting.waiting_for_album)
        self.bot.client.forward.assert_not_awaited()

        self.bot.client.get_messages.return_value = album.messages
        await asyncio.wait_for(queue.queue.available.wait(), 2)
        restored = await self.process()
        self.assertEqual((restored.job_id, restored.status), (task.job_id, app.TaskStatus.COMPLETED))
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [8, 9])

    async def test_temporary_timeout_during_automatic_album_recheck_keeps_pending_job(self):
        task, album = await self.restore_waiting_album()
        queue, client = self.bot.task_queue, self.bot.client
        client.get_messages.return_value = album.messages[:1]
        with patch.object(app, 'MONITOR_ALBUM_RECHECK', 0):
            await self.process()
            client.get_messages.side_effect = TimeoutError('temporary source timeout')
            await asyncio.wait_for(queue.queue.available.wait(), 2)
            self.assertEqual((await self.process()).status, app.TaskStatus.PENDING)
            self.assertEqual([(jid, state) for jid, state, _ in self.journal.restore()], [(task.job_id, 'wait_album')])
        client.get_messages.side_effect = None
        client.get_messages.return_value = album.messages
        await asyncio.wait_for(queue.queue.available.wait(), 2)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        client.forward.assert_awaited_once()

    async def test_waiting_album_adopts_member_missing_from_already_consumed_updates(self):
        task, album = await self.restore_waiting_album()
        self.journal.save_channel_pts(self.listener, SOURCE, 43, 10)
        client = self.bot.client
        client.get_messages.return_value = album.messages + self.event(10, album=60).messages
        completed = await self.process()
        self.assertEqual((completed.job_id, completed.status), (task.job_id, app.TaskStatus.COMPLETED))
        self.assertEqual(client.get_messages.await_count, 2)
        client.forward.assert_awaited_once()
        self.assertEqual(client.forward.await_args.args[0].id, [8, 9, 10])

    async def test_regular_difference_completes_album_from_a_page_saved_before_restart(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        album = [self.message(mid, 'album member') for mid in (8, 9)]
        for member in album:
            member.grouped_id = 60
        next_page = asyncio.Event()
        restarted = False

        async def invoke(request, **_):
            if isinstance(request, app.functions.channels.GetMessages):
                ids = {item.id for item in request.id}
                return NS(messages=[member for member in album if member.id in ids], chats=[])
            if request.pts == 40:
                self.assertFalse(restarted)
                return raw.updates.ChannelDifference(pts=41, new_messages=album[:1], other_updates=[],
                                                     users=[], chats=[], final=False)
            self.assertEqual(request.pts, 41)
            if not restarted:
                next_page.set()
                await asyncio.Future()
            return raw.updates.ChannelDifference(pts=42, new_messages=album[1:], other_updates=[],
                                                 users=[], chats=[], final=True)

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates()
        recovery = self.transport._channel_updates[self.listener, SOURCE].recovery
        await asyncio.wait_for(next_page.wait(), 2)
        self.assertEqual(self.journal.restore()[0][2]['message_ids'], [8])
        recovery.cancel()
        await asyncio.gather(recovery, return_exceptions=True)
        await self.bot.task_queue.stop()
        self.transport._channel_updates.clear()
        restarted = True
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 42)
        self.assertIn([8, 9], [row['album_event_ids'] for _, _, row in self.journal.restore()])

        self.bot.user_monitor_running = False
        self.bot.client.get_messages.return_value = self.event(8, 9, album=60).messages
        while not self.bot.task_queue.queue.empty():
            await self.process()
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [8, 9])

    async def test_legacy_target_change_filters_old_backfill_after_reloading_config(self):
        raw, bot = app.types, self.bot
        bot.console_data = self.journal.path.parent
        await self.enqueue(self.event(7))
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        with patch.object(app, 'time', NS(time=lambda: 40.9)):
            bot.update_channels(target=TARGET + 1)
        config = json.loads((bot.console_data / 'channels.json').read_text('utf-8'))
        bot.legacy_source_since.clear()
        bot.load_channel_pairs(config)
        posts = [self.message(mid, 'source') for mid in (8, 9, 10)]
        for post, stamp in zip(posts, (39, 40, 41)):
            post.date = stamp
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifference(
            pts=43, new_messages=posts, other_updates=[], users=[], chats=[], final=True,
        ))
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        rows = [(row['message_ids'], row['target_chat_id']) for _, _, row in self.journal.restore()]
        self.assertEqual(rows, [([7], TARGET), ([10], TARGET + 1)])

    async def test_enabling_quiet_source_initializes_cursor_and_recovers_first_missed_post(self):
        raw, bot = app.types, self.bot
        bot.remove_monitor_chat_id(SOURCE)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        snapshot_requested, release_snapshot = asyncio.Event(), asyncio.Event()
        live = self.message(9, 'arrived during initialization')

        @self.transport.on(EventKind.NEW_MESSAGE)
        async def receive(event):
            return await bot.enqueue_monitor_post(event, event.messages)

        async def invoke(request, **_):
            if isinstance(request, app.functions.channels.GetFullChannel):
                snapshot_requested.set()
                await release_snapshot.wait()
                return NS(full_chat=NS(id=SOURCE, pts=40))
            self.assertIsInstance(request, app.functions.updates.GetChannelDifference)
            self.assertEqual(request.pts, 1)
            self.assertIsNone(self.journal.channel_pts(self.listener, SOURCE))
            return raw.updates.ChannelDifference(pts=42, new_messages=[self.message(8, 'missed live'), live],
                                                 other_updates=[], users=[], chats=[], final=True)

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        with patch.object(app, 'time', NS(time=lambda: 39)):
            bot.add_monitor_chat_id(SOURCE)
        state = self.transport._channel_updates[self.listener, SOURCE]
        recovery = state.recovery
        await asyncio.wait_for(snapshot_requested.wait(), 2)
        await self.feed(raw.UpdateNewChannelMessage(message=live, pts=42, pts_count=1))
        self.assertIsNone(self.journal.channel_pts(self.listener, SOURCE))
        release_snapshot.set()
        await asyncio.wait_for(recovery, 3)
        self.assertEqual(self.sdk.invoke.await_count, 2)
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 42)
        self.assertEqual([row['message_ids'] for _, _, row in self.journal.restore()], [[9], [8]])

    async def test_first_snapshot_catches_missed_post_already_in_its_cursor(self):
        raw, bot = app.types, self.bot
        bot.remove_monitor_chat_id(SOURCE)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        snapshot_requested, release_snapshot = asyncio.Event(), asyncio.Event()
        older = self.message(7, 'posted before activation')
        older.date = 38
        requests = []

        async def invoke(request, **_):
            if isinstance(request, app.functions.channels.GetFullChannel):
                snapshot_requested.set()
                await release_snapshot.wait()
                return NS(full_chat=NS(id=SOURCE, pts=301))
            requests.append(request.pts)
            # The closest slice contains the missed post but no proof that the earlier
            # interval predates activation. The next probe sees the older boundary.
            posts = [self.message(8, 'missed before the initial snapshot returned')]
            if request.pts < 201:
                posts.insert(0, older)
            return raw.updates.ChannelDifference(pts=301, new_messages=posts, other_updates=[],
                                                 users=[], chats=[], final=True)

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        with patch.object(app, 'time', NS(time=lambda: 39)):
            bot.add_monitor_chat_id(SOURCE)
        await asyncio.wait_for(snapshot_requested.wait(), 2)
        first = self.transport._channel_updates[self.listener, SOURCE].recovery
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        self.transport._channel_updates.clear()
        self.transport.resume_channel_updates()  # The original activation time survives a restart.
        release_snapshot.set()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertEqual(requests, [201, 101])
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 301)
        self.assertIsNone(self.journal.channel_bootstrap_since(self.listener, SOURCE))
        self.assertEqual([row['message_ids'] for _, _, row in self.journal.restore()], [[8]])

    async def recover_startup_second(self, live, returned, *, restart=False):
        raw = app.types
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        snapshot, release_snapshot = asyncio.Event(), asyncio.Event()
        @self.transport.on(EventKind.NEW_MESSAGE)
        async def receive(event):
            return await self.bot.enqueue_monitor_post(event, event.messages)

        async def invoke(request, **_):
            if isinstance(request, app.functions.channels.GetFullChannel):
                snapshot.set()
                await release_snapshot.wait()
                return NS(full_chat=NS(id=SOURCE, pts=41))
            return raw.updates.ChannelDifference(pts=41, new_messages=returned, other_updates=[],
                                                 users=[], chats=[], final=True)

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates(since=40)
        await asyncio.wait_for(snapshot.wait(), 2)
        try:
            await self.feed(raw.UpdateNewChannelMessage(message=live, pts=live.id + 33, pts_count=1))
            if restart:
                recovery = self.transport._channel_updates[self.listener, SOURCE].recovery
                recovery.cancel()
                await asyncio.gather(recovery, return_exceptions=True)
                self.transport._channel_updates.clear()
                self.transport.resume_channel_updates()
        finally:
            release_snapshot.set()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 41)
        self.assertIsNone(self.journal.channel_bootstrap_since(self.listener, SOURCE))
        return {row['message_ids'][0]: jid for jid, state, row in self.journal.restore()
                if state == 'review' and row.get('boundary_review') == 'bootstrap'}

    async def test_first_difference_retains_same_second_post_after_live_post_and_restart(self):
        before = self.message(6, 'posted one second earlier')
        before.date = 39
        live = self.message(7, 'first observed live post')
        missed = self.message(8, 'missed after the first live post')
        held = await self.recover_startup_second(live, [before, live, missed], restart=True)
        self.assertEqual(set(held), {7, 8})
        self.bot.user_monitor_running = False
        for jid in held.values():
            await self.bot.task_queue.confirm_boundary_copy(jid, None)
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual([call.args[0].id for call in self.bot.client.forward.await_args_list], [[7], [8]])

    async def test_first_difference_retains_same_second_post_before_first_live_post(self):
        missed = self.message(7, 'published after startup, before the first live post')
        live = self.message(8, 'first observed live post in the startup second')
        held = await self.recover_startup_second(live, [missed, live])
        self.assertEqual(set(held), {7, 8})
        self.assertTrue(self.bot.task_queue.queue.empty())
        self.bot.user_monitor_running = False
        respond = AsyncMock()
        with patch.object(app, 'ADMIN_IDS', [9]):
            event = NS(sender_id=9, chat_id=9)
            self.assertTrue(await self.bot.run_admin_action(event, ['/queue', 'confirm', str(held[7])], respond))
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [7])

    async def test_delayed_same_second_live_packet_cannot_publish_startup_history(self):
        delayed = self.message(7, 'published before startup, delivered late')
        historical = self.message(8, 'published before startup, seen only in difference')
        held = await self.recover_startup_second(delayed, [delayed, historical])
        self.assertEqual(set(held), {7, 8})
        queue = self.bot.task_queue
        await queue.stop()
        queue._restore()
        self.assertTrue(queue.queue.empty())
        self.assertEqual(self.journal.resolve_reviews(held.values()), 2)
        self.bot.client.forward.assert_not_awaited()

    async def test_confirmed_boundary_copy_survives_a_difference_replay_after_restart(self):
        raw, queue = app.types, self.bot.task_queue
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        post = self.message(7, 'published in the first listening second')

        async def invoke(request, **_):
            if isinstance(request, app.functions.channels.GetFullChannel):
                return NS(full_chat=NS(id=SOURCE, pts=41))
            return raw.updates.ChannelDifference(pts=41, new_messages=[post], other_updates=[],
                                                 users=[], chats=[], final=True)

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        failed_write = asyncio.Event()
        save = self.journal.save_channel_pts

        def fail_final(*args, **kwargs):
            if kwargs.get('finish_bootstrap'):
                failed_write.set()
                raise sqlite3.OperationalError('interruption before saving the final cursor')
            return save(*args, **kwargs)

        with patch.object(self.journal, 'save_channel_pts', side_effect=fail_final):
            self.transport.resume_channel_updates(since=40)
            recovery = self.transport._channel_updates[self.listener, SOURCE].recovery
            await asyncio.wait_for(failed_write.wait(), 2)
            recovery.cancel()
            await asyncio.gather(recovery, return_exceptions=True)
        review = self.journal.boundary_review_for(SOURCE, TARGET, [7], None)
        self.assertIsNotNone(review)
        await queue.confirm_boundary_copy(review['job_id'], None)
        await queue.stop()
        queue._restore()
        self.transport._channel_updates.clear()
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertIsNone(self.journal.boundary_review_for(SOURCE, TARGET, [7], None))
        self.bot.user_monitor_running = False
        self.assertEqual((await self.process()).job_id, review['job_id'])
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [7])

    async def test_first_raw_post_during_bot_login_keeps_the_earlier_gap_recoverable(self):
        bot, raw = self.bot, app.types
        bot.user_monitor_running = False
        self.sdk.me = NS(id=201, is_bot=True)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        missed = self.message(7, 'posted during login without a live update')
        missed.date = 41
        live = self.message(8, 'live update before SDK startup returns')
        live.date = 42
        requests = []

        async def startup():
            await self.feed(raw.UpdateNewChannelMessage(message=live, pts=41, pts_count=1))
            self.assertIsNone(self.journal.channel_pts('bot:201', SOURCE))

        async def invoke(request, **_):
            if isinstance(request, app.functions.channels.GetFullChannel):
                return NS(full_chat=NS(id=SOURCE, pts=41))
            requests.append(request.pts)
            return raw.updates.ChannelDifference(pts=41, new_messages=[missed, live], other_updates=[],
                                                 users=[], chats=[], final=True)

        original = bot.client
        bot.client = self.transport
        bot._register_bot_handlers()
        self.sdk.invoke = AsyncMock(side_effect=invoke)
        try:
            with (patch.object(self.sdk, 'start', side_effect=startup),
                  patch('telegram_client.datetime', wraps=datetime) as clock):
                clock.now.return_value = datetime.fromtimestamp(40, timezone.utc)
                await self.transport.start(bot_token='offline')
            self.transport.resume_channel_updates()
            recovery = self.transport._channel_updates['bot:201', SOURCE].recovery
            if recovery:
                await asyncio.wait_for(recovery, 3)
        finally:
            bot.client = original
        self.assertEqual(requests, [1])
        self.assertEqual(self.journal.channel_pts('bot:201', SOURCE), 41)
        self.assertEqual(sorted(row['message_ids'] for _, _, row in self.journal.restore()), [[7], [8]])

    async def test_recovery_warms_cold_user_peer_from_its_own_dialogs(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40)
        peer = raw.InputPeerChannel(channel_id=SOURCE, access_hash=87)
        warmed = False

        async def resolve(_):
            if not warmed:
                raise app.errors.ChannelInvalid()
            return peer

        async def dialogs():
            nonlocal warmed
            warmed = True
            yield app.utils.get_peer_id(self.source_peer)

        self.sdk.resolve_peer = AsyncMock(side_effect=resolve)
        with patch.object(self.transport, 'iter_dialogs', dialogs):
            self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifferenceEmpty(pts=40, final=True))
            self.transport.resume_channel_updates()
            await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertTrue(warmed)
        self.assertEqual(self.sdk.resolve_peer.await_count, 2)
        self.assertEqual(self.sdk.invoke.await_args.args[0].channel.access_hash, 87)

    async def test_account_gap_notice_backfills_paginated_history_and_one_complete_album(self):
        bot, raw = self.bot, app.types
        await self.feed(raw.UpdateNewChannelMessage(message=self.message(7, 'last admitted post'), pts=40, pts_count=1))
        self.assertEqual(self.journal.channel_post_id(self.listener, SOURCE), 7)
        self.transport._channel_updates.clear()  # Simulate restoring the cursor into a new listener.
        posts = {mid: self.message(mid, 'source') for mid in (7, 8, 106, 108, 111)}
        posts[106].grouped_id = posts[108].grouped_id = 60
        history_requests = []
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))

        async def invoke(request, **_):
            if isinstance(request, app.functions.updates.GetChannelDifference):
                self.assertEqual(request.pts, 40)
                return self.expired_difference(200, 111, posts[111], posts[7])
            self.assertIsInstance(request, app.functions.channels.GetMessages)
            requested = [item.id for item in request.id]
            history_requests.append((requested[0], requested[-1]))
            return NS(messages=[posts[mid] for mid in reversed(requested) if mid in posts], chats=[])

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        await self.sdk.handle_updates(raw.UpdatesTooLong())
        state = self.transport._channel_updates[self.listener, SOURCE]
        await asyncio.wait_for(state.recovery, 3)
        self.assertIn((8, 107), history_requests)
        self.assertIn((108, 111), history_requests)
        self.assertEqual((self.journal.channel_pts(self.listener, SOURCE),
                          self.journal.channel_post_id(self.listener, SOURCE)), (200, 111))
        rows = [row for _, _, row in self.journal.restore()]
        self.assertEqual([row['message_ids'] for row in rows], [[8], [106, 108], [111]])
        self.assertEqual(rows[1]['album_event_ids'], [106, 108])

        bot.user_monitor_running = False
        bot.client.get_messages.return_value = self.event(106, 108, album=60).messages
        for _ in rows:
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual([call.args[0].id for call in bot.client.forward.await_args_list], [[8], [106, 108], [111]])

    async def test_failed_history_page_keeps_checkpoint_and_retries_without_readmitting_posts(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        failed = asyncio.Event()

        async def invoke(request, **_):
            if isinstance(request, app.functions.updates.GetChannelDifference):
                self.assertEqual(request.pts, 40)
                return self.expired_difference(200, 108)
            first = request.id[0].id
            if first == 108 and not failed.is_set():
                failed.set()
                raise OSError('temporary history error')
            return NS(messages=[self.message(first, 'missing post')], chats=[])

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates()
        state = self.transport._channel_updates[self.listener, SOURCE]
        await asyncio.wait_for(failed.wait(), 2)
        self.assertEqual((self.journal.channel_pts(self.listener, SOURCE),
                          self.journal.channel_post_id(self.listener, SOURCE)), (40, 7))
        await asyncio.wait_for(state.recovery, 4)
        self.assertEqual([row['message_ids'] for _, _, row in self.journal.restore()], [[8], [108]])
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 200)

    async def test_expired_difference_without_legacy_post_boundary_does_not_copy_snapshot(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        self.sdk.invoke = AsyncMock(return_value=self.expired_difference(200, 111, self.message(111, 'old post')))
        self.transport.resume_channel_updates()
        state = self.transport._channel_updates[self.listener, SOURCE]
        with self.assertLogs('telegram_client', 'WARNING'):
            await asyncio.wait_for(state.recovery, 3)
        self.sdk.invoke.assert_awaited_once()
        self.assertEqual(self.journal.restore(), [])
        self.assertEqual((self.journal.channel_pts(self.listener, SOURCE),
                          self.journal.channel_post_id(self.listener, SOURCE)), (200, 111))

    async def test_queue_stop_during_history_recovery_consumes_the_inflight_gap(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        reading, release = asyncio.Event(), asyncio.Event()

        async def invoke(request, **_):
            if isinstance(request, app.functions.updates.GetChannelDifference):
                if request.pts == 40:
                    return self.expired_difference(200, 8)
                self.assertEqual(request.pts, 200)
                return raw.updates.ChannelDifferenceEmpty(pts=200, final=True)
            reading.set()
            await release.wait()
            return NS(messages=[self.message(8, 'cancelled post')], chats=[])

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates()
        state = self.transport._channel_updates[self.listener, SOURCE]
        await asyncio.wait_for(reading.wait(), 2)
        await self.bot.task_queue.stop_tdl_tasks()
        release.set()
        await asyncio.wait_for(state.recovery, 3)
        self.assertEqual(self.journal.restore(), [])
        self.assertEqual((self.journal.channel_stop_pts(self.listener, SOURCE),
                          self.journal.channel_post_id(self.listener, SOURCE)), (200, 0))

    async def test_stop_during_history_album_verification_does_not_readmit_album(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        reading, release = asyncio.Event(), asyncio.Event()
        posts = [self.message(mid, 'cancelled album') for mid in (8, 9)]
        for post in posts:
            post.grouped_id = 60

        async def invoke(request, **_):
            if isinstance(request, app.functions.updates.GetChannelDifference):
                if request.pts == 40:
                    return self.expired_difference(200, 9)
                self.assertEqual(request.pts, 200)
                return raw.updates.ChannelDifferenceEmpty(pts=200, final=True)
            if len(request.id) > 2:
                reading.set()
                await release.wait()
            ids = {item.id for item in request.id}
            return NS(messages=[post for post in posts if post.id in ids], chats=[])

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates()
        recovery = self.transport._channel_updates[self.listener, SOURCE].recovery
        await asyncio.wait_for(reading.wait(), 2)
        await self.bot.task_queue.stop_tdl_tasks()
        release.set()
        await asyncio.wait_for(recovery, 3)
        self.assertEqual(self.journal.restore(), [])
        self.assertEqual(self.journal.channel_stop_pts(self.listener, SOURCE), 200)

    async def test_stop_consumes_same_post_for_a_second_listener_with_an_older_cursor(self):
        raw, bot = app.types, self.bot
        original = bot.client
        secondary = RelayClient('offline-stop-bot', 1, 'a' * 32)
        sdk = secondary._client
        sdk.me, sdk.is_connected = NS(id=301), True
        sdk.disconnect = AsyncMock()
        sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=2))
        secondary_listener = 'bot:301'
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        self.journal.save_channel_pts(secondary_listener, SOURCE, 40, 7)

        @self.transport.on(EventKind.NEW_MESSAGE)
        async def receive(event):
            return await bot.enqueue_monitor_post(event, event.messages)

        bot.client = secondary
        bot.register_monitor_events(secondary, fallback=True)
        try:
            sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifferenceEmpty(pts=40, final=True))
            secondary.resume_channel_updates()
            state = secondary._channel_updates[secondary_listener, SOURCE]
            await asyncio.wait_for(state.recovery, 3)
            await self.feed(raw.UpdateNewChannelMessage(message=self.message(8, 'cancelled'), pts=41, pts_count=1))
            self.assertEqual(self.journal.restore()[0][2]['message_ids'], [8])
            await bot.task_queue.stop_tdl_tasks()
            self.assertEqual(self.journal.restore(), [])
            self.assertEqual((state.pts, state.stopped_through, state.post_id), (41, 41, 0))

            async def difference(request, **_):
                self.assertEqual(request.pts, 41)
                return raw.updates.ChannelDifference(pts=42, new_messages=[self.message(9, 'after stop')],
                                                     other_updates=[], users=[], chats=[], final=True)

            secondary._channel_updates.clear()
            sdk.invoke = AsyncMock(side_effect=difference)
            secondary.resume_channel_updates()
            await asyncio.wait_for(secondary._channel_updates[secondary_listener, SOURCE].recovery, 3)
            self.assertEqual(self.journal.channel_stop_pts(secondary_listener, SOURCE), 41)
            self.assertEqual([row['message_ids'] for _, _, row in self.journal.restore()], [[9]])
        finally:
            bot.client = original
            await secondary.disconnect()

    async def test_expired_difference_recovers_posts_after_shared_stop(self):
        raw = app.types
        bot_listener = 'bot:301'
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 7)
        self.journal.save_channel_pts(bot_listener, SOURCE, 41, 8)
        self.bot.client.observed_channel_cursors = lambda: [(bot_listener, SOURCE, 41)]
        cancelled = self.event(8)
        await self.bot.enqueue_monitor_post(cancelled, cancelled.messages)
        await self.bot.task_queue.stop_tdl_tasks()
        self.assertEqual(self.journal.restore(), [])
        self.assertEqual(self.journal.channel_stop_boundary(SOURCE)[:2], (41, 8))
        self.journal.close()
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        posts = [self.message(8, 'cancelled'), self.message(9, 'posted after stop')]
        history_requests = []
        stop_pts, latest_pts = 41, 100042

        async def invoke(request, **_):
            if isinstance(request, app.functions.updates.GetChannelDifference):
                self.assertEqual(request.pts, stop_pts)
                return self.expired_difference(latest_pts, posts[-1].id, posts[-1])
            ids = [item.id for item in request.id]
            history_requests.append(ids)
            return NS(messages=[post for post in posts if post.id in ids], chats=[])

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertEqual(history_requests, [[9]])
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 100042)
        self.bot.user_monitor_running = False
        await self.process()
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [9])

        # The newest account may have seen a PTS gap without yet knowing its ending message ID.
        stop_pts, latest_pts = 100044, 200045
        self.bot.user_monitor_running = True
        self.bot.client.observed_channel_cursors = lambda: [(bot_listener, SOURCE, stop_pts)]
        with patch('task_journal.time', NS(time=lambda: 40)):
            await self.bot.task_queue.stop_tdl_tasks()
        self.assertEqual(self.journal.channel_stop_boundary(SOURCE), (stop_pts, 0, 40))
        self.transport._channel_updates.clear()
        history_requests.clear()
        posts = [self.message(10, 'before the second stop'), self.message(11, 'after the second stop')]
        posts[0].date = 39
        posts[-1].date = 41
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertEqual(history_requests, [list(range(1, 12)), [11]])
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), latest_pts)
        self.bot.user_monitor_running = False
        await self.process()
        self.assertEqual([call.args[0].id for call in self.bot.client.forward.await_args_list], [[9], [11]])

    async def test_expired_stop_without_post_id_retains_same_second_post_after_stop(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40, 6)
        self.bot.client.observed_channel_cursors = lambda: [('bot:301', SOURCE, 41)]
        with patch('task_journal.time', NS(time=lambda: 40)):
            await self.bot.task_queue.stop_tdl_tasks()
        self.assertEqual(self.journal.channel_stop_boundary(SOURCE), (41, 0, 40))
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        posts = [self.message(7, 'before stop'), self.message(8, 'after stop, same second'),
                 self.message(9, 'after stop, next second')]
        posts[-1].date = 41

        async def invoke(request, **_):
            if isinstance(request, app.functions.updates.GetChannelDifference):
                self.assertEqual(request.pts, 41)
                return self.expired_difference(100042, 9, posts[-1])
            ids = {item.id for item in request.id}
            return NS(messages=[post for post in posts if post.id in ids], chats=[])

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 100042)
        held = {row['message_ids'][0]: jid for jid, state, row in self.journal.restore()
                if state == 'review' and row.get('boundary_review') == 'stop'}
        self.assertEqual(set(held), {7, 8})
        self.bot.user_monitor_running = False
        await self.process()
        await self.bot.task_queue.confirm_boundary_copy(held[8], None)
        await self.process()
        self.assertEqual([call.args[0].id for call in self.bot.client.forward.await_args_list], [[9], [8]])

    async def test_new_listener_consumes_saved_stop_before_its_first_difference(self):
        raw = app.types
        bot_listener = 'bot:301'
        self.journal.save_channel_pts(bot_listener, SOURCE, 41, 8)
        self.bot.client.observed_channel_cursors = lambda: [(bot_listener, SOURCE, 41)]
        cancelled = self.event(8)
        await self.bot.enqueue_monitor_post(cancelled, cancelled.messages)
        await self.bot.task_queue.stop_tdl_tasks()
        self.assertEqual(self.journal.restore(), [])
        self.assertIsNone(self.journal.channel_pts(self.listener, SOURCE))
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        requested, release = asyncio.Event(), asyncio.Event()

        @self.transport.on(EventKind.NEW_MESSAGE)
        async def receive(event):
            return await self.bot.enqueue_monitor_post(event, event.messages)

        async def invoke(request, **_):
            self.assertIsInstance(request, app.functions.updates.GetChannelDifference)
            self.assertEqual(request.pts, 41)
            requested.set()
            await release.wait()
            return raw.updates.ChannelDifference(pts=42, new_messages=[self.message(9, 'after stop')],
                                                 other_updates=[], users=[], chats=[], final=True)

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.transport.resume_channel_updates()
        await asyncio.wait_for(requested.wait(), 2)
        try:
            await self.feed(raw.UpdateNewChannelMessage(message=self.message(8, 'cancelled'), pts=41, pts_count=1))
            self.assertEqual(self.journal.restore(), [])
        finally:
            release.set()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        self.bot.user_monitor_running = False
        await self.process()
        self.bot.client.forward.assert_awaited_once()
        self.assertEqual(self.bot.client.forward.await_args.args[0].id, [9])

    async def test_cancelled_album_duplicates_stay_cancelled_after_listener_rebuild(self):
        queue = self.bot.task_queue

        @self.transport.on(EventKind.NEW_MESSAGE)
        async def on_post(event):
            return await self.bot.enqueue_monitor_post(event, event.messages, album_member=True)

        def album(first, group, cursor):
            for offset in (0, 1):
                post = self.message(first + offset, 'album member')
                post.grouped_id = group
                yield app.types.UpdateNewChannelMessage(message=post, pts=cursor + offset, pts_count=1)

        await self.feed(*album(7, 731, 41))
        self.assertIn((SOURCE, 731), self.transport._albums)
        await queue.stop_tdl_tasks()
        self.assertEqual(self.journal.channel_stop_pts(self.listener, SOURCE), 42)
        self.assertEqual(self.journal.restore(), [])
        # A fresh RelayClient loads the same journal without any of the original in-memory state.
        self.transport._channel_updates.clear()
        with patch('telegram_client._ALBUM_QUIET_SECONDS', 0):
            await self.feed(*album(7, 731, 41))
            self.assertNotIn((SOURCE, 731), self.transport._albums)
            self.assertEqual(self.journal.restore(), [])
            await self.feed(*album(9, 732, 43))
            await asyncio.gather(*self.transport._album_tasks, return_exceptions=True)
        members = {mid for _, _, row in self.journal.restore() for mid in row['message_ids']}
        self.assertEqual(members, {9, 10})

    async def test_stopping_after_old_updates_preserves_the_higher_durable_cursor(self):
        self.journal.save_channel_pts(self.listener, SOURCE, 100)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 701}, 'bot')
        await self.feed(self.edit(7, 'older update', 80))
        state = self.transport._channel_updates[self.listener, SOURCE]
        self.assertEqual((state.pts, state.through), (100, 80))

        await self.bot.task_queue.stop_tdl_tasks()
        await self.feed(self.edit(7, 'another old update', 81))
        self.assertEqual((state.pts, self.journal.channel_pts(self.listener, SOURCE)), (100, 100))
        self.assertTrue(self.bot.task_queue.queue.empty())
        await self.feed(self.edit(7, 'new update', 101))
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.bot.client.edit_message.assert_awaited_once()

    async def test_reconnect_retries_cursor_listing_on_a_quiet_channel(self):
        raw = app.types
        self.journal.save_channel_pts(self.listener, SOURCE, 40)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 701}, 'bot')
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifference(
            pts=41, new_messages=[], other_updates=[self.edit(7, 'offline edit', 41)], chats=[], users=[], final=True))
        cursors = self.journal.channel_cursors(self.listener)
        with (patch.object(self.journal, 'channel_cursors', side_effect=[sqlite3.OperationalError('locked'), cursors]) as read,
              self.assertLogs('telegram_client', 'ERROR')):
            self.transport.resume_channel_updates()
            retry = self.transport._cursor_restore
            self.transport.resume_channel_updates()
            self.assertIs(self.transport._cursor_restore, retry)
            await asyncio.wait_for(retry, 3)
            read.assert_called_with(self.listener)
            self.assertEqual(read.call_count, 2)
        state = self.transport._channel_updates[self.listener, SOURCE]
        if state.recovery is not None:
            await asyncio.wait_for(state.recovery, 2)
        self.assertEqual(self.sdk.invoke.await_args.args[0].pts, 40)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)

    async def test_stop_consumes_a_failed_live_admission_without_replaying_it(self):
        bot, raw = self.bot, app.types
        queue = bot.task_queue
        self.journal.save_channel_pts(self.listener, SOURCE, 40)
        bot.monitor_message_map().remember(SOURCE, TARGET, {7: 701, 8: 702}, 'bot')
        old_edit = self.edit(7, 'before stop', 41)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifference(
            pts=41, new_messages=[], other_updates=[old_edit], chats=[], users=[], final=True))
        attempted = asyncio.Event()
        save = self.journal.save

        def fail_once(*args, **kwargs):
            if not attempted.is_set():
                attempted.set()
                raise OSError('temporary queue write failure')
            return save(*args, **kwargs)

        with (patch.object(app, 'MONITOR_ADMISSION_DELAYS', (0.15,)),
              patch.object(self.journal, 'save', side_effect=fail_once), self.assertLogs(app.logger, 'ERROR')):
            live = asyncio.create_task(self.feed(old_edit))
            await asyncio.wait_for(attempted.wait(), 2)
            await queue.stop_tdl_tasks()
            self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 41)
            await asyncio.wait_for(live, 2)
        self.assertTrue(queue.queue.empty())
        self.sdk.invoke.assert_not_awaited()
        await self.feed(self.edit(8, 'after stop', 42))
        self.assertEqual((await self.process()).message_ids, [8])
        self.assertEqual(bot.client.edit_message.await_args.args[1], 702)

    async def test_first_cursor_read_failure_recovers_the_earliest_edit(self):
        bot, raw = self.bot, app.types
        bot.monitor_message_map().remember(SOURCE, TARGET, {7: 701, 8: 702}, 'bot')
        first, next_edit = self.edit(7, 'first', 41), self.edit(8, 'second', 42)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifference(
            pts=42, new_messages=[], other_updates=[first, next_edit], chats=[], users=[], final=True))
        original = self.journal.channel_pts
        reads = iter([OSError('temporary cursor read failure')])

        def read(listener, channel):
            if error := next(reads, None):
                raise error
            return original(listener, channel)

        with patch.object(self.journal, 'channel_pts', side_effect=read), self.assertLogs('telegram_client', 'ERROR'):
            await self.feed(first, next_edit)
            state = self.transport._channel_updates[self.listener, SOURCE]
            if state.recovery is not None:
                await asyncio.wait_for(state.recovery, 2)
        self.assertEqual(self.sdk.invoke.await_args.args[0].pts, 40)
        self.assertEqual(original(self.listener, SOURCE), 42)
        self.assertEqual(sorted(row[2]['message_ids'] for row in self.journal.restore()), [[7], [8]])

    async def test_live_user_edit_before_and_after_forward_receipt(self):
        bot = self.bot
        started, release, first_edit, second_edit = (asyncio.Event() for _ in range(4))
        body = 'original'

        async def publish(request):
            started.set()
            await release.wait()
            return bot.client.forward_response(request)

        async def read_latest(peer, *, ids):
            self.assertEqual((peer.channel_id, ids), (SOURCE, 7))
            return NS(raw_text=body, entities=None, media=None)

        async def record_edit(peer, mid, *, text, **kwargs):
            self.assertEqual((peer.channel_id, mid), (TARGET, 721))
            {'fast edit': first_edit, 'after receipt': second_edit}[text].set()

        bot.client.forward.side_effect = publish
        bot.client.get_messages = AsyncMock(side_effect=read_latest)
        bot.client.edit_message = AsyncMock(side_effect=record_edit)
        await self.enqueue(self.event(7))
        await bot.task_queue.start()
        await asyncio.wait_for(started.wait(), 3)
        self.assertTrue(bot.is_user_monitor_active())
        self.assertIsNone(bot.monitor_message_map().get(SOURCE, 7, TARGET))
        with self.assertLogs(level='INFO') as logs:
            body = 'fast edit'
            await self.feed(self.edit(7, body, 42))
            release.set()
            await asyncio.wait_for(first_edit.wait(), 3)
            self.assertEqual(bot.monitor_message_map().get(SOURCE, 7, TARGET), 721)
            body = 'after receipt'
            await self.feed(self.edit(7, body, 43))
            await asyncio.wait_for(second_edit.wait(), 3)
        self.assertEqual(bot.client.forward.await_count, 1)
        self.assertEqual(bot.client.edit_message.await_count, 2)
        output = '\n'.join(logs.output)
        for stage in ('收到频道编辑', '频道编辑已入队', '开始执行频道编辑', '已同步频道编辑'):
            self.assertIn(stage, output)

    async def test_channel_gap_recovers_edit_from_last_admitted_cursor(self):
        raw = app.types
        bot = self.bot
        bot.monitor_message_map().remember(SOURCE, TARGET, {7: 457}, 'bot')
        await self.feed(raw.UpdateNewChannelMessage(message=self.message(7, 'original'), pts=40, pts_count=1))
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 40)
        requested, release = asyncio.Event(), asyncio.Event()
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        original_admit = bot.enqueue_monitor_post
        attempts = 0

        async def admit(*args, **kwargs):
            nonlocal attempts
            if getattr(args[0], 'recovered', False):
                attempts += 1
                if attempts == 1:
                    return False
            return await original_admit(*args, **kwargs)

        async def difference(request, **kwargs):
            self.assertIsInstance(request, app.functions.updates.GetChannelDifference)
            self.assertTrue(bot.is_user_monitor_active())
            requested.set()
            await release.wait()
            if request.pts == 40:
                return raw.updates.ChannelDifference(pts=42, new_messages=[
                    self.message(8, 'not observed live'), self.message(9, 'also received live')],
                                                     other_updates=[self.edit(7, 'recovered', 41)],
                                                     chats=[], users=[], final=False)
            return raw.updates.ChannelDifferenceEmpty(pts=43, final=True)

        bot.enqueue_monitor_post = admit
        self.sdk.invoke = AsyncMock(side_effect=difference)
        @self.transport.on(EventKind.NEW_MESSAGE)
        async def copy_live(event):
            return await bot.enqueue_monitor_post(event, event.messages)
        await self.feed(raw.UpdateNewChannelMessage(message=self.message(9, 'also received live'), pts=42, pts_count=1))
        await self.feed(raw.UpdateChannelTooLong(channel_id=SOURCE, pts=43))
        await asyncio.wait_for(requested.wait(), 3)
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 40)
        recovery = self.transport._channel_updates[self.listener, SOURCE].recovery
        release.set()
        await asyncio.wait_for(recovery, 5)
        self.assertEqual([call.args[0].pts for call in self.sdk.invoke.await_args_list], [40, 40, 42])
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 43)
        self.assertEqual(bot.task_queue.queue.qsize(), 3)
        bot.user_monitor_running = False  # Use the outbound test client rather than the difference stub.
        for _ in range(3):
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(bot.client.edit_message.await_args.args[1], 457)
        self.assertEqual([call.args[0].id for call in bot.client.forward.await_args_list], [[9], [8]])
        bot.user_monitor_running = True
        await self.feed(self.edit(7, 'duplicate delivery', 41))
        self.assertTrue(bot.task_queue.queue.empty())

    async def test_limited_peer_lookup_cannot_drop_edit_later_in_batch(self):
        raw = app.types
        bot = self.bot
        bot.monitor_message_map().remember(SOURCE, TARGET, {7: 457}, 'bot')
        self.sdk.fetch_peers = AsyncMock(return_value=True)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputChannel(channel_id=SOURCE + 1, access_hash=1))
        self.sdk.invoke = AsyncMock(side_effect=app.errors.FloodWait(3))
        preceding = raw.Message(id=8, peer_id=raw.PeerChannel(channel_id=SOURCE + 1),
                                post=True, date=40, message='preceding post')
        await self.feed(raw.UpdateNewChannelMessage(message=preceding, pts=41, pts_count=1),
                        self.edit(7, 'new caption', 42))
        self.assertIsInstance(self.sdk.invoke.await_args.args[0], app.functions.updates.GetChannelDifference)
        self.assertTrue(bot.is_user_monitor_active())
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 42)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(bot.client.edit_message.await_args.args[1], 457)

        self.transport.on(EventKind.NEW_MESSAGE)(AsyncMock(side_effect=app.errors.FloodWait(3)))
        await self.feed(raw.UpdateNewChannelMessage(message=self.message(9, 'another post'), pts=43, pts_count=1),
                        self.edit(7, 'second caption', 44))
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 42)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(bot.client.edit_message.await_count, 2)

    async def test_difference_admits_one_album_and_respects_pair_activation(self):
        raw = app.types
        bot = self.bot
        bot.strict_pairs = True
        bot.channel_pairs[SOURCE] = (TARGET, True, 35)
        self.journal.save_channel_pts(self.listener, SOURCE, 40)
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        album = [self.message(11, 'first'), self.message(13, 'second')]
        for member in album:
            member.grouped_id = 60
        old = self.message(6, 'before pair activation')
        old.date = 30
        self.sdk.invoke = AsyncMock(return_value=raw.updates.ChannelDifference(
            pts=43, new_messages=[album[1], old, album[0]], other_updates=[], chats=[], users=[], final=True,
        ))
        self.transport.resume_channel_updates()
        await asyncio.wait_for(self.transport._channel_updates[self.listener, SOURCE].recovery, 3)
        row, = self.journal.restore()
        self.assertEqual(row[2]['message_ids'], [11, 13])
        self.assertEqual(row[2]['album_event_ids'], [11, 13])
        bot.user_monitor_running = False
        bot.client.get_messages.return_value = self.event(11, 13, album=60).messages
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(bot.client.forward.await_args.args[0].id, [11, 13])

    async def test_login_recovers_quiet_channel_edit_and_ignores_inactive_cursors(self):
        raw = app.types
        bot = self.bot
        self.journal.save_channel_pts(self.listener, SOURCE, 40)
        self.journal.save_channel_pts(self.listener, SOURCE + 1, 25)
        self.journal.save_channel_pts('user:999', SOURCE, 15)
        bot.monitor_message_map().remember(SOURCE, TARGET, {7: 457}, 'bot')
        bot.user_monitor_running = False
        self.sdk.connect = AsyncMock(return_value=True)
        self.sdk.get_me = AsyncMock(return_value=NS(id=201, is_bot=False))
        self.sdk.initialize = AsyncMock()
        self.sdk.resolve_peer = AsyncMock(return_value=raw.InputPeerChannel(channel_id=SOURCE, access_hash=1))

        async def invoke(request, **kwargs):
            if isinstance(request, app.functions.updates.GetState):
                return None
            self.assertEqual((request.channel.channel_id, request.pts), (SOURCE, 40))
            return raw.updates.ChannelDifference(pts=41, new_messages=[],
                                                 other_updates=[self.edit(7, 'offline edit', 41)],
                                                 chats=[], users=[], final=True)

        self.sdk.invoke = AsyncMock(side_effect=invoke)
        self.assertIsNone(await bot._connect_user_monitor(self.transport, initial=True))
        state = self.transport._channel_updates[self.listener, SOURCE]
        await asyncio.wait_for(state.recovery, 3)
        self.assertEqual(self.sdk.invoke.await_count, 2)
        self.assertEqual(self.journal.channel_pts(self.listener, SOURCE), 41)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(bot.client.edit_message.await_args.args[1], 457)


class DeliveryBoundaryTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    def test_message_links_respect_numeric_peer_and_post_limits(self):
        maximum = 2**31 - 1
        for link in (f'https://t.me/name/{maximum+1}', f'https://t.me/c/{app.MAX_CHANNEL_ID+1}/1',
                     'https://t.me/name/' + '1' * 5000):
            self.assertIsNone(self.bot.extract_link(link), link[:80])
        link = f'https://t.me/c/{app.MAX_CHANNEL_ID}/{maximum}'
        self.assertEqual(self.bot.extract_link(link), link)
        for suffix in ('', '/1'):
            args = ['/export_range', f'https://t.me/c/{app.MAX_CHANNEL_ID+1}{suffix}']
            args += ['2'] if suffix else ['1', '2']
            self.assertIsNotNone(app.parse_export_range_args(args)[3])

    async def test_album_query_stays_inside_wire_id_range(self):
        maximum = 2**31 - 1
        ids = [maximum-1, maximum]
        client = self.bot.client
        client.get_messages.return_value = self.event(*ids, album=5).messages
        posts = await read_members(client, SOURCE, ids, 5)
        self.assertEqual([m.id for m in posts], ids)
        self.assertEqual(max(client.get_messages.await_args.kwargs['ids']), maximum)

    async def test_expiring_media_is_not_converted_to_a_permanent_copy(self):
        client = self.bot.client
        client.forward.side_effect = app.errors.ChatForwardsRestricted(None)
        client.upload_file = AsyncMock()
        self.bot.tdl.download_media = AsyncMock()
        now = datetime.now(timezone.utc)
        photo = app.types.Photo(id=5, access_hash=1, file_reference=b'ref', date=now, sizes=[app.types.PhotoSize(type='x', w=10, h=10, size=8)], dc_id=2)
        doc = app.types.Document(id=7, access_hash=1, file_reference=b'ref', date=now, mime_type='text/plain', size=8, dc_id=2, attributes=[])
        media = [app.types.MessageMediaPhoto(photo=photo, ttl_seconds=15),
                 app.types.MessageMediaDocument(document=doc, ttl_seconds=15)]
        with patch.object(app, 'MONITOR_TDL_FALLBACK', True):
            for mid, item in enumerate(media, 5):
                client.get_messages.return_value = [NS(id=mid, grouped_id=None, media=item, raw_text='', entities=[])]
                await self.enqueue(self.event(mid))
                with self.assertLogs(app.logger, 'ERROR'):
                    task = await self.process()
                self.assertEqual(task.status, app.TaskStatus.FAILED)
                self.assertIn('限时', task.error_msg)
                self.assertEqual(self.bot.monitor_message_map().copy_state(SOURCE, mid, TARGET), app.TaskStatus.PENDING)
        self.bot.tdl.download_media.assert_not_awaited()
        client.upload_file.assert_not_awaited()
        self.assertEqual(client.forward.await_count, 2)  # Only the explicitly rejected native forwards.

    async def test_unknown_job_state_is_not_replayed_or_rewritten_on_restore(self):
        q = self.bot.task_queue
        for state in ('sending', 'newer-format'):
            q.journal.save(app.ForwardTask(None, 'manual', None, 1, TARGET), state)
        before = q.journal.restore()
        with self.assertRaisesRegex(RuntimeError, '#2'):
            q._restore()
        self.assertEqual(q.journal.restore(), before)
        self.assertTrue(q.queue.empty())

    async def start_ambiguous_edit(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 91})
        self.bot.client.edit_message.side_effect = TimeoutError('lost acknowledgement')
        await self.enqueue(self.event(7), edited=True)
        return await self.process()

    async def test_cancel_uncertain_edit_keeps_review_but_cancels_timer(self):
        q = self.bot.task_queue
        await self.start_ambiguous_edit()
        self.assertEqual(await q.stop_tdl_tasks(), (False, 1))
        self.assertFalse(q._retry_timers)
        self.assertEqual(q.journal.reviews()[0], 1)
        await self.bot.stop()
        self.bot = self.make_bot()
        self.bot.task_queue._restore()
        self.assertTrue(self.bot.task_queue.queue.empty())
        self.assertEqual(self.bot.task_queue.journal.reviews()[0], 1)

    async def test_cancel_explicitly_rejected_edit_does_not_create_review(self):
        q = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 91})
        self.bot.client.edit_message.side_effect = app.errors.FloodWait(60)
        await self.enqueue(self.event(7), edited=True)
        await self.process()
        self.assertEqual(await q.stop_tdl_tasks(), (False, 1))
        self.assertEqual(q.journal.restore(), [])

    async def test_failed_verification_cannot_discard_ambiguous_edit(self):
        q = self.bot.task_queue
        task = await self.start_ambiguous_edit()
        timer, _ = q._retry_timers.popitem()
        timer.cancel()
        q.queue.put_nowait(task)
        self.bot.client.get_messages.return_value = None
        with self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        self.bot.client.edit_message.assert_awaited_once()
        self.assertEqual(q.journal.reviews()[0], 1)

    async def test_failed_reservation_release_preserves_copy_for_review(self):
        self.bot.client.forward.side_effect = app.errors.ChatWriteForbidden(None)
        m = self.bot.monitor_message_map()
        await self.enqueue(self.event(9))
        with patch.object(m, 'release_rejected', side_effect=sqlite3.OperationalError('unavailable')), self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        self.assertEqual(self.bot.task_queue.journal.reviews()[1][0]['message_ids'], [9])
        self.bot.client.forward.assert_awaited_once()

    async def test_rolled_back_reservation_is_not_an_uncertain_delivery(self):
        m = self.bot.monitor_message_map()
        await self.enqueue(self.event(8))
        with patch.object(m, 'reserve', side_effect=sqlite3.OperationalError('disk I/O error')), self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.process()).status, app.TaskStatus.FAILED)
        self.assertEqual(self.bot.task_queue.journal.restore(), [])
        self.bot.client.forward.assert_not_awaited()

    async def test_clipped_tdl_record_cannot_prove_success(self):
        # The full item-error marker is outside both retained diagnostic ends; no final newline.
        cmd = [sys.executable, '-c', 'import sys; sys.stdout.write("x"*12000+" S(1):8 -> T(2) error: fail "+"y"*12000)']
        ok, detail = await self.bot.tdl._forward_receipt(cmd, None)
        self.assertFalse(ok)
        self.assertIsInstance(detail, app.UnconfirmedReceipt)
        self.assertLess(len(detail), 3000)

    async def test_large_failure_batch_has_bounded_diagnostics(self):
        async def run(cmd, progress, *, on_record):
            for mid in range(1, 700):
                on_record(f'S(1):{mid} -> T(2) error: denied')
            return 0, '', ''
        with patch.object(self.bot.tdl, '_run_command', side_effect=run):
            ok, detail = await self.bot.tdl.forward_clone('manual', TARGET)
        self.assertFalse(ok)
        self.assertIsInstance(detail, app.UnconfirmedReceipt)
        self.assertLess(len(detail), 3000)
        self.assertIn('1/1', detail)

    async def test_large_source_list_preserves_admin_action_receipt(self):
        self.bot.monitor_chat_ids = list(range(SOURCE, SOURCE+600))
        ev, result = NS(sender_id=61), AsyncMock()
        with patch.object(app, 'ADMIN_IDS', [61]):
            await self.bot.run_admin_action(ev, ['/monitor', 'add', str(SOURCE+600)], result)
        text = result.await_args.args[0]
        self.assertIn('已添加', text)
        self.assertIn('601', text)
        self.assertLessEqual(len(text.encode('utf-16-le')), 8192)
        self.assertEqual(len(self.bot.monitor_chat_ids), 601)

    async def test_bot_identity_is_not_accepted_as_user_monitor(self):
        client = FakeClient()
        client.connect = AsyncMock()
        client.get_me = AsyncMock(return_value=NS(is_bot=True))
        self.bot.user_client = client
        retry = await self.bot._connect_user_monitor(client, initial=True)
        self.assertIsNone(retry)
        self.assertFalse(self.bot.is_user_monitor_active())
        client.disconnect.assert_awaited_once()


class LocalStorageAndSessionTests(unittest.TestCase):
    def test_history_links_only_to_a_recorded_target_message(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'history.json'
            history = app.ForwardLog(path)
            source_link = f'https://t.me/c/{SOURCE}/10'
            history.add(source_link, TARGET, True, target_message_id=730)
            history.add(source_link, TARGET, True)  # Manual delivery or legacy row, even for the same source.
            rows = app.ForwardLog(path).get_all()
            text, _ = history_list(rows[::-1], 1)
            self.assertEqual(text.count(f'href="https://t.me/c/{TARGET}/730"'), 1)
            self.assertIn('未取得目标消息 ID，暂无链接', text)
            self.assertEqual(text.count('旧版未记录'), 2)

    def test_older_mapping_keeps_its_target_and_unknown_media_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / 'map.sqlite3')
            with contextlib.closing(sqlite3.connect(path)) as old, old:
                old.execute('CREATE TABLE monitor_messages (source_chat_id INTEGER, source_message_id INTEGER, '
                            'target_chat_id INTEGER, target_message_id INTEGER, confirmed_at INTEGER, '
                            'sender_role TEXT, cloned_media_key TEXT, PRIMARY KEY(source_chat_id,source_message_id,target_chat_id))')
                old.execute('INSERT INTO monitor_messages VALUES (?,?,?,?,?,?,?)',
                            (SOURCE, 7, TARGET, 91, 123, 'bot', 'photo:5:False'))
            with contextlib.closing(app.MonitorMessageMap(path)) as upgraded:
                self.assertEqual(upgraded.mapped_post(SOURCE, 7, TARGET), (91, False))
                self.assertEqual(upgraded.cloned_media_keys(SOURCE, 7, TARGET), ('photo:5:False', None))
                self.assertEqual(upgraded.copy_state(SOURCE, 7, TARGET), app.TaskStatus.COMPLETED)

    def test_unconfirmed_history_survives_json_and_is_not_failure_or_success(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'history.json'
            history = app.ForwardLog(path)
            history.add('manual', TARGET, False, app.UnconfirmedReceipt('no delivery receipts'))
            rows = app.ForwardLog(path).get_all()
            self.assertFalse(rows[0]['success'])
            message, _ = history_detail(rows[0], 1, 1)
            self.assertIn('⚠️ #', message)
            self.assertIn('no delivery receipts', message)
            self.assertNotIn('✅', message)
            self.assertNotIn('❌', message)

    def test_idle_flush_retries_removal_of_expired_rows_after_read(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'history.json'
            path.write_text(json.dumps([dict(id='7', timestamp=1, date='old', to=2, success=True, **{'from': 'x'})]))
            store = app.ForwardLog(path)
            self.assertEqual(store.get_all(), [])
            with patch.object(store, '_save', return_value=False):
                self.assertFalse(store.flush())
            self.assertTrue(store.flush())
            self.assertEqual(json.loads(path.read_text()), [])

    def test_session_generator_does_not_export_a_bot_login(self):
        client = AsyncMock()
        client.get_me.return_value = NS(is_bot=True)
        client.export_session_string.return_value = 'not-a-real-session'
        output = io.StringIO()
        with patch.dict(os.environ, API_ID='1', API_HASH='dummy'), patch('pyrogram.Client') as cls, contextlib.redirect_stdout(output):
            cls.return_value.__aenter__.return_value = client
            with self.assertRaises(SystemExit):
                runpy.run_path(str(source.with_name('gen_kurigram_session.py')), run_name='__main__')
        client.export_session_string.assert_not_called()
        self.assertNotIn('KURIGRAM_USER_SESSION_STRING=', output.getvalue())
