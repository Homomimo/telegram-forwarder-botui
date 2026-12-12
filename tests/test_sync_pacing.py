import asyncio
import sqlite3
import time
import unittest
from contextlib import closing
from datetime import datetime, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from console_http import Console


class SyncPacingTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.now = time.time()
        self.queue = self.bot.task_queue
        self.journal = self.queue.journal
        patch.object(app, 'time', NS(time=lambda: self.now, monotonic=time.monotonic,
                                    strftime=time.strftime)).start()

    async def run_due(self, task):
        timer = next(handle for handle, delayed in self.queue._retry_timers.items() if delayed is task)
        self.assertGreaterEqual(self.now, task.ready_at)
        timer._run()
        timer.cancel()
        return await self.process()

    async def test_private_admin_can_configure_each_target_and_edit_window(self):
        other = TARGET + 1
        self.bot.channel_pairs = {SOURCE: (TARGET, True, 0), SOURCE + 1: (other, True, 0)}
        respond = AsyncMock(return_value=NS(id=1))
        event = NS(sender_id=9, chat_id=9, respond=respond)
        with patch.object(app, 'ADMIN_IDS', [9]):
            for args in ([str(TARGET), '5'], [str(other), '12'], ['edit', '3'], [str(other), '-1']):
                self.assertTrue(await self.bot.run_admin_action(event, ['/syncpace', *args], respond))
            await self.bot.run_admin_action(NS(sender_id=9, chat_id=-111), ['/syncpace', 'edit', '9'], respond)
            await self.bot.run_admin_action(event, ['/syncpace'], respond)
        self.journal.close()
        self.assertEqual([self.journal.sync_pacing(t)[0] for t in (TARGET, other, 0)], [5, 12, 3])
        summary = respond.await_args.args[0]
        self.assertIn(f'{TARGET}　5 秒', summary)
        self.assertIn(f'{other}　12 秒', summary)
        self.assertIn('编辑等待时间\n所有频道　3 秒', summary)

    async def test_target_interval_is_independent_and_album_is_one_queued_write(self):
        client = self.bot.client
        other = TARGET + 1
        self.journal.set_sync_interval(TARGET, 5)
        await self.enqueue(self.event(1))
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        album = self.event(2, 3, album=8)
        client.get_messages.return_value = album.messages
        await self.enqueue(album)
        task = await self.process()
        self.assertEqual(task.status, app.TaskStatus.PENDING)
        self.assertEqual(task.ready_at, self.now + 5)
        self.bot.target_chat_id = other
        await self.enqueue(self.event(4))
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual([call.args[0].id for call in client.forward.await_args_list], [[1], [4]])
        self.now += 5
        self.assertEqual((await self.run_due(task)).status, app.TaskStatus.COMPLETED)
        self.assertEqual(client.forward.await_args.args[0].id, [2, 3])
        self.assertEqual(client.forward.await_args.args[0].to_peer.channel_id, TARGET)
        self.assertEqual(self.journal.sync_pacing(TARGET)[1], self.now)

    async def test_rejected_album_is_rebuilt_with_late_member_after_restart(self):
        client = self.bot.client
        client.account_id = 31337
        album = self.event(8, 9, album=60)
        late = self.event(10, album=60)
        client.get_messages.return_value = album.messages
        rejected, sent = [], []

        async def forward(request):
            if not rejected:
                rejected.append(request.id)
                raise app.errors.FloodWait(60)
            sent.append(request.id)
            return client.forward_response(request)

        client.forward.side_effect = forward
        await self.enqueue(album)
        rejected_task = await self.process()
        self.assertEqual(rejected, [[8, 9]])
        with patch.object(app, 'MONITOR_ALBUM_WAIT', 900):
            await self.bot.enqueue_monitor_post(late, late.messages, album_member=True)
        client.get_messages.return_value = album.messages + late.messages

        await self.queue.stop()
        self.queue._restore()
        original = next(item for item in self.queue._retry_timers.values() if item.job_id == rejected_task.job_id)
        await self.process()  # The separate late observation is already queued at restore.
        self.now = original.ready_at + 1
        save = self.journal.save

        def interrupt_after_release(task, state='pending', **kwargs):
            if state == 'pending' and task.job_id == rejected_task.job_id:
                raise sqlite3.OperationalError('simulated interruption before committing the new pending state')
            return save(task, state, **kwargs)

        with patch.object(self.journal, 'save', side_effect=interrupt_after_release):
            self.assertEqual((await self.run_due(original)).status, app.TaskStatus.PENDING)
        self.assertEqual(sent, [])
        self.assertTrue(self.queue.queue.empty())
        await self.queue.stop()
        self.queue._restore()
        completed = await self.process()
        self.assertEqual((completed.job_id, completed.status), (rejected_task.job_id, app.TaskStatus.COMPLETED))
        self.assertEqual(sent, [[8, 9, 10]])
        self.assertIsNotNone(self.bot.monitor_message_map().get(SOURCE, 10, TARGET))

    async def reject_album_for_retry(self):
        client = self.bot.client
        client.account_id = 31337
        album = self.event(8, 9, album=60)
        client.get_messages.return_value = album.messages
        client.forward.side_effect = app.errors.FloodWait(60)
        await self.enqueue(album)
        task = await self.process()
        self.assertEqual(task.status, app.TaskStatus.PENDING)
        client.forward.side_effect = client.forward_response
        client.forward.reset_mock()
        return task, album

    async def test_limited_retry_holds_album_when_late_member_needs_boundary_review(self):
        task, album = await self.reject_album_for_retry()
        client = self.bot.client
        entered, release = asyncio.Event(), asyncio.Event()

        async def read(*args, **kwargs):
            entered.set()
            await release.wait()
            return album.messages

        client.get_messages.side_effect = read
        self.now = task.ready_at + 1
        worker = asyncio.create_task(self.run_due(task))
        late = self.event(10, album=60)
        late.bootstrap_since = 40
        late.message.date = datetime.fromtimestamp(40, timezone.utc)
        try:
            await asyncio.wait_for(entered.wait(), 2)
            await self.enqueue(late)
            review = self.journal.boundary_review_for(SOURCE, TARGET, [10], 60)
            self.assertIsNotNone(review)
        finally:
            release.set()
            resumed = await asyncio.wait_for(worker, 3)
        self.assertEqual(resumed.status, app.TaskStatus.PENDING)
        client.forward.assert_not_awaited()

        client.get_messages.side_effect = None
        client.get_messages.return_value = album.messages + late.messages
        await self.queue.confirm_boundary_copy(review['job_id'], 3)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)  # The existing retry owns delivery.
        client.get_messages.return_value = album.messages  # A later stale read must still include the approved member.
        self.now = resumed.ready_at + 1
        self.assertEqual((await self.run_due(resumed)).status, app.TaskStatus.PENDING)
        client.forward.assert_not_awaited()
        client.get_messages.return_value = album.messages + late.messages
        self.now = resumed.ready_at + 1
        self.assertEqual((await self.run_due(resumed)).status, app.TaskStatus.PENDING)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        client.forward.assert_awaited_once()
        self.assertEqual(client.forward.await_args.args[0].id, [8, 9, 10])

    async def test_rejected_retry_after_restart_survives_peer_timeout(self):
        first, _ = await self.reject_album_for_retry()
        await self.queue.stop()
        self.queue._restore()
        task, = self.queue._retry_timers.values()
        self.now = task.ready_at + 1
        client = self.bot.client
        with patch.object(client, 'get_input_entity', AsyncMock(side_effect=TimeoutError('temporary lookup timeout'))):
            waited = await self.run_due(task)
        self.assertEqual(waited.status, app.TaskStatus.PENDING)
        self.assertIn((first.job_id, 'retry_rejected'), [(jid, state) for jid, state, _ in self.journal.restore()])
        client.forward.assert_not_awaited()
        self.now = waited.ready_at + 1
        self.assertEqual((await self.run_due(waited)).status, app.TaskStatus.COMPLETED)
        client.forward.assert_awaited_once()
        self.assertEqual(client.forward.await_args.args[0].id, [8, 9])

    async def test_copy_delay_and_target_cooldown_survive_queue_restart(self):
        self.journal.set_sync_interval(TARGET, 8)
        await self.enqueue(self.event(1))
        await self.process()
        await self.enqueue(self.event(2))
        delayed = await self.process()
        await self.queue.stop()
        self.queue._restore()
        resumed, = self.queue._retry_timers.values()
        self.assertEqual((resumed.job_id, resumed.ready_at), (delayed.job_id, self.now + 8))
        self.assertEqual(resumed.wait_reason, '目标频道发送间隔 8 秒')
        await self.enqueue(self.event(3))
        self.assertEqual((await self.process()).ready_at, resumed.ready_at)
        self.bot.client.forward.assert_awaited_once()
        self.now += 8
        self.assertEqual((await self.run_due(resumed)).status, app.TaskStatus.COMPLETED)

    async def test_continuous_edits_extend_window_and_restart_reads_latest_once(self):
        client = self.bot.client
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {5: 86})
        self.journal.set_sync_interval(0, 3)
        await self.enqueue(self.event(5), edited=True)
        timer, = self.queue._retry_timers
        self.now += 2
        await self.enqueue(self.event(5), edited=True)
        self.now += 1
        timer._run()
        timer.cancel()
        self.assertTrue(self.queue.queue.empty())
        client.edit_message.assert_not_awaited()
        task, = self.queue._retry_timers.values()
        self.assertEqual(task.ready_at, self.now + 2)
        self.assertEqual(len(self.journal.restore()), 1)
        await self.queue.stop()
        self.queue._restore()
        resumed, = self.queue._retry_timers.values()
        self.assertEqual(resumed.ready_at, task.ready_at)
        client.get_messages.return_value.raw_text = 'final edit'
        self.now += 2
        self.assertEqual((await self.run_due(resumed)).status, app.TaskStatus.COMPLETED)
        self.assertEqual(client.edit_message.await_args.kwargs['text'], 'final edit')
        client.edit_message.assert_awaited_once()

    async def test_edit_arriving_during_source_read_prevents_stale_write(self):
        client = self.bot.client
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {5: 86})
        self.journal.set_sync_interval(0, 3)
        await self.enqueue(self.event(5), edited=True)
        task, = self.queue._retry_timers.values()
        entered, release = asyncio.Event(), asyncio.Event()

        async def read_stale(*args, **kwargs):
            entered.set()
            await release.wait()
            return NS(raw_text='stale', media=None, entities=[])

        self.now += 3
        client.get_messages.side_effect = read_stale
        processing = asyncio.create_task(self.run_due(task))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            await self.enqueue(self.event(5), edited=True)
        finally:
            release.set()
            await processing
        client.edit_message.assert_not_awaited()
        self.assertEqual(task.ready_at, self.now + 3)
        self.assertEqual(len(self.journal.restore()), 1)
        client.get_messages.side_effect = None
        client.get_messages.return_value.raw_text = 'latest'
        self.now += 3
        self.assertEqual((await self.run_due(task)).status, app.TaskStatus.COMPLETED)
        client.edit_message.assert_awaited_once()
        self.assertEqual(client.edit_message.await_args.kwargs['text'], 'latest')

    async def test_later_telegram_edit_deadline_is_shared_and_survives_restart(self):
        client = self.bot.client
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {5: 86, 6: 87})
        self.journal.set_sync_interval(TARGET, 4)
        self.journal.set_sync_interval(0, 3)
        await self.enqueue(self.event(5), edited=True)
        task, = self.queue._retry_timers.values()
        self.now += 3
        client.edit_message.side_effect = app.errors.FloodWait(20)
        await self.run_due(task)
        server_until = self.now + 20
        self.assertEqual(task.ready_at, server_until)
        self.assertEqual(self.journal.sync_pacing(TARGET)[2], server_until)
        await self.queue.stop()
        self.queue._restore()
        await self.enqueue(self.event(7))
        waiting = await self.process()
        self.assertEqual(waiting.ready_at, server_until)
        self.assertEqual(waiting.wait_reason, 'Telegram 限流')
        client.forward.assert_not_awaited()

    async def test_rejected_direct_retry_restores_only_original_account_and_nonce(self):
        client = self.bot.client
        client.account_id = 33
        self.journal.set_sync_interval(TARGET, 4)
        client.forward.side_effect = app.errors.SlowmodeWait(20)
        await self.enqueue(self.event(5))
        task = await self.process()
        original = client.forward.await_args.args[0]
        self.assertEqual(task.ready_at, self.now + 20)
        await self.queue.stop()
        self.queue._restore()
        resumed, = self.queue._retry_timers.values()
        self.assertEqual(resumed.ready_at, task.ready_at)
        client.forward.side_effect = client.forward_response
        self.now += 20
        self.assertEqual((await self.run_due(resumed)).status, app.TaskStatus.COMPLETED)
        retry = client.forward.await_args.args[0]
        self.assertEqual((retry.id, retry.random_id), (original.id, original.random_id))

    async def test_rejected_retry_with_changed_account_goes_to_review(self):
        client = self.bot.client
        client.account_id = 33
        client.forward.side_effect = app.errors.SlowmodeWait(20)
        await self.enqueue(self.event(5))
        await self.process()
        await self.queue.stop()
        client.account_id = 34
        self.queue._restore()
        resumed, = self.queue._retry_timers.values()
        self.now += 20
        self.assertEqual((await self.run_due(resumed)).status, app.TaskStatus.UNCONFIRMED)
        client.forward.assert_awaited_once()
        self.assertIsNotNone(self.journal.review(resumed.job_id))

    async def test_short_telegram_wait_does_not_shorten_local_interval(self):
        self.journal.set_sync_interval(TARGET, 10)
        self.bot.client.forward.side_effect = app.errors.SlowmodeWait(2)
        await self.enqueue(self.event(5))
        task = await self.process()
        self.assertEqual(task.ready_at, self.now + 10)
        await self.enqueue(self.event(6))
        self.assertEqual((await self.process()).ready_at, task.ready_at)
        self.bot.client.forward.assert_awaited_once()

    async def test_web_and_bot_share_settings_for_paired_and_default_targets(self):
        other = TARGET + 1
        self.bot.channel_pairs = {SOURCE: (other, True, 0)}
        self.queue.running = True
        console = Console(self.bot, app, self.journal.path.parent)
        respond = AsyncMock(return_value=NS(id=1))
        event = NS(sender_id=9, chat_id=9, respond=respond)

        with patch.object(app, 'ADMIN_IDS', [9]):
            await self.bot.run_admin_action(event, ['/syncpace', str(TARGET), '8'], respond)
            await self.bot.run_admin_action(event, ['/syncpace', 'edit', '3'], respond)
            config = (await console.command('state', {}, owner=9))['config']
            self.assertEqual(config['sync_intervals'], {str(TARGET): 8, str(other): 0})
            self.assertEqual(config['edit_window'], 3)
            self.assertEqual(await console.command('sync-pacing', {'target': str(other), 'seconds': 12, 'previous': 0}, owner=9),
                             {'ok': True})
            await console.command('sync-pacing', {'seconds': 4, 'previous': 3}, owner=9)
            await self.bot.run_admin_action(event, ['/syncpace'], respond)
            summary = respond.await_args.args[0]
            self.assertIn(f'{TARGET}　8 秒', summary)
            self.assertIn(f'{other}　12 秒', summary)
            self.assertIn('编辑等待时间\n所有频道　4 秒', summary)
            config = (await console.command('state', {}, owner=9))['config']
            self.assertEqual(config['sync_intervals'], {str(TARGET): 8, str(other): 12})
            for payload in ({'seconds': True}, {'seconds': -1}, {'seconds': 3601}, {'seconds': 2.5},
                            {'seconds': 1, 'target': '0'}, {'seconds': 1, 'target': str(other + 1)}):
                with self.subTest(payload=payload), self.assertRaises(ValueError):
                    await console.command('sync-pacing', {**payload, 'previous': 4}, owner=9)
            with self.assertRaisesRegex(ValueError, '请重新登录'):
                await console.command('sync-pacing', {'seconds': 1}, owner=10)
        self.journal.close()
        self.assertEqual([self.journal.sync_pacing(t)[0] for t in (TARGET, other, 0)], [8, 12, 4])

    async def test_web_interval_retimes_pending_copy_immediately(self):
        self.queue.running = True
        console = Console(self.bot, app, self.journal.path.parent)
        target = {'target': str(self.bot.target_chat_id)}
        await console.command('sync-pacing', {**target, 'seconds': 10, 'previous': 0})
        await self.enqueue(self.event(1))
        await self.process()
        await self.enqueue(self.event(2))
        delayed = await self.process()
        first_timer, = self.queue._retry_timers
        self.assertEqual(delayed.ready_at, self.now + 10)
        await console.command('sync-pacing', {**target, 'seconds': 20, 'previous': 10})
        self.assertTrue(first_timer.cancelled())
        self.assertEqual(delayed.ready_at, self.now + 20)
        self.bot.client.forward.assert_awaited_once()
        self.now += 1
        await console.command('sync-pacing', {**target, 'seconds': 0, 'previous': 20})
        self.assertEqual((await self.run_due(delayed)).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.bot.client.forward.await_count, 2)

    async def test_web_interval_retimes_rejected_copy_but_preserves_server_wait_after_restart(self):
        self.queue.running = True
        console = Console(self.bot, app, self.journal.path.parent)
        target = {'target': str(TARGET)}
        await console.command('sync-pacing', {**target, 'seconds': 20, 'previous': 0})
        self.bot.client.account_id = 33
        self.bot.client.forward.side_effect = app.errors.SlowmodeWait(8)
        await self.enqueue(self.event(5))
        delayed = await self.process()
        self.assertEqual(delayed.ready_at, self.now + 20)
        await console.command('sync-pacing', {**target, 'seconds': 1, 'previous': 20})
        self.assertEqual(delayed.ready_at, self.now + 8)
        await self.queue.stop()
        self.queue._restore()
        resumed, = self.queue._retry_timers.values()
        self.assertEqual(resumed.ready_at, self.now + 8)
        self.bot.client.forward.side_effect = self.bot.client.forward_response
        self.now += 8
        self.assertEqual((await self.run_due(resumed)).status, app.TaskStatus.COMPLETED)

    async def test_web_window_retimes_already_merged_edits(self):
        self.queue.running = True
        console = Console(self.bot, app, self.journal.path.parent)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {5: 86})
        await console.command('sync-pacing', {'seconds': 8, 'previous': 0})
        await self.queue.enqueue_edit(self.event(5), SOURCE, 5, TARGET)
        await self.enqueue(self.event(5), edited=True)
        await self.process()
        self.now += 2
        await self.enqueue(self.event(5), edited=True)
        delayed, = self.queue._retry_timers.values()
        self.assertEqual(delayed.ready_at, self.now + 8)
        await console.command('sync-pacing', {'seconds': 3, 'previous': 8})
        self.assertEqual(delayed.ready_at, self.now + 3)
        self.bot.client.edit_message.assert_not_awaited()
        self.bot.client.get_messages.return_value.raw_text = 'latest'
        await console.command('sync-pacing', {'seconds': 0, 'previous': 3})
        self.assertEqual((await self.run_due(delayed)).status, app.TaskStatus.COMPLETED)
        self.bot.client.edit_message.assert_awaited_once()
        self.assertEqual(self.bot.client.edit_message.await_args.kwargs['text'], 'latest')

    async def test_held_edit_keeps_original_window_and_obeys_longer_server_wait(self):
        self.bot.set_sync_pacing(0, 60)
        await self.enqueue(self.event(5), edited=True)
        held, = self.queue._retry_timers.values()
        self.now += 60
        await self.run_due(held)
        await self.queue.stop()
        self.queue._restore()
        self.now += 240
        await self.enqueue(self.event(5))
        await self.process()
        self.assertEqual(self.queue.queue.qsize(), 1)
        self.journal.save_sync_wait(TARGET, self.now + 20, self.now)
        waiting = await self.process()
        self.assertEqual(waiting.ready_at, self.now + 20)
        self.bot.client.edit_message.assert_not_awaited()
        self.now += 20
        self.assertEqual((await self.run_due(waiting)).status, app.TaskStatus.COMPLETED)
        self.bot.client.edit_message.assert_awaited_once()

    async def test_state_reads_intervals_for_100_channels_in_one_query(self):
        self.bot.channel_pairs = {SOURCE + i: (TARGET + i, True, 0) for i in range(100)}
        self.journal.set_sync_interval(TARGET + 1, 8)
        self.journal.set_sync_interval(TARGET + 100, 17)
        self.journal.set_sync_interval(0, 3)
        queries = []
        self.journal.open().set_trace_callback(queries.append)
        config = (await Console(self.bot, app, self.journal.path.parent).command('state', {}))['config']
        self.assertEqual(sum('FROM sync_pacing' in query for query in queries), 1)
        self.assertEqual(len(config['sync_intervals']), 100)
        self.assertEqual(config['edit_window'], 3)
        self.assertEqual(config['sync_intervals'][str(TARGET)], 0)
        self.assertEqual(config['sync_intervals'][str(TARGET + 1)], 8)
        self.assertNotIn(str(TARGET + 100), config['sync_intervals'])

    async def test_v119_pacing_settings_and_unclassified_deadline_survive_upgrade(self):
        with closing(sqlite3.connect(self.journal.path)) as legacy, legacy:
            legacy.execute('CREATE TABLE sync_pacing(target INTEGER PRIMARY KEY, seconds INTEGER NOT NULL DEFAULT 0, '
                           'last_write REAL NOT NULL DEFAULT 0, server_until REAL NOT NULL DEFAULT 0, '
                           'forward_until REAL NOT NULL DEFAULT 0)')
            legacy.execute('INSERT INTO sync_pacing(target, seconds, server_until) VALUES(?, ?, ?)',
                           (TARGET, 12, self.now + 30))
            legacy.execute('INSERT INTO sync_pacing(target, seconds) VALUES(0, 6)')
        self.assertEqual(self.journal.sync_pacing(0)[0], 6)
        self.assertEqual(self.journal.sync_pacing(TARGET)[0], 12)
        self.bot.set_sync_pacing(TARGET, 0)
        self.assertEqual(self.queue.sync_write_at(TARGET)[0], self.now + 30)
