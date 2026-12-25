"""Exercise the TDL production listener and publisher without sending Telegram posts."""

import asyncio
import json
import sqlite3
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import accounts
import relay_delivery
from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from queue_view import forward_task, render_queue_status, unified_queue
from tdl_monitor import TDLMonitor
from console_http import Console
from telegram_client import AUTOMATIC_CURSOR, RelayClient, _ChannelUpdates

ForwardLog = app.ForwardLog


class TDLAutomationTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.bot.console_data = Path(app.MONITOR_MAP_FILE).parent
        (accounts.tdl_home(self.bot.console_data) / ".tdl").mkdir(parents=True)
        self.monitor = self.bot.tdl_monitor = TDLMonitor(self.bot, self.bot.console_data)
        self.monitor._actor = 42
        self.monitor.process = SimpleNamespace(returncode=None)
        self.bot.register_monitor_events(self.monitor, tdl=True)
        self.bot.monitor_route = AsyncMock(side_effect=AssertionError("legacy publisher was called"))
        self.bot.report_copy_success = AsyncMock()

    def task(self, messages, album=None):
        task = app.ForwardTask(
            None, f"https://t.me/c/{SOURCE}/{messages[0]}", None, SOURCE, TARGET,
            mode="monitor_copy", source_chat_id=SOURCE, message_ids=messages,
            grouped_id=album, album_event_ids=messages if album else None,
        )
        self.bot.task_queue.journal.save(task)
        return task

    @staticmethod
    def reply(command, *, rate=None, receipt=True, slow=False):
        def option(name):
            return command[command.index(name) + 1]
        intent = Path(option("--relay-intent"))
        token, ids = option("--relay-token"), list(map(int, option("--relay-members").split(",")))
        assert option("--relay-actor") == "42"
        intent.write_text(token, "ascii")
        if rate is not None:
            intent.with_suffix(".rejected").write_text(json.dumps(
                dict(token=token, at=int(time.time()), wait=rate, slow=slow)), "ascii")
        if receipt:
            source = int(option("--from").split("/")[-2])
            edit_target = int(option("--relay-edit-target")) if "--relay-edit-target" in command else None
            Path(option("--relay-receipt")).write_text("".join(
                json.dumps({"version": 1, "token": token, "actor": 42, "from": source, "to": TARGET,
                            "source": mid, "target": edit_target or 700 + mid,
                            "operation": "edit" if edit_target else "send"}) + "\n"
                for mid in ids), "ascii")
        return 0, "", ""

    def use_kurigram(self):
        self.bot.listener_engine = 'kurigram'
        self.monitor._actor = None
        self.bot.register_monitor_events(self.monitor, tdl=True)
        self.monitor.session.parent.mkdir(parents=True)
        self.monitor.session.touch()
        user = RelayClient.__new__(RelayClient)
        user._init_channel_monitor()
        user._client = SimpleNamespace(me=SimpleNamespace(id=77), is_connected=True)
        user.disconnect = AsyncMock()
        with patch.multiple(app, USER_MONITOR_ENABLED=True, RelayClient=lambda *a, **kw: user):
            self.bot.user_client = self.bot.prepare_user_monitor(saved_credentials=(1, 'hash', 'session'))
        self.bot.user_monitor_running = True
        self.bot.task_queue._restore()

        def run(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            return self.reply(command)

        self.bot.tdl._run_command = AsyncMock(side_effect=run)
        return user

    async def test_ordered_worker_keeps_failed_head_until_explicit_retry(self):
        user = self.use_kurigram()
        queue = self.bot.task_queue
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        self.bot.report_monitor_status = AsyncMock()
        calls = []
        fail = True

        async def publish(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            mid = int(command[command.index('--relay-members') + 1])
            calls.append(mid)
            if fail:
                return 1, '', 'no intent'
            return self.reply(command)

        self.bot.tdl._run_command = AsyncMock(side_effect=publish)
        later = self.task([105])
        first = self.task([101])
        first.retries = len(app.COPY_RETRY_DELAYS)
        queue.queue.put_nowait(later)
        queue.queue.put_nowait(first)
        await queue.start()
        async with asyncio.timeout(5):
            while not queue.journal.review(first.job_id) or queue.active_tasks():
                await asyncio.sleep(0.01)
        self.assertEqual(calls, [101])
        self.assertIn(f'等待前序任务 #{first.job_id}', forward_task(self.bot, later.job_id)['progress'])
        console = Console(self.bot, app, self.bot.console_data)
        filters = dict(queue_filter='forward', queue_route=f'{SOURCE}:{TARGET}')
        tasks = (await console.command('state', filters))['tasks']
        self.assertEqual(tasks['items'][0]['blocked_by'], first.job_id)
        self.assertEqual(tasks['tab_counts']['review'], 1)
        filters['queue_route'] = f'{SOURCE}:{TARGET + 1}'
        tasks = (await console.command('state', filters))['tasks']
        self.assertEqual(tasks['total'], 0)
        self.assertEqual(tasks['counts']['review'], 1)
        self.assertEqual(queue.journal.resolve_reviews(), 0)
        self.assertTrue(forward_task(self.bot, first.job_id)['can_retry'])
        fail = False
        self.bot.resolve_copy(first.job_id, 'retry', 61)
        await asyncio.wait_for(queue.queue.join(), 5)
        self.assertEqual(calls, [101, 101, 105])
        self.assertEqual(queue.journal.restore(), [])

    async def test_locked_queue_recovers_heads_before_and_after_dispatch_without_replay(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        queue = self.bot.task_queue
        queue.journal.open().execute('PRAGMA busy_timeout=20')
        self.bot.report_monitor_status = AsyncMock()
        locker = sqlite3.connect(queue.journal.path)
        self.addCleanup(locker.close)
        calls = []

        def send(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            mid = int(command[command.index('--relay-members') + 1])
            calls.append(mid)
            result = self.reply(command, receipt=mid != 104)
            if mid in (102, 104):
                locker.execute('BEGIN IMMEDIATE')
            return result

        self.bot.tdl._run_command.side_effect = send
        tasks = [self.task([mid]) for mid in range(101, 106)]
        for task in tasks:
            queue.queue.put_nowait(task)
        locker.execute('BEGIN IMMEDIATE')
        try:
            with self.assertLogs(app.logger, 'ERROR'):
                await queue.start()
                for index in (0, 1, 3):
                    head = tasks[index]
                    async with asyncio.timeout(5):
                        while head.job_id not in queue._store_wait or queue.active_tasks():
                            await asyncio.sleep(0.01)
                    locker.rollback()
                    self.assertIn('核对', forward_task(self.bot, head.job_id)['progress'])
                    await queue._recover_copy_heads()
        finally:
            locker.rollback()
        self.assertEqual(calls, [101, 102, 103, 104])
        self.assertIsNotNone(queue.journal.review(tasks[3].job_id))
        self.assertIsNone(queue.next_ready())
        await self.bot.admission_alerts.refresh([], 1)
        self.assertEqual([r['ids'] for r in self.bot.admission_alerts.pending()], [[104]])

    async def test_history_write_lock_yields_and_never_republishes(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        queue = self.bot.task_queue
        log = self.bot.forward_log = ForwardLog(self.bot.console_data / 'history.json')
        task = self.task([18])
        with log._history_db() as db:
            db.execute('BEGIN IMMEDIATE')
            with self.assertLogs(app.logger, 'ERROR'):
                runner = asyncio.create_task(queue._run_task(task))
                await asyncio.sleep(0.05)
                self.assertFalse(runner.done())
                await asyncio.wait_for(runner, 3)
            self.assertIn(task.job_id, queue._store_wait)
            self.assertEqual(log.get_all(), [])
            self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 18, TARGET), 718)
            calls = self.bot.tdl._run_command.await_count
            with self.assertLogs(app.logger, 'WARNING'):
                await queue._recover_copy_heads()
        await queue._recover_copy_heads()
        self.assertEqual(self.bot.tdl._run_command.await_count, calls)
        self.assertFalse(queue.journal.restore())
        self.assertEqual(log.dashboard_history(0)[1], 1)
        self.assertTrue(await asyncio.to_thread(log.flush))

    async def test_edit_and_held_edit_recover_after_queue_write_lock(self):
        self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        queue = self.bot.task_queue
        queue.journal.open().execute('PRAGMA busy_timeout=20')
        maps = self.bot.monitor_message_map()
        maps.remember(SOURCE, TARGET, {10: 710}, 'tdl:42')
        await self.enqueue(self.event(11), edited=True)
        await self.process()
        maps.remember(SOURCE, TARGET, {11: 711}, 'tdl:42')
        await self.enqueue(self.event(10), edited=True)
        locker = sqlite3.connect(queue.journal.path)
        try:
            locker.execute('BEGIN IMMEDIATE')
            with self.assertLogs(app.logger, 'WARNING'):
                await queue.start()
                await asyncio.wait_for(queue.queue.join(), 4)
                await queue.reconcile_early_edits(SimpleNamespace(source_chat_id=SOURCE, target_chat_id=TARGET),
                                                  {11: 711})
            self.assertEqual(queue.snapshot()['counts']['store'], 1)
            self.assertTrue(queue.snapshot()['retrying_held'])
        finally:
            locker.close()
        await queue._recover_copy_heads()
        await asyncio.wait_for(queue.queue.join(), 4)
        self.assertFalse(queue.journal.restore())
        self.assertEqual(queue._early_edit_count, 0)
        edits = [call.args[0] for call in self.bot.tdl._run_command.await_args_list
                 if '--relay-edit-target' in call.args[0]]
        self.assertCountEqual([cmd[cmd.index('--relay-edit-target') + 1] for cmd in edits], ['710', '711'])
        self.assertFalse(self.bot.admission_alerts.snapshot()['pending'])

    async def test_held_edits_recover_independently_after_promotion_failure(self):
        self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        queue = self.bot.task_queue
        pairs = {11: 711, 12: 712}
        for mid in pairs:
            await self.enqueue(self.event(mid), edited=True)
            await self.process()
        self.bot.monitor_message_map().remember(SOURCE, TARGET, pairs, 'tdl:42')
        refresh = queue.refresh_deadline

        def fail_second(task):
            if task.message_ids == [12]:
                raise sqlite3.OperationalError('deadline unavailable')
            refresh(task)

        with patch.object(queue, 'refresh_deadline', side_effect=fail_second), self.assertLogs(app.logger, 'WARNING'):
            await queue.reconcile_early_edits(SimpleNamespace(source_chat_id=SOURCE, target_chat_id=TARGET), pairs)
        self.assertEqual(queue._early_edit_count, 0)
        self.assertEqual(len(queue._store_wait), 1)
        self.assertIn((SOURCE, 11, TARGET), queue._edits)
        await queue._recover_copy_heads()
        self.assertFalse(queue._store_wait)
        self.assertFalse(queue._early_retry)
        self.assertEqual(len(queue._edits), 2)
        await self.process()
        await self.process()
        self.assertFalse(queue.journal.restore())

    async def test_broken_head_does_not_block_another_target(self):
        queue = self.bot.task_queue
        first = self.task([11])
        later = self.task([12])
        independent = self.task([13])
        independent.target_chat_id = TARGET + 1
        queue.journal.save(independent)
        queue._store_wait.update({task.job_id: task for task in (first, later, independent)})
        restore = queue._restore_rows

        def fail_first(rows, *, startup):
            if rows[0][0] == first.job_id:
                raise sqlite3.OperationalError('receipt busy')
            restore(rows, startup=startup)

        with patch.object(queue, '_restore_rows', side_effect=fail_first), self.assertLogs(app.logger, 'WARNING'):
            await queue._recover_copy_heads()
        self.assertEqual(set(queue._store_wait), {first.job_id, later.job_id})
        self.assertEqual([task.job_id for task in queue.queue._queue], [independent.job_id])
        await queue._recover_copy_heads()
        self.assertEqual(set(queue._store_wait), {later.job_id})

    async def test_duplicate_copy_cannot_swallow_edit_after_dispatch(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        queue = self.bot.task_queue
        first = self.task([12])
        command = relay_delivery.prepare_automatic_clone(self.bot, first, 42, {12: 123})
        queue.journal.save(first, 'sending')
        self.reply(command)
        event = self.event(12)
        event.message.edit_date = True
        await self.enqueue(event)
        self.assertEqual([task.mode for task in queue.queue._queue], ['monitor_copy', 'monitor_edit'])
        await queue._recover_copy_heads()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 12, TARGET), 712)
        await self.process()
        await self.process()
        self.assertFalse(queue.journal.restore())
        edits = [call for call in self.bot.tdl._run_command.await_args_list if '--relay-edit-target' in call.args[0]]
        self.assertEqual(len(edits), 1)

    async def test_retry_and_album_survive_restart_without_blocking_other_targets(self):
        self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        queue = self.bot.task_queue
        album = self.task([12, 13], album=5)
        later = self.task([14])
        other = self.task([25])
        other.target_chat_id = TARGET + 1
        queue.journal.save(other)
        queue.defer_until(album, time.time() + 60, reason='等待源相册')
        await queue.stop()
        queue._restore()
        ready = queue.next_ready()
        self.assertEqual(ready.job_id, other.job_id)
        queue.queue.task_done()
        self.assertIsNone(queue.next_ready())
        self.assertIn(f'#{album.job_id}', forward_task(self.bot, later.job_id)['progress'])

    async def test_flood_wait_is_active_even_when_final_checkpoint_is_locked(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        queue = self.bot.task_queue
        queue.journal.open().execute('PRAGMA busy_timeout=20')
        locker = sqlite3.connect(queue.journal.path)

        def reject(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            result = self.reply(command, rate=300, receipt=False)
            locker.execute('BEGIN IMMEDIATE')
            return result

        self.bot.tdl._run_command.side_effect = reject
        await self.enqueue(self.event(17))
        try:
            with self.assertLogs(app.logger, 'ERROR'):
                await queue.start()
                await asyncio.wait_for(queue.queue.join(), 4)
            self.assertGreater(self.bot.tdl_queue.blocked_until, time.time() + 280)
        finally:
            locker.close()
        await queue._recover_copy_heads()
        self.assertGreater(queue.journal.sync_pacing(0)[2], time.time() + 280)
        self.assertEqual(len(queue._retry_timers), 1)
        self.assertFalse(queue.queue.available.is_set())

    async def test_stop_prevents_restart_of_stranded_edit_before_dispatch(self):
        self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {17: 717}, 'tdl:42')
        queue = self.bot.task_queue
        edit = self.task([17])
        edit.mode = 'monitor_edit'
        relay_delivery.prepare_automatic_clone(self.bot, edit, 42, {17: 0}, edit_target=717)
        queue.journal.save(edit, 'sending')
        await queue.stop_tdl_tasks()
        await queue.stop()
        queue._restore()
        self.assertTrue(queue.queue.empty())
        self.assertFalse(queue._retry_timers)
        self.assertTrue(queue.journal.review(edit.job_id)['retry_safe'])
        self.bot.tdl._run_command.assert_not_awaited()

    async def test_temporary_receipt_outage_recovers_without_restart_or_resend(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        self.bot.report_monitor_status = AsyncMock()
        queue = self.bot.task_queue
        await self.enqueue(self.event(18))
        with patch.object(relay_delivery, 'read_receipts', side_effect=relay_delivery.ReceiptUnavailable('busy')):
            with self.assertLogs(app.logger, 'ERROR'):
                task = await self.process()
            await queue._recover_copy_heads()
            self.assertIsNotNone(queue.journal.review(task.job_id))
        calls = self.bot.tdl._run_command.await_count
        await queue._recover_copy_heads()
        self.assertFalse(queue.journal.restore())
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 18, TARGET), 718)
        self.assertEqual(self.bot.tdl._run_command.await_count, calls)

    async def test_slow_mode_delays_only_its_target_and_counts_no_retry(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        queue = self.bot.task_queue
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        task = self.task([18])

        def slow(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            return self.reply(command, rate=90, receipt=False, slow=True)

        self.bot.tdl._run_command = AsyncMock(side_effect=slow)
        await self.bot.process_monitor_task(task)
        self.assertGreater(task.ready_at, time.time() + 80)
        self.assertEqual(task.retries, 0)
        self.assertLess(queue.sync_write_at(TARGET + 1)[0], time.time())
        self.assertEqual(self.bot.tdl_queue.blocked_until, 0)

    async def test_gap_blocks_single_post_and_earlier_difference_wins(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        queue = self.bot.task_queue
        state = _ChannelUpdates(10, caught_up=True)
        state.through = 13
        state.ahead.add(13)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = state
        later = self.task([103])
        with patch.object(user, '_start_channel_recovery') as recover:
            await self.bot.process_monitor_task(later)
            recover.assert_called_once()
        self.bot.tdl._run_command.assert_not_awaited()
        self.assertIn('补拉', later.wait_reason)
        earlier = self.task([101])
        queue.queue.put_nowait(earlier)
        self.assertEqual(queue.next_ready().job_id, earlier.job_id)
        queue.queue.task_done()

    async def test_mixed_sources_order_by_date_then_source_and_ignore_pending_edits(self):
        self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        queue = self.bot.task_queue
        first = self.task([30])
        first.source_date = 101
        queue.journal.save(first)
        other = self.task([80])
        other.source_date = 100
        other.source_chat_id = SOURCE + 1
        queue.journal.save(other)
        self.assertEqual(queue.journal.copy_heads()[TARGET], (other.job_id, 1))
        other.source_date = 101
        queue.journal.save(other)
        self.assertEqual(queue.journal.copy_heads()[TARGET], (first.job_id, 1))
        await self.enqueue(self.event(30), edited=True)
        self.assertEqual(len(queue.journal.restore()), 2)

    async def test_earlier_album_member_reorders_mixed_sources_before_and_after_restart(self):
        user = self.use_kurigram()
        queue = self.bot.task_queue
        self.bot.monitor_chat_ids = [SOURCE, SOURCE + 1]
        self.bot.prepare_listener_cursors(1)
        self.assertTrue(queue.journal.ordered)
        for channel in self.bot.monitor_chat_ids:
            user._channel_updates[AUTOMATIC_CURSOR, channel] = _ChannelUpdates(10, caught_up=True, checked_at=400)

        for first, other, other_stamp, manual in ((21, 50, 101, False), (31, 60, 100, True)):
            task = self.task([first + 1], album=first)
            task.source_date = 102
            task.retries = 2
            queue.defer_album(task, ValueError('incomplete'))
            single = self.event(other, channel=SOURCE + 1)
            single.client = user
            single.message.date = datetime.fromtimestamp(other_stamp, timezone.utc)
            await self.enqueue(single)

            album = self.event(first, first + 1, album=first)
            album.client = user
            for member, stamp in zip(album.messages, (100, 102)):
                member.date = datetime.fromtimestamp(stamp, timezone.utc)
            user.get_input_entity = album.get_input_chat
            user.get_messages = AsyncMock(return_value=album.messages)
            if manual:
                await queue.recover_album(task.job_id, 2)
            else:
                await self.enqueue(album)
            self.assertEqual(queue.journal.copy_heads()[TARGET][0], task.job_id)
            await queue.stop()
            queue._restore()
            ready = queue.next_ready()
            self.assertEqual((ready.job_id, ready.source_date, ready.message_ids), (task.job_id, 100, [first, first + 1]))
            self.assertEqual(ready.link, f'https://t.me/c/{SOURCE}/{first}')
            await queue._process_task(ready)
            queue.queue.task_done()
            self.assertEqual(ready.status, app.TaskStatus.COMPLETED)
            following = queue.next_ready()
            self.assertEqual(following.message_ids, [other])
            await queue._process_task(following)
            queue.queue.task_done()
            self.assertEqual(following.status, app.TaskStatus.COMPLETED)
        commands = [call.args[0] for call in self.bot.tdl._run_command.await_args_list if '--relay-members' in call.args[0]]
        self.assertEqual([cmd[cmd.index('--relay-members') + 1] for cmd in commands], ['21,22', '50', '31,32', '60'])

    async def test_shared_flood_wait_and_uncertain_receipts_never_allow_blind_retry(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        queue = self.bot.task_queue
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        task = self.task([11])

        def limited(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            return self.reply(command, rate=180, receipt=False)

        self.bot.tdl._run_command = AsyncMock(side_effect=limited)
        await self.bot.process_monitor_task(task)
        self.assertGreater(queue.journal.sync_pacing(0)[2], time.time() + 160)
        self.assertEqual(task.retries, 0)
        self.assertGreater(queue.sync_write_at(TARGET + 1)[0], time.time() + 160)
        unknown = self.task([12])
        queue.journal.save(unknown, 'review')
        with self.assertRaises(ValueError):
            self.bot.resolve_copy(unknown.job_id, 'retry', 61)

    async def test_restart_installs_longest_edit_flood_wait_before_earlier_work(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {33: 833, 34: 834, 35: 835}, 'tdl:42')
        await self.enqueue(self.event(33), edited=True)
        for mid, wait in ((34, 180), (35, 60)):
            edit = self.task([mid])
            edit.mode = 'monitor_edit'
            command = relay_delivery.prepare_automatic_clone(self.bot, edit, 42, {mid: 0}, edit_target=800 + mid)
            self.reply(command, rate=wait, receipt=False)
            queue.journal.save(edit, 'sending')
        await queue.stop()
        self.bot.prepare_listener_cursors(int(time.time()))
        queue._restore()
        self.assertGreater(self.bot.tdl_queue.blocked_until, time.time() + 160)
        self.assertEqual(queue.journal.sync_pacing(0)[2], self.bot.tdl_queue.blocked_until)
        first = await asyncio.wait_for(self.process(), 3)
        self.assertEqual(first.message_ids, [33])
        self.assertEqual(first.status, app.TaskStatus.PENDING)
        self.assertGreater(first.ready_at, time.time() + 160)
        self.bot.tdl._run_command.assert_not_awaited()

    async def test_restart_keeps_edit_slow_mode_local_to_its_target(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        maps = self.bot.monitor_message_map()
        maps.remember(SOURCE, TARGET, {33: 833}, 'tdl:42')
        maps.remember(SOURCE, TARGET + 1, {34: 834}, 'tdl:42')
        await self.enqueue(self.event(33), edited=True)
        edit = self.task([34])
        edit.mode, edit.target_chat_id = 'monitor_edit', TARGET + 1
        command = relay_delivery.prepare_automatic_clone(self.bot, edit, 42, {34: 0}, edit_target=834)
        self.reply(command, rate=90, receipt=False, slow=True)
        queue.journal.save(edit, 'pending')
        await queue.stop()
        self.bot.prepare_listener_cursors(int(time.time()))
        queue._restore()
        self.assertGreater(queue.sync_write_at(TARGET + 1)[0], time.time() + 75)
        self.assertEqual(self.bot.tdl_queue.blocked_until, 0)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual((await self.process()).status, app.TaskStatus.PENDING)
        self.assertEqual(self.bot.tdl._run_command.await_count, 2)  # identity and the unaffected edit

    async def test_kurigram_post_and_edit_use_the_tdl_publisher(self):
        user = self.use_kurigram()
        journal = self.bot.task_queue.journal
        journal.save_channel_pts(AUTOMATIC_CURSOR, SOURCE, 10, 20)
        message = app.types.Message(id=21, peer_id=app.types.PeerChannel(channel_id=SOURCE),
                                    post=True, message='original', date=40)
        new = app.types.UpdateNewChannelMessage(message=message, pts=11, pts_count=1)
        await user._receive_channel_update(SOURCE, new, {})
        await user._receive_channel_update(SOURCE, new, {})
        self.assertEqual(self.bot.task_queue.queue.qsize(), 1)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.bot.monitor_message_map().sender_role(SOURCE, 21, TARGET), 'tdl:42')
        message.edit_date = 42
        message.message = 'updated'
        edit = app.types.UpdateEditChannelMessage(message=message, pts=12, pts_count=1)
        await user._receive_channel_update(SOURCE, edit, {})
        self.assertEqual(journal.channel_pts(AUTOMATIC_CURSOR, SOURCE), 12)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.bot.tdl._run_command.await_count, 3)
        command = self.bot.tdl._run_command.await_args.args[0]
        self.assertEqual(command[command.index('--relay-edit-target') + 1], '721')

        replacement = self.monitor.session.with_suffix('.new')
        replacement.touch()
        replacement.replace(self.monitor.session)
        self.bot.tdl._run_command = AsyncMock(return_value=(0, '{"actor":77}', ''))
        edit.pts = 13
        await user._receive_channel_update(SOURCE, edit, {})
        self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        self.bot.tdl._run_command.assert_awaited_once()
        self.assertEqual(self.bot.tdl._run_command.await_args.args[0][-1], 'relay-identity')

    async def test_unavailable_tdl_publisher_defers_before_reserving_a_copy(self):
        self.use_kurigram()
        self.bot.tdl._run_command = AsyncMock(return_value=(0, '{}', ''))
        task = self.task([28])
        await self.bot.process_monitor_task(task)
        self.assertIsNone(task.auto_tdl_attempt)
        self.assertIn('TDL 转发账号未就绪', forward_task(self.bot, task.job_id)['progress'])
        self.assertEqual(self.bot.monitor_message_map().copy_state(SOURCE, 28, TARGET), app.TaskStatus.PENDING)

    async def test_live_stop_filters_delayed_posts_and_holds_same_second_album(self):
        user = self.use_kurigram()
        queue = self.bot.task_queue
        queue.journal.save_channel_pts(AUTOMATIC_CURSOR, SOURCE, 10, 20)
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, post_id=20, caught_up=True)
        with patch('task_journal.time.time', return_value=110):
            self.assertEqual(await queue.stop_tdl_tasks(), (False, 0))
        peer = app.types.PeerChannel(channel_id=SOURCE)
        for mid, date, group in ((21, 109, None), (22, 110, 7), (23, 110, 7), (24, 111, None)):
            message = app.types.Message(id=mid, peer_id=peer, post=True, message='post', date=date, grouped_id=group)
            update = app.types.UpdateNewChannelMessage(message=message, pts=mid - 10, pts_count=1)
            aggregate = await user._receive_channel_update(SOURCE, update, {})
            if group:
                self.assertFalse(aggregate)
        self.assertEqual(queue.journal.channel_pts(AUTOMATIC_CURSOR, SOURCE), 14)
        self.assertEqual(queue.journal.channel_post_id(AUTOMATIC_CURSOR, SOURCE), 24)
        rows = [(status, row['message_ids'], row.get('boundary_review'))
                for _, status, row in queue.journal.restore()]
        self.assertEqual(rows, [('review', [22, 23], 'stop'), ('pending', [24], None)])
        self.assertIsNone(queue.next_ready())
        self.bot.tdl._run_command.assert_not_awaited()

    async def test_empty_bootstrap_preserves_activation_second_for_live_and_restarted_difference(self):
        user = self.use_kurigram()
        queue = self.bot.task_queue
        self.bot.monitor_chat_ids = []
        user._watch_peer = AsyncMock(return_value=app.types.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        peer = app.types.PeerChannel(channel_id=SOURCE)
        missed = app.types.Message(id=22, peer_id=peer, post=True, message='missed', date=110)
        user._client.invoke = AsyncMock(side_effect=[
            SimpleNamespace(full_chat=SimpleNamespace(id=SOURCE, pts=10)),
            app.types.updates.ChannelDifferenceEmpty(pts=10, final=True),
            app.types.updates.ChannelDifference(pts=12, final=True, new_messages=[missed],
                                                other_updates=[], chats=[], users=[]),
        ])
        with patch.object(app, 'time', SimpleNamespace(time=lambda: 110)):
            self.bot.update_channels(sources=[SOURCE])
        await asyncio.wait_for(user._channel_updates[AUTOMATIC_CURSOR, SOURCE].recovery, 3)
        self.assertIsNone(queue.journal.channel_bootstrap_since(AUTOMATIC_CURSOR, SOURCE))
        live = app.types.Message(id=21, peer_id=peer, post=True, message='live', date=110)
        await user._receive_channel_update(SOURCE, app.types.UpdateNewChannelMessage(message=live, pts=11, pts_count=1), {})
        queue.journal.close()
        user._channel_updates.clear()
        user.resume_channel_updates(since=120)
        await asyncio.wait_for(user._channel_updates[AUTOMATIC_CURSOR, SOURCE].recovery, 3)
        self.assertEqual(queue.journal.channel_pts(AUTOMATIC_CURSOR, SOURCE), 12)
        self.assertEqual([(status, row['message_ids'], row.get('boundary_review'))
                          for _, status, row in queue.journal.restore()],
                         [('review', [21], 'bootstrap'), ('review', [22], 'bootstrap')])
        self.assertTrue(queue.queue.empty())

        # Rebinding an existing source is different from starting its first scan.
        with patch.object(app, 'time', SimpleNamespace(time=lambda: 130)):
            self.bot.update_channels(target=TARGET + 1)
        for mid, date in ((23, 130), (24, 131)):
            post = app.types.Message(id=mid, peer_id=peer, post=True, message='new route', date=date)
            update = app.types.UpdateNewChannelMessage(message=post, pts=mid - 10, pts_count=1)
            await user._receive_channel_update(SOURCE, update, {})
        self.assertEqual([row['message_ids'] for _, _, row in queue.journal.restore()], [[21], [22], [24]])
        self.assertEqual(queue.queue.get_nowait().target_chat_id, TARGET + 1)
        queue.queue.task_done()

    async def test_live_and_recovered_edits_apply_the_same_stop_time_to_edit_date(self):
        user = self.use_kurigram()
        queue = self.bot.task_queue
        queue.journal.save_channel_pts(AUTOMATIC_CURSOR, SOURCE, 10, 20)
        self.bot.prepare_listener_cursors(1)
        state = _ChannelUpdates(10, post_id=20, caught_up=True)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = state
        user._watch_peer = AsyncMock(return_value=app.types.InputPeerChannel(channel_id=SOURCE, access_hash=1))
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {19: 719}, 'tdl:42')
        with patch('task_journal.time.time', return_value=110):
            await queue.stop_tdl_tasks()

        cases = [('live', 109), ('difference', 109), ('snapshot', 109), ('live', 111), ('difference', 112)]
        for pts, (path, stamp) in enumerate(cases, start=11):
            message = app.types.Message(id=19, peer_id=app.types.PeerChannel(channel_id=SOURCE),
                                        date=95, edit_date=stamp, post=True, message='edited')
            event = app.types.UpdateNewChannelMessage if path == 'snapshot' else app.types.UpdateEditChannelMessage
            update = event(message=message, pts=pts, pts_count=1)
            if path != 'difference':
                await user._receive_channel_update(SOURCE, update, {})
            else:
                user._channel_difference = AsyncMock(return_value=app.types.updates.ChannelDifference(
                    pts=pts, final=True, new_messages=[], other_updates=[update], chats=[], users=[]))
                user._start_channel_recovery(AUTOMATIC_CURSOR, SOURCE, state)
                await asyncio.wait_for(state.recovery, 3)
            self.assertEqual(queue.journal.channel_pts(AUTOMATIC_CURSOR, SOURCE), pts)
            if stamp < 110:
                self.assertEqual(queue.journal.restore(), [])
                self.bot.tdl._run_command.assert_not_awaited()
            else:
                self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
                command = self.bot.tdl._run_command.await_args.args[0]
                self.assertEqual(command[command.index('--relay-edit-target') + 1], '719')

    async def test_kurigram_reads_album_without_tdl_listener(self):
        user = self.use_kurigram()
        event = self.event(21, 22, album=99)
        user.get_input_entity = event.get_input_chat
        user.get_messages = AsyncMock(return_value=event.messages)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        task = self.task([21, 22], album=99)
        await self.bot.process_monitor_task(task)
        self.assertEqual(task.status, app.TaskStatus.COMPLETED)
        user.get_messages.assert_awaited()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 22, TARGET), 722)

    async def test_protected_source_upload_receipt_is_counted_once(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        self.bot.report_monitor_status = AsyncMock()
        log = self.bot.forward_log = ForwardLog(self.bot.console_data / 'history.json')
        def publish(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            self.reply(command)
            path = Path(command[command.index('--relay-receipt') + 1])
            row = json.loads(path.read_text())
            row['route'] = 'protected_upload'
            path.write_text(json.dumps(row), 'ascii')
            return 0, '', ''
        self.bot.tdl._run_command.side_effect = publish
        await self.enqueue(self.event(23))
        task = await self.process()
        self.assertEqual(task.status, app.TaskStatus.COMPLETED)
        self.assertFalse(self.bot.task_queue._retry_timers)
        self.assertFalse(self.bot.task_queue.journal.restore())
        records, count = log.dashboard_history(0)
        self.assertEqual(count, 1)
        self.assertIn('源帖内容保护', records[0]['route'])
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 23, TARGET), 723)
        await asyncio.to_thread(log.flush)

    async def test_media_mode_only_changes_new_attempts_after_confirmation(self):
        self.use_kurigram()
        self.bot.task_queue.running = True
        console = Console(self.bot, app, self.bot.console_data)
        task = self.task([18])
        command = relay_delivery.prepare_automatic_clone(self.bot, task, 42, {18: 123})
        self.assertNotIn('--relay-upload', command)
        request = dict(mode='upload', previous='auto', confirmed=True)
        with self.assertRaises(ValueError):
            await console.command('clone-media', dict(request, confirmed=False))
        with self.assertRaises(ValueError):
            await console.command('clone-media', dict(request, mode='unknown'))
        await console.command('clone-media', request)
        self.assertEqual(json.loads((self.bot.console_data / 'clone-media.json').read_text()), 'upload')
        self.assertNotIn('--relay-upload', command)
        next_command = relay_delivery.prepare_automatic_clone(self.bot, self.task([19]), 42, {19: 124})
        self.assertIn('--relay-upload', next_command)
        with self.assertRaises(ValueError):
            await console.command('clone-media', request)
        with patch.object(accounts, 'private_write', side_effect=OSError):
            with self.assertRaises(OSError):
                self.bot.set_clone_media_mode('auto', 'upload')
        self.assertEqual(self.bot.clone_media_mode, 'upload')

    async def test_listener_switch_keeps_progress_and_rejects_stale_confirmation(self):
        user = self.use_kurigram()
        queue = self.bot.task_queue
        queue.running = True
        queue.journal.save_channel_pts('tdl:42', SOURCE, 10, 20)
        self.bot.prepare_listener_cursors(100)
        self.assertEqual(queue.journal.channel_pts(user.channel_listener, SOURCE), 10)
        queue.journal.save_channel_pts(user.channel_listener, SOURCE, 11, 21)
        self.monitor.run = asyncio.Event().wait
        console = Console(self.bot, app, self.bot.console_data)
        request = dict(engine='tdl', previous='kurigram', confirmed=True)
        with self.assertRaises(ValueError):
            await console.command('listener-engine', dict(request, confirmed=False))
        with patch.object(self.monitor, 'session', self.monitor.session.with_suffix('.missing')):
            with self.assertRaisesRegex(ValueError, '登录 TDL'):
                await console.command('listener-engine', request)
        self.assertTrue(user._watches_channel(SOURCE))
        await console.command('listener-engine', request)
        self.monitor._actor = 42
        self.assertFalse(user._watches_channel(SOURCE))
        self.assertTrue(self.monitor._watches_channel(SOURCE))
        self.assertEqual(queue.journal.channel_pts(self.monitor.channel_listener, SOURCE), 11)
        self.assertEqual(json.loads((self.bot.console_data / 'listener.json').read_text()), 'tdl')
        with self.assertRaises(ValueError):
            await console.command('listener-engine', request)
        queue.journal.save_channel_pts(self.monitor.channel_listener, SOURCE, 12, 22)
        with patch.object(user, 'resume_channel_updates') as resume:
            await self.bot.switch_listener('kurigram', 'tdl')
            resume.assert_called_once()
        self.assertTrue(user._watches_channel(SOURCE))
        self.assertFalse(self.monitor._watches_channel(SOURCE))
        self.assertEqual(queue.journal.channel_pts(user.channel_listener, SOURCE), 12)

    async def test_catchup_queues_new_post_and_edit_from_tdl_pages(self):
        queue = self.bot.task_queue
        queue.journal.save_channel_pts('tdl:42', SOURCE, 10, 20)
        self.monitor._query = AsyncMock(side_effect=[
            {"pts": 11, "final": False, "messages": [{"id": 21, "date": 10}]},
            {"pts": 12, "final": True, "messages": [
                {"id": 20, "date": 9, "edited": 12, "edit_pts": 12},
            ]},
        ])
        self.monitor.resume_channel_updates()
        recovery = self.monitor._channel_updates[("tdl:42", SOURCE)].recovery
        await recovery
        self.assertEqual(queue.journal.channel_pts("tdl:42", SOURCE), 12)
        self.assertEqual({(fields["mode"], tuple(fields["message_ids"])) for _, _, fields in queue.journal.restore()},
                         {("monitor_copy", (21,)), ("monitor_edit", (20,))})

    async def test_album_clones_once_and_receipts_prevent_replay(self):
        self.monitor._channel_updates['tdl:42', SOURCE] = _ChannelUpdates(10, caught_up=True)
        self.monitor._query = AsyncMock(return_value={"messages": [
            {"id": 21, "date": 10, "group": 99},
            {"id": 22, "date": 10, "group": 99},
            {"id": 23, "date": 10, "group": 99},
        ]})
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        task = self.task([21, 22], album=99)
        await self.bot.process_monitor_task(task)
        self.assertEqual(task.status, app.TaskStatus.COMPLETED)
        self.assertEqual(task.message_ids, [21, 22, 23])
        replay = self.task([21, 22, 23], album=99)
        await self.bot.process_monitor_task(replay)
        self.assertEqual(replay.status, app.TaskStatus.COMPLETED)
        self.bot.tdl._run_command.assert_awaited_once()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 23, TARGET), 723)

    async def test_stop_cancels_only_automatic_tasks_waiting_for_tdl(self):
        queue = self.bot.task_queue
        started, release = asyncio.Event(), asyncio.Event()

        async def publish(command):
            started.set()
            await release.wait()
            return self.reply(command)

        self.bot.tdl._run_command = AsyncMock(side_effect=publish)
        await queue.start()
        first = self.task([21])
        second = self.task([22])
        queue.queue.put_nowait(first)
        queue.queue.put_nowait(second)
        try:
            async with asyncio.timeout(5):
                await started.wait()
                while second.job_id not in queue._tdl_steps:
                    await asyncio.sleep(0.01)
                progress = forward_task(self.bot, second.job_id)['progress']
                self.assertEqual(progress, f'转发任务 #{first.job_id} 正在使用 TDL')
                self.assertIn(progress, render_queue_status(queue.snapshot(), ''))
                self.assertEqual(await queue.stop_tdl_tasks(), (False, 1))
                self.assertEqual(queue._tdl_running, {first.job_id})
        finally:
            release.set()
        await asyncio.wait_for(queue.queue.join(), 5)
        self.bot.tdl._run_command.assert_awaited_once()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 21, TARGET), 721)
        self.assertEqual(self.bot.monitor_message_map().copy_state(SOURCE, 22, TARGET), app.TaskStatus.PENDING)
        self.assertEqual(queue.journal.restore(), [])

    async def test_rate_limit_releases_only_the_rejected_intent(self):
        self.bot.tdl._run_command = AsyncMock(side_effect=lambda c: self.reply(c, rate=120, receipt=False))
        task = self.task([24])
        await self.bot.process_monitor_task(task)
        self.assertIsNone(task.auto_tdl_attempt)
        self.assertFalse(task.send_started)
        self.assertGreater(task.ready_at, time.time() + 100)
        self.assertEqual(self.bot.monitor_message_map().copy_state(SOURCE, 24, TARGET), app.TaskStatus.PENDING)
        self.assertIn('Telegram 限流', forward_task(self.bot, task.job_id)['progress'])

    async def test_timeout_after_receipt_confirms_copy_and_edit_without_replay(self):
        self.use_kurigram()
        queue = self.bot.task_queue

        def finish_then_timeout(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            self.reply(command)
            raise TimeoutError

        self.bot.tdl._run_command.side_effect = finish_then_timeout
        for edited in (False, True):
            await self.enqueue(self.event(35), edited=edited)
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
            self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 35, TARGET), 735)
        await queue.stop()
        queue._restore()
        self.assertEqual(queue.journal.restore(), [])
        self.assertTrue(queue.queue.empty())
        self.assertEqual(self.bot.tdl._run_command.await_count, 3)

    async def test_timeout_before_intent_retries_in_order_and_exposes_exhausted_failure(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        queue = self.bot.task_queue
        self.bot.report_monitor_status = AsyncMock()
        self.bot.tdl._run_command.side_effect = [(0, '{"actor":42}', ''), TimeoutError(),
                                                 (0, '{"actor":42}', ''), TimeoutError()]
        await self.enqueue(self.event(35))
        await self.enqueue(self.event(36))
        first = await self.process()
        self.assertEqual(first.status, app.TaskStatus.PENDING)
        self.assertEqual(first.retries, 1)
        self.assertEqual(self.bot.monitor_message_map().copy_state(SOURCE, 35, TARGET), app.TaskStatus.PENDING)
        self.assertIsNone(queue.next_ready())
        await queue.stop()
        first.retries = len(app.COPY_RETRY_DELAYS)
        first.ready_at = first.retry_ready_at = 0
        queue.journal.save(first)
        queue._restore()
        failed = await self.process()
        self.assertTrue(forward_task(self.bot, failed.job_id)['can_retry'])
        self.assertIsNone(queue.next_ready())

    async def test_uncertain_or_unreadable_attempts_are_never_retried_after_timeout(self):
        self.use_kurigram()
        self.bot.report_monitor_status = AsyncMock()
        queue = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {35: 835, 36: 836, 37: 837}, 'tdl:42')

        def timeout(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            receipt = Path(command[command.index('--relay-receipt') + 1])
            member = command[command.index('--relay-members') + 1]
            if member == '35':
                self.reply(command, receipt=False)
            elif member == '36':
                receipt.write_text('{"actor":77}', 'ascii')
            else:
                receipt.mkdir()  # Existing path cannot be read as a file.
            raise TimeoutError

        self.bot.tdl._run_command.side_effect = timeout
        for mid in (35, 36, 37):
            await self.enqueue(self.event(mid), edited=True)
            self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        await queue.stop()
        queue._restore()
        self.assertEqual(queue.journal.reviews()[0], 3)
        self.assertTrue(queue.queue.empty())
        for row in queue.journal.reviews()[1]:
            self.assertFalse(forward_task(self.bot, row['job_id'])['can_retry_edit'])

    async def test_restart_reconciles_legacy_timeouts_without_replaying_reviews(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        maps = self.bot.monitor_message_map()
        maps.remember(SOURCE, TARGET, {35: 835, 36: 836, 37: 837}, 'tdl:42')
        copy = self.task([34])
        reserved = maps.reserve(SOURCE, TARGET, [34])
        relay_delivery.prepare_automatic_clone(self.bot, copy, 42, reserved)
        queue.journal.save(copy, 'review')
        # A persisted acknowledgement still counts if the local receipt files disappear.
        acknowledged = self.task([38])
        reserved = maps.reserve(SOURCE, TARGET, [38])
        relay_delivery.prepare_automatic_clone(self.bot, acknowledged, 42, reserved)
        queue.save_copy_receipts(acknowledged, {38: 738})
        jobs = {}
        for mid, original in ((35, 835), (36, 836), (37, 900)):
            edit = self.task([mid])
            edit.mode = 'monitor_edit'
            command = relay_delivery.prepare_automatic_clone(self.bot, edit, 42, {mid: 0}, edit_target=original)
            if mid != 35:
                self.reply(command)
            queue.journal.save(edit, 'review')
            jobs[mid] = edit.job_id
        await queue.stop()
        self.bot.prepare_listener_cursors(1)
        queue._restore()
        self.assertTrue(forward_task(self.bot, copy.job_id)['can_retry'])
        self.assertFalse(forward_task(self.bot, acknowledged.job_id)['can_retry'])
        self.assertTrue(forward_task(self.bot, jobs[35])['can_retry_edit'])
        self.assertIsNone(queue.journal.review(jobs[36]))
        self.assertFalse(forward_task(self.bot, jobs[37])['can_retry_edit'])
        self.assertTrue(queue.queue.empty())
        self.bot.tdl._run_command.assert_not_awaited()

    async def test_cancelled_command_preserves_the_attempt_for_recovery(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        self.bot.tdl._run_command.side_effect = [(0, '{"actor":42}', ''), asyncio.CancelledError()]
        await self.enqueue(self.event(35))
        with self.assertRaises(asyncio.CancelledError):
            await self.process()
        (_, state, fields), = queue.journal.restore()
        self.assertEqual(state, 'sending')
        self.assertIsNotNone(fields['auto_tdl_attempt'])
        self.assertFalse(queue._retry_timers)

    async def test_listener_wait_visible_in_list_detail_and_after_restart(self):
        queue = self.bot.task_queue
        self.monitor._actor = None
        task = self.task([25])
        await self.bot.process_monitor_task(task)
        await queue.stop()
        queue._restore()
        row, = unified_queue(self.bot, 61)['items']
        self.assertEqual(row, forward_task(self.bot, task.job_id))
        self.assertRegex(row['progress'], r'TDL 监听账号尚未连接 · \d+ 秒后重试')
        self.assertIn('TDL 监听账号尚未连接', render_queue_status(queue.snapshot(), ''))

    async def test_uncertain_receipt_does_not_publish_again(self):
        self.bot.tdl._run_command = AsyncMock(side_effect=lambda c: self.reply(c, receipt=False))
        task = self.task([25])
        await self.bot.process_monitor_task(task)
        self.assertEqual(task.status, app.TaskStatus.UNCONFIRMED)
        await self.bot.process_monitor_task(self.task([25]))
        self.bot.tdl._run_command.assert_awaited_once()

    async def test_restart_recovers_confirmed_target_ids_from_disk(self):
        log = self.bot.forward_log = ForwardLog(self.bot.console_data / 'history.json')
        task = self.task([26])
        reserved = {26: 123}
        command = relay_delivery.prepare_automatic_clone(self.bot, task, 42, reserved)
        queue = self.bot.task_queue
        queue.journal.save(task, "sending")
        self.bot.monitor_message_map().reserve(SOURCE, TARGET, task.message_ids, nonces=reserved)
        self.reply(command)
        self.bot.tdl._run_command = AsyncMock(side_effect=AssertionError("restore resent a confirmed post"))
        queue._restore()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 26, TARGET), 726)
        self.bot.tdl._run_command.assert_not_awaited()
        history, count = log.dashboard_history(0)
        self.assertEqual(count, 1)
        self.assertEqual(dict(history[0]['members']), {26: 726})
        log.confirm_copy(task, {26: 726}, '回执恢复', received_at=time.time())
        self.assertTrue(await asyncio.to_thread(log.flush))
        self.assertEqual(len(ForwardLog(log.log_file).get_all()), 1)

    async def test_startup_receipt_retry_backfills_once_and_respects_clear(self):
        self.bot.tdl._run_command = AsyncMock(side_effect=AssertionError("unexpected TDL invocation"))
        log = self.bot.forward_log = ForwardLog(self.bot.console_data / 'history.json')
        queue = self.bot.task_queue
        task = self.task([26])
        command = relay_delivery.prepare_automatic_clone(self.bot, task, 42, {26: 123})
        queue.journal.save(task, 'sending')
        self.bot.monitor_message_map().reserve(SOURCE, TARGET, [26], nonces={26: 123})
        self.reply(command)
        with patch.object(relay_delivery, 'read_receipts', side_effect=relay_delivery.ReceiptUnavailable('busy')):
            queue._restore()
        self.assertEqual(log.get_all(), [])
        with patch.object(queue.journal, 'discard', side_effect=sqlite3.OperationalError('busy')):
            with self.assertLogs(app.logger, 'WARNING'):
                await queue._recover_copy_heads()
                await queue._recover_copy_heads()
        self.assertEqual(log.dashboard_history(0)[1], 1)
        self.assertEqual(len(log.get_all()), 1)
        self.assertTrue(await asyncio.to_thread(log.clear))
        self.bot.forward_log = ForwardLog(log.log_file)
        await queue._recover_copy_heads()
        self.assertEqual(self.bot.forward_log.get_all(), [])
        self.assertFalse(queue.journal.restore())
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 26, TARGET), 726)
        self.bot.tdl._run_command.assert_not_awaited()

    async def test_verified_history_survives_snapshot_failure_without_replaying_a_send(self):
        log = self.bot.forward_log = ForwardLog(self.bot.console_data / 'history.json')
        task = self.task([26])
        command = relay_delivery.prepare_automatic_clone(self.bot, task, 42, {26: 123})
        queue = self.bot.task_queue
        queue.journal.save(task, 'sending')
        self.bot.monitor_message_map().reserve(SOURCE, TARGET, [26], nonces={26: 123})
        self.reply(command)
        with patch.object(log, '_save', return_value=False):
            queue._restore()
            self.assertFalse(await asyncio.to_thread(log.flush))
        self.assertEqual(queue.journal.restore(), [])
        original, = log.get_all()
        for _ in range(2):
            reopened = ForwardLog(log.log_file)
            rows, total = reopened.dashboard_history(0)
            self.assertEqual(total, 1)
            self.assertEqual((rows[0]['id'], rows[0]['timestamp']), (original['id'], original['timestamp']))
            self.assertEqual(dict(rows[0]['members']), {26: 726})
        self.assertTrue(queue.queue.empty())

    async def test_bound_copy_reconciles_original_history_and_never_revives_cleared_rows(self):
        self.use_kurigram()
        log = self.bot.forward_log = ForwardLog(self.bot.console_data / 'history.json')
        self.bot.report_monitor_status = AsyncMock()
        run = self.bot.tdl._run_command
        run.side_effect = lambda cmd: ((0, '{"actor":42}', '') if cmd[-1] == 'relay-identity'
                                       else self.reply(cmd, receipt=False))
        await self.enqueue(self.event(45))
        failed = await self.process()
        review = self.bot.review_copy_task(failed.job_id)
        before, total = log.dashboard_history(0)
        self.assertEqual(total, 0)
        self.assertTrue(before[0]['unconfirmed'])
        verified = dict(actor=42, group=0, source=45, target=745, date=int(time.time()),
                        source_key='text', target_key='text', to=TARGET, **{'from': SOURCE})
        run.side_effect = None
        run.return_value = (0, json.dumps(verified), '')
        await self.bot.delivery_review.bind(review, 745)
        after, total = log.dashboard_history(0)
        self.assertEqual(total, 1)
        confirmed, = after
        self.assertNotIn('unconfirmed', confirmed)
        self.assertEqual((confirmed['id'], confirmed['timestamp']), (before[0]['id'], before[0]['timestamp']))
        self.assertEqual(dict(confirmed['members']), {45: 745})
        self.assertIn('管理员核验', confirmed['route'])
        self.assertEqual(log.dashboard_history(int(confirmed['timestamp']) + 1)[1], 0)
        self.assertTrue(await asyncio.to_thread(log.clear))
        log.confirm_copy(review, {45: 745}, '管理员核验')
        self.assertEqual(log.get_all(), [])

    async def test_clone_receipt_tracks_media_and_caption_without_counting_twice(self):
        self.use_kurigram()
        log = self.bot.forward_log = ForwardLog(self.bot.console_data / 'history.json')
        def publish(command):
            if command[-1] == 'relay-identity':
                return 0, '{"actor":42}', ''
            self.reply(command)
            path = Path(command[command.index('--relay-receipt') + 1])
            row = json.loads(path.read_text())
            row.update(route='caption' if row['operation'] == 'edit' else 'rejected_reference',
                       source_key='photo:100:False', target_key='photo:200:False')
            path.write_text(json.dumps(row), 'ascii')
            return 0, '', ''

        self.bot.tdl._run_command.side_effect = publish
        await self.enqueue(self.event(27))
        await self.process()
        self.assertEqual(self.bot.monitor_message_map().cloned_media_keys(SOURCE, 27, TARGET),
                         ('photo:100:False', 'photo:200:False'))
        await self.enqueue(self.event(27), edited=True)
        await self.process()
        command = self.bot.tdl._run_command.await_args.args[0]
        self.assertEqual(command[command.index('--relay-media-pair') + 1], 'photo:100:False|photo:200:False')
        records, count = log.dashboard_history(0)
        self.assertEqual(count, 1)
        self.assertIn('拒绝媒体引用', records[0]['route'])
        self.assertIn('仅更新文案', records[1]['route'])
        await asyncio.to_thread(log.flush)

    async def test_edit_uses_original_target_and_tdl_account(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {27: 808}, 'tdl:42')
        task = self.task([27])
        task.mode = 'monitor_edit'
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        await self.bot.process_monitor_task(task)
        command = self.bot.tdl._run_command.await_args.args[0]
        self.assertEqual(command[command.index("--relay-edit-target") + 1], "808")
        self.assertEqual(task.status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 27, TARGET), 808)

    async def test_nonfinal_difference_page_cannot_publish_half_an_album(self):
        journal = self.bot.task_queue.journal
        journal.save_channel_pts('tdl:42', SOURCE, 10, 20)
        next_page = asyncio.Event()
        entered = asyncio.Event()
        rows = [{"id": mid, "date": 10, "group": 99} for mid in (21, 22, 23)]

        async def query(operation, source, **args):
            if operation == 'messages':
                return {"messages": rows if next_page.is_set() else rows[:2]}
            if args['pts'] == 10:
                return {"pts": 11, "final": False, "messages": rows[:2]}
            entered.set()
            await next_page.wait()
            return {"pts": 12, "final": True, "messages": rows[-1:]}

        self.monitor._query = query
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        self.monitor.resume_channel_updates()
        state = self.monitor._channel_updates['tdl:42', SOURCE]
        recovery = state.recovery
        try:
            await asyncio.wait_for(entered.wait(), 3)
            first = self.bot.task_queue.queue.get_nowait()
            await self.bot.process_monitor_task(first)
            self.bot.tdl._run_command.assert_not_awaited()
            self.assertEqual(first.status, app.TaskStatus.PENDING)
            self.assertIn('补拉源频道更新', forward_task(self.bot, first.job_id)['progress'])
            self.assertEqual(journal.channel_pts('tdl:42', SOURCE), 11)
        finally:
            next_page.set()
            await asyncio.wait_for(recovery, 3)
        self.assertTrue(state.caught_up)
        await self.bot.process_monitor_task(first)
        command = self.bot.tdl._run_command.await_args.args[0]
        self.assertEqual(command[command.index('--relay-members') + 1], '21,22,23')

    async def test_activation_before_authorization_keeps_its_original_boundary(self):
        journal = self.bot.task_queue.journal
        self.monitor._actor = None
        self.monitor.resume_channel_updates(since=100)
        self.monitor._query = AsyncMock(side_effect=[
            {"pts": 10},
            {"pts": 11, "final": True, "messages": [{"id": 21, "date": 150}]},
        ])

        async def frames():
            yield b'{"ready":42}\n'

        with self.assertRaises(OSError):
            await self.monitor._read(frames())
        await asyncio.wait_for(self.monitor._channel_updates['tdl:42', SOURCE].recovery, 3)
        self.assertEqual(journal.channel_pts('tdl:42', SOURCE), 11)
        self.assertEqual(self.bot.task_queue.queue.get_nowait().message_ids, [21])

    async def test_legacy_pts_without_post_boundary_keeps_visible_gap_for_review(self):
        journal = self.bot.task_queue.journal
        journal.save_channel_pts('user:1', SOURCE, 12)
        journal.seed_tdl_channel_cursors('tdl:42')
        post = {"id": 57, "date": 15}

        async def query(operation, source, **args):
            if operation == 'history':
                return ({"messages": [post], "next": 57} if args['offset'] == 58 else {"messages": []})
            if operation == 'messages':
                return {"messages": [post]}
            return {"pts": 30, "top": 57, "final": True, "messages": [post]}

        self.monitor._query = query
        self.monitor.resume_channel_updates()
        await asyncio.wait_for(self.monitor._channel_updates['tdl:42', SOURCE].recovery, 3)
        self.assertEqual(journal.channel_pts('tdl:42', SOURCE), 30)
        ((_, state, fields),) = journal.restore()
        self.assertEqual((state, fields['message_ids'], fields['boundary_review']), ('review', [57], 'gap'))
        self.assertTrue(self.bot.task_queue.queue.empty())

    async def test_manual_album_count_does_not_approve_the_stop_boundary(self):
        queue = self.bot.task_queue
        self.bot.listener_engine = 'tdl'
        self.bot.register_monitor_events(self.monitor, tdl=True)
        self.bot.prepare_listener_cursors(1)
        with patch('task_journal.time.time', return_value=110):
            await queue.stop_tdl_tasks()
        self.monitor._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        for first, date in ((11, 109), (21, 110)):
            task = self.task([first + 1], album=first)
            task.retries = 2
            queue.defer_album(task, ValueError('incomplete'))
            self.monitor._query = AsyncMock(return_value={'messages': [
                {'id': first, 'date': date, 'group': first},
                {'id': first + 1, 'date': 111, 'group': first},
            ]})
            await queue.recover_album(task.job_id, 2)
            self.assertTrue(queue.queue.empty())
        await queue.stop()
        queue._restore()
        (job, state, row), = queue.journal.restore()
        self.assertEqual((state, row['message_ids'], row['boundary_review']), ('review', [21, 22], 'stop'))
        self.bot.tdl._run_command.assert_not_awaited()
        await queue.confirm_boundary_copy(job, 2)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.bot.tdl._run_command.assert_awaited_once()

    async def test_album_read_cannot_publish_unseen_members_across_a_stop(self):
        queue = self.bot.task_queue
        with patch('task_journal.time.time', return_value=110):
            await queue.stop_tdl_tasks()
        self.monitor._channel_updates['tdl:42', SOURCE] = _ChannelUpdates(10, caught_up=True)
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        for first, date in ((11, 109), (21, 110)):
            self.monitor._query = AsyncMock(return_value={'messages': [
                {'id': first, 'date': date, 'group': first},
                {'id': first + 1, 'date': 111, 'group': first},
            ]})
            task = self.task([first + 1], album=first)
            await queue._process_task(task)
            self.bot.tdl._run_command.assert_not_awaited()
        rows = queue.journal.restore()
        self.assertEqual([(status, row['message_ids'], row.get('boundary_review')) for _, status, row in rows],
                         [('review', [21, 22], 'stop')])
        await queue.confirm_boundary_copy(rows[0][0], 2)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.bot.tdl._run_command.assert_awaited_once()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 21, TARGET), 721)

    async def test_single_observed_album_member_gets_a_recheck_and_source_read(self):
        self.monitor._channel_updates['tdl:42', SOURCE] = _ChannelUpdates(10, caught_up=True)
        self.monitor._query = AsyncMock(return_value={"messages": [
            {"id": 21, "date": 10, "group": 99}, {"id": 22, "date": 10, "group": 99},
        ]})
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        task = self.task([21], album=99)
        task.retries = 2
        self.bot.task_queue.defer_album(task, ValueError('temporary read error'))
        self.assertIn(task.job_id, self.bot.task_queue._album_rechecks)
        self.bot.task_queue._leave_album_wait(task)
        await self.bot.process_monitor_task(task)
        self.assertEqual(task.status, app.TaskStatus.COMPLETED)
        self.assertEqual(task.message_ids, [21, 22])

    async def test_review_with_complete_receipt_rebuilds_mapping_at_restart(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        await self.enqueue(self.event(26), edited=True)
        await self.process()
        self.assertEqual(queue.snapshot()['counts']['early_edits'], 1)
        task = self.task([26])
        reserved = {26: 123}
        command = relay_delivery.prepare_automatic_clone(self.bot, task, 42, reserved)
        queue.journal.save(task, 'review')
        self.bot.monitor_message_map().reserve(SOURCE, TARGET, task.message_ids, nonces=reserved)
        self.reply(command)
        await queue.stop()
        queue._restore()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 26, TARGET), 726)
        self.assertIsNone(queue.journal.review(task.job_id))
        self.assertEqual(queue.snapshot()['counts']['early_edits'], 0)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        command = self.bot.tdl._run_command.await_args.args[0]
        self.assertEqual(command[command.index('--relay-edit-target') + 1], '726')
        self.assertEqual(queue.journal.restore(), [])

    async def test_skip_discards_only_related_unmapped_edits(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        copy = self.task([31, 32], album=5)
        queue.journal.save(copy, 'review')
        for mid in (31, 32, 33):
            await self.enqueue(self.event(mid), edited=True)
            await self.process()
        self.assertEqual(queue.snapshot()['counts']['early_edits'], 3)
        self.bot.resolve_copy(copy.job_id, 'skip', 61)
        self.assertEqual(queue.snapshot()['counts']['early_edits'], 1)
        self.assertEqual([key for key, _ in queue.held_edits()], [(SOURCE, 33, TARGET)])
        self.assertIsNone(queue.journal.review(copy.job_id))

    async def test_exhausted_edit_preflight_can_retry_only_the_original_mapping(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        maps = self.bot.monitor_message_map()
        maps.remember(SOURCE, TARGET, {35: 835}, 'tdl:42')
        self.bot.report_monitor_status = AsyncMock()
        run = self.bot.tdl._run_command
        run.side_effect = [(0, '{"actor":42}', ''), app.TDLNotStarted('TDL 未启动')]
        await self.enqueue(self.event(35), edited=True)
        queue.queue._queue[0].retries = 2
        edit = await self.process()
        self.assertTrue(queue.journal.review(edit.job_id)['retry_safe'])
        self.assertEqual(queue.journal.copy_heads(), {})
        await queue.stop()
        queue._restore()
        self.assertTrue(queue.queue.empty())
        self.assertTrue(forward_task(self.bot, edit.job_id)['can_retry_edit'])
        with patch.object(maps, 'get', return_value=999):
            self.assertFalse(forward_task(self.bot, edit.job_id)['can_retry_edit'])
            with self.assertRaises(ValueError):
                self.bot.retry_edit(edit.job_id)
        self.bot.retry_edit(edit.job_id)
        with self.assertRaises(ValueError):
            self.bot.retry_edit(edit.job_id)
        run.side_effect = lambda cmd: (0, '{"actor":42}', '') if cmd[-1] == 'relay-identity' else self.reply(cmd)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        command = run.await_args.args[0]
        self.assertEqual(command[command.index('--relay-edit-target') + 1], '835')
        self.assertEqual(queue.journal.restore(), [])

    async def test_new_edit_supersedes_unsent_failure_but_keeps_unknown_result(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {36: 836}, 'tdl:42')
        self.bot.report_monitor_status = AsyncMock()
        run = self.bot.tdl._run_command
        run.side_effect = [(0, '{"actor":42}', ''), (1, '', 'no intent')]
        await self.enqueue(self.event(36), edited=True)
        queue.queue._queue[0].retries = 2
        failed = await self.process()
        await self.enqueue(self.event(36), edited=True)
        self.assertIsNone(queue.journal.review(failed.job_id))
        run.side_effect = lambda cmd: ((0, '{"actor":42}', '') if cmd[-1] == 'relay-identity'
                                       else self.reply(cmd, receipt=False))
        unknown = await self.process()
        self.assertFalse(queue.journal.review(unknown.job_id)['retry_safe'])
        with self.assertRaises(ValueError):
            self.bot.retry_edit(unknown.job_id)
        await self.enqueue(self.event(36), edited=True)
        self.assertIsNotNone(queue.journal.review(unknown.job_id))
        self.assertEqual(queue.journal.resolve_reviews([unknown.job_id]), 1)

    async def test_new_edit_during_failure_notification_survives_with_its_own_job(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {35: 835}, 'tdl:42')

        async def during_notice(*args, **kwargs):
            await self.enqueue(self.event(35), edited=True)
            await self.enqueue(self.event(35), edited=True)

        self.bot.report_monitor_status = AsyncMock(side_effect=during_notice)
        run = self.bot.tdl._run_command
        run.side_effect = [(0, '{"actor":42}', ''), (1, '', 'no intent')]
        await self.enqueue(self.event(35), edited=True)
        queue.queue._queue[0].retries = 2
        failed = await self.process()
        self.assertIsNone(queue.journal.review(failed.job_id))
        self.assertEqual(queue.queue.qsize(), 1)
        run.side_effect = lambda cmd: ((0, '{"actor":42}', '') if cmd[-1] == 'relay-identity'
                                       else self.reply(cmd, receipt=False))
        unknown = await self.process()
        self.assertNotEqual(failed.job_id, unknown.job_id)
        self.assertEqual(queue.queue.qsize(), 1)
        review = queue.journal.review(unknown.job_id)
        self.assertEqual(review['auto_tdl_attempt']['edit_target'], 835)
        self.assertFalse(review['retry_safe'])
        await queue.stop()
        queue._restore()
        run.side_effect = self.reply
        latest = await self.process()
        self.assertEqual(latest.status, app.TaskStatus.COMPLETED)
        self.assertNotEqual(latest.job_id, unknown.job_id)
        self.assertTrue(queue.queue.empty())
        self.assertEqual(queue.journal.review(unknown.job_id), review)

    async def test_restart_during_edit_preflight_preserves_only_prior_uncertainty(self):
        queue = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {35: 835, 36: 836}, 'tdl:42')
        self.bot.report_monitor_status = AsyncMock()
        for mid in (35, 36):
            task = self.task([mid])
            task.mode = 'monitor_edit'
            task.retries = 2
            task.verify_edit = mid == 36
            relay_delivery.prepare_automatic_clone(self.bot, task, 42, {mid: 0}, edit_target=800 + mid)
            queue.journal.save(task, 'sending')
        queue._restore()
        failed = await self.process()
        unknown = await self.process()
        self.assertTrue(forward_task(self.bot, failed.job_id)['can_retry_edit'])
        self.assertFalse(forward_task(self.bot, unknown.job_id)['can_retry_edit'])
        self.assertTrue(queue.journal.review(unknown.job_id)['verify_edit'])
        self.bot.retry_edit(failed.job_id)
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.bot.tdl._run_command.assert_awaited_once()

    async def test_retention_keeps_pending_and_retryable_edit_targets_until_manual_clear(self):
        self.use_kurigram()
        queue = self.bot.task_queue
        maps = self.bot.monitor_message_map()
        maps.remember(SOURCE, TARGET, {35: 835, 36: 836, 37: 837}, 'tdl:42')
        with maps.db:
            maps.db.execute('UPDATE monitor_messages SET confirmed_at=1')
        self.bot.report_monitor_status = AsyncMock()
        run = self.bot.tdl._run_command
        run.side_effect = [(0, '{"actor":42}', ''), (1, '', 'no intent')]
        await self.enqueue(self.event(35), edited=True)
        queue.queue._queue[0].retries = 2
        failed = await self.process()
        queue.set_sync_interval(0, 600)
        await self.enqueue(self.event(36), edited=True)
        maps.set_retention_days(7, reset_schedule=True)
        maps.remember(SOURCE, TARGET, {38: 838}, 'tdl:42')
        with maps.db:
            maps.db.execute('UPDATE monitor_messages SET confirmed_at=1 WHERE source_message_id=38')
        self.bot.admission_alerts.record('monitor_edit', SOURCE, TARGET, [38], 'full', time.time())
        cleanup = asyncio.create_task(self.bot.monitor_cleanup_loop())
        try:
            async with asyncio.timeout(5):
                while maps.get(SOURCE, 37, TARGET) is not None:
                    if cleanup.done():
                        cleanup.result()
                    await asyncio.sleep(0.01)
                self.assertEqual(maps.get(SOURCE, 38, TARGET), 838)
        finally:
            cleanup.cancel()
            await asyncio.gather(cleanup, return_exceptions=True)
        self.assertEqual(maps.get(SOURCE, 36, TARGET), 836)
        self.assertTrue(forward_task(self.bot, failed.job_id)['can_retry_edit'])
        self.assertEqual(await self.bot.clear_monitor_mappings(), 3)
        await self.bot.admission_alerts.refresh([], 1)
        pending, = self.bot.admission_alerts.pending()
        self.assertIn('映射已清理', pending['status'])
        self.assertFalse(forward_task(self.bot, failed.job_id)['can_retry_edit'])
        with self.assertRaises(ValueError):
            self.bot.retry_edit(failed.job_id)
        queue.set_sync_interval(0, 0)
        await asyncio.wait_for(queue.queue.available.wait(), 3)
        self.assertEqual((await self.process()).status, app.TaskStatus.FAILED)
        self.assertIn('未同步', self.bot.report_monitor_status.await_args.args[0])

    async def test_reviewed_edit_receipt_updates_alert_before_discard(self):
        alerts = self.bot.admission_alerts
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {27: 808}, 'tdl:42')
        edit = self.task([27])
        edit.mode, edit.last_edit_at = 'monitor_edit', 100
        command = relay_delivery.prepare_automatic_clone(self.bot, edit, 42, {27: 0}, edit_target=808)
        self.reply(command)
        alerts.record('monitor_edit', SOURCE, TARGET, [27], 'full', 90)
        queue = self.bot.task_queue
        queue.journal.save(edit, 'review')
        queue._restore()
        self.assertIsNone(queue.journal.review(edit.job_id))
        self.assertEqual(alerts.snapshot()['pending'], 0)
        self.assertEqual(alerts.snapshot()['rows'][0]['destinations'], [808])

    async def test_verified_clone_covers_only_edits_merged_before_this_attempt(self):
        user = self.use_kurigram()
        self.bot.prepare_listener_cursors(1)
        user._channel_updates[AUTOMATIC_CURSOR, SOURCE] = _ChannelUpdates(10, caught_up=True)
        alerts = self.bot.admission_alerts
        for mid in (45, 46):
            await self.enqueue(self.event(mid))
            alerts.record('monitor_edit', SOURCE, TARGET, [mid], 'locked', 90)
            await self.enqueue(self.event(mid), edited=True)
        self.assertEqual(self.bot.task_queue.queue.qsize(), 2)
        self.assertEqual(alerts.snapshot()['pending'], 2)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(alerts.snapshot()['pending'], 1)

        def during_clone(cmd):
            alerts.record('monitor_edit', SOURCE, TARGET, [46], 'locked', time.time())
            return self.reply(cmd)

        self.bot.tdl._run_command.side_effect = during_clone
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        await alerts.refresh([], 1)
        remaining, = alerts.pending()
        self.assertEqual(remaining['ids'], [46])

    async def test_older_edit_receipt_cannot_complete_a_newer_edit_after_restart(self):
        queue = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {27: 808}, 'tdl:42')
        first = self.task([27])
        first.mode, first.last_edit_at = 'monitor_edit', 100
        command = relay_delivery.prepare_automatic_clone(self.bot, first, 42, {27: 0}, edit_target=808)
        self.reply(command)
        queue.journal.save(first, 'sending')
        second = self.task([27])
        second.mode, second.last_edit_at = 'monitor_edit', 200
        queue.journal.save(second)
        queue._restore()
        current = queue.queue.get_nowait()
        self.assertEqual(current.last_edit_at, 200)
        self.bot.tdl._run_command = AsyncMock(side_effect=self.reply)
        await self.bot.process_monitor_task(current)
        self.bot.tdl._run_command.assert_awaited_once()
        self.assertEqual(current.status, app.TaskStatus.COMPLETED)

    async def test_interrupted_edit_keeps_missing_receipt_when_superseded_or_cancelled(self):
        queue = self.bot.task_queue
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {35: 835, 36: 836}, 'tdl:42')
        self.bot.report_monitor_status = AsyncMock()
        interrupted = []
        for mid in (35, 36):
            task = self.task([mid])
            task.mode = 'monitor_edit'
            task.last_edit_at = 100
            command = relay_delivery.prepare_automatic_clone(self.bot, task, 42, {mid: 0}, edit_target=800 + mid)
            self.reply(command, receipt=False)
            queue.journal.save(task, 'sending')
            interrupted.append(task.job_id)
        latest = self.task([35])
        latest.mode, latest.last_edit_at = 'monitor_edit', 200
        queue.journal.save(latest)
        queue._restore()
        await self.enqueue(self.event(35), edited=True)
        self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        self.assertEqual([task.job_id for task in queue.queue._queue], [interrupted[1], latest.job_id])
        queue._cancel_pending()
        self.assertIsNone(queue.journal.review(latest.job_id))
        for job, mid in zip(interrupted, (35, 36)):
            self.assertEqual(queue.journal.review(job)['auto_tdl_attempt']['edit_target'], 800 + mid)

    async def test_stop_invalidates_inflight_difference_and_keeps_post_stop_work(self):
        queue = self.bot.task_queue
        queue.journal.save_channel_pts('tdl:42', SOURCE, 10, 20)
        entered = asyncio.Event()
        pending = asyncio.Event()
        rows = [{"id": 21, "date": 100}, {"id": 22, "date": 120}]

        async def query(operation, source, **args):
            if not entered.is_set():
                entered.set()
                await pending.wait()
            return {"pts": 12, "final": True, "messages": rows}

        self.monitor._query = query
        self.monitor.resume_channel_updates()
        await asyncio.wait_for(entered.wait(), 3)
        state = self.monitor._channel_updates['tdl:42', SOURCE]
        old = state.recovery
        with patch('task_journal.time.time', return_value=110):
            queue._cancel_pending()
        await asyncio.gather(old, return_exceptions=True)
        self.assertTrue(old.cancelled())
        self.monitor.resume_channel_updates()
        await asyncio.wait_for(state.recovery, 3)
        self.assertEqual(queue.queue.get_nowait().message_ids, [22])
        self.assertTrue(queue.queue.empty())
