"""Exercise the TDL production listener and publisher without sending Telegram posts."""

import asyncio
import json
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import accounts
import relay_delivery
from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from queue_view import forward_task, render_queue_status, unified_queue
from tdl_monitor import TDLMonitor
from telegram_client import _ChannelUpdates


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
    def reply(command, *, rate=None, receipt=True):
        def option(name):
            return command[command.index(name) + 1]
        intent = Path(option("--relay-intent"))
        token, ids = option("--relay-token"), list(map(int, option("--relay-members").split(",")))
        assert option("--relay-actor") == "42"
        intent.write_text(token, "ascii")
        if rate is not None:
            intent.with_suffix(".rejected").write_text(json.dumps(
                dict(token=token, at=int(time.time()), wait=rate, slow=False)), "ascii")
        if receipt:
            edit_target = int(option("--relay-edit-target")) if "--relay-edit-target" in command else None
            Path(option("--relay-receipt")).write_text("".join(
                json.dumps({"version": 1, "token": token, "actor": 42, "from": SOURCE, "to": TARGET,
                            "source": mid, "target": edit_target or 700 + mid,
                            "operation": "edit" if edit_target else "send"}) + "\n"
                for mid in ids), "ascii")
        return 0, "", ""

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
        task = self.task([26])
        reserved = {26: 123}
        command = relay_delivery.prepare_automatic_clone(self.bot, task, 42, reserved)
        queue = self.bot.task_queue
        queue.journal.save(task, 'review')
        self.bot.monitor_message_map().reserve(SOURCE, TARGET, task.message_ids, nonces=reserved)
        self.reply(command)
        queue._restore()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 26, TARGET), 726)
        self.assertIsNone(queue.journal.review(task.job_id))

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
