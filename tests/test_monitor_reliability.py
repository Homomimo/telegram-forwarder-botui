import asyncio
import json
import sqlite3
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from bot_fixture import FakeClient, MonitorHarness, SOURCE, TARGET, app


class MonitorReliabilityTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def reopen(self):
        await self.bot.stop()
        self.bot = self.make_bot()
        self.bot.task_queue._restore()
        return self.bot.task_queue

    async def retry_now(self):
        q = self.bot.task_queue
        timer, task = q._retry_timers.popitem()
        timer.cancel()
        q.queue.put_nowait(task)
        with patch.object(app.time, 'time', return_value=task.ready_at):
            return await self.process()

    async def test_bot_only_updates_and_dual_account_album(self):
        bot = self.bot.client
        user = self.bot.user_client = FakeClient()
        self.bot.user_monitor_running = True
        self.bot._register_bot_handlers()
        self.bot.register_monitor_events(user)
        await bot.handlers[app.EventKind.NEW_MESSAGE](self.event(5))
        await self.process()
        await bot.handlers[app.EventKind.EDITED_MESSAGE](self.event(5))
        await self.process()
        self.assertEqual(bot.edit_message.await_count, 1)
        user.forward.assert_not_awaited()
        group = self.event(8, 9, album=44)
        group.client = user
        user.get_messages.side_effect = lambda peer, *, ids: (
            group.messages if isinstance(ids, list) else NS(raw_text="caption", entities=None, media=None))
        await user.handlers[app.EventKind.ALBUM](group)
        await bot.handlers[app.EventKind.ALBUM](self.event(8, 9, album=44))
        await self.process(); await self.process()
        self.assertEqual((bot.forward.await_count, user.forward.await_count), (1, 1))
        # A later edit seen only by Bot can still use the original sender's account.
        await bot.handlers[app.EventKind.EDITED_MESSAGE](self.event(8))
        await self.process()
        user.edit_message.assert_awaited_once()

    async def test_flood_during_edit_preserves_latest_intent_and_deadline(self):
        ev = self.event(20)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {20: 800})
        async def rejected(*args, **kwargs):
            await self.enqueue(ev, edited=True)
            raise app.errors.FloodWait(60)
        self.bot.client.edit_message.side_effect = rejected
        await self.enqueue(ev, edited=True)
        deadline = (await self.process()).ready_at
        q = await self.reopen()
        self.assertEqual(q.journal.reviews()[0], 0)
        self.assertTrue(q.queue.empty())
        restored, = q._retry_timers.values()
        self.assertEqual(restored.ready_at, deadline)
        self.bot.client.get_messages.return_value = NS(raw_text='edited again', entities=[], media=None)
        await self.retry_now()
        self.assertEqual(self.bot.client.edit_message.await_args.kwargs['text'], 'edited again')
        self.bot.client.forward.assert_not_awaited()

    async def test_may_switch_account_only_after_explicit_write_denial(self):
        user = self.bot.user_client = FakeClient()
        self.bot.user_monitor_running = True
        self.bot.client.forward.side_effect = app.errors.ChatWriteForbidden(None)
        await self.enqueue(self.event(11)); task = await self.process()
        self.assertEqual(task.status, app.TaskStatus.PENDING)
        self.assertEqual((await self.retry_now()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.bot.monitor_message_map().sender_role(SOURCE, 11, TARGET), 'user')
        self.bot.client.forward.side_effect = ConnectionError('unknown')
        await self.enqueue(self.event(12))
        with self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        self.assertFalse(self.bot.task_queue._retry_timers)
        user.forward.assert_awaited_once()

    async def test_denied_on_both_accounts_does_not_ping_pong(self):
        user = self.bot.user_client = FakeClient()
        self.bot.user_monitor_running = True
        for client in (user, self.bot.client):
            client.forward.side_effect = app.errors.ChatAdminRequired(None)
        self.bot.tdl.forward_clone = AsyncMock()
        await self.enqueue(self.event(11)); await self.process()
        with self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.retry_now()).status, app.TaskStatus.FAILED)
        self.assertFalse(self.bot.task_queue._retry_timers)
        self.bot.tdl.forward_clone.assert_not_awaited()

    async def test_changed_destination_after_unknown_edit_reloads_latest_source(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {77: 101})
        self.bot.client.edit_message.side_effect = [ConnectionError('lost acknowledgement'), None]
        def msg(text): return NS(raw_text=text, media=None, entities=[])
        self.bot.client.get_messages.side_effect = [msg('intermediate'), msg('latest'), msg('old')]
        await self.enqueue(self.event(77), edited=True); await self.process(); await self.retry_now()
        self.assertEqual([c.kwargs['text'] for c in self.bot.client.edit_message.await_args_list], ['intermediate','latest'])
        self.bot.client.forward.assert_not_awaited()

    async def test_rejected_flood_request_stays_on_original_sending_account(self):
        user = self.bot.user_client = FakeClient()
        self.bot.user_monitor_running = True
        ev = self.event(41); ev.client = user
        user.forward.side_effect = app.errors.FloodWait(60)
        await self.enqueue(ev); await self.process()
        original = user.forward.await_args.args[0]
        self.bot.user_monitor_running = False
        user.forward.side_effect = user.forward_response
        self.assertEqual((await self.retry_now()).status, app.TaskStatus.COMPLETED)
        self.assertIs(user.forward.await_args.args[0], original)
        self.bot.client.forward.assert_not_awaited()

    async def test_exhausted_ambiguous_edits_remain_for_review_without_reposting(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {17: 88})
        def read(peer, ids): return NS(raw_text='old' if ids == 88 else 'latest', entities=[], media=None)
        self.bot.client.get_messages.side_effect = read
        self.bot.client.edit_message.side_effect = ConnectionError('lost receipt')
        self.bot.report_monitor_status = AsyncMock()
        await self.enqueue(self.event(17), edited=True); await self.process(); await self.retry_now()
        with self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.retry_now()).status, app.TaskStatus.UNCONFIRMED)
        self.assertIn(f'目标帖：\nhttps://t.me/c/{TARGET}/88', self.bot.report_monitor_status.await_args.args[0])
        q = await self.reopen()
        respond = AsyncMock()
        with patch.object(app, 'ADMIN_IDS', [61]):
            self.bot.target_chat_id = TARGET + 1  # Review uses the job's original route.
            await self.bot.run_admin_action(NS(sender_id=61), ['/queue'], respond)
            self.assertIn(f'→ {TARGET} · https://t.me/c/{TARGET}/88', respond.await_args.args[0])
            mappings = self.bot.monitor_message_map()
            with mappings.db:
                mappings.db.execute('DELETE FROM monitor_messages')
            await self.bot.run_admin_action(NS(sender_id=61), ['/queue'], respond)
            self.assertIn(f'→ {TARGET}\n', respond.await_args.args[0])
        self.assertEqual(q.journal.reviews()[0], 1)
        self.assertTrue(q.queue.empty()); self.assertFalse(q._retry_timers)
        self.bot.client.forward.assert_not_awaited()

    async def test_uncertain_edit_compares_destination_before_writing(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 99})
        self.bot.client.edit_message.side_effect = ConnectionError('lost acknowledgement')
        await self.enqueue(self.event(7), edited=True); await self.process()
        await self.reopen(); await self.retry_now()
        self.assertEqual([c.kwargs['ids'] for c in self.bot.client.get_messages.await_args_list], [7, 99])
        self.bot.client.edit_message.assert_not_awaited()
        self.bot.client.forward.assert_not_awaited()

    async def test_cold_bot_cache_preserves_waiter_and_wakes_on_source_update(self):
        await self.enqueue(self.event(30))
        q = await self.reopen()
        def lookup(peer):
            if peer.channel_id == SOURCE:
                raise ValueError('cold cache')
            return app.types.InputPeerChannel(channel_id=peer.channel_id, access_hash=42)
        self.bot.client.get_input_entity.side_effect = lookup
        await self.process(); await self.retry_now(); await self.retry_now()
        self.assertEqual(len(q._peer_wait), 1)
        self.bot.client.forward.assert_not_awaited()
        self.assertEqual(q.journal.open().execute('SELECT state FROM jobs').fetchone()[0], 'wait_peer')
        await self.enqueue(self.event(31)); await self.process(); await self.process()
        self.assertEqual([c.args[0].id for c in self.bot.client.forward.await_args_list], [[30], [31]])
        self.assertFalse(q._peer_wait)

    async def test_waiting_edit_receipt_links_to_known_destination(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {17: 88})
        await self.enqueue(self.event(17), edited=True)
        await self.reopen()
        self.bot.report_monitor_status = AsyncMock()
        self.bot.client.get_input_entity.side_effect = ValueError('cold cache')
        await self.process(); await self.retry_now(); await self.retry_now()
        self.assertIn(f'目标帖：\nhttps://t.me/c/{TARGET}/88', self.bot.report_monitor_status.await_args.args[0])
        self.bot.client.edit_message.assert_not_awaited()

    async def test_explicit_private_denial_is_not_cache_miss(self):
        await self.enqueue(self.event(30)); q = await self.reopen()
        self.bot.client.get_input_entity.side_effect = app.errors.ChannelPrivate(None)
        with self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.process()).status, app.TaskStatus.FAILED)
        self.assertFalse(q._peer_wait or q._retry_timers)

    async def test_admission_retries_storage_and_groups_failed_ids(self):
        q = self.bot.task_queue
        actual_save = q.journal.save
        failures = [True]
        def unstable(*args):
            if failures:
                failures.pop(); raise sqlite3.OperationalError('locked')
            return actual_save(*args)
        with patch.object(app, 'MONITOR_ADMISSION_DELAYS', (0, 0)), self.assertLogs(app.logger, 'ERROR'):
            with patch.object(q.journal, 'save', side_effect=unstable):
                await self.enqueue(self.event(4)); await self.process()
            self.bot.notify_admins = AsyncMock(return_value={10: 123})
            with patch.object(q.journal, 'save', side_effect=sqlite3.OperationalError('full')), \
                    patch.object(app, 'ADMIN_IDS', [10]), \
                    patch.object(app, 'MONITOR_ALERT_WINDOW', 0):
                await asyncio.gather(self.enqueue(self.event(5)), self.enqueue(self.event(8), edited=True))
                await self.bot._admission_alert
            self.bot.notify_admins.assert_awaited_once()
            alert = self.bot.notify_admins.await_args.args[0]
            self.assertIn(f'{SOURCE}/5', alert); self.assertIn(f'{SOURCE}/8', alert)
            self.assertIn('OperationalError：full', alert)
            self.assertTrue(q.queue.empty())
        await self.reopen()
        alerts = self.bot.admission_alerts
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {5: 505, 8: 808})
        await alerts.refresh([10], 1)
        self.assertEqual(alerts.snapshot()['pending'], 1)
        args = self.bot.client.edit_message.await_args.args
        self.assertEqual(args[:2], (10, 123))
        self.assertIn('仍待核对', args[2])
        self.assertIn(f'{TARGET}/505', args[2])
        await self.enqueue(self.event(8), edited=True)
        await self.process()
        await alerts.refresh([10], 1)
        self.assertEqual(alerts.snapshot()['pending'], 0)
        self.assertIn('已恢复', self.bot.client.edit_message.await_args.args[2])

    async def test_confirmation_during_admin_rpc_keeps_notification_open_until_updated(self):
        alerts = self.bot.admission_alerts
        alerts.record('monitor_edit', SOURCE, TARGET, [7], 'full', 100)
        task = NS(edit_key=(SOURCE, 7, TARGET), last_edit_at=101)

        async def send(admin, text):
            alerts.confirm_edit(task, 807)
            return NS(id=42)

        self.bot.client.send_message.side_effect = send
        await alerts.refresh([10], 1)
        await self.reopen()
        await self.bot.admission_alerts.refresh([10], 1)
        args = self.bot.client.edit_message.await_args.args
        self.assertEqual(args[:2], (10, 42))
        self.assertIn('已恢复', args[2])

    async def test_unreadable_alerts_merge_after_repair_without_overwriting_disk(self):
        old = self.bot.admission_alerts
        old.record('monitor_copy', SOURCE, TARGET, [5], 'full')
        path = old.path
        saved = path.read_bytes()
        with patch.object(Path, 'read_text', side_effect=PermissionError('busy')), self.assertLogs(level='ERROR'):
            alerts = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
        alerts.record('monitor_copy', SOURCE, TARGET, [8], 'full')
        self.assertEqual(path.read_bytes(), saved)
        path.write_bytes(b'{')
        await alerts.refresh([], 1)
        self.assertEqual(path.read_bytes(), b'{')
        self.assertTrue(alerts.snapshot()['warning'])
        path.write_bytes(saved)
        await alerts.refresh([], 1)
        self.assertFalse(alerts.snapshot()['warning'])
        restored = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
        self.assertEqual([row['ids'] for row in restored.pending()], [[5], [8]])

    async def test_damaged_row_is_quarantined_without_blocking_other_notifications(self):
        old = self.bot.admission_alerts
        old.record('monitor_edit', SOURCE, TARGET, [7], 'busy', 90)
        old.record('monitor_copy', SOURCE, TARGET, [8], 'full')
        data = json.loads(old.path.read_text(encoding='utf-8'))
        data[0]['rows'][0]['edit_at'] = None
        original = json.dumps(data)
        old.path.write_text(original, encoding='utf-8')
        with self.assertLogs(level='ERROR'):
            alerts = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
        self.bot.client.send_message.return_value = NS(id=123)
        await alerts.refresh([10], 1)
        self.assertIn('隔离', alerts.snapshot()['warning'])
        backup, = old.path.parent.glob('*.damaged-*')
        self.assertEqual(backup.read_text(encoding='utf-8'), original)
        self.assertIn(f'{SOURCE}/8', self.bot.client.send_message.await_args.args[1])
        self.assertEqual(alerts.snapshot()['pending'], 1)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {8: 808})
        await alerts.refresh([10], 1)
        notice = self.bot.client.edit_message.await_args.args[2]
        self.assertIn(backup.name, notice)
        self.assertNotIn('已恢复', notice)
        restored = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
        self.assertEqual(restored.snapshot()['damage'], {backup.name: 1})
        restored.record('monitor_edit', SOURCE, TARGET, [9], 'busy', 200)
        with patch.object(app.accounts, 'private_write', side_effect=OSError('full')):
            with self.assertRaises(OSError):
                restored.acknowledge_damage(backup.name, 10)
        self.assertIn(backup.name, restored.snapshot()['damage'])
        restored.acknowledge_damage(backup.name, 10)
        with self.assertRaises(ValueError):
            restored.acknowledge_damage(backup.name, 10)
        restored = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
        self.assertFalse(restored.snapshot()['damage'])
        self.assertEqual(restored.snapshot()['pending'], 1)
        self.assertEqual(backup.read_text(encoding='utf-8'), original)
        await restored.refresh([10], 1)
        self.assertIn('已由管理员核对', self.bot.client.edit_message.await_args.args[2])

    async def test_all_damaged_rows_keep_original_notification_open(self):
        alerts = self.bot.admission_alerts
        alerts.record('monitor_edit', SOURCE, TARGET, [7], 'busy', 20)
        self.bot.client.send_message.return_value = NS(id=123)
        await alerts.refresh([10], 1)
        data = json.loads(alerts.path.read_text(encoding='utf-8'))
        data[0]['rows'] = [None, {}]
        alerts.path.write_text(json.dumps(data), encoding='utf-8')
        with self.assertLogs(level='ERROR'):
            restored = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
        await restored.refresh([10], 1)
        self.assertIn('2 项损坏', self.bot.client.edit_message.await_args.args[2])
        reloaded = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
        self.assertEqual(list(reloaded.snapshot()['damage'].values()), [2])

    async def test_late_alert_load_reconciles_only_proven_versions_and_updates_both_messages(self):
        old = self.bot.admission_alerts
        old.record('monitor_edit', SOURCE, TARGET, [7], 'busy', 90)
        old.record('listener_cursor', SOURCE, TARGET, [], 'locked')
        old.record('monitor_copy', SOURCE, TARGET, [8], 'full')
        self.bot.client.send_message.return_value = NS(id=123)
        await old.refresh([10], 1)
        with patch.object(Path, 'read_text', side_effect=PermissionError('busy')), self.assertLogs(level='ERROR'):
            alerts = app.AdmissionAlerts(self.bot, app.MONITOR_MAP_FILE)
            alerts.record('monitor_copy', SOURCE, TARGET, [8], 'full')
            self.bot.client.send_message.return_value = NS(id=124)
            await alerts.refresh([10], 1)
            alerts.confirm_edit(NS(edit_key=(SOURCE, 7, TARGET), last_edit_at=100), 807)
            alerts.cursor_recovered(SOURCE, TARGET)
            with patch('admission_alerts.time.time', return_value=alerts.late_cursors[SOURCE, TARGET] + 1):
                alerts.record('listener_cursor', SOURCE, TARGET, [], 'fault after recovery')
            alerts.record('monitor_edit', SOURCE, TARGET, [7], 'busy', 101)
        await alerts.refresh([10], 1)
        cursor, = [row for row in alerts.pending() if row['mode'] == 'listener_cursor']
        self.assertEqual(cursor['error'], 'fault after recovery')
        alerts.cursor_recovered(SOURCE, TARGET)
        self.assertEqual(alerts.snapshot()['pending'], 2)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {8: 808})
        await alerts.refresh([10], 1)
        remaining, = alerts.pending()
        self.assertEqual(remaining['edit_at'], 101)
        self.assertEqual({call.args[1] for call in self.bot.client.edit_message.await_args_list}, {123, 124})

    async def test_pre_admission_read_failure_does_not_advance_or_clear_with_cursor(self):
        self.bot.legacy_resumed_at = 100
        event = self.event(7)
        event.message.date = datetime.fromtimestamp(1, timezone.utc)
        maps = self.bot.monitor_message_map()
        with patch.object(maps, 'get', side_effect=sqlite3.OperationalError('locked')):
            self.assertFalse(await self.bot.enqueue_monitor_post(event, event.messages, edited=True))
        self.bot._cursor_status(SOURCE, OSError('full'))
        alerts = self.bot.admission_alerts
        self.assertEqual(alerts.snapshot()['pending'], 2)
        self.bot._cursor_status(SOURCE, None)
        await alerts.refresh([], 1)
        remaining, = alerts.pending()
        self.assertIn('读取历史映射', remaining['error'])
        self.assertEqual(remaining['ids'], [7])

    async def test_duplicate_copy_requires_every_receipt_at_matching_target(self):
        maps = self.bot.monitor_message_map()
        maps.remember(SOURCE, TARGET, {5: 505})
        maps.remember(SOURCE, TARGET + 1, {6: 606})
        with patch.object(app, 'MONITOR_ADMISSION_DELAYS', ()), patch.object(
                self.bot.task_queue, 'add_task', return_value=None):
            await self.enqueue(self.event(5))
            self.assertIsNone(self.bot._admission_alert)
            await self.enqueue(self.event(5, 6, album=12))
        alerts = self.bot.admission_alerts
        await alerts.refresh([], 1)
        self.assertEqual(alerts.snapshot()['pending'], 1)
        self.assertIn('1/2', alerts.snapshot()['rows'][0]['status'])
        maps.remember(SOURCE, TARGET, {6: 607})
        await alerts.refresh([], 1)
        self.assertEqual(alerts.snapshot()['pending'], 0)

    async def test_locked_queue_cannot_delay_or_hide_confirmed_mappings(self):
        alerts = self.bot.admission_alerts
        journal = self.bot.task_queue.journal
        journal.save_channel_pts(app.AUTOMATIC_CURSOR, SOURCE, 100, post_id=10)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {5: 505, 6: 506})
        for mid in (5, 6, 7):
            alerts.record('monitor_copy', SOURCE, TARGET, [mid], 'full')
        lock = sqlite3.connect(journal.path)
        try:
            lock.execute('BEGIN EXCLUSIVE')
            with patch.object(journal, 'open', side_effect=AssertionError('used main connection')):
                await asyncio.wait_for(alerts.refresh([], 1), 3)
        finally:
            lock.close()
        pending, = alerts.pending()
        self.assertEqual(pending['ids'], [7])
        self.assertIn('SQLITE_BUSY', pending['status'])
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 507, 8: 508})
        alerts.record('monitor_copy', SOURCE, TARGET, [8], 'full')
        with patch.object(journal, 'channel_post_id', wraps=journal.channel_post_id) as cursor:
            await alerts.refresh([], 1)
            self.assertEqual(cursor.call_count, 1)
        self.assertEqual(alerts.snapshot()['pending'], 0)

    async def test_queue_and_cursor_do_not_clear_alert_when_storage_recovers(self):
        alerts = self.bot.admission_alerts
        journal = self.bot.task_queue.journal
        with patch.object(app.accounts, 'private_write', side_effect=OSError('full')), self.assertLogs(level='ERROR'):
            alerts.record('monitor_copy', SOURCE, TARGET, [5], 'full')
        self.assertTrue(alerts.snapshot()['warning'])
        journal.save_channel_pts(app.AUTOMATIC_CURSOR, SOURCE, 100, post_id=10)
        await self.enqueue(self.event(5))
        self.bot.client.send_message.return_value = NS(id=321)
        await alerts.refresh([12], 1)
        self.assertFalse(alerts.snapshot()['warning'])
        self.assertIn('队列任务', alerts.snapshot()['rows'][0]['status'])
        self.assertEqual(alerts.snapshot()['pending'], 1)
        await self.process()
        self.bot.client.edit_message.side_effect = app.errors.MessageIdInvalid(None)
        await alerts.refresh([12], 1)
        self.assertEqual(alerts.snapshot()['pending'], 0)
        self.assertEqual(self.bot.client.send_message.await_count, 2)
        self.assertIn('已恢复', self.bot.client.send_message.await_args.args[1])

    async def test_stop_during_failed_admission_does_not_revive_an_old_post(self):
        q = self.bot.task_queue
        ev = self.event(11); ev.message.edit_date = True
        attempted = asyncio.Event()
        def fail(*args):
            attempted.set(); raise sqlite3.OperationalError('full')
        with self.assertLogs(app.logger, 'ERROR'), patch.object(app, 'MONITOR_ADMISSION_DELAYS', (0.03,)), \
                patch.object(q.journal, 'save', side_effect=fail) as save:
            pending = asyncio.create_task(self.enqueue(ev))
            await attempted.wait(); await q.stop_tdl_tasks(); await pending
            self.assertEqual(save.call_count, 1)
        self.assertTrue(q.queue.empty()); self.assertIsNone(self.bot._admission_alert)

    async def test_single_copy_receipt_links_to_target_message(self):
        self.bot.report_monitor_status = AsyncMock()
        self.bot.channel_names.update({SOURCE: '素材库', TARGET: '资料归档'})
        await self.enqueue(self.event(10))
        await self.process()
        self.bot.report_monitor_status.assert_awaited_once_with(
            f'✅ 自动复制成功 · 已发布 1 条消息\n来源：素材库（{SOURCE}）\n目标：资料归档（{TARGET}）\n源帖：\nhttps://t.me/c/{SOURCE}/10\n目标帖：\nhttps://t.me/c/{TARGET}/730')

    async def test_album_copy_receipt_lists_target_messages_in_source_order(self):
        self.bot.report_monitor_status = AsyncMock()
        album = self.event(8, 12, album=44)
        self.bot.client.get_messages.return_value = album.messages
        await self.enqueue(album)
        await self.process()
        self.bot.report_monitor_status.assert_awaited_once_with(
            f'✅ 自动复制成功 · 已发布 2 条消息\n来源：{SOURCE}\n目标：{TARGET}\n源帖：\nhttps://t.me/c/{SOURCE}/8\n目标帖：\nhttps://t.me/c/{TARGET}/724?single\n'
            f'https://t.me/c/{TARGET}/736?single')
        self.bot.forward_log.add.assert_called_once_with(f'https://t.me/c/{SOURCE}/8', TARGET, True,
                                                         target_message_id=724, delivery=app.Delivery(
                                                             '自动复制', '原生复制', {8: 724, 12: 736}, True))

    async def test_resync_links_to_the_mapped_album_member_after_restart(self):
        album = self.event(8, 12, album=44)
        self.bot.client.get_messages.return_value = album.messages
        await self.enqueue(album); await self.process()
        await self.reopen()
        respond = AsyncMock()
        with patch.object(app, 'ADMIN_IDS', [61]):
            await self.bot.run_admin_action(NS(sender_id=61, chat_id=61), ['/resync', str(SOURCE), '12'], respond)
        self.assertIn(f'https://t.me/c/{TARGET}/736?single', respond.await_args.args[0].split())
        self.bot.client.forward.assert_not_awaited()

    async def test_partial_album_receipt_separates_confirmed_and_unresolved(self):
        self.bot.report_monitor_status = AsyncMock()
        album = self.event(8, 12, album=44)
        self.bot.client.get_messages.return_value = album.messages
        self.bot.client.forward.side_effect = lambda req: NS(updates=[
            app.types.UpdateMessageID(id=736, random_id=req.random_id[1])])
        await self.enqueue(album)
        with self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        record = self.bot.forward_log.add.call_args.kwargs['delivery']
        self.assertEqual(record.members, {8: 0, 12: 736})
        self.assertTrue(record.album)
        notice = self.bot.report_monitor_status.await_args.args[0]
        self.assertIn('原生复制：部分消息已确认，其余待核对。不会自动重发。\n待核对的源消息 ID：[8]', notice)
        self.assertEqual(notice.split('已确认的成员：\n')[1], f'源消息 12：\nhttps://t.me/c/{TARGET}/736?single')
        self.assertEqual(self.bot.task_queue.journal.reviews()[1][0]['message_ids'], [8])

    async def test_no_confirmations_notice_does_not_claim_partial_delivery(self):
        self.bot.report_monitor_status = AsyncMock()
        self.bot.client.forward.side_effect = lambda request: NS(updates=[])
        await self.enqueue(self.event(8))
        with self.assertLogs(app.logger, 'ERROR'):
            self.assertEqual((await self.process()).status, app.TaskStatus.UNCONFIRMED)
        notice = self.bot.report_monitor_status.await_args.args[0]
        self.assertIn('尚未确认消息是否送达。不会自动重发。\n待核对的源消息 ID：[8]', notice)
        self.assertNotIn('部分消息已确认', notice)
        self.assertNotIn('已确认的成员', notice)

    async def test_confirmed_copy_committed_before_status_notification(self):
        entered = asyncio.Event()
        async def notify(*args, **kw):
            entered.set(); await asyncio.Future()
        self.bot.report_monitor_status = notify
        await self.enqueue(self.event(10)); await self.bot.task_queue.start()
        await asyncio.wait_for(entered.wait(), 2)
        q = await self.reopen()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 10, TARGET), 730)
        self.assertEqual(q.journal.reviews()[0], 0); self.assertTrue(q.queue.empty())

    async def test_mixed_album_old_queue_recovery_reviews_only_unconfirmed_ids(self):
        await self.enqueue(self.event(3, 4, album=60))
        q = self.bot.task_queue
        task = q.queue.get_nowait(); q.queue.task_done(); q.begin_send(task)
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {3: 77})
        q = await self.reopen()
        count, reviews = q.journal.reviews()
        self.assertEqual((count, reviews[0]['message_ids']), (1, [4]))
        self.assertTrue(reviews[0]['link'].endswith('/4')); self.assertTrue(q.queue.empty())

    async def test_pruned_edits_do_not_evict_a_waiting_new_edit(self):
        m = self.bot.monitor_message_map(); m.remember(SOURCE, TARGET, {11: 750, 12: 751})
        with m.db:
            m.db.execute('UPDATE monitor_messages SET confirmed_at=1')
        m.cleanup_if_due(7)
        for mid in (10, 11, 12):
            await self.enqueue(self.event(mid), edited=True)
            await self.process()
        self.assertEqual([key for key, _ in self.bot.task_queue.held_edits()], [(SOURCE, 10, TARGET)])
        await self.enqueue(self.event(10))
        await self.process()
        await self.process()
        self.bot.client.edit_message.assert_awaited_once()

    async def test_oldest_of_4097_waiting_edits_survives_and_syncs(self):
        await self.enqueue(self.event(1), edited=True)
        oldest = await self.process()
        queue = self.bot.task_queue
        # Populate a backlog in one transaction using the persisted format of the first edit.
        with queue.journal.open() as db:
            db.executemany(
                "INSERT INTO jobs(state,payload) SELECT state,json_set(payload,'$.message_ids[0]',?,'$.link',?) "
                "FROM jobs WHERE id=?",
                ((mid, f'https://t.me/c/{SOURCE}/{mid}', oldest.job_id) for mid in range(2, 4097)))
        queue = await self.reopen()
        await self.enqueue(self.event(4097), edited=True)
        await self.process()
        self.assertEqual(queue.snapshot(0)['counts']['early_edits'], 4097)
        self.assertEqual(queue.held_edits(offset=4096, limit=1)[0][1].job_id, oldest.job_id)
        await self.enqueue(self.event(1))
        await self.process()
        await self.process()
        self.bot.client.edit_message.assert_awaited_once()
        self.assertEqual(queue.snapshot(0)['counts']['early_edits'], 4096)
        self.assertFalse(queue.held_edits(job_id=oldest.job_id))
