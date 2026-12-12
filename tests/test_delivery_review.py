import json
import sqlite3
import time
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from queue_view import forward_task
from test_monitor_tdl_fallback import photo, text


class DeliveryReviewTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def test_upgrade_retires_legacy_markers_without_losing_mappings_or_replaying_albums(self):
        queue = self.bot.task_queue
        maps = self.bot.monitor_message_map()
        maps.remember(SOURCE, TARGET, {11: 511})
        with maps.db as db:
            db.execute('CREATE TABLE review_marker_targets(target INTEGER PRIMARY KEY)')
            db.execute('CREATE TABLE review_markers(job,source,target,mid,phase,payload)')
            db.execute('INSERT INTO review_markers VALUES(?,?,?,?,?,?)',
                       (1, SOURCE, TARGET, 580, 'ready', json.dumps(dict(members=[12, 13], grouped_id=7))))
        maps.close()
        self.bot._monitor_message_map = None
        with queue.journal.open() as db:
            db.execute('CREATE TABLE review_holds(job INTEGER PRIMARY KEY)')
            db.execute('INSERT INTO review_holds VALUES(1)')
            db.execute("INSERT INTO jobs VALUES(1,'wait_marker',?)",
                       (json.dumps(dict(mode='monitor_copy', flood_marker='scheduled')),))
        queue.journal.close()
        queue._restore()
        self.assertEqual(queue.journal.restore(), [])
        maps = self.bot.monitor_message_map()
        self.assertTrue(maps.dismissed_copy(SOURCE, TARGET, [14], 7))
        self.assertEqual(maps.get(SOURCE, 11, TARGET), 511)
        self.assertEqual(maps.list_mappings(1, 10)['total'], 1)
        self.assertFalse(maps.db.execute("SELECT 1 FROM sqlite_master WHERE name LIKE 'review_marker%'").fetchone())
        await self.enqueue(self.event(12, 13, album=7))
        self.assertTrue(queue.queue.empty())

    async def test_archived_target_cannot_be_rebound_after_expiry_or_clear(self):
        maps = self.bot.monitor_message_map()
        for mid, archived in ((12, 'expiry'), (13, 'clear')):
            target_mid = mid + 600
            with self.subTest(archived=archived):
                maps.remember(SOURCE, TARGET, {mid - 10: target_mid})
                task = await self.fail_forward(text(mid))
                self.targets[target_mid] = text(target_mid)
                self.targets[target_mid].out = True
                if archived == 'expiry':
                    self.now += 2 * 86400
                    maps.cleanup_if_due(1)
                else:
                    await self.bot.clear_monitor_mappings()
                self.assertIsNone(maps.get(SOURCE, mid - 10, TARGET))
                with self.assertRaisesRegex(ValueError, '已绑定其他'):
                    await self.service.bind(self.bot.review_copy_task(task.job_id), target_mid)
                self.assertIsNone(maps.get(SOURCE, mid, TARGET))
                self.assertIsNotNone(self.bot.task_queue.journal.review(task.job_id))
        self.client.edit_message.assert_not_awaited()

        # Reopen the v1.1.14 archive layout: it has source tombstones but no target IDs.
        with maps.db:
            maps.db.execute('DROP TABLE monitor_pruned_targets')
            maps.db.execute('DROP TABLE monitor_legacy_target_cutoffs')
        maps.close()
        self.bot._monitor_message_map = None
        maps = self.bot.monitor_message_map()
        task = await self.fail_forward(text(14))
        review = self.bot.review_copy_task(task.job_id)
        old_target = self.targets[612]
        old_target.date = datetime.fromtimestamp(self.now - 86400, timezone.utc)
        with self.assertRaisesRegex(ValueError, '需要本任务的送达回执'):
            await self.service.bind(review, old_target.id)
        self.assertIsNone(maps.get(SOURCE, 14, TARGET))
        fresh_target = text(614)
        fresh_target.date = datetime.fromtimestamp(self.now + 1, timezone.utc)
        fresh_target.out = True
        self.targets[614] = fresh_target
        await self.service.bind(review, fresh_target.id)
        self.assertEqual(maps.get(SOURCE, 14, TARGET), 614)

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.service = self.bot.delivery_review
        self.now = time.time()
        patch.object(app, 'time', NS(time=lambda: self.now, monotonic=time.monotonic)).start()
        self.client = self.bot.client
        self.client.get_me = AsyncMock(return_value=NS(id=31337))
        self.bot.forward_log.get_recent.return_value = []
        self.posts, self.targets = {}, {}
        self.client.get_messages.side_effect = self.read
        self.client.forward.side_effect = self.rpc

    async def read(self, peer, *, ids):
        found = self.posts if peer.channel_id == SOURCE else self.targets
        return found.get(ids) if isinstance(ids, int) else [found[mid] for mid in ids if mid in found]

    async def rpc(self, request):
        raise TimeoutError()

    async def fail_forward(self, *posts):
        self.posts = {post.id: post for post in posts}
        await self.enqueue(self.event(*self.posts, album=posts[0].grouped_id))
        task = await self.process()
        return task

    async def test_partial_delivery_can_bind_full_album_but_cannot_create_another(self):
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        first = photo(600, group=9, media_id=12)
        second = photo(601, group=9, media_id=13)
        first.out = second.out = True
        self.targets = {600: first, 601: second}
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {12: 600}, 'bot', album_member=True)
        await self.service.bind(self.bot.review_copy_task(task.job_id), 601)
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 12, TARGET), (600, True))
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 13, TARGET), (601, True))

    async def test_missing_tdl_receipt_binds_only_verified_album_from_original_publisher(self):
        maps = self.bot.monitor_message_map()
        ids = [12, 13]
        reserved = maps.reserve(SOURCE, TARGET, ids, whole_album=True)
        task = app.ForwardTask(
            None, f'https://t.me/c/{SOURCE}/12', None, SOURCE, TARGET,
            mode='monitor_copy', source_chat_id=SOURCE, message_ids=ids, grouped_id=7, album_event_ids=ids,
            auto_tdl_attempt=dict(actor=42, reserved=list(reserved.items()), edit_target=None),
        )
        self.bot.task_queue.journal.save(task, 'review')
        review = self.bot.review_copy_task(task.job_id)
        self.bot.tdl._run_command = run = AsyncMock()
        self.bot.user_client = NS(get_messages=AsyncMock())
        self.bot.is_user_monitor_active = lambda: True
        rows = [
            {'actor': 42, 'from': SOURCE, 'to': TARGET, 'group': 7, 'source': mid, 'target': mid + 600,
             'date': int(self.now), 'source_key': f'photo:{mid}:False', 'target_key': f'photo:{mid}:False'}
            for mid in ids
        ]
        first, second = rows
        for code, result in (
            (1, rows), (0, [first]), (0, [first, second, second]),
            (0, [first, dict(second, actor=77)]), (0, [first, dict(second, to=TARGET+1)]),
            (0, [first, dict(second, source=14)]), (0, [first, dict(second, target=612)]),
            (0, [first, dict(second, target=614)]), (0, [first, dict(second, group=8)]),
            (0, [first, dict(second, target_key='photo:999:False')]),
        ):
            with self.subTest(code=code, result=result):
                run.return_value = code, '\n'.join(map(json.dumps, result)), ''
                with self.assertRaises(ValueError):
                    await self.service.bind(review, 613)
                self.assertIsNone(maps.get(SOURCE, 12, TARGET))
                self.assertIsNone(maps.get(SOURCE, 13, TARGET))
                self.assertIsNotNone(self.bot.task_queue.journal.review(task.job_id))
        run.return_value = 0, '\n'.join(map(json.dumps, rows)), ''
        await self.service.bind(review, 613)
        command = run.await_args.args[0]
        self.assertEqual(command[3:5], ['relay-identity', 'verify'])
        self.assertEqual(command[command.index('--actor') + 1], '42')
        self.assertEqual(command[command.index('--target') + 1], '613')
        self.client.get_messages.assert_not_awaited()
        self.bot.user_client.get_messages.assert_not_awaited()
        for mid in ids:
            self.assertEqual(maps.mapped_post(SOURCE, mid, TARGET), (mid + 600, True))
            self.assertEqual(maps.sender_role(SOURCE, mid, TARGET), 'tdl:42')
        self.assertIsNone(self.bot.task_queue.journal.review(task.job_id))

    async def test_bind_rejects_different_media_without_a_matching_receipt(self):
        task = await self.fail_forward(photo(12, media_id=1001))
        review = self.bot.review_copy_task(task.job_id)
        different = photo(600, media_id=2002)
        different.out = True
        self.targets[600] = different
        mappings = self.bot.monitor_message_map()

        with self.assertRaisesRegex(ValueError, '无法核对'):
            await self.service.bind(review, 600)
        self.assertIsNone(mappings.get(SOURCE, 12, TARGET))

        self.bot.task_queue.save_copy_receipts(review, {12: 600}, state='review')
        await self.service.bind(self.bot.review_copy_task(task.job_id), 600)
        self.assertEqual(mappings.get(SOURCE, 12, TARGET), 600)
        self.assertEqual(mappings.cloned_media_keys(SOURCE, 12, TARGET), ('photo:1001:False', 'photo:2002:False'))

    async def test_review_keeps_confirmed_receipt_when_mapping_and_history_are_unavailable(self):
        async def partial(request):
            return NS(updates=[app.types.UpdateMessageID(id=600, random_id=request.random_id[0])])

        self.client.forward.side_effect = partial
        mappings = self.bot.monitor_message_map()
        with patch.object(mappings, 'remember', side_effect=sqlite3.OperationalError('disk full')):
            job = (await self.fail_forward(photo(12, group=7), photo(13, group=7))).job_id
        self.assertIsNone(mappings.get(SOURCE, 12, TARGET))
        row = {'job_id': job, 'to': TARGET, 'members': [[12, 600]]}
        history = [row] + [{'job_id': job + i, 'to': TARGET} for i in range(1, 101)]
        self.bot.forward_log.get_recent.return_value = history[-100:]
        self.bot.forward_log.get_all.return_value = []
        await self.bot.task_queue.stop()
        self.bot.task_queue._restore()

        review = self.bot.review_copy_task(job)
        self.assertFalse(self.service.can_retry(review))
        detail = forward_task(self.bot, job)
        self.assertEqual((detail['confirmed'], detail['count']), (1, 2))
        self.assertEqual(detail['target_posts'], [f'https://t.me/c/{TARGET}/600?single'])
        self.assertEqual(self.client.forward.await_count, 1)

    async def test_restart_migrates_legacy_receipts_by_job_and_channel_scope(self):
        job = (await self.fail_forward(photo(12, group=7), photo(13, group=7))).job_id
        history = {'job_id': job, 'origin': 'monitor', 'source_channel': None, 'from': f'https://t.me/c/{SOURCE}/12',
                   'to': TARGET, 'members': [[12, 600], [13, 0]]}
        wrong_peer = {**history, 'to': TARGET + 1, 'members': [[13, 900]]}
        self.bot.forward_log.get_all.return_value = [history, wrong_peer]
        queue = self.bot.task_queue
        await queue.stop()
        queue._restore()
        self.bot.forward_log.get_all.return_value = []
        await queue.stop()
        queue._restore()
        self.assertEqual(self.service.confirmed_members(self.bot.review_copy_task(job)), {12: 600})
