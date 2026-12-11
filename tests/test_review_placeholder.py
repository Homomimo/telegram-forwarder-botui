import asyncio
import sqlite3
import time
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import review_placeholder
from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from queue_view import forward_task
from review_placeholder import marker_text
from test_monitor_tdl_fallback import photo, text


class ReviewPlaceholderTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def test_archived_target_cannot_be_rebound_after_expiry_or_clear(self):
        maps = self.bot.monitor_message_map()
        self.lose_native = True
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

    async def test_edit_received_during_manual_repair_updates_to_latest_version(self):
        task = await self.fail_forward(text(12))
        async def edit_during_write(*args, **kwargs):
            self.posts[12].raw_text = '第二版'
            await self.enqueue(self.event(12), edited=True)
            await self.process()
            self.assertEqual(len(self.bot.task_queue.held_edits()), 1)
            await self.edit(*args, **kwargs)
        self.client.edit_message.side_effect = edit_during_write
        await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.targets[581].raw_text, 'text')
        self.client.edit_message.side_effect = None
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.client.edit_message.await_args.args[1], 581)
        self.assertEqual(self.client.edit_message.await_args.kwargs['text'], '第二版')
        self.assertEqual(self.bot.task_queue.journal.restore(), [])

    async def test_manual_repair_and_bind_wake_preexisting_held_edit_once(self):
        for mid, bind in ((12, False), (13, True)):
            with self.subTest(bind=bind):
                await self.enqueue(self.event(mid), edited=True)
                await self.process()
                self.lose_native = bind
                task = await self.fail_forward(text(mid))
                review = self.bot.review_copy_task(task.job_id)
                if bind:
                    self.targets[610] = text(610)
                    self.targets[610].out = True
                    await self.service.bind(review, 610)
                else:
                    await self.service.repair(review)
                queue = self.bot.task_queue
                self.assertEqual(queue.held_edits(), [])
                self.assertEqual(queue.queue.qsize(), 1)
                with patch.object(self.client, 'edit_message', AsyncMock()) as edit:
                    self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
                    edit.assert_awaited_once()
                self.assertEqual(queue.journal.restore(), [])

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.service = self.bot.review_placeholders
        self.now = time.time()
        for module in (app, review_placeholder):
            patch.object(module, 'time', NS(time=lambda: self.now, monotonic=time.monotonic)).start()
        self.service.set_enabled(TARGET, True)
        self.client = self.bot.client
        self.client.get_me = AsyncMock(return_value=NS(id=31337))
        self.bot.forward_log.get_recent.return_value = []
        self.posts, self.targets = {}, {}
        self.client.get_messages.side_effect = self.read
        self.sent = []
        self.reject_native = True
        self.lose_marker = False
        self.lose_native = False
        self.fail_link = False
        self.native_wait = None
        self.marker_wait = None
        self.marker_attempts = 0
        self.partial_album = False
        self.next_marker = 581
        self.client.forward.side_effect = self.rpc
        self.client.edit_message.side_effect = self.edit

    async def read(self, peer, *, ids):
        found = self.posts if peer.channel_id == SOURCE else self.targets
        return found.get(ids) if isinstance(ids, int) else [found[mid] for mid in ids if mid in found]

    async def rpc(self, request):
        methods = app.functions.messages
        if isinstance(request, methods.SendMessage):
            self.assertTrue(request.silent)
            self.marker_attempts += 1
            if self.marker_wait:
                raise self.marker_wait
            self.sent.append('marker')
            mid = self.next_marker
            self.next_marker += 1
            self.targets[mid] = NS(id=mid, raw_text=request.message, media=None, entities=[], grouped_id=None, out=True)
            if self.lose_marker:
                raise TimeoutError()
            return NS(updates=[app.types.UpdateMessageID(id=mid, random_id=request.random_id)])
        if self.lose_native:
            raise TimeoutError()
        if self.native_wait:
            raise self.native_wait
        if self.reject_native:
            raise app.errors.ChatWriteForbidden(None)
        self.sent.append('album')
        nonces = request.random_id[:1] if self.partial_album else request.random_id
        return NS(updates=[app.types.UpdateMessageID(id=600 + i, random_id=nonce)
                           for i, nonce in enumerate(nonces)])

    async def edit(self, target, mid, body, *, file=None, formatting_entities=None, **options):
        if self.fail_link and '已补齐' in body:
            raise TimeoutError()
        media = next((post.media for post in self.posts.values() if post.raw_text == body), None) if file else None
        self.targets[mid] = NS(id=mid, raw_text=body, media=media, entities=formatting_entities or [],
                               grouped_id=None, out=True)

    async def fail_forward(self, *posts):
        self.posts = {post.id: post for post in posts}
        await self.enqueue(self.event(*self.posts, album=posts[0].grouped_id))
        task = await self.process()
        return task

    async def run_retry(self):
        queue = self.bot.task_queue
        timer, task = next(iter(queue._retry_timers.items()))
        del queue._retry_timers[timer]
        timer.cancel()
        self.now = max(self.now, task.ready_at)
        queue.queue.put_nowait(task)
        return await self.process()

    async def test_manual_placeholder_link_respects_the_persisted_server_deadline(self):
        queue = self.bot.task_queue
        await self.enqueue(self.event(22))
        task = queue.queue.get_nowait()
        queue.queue.task_done()
        task.ready_at = self.now + 5  # Older jobs persisted only the combined deadline.
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {22: 702})
        self.service.change(self.service.claim(task), 'link_pending', mid=581, role='bot', actor=31337,
                            pairs={22: 702})
        self.targets[581] = text(581)
        self.targets[581].raw_text = marker_text(task.job_id)
        with patch.object(self.client, 'edit_message', AsyncMock(side_effect=app.errors.FloodWait(120))) as write:
            with self.assertRaises(app.SyncWriteDeferred) as waiting:
                await self.service.repair(self.bot.review_copy_task(task.job_id))
            self.assertEqual(waiting.exception.ready_at, self.now + 5)
            write.assert_not_awaited()
            self.now += 5
            with self.assertRaises(app.errors.FloodWait):
                await self.service.repair(self.bot.review_copy_task(task.job_id))
            queue.journal.close()
            self.bot.task_queue = app.TaskQueue(self.bot)
            self.bot.task_queue._restore()
            self.now += 119
            with self.assertRaises(app.SyncWriteDeferred) as waiting:
                await self.service.repair(self.bot.review_copy_task(task.job_id))
            self.assertEqual(waiting.exception.ready_at, self.now + 1)
            write.assert_awaited_once()
        self.now += 1
        await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'done')
        self.assertIn(f'https://t.me/c/{TARGET}/702', self.targets[581].raw_text)

    async def test_restart_between_hold_and_marker_insert_retries_only_confirmed_rejection(self):
        class ProcessInterrupted(BaseException):
            pass

        queue = self.bot.task_queue
        self.client.account_id = 31337
        self.native_wait = app.errors.FloodWait(60)

        def interrupt_claim(task, *, state):
            queue.journal.hold_review(task, state=state)
            raise ProcessInterrupted()

        with patch.object(self.service, 'claim', side_effect=interrupt_claim), self.assertRaises(ProcessInterrupted):
            await self.fail_forward(text(12))
        (job, state, _), = queue.journal.restore()
        self.assertEqual(state, 'wait_marker')
        self.assertTrue(queue.journal.review_held(job))
        self.assertIsNone(self.service.get(job))
        rejected_request = self.client.forward.await_args.args[0]
        queue.journal.close()
        queue = self.bot.task_queue = app.TaskQueue(self.bot)
        queue._restore()
        self.assertFalse(queue.journal.review_held(job))
        self.assertEqual(queue.journal.restore()[0][1], 'retry_rejected')
        resumed, = queue._retry_timers.values()
        self.assertEqual(resumed.ready_at, self.now + 60)
        self.assertTrue(queue.queue.empty())
        self.native_wait = None
        self.reject_native = False
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.client.forward.await_args.args[0].random_id, rejected_request.random_id)
        self.assertEqual(self.marker_attempts, 0)
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 12, TARGET), 600)

    async def test_flood_marker_auto_fills_single_post_without_changing_target_id(self):
        queue = self.bot.task_queue
        for post in (text(12), photo(13)):
            with self.subTest(mid=post.id):
                self.native_wait = app.errors.FloodWait(60)
                task = await self.fail_forward(post)
                marker = self.service.get(task.job_id)
                self.assertEqual((task.status, marker['phase']), (app.TaskStatus.PENDING, 'ready'))
                self.assertEqual(self.targets[marker['mid']].raw_text, marker_text(task.job_id))
                self.assertGreater(task.ready_at - self.now, 58)
                self.assertTrue(queue.queue.empty())
                self.assertEqual(queue.journal.restore()[0][1], 'wait_marker')
                await self.enqueue(self.event(post.id))
                await self.process()
                self.assertEqual(queue.journal.reviews()[0], 0)
                self.native_wait = None
                self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
                self.assertEqual(self.targets[marker['mid']].raw_text, post.raw_text)
                self.assertEqual(self.targets[marker['mid']].media, post.media)
                self.assertEqual(self.bot.monitor_message_map().get(SOURCE, post.id, TARGET), marker['mid'])
                self.assertEqual(queue.journal.restore(), [])
        self.assertEqual(self.sent, ['marker', 'marker'])

    async def test_automatic_failure_markers_share_target_interval_and_resume_after_restart(self):
        queue = self.bot.task_queue
        queue.set_sync_interval(TARGET, 90)
        first = await self.fail_forward(text(12))
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(queue.journal.sync_pacing(TARGET)[1], self.now)
        # Start with a second confirmed failure while the target is still waiting.
        await self.enqueue(self.event(13))
        task = queue.queue.get_nowait()
        queue.queue.task_done()
        await self.service.automatic(task)
        self.assertEqual(self.service.get(task.job_id)['phase'], 'new')
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(task.ready_at, self.now + 90)
        for timer in list(queue._retry_timers):
            timer.cancel()
        queue._retry_timers.clear()
        queue._loaded = False
        queue._restore()
        self.assertEqual((await self.run_retry()).job_id, task.job_id)
        self.assertEqual(self.sent, ['marker', 'marker'])
        self.assertEqual(queue.journal.sync_pacing(TARGET)[1], self.now)
        self.assertEqual(queue.journal.reviews()[0], 2)
        self.assertNotEqual(self.service.get(first.job_id)['mid'], self.service.get(task.job_id)['mid'])

    async def test_flood_during_read_can_publish_marker_without_a_copy_rpc(self):
        post = text(12)
        with patch.object(self.bot, 'monitor_route', AsyncMock(side_effect=app.errors.FloodWait(60))):
            task = await self.fail_forward(post)
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(self.client.forward.await_count, 1)
        self.assertEqual(self.service.get(task.job_id)['phase'], 'ready')
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.sent, ['marker'])

    async def test_no_marker_when_target_switch_is_off_or_slowmode_already_blocks_posting(self):
        for mid, enabled, error in ((12, False, app.errors.FloodWait(60)),
                                    (13, True, app.errors.SlowmodeWait(60))):
            with self.subTest(enabled=enabled):
                self.service.set_enabled(TARGET, enabled)
                self.native_wait = error
                task = await self.fail_forward(text(mid))
                self.assertIsNone(self.service.get(task.job_id))
                request = self.client.forward.await_args.args[0]
                self.assertEqual(self.marker_attempts, 0)
                self.native_wait = None
                self.reject_native = False
                self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
                self.assertIs(self.client.forward.await_args.args[0], request)

    async def test_marker_target_flood_extends_wait_and_retries_original_request(self):
        self.native_wait = app.errors.FloodWait(60)
        self.marker_wait = app.errors.FloodWait(120)
        task = await self.fail_forward(text(12))
        original = self.client.forward.await_args_list[0].args[0]
        journal = self.bot.task_queue.journal
        self.assertEqual(self.marker_attempts, 1)
        self.assertEqual(self.sent, [])
        self.assertGreater(task.ready_at - self.now, 118)
        self.assertIsNone(self.service.get(task.job_id))
        self.assertFalse(journal.review_held(task.job_id))
        self.assertEqual(journal.restore()[0][1], 'retry_rejected')
        self.native_wait = self.marker_wait = None
        self.reject_native = False
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertIs(self.client.forward.await_args.args[0], original)
        self.assertEqual(self.marker_attempts, 1)
        self.assertEqual(journal.restore(), [])

    async def test_local_cooldown_blocks_marker_during_source_read_flood(self):
        queue = self.bot.task_queue
        queue.journal.set_sync_interval(TARGET, 12)
        self.reject_native = False

        async def source_wait(task):
            queue.journal.save_sync_write(TARGET, self.now)  # A concurrent write completed during the read.
            raise app.errors.FloodWait(3)

        with patch.object(self.bot, 'monitor_route', AsyncMock(side_effect=source_wait)) as route:
            task = await self.fail_forward(text(12))
        route.assert_awaited_once()
        self.assertEqual(task.ready_at, self.now + 12)
        self.assertEqual(self.marker_attempts, 0)
        self.assertIsNone(self.service.get(task.job_id))
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)

    async def test_marker_consumes_a_slot_and_single_fill_uses_later_local_deadline(self):
        queue = self.bot.task_queue
        queue.journal.set_sync_interval(TARGET, 12)
        self.native_wait = app.errors.FloodWait(3)
        task = await self.fail_forward(text(12))
        self.assertEqual(task.ready_at, self.now + 12)
        self.assertEqual(self.sent, ['marker'])
        self.client.edit_message.assert_not_awaited()
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 12, TARGET), 581)
        self.client.edit_message.assert_awaited_once()

    async def test_album_link_write_has_own_slot_and_later_server_wait_after_restart(self):
        queue = self.bot.task_queue
        queue.journal.set_sync_interval(TARGET, 5)
        self.native_wait = app.errors.FloodWait(20)
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        self.assertEqual(task.ready_at, self.now + 20)
        self.native_wait = None
        self.reject_native = False
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.PENDING)
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertEqual(self.service.get(task.job_id)['phase'], 'link_pending')
        self.assertEqual(task.ready_at, self.now + 5)
        self.client.edit_message.assert_not_awaited()
        with patch.object(self.client, 'edit_message', AsyncMock(side_effect=app.errors.FloodWait(15))):
            self.assertEqual((await self.run_retry()).status, app.TaskStatus.PENDING)
        deadline = self.now + 15
        self.assertEqual(task.ready_at, deadline)
        await queue.stop()
        queue._restore()
        resumed, = queue._retry_timers.values()
        self.assertEqual(resumed.ready_at, deadline)
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertIn(f'https://t.me/c/{TARGET}/600', self.targets[581].raw_text)

    async def test_flood_album_marker_resumes_after_restart_and_publishes_once_with_link(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        queue = self.bot.task_queue
        saved = task.ready_at
        await queue.stop()
        queue._restore()
        resumed, = queue._retry_timers.values()
        self.assertEqual((resumed.job_id, resumed.ready_at), (task.job_id, saved))
        self.native_wait = None
        self.reject_native = False
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertIn(f'https://t.me/c/{TARGET}/600', self.targets[581].raw_text)
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 13, TARGET), (601, True))
        self.assertEqual(queue.journal.restore(), [])

    async def test_flood_album_marker_rechecks_members_admitted_during_source_read(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(photo(8, group=60), photo(9, group=60))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'ready')
        self.native_wait = None
        self.reject_native = False
        reading, release = asyncio.Event(), asyncio.Event()

        async def read(peer, *, ids):
            found = await self.read(peer, ids=ids)
            if peer.channel_id == SOURCE and not isinstance(ids, int):
                reading.set()
                await release.wait()
            return found

        self.client.get_messages.side_effect = read
        pending = asyncio.create_task(self.run_retry())
        try:
            await asyncio.wait_for(reading.wait(), 2)
            late = self.event(10, album=60)
            self.posts[10] = photo(10, group=60)
            with patch.object(app, 'MONITOR_ALBUM_WAIT', 900):
                await self.bot.enqueue_monitor_post(late, late.messages, album_member=True)
        finally:
            release.set()
            retried = await asyncio.wait_for(pending, 3)
        self.assertEqual(retried.status, app.TaskStatus.PENDING)
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(self.service.get(task.job_id)['phase'], 'ready')

        self.client.get_messages.side_effect = self.read
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        forwards = [call.args[0].id for call in self.client.forward.await_args_list
                    if isinstance(call.args[0], app.functions.messages.ForwardMessages)]
        self.assertEqual(forwards, [[8, 9], [8, 9, 10]])  # The first request was explicitly rejected.
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 10, TARGET), 602)

    async def prepare_flood_album_marker(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(photo(8, group=60), photo(9, group=60))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'ready')
        self.native_wait = None
        self.reject_native = False
        return task

    async def hold_late_album_member(self):
        self.posts[10] = photo(10, group=60)
        late = self.event(10, album=60)
        late.bootstrap_since = 40
        late.message.date = datetime.fromtimestamp(40, timezone.utc)
        await self.enqueue(late)
        review = self.service.journal.boundary_review_for(SOURCE, TARGET, [10], 60)
        self.assertIsNotNone(review)
        return review

    async def test_flood_marker_does_not_publish_a_visible_unapproved_album_member(self):
        marker = await self.prepare_flood_album_marker()
        review = await self.hold_late_album_member()
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.PENDING)
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(self.service.get(marker.job_id)['phase'], 'ready')

        queue = self.bot.task_queue
        await queue.confirm_boundary_copy(review['job_id'], 3)
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)  # The marker owns delivery.
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 10, TARGET), 602)
        self.assertEqual(queue.journal.restore(), [])

    async def test_flood_marker_does_not_send_old_subset_when_boundary_review_arrives_during_read(self):
        marker = await self.prepare_flood_album_marker()
        reading, release = asyncio.Event(), asyncio.Event()

        async def read(peer, *, ids):
            found = await self.read(peer, ids=ids)
            if peer.channel_id == SOURCE and not isinstance(ids, int):
                reading.set()
                await release.wait()
            return found

        self.client.get_messages.side_effect = read
        worker = asyncio.create_task(self.run_retry())
        try:
            await asyncio.wait_for(reading.wait(), 2)
            await self.hold_late_album_member()
        finally:
            release.set()
            resumed = await asyncio.wait_for(worker, 3)
        self.assertEqual(resumed.status, app.TaskStatus.PENDING)
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(self.service.get(marker.job_id)['phase'], 'ready')

    async def test_flood_marker_source_timeout_before_publication_remains_scheduled(self):
        marker = await self.prepare_flood_album_marker()

        async def read(peer, *, ids):
            if peer.channel_id == SOURCE:
                raise TimeoutError('temporary source timeout')
            return await self.read(peer, ids=ids)

        self.client.get_messages.side_effect = read
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.PENDING)
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(self.service.get(marker.job_id)['phase'], 'ready')
        self.client.get_messages.side_effect = self.read
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.sent, ['marker', 'album'])

    async def test_original_partial_delivery_goes_to_review_without_trying_marker(self):
        self.reject_native = False
        self.partial_album = True
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        self.assertEqual(task.status, app.TaskStatus.UNCONFIRMED)
        self.assertEqual(self.marker_attempts, 0)
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 12, TARGET), 600)
        self.assertIsNone(self.bot.monitor_message_map().get(SOURCE, 13, TARGET))
        self.assertFalse(self.bot.task_queue._retry_timers)

    async def test_partial_auto_fill_goes_to_review_with_confirmed_member(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        self.native_wait = None
        self.reject_native = False
        self.partial_album = True
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.UNCONFIRMED)
        record = self.service.get(task.job_id)
        self.assertEqual((record['phase'], record['confirmed']), ('publishing', {'12': 600}))
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertFalse(self.bot.task_queue._retry_timers)
        self.assertIsNotNone(self.bot.task_queue.journal.review(task.job_id))

    async def test_lost_flood_marker_receipt_leaves_review_without_automatic_retry(self):
        self.native_wait = app.errors.FloodWait(60)
        self.lose_marker = True
        task = await self.fail_forward(text(12))
        self.assertEqual(task.status, app.TaskStatus.UNCONFIRMED)
        self.assertEqual(self.service.get(task.job_id)['phase'], 'creating')
        queue = self.bot.task_queue
        await queue.stop()
        queue._restore()
        self.assertFalse(queue._retry_timers)
        self.assertTrue(queue.queue.empty())
        self.assertTrue(queue.journal.review_held(task.job_id))
        self.assertEqual(self.sent, ['marker'])

    async def test_uncertain_album_link_edit_keeps_mapping_and_never_republishes(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        self.native_wait = None
        self.reject_native = False
        self.fail_link = True
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.UNCONFIRMED)
        self.assertEqual(self.service.get(task.job_id)['phase'], 'link_pending')
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 12, TARGET), 600)
        self.assertFalse(self.bot.task_queue._retry_timers)
        self.fail_link = False
        await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertIn(f'https://t.me/c/{TARGET}/600', self.targets[581].raw_text)

    async def test_ambiguous_album_publication_is_not_replayed_after_restart(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        self.lose_native = True
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.UNCONFIRMED)
        self.assertEqual(self.service.get(task.job_id)['phase'], 'publishing')
        queue = self.bot.task_queue
        await queue.stop()
        queue._restore()
        self.assertTrue(queue.queue.empty())
        self.assertFalse(queue._retry_timers)
        self.assertIsNotNone(queue.journal.review(task.job_id))
        self.assertEqual(self.client.forward.await_count, 3)

    async def test_flood_during_auto_fill_keeps_marker_and_waits_again(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(text(12))
        with patch.object(self.client, 'edit_message', AsyncMock(side_effect=app.errors.FloodWait(120))):
            self.assertEqual((await self.run_retry()).status, app.TaskStatus.PENDING)
        marker = self.service.get(task.job_id)
        self.assertEqual((marker['phase'], marker['mid']), ('ready', 581))
        self.assertGreater(marker['retry_at'] - self.now, 118)
        self.assertGreater(task.ready_at - self.now, 118)
        self.assertEqual((await self.run_retry()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.sent, ['marker'])

    async def test_stopping_queued_auto_fill_keeps_marker_for_review(self):
        self.native_wait = app.errors.FloodWait(60)
        task = await self.fail_forward(text(12))
        queue = self.bot.task_queue
        self.assertEqual(await queue.stop_tdl_tasks(), (False, 1))
        await queue.stop()
        queue._restore()
        self.assertFalse(queue._retry_timers)
        self.assertTrue(queue.queue.empty())
        self.assertTrue(queue.journal.review_held(task.job_id))
        self.assertIsNotNone(queue.journal.review(task.job_id))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'ready')
        self.assertEqual(self.sent, ['marker'])

    async def test_confirmed_missing_single_repairs_the_same_id_and_blocks_duplicate_markers(self):
        for target_mid, post in enumerate((text(12), photo(13)), 581):
            with self.subTest(source=post.id):
                self.sent.clear()
                task = await self.fail_forward(post)
                saved = self.service.get(task.job_id)
                self.assertEqual((saved['mid'], saved['phase']), (target_mid, 'ready'))
                self.assertEqual(self.targets[target_mid].raw_text, marker_text(task.job_id))
                self.assertIsNone(self.bot.monitor_message_map().get(SOURCE, post.id, TARGET))
                self.assertFalse(self.bot.task_queue.journal.resolve_reviews([task.job_id]))
                await self.enqueue(self.event(post.id))
                if not self.bot.task_queue.queue.empty():
                    await self.process()
                self.assertEqual(self.sent, ['marker'])
                result = await self.service.repair(self.bot.review_copy_task(task.job_id))
                self.assertEqual(result, f'https://t.me/c/{TARGET}/{target_mid}')
                self.assertEqual(self.targets[target_mid].raw_text, post.raw_text)
                self.assertEqual(self.targets[target_mid].media, post.media)
                self.assertEqual(self.bot.monitor_message_map().get(SOURCE, post.id, TARGET), target_mid)
                self.assertIsNone(self.bot.task_queue.journal.review(task.job_id))

    async def test_lost_edit_receipt_is_verified_without_sending_another_edit(self):
        task = await self.fail_forward(photo(12))

        async def lost(*args, **kwargs):
            await self.edit(*args, **kwargs)
            raise TimeoutError()

        self.client.edit_message.side_effect = lost
        with self.assertRaises(TimeoutError):
            await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'editing')
        self.assertIsNone(self.bot.monitor_message_map().get(SOURCE, 12, TARGET))
        await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.client.edit_message.assert_awaited_once()
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 12, TARGET), 581)

    async def test_uncertain_send_needs_manual_confirmation_and_recovers_lost_marker_receipt(self):
        self.lose_native = True
        task = await self.fail_forward(text(12))
        self.assertIsNone(self.service.get(task.job_id))
        self.assertEqual(self.sent, [])
        self.lose_marker = True
        with self.assertRaises(TimeoutError):
            await self.service.confirm_missing(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'creating')
        with self.assertRaisesRegex(ValueError, '已有占位'):
            await self.service.confirm_missing(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(await self.service.bind(self.bot.review_copy_task(task.job_id), 581), '已绑定已有占位帖。')
        self.assertEqual(self.service.get(task.job_id)['phase'], 'ready')

    async def test_album_is_sent_once_even_if_writing_back_the_link_fails(self):
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        self.assertEqual(self.sent, ['marker'])
        pending = await self.bot.list_monitor_mappings(1)
        self.assertEqual((pending['total'], pending['confirmed_total']), (2, 0))
        self.assertEqual([(row['source_message'], row['target_message'], row['placeholder_job'])
                          for row in pending['rows']], [(12, 581, task.job_id), (13, 581, task.job_id)])
        self.assertEqual({row['target_url'] for row in pending['rows']}, {f'https://t.me/c/{TARGET}/581'})
        self.reject_native = False
        self.fail_link = True
        with self.assertRaises(TimeoutError):
            await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'link_pending')
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 12, TARGET), (600, True))
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 13, TARGET), (601, True))
        confirmed = await self.bot.list_monitor_mappings(1)
        self.assertEqual((confirmed['total'], confirmed['confirmed_total']), (2, 2))
        self.assertEqual({(row['target_message'], row['placeholder_job']) for row in confirmed['rows']},
                         {(600, None), (601, None)})
        self.fail_link = False
        await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertIn(f'https://t.me/c/{TARGET}/600', self.targets[581].raw_text)
        self.assertIsNone(self.bot.task_queue.journal.review(task.job_id))

    async def test_dismissed_placeholder_stays_out_of_queue_after_restart_and_album_replay(self):
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        review = self.bot.review_copy_task(task.job_id)
        queue = self.bot.task_queue
        with patch.object(queue.journal, 'finish_held_review', side_effect=OSError), self.assertRaises(OSError):
            await self.service.dismiss_review(review)
        self.assertEqual(self.service.get(task.job_id)['phase'], 'dismissed')
        self.assertEqual((await self.bot.list_monitor_mappings(1))['rows'], [])
        with self.assertRaisesRegex(ValueError, '已移出'):
            await self.service.repair(review)

        await queue.stop()
        queue._restore()
        self.assertIsNone(queue.journal.review(task.job_id))
        self.assertFalse(queue.journal.review_held(task.job_id))
        self.assertIsNone(self.service.find(SOURCE, 12, TARGET))
        self.assertFalse(self.bot.monitor_message_map().can_await_mapping(SOURCE, 12, TARGET))
        await self.enqueue(self.event(12, 13, album=7))
        await self.enqueue(self.event(14, album=7))
        self.assertTrue(queue.queue.empty())
        self.assertEqual(self.sent, ['marker'])
        self.assertEqual(self.targets[581].raw_text, marker_text(task.job_id))

    async def test_web_dismissal_requires_confirmation_and_preserves_confirmed_album(self):
        from console_http import Console

        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        self.reject_native = False
        self.fail_link = True
        with self.assertRaises(TimeoutError):
            await self.service.repair(self.bot.review_copy_task(task.job_id))
        queue = self.bot.task_queue
        queue.running = True
        console = Console(self.bot, app, self.bot.console_data)
        command = 'dismiss-placeholder-review'
        self.assertTrue(forward_task(self.bot, task.job_id)['can_dismiss_placeholder'])
        with self.assertRaisesRegex(ValueError, '请确认'):
            await console.command(command, {'id': task.job_id})
        async with self.service.target_lock(task):
            with self.assertRaisesRegex(ValueError, '正在处理占位任务'):
                await console.command(command, {'id': task.job_id, 'confirmed': True})
        self.assertEqual(await console.command(command, {'id': task.job_id, 'confirmed': True}), {'ok': True})
        self.assertIsNone(forward_task(self.bot, task.job_id))
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 12, TARGET), 600)
        self.assertEqual(self.bot.monitor_message_map().get(SOURCE, 13, TARGET), 601)
        self.assertEqual(self.sent, ['marker', 'album'])

    async def test_unified_cleanup_preview_excludes_new_records_and_clears_selected_categories(self):
        from console_http import Console

        marker = await self.fail_forward(text(12))
        queue = self.bot.task_queue
        queue.running = True
        console = Console(self.bot, app, self.bot.console_data)
        command = 'queue-cleanup'

        def hold_edit(mid):
            task = app.ForwardTask(None, f'https://t.me/c/{SOURCE}/{mid}', None, 1, TARGET,
                                   mode='monitor_edit', source_chat_id=SOURCE, message_ids=[mid])
            queue.note_early_edit(task)
            return task.job_id

        first_edit = hold_edit(13)
        await queue.add_task(None, f'https://t.me/c/{SOURCE}/14', None, 1, target_chat_id=TARGET)
        ordinary = queue.queue.get_nowait()
        queue.queue.task_done()
        queue.journal.save(ordinary, 'review')
        categories = ['placeholder', 'held']
        preview = await console.command(command, {'categories': categories})
        self.assertEqual(preview['counts'], {'placeholder': 1, 'held': 1})
        second_edit = hold_edit(15)
        with self.assertRaisesRegex(ValueError, '重新预览'):
            await console.command(command, {'categories': categories, 'snapshot': preview['snapshot'], 'confirmed': True})
        self.assertEqual({edit.job_id for _, edit in queue.held_edits()}, {first_edit, second_edit})
        self.assertIsNotNone(queue.journal.review(marker.job_id))
        preview = await console.command(command, {'categories': categories})
        result = await console.command(command, {'categories': categories, 'snapshot': preview['snapshot'], 'confirmed': True})
        self.assertEqual(result, {'removed': {'placeholder': 1, 'held': 2}, 'total': 3})
        self.assertEqual(queue.snapshot()['counts']['early_edits'], 0)
        self.assertIsNone(queue.journal.review(marker.job_id))
        self.assertIsNotNone(queue.journal.review(ordinary.job_id))
        await self.enqueue(self.event(12))
        self.assertTrue(queue.queue.empty())
        self.assertEqual(self.sent, ['marker'])

    async def test_partial_delivery_can_bind_full_album_but_cannot_create_another(self):
        self.lose_native = True
        task = await self.fail_forward(photo(12, group=7), photo(13, group=7))
        first = photo(600, group=9, media_id=12)
        second = photo(601, group=9, media_id=13)
        first.out = second.out = True
        self.targets = {600: first, 601: second}
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {12: 600}, 'bot', album_member=True)
        with self.assertRaisesRegex(ValueError, '已有确认送达'):
            await self.service.confirm_missing(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.sent, [])
        await self.service.bind(self.bot.review_copy_task(task.job_id), 601)
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 12, TARGET), (600, True))
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 13, TARGET), (601, True))

    async def test_bind_rejects_different_media_without_a_matching_receipt(self):
        self.lose_native = True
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
        with self.assertRaisesRegex(ValueError, '已有确认送达'):
            await self.service.confirm_missing(review)
        detail = forward_task(self.bot, job)
        self.assertEqual((detail['confirmed'], detail['count']), (1, 2))
        self.assertEqual(detail['target_posts'], [f'https://t.me/c/{TARGET}/600?single'])
        self.assertEqual(self.client.forward.await_count, 1)

    async def test_restart_migrates_legacy_receipts_by_job_and_channel_scope(self):
        self.lose_native = True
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
