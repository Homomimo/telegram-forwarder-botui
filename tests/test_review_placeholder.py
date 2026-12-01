import sqlite3
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from queue_view import forward_task
from review_placeholder import marker_text
from test_monitor_tdl_fallback import photo, text


class ReviewPlaceholderTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.service = self.bot.review_placeholders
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
            self.sent.append('marker')
            mid = self.next_marker
            self.next_marker += 1
            self.targets[mid] = NS(id=mid, raw_text=request.message, media=None, entities=[], grouped_id=None, out=True)
            if self.lose_marker:
                raise TimeoutError()
            return NS(updates=[app.types.UpdateMessageID(id=mid, random_id=request.random_id)])
        if self.lose_native:
            raise TimeoutError()
        if self.reject_native:
            raise app.errors.ChatWriteForbidden(None)
        self.sent.append('album')
        return NS(updates=[app.types.UpdateMessageID(id=600 + i, random_id=nonce)
                           for i, nonce in enumerate(request.random_id)])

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
        self.reject_native = False
        self.fail_link = True
        with self.assertRaises(TimeoutError):
            await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.service.get(task.job_id)['phase'], 'link_pending')
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 12, TARGET), (600, True))
        self.assertEqual(self.bot.monitor_message_map().mapped_post(SOURCE, 13, TARGET), (601, True))
        self.fail_link = False
        await self.service.repair(self.bot.review_copy_task(task.job_id))
        self.assertEqual(self.sent, ['marker', 'album'])
        self.assertIn(f'https://t.me/c/{TARGET}/600', self.targets[581].raw_text)
        self.assertIsNone(self.bot.task_queue.journal.review(task.job_id))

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
