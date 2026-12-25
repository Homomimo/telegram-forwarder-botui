"""Regressions unique to the shared frontend and the receipted TDL clone route."""
import asyncio

import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from datetime import datetime, timezone
from email.message import Message
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from itertools import count

from pyrogram.raw import types

import bot_fixture as fixtures
from clone_receipts import Delivered, prepare_clone, sweep_receipts
from launch import prepare_data
from relay_delivery import album_batches
from telegram_client import RelayMessage
from test_monitor_tdl_fallback import photo

app, SOURCE, TARGET = fixtures.app, fixtures.SOURCE, fixtures.TARGET
ForwardLog = app.ForwardLog


class DataDirectoryTests(unittest.TestCase):
    def test_new_install_uses_configured_directory_directly(self):
        with tempfile.TemporaryDirectory() as temp:
            data = Path(temp).resolve() / "data"
            with patch.dict("os.environ", {"RELAY_DATA": str(data)}):
                self.assertEqual(prepare_data(), data)
            self.assertTrue(data.is_dir())
            self.assertFalse((data / "live").exists())

    def test_startup_refuses_to_initialize_over_legacy_data(self):
        with tempfile.TemporaryDirectory() as temp:
            data = Path(temp).resolve()
            legacy = data / "live"
            legacy.mkdir()
            config = legacy / "channels.json"
            config.write_text('{"target": 1234567890}', encoding="utf-8")
            with patch.dict("os.environ", {"RELAY_DATA": str(data)}):
                with self.assertRaisesRegex(SystemExit, "/data/live"):
                    prepare_data()
            self.assertEqual(list(data.iterdir()), [legacy])
            self.assertEqual(config.read_text(encoding="utf-8"), '{"target": 1234567890}')


class VpsIpTests(unittest.TestCase):
    def test_manual_address_is_used_without_network(self):
        import vps_https

        with patch.object(vps_https.request, 'build_opener') as build:
            self.assertEqual(vps_https.resolve_ip(' 192.168.1.10 '), ('192.168.1.10', '手动配置'))
            with self.assertRaisesRegex(ValueError, '请填写 VPS 的 IPv4 地址'):
                vps_https.resolve_ip('https://invalid.example')
            build.assert_not_called()

    def test_detection_requires_public_ipv4_and_has_actionable_failure(self):
        import vps_https

        with patch.object(vps_https.request, 'build_opener') as build:
            opener = build.return_value
            opener.open.return_value = BytesIO(b'1.1.1.1\n')
            self.assertEqual(vps_https.resolve_ip(''), ('1.1.1.1', '自动探测'))
            opener.open.assert_called_once_with(vps_https.PUBLIC_IPV4_URL, timeout=5)
            for response in (b'', b'10.0.0.1', b'100.64.0.1', b'224.0.0.1', b'::1', b'203.0.113.10', b'\xff'):
                with self.subTest(response=response):
                    opener.open.return_value = BytesIO(response)
                    with self.assertRaisesRegex(ValueError, 'RELAY_VPS_IP'):
                        vps_https.resolve_ip(None)
            opener.open.side_effect = TimeoutError()
            with self.assertRaisesRegex(ValueError, 'RELAY_VPS_IP'):
                vps_https.resolve_ip(None)

    def test_expired_web_certificate_is_replaced_atomically_using_the_existing_key(self):
        import vps_https

        data = Path(self.enterContext(tempfile.TemporaryDirectory()))
        ip = '192.0.2.12'
        dest = data / 'tls' / ip
        dest.mkdir(parents=True)
        key, cert = dest / 'key.pem', dest / 'cert.pem'
        key.write_bytes(b'existing key')
        cert.write_bytes(b'expired certificate')
        now = 1_800_000_000
        renewed = now + 365 * 86400

        def expiry(path):
            return renewed if path.read_bytes() == b'renewed certificate' else now - 1

        def issue(address, replacement, private_key):
            self.assertEqual(address, ip)
            self.assertEqual(private_key, key)
            replacement.write_bytes(b'renewed certificate')

        context = Mock()
        with patch.object(vps_https.time, 'time', return_value=now), patch.object(
                vps_https, 'certificate_expiry', side_effect=expiry), patch.object(
                vps_https, 'issue_certificate', side_effect=issue) as generate, patch.object(
                vps_https.ssl, 'SSLContext', return_value=context):
            context.load_cert_chain.side_effect = OSError('could not validate replacement')
            with self.assertRaises(OSError):
                vps_https.tls_context(data, ip)
            self.assertEqual(cert.read_bytes(), b'expired certificate')
            context.load_cert_chain.side_effect = None
            self.assertIs(vps_https.tls_context(data, ip), context)
            self.assertEqual(cert.read_bytes(), b'renewed certificate')
            self.assertEqual(key.read_bytes(), b'existing key')
            self.assertIs(vps_https.tls_context(data, ip), context)
            self.assertEqual(generate.call_count, 2)


class IntegratedTests(fixtures.MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.bot.console_data = Path(self.enterContext(tempfile.TemporaryDirectory()))

    async def test_channel_pair_change_cancels_only_unadmitted_tasks_for_that_source(self):
        bot = self.bot
        secondary = SOURCE + 1
        bot.update_channels(strict_pairs=True, pairs={SOURCE: (TARGET, True, 0),
                                                    secondary: (TARGET + 1, True, 0)})
        queue = bot.task_queue
        await self.enqueue(self.event(7))
        save = queue.journal.save
        attempted = asyncio.Event()

        def fail_first_write(task, *args, **kwargs):
            if not attempted.is_set():
                attempted.set()
                raise OSError('queue volume briefly unavailable')
            return save(task, *args, **kwargs)

        for source, mid, expected_target in ((SOURCE, 8, None), (secondary, 9, TARGET + 1)):
            with self.subTest(source=source):
                attempted.clear()
                event = self.event(mid, channel=source)
                with patch.object(app, 'MONITOR_ADMISSION_DELAYS', (0.01,)), patch.object(
                        queue.journal, 'save', side_effect=fail_first_write):
                    admission = asyncio.create_task(bot.enqueue_monitor_post(event, event.messages))
                    await asyncio.wait_for(attempted.wait(), 1)
                    target = TARGET + 2 if source == SOURCE else TARGET
                    bot.change_channel_pair('edit', SOURCE, target, expected=bot.pairing_revision)
                    self.assertTrue(await admission)
                if source == SOURCE:
                    accepted = await self.process()
                    self.assertEqual((accepted.message_ids, accepted.target_chat_id), ([7], TARGET))
                    self.assertTrue(queue.queue.empty())
                else:
                    accepted = await self.process()
                    self.assertEqual((accepted.message_ids, accepted.target_chat_id), ([mid], expected_target))
        sent = [call.args[0].id for call in bot.client.forward.await_args_list]
        self.assertEqual(sent, [[7], [9]])

    async def test_channel_pair_change_treats_boundary_second_as_history(self):
        bot = self.bot
        bot.update_channels(strict_pairs=True, pairs={SOURCE: (TARGET, True, 0)})
        with patch.object(app, 'time', SimpleNamespace(time=lambda: 1000.9)):
            bot.change_channel_pair('edit', SOURCE, TARGET + 1, expected=bot.pairing_revision)
        for mid, timestamp in ((8, 999), (9, 1000), (10, 1001)):
            event = self.event(mid)
            event.message.date = datetime.fromtimestamp(timestamp, timezone.utc)
            await self.enqueue(event)
        self.assertEqual(bot.task_queue.queue.qsize(), 1)
        await self.process()
        sent = bot.client.forward.await_args.args[0]
        self.assertEqual((sent.id, sent.to_peer.channel_id), ([10], TARGET + 1))

        bot.monitor_message_map().remember(SOURCE, TARGET + 1, {9: 702})
        edit = self.event(9)
        edit.message.date = datetime.fromtimestamp(1000, timezone.utc)
        await self.enqueue(edit, edited=True)
        task = bot.task_queue.queue.get_nowait()
        bot.task_queue.queue.task_done()
        self.assertEqual((task.mode, task.message_ids, task.target_chat_id), ('monitor_edit', [9], TARGET + 1))

    async def test_channel_pairs_stage_activate_and_keep_manual_default_and_queued_targets(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        secondary, first_target, second_target = SOURCE + 1, TARGET + 1, TARGET + 2
        default = bot.target_chat_id
        bot.update_channels(sources=[SOURCE, secondary])
        console = Console(bot, app, bot.console_data)

        async def change(action, **fields):
            return await console.command('channel-pair', dict(action=action, confirmed=True,
                                                               revision=bot.pairing_revision, **fields))

        config = bot.console_data / 'channels.json'
        legacy = json.loads(config.read_text('utf-8'))
        bot.load_channel_pairs(legacy)
        self.assertFalse(bot.strict_pairs)
        await change('add', source=SOURCE, target=first_target)
        self.assertEqual(bot.automatic_target(SOURCE), TARGET)
        before = config.read_bytes()
        self.assertEqual(bot.pairing_state()['missing'], [str(secondary)])
        for action, fields in [('activate', {}), ('add', {'source': secondary, 'target': first_target}),
                               ('add', {'source': first_target, 'target': second_target})]:
            with self.subTest(action=action, fields=fields), self.assertRaises(ValueError):
                await change(action, **fields)
        self.assertEqual(config.read_bytes(), before)
        await self.enqueue(self.event(10))
        await change('add', source=secondary, target=second_target)
        await change('activate')
        self.assertTrue(bot.strict_pairs)
        self.assertEqual(bot.target_chat_id, default)
        with self.assertRaisesRegex(ValueError, '已改变'):
            await console.command('channel-pair', dict(action='delete', source=SOURCE,
                                                       confirmed=True, revision=0))
        replay = self.event(10)
        replay.message.date = datetime.fromtimestamp(1, timezone.utc)
        await self.enqueue(replay)
        mixed_album = self.event(20, 21, album=42)
        mixed_album.messages[0].date = replay.message.date
        mixed_album.messages[1].date = datetime.fromtimestamp(bot.channel_pairs[SOURCE][2], timezone.utc)
        await self.enqueue(mixed_album)
        await self.enqueue(self.event(11))
        await self.enqueue(self.event(12, channel=secondary))
        await self.enqueue(self.event(13, channel=first_target))
        await change('toggle', source=secondary)
        await self.enqueue(self.event(14, channel=secondary))
        await change('toggle', source=secondary)
        await change('edit', source=SOURCE, target=first_target + 10)
        await self.enqueue(self.event(15))
        with patch.object(app, 'ADMIN_IDS', [61]):
            reply = AsyncMock()
            event = SimpleNamespace(sender_id=61, chat_id=61, respond=AsyncMock(return_value=None))
            await bot.run_admin_action(event, ['/export_range', str(SOURCE), '100', '110'], reply)
        tasks = []
        while not bot.task_queue.queue.empty():
            task = bot.task_queue.queue.get_nowait()
            bot.task_queue.queue.task_done()
            tasks.append((task.mode, task.message_ids[0] if task.message_ids else None, task.target_chat_id))
        self.assertEqual(tasks, [('monitor_copy', 10, TARGET), ('monitor_copy', 11, first_target),
                                 ('monitor_copy', 12, second_target), ('monitor_copy', 15, first_target + 10),
                                 ('export_range', 100, default)])
        fresh = self.make_bot()
        saved = json.loads(config.read_text('utf-8'))
        fresh.load_channel_pairs(saved)
        self.assertTrue(fresh.strict_pairs)
        self.assertEqual(fresh.channel_pairs, bot.channel_pairs)

    async def test_paired_resync_only_uses_matching_target(self):
        bot = self.bot
        target = TARGET + 1
        bot.change_channel_pair('add', SOURCE, target, expected=bot.pairing_revision)
        bot.change_channel_pair('activate', expected=bot.pairing_revision)
        mappings = bot.monitor_message_map()
        mappings.remember(SOURCE, TARGET, {7: 70})
        mappings.remember(SOURCE, target, {8: 80})
        event = SimpleNamespace(sender_id=61, chat_id=61)
        reply = AsyncMock()
        with patch.object(app, 'ADMIN_IDS', [61]):
            await bot.run_admin_action(event, ['/resync', str(SOURCE), '7'], reply)
            self.assertIn('没有转发映射', reply.await_args.args[0])
            self.assertTrue(bot.task_queue.queue.empty())
            await bot.run_admin_action(event, ['/resync', str(SOURCE), '8'], reply)
        task = bot.task_queue.queue.get_nowait()
        bot.task_queue.queue.task_done()
        self.assertEqual((task.mode, task.target_chat_id, task.message_ids), ('monitor_edit', target, [8]))

    async def test_disable_pairs_persists_legacy_route_and_retains_pairs_mappings_and_queued_targets(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        pair_target = TARGET + 1
        bot.change_channel_pair('add', SOURCE, pair_target, expected=bot.pairing_revision)
        bot.change_channel_pair('activate', expected=bot.pairing_revision)
        saved_pairs = bot.channel_pairs.copy()
        mappings = bot.monitor_message_map()
        mappings.remember(SOURCE, pair_target, {1: 101})
        mappings.remember(SOURCE, TARGET, {2: 102})
        await self.enqueue(self.event(3))
        console = Console(bot, app, bot.console_data)
        payload = {'action': 'deactivate', 'revision': bot.pairing_revision}
        with self.assertRaisesRegex(ValueError, '请确认'):
            await console.command('channel-pair', payload)
        self.assertTrue(bot.strict_pairs)
        await console.command('channel-pair', {**payload, 'confirmed': True})
        self.assertFalse(bot.strict_pairs)
        self.assertEqual(bot.channel_pairs, saved_pairs)
        self.assertEqual(mappings.get(SOURCE, 1, pair_target), 101)
        self.assertEqual(mappings.get(SOURCE, 2, TARGET), 102)
        replay = self.event(1)
        replay.message.date = datetime.fromtimestamp(bot.legacy_resumed_at - 1, timezone.utc)
        await self.enqueue(replay)
        await self.enqueue(self.event(4))
        expected = [(3, pair_target), (4, TARGET)]
        self.assertEqual(bot.task_queue.queue.qsize(), len(expected))
        for mid, target in expected:
            task = bot.task_queue.queue.get_nowait()
            bot.task_queue.queue.task_done()
            self.assertEqual((task.message_ids, task.target_chat_id), ([mid], target))
        fresh = self.make_bot()
        config = json.loads((bot.console_data / 'channels.json').read_text('utf-8'))
        fresh.load_channel_pairs(config)
        self.assertFalse(fresh.strict_pairs)
        self.assertEqual(fresh.channel_pairs, saved_pairs)
        self.assertEqual(fresh.legacy_resumed_at, bot.legacy_resumed_at)
        fresh.change_channel_pair('activate', expected=fresh.pairing_revision)
        self.assertEqual(fresh.automatic_target(SOURCE), pair_target)

    async def test_web_pair_persists_recognized_titles_and_preserves_custom_remark(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        console = Console(bot, app, bot.console_data)
        destination = TARGET + 1
        bot.update_channels(names={SOURCE: '已有备注'})
        with patch.object(bot, 'resolve_channel', AsyncMock(side_effect=[
            (SOURCE, '真实源频道'), (destination, '目标频道\n归档'),
        ])):
            source = await console.command('preview-channel', {'channel': '@source'})
            target = await console.command('preview-channel', {'channel': '@destination'})
        await console.command('channel-pair', dict(action='add', confirmed=True,
                                                   revision=bot.pairing_revision, source=source['channel'],
                                                   target=target['channel'], source_title=source['title'],
                                                   target_title=target['title']))
        saved = json.loads((bot.console_data / 'channels.json').read_text('utf-8'))
        self.assertEqual(saved['names'], {str(SOURCE): '已有备注', str(destination): '目标频道 归档'})
        self.assertEqual((await console.command('state', {}))['channel_names'][str(destination)], '目标频道 归档')
        await console.command('channel-pair', dict(action='edit', confirmed=True,
                                                   revision=bot.pairing_revision, source=str(SOURCE),
                                                   target=str(destination)))
        self.assertEqual(bot.channel_names[destination], '目标频道 归档')

    async def test_bot_link_http_redemption_and_qr_requests_require_valid_session(self):
        from console_http import Console, Handler
        from web_sessions import COOKIE, LINK_TTL, WebSessions

        clock = Mock(return_value=1)
        sessions = WebSessions(clock)
        handler = object.__new__(Handler)
        handler.allowed = Mock(return_value=True)
        handler.reply = Mock()
        handler.server = SimpleNamespace(console=Console(self.bot, app, self.bot.console_data))
        self.bot.tdl.tdl_path = '/test/tdl'

        def post(path, payload, *, token=None, csrf=None):
            handler.path = path
            body = json.dumps(payload).encode()
            handler.rfile = BytesIO(body)
            handler.headers = Message()
            handler.headers['Host'] = '203.0.113.10:8765'
            handler.headers['Content-Type'] = 'application/json'
            handler.headers['Content-Length'] = str(len(body))
            handler.headers['X-Relay-Request'] = '1'
            if token:
                handler.headers['Cookie'] = f'{COOKIE}={token}'
            if csrf:
                handler.headers['X-CSRF-Token'] = csrf
            handler.do_POST()
            return handler.reply.call_args

        with patch('console_http.SESSIONS', sessions), patch.object(app, 'ADMIN_IDS', [61]):
            self.assertEqual(post('/api/auth/login', {'username': 'admin', 'password': 'old'}).args[0], 401)
            old = sessions.issue_link(61)
            code = sessions.issue_link(61)
            self.assertEqual(post('/api/auth/bot-link', {'code': old}).args[0], 401)
            self.assertEqual(post('/api/auth/bot-link', {'code': sessions.issue_link(72)}).args[0], 401)
            redeemed = post('/api/auth/bot-link', {'code': code})
            self.assertEqual(redeemed.args[0], 200)
            cookie = redeemed.kwargs['cookie']
            self.assertIn('HttpOnly; SameSite=Strict; Secure', cookie)
            token = cookie.split('=', 1)[1].split(';')[0]
            csrf = redeemed.args[1]['csrf']
            self.assertEqual(post('/api/auth/bot-link', {'code': code}).args[0], 401)
            for account in ('tdl', 'kurigram'):
                with patch('console_http.accounts.manager.command', return_value={'ok': True}) as qr:
                    self.assertEqual(post('/api/login/start', {'provider': account}).args[0], 401)
                    self.assertEqual(post('/api/login/start', {'provider': account}, token=token).args[0], 403)
                    self.assertEqual(post('/api/login/start', {'provider': account}, token=token, csrf=csrf).args[0], 200)
                    qr.assert_called_once_with('start', {'provider': account}, self.bot.console_data, '/test/tdl')
            expiring = sessions.issue_link(61)
            clock.return_value += LINK_TTL
            self.assertEqual(post('/api/auth/bot-link', {'code': expiring}).args[0], 401)
            self.assertEqual(post('/api/auth/logout', {}, token=token, csrf=csrf).args[0], 200)
            self.assertEqual(post('/api/login/start', {'kind': 'tdl'}, token=token, csrf=csrf).args[0], 401)

    async def test_web_unified_queue_scopes_downloads_to_the_session_owner(self):
        from console_http import Console, Handler
        from file_staging import FileStaging
        from web_sessions import COOKIE, WebSessions

        bot = self.bot
        staging = bot.file_staging = FileStaging(bot, bot.console_data, bot.console_data)
        own = staging.enqueue_download(61, f'https://t.me/c/{SOURCE}/42')
        other = staging.enqueue_download(72, f'https://t.me/c/{SOURCE}/99')
        queue = bot.task_queue
        await queue.add_task(None, f'https://t.me/c/{SOURCE}/42', None, 61, target_chat_id=TARGET)
        task = queue.queue.get_nowait()
        queue.queue.task_done()
        queue.journal.save(task, 'review')
        self.assertEqual(own, task.job_id)
        bot.forward_log.get_recent.return_value = []
        sessions = WebSessions()
        handler = object.__new__(Handler)
        handler.allowed = Mock(return_value=True)
        handler.reply = Mock()
        handler.server = SimpleNamespace(console=Console(bot, app, bot.console_data))

        def request(path, payload=None, *, session=True, csrf_ok=True):
            handler.path = path
            handler.headers = Message()
            handler.headers['Host'] = '203.0.113.10'
            if session:
                handler.headers['Cookie'] = f'{COOKIE}={token}'
            if payload is None:
                handler.do_GET()
            else:
                body = json.dumps(payload).encode()
                handler.rfile = BytesIO(body)
                handler.headers['Content-Type'] = 'application/json'
                handler.headers['Content-Length'] = str(len(body))
                handler.headers['X-Relay-Request'] = '1'
                handler.headers['X-CSRF-Token'] = csrf if csrf_ok else 'invalid'
                handler.do_POST()
            return handler.reply.call_args.args

        with patch('console_http.SESSIONS', sessions), patch.object(app, 'ADMIN_IDS', [61, 72]):
            token, csrf = sessions.redeem(sessions.issue_link(61), bot.admin_panel.allowed)
            status, _ = await asyncio.to_thread(request, '/api/storage', session=False)
            self.assertEqual(status, 401)
            bot.monitor_message_map()
            db = queue.journal.open()
            status, healthy = await asyncio.to_thread(request, '/api/storage')
            self.assertEqual(status, 200)
            self.assertEqual(healthy['health']['queue'], '可读取')
            with patch.object(handler.server.console, 'dispatch', side_effect=TimeoutError):
                status, stale = await asyncio.to_thread(request, '/api/storage')
                self.assertEqual(status, 200)
                self.assertEqual(stale['health'], healthy['health'])
                self.assertIn('上次检测结果', stale['warning'])
            original_timeout = db.execute('PRAGMA busy_timeout').fetchone()[0]
            db.execute('PRAGMA busy_timeout=20')
            try:
                with closing(sqlite3.connect(queue.journal.path)) as lock:
                    lock.execute('BEGIN EXCLUSIVE')
                    status, _ = await asyncio.to_thread(request, '/api/state')
                    self.assertEqual(status, 503)
                    status, info = await asyncio.to_thread(request, '/api/storage')
                    self.assertEqual(status, 200)
                    self.assertIn('SQLITE_BUSY', info['health']['queue'])
                    self.assertEqual(info['health']['mapping'], '可读取')
                    self.assertEqual(info['last_ok'], healthy['health'])
            finally:
                db.execute(f'PRAGMA busy_timeout={original_timeout}')
            status, info = await asyncio.to_thread(request, '/api/storage')
            self.assertEqual(info['health']['queue'], '可读取')
            status, payload = await asyncio.to_thread(request, '/api/state')
            self.assertEqual(status, 200)
            rows = payload['tasks']['items']
            self.assertEqual({(row['type'], row['id']) for row in rows}, {('download', own), ('forward', own)})
            self.assertEqual(payload['tasks']['counts'], {'active': 0, 'waiting': 1, 'paused': 0, 'review': 1})
            status, payload = await asyncio.to_thread(request, f'/api/queue-task?type=forward&id={own}')
            self.assertEqual((status, payload['bucket']), (200, 'review'))
            status, payload = await asyncio.to_thread(request, f'/api/queue-task?type=download&id={own}')
            self.assertEqual((status, payload['links']), (200, [f'https://t.me/c/{SOURCE}/42']))
            status, _ = await asyncio.to_thread(request, f'/api/queue-task?type=download&id={other}&owner=72')
            self.assertEqual(status, 400)
            status, _ = await asyncio.to_thread(request, '/api/download-control', {'action': 'pause', 'id': other, 'owner': 72})
            self.assertEqual(status, 400)
            status, _ = await asyncio.to_thread(request, '/api/download-control', {'action': 'pause', 'id': own}, session=False)
            self.assertEqual(status, 401)
            status, payload = await asyncio.to_thread(request, '/api/download-control', {'action': 'pause', 'id': own})
            self.assertEqual((status, payload['state']), (200, 'paused'))
            status, _ = await asyncio.to_thread(request, '/api/download-control', {'action': 'restart', 'id': own})
            self.assertEqual(status, 400)
            self.assertEqual(staging.job(72, other).state, 'pending')
            self.assertEqual(queue.journal.reviews()[0], 1)
            with closing(staging.connect()) as db, db:
                staging.finish(db, own, 'done', '已完成')
            status, payload = await asyncio.to_thread(request, '/api/state')
            self.assertEqual(status, 200)
            self.assertEqual({(row['type'], row['id']) for row in payload['tasks']['items']}, {('forward', own)})
            status, payload = await asyncio.to_thread(request, '/api/state?queue_filter=review&queue_page=42')
            self.assertEqual((status, payload['tasks']['page'], payload['tasks']['total']), (200, 1, 1))
            self.assertEqual(payload['clone_media_mode'], 'auto')
            with patch.object(bot, 'listener_engine', 'kurigram'), patch.object(queue, 'running', True):
                change = dict(mode='upload', previous='auto', confirmed=True)
                for options, expected in [({'session': False}, 401), ({'csrf_ok': False}, 403), ({}, 200), ({}, 400)]:
                    status, _ = await asyncio.to_thread(request, '/api/clone-media', change, **options)
                    self.assertEqual(status, expected)
                self.assertEqual(bot.clone_media_mode, 'upload')
            status, _ = await asyncio.to_thread(request, '/api/state?queue_page=1&queue_page=2')
            self.assertEqual(status, 400)
            with patch.object(bot, 'resolve_copy', return_value='已处理') as resolve, patch.object(queue, 'running', True):
                for action in ('retry', 'skip'):
                    operation = {'action': action, 'id': '24', 'confirmed': True}
                    status, _ = await asyncio.to_thread(request, '/api/resolve-copy', operation, session=False)
                    self.assertEqual(status, 401)
                    status, _ = await asyncio.to_thread(request, '/api/resolve-copy', operation, csrf_ok=False)
                    self.assertEqual(status, 403)
                    status, _ = await asyncio.to_thread(request, '/api/resolve-copy', dict(operation, confirmed=False))
                    self.assertEqual(status, 400)
                    resolve.assert_not_called()
                    status, result = await asyncio.to_thread(request, '/api/resolve-copy', operation)
                    self.assertEqual((status, result), (200, {'notice': '已处理'}))
                    resolve.assert_called_once_with(24, action, 61)
                    resolve.reset_mock()
                with patch.object(bot, 'retry_edit', return_value='已安排') as retry:
                    status, _ = await asyncio.to_thread(request, '/api/retry-edit', {'id': '25'})
                    self.assertEqual(status, 400)
                    retry.assert_not_called()
                    status, result = await asyncio.to_thread(request, '/api/retry-edit', {'id': '25', 'confirmed': True})
                    self.assertEqual((status, result), (200, {'notice': '已安排'}))
                    retry.assert_called_once_with(25)
            status, _ = await asyncio.to_thread(request, '/api/download-history', session=False)
            self.assertEqual(status, 401)
            status, records = await asyncio.to_thread(request, '/api/download-history')
            self.assertEqual((status, [row['id'] for row in records['items']]), (200, [own]))
            status, _ = await asyncio.to_thread(request, '/api/clear-download-history',
                                                {'confirmed': True, 'id': own}, csrf_ok=False)
            self.assertEqual(status, 403)
            status, result = await asyncio.to_thread(request, '/api/clear-download-history',
                                                     {'confirmed': True, 'id': own})
            self.assertEqual((status, result), (200, {'removed': 1}))
            status, _ = await asyncio.to_thread(request, '/api/clear-forward-history', {'confirmed': True},
                                                csrf_ok=False)
            self.assertEqual(status, 403)
            bot.forward_log.clear.assert_not_called()

    async def test_download_history_paginates_and_checks_bulk_confirmation_scope(self):
        from console_http import Console
        from file_staging import FileStaging

        bot = self.bot
        root = bot.console_data
        staging = bot.file_staging = FileStaging(bot, root, root)
        ids = [staging.enqueue_download(61, f'https://t.me/c/{SOURCE}/{mid}') for mid in range(1, 22)]
        late = staging.enqueue_download(61, f'https://t.me/c/{SOURCE}/100')
        other = staging.enqueue_download(72, f'https://t.me/c/{SOURCE}/101')
        file_id = f'{ids[0]}-1'
        (root / f'relay-{file_id}').write_bytes(b'file')
        with closing(staging.connect()) as db, db:
            for job in [*ids, other]:
                staging.finish(db, job, 'done', '已完成')
            db.execute('INSERT INTO files VALUES(?,?,?)',
                       (file_id, ids[0], json.dumps({'name': 'photo.jpg', 'mime': 'image/jpeg', 'size': 4})))
        console = Console(bot, app, root)
        with patch.object(app, 'ADMIN_IDS', [61, 72]):
            last = await console.command('download-history', {'page': '2'}, owner=61)
            self.assertEqual((last['page'], last['pages'], last['total']), (2, 2, 21))
            self.assertEqual([row['id'] for row in last['items']], [ids[0]])
            self.assertIsNotNone(last['items'][0]['finished_at'])
            with self.assertRaisesRegex(ValueError, '请确认'):
                await console.command('clear-download-history', {'snapshot': last['snapshot']}, owner=61)
            for job in (other, late):
                self.assertEqual(await console.command('clear-download-history', {'id': job, 'confirmed': True},
                                                       owner=61), {'removed': 0})
            with closing(staging.connect()) as db, db:
                staging.finish(db, late, 'done', '刚完成')
            with self.assertRaisesRegex(ValueError, '下载记录已变化'):
                await console.command('clear-download-history', {'snapshot': last['snapshot'], 'confirmed': True},
                                      owner=61)
            current = await console.command('download-history', {}, owner=61)
            self.assertEqual(await console.command('clear-download-history',
                                                   {'snapshot': current['snapshot'], 'confirmed': True}, owner=61),
                             {'removed': 22})
            self.assertEqual((await console.command('download-history', {}, owner=61))['total'], 0)
            self.assertEqual(staging.completed_job_ids(72), (other,))
            with staging.open_media(staging.get(file_id)) as media:
                self.assertEqual(media.read(), b'file')

    async def test_clear_forward_history_requires_confirmation_and_preserves_other_data(self):
        from console_http import Console

        bot = self.bot
        path = bot.console_data / 'history.json'
        bot.forward_log = ForwardLog(str(path))
        link = f'https://t.me/c/{SOURCE}/42'
        bot.forward_log.add(link, TARGET, True, target_message_id=101)
        await bot.task_queue.add_task(None, link, None, 61, target_chat_id=TARGET)
        bot.monitor_message_map().remember(SOURCE, TARGET, {42: 101})
        console = Console(bot, app, bot.console_data)
        with patch.object(app, 'ADMIN_IDS', [61]):
            with self.assertRaisesRegex(ValueError, '请重新登录'):
                await console.command('clear-forward-history', {'confirmed': True})
            with self.assertRaisesRegex(ValueError, '请确认清空'):
                await console.command('clear-forward-history', {}, owner=61)
            self.assertEqual(len(bot.forward_log.get_recent()), 1)
            self.assertEqual(await console.command('clear-forward-history', {'confirmed': True}, owner=61),
                             {'ok': True})
        self.assertEqual(ForwardLog(str(path)).get_all(), [])
        self.assertEqual(bot.monitor_message_map().get(SOURCE, 42, TARGET), 101)
        self.assertEqual(bot.task_queue.queue.qsize(), 1)

    async def test_clear_forward_history_with_concurrent_receipt_update_keeps_only_new_records(self):
        path = self.bot.console_data / 'history.json'
        log = ForwardLog(str(path))
        link = f'https://t.me/c/{SOURCE}/22'
        pending = log.add(link, TARGET, False, app.UnconfirmedReceipt('unknown'),
                          delivery=app.Delivery('手动转发', 'TDL', {22: app.UNKNOWN}), operation_key='receipt')
        log.add(f'https://t.me/c/{SOURCE}/23', TARGET, True)
        self.assertTrue(await asyncio.to_thread(log.flush))
        loop = asyncio.get_running_loop()
        entered, release = asyncio.Event(), threading.Event()
        save = log._save

        def hold_clear(rows):
            if not rows:
                loop.call_soon_threadsafe(entered.set)
                if not release.wait(5):
                    raise RuntimeError('history clear was not released')
            return save(rows)

        with patch.object(log, '_save', side_effect=hold_clear):
            clearing = asyncio.create_task(asyncio.to_thread(log.clear))
            try:
                await asyncio.wait_for(entered.wait(), 5)
                recovered = log.add(link, TARGET, True, delivery=app.Delivery('手动转发', 'TDL', {22: 702}),
                                    operation_key='receipt', replay=True)
                self.assertEqual(recovered, pending)
                new = log.add(f'https://t.me/c/{SOURCE}/24', TARGET, True)
            finally:
                release.set()
                self.assertTrue(await clearing)
        self.assertEqual([row['id'] for row in log.get_all()], [new])
        self.assertTrue(await asyncio.to_thread(log.flush))
        self.assertEqual([row['id'] for row in ForwardLog(str(path)).get_all()], [new])

    async def test_web_review_actions_distinguish_blocking_copy_and_ordinary_review(self):
        from console_http import Console

        bot = self.bot
        queue = bot.task_queue
        queue.running = True
        await self.enqueue(self.event(24))
        held = queue.queue.get_nowait()
        queue.queue.task_done()
        queue.journal.ordered = True
        queue.journal.save(held, 'review')
        await queue.add_task(None, f'https://t.me/c/{SOURCE}/25', None, 61, target_chat_id=TARGET)
        ordinary = queue.queue.get_nowait()
        queue.queue.task_done()
        queue.journal.save(ordinary, 'review')
        console = Console(bot, app, bot.console_data)
        view = await console.command('state', {'queue_filter': 'review'})
        items = {item['id']: item for item in view['tasks']['items']}
        self.assertTrue(items[ordinary.job_id]['can_resolve'])
        self.assertFalse(items[held.job_id]['can_resolve'])
        detail = await console.command('queue-task', {'type': 'forward', 'id': str(held.job_id)})
        self.assertFalse(detail['can_resolve'])
        self.assertTrue(detail['can_skip'])
        with self.assertRaises(ValueError):
            await console.command('resolve', {'id': str(held.job_id)})
        await console.command('resolve', {'id': str(ordinary.job_id)})
        self.assertIsNone(queue.journal.review(ordinary.job_id))
        self.assertIsNotNone(queue.journal.review(held.job_id))

    async def test_web_mappings_list_only_confirmed_pairs_and_requires_session(self):
        from console_http import Console, Handler

        bot = self.bot
        console = Console(bot, app, bot.console_data)
        mappings = bot.monitor_message_map()
        mappings.remember(SOURCE, TARGET, {mid: 100 + mid for mid in range(1, 12)})
        mappings.reserve(SOURCE, TARGET, [12])
        page = await console.command('mappings', {'page': '1'})
        self.assertEqual((page['total'], page['pages'], page['page']), (11, 2, 1))
        self.assertEqual([row['source_message'] for row in page['rows']], list(range(11, 1, -1)))
        self.assertEqual(page['rows'][0]['target_url'], f'https://t.me/c/{TARGET}/111')
        last = await console.command('mappings', {'page': '99'})
        self.assertEqual(last['page'], 2)
        self.assertEqual([row['source_message'] for row in last['rows']], [1])
        with self.assertRaisesRegex(ValueError, '页码必须是正整数'):
            await console.command('mappings', {'page': '0'})

        handler = object.__new__(Handler)
        handler.path = '/api/mappings?page=2'
        handler.allowed = Mock(return_value=True)
        handler.session = Mock(return_value=None)
        handler.reply = Mock()
        handler.server = SimpleNamespace(console=SimpleNamespace(dispatch=Mock(return_value=last)))
        handler.do_GET()
        self.assertEqual(handler.reply.call_args.args[0], 401)
        handler.server.console.dispatch.assert_not_called()
        handler.session.return_value = 'authenticated'
        handler.do_GET()
        handler.server.console.dispatch.assert_called_once_with('mappings', {'page': '2'})
        handler.reply.assert_called_with(200, last)

    async def test_web_clear_mappings_requires_confirmation_and_preserves_copy_state(self):
        from console_http import Console, Handler

        bot = self.bot
        bot.task_queue.running = True
        console = Console(bot, app, bot.console_data)
        mappings = bot.monitor_message_map()
        mappings.remember(SOURCE, TARGET, {1: 101})
        mappings.reserve(SOURCE, TARGET, [2])
        with self.assertRaisesRegex(ValueError, '请确认'):
            await console.command('clear-mappings', {})
        with patch.object(bot.task_queue, 'current_task', SimpleNamespace(mode='monitor_edit')):
            with self.assertRaisesRegex(ValueError, '正在同步'):
                await console.command('clear-mappings', {'confirmed': True})
        self.assertEqual(mappings.get(SOURCE, 1, TARGET), 101)
        result = await console.command('clear-mappings', {'confirmed': True})
        self.assertEqual(result, {'removed': 1})
        self.assertEqual(mappings.list_mappings(1, 10)['rows'], [])
        self.assertEqual(mappings.copy_state(SOURCE, 1, TARGET), app.TaskStatus.COMPLETED)
        self.assertFalse(mappings.can_await_mapping(SOURCE, 1, TARGET))
        self.assertEqual(mappings.copy_state(SOURCE, 2, TARGET), app.TaskStatus.UNCONFIRMED)
        self.assertEqual(await console.command('clear-mappings', {'confirmed': True}), {'removed': 0})

        handler = object.__new__(Handler)
        handler.path = '/api/clear-mappings'
        handler.allowed = Mock(return_value=True)
        handler.session = Mock(return_value='valid')
        handler.reply = Mock()
        handler.server = SimpleNamespace(console=SimpleNamespace(dispatch=Mock(return_value=result)))
        body = b'{"confirmed":true}'
        handler.headers = Message()
        for key, value in {'Content-Type': 'application/json', 'Content-Length': str(len(body)),
                           'X-Relay-Request': '1', 'X-CSRF-Token': 'wrong'}.items():
            handler.headers[key] = value
        handler.rfile = BytesIO(body)
        handler.do_POST()
        self.assertEqual(handler.reply.call_args.args[0], 403)
        handler.server.console.dispatch.assert_not_called()
        handler.headers.replace_header('X-CSRF-Token', 'valid')
        handler.rfile.seek(0)
        handler.do_POST()
        handler.server.console.dispatch.assert_called_once_with('clear-mappings', {'confirmed': True})
        handler.reply.assert_called_with(200, result)

    async def test_timed_out_web_mapping_clear_cannot_run_after_database_unlocks(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        console = Console(bot, app, bot.console_data)
        mappings = bot.monitor_message_map()
        mappings.remember(SOURCE, TARGET, {1: 101})
        entered, finished = asyncio.Event(), asyncio.Event()
        clear = bot.clear_monitor_mappings

        async def observe(**options):
            entered.set()
            try:
                return await clear(**options)
            finally:
                finished.set()

        with (patch('console_http.DISPATCH_TIMEOUT', 0.75),
              patch.object(bot, 'clear_monitor_mappings', side_effect=observe)):
            async with bot._monitor_db_lock:
                request = asyncio.create_task(asyncio.to_thread(console.dispatch, 'clear-mappings', {'confirmed': True}))
                await asyncio.wait_for(entered.wait(), 2)
                with self.assertRaises(TimeoutError):
                    await request
                mappings.remember(SOURCE, TARGET, {2: 102})
            await asyncio.wait_for(finished.wait(), 2)
        self.assertEqual((mappings.get(SOURCE, 1, TARGET), mappings.get(SOURCE, 2, TARGET)), (101, 102))

    async def test_mapping_clear_times_out_without_changes_while_sqlite_is_locked(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        console = Console(bot, app, bot.console_data)
        mappings = bot.monitor_message_map()
        mappings.remember(SOURCE, TARGET, {1: 101})
        original_timeout, = mappings.db.execute('PRAGMA busy_timeout').fetchone()
        def hold_lock(begin, locked, release):
            with closing(sqlite3.connect(app.MONITOR_MAP_FILE)) as db:
                db.execute(begin)
                db.execute('SELECT count(*) FROM monitor_messages').fetchone()
                locked.set()
                if not release.wait(5):
                    raise RuntimeError('HTTP waiter did not release the SQLite lock')

        def dispatch(locked, release):
            if not locked.wait(3):
                raise RuntimeError('SQLite lock not acquired')
            try:
                console.dispatch('clear-mappings', {'confirmed': True})
            finally:
                release.set()

        for begin in ('BEGIN IMMEDIATE', 'BEGIN'):
            with self.subTest(begin=begin), patch('console_http.DISPATCH_TIMEOUT', 0.75):
                locked, release = threading.Event(), threading.Event()
                holder = asyncio.create_task(asyncio.to_thread(hold_lock, begin, locked, release))
                with self.assertRaises(TimeoutError):
                    await asyncio.to_thread(dispatch, locked, release)
                await asyncio.wait_for(holder, 3)
                self.assertEqual(mappings.get(SOURCE, 1, TARGET), 101)
                self.assertEqual(mappings.db.execute('PRAGMA busy_timeout').fetchone(), (original_timeout,))
        self.assertEqual(await asyncio.to_thread(console.dispatch, 'clear-mappings', {'confirmed': True}), {'removed': 1})

    async def test_web_held_edit_clear_rejects_stale_id_and_preserves_mapping(self):
        from console_http import Console

        bot, queue = self.bot, self.bot.task_queue
        queue.running = True
        console = Console(bot, app, bot.console_data)
        def hold():
            task = app.ForwardTask(None, f'https://t.me/c/{SOURCE}/42', None, 1, TARGET,
                                   mode='monitor_edit', source_chat_id=SOURCE, message_ids=[42])
            queue.note_early_edit(task)
            return task.job_id

        old = hold()
        with self.assertRaisesRegex(ValueError, '请确认'):
            await console.command('clear-held-edit', {'id': old})
        current = hold()
        with self.assertRaisesRegex(ValueError, '已更新或离开队列'):
            await console.command('clear-held-edit', {'id': old, 'confirmed': True})
        self.assertEqual(next(iter(queue.held_edits()))[1].job_id, current)
        bot.monitor_message_map().remember(SOURCE, TARGET, {42: 542})
        self.assertEqual(await console.command('clear-held-edit', {'id': current, 'confirmed': True}), {'ok': True})
        self.assertEqual(list(queue.held_edits()), [])
        self.assertEqual(queue.journal.restore(), [])
        self.assertEqual(bot.monitor_message_map().get(SOURCE, 42, TARGET), 542)

    async def test_web_mapping_retention_wakes_cleanup_and_persists(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        console = Console(bot, app, bot.console_data)
        mappings = bot.monitor_message_map()
        mappings.remember(SOURCE, TARGET, {1: 101, 2: 102})
        with mappings.db:
            mappings.db.execute('UPDATE monitor_messages SET confirmed_at=confirmed_at-3*86400 WHERE source_message_id=1')
        previous = bot.monitor_mapping_retention()
        with self.assertRaisesRegex(ValueError, '请确认'):
            await console.command('mapping-retention', {'days': 0, 'previous': previous})
        await console.command('mapping-retention', {'days': 0, 'previous': previous, 'confirmed': True})
        bot._monitor_cleanup_task = asyncio.create_task(bot.monitor_cleanup_loop())
        await asyncio.sleep(0)
        self.assertEqual(mappings.get(SOURCE, 1, TARGET), 101)
        with self.assertRaisesRegex(ValueError, '保留天数已被修改'):
            await console.command('mapping-retention', {'days': 1, 'previous': 30, 'confirmed': True})
        with self.assertRaisesRegex(ValueError, '整数'):
            await console.command('mapping-retention', {'days': True, 'previous': 0, 'confirmed': True})
        await console.command('mapping-retention', {'days': 1, 'previous': 0, 'confirmed': True})
        async def wait_for_prune():
            while mappings.get(SOURCE, 1, TARGET) is not None:
                await asyncio.sleep(0.01)
        await asyncio.wait_for(wait_for_prune(), 3)
        self.assertEqual(mappings.get(SOURCE, 2, TARGET), 102)
        self.assertEqual(mappings.copy_state(SOURCE, 1, TARGET), app.TaskStatus.COMPLETED)
        with closing(app.MonitorMessageMap(app.MONITOR_MAP_FILE)) as reopened:
            self.assertEqual(reopened.retention_days(7), 1)
        self.assertEqual((await console.command('mappings', {'page': '1'}))['retention_days'], 1)

    async def test_name_shared_between_bot_and_web_without_changing_routing(self):
        from console_http import Console

        bot = self.bot
        console = Console(bot, app, bot.console_data)
        bot.task_queue.running = True
        target = bot.target_chat_id  # Marked ID; the same source uses its bare ID.
        await console.command("add-source", {"source": str(TARGET), "name": "同名频道"})
        await console.command(
            "channel-name", {"channel": str(SOURCE), "name": "同名频道"}
        )
        self.assertEqual(bot.channel_label(target), f"同名频道（{TARGET}）")
        self.assertIn(f"同名频道（{SOURCE}）", bot.format_monitor_chat_ids())
        reply = AsyncMock()
        with patch.object(app, "ADMIN_IDS", [61]):
            await bot.run_admin_action(
                SimpleNamespace(sender_id=61),
                ["/channelname", str(target), "主", "归档"],
                reply,
            )
        state = await console.command("state", {})
        self.assertEqual(state["channel_names"][str(TARGET)], "主 归档")
        self.assertEqual(state["channel_names"][str(target)], "主 归档")
        self.assertEqual(state["config"]["target"], str(target))
        await console.command("remove-source", {"source": str(TARGET)})
        self.assertEqual(bot.channel_label(target), f"主 归档（{TARGET}）")
        await console.command("target", {"target": str(SOURCE)})
        self.assertNotIn(TARGET, bot.channel_names)
        cfg = json.loads((bot.console_data / "channels.json").read_text("utf-8"))
        self.assertEqual(
            {key: cfg[key] for key in ('target', 'sources', 'names')},
            {"target": SOURCE, "sources": [SOURCE], "names": {str(SOURCE): "同名频道"}},
        )

    async def test_invalid_or_stale_channel_name_cannot_modify_configuration(self):
        from console_http import Console

        bot = self.bot
        console = Console(bot, app, bot.console_data)
        bot.task_queue.running = True
        payload = {"channel": str(SOURCE), "name": "新的备注"}
        await console.command("channel-name", payload)
        cfg = bot.console_data / "channels.json"
        before = cfg.read_bytes()
        for op, bad in [
            ("channel-name", {**payload, "previous": "旧名"}),
            ("channel-name", {**payload, "channel": "9999"}),
            ("target", {"target": "9999", "name": "过" * 49}),
            ("add-source", {"source": "9999", "name": "两\n行"}),
        ]:
            with self.subTest(op=op, data=bad), self.assertRaises(ValueError):
                await console.command(op, bad)
        self.assertEqual(cfg.read_bytes(), before)
        self.assertEqual(bot.monitor_chat_ids, [SOURCE])
        self.assertNotEqual(bot.target_chat_id, 9999)
        await console.command("channel-name", {**payload, "name": ""})
        self.assertEqual(bot.channel_label(SOURCE), str(SOURCE))

    async def test_web_queue_reviews_and_history_share_channel_labels(self):
        from console_http import Console

        bot = self.bot
        bot.update_channels(names={SOURCE: '来源', TARGET: '归档'})
        target = bot.target_chat_id
        private = f'https://t.me/c/{SOURCE}/42'
        public = 'https://t.me/example_source/43'
        queue = bot.task_queue
        await queue.add_task(None, private, None, 61, target_chat_id=target)
        await queue.add_task(None, public, None, 61, target_chat_id=target)
        review = app.ForwardTask(None, public, None, 61, target, source_chat_id=SOURCE)
        queue.journal.save(review, 'review')
        bot.forward_log.get_recent.return_value = [
            dict(id='1', to=target, **{'from': private}),
            dict(id='2', to=TARGET + 1, **{'from': public}),
            dict(id='3', to=target, source_channel=SOURCE, **{'from': public}),
        ]
        state = await Console(bot, app, bot.console_data).command('state', {})
        labels = (f'来源（{SOURCE}）', f'归档（{TARGET}）')
        for item in (state['queue']['queued'][0], state['reviews'][0], state['history'][0], state['history'][2]):
            self.assertEqual((item['source_label'], item['target_label']), labels)
        self.assertEqual(state['queue']['queued'][1]['source_label'], '@example_source')
        self.assertEqual(state['history'][1]['target_label'], str(TARGET + 1))

    async def test_web_history_exposes_validated_target_post_urls(self):
        from console_http import Console

        bot = self.bot
        base = f'https://t.me/c/{TARGET}'
        common = {'to': bot.target_chat_id, 'from': f'https://t.me/c/{SOURCE}/1'}
        bot.forward_log.get_recent.return_value = [
            dict(common, id='album', members=[[1, 101], [2, 0], [3, -1]], album=True, success=False),
            dict(common, id='legacy', target_message_id=102, success=True, route='原生转发 / TDL clone（禁转回退）'),
            dict(common, id='uncertain', target_message_id=103, success=False),
            dict(common, id='invalid', to=-123, target_message_id=104, success=True),
        ]
        state = await Console(bot, app, bot.console_data).command('state', {})
        history = {row['id']: row for row in state['history']}
        self.assertEqual(history['album']['target_post_base'], base)
        self.assertTrue(history['album']['album'])
        self.assertEqual(history['album']['members'], [[1, 101], [2, 0], [3, -1]])
        self.assertEqual(history['legacy']['legacy_target_url'], f'{base}/102')
        self.assertEqual(history['legacy']['route'], 'TDL Clone转发')
        self.assertIsNone(history['uncertain']['legacy_target_url'])
        self.assertIsNone(history['invalid']['target_post_base'])
        self.assertIsNone(history['invalid']['legacy_target_url'])

    async def test_channel_inputs_converge_without_network_or_duplicate_monitor(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        bot.client.get_entity.return_value = types.Channel(
            id=2345678901, title="测试频道", photo=types.ChatPhotoEmpty(), date=None, broadcast=True
        )
        console = Console(bot, app, bot.console_data)
        forms = [
            "2345678901",
            "-1002345678901",
            "https://t.me/c/2345678901/",
            "https://t.me/c/2345678901/42",
            "@test_news",
            "https://t.me/TEST_NEWS/",
            "https://t.me/test_news/42",
        ]
        for ref in forms:
            info = await console.command("preview-channel", {"channel": ref})
            self.assertEqual(info["channel"], "2345678901")
        self.assertEqual(info["title"], "测试频道")
        self.assertEqual(bot.monitor_chat_ids, [SOURCE])
        await console.command(
            "add-source", {"source": "https://t.me/c/2345678901/42", "name": "快讯"}
        )
        with self.assertRaisesRegex(ValueError, "已在监听列表"):
            await console.command("add-source", {"source": "-1002345678901"})
        self.assertEqual(bot.channel_names[2345678901], "快讯")
        await console.command("remove-source", {"source": "-1002345678901"})
        bot.client.get_entity.reset_mock()
        bot.client.get_entity.side_effect = ValueError("unknown channel")
        for bad in (
            "-1234567890",
            "https://t.me/+abc123",
            "https://t.me/joinchat/example",
            "https://t.me/c/123/4?comment=8",
            "https://t.me/c/1/2147483648",
            "https://t.me.example.org/c/123/4",
            "@unknown_channel",
        ):
            with self.subTest(ref=bad), self.assertRaises(ValueError):
                await console.command("preview-channel", {"channel": bad})
        self.assertEqual(bot.monitor_chat_ids, [SOURCE])
        bot.client.get_entity.assert_awaited_once_with("@unknown_channel")

    async def test_public_bot_confirmation_uses_pinned_id_not_a_second_lookup(self):
        bot = self.bot
        bot.client.get_entity.return_value = types.Channel(
            id=2345678901, title="测试频道", photo=types.ChatPhotoEmpty(), date=None, broadcast=True
        )
        reply = AsyncMock()
        event = SimpleNamespace(sender_id=61)
        with patch.object(app, "ADMIN_IDS", [61]):
            await bot.run_admin_action(
                event, ["/monitor", "add", "https://t.me/test_news/42"], reply
            )
            self.assertEqual(bot.monitor_chat_ids, [SOURCE])
            self.assertIn("测试频道", reply.await_args.args[0])
            cmd = reply.await_args.args[0].splitlines()[-1].split()
            self.assertEqual(cmd, ["/monitor", "add", "2345678901"])
            await bot.run_admin_action(event, cmd, reply)
            for removed in (["/monitor", "set", "@test_news,2345678901"], ["/monitor", "clear"]):
                await bot.run_admin_action(event, removed, reply)
                self.assertIn("未知 /monitor 子命令", reply.await_args.args[0])
                self.assertEqual(bot.monitor_chat_ids, [SOURCE, 2345678901])
        bot.client.get_entity.assert_awaited_once_with("@test_news")

    async def test_public_lookup_rejects_nonchannel_and_invite_never_reaches_client(
        self,
    ):
        self.bot.client.get_entity.return_value = types.User(id=7)
        with self.assertRaisesRegex(ValueError, "不是广播频道"):
            await self.bot.resolve_channel("https://t.me/some_user/42")
        self.bot.client.get_entity.assert_awaited_once_with("@some_user")
        with self.assertRaisesRegex(ValueError, "不会自动加入"):
            await self.bot.resolve_channel("https://t.me/+example")
        self.assertEqual(self.bot.client.get_entity.await_count, 1)

    def test_range_requires_the_whole_album_and_keeps_distinct_groups(self):
        rows = {15: 2, 14: 2, 13: 1, 11: 1, 10: None}

        def plan(lo, hi, is_range=True, single=False):
            return album_batches(
                rows, lo, hi, is_range=is_range, single=single, low=1, high=100
            )

        self.assertEqual(plan(10, 15), [[10], [11, 13], [14, 15]])
        with self.assertRaisesRegex(ValueError, "截断相册"):
            plan(10, 14)
        self.assertEqual(plan(13, 13, False), [[11, 13]])
        self.assertEqual(plan(13, 13, False, True), [[13]])

    async def test_web_retry_returns_original_journal_id_after_restart(self):
        q = self.bot.task_queue

        async def submit(queue, mid=1):
            return await queue.add_task(
                None,
                f"https://t.me/c/{SOURCE}/{mid}",
                None,
                0,
                target_chat_id=TARGET,
                web_key="same-request",
            )

        jid = await submit(q)
        self.assertEqual(await submit(q), jid)
        self.assertEqual(q.queue.qsize(), 1)
        await q.stop()
        restored = self.bot.task_queue = app.TaskQueue(self.bot)
        self.assertEqual(await submit(restored), jid)
        self.assertEqual(restored.queue.qsize(), 1)
        with self.assertRaises(ValueError):
            await submit(restored, 2)

    async def test_web_range_resolution_cannot_enqueue_across_stop(self):
        from console_http import Console

        bot = self.bot
        queue = bot.task_queue
        queue.running = True
        console = Console(bot, app, bot.console_data)
        resolving, release = asyncio.Event(), asyncio.Event()

        async def resolve(link):
            resolving.set()
            await release.wait()
            return SOURCE, '测试频道'

        payload = dict(key='1' * 32, src='https://t.me/examplefeed/7',
                       kind='range', end='9', target=str(TARGET))
        with patch.object(bot, 'resolve_channel', resolve):
            submit = asyncio.create_task(console.command('submit', payload))
            try:
                await asyncio.wait_for(resolving.wait(), 2)
                await queue.stop_tdl_tasks()
                release.set()
                with self.assertRaisesRegex(ValueError, '管理员已清空队列'):
                    await submit
                self.assertTrue(queue.queue.empty())
                job = await console.command('submit', payload)
                self.assertEqual(queue.queue.qsize(), 1)
                self.assertIsInstance(job, int)
            finally:
                submit.cancel()
                await asyncio.gather(submit, return_exceptions=True)

    async def test_manual_tdl_clone_reports_transferred_bytes_and_confirmed_messages(self):
        bot = self.bot
        queue = bot.task_queue
        (bot.console_data / "accounts" / "tdl-home" / ".tdl").mkdir(parents=True)
        status = SimpleNamespace(edit=AsyncMock())
        fake_clock = Mock(wraps=app.time)
        ticks = count()
        fake_clock.monotonic.side_effect = lambda: next(ticks) * 3

        async def run(args, progress):
            self.assertIn("--disable-progress-ps", args)
            await progress("CPU: 3.00% Memory: 22.00 MB Goroutines: 4")
            await progress("素材频道 [clone] … [12.00 MB in 2s; 6.00 MB/s]")
            mid = int(args[args.index("--relay-members") + 1])
            token = args[args.index("--relay-token") + 1]
            receipt = Path(args[args.index("--relay-receipt") + 1])
            record = {"version": 1, "token": token, "from": SOURCE, "to": TARGET,
                      "source": mid, "target": mid + 100, "actor": 777, "operation": "send"}
            receipt.write_text(json.dumps(record) + "\n", encoding="utf-8")
            return 0, "", ""

        with (
            patch.object(app, "time", fake_clock),
            patch.object(queue, "_get_status", AsyncMock(return_value=status)),
            patch.object(bot.tdl, "_run_command", side_effect=run),
        ):
            self.prepare_manual_posts({7: None, 9: None})
            bot.client.forward.side_effect = app.errors.ChatForwardsRestricted(None)
            await queue.add_task(None, f"https://t.me/c/{SOURCE}/7", None, 61, mode="export_range",
                                 source_chat_id=SOURCE, target_chat_id=TARGET, message_ids=[7, 9])
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        messages = "\n".join(edit.args[0] for edit in status.edit.await_args_list)
        self.assertIn("第 1/2 批\n已确认 0/2 条", messages)
        self.assertIn("第 2/2 批\n已确认 1/2 条", messages)
        self.assertIn("当前传输：12.0 MB", messages)
        self.assertNotIn("CPU:", messages)
        self.assertNotIn("Memory:", messages)

    async def test_receipt_cleanup_protects_live_jobs_recent_files_and_unknown_data(self):
        data = self.bot.console_data
        journal = self.bot.task_queue.journal
        root = data / 'receipts'
        root.mkdir()
        old = time.time() - 90000
        attempts = []
        with journal.open() as db:
            for state in ('completed', 'completed', 'sending', 'review', 'pending', 'completed', 'completed'):
                job = db.execute("INSERT INTO jobs(state,payload) VALUES(?, '{}')", (state,)).lastrowid
                attempt = Path(tempfile.mkdtemp(prefix=f'{job}-', dir=root))
                attempts.append(attempt)
                for name in ('intent', 'result.jsonl'):
                    (attempt / name).touch()
                    os.utime(attempt / name, (old, old))
                os.utime(attempt, (old, old))
            db.execute("DELETE FROM jobs WHERE state='completed'")
        (attempts[5] / 'result.jsonl').touch()
        (attempts[6] / 'keep.txt').touch()
        os.utime(attempts[6], (old, old))
        with self.assertRaises(sqlite3.OperationalError):
            sweep_receipts(data, data / 'missing.db', limit=2)
        self.assertEqual(sweep_receipts(data, journal.path), (2, 0))
        self.assertEqual(sweep_receipts(data, journal.path, limit=1), (1, 1))
        self.assertEqual(sweep_receipts(data, journal.path, limit=200), (1, 1))
        self.assertEqual(set(root.iterdir()), set(attempts[2:]))

    async def test_manual_tdl_nonzero_exit_uses_only_the_complete_matching_receipt(self):
        bot = self.bot
        queue = bot.task_queue
        (bot.console_data / 'accounts' / 'tdl-home' / '.tdl').mkdir(parents=True)
        self.prepare_manual_posts({7: None})
        bot.client.forward.side_effect = app.errors.ChatForwardsRestricted(None)

        for matching in (True, False):
            with self.subTest(matching=matching):
                async def run(args, progress):
                    token = args[args.index('--relay-token') + 1]
                    receipt = Path(args[args.index('--relay-receipt') + 1])
                    row = dict(version=1, token=token if matching else 'wrong-attempt',
                               source=7, target=701, actor=77, operation='send',
                               **{'from': SOURCE, 'to': TARGET})
                    receipt.write_text(json.dumps(row) + '\n', encoding='utf-8')
                    return 1, '', ''

                with patch.object(bot.tdl, '_run_command', side_effect=run) as command:
                    await queue.add_task(None, f'https://t.me/c/{SOURCE}/7', None, 61, target_chat_id=TARGET)
                    task = await self.process()
                command.assert_awaited_once()
                expected = app.TaskStatus.COMPLETED if matching else app.TaskStatus.UNCONFIRMED
                self.assertEqual(task.status, expected)
                delivery = bot.forward_log.add.call_args.kwargs['delivery']
                self.assertEqual(delivery.members, {7: 701 if matching else app.UNKNOWN})

    async def test_manual_restart_recovers_a_durable_tdl_receipt_without_resending(self):
        class Interrupted(BaseException):
            pass

        bot = self.bot
        (bot.console_data / 'accounts' / 'tdl-home' / '.tdl').mkdir(parents=True)
        self.prepare_manual_posts({7: None})
        bot.client.forward.side_effect = app.errors.ChatForwardsRestricted(None)

        for matching in (True, False):
            with self.subTest(matching=matching):
                queue = bot.task_queue

                async def run(args, progress):
                    token = args[args.index('--relay-token') + 1]
                    receipt = Path(args[args.index('--relay-receipt') + 1])
                    row = {'version': 1, 'token': token if matching else 'wrong-attempt',
                           'source': 7, 'target': 701, 'actor': 77, 'operation': 'send',
                           'from': SOURCE, 'to': TARGET}
                    receipt.write_text(json.dumps(row) + '\n', encoding='utf-8')
                    raise Interrupted()

                with patch.object(bot.tdl, '_run_command', side_effect=run) as command:
                    await queue.add_task(None, f'https://t.me/c/{SOURCE}/7', None, 61, target_chat_id=TARGET)
                    task = queue.queue.get_nowait()
                    queue.queue.task_done()
                    with self.assertRaises(Interrupted):
                        await queue._deliver(task)
                    self.assertEqual(queue.journal.manual_members(task), {7: app.UNKNOWN})
                    queue.journal.close()
                    restored = bot.task_queue = app.TaskQueue(bot)
                    restored._restore()
                    command.assert_awaited_once()
                self.assertTrue(restored.queue.empty())
                delivery = bot.forward_log.add.call_args.kwargs['delivery']
                self.assertEqual(delivery.members, {7: 701 if matching else app.UNKNOWN})
                if matching:
                    self.assertIsNone(restored.journal.review(task.job_id))
                else:
                    self.assertIsNotNone(restored.journal.review(task.job_id))

    async def test_temporary_receipt_read_error_preserves_evidence_and_retries_without_sending(self):
        bot, queue = self.bot, self.bot.task_queue
        bot.forward_log = ForwardLog(bot.console_data / 'history.json')
        (bot.console_data / 'accounts' / 'tdl-home' / '.tdl').mkdir(parents=True)
        await queue.add_task(None, f'https://t.me/c/{SOURCE}/7', None, 61, target_chat_id=TARGET)
        task = queue.queue.get_nowait()
        queue.queue.task_done()
        request = SimpleNamespace(channel=SOURCE, ids=[7], grouped=False, target=None, actor=None)
        _, receipt, token = prepare_clone(bot.console_data, bot.tdl.tdl_path,
                                          {'id': task.job_id, 'dest': str(TARGET)}, request)
        evidence = {'version': 1, 'token': token, 'from': SOURCE, 'to': TARGET, 'source': 7,
                    'target': 701, 'actor': 77, 'operation': 'send'}
        receipt.write_text(json.dumps(evidence) + '\n', encoding='utf-8')
        attempt = dict(directory=receipt.parent.name, token=token, members=[7], source=SOURCE, dest=str(TARGET))
        task.manual_meta = dict(key='recovery-test', kind='手动转发', route='TDL', album=False,
                                known=True, source=SOURCE, tdl_attempt=attempt)
        queue.journal.prepare_manual(task, {7: app.UNKNOWN})
        queue.journal.close()

        restored = bot.task_queue = app.TaskQueue(bot)
        read_text = Path.read_text

        def temporarily_unreadable(path, *args, **kwargs):
            if path == receipt:
                raise PermissionError('temporarily unavailable')
            return read_text(path, *args, **kwargs)

        with patch.object(Path, 'read_text', temporarily_unreadable):
            restored._restore()
        original, = bot.forward_log.get_all()
        self.assertTrue(original['unconfirmed'])
        review = restored.journal.review(task.job_id)
        self.assertEqual(review['manual_meta']['tdl_attempt'], attempt)
        self.assertIsNotNone(restored._manual_receipt_timer)

        restored._manual_receipt_timer.cancel()
        from queue_view import forward_task
        detail = forward_task(bot, task.job_id)
        self.assertEqual(detail['status'], '后台核对中')
        self.assertFalse(detail['can_resolve'])
        candidates, snapshot = restored.queue_cleanup(['review'])
        self.assertEqual(candidates['review'], [])
        self.assertEqual(await restored.confirm_queue_cleanup(['review'], snapshot), {'review': 0})
        self.assertEqual(restored.journal.resolve_reviews([task.job_id]), 0)
        self.assertEqual(restored.journal.resolve_reviews(), 0)
        self.assertEqual(len(restored.journal.manual_receipt_waiters()), 1)
        restored._retry_manual_receipts()
        confirmed, = bot.forward_log.get_all()
        self.assertEqual(confirmed['id'], original['id'])
        self.assertTrue(confirmed['success'])
        self.assertNotIn('unconfirmed', confirmed)
        self.assertEqual(dict(confirmed['members']), {7: 701})
        self.assertIsNone(restored.journal.review(task.job_id))
        self.assertTrue(restored.queue.empty())
        bot.client.forward.assert_not_awaited()

    async def test_manual_slow_mode_preserves_prior_receipt_and_leaves_remaining_posts_unsent(self):
        bot = self.bot
        queue = bot.task_queue
        self.prepare_manual_posts({7: None, 8: None, 9: None})
        forward = bot.client.forward
        send = forward.side_effect

        async def slow_mode(request):
            if request.id == [8]:
                raise app.errors.SlowmodeWait(10)
            return send(request)

        async def export(source, first, last, path, progress):
            Path(path).write_text(json.dumps({'id': source, 'messages': [{'id': mid} for mid in (7, 8, 9)]}))
            return True, ''

        forward.side_effect = slow_mode
        for data in (bot.console_data, None):
            with self.subTest(integrated=data is not None), patch.object(bot, 'console_data', data):
                forward.reset_mock()
                with patch.object(bot.tdl, 'export_range', side_effect=export):
                    await queue.add_task(None, f'https://t.me/c/{SOURCE}/7', None, 61, mode='export_range',
                                         source_chat_id=SOURCE, target_chat_id=TARGET, message_ids=[7, 9])
                    task = await self.process()
                self.assertEqual([call.args[0].id for call in forward.await_args_list], [[7], [8]])
                self.assertEqual(task.status, app.TaskStatus.FAILED)
                self.assertIn('本批未发送。请等待 10 秒', task.error_msg)
                delivery = bot.forward_log.add.call_args.kwargs['delivery']
                self.assertEqual(delivery.members, {7: 721, 8: app.FAILED, 9: app.FAILED})

    def prepare_manual_posts(self, groups):
        client = self.bot.client
        client.get_entity.return_value = types.Channel(id=TARGET, title='target',
                                                      photo=types.ChatPhotoEmpty(), date=0,
                                                      broadcast=True, creator=True)
        posts = {mid: RelayMessage(client, types.Message(
            id=mid, peer_id=types.PeerChannel(channel_id=SOURCE), date=0,
            message=f'post {mid}', grouped_id=group)) for mid, group in groups.items()}
        client.get_messages.side_effect = lambda peer, ids: (
            posts.get(ids) if isinstance(ids, int) else [posts[mid] for mid in ids if mid in posts])

    async def test_manual_kurigram_plans_albums_without_tdl_and_stops_without_native_route(self):
        bot = self.bot
        self.prepare_manual_posts({7: 73, 9: 73, 8: None})
        tdl = AsyncMock(side_effect=AssertionError('must not use the TDL process'))
        bot.tdl._run_command = tdl
        for suffix, expected in (('/7', [7, 9]), ('/7?single', [7])):
            await bot.task_queue.add_task(None, f'https://t.me/c/{SOURCE}{suffix}', None, 61, target_chat_id=TARGET)
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
            self.assertEqual(bot.client.forward.await_args.args[0].id, expected)
        await bot.task_queue.add_task(None, f'chat_id:{SOURCE}', None, 61, mode='export_range',
                                     source_chat_id=SOURCE, target_chat_id=TARGET, message_ids=[8, 9])
        self.assertEqual((await self.process()).status, app.TaskStatus.FAILED)
        bot.client.get_entity.return_value = None
        await bot.task_queue.add_task(None, f'https://t.me/c/{SOURCE}/8', None, 61, target_chat_id=TARGET)
        self.assertEqual((await self.process()).status, app.TaskStatus.FAILED)
        self.assertEqual(bot.client.forward.await_count, 2)
        self.prepare_manual_posts({8: None})
        for failure, status in ((TimeoutError(), app.TaskStatus.UNCONFIRMED),
                                (app.errors.ChatWriteForbidden(None), app.TaskStatus.FAILED),
                                (app.errors.FloodWait(1), app.TaskStatus.FAILED),
                                (None, app.TaskStatus.UNCONFIRMED)):
            bot.client.forward.side_effect = failure
            bot.client.forward.return_value = SimpleNamespace(updates=[])
            await bot.task_queue.add_task(None, f'https://t.me/c/{SOURCE}/8', None, 61, target_chat_id=TARGET)
            self.assertEqual((await self.process()).status, status)
        tdl.assert_not_awaited()

    async def test_web_submit_without_tdl_uses_native_delivery_and_preserves_uncertain_outcomes(self):
        from console_http import Console

        bot = self.bot
        bot.task_queue.running = True
        self.prepare_manual_posts({7: None})
        forward = bot.client.forward
        native_response = forward.side_effect
        console = Console(bot, app, bot.console_data)
        payload = dict(target=str(TARGET), src=f'https://t.me/c/{SOURCE}/7?single', kind='link')

        for index, (failure, expected) in enumerate((
            (native_response, app.TaskStatus.COMPLETED),
            (app.errors.ChatForwardsRestricted(None), app.TaskStatus.FAILED),
            (TimeoutError(), app.TaskStatus.UNCONFIRMED),
        )):
            with self.subTest(status=expected):
                forward.side_effect = failure
                job = await console.command('submit', {**payload, 'key': str(index) * 32})
                task = await self.process()
                self.assertEqual((task.job_id, task.status), (job, expected))
                if index == 1:
                    self.assertIn('授权 TDL', task.error_msg)
        self.assertEqual(forward.await_count, 3)

    async def test_queue_pages_and_details_reach_downloads_and_forwards_beyond_old_limits(self):
        from console_http import Console
        from file_staging import FileStaging

        bot = self.bot
        queue = bot.task_queue
        staging = bot.file_staging = FileStaging(bot, bot.console_data, bot.console_data)
        for mid in range(1, 102):
            last_download = staging.enqueue_download(61, f'https://t.me/c/{SOURCE}/{mid}')
        staging.enqueue_download(72, f'https://t.me/c/{SOURCE}/999')
        for mid in range(1, 62):
            await queue.add_task(None, f'https://t.me/c/{SOURCE}/{mid}', None, 61, target_chat_id=TARGET)
        last_forward = queue.journal.restore()[-1][0]
        console = Console(bot, app, bot.console_data)
        with patch.object(app, 'ADMIN_IDS', [61, 72]):
            for selected, job, total, page in (('download', last_download, 101, 6),
                                                ('forward', last_forward, 61, 4)):
                with self.subTest(selected=selected):
                    state = await console.command('state', dict(queue_filter=selected, queue_page=str(page)), owner=61)
                    view = state['tasks']
                    self.assertEqual((view['total'], view['page'], view['pages']), (total, page, page))
                    self.assertEqual([(row['type'], row['id']) for row in view['items']], [(selected, job)])
                    detail = await console.command('queue-task', dict(type=selected, id=job), owner=61)
                    self.assertEqual(detail['id'], job)
            await console.command('download-control', dict(action='pause', id=last_download), owner=61)
            bot.forward_log = ForwardLog(bot.console_data / 'history.json')
            filters = dict(queue_filter='download', queue_size='6', queue_status='paused', day_start='0')
            state = await console.command('state', filters, owner=61)
            view = state['tasks']
            self.assertEqual((view['total'], view['pages'], view['items'][0]['id']), (1, 1, last_download))
            self.assertEqual((view['tab_counts']['waiting'], view['tab_counts']['all']), (100, 101))
            self.assertEqual(state['today_forwarded'], 0)
            self.assertTrue({'queue', 'reviews', 'review_total'} <= state.keys())
            filters.update(compact='1', day_start=str(int(time.time()) - 1))
            for expected in (0, 6):
                compact = await console.command('state', filters, owner=61)
                self.assertTrue({'queue', 'reviews', 'review_total'}.isdisjoint(compact))
                self.assertEqual(compact['tasks'], view)
                self.assertEqual(compact['today_forwarded'], expected)
                if not expected:
                    link = f'https://t.me/c/{SOURCE}/1'
                    bot.forward_log.add(link, TARGET, True)  # No receipt.
                    bot.forward_log.add(link, TARGET, True, target_message_id=101)
                    album = app.Delivery('手动转发', 'Bot 发布', {1: 101, 2: 102, 3: 103}, album=True)
                    bot.forward_log.add(link, TARGET, True, delivery=album)
                    partial = app.Delivery('范围转发', 'Bot 发布', {4: 104, 5: 105, 6: 0, 7: -1})
                    bot.forward_log.add(link, TARGET, False, delivery=partial)
                    bot.forward_log.add(link, TARGET + 1, True, target_message_id=101)
            self.assertEqual(bot.forward_log.dashboard_history(int(time.time()) + 86400)[1], 0)
            self.assertEqual(bot.forward_log.dashboard_history(int(filters['day_start']))[1], 6)
            self.assertTrue(bot.forward_log.clear())
            self.assertEqual(bot.forward_log.dashboard_history(int(filters['day_start']))[1], 0)
            filters.update(queue_status='waiting', queue_page='17')
            view = (await console.command('state', filters, owner=61))['tasks']
            self.assertEqual((view['total'], view['pages'], len(view['items'])), (100, 17, 4))
            self.assertTrue(all(row['bucket'] == 'waiting' for row in view['items']))
        self.assertEqual(staging.job(61, last_download).state, 'paused')

    async def test_user_session_refresh_waits_for_running_task_before_starting_the_next(self):
        from launch import refresh_account

        bot = self.bot
        queue = bot.task_queue
        old = object()
        replacement = SimpleNamespace(connect=AsyncMock(return_value=True),
                                      get_me=AsyncMock(return_value=SimpleNamespace(is_bot=False)),
                                      resume_channel_updates=Mock(), disconnected=asyncio.Future())
        bot.user_client = old
        bot._startup_phase = None
        bot._disconnect_user_monitor = AsyncMock()
        first_started, release, next_started, stamp_read = (asyncio.Event() for _ in range(4))
        seen = []
        stamps = count(1)

        def stat():
            value = min(next(stamps), 2)
            if value == 2:
                stamp_read.set()
            return SimpleNamespace(st_mtime_ns=value)

        async def run(task):
            seen.append(bot.user_client)
            if len(seen) == 1:
                first_started.set()
                await release.wait()
            else:
                next_started.set()

        bot.prepare_user_monitor = Mock(return_value=replacement)
        credentials = dict(api_id=1, api_hash='a' * 32, session='fixture')
        path = SimpleNamespace(stat=stat, read_text=Mock(return_value=json.dumps(credentials)))
        watcher = asyncio.create_task(refresh_account(bot, path))
        try:
            with patch.object(queue, '_process_task', side_effect=run):
                await queue.add_task(None, f'https://t.me/c/{SOURCE}/1', None, 61, target_chat_id=TARGET)
                await queue.start()
                await asyncio.wait_for(first_started.wait(), 3)
                await asyncio.wait_for(stamp_read.wait(), 3)
                async def wait_for_handoff():
                    while not queue._account_admission.locked():
                        await asyncio.sleep(0)
                await asyncio.wait_for(wait_for_handoff(), 3)
                bot._disconnect_user_monitor.assert_not_awaited()
                await queue.add_task(None, f'https://t.me/c/{SOURCE}/2', None, 61, target_chat_id=TARGET)
                release.set()
                await asyncio.wait_for(next_started.wait(), 3)
                bot._disconnect_user_monitor.assert_awaited_once_with(old)
                self.assertEqual(seen, [old, replacement])
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            bot.user_client = None

    async def test_user_session_refresh_retries_both_stat_checks_with_current_session_intact(self):
        from launch import refresh_account

        bot = self.bot
        old = object()
        bot.user_client = old
        bot._startup_phase = None
        before, after = SimpleNamespace(st_mtime_ns=1), SimpleNamespace(st_mtime_ns=2)
        credentials = dict(api_id=1, api_hash='a' * 32, session='fixture')
        path = SimpleNamespace(stat=Mock(side_effect=[
            before, PermissionError(), before, after, PermissionError(), after, after,
        ]), read_text=Mock(return_value=json.dumps(credentials)))
        delays = []
        disconnect = AsyncMock()

        async def sleep(delay):
            delays.append(delay)
            if len(delays) == 5:
                raise asyncio.CancelledError
            self.assertIs(bot.user_client, old)
            disconnect.assert_not_awaited()

        try:
            with (patch('launch.asyncio.sleep', side_effect=sleep),
                  patch.object(bot, '_disconnect_user_monitor', disconnect),
                  patch.object(bot, 'prepare_user_monitor', return_value=None) as prepare,
                  self.assertLogs('launch', 'WARNING') as logs,
                  self.assertRaises(asyncio.CancelledError)):
                await refresh_account(bot, path)
            self.assertEqual(delays, [1, 2, 1, 2, 1])
            self.assertEqual(len(logs.output), 2)
            disconnect.assert_awaited_once_with(old)
            self.assertEqual(prepare.call_count, 2)
        finally:
            bot.user_client = None

    async def test_user_session_content_failure_preserves_the_old_session_and_retries_same_stamp(self):
        from launch import refresh_account

        bot = self.bot
        bot._startup_phase = None
        bot.user_client = old = object()
        bot.user_monitor_running = True
        replacement = (1, 'a' * 32, 'fixture')
        payload = json.dumps(dict(zip(('api_id', 'api_hash', 'session'), replacement)))
        path = SimpleNamespace(
            stat=Mock(side_effect=[SimpleNamespace(st_mtime_ns=value) for value in (1, 2, 2, 2, 2)]),
            read_text=Mock(side_effect=[PermissionError(), payload]),
        )
        sleeps = []
        disconnect = AsyncMock()

        async def sleep(delay):
            sleeps.append(delay)
            if len(sleeps) == 3:
                raise asyncio.CancelledError
            self.assertTrue(bot.user_monitor_running)
            self.assertIs(bot.user_client, old)
            disconnect.assert_not_awaited()

        try:
            with (patch('launch.asyncio.sleep', side_effect=sleep),
                  patch.object(bot, '_disconnect_user_monitor', disconnect),
                  patch.object(bot, 'prepare_user_monitor', return_value=None) as prepare,
                  self.assertLogs('launch', 'WARNING'), self.assertRaises(asyncio.CancelledError)):
                await refresh_account(bot, path)
            self.assertEqual(sleeps, [1, 2, 1])
            self.assertEqual(path.read_text.call_count, 2)
            disconnect.assert_awaited_once_with(old)
            prepare.assert_called_once_with(saved_credentials=replacement)
        finally:
            bot.user_client = None

    async def test_slow_user_monitor_verification_keeps_the_native_queue_available(self):
        from launch import refresh_account

        bot, queue = self.bot, self.bot.task_queue
        bot._startup_phase = None
        bot.user_client = old = object()
        bot.user_monitor_running = True
        connecting, allow_connect, processed, switched = (asyncio.Event() for _ in range(4))
        stamps = iter((1, 2))
        path = SimpleNamespace(stat=lambda: SimpleNamespace(st_mtime_ns=next(stamps, 2)),
                               read_text=lambda _: json.dumps(dict(api_id=1, api_hash='a' * 32, session='fixture')))

        async def connect():
            connecting.set()
            await allow_connect.wait()
            return True

        async def run(task):
            self.assertIs(bot.user_client, old)
            processed.set()

        replacement = SimpleNamespace(connect=connect, get_me=AsyncMock(return_value=SimpleNamespace(is_bot=False)),
                                      resume_channel_updates=switched.set, disconnected=asyncio.Future())
        with (patch.object(bot, 'prepare_user_monitor', return_value=replacement),
              patch.object(bot, '_disconnect_user_monitor', AsyncMock()) as disconnect,
              patch.object(queue, '_process_task', side_effect=run)):
            await queue.start()
            watcher = asyncio.create_task(refresh_account(bot, path))
            try:
                await asyncio.wait_for(connecting.wait(), 3)
                await queue.add_task(None, f'https://t.me/c/{SOURCE}/7', None, 61, target_chat_id=TARGET)
                await asyncio.wait_for(processed.wait(), 2)
                disconnect.assert_not_awaited()
                allow_connect.set()
                await asyncio.wait_for(switched.wait(), 2)
                self.assertIs(bot.user_client, replacement)
                disconnect.assert_awaited_once_with(old)
            finally:
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)
                bot.user_client = None

    async def test_pending_download_rechecks_same_size_media_on_restart_and_after_tdl_queue(self):
        from file_staging import FileStaging

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        original, replaced = photo(7, media_id=10), photo(7, media_id=11)
        staging.source = AsyncMock(return_value=(self.bot.client, SimpleNamespace(channel_id=SOURCE), original))
        plan = await staging.plan(link=link)
        job = staging.enqueue_download(61, link, plan=plan)
        staging = FileStaging(self.bot, root, root)
        staging._recover_jobs()
        staging._read_source = AsyncMock(return_value=(None, None, [replaced]))
        self.bot.tdl.download_media = AsyncMock()
        with self.assertRaisesRegex(ValueError, '附件已变化'):
            await staging.download(job, staging.job(61, job).plan)
        self.bot.tdl.download_media.assert_not_awaited()

        staging._read_source.return_value = (None, None, [original])
        async with self.bot.tdl_queue.slot('其他任务'):
            task = asyncio.create_task(staging.download(job, staging.job(61, job).plan))
            await asyncio.sleep(0)
            self.assertIn('正在等待 TDL', staging.progress[job])
            staging._read_source.return_value = (None, None, [replaced])
        with self.assertRaisesRegex(ValueError, '附件已变化'):
            await task
        self.bot.tdl.download_media.assert_not_awaited()

        async def transfer(url, path, *, on_progress):
            staging._read_source.return_value = (None, None, [replaced])
            Path(path).write_bytes(b'new_data')

        staging._read_source.return_value = (None, None, [original])
        self.bot.tdl.download_media.side_effect = transfer
        with self.assertRaisesRegex(ValueError, '附件已变化'):
            await staging.download(job, staging.job(61, job).plan)
        self.bot.tdl.download_media.assert_awaited_once()
        self.assertEqual(staging.job(61, job).completed, 0)
        self.assertEqual(staging.files()[2], 0)

    async def test_download_verification_wait_survives_restart_without_repeating_the_transfer(self):
        from file_staging import FileStaging

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        staging.source = AsyncMock(return_value=(self.bot.client, SimpleNamespace(channel_id=SOURCE), photo(7)))
        job = staging.enqueue_download(61, link, plan=await staging.plan(link=link))
        source = (None, None, [photo(7)])
        read = staging._read_source = AsyncMock(side_effect=[source, app.errors.FloodWait(60), source])
        waiting = asyncio.Event()

        async def transfer(url, path, *, on_progress):
            Path(path).write_bytes(b'original')

        async def report(owner, job_id, status):
            if '限流' in status:
                waiting.set()
            return True

        self.bot.tdl.download_media = AsyncMock(side_effect=transfer)
        with (patch.object(self.bot.admin_panel, 'allowed', return_value=True),
              patch.object(self.bot.admin_panel, 'file_download_progress', side_effect=report)):
            staging.start()
            try:
                await asyncio.wait_for(waiting.wait(), 3)
            finally:
                await staging.stop()
        record = staging.job(61, job)
        self.assertEqual((record.state, record.completed, staging.files()[2]), ('pending', 0, 0))
        self.assertGreater(record.ready, time.time())
        restarted = FileStaging(self.bot, root, root)
        restarted._read_source = read
        restarted._recover_jobs()
        self.assertEqual(restarted._claim_download(), (None, record.ready))
        with closing(restarted.connect()) as db, db:
            db.execute('UPDATE jobs SET ready=0 WHERE id=?', (job,))
        row, _ = restarted._claim_download()
        await restarted.download(job, json.loads(row[2]))
        self.bot.tdl.download_media.assert_awaited_once()
        self.assertEqual(read.await_count, 3)
        saved, = restarted.files()[0]
        self.assertEqual(restarted.media_path(saved).read_bytes(), b'original')
        self.assertNotIn('pending', saved)

    async def test_download_verification_rejects_replaced_local_bytes_on_resume(self):
        from file_staging import FileStaging

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        staging.source = AsyncMock(return_value=(self.bot.client, SimpleNamespace(channel_id=SOURCE), photo(7)))
        plan = await staging.plan(link=link)
        job = staging.enqueue_download(61, link, plan=plan)
        source = (None, None, [photo(7)])
        staging._read_source = AsyncMock(side_effect=[source, app.errors.FloodWait(1), source])

        async def transfer(url, path, *, on_progress):
            Path(path).write_bytes(b'original')

        self.bot.tdl.download_media = AsyncMock(side_effect=transfer)
        with self.assertRaises(app.errors.FloodWait):
            await staging.download(job, plan)
        part = Path(self.bot.tdl.download_media.await_args.args[1])
        replacement = root / 'replacement'
        replacement.write_bytes(b'replaced')
        replacement.replace(part)
        with self.assertRaisesRegex(ValueError, '已保留'):
            await staging.download(job, plan)
        staging.control(61, job, 'pause')
        with self.assertRaisesRegex(ValueError, '已保留'):
            staging.control(61, job, 'discard')
        self.bot.tdl.download_media.assert_awaited_once()
        self.assertEqual(part.read_bytes(), b'replaced')
        self.assertEqual((staging.job(61, job).completed, staging.files()[2]), (0, 0))

    async def test_legacy_download_pins_media_key_before_transfer_until_explicit_restart(self):
        from file_staging import FileStaging

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        plan = dict(link=link, channel=SOURCE, title='资料', items=[
            dict(mid=7, group=None, name='照片.jpg', mime='image/jpeg', expected=8)])
        job = staging.enqueue_download(61, link, plan=plan)
        staging._read_source = AsyncMock(return_value=(None, None, [photo(7, media_id=10)]))
        observed = []

        async def transfer(url, path, *, on_progress):
            observed.append(staging.job(61, job).plan['items'][0]['media_key'])
            staging._read_source.return_value = (None, None, [photo(7, media_id=11)])
            Path(path).write_bytes(b'new_data')

        self.bot.tdl.download_media = AsyncMock(side_effect=transfer)
        staging._recover_jobs()
        with self.assertRaisesRegex(ValueError, '附件已变化'):
            await staging.download(job, staging.job(61, job).plan)
        staging.control(61, job, 'pause')
        staging.control(61, job, 'resume')
        with self.assertRaisesRegex(ValueError, '附件已变化'):
            await staging.download(job, staging.job(61, job).plan)
        self.assertEqual(observed, ['photo:10:False'])
        self.assertEqual(staging.files()[2], 0)
        staging.control(61, job, 'pause')
        staging.control(61, job, 'restart')
        await staging.download(job, staging.job(61, job).plan)
        self.assertEqual(observed, ['photo:10:False', 'photo:11:False'])
        self.assertEqual(staging.get(f'{job}-7')['media_key'], 'photo:11:False')

    async def test_resuming_a_download_rechecks_only_unfinished_media_even_at_the_same_size(self):
        from file_staging import FileStaging

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        first, second = (f'https://t.me/c/{channel}/7' for channel in (SOURCE, SOURCE + 1))

        async def source(link):
            peer = SimpleNamespace(channel_id=SOURCE if link == first else SOURCE + 1)
            return self.bot.client, peer, photo(7, media_id=10)

        async def download(url, path, *, on_progress):
            if url == second:
                raise ValueError('interrupted')
            Path(path).write_bytes(b'original')

        staging.source = source
        plan, errors = await staging.plan_links([first, second])
        self.assertFalse(errors)
        job = staging.enqueue_download(61, None, plan=plan)
        staging._read_source = AsyncMock(return_value=(None, None, [photo(7, media_id=10)]))
        self.bot.tdl.download_media = AsyncMock(side_effect=download)
        with self.assertRaisesRegex(ValueError, 'TDL 无法下载'):
            await staging.download(job, plan)
        self.assertEqual(staging.job(61, job).completed, 1)
        staging.control(61, job, 'pause')
        staging.control(61, job, 'resume')
        staging._read_source = AsyncMock(return_value=(None, None, [photo(7, media_id=11)]))
        with self.assertRaisesRegex(ValueError, '附件已变化'):
            await staging.download(job, staging.job(61, job).plan)
        staging._read_source.assert_awaited_once_with(SOURCE + 1, [7])
        self.assertEqual(self.bot.tdl.download_media.await_count, 2)
        self.assertEqual(staging.job(61, job).completed, 1)
        self.assertEqual(staging.files()[2], 0)

    async def test_restarting_after_an_interrupted_checkpoint_does_not_publish_old_files(self):
        from file_staging import FileStaging

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        item = dict(mid=7, group=None, name='old.pdf', mime='application/pdf', expected=8)
        plan = dict(link=link, channel=SOURCE, title='资料', items=[item])
        job = staging.enqueue_download(61, link, plan=plan)

        async def download(url, path, *, on_progress):
            Path(path).write_bytes(b'12345678')

        self.bot.tdl.download_media = AsyncMock(side_effect=download)
        # Simulate shutdown after verification but before download_parts is committed.
        with closing(staging.connect()) as db, db:
            staging.finish(db, job, 'working', '')
            working = staging._work_directory(db, job)
        working.mkdir()
        old = photo(7)
        old.media = types.MessageMediaDocument(document=types.Document(
            id=10, access_hash=1, file_reference=b'ref', date=datetime.now(timezone.utc),
            mime_type='application/pdf', size=8, dc_id=2,
            attributes=[types.DocumentAttributeFilename(file_name='old.pdf')]))
        staging._read_source = AsyncMock(return_value=(None, None, [old]))
        await staging._download_item(job, plan, item, working, 0, 7)
        staging._recover_jobs()
        staging._read_source = AsyncMock(return_value=(None, None, [photo(7)]))
        with self.assertRaisesRegex(ValueError, '附件已变化'):
            await staging.download(job, staging.job(61, job).plan)
        staging.control(61, job, 'pause')
        staging.control(61, job, 'restart')
        await staging.download(job, staging.job(61, job).plan)
        record, = staging.files()[0]
        self.assertEqual(record['mime'], 'image/jpeg')
        staging.clean([record['id']])
        self.assertFalse((root / f'relay-job-{job}').exists())

    async def test_interrupted_rename_recovers_verified_part_without_redownloading(self):
        from file_staging import FileStaging

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        item = dict(mid=7, group=None, name='照片.jpg', mime='image/jpeg', expected=8)
        plan = dict(link=link, channel=SOURCE, title='资料', items=[item])
        job = staging.enqueue_download(61, link, plan=plan)
        staging._read_source = AsyncMock(return_value=(None, None, [photo(7)]))

        async def download(url, path, *, on_progress):
            Path(path).write_bytes(b'original')

        self.bot.tdl.download_media = AsyncMock(side_effect=download)
        with patch.object(Path, 'rename', side_effect=OSError('interrupted')):
            with self.assertRaisesRegex(OSError, 'interrupted'):
                await staging.download(job, plan)
        self.assertEqual(staging.job(61, job).completed, 1)
        self.assertFalse(staging.files()[0])
        await staging.download(job, plan)
        self.bot.tdl.download_media.assert_awaited_once()
        record, = staging.files()[0]
        self.assertEqual(staging.media_path(record).read_bytes(), b'original')

    async def test_download_returns_to_pending_on_shared_tdl_wait_and_preserves_pause(self):
        from file_staging import FileStaging
        from queue_view import download_row

        bot = self.bot
        self.enterContext(patch.object(bot.admin_panel, 'allowed', return_value=True))
        staging = FileStaging(bot, bot.console_data, bot.console_data)
        self.addAsyncCleanup(staging.stop)
        link = f'https://t.me/c/{SOURCE}/7'
        staging.source = AsyncMock(return_value=(bot.client, SimpleNamespace(channel_id=SOURCE), photo(7)))
        staging._read_source = AsyncMock(return_value=(None, None, [photo(7)]))
        job = staging.enqueue_download(61, link, plan=await staging.plan(link=link))
        deadline = time.time() + 300

        async def transfer(url, path, *, on_progress):
            Path(path).write_bytes(b'original')

        async def wait_until(predicate):
            while not predicate():
                await asyncio.sleep(0.01)

        bot.tdl.download_media = AsyncMock(side_effect=transfer)
        async with bot.tdl_queue.slot('其他任务'):
            staging.start()
            await asyncio.wait_for(wait_until(lambda: '正在等待 TDL' in staging.progress.get(job, '')), 3)
            bot.tdl_queue.blocked_until = deadline
        await asyncio.wait_for(wait_until(lambda: staging.active_job is None), 3)
        self.assertEqual(staging.queue_counts(61), {'pending': 1})
        self.assertEqual(staging._claim_download(), (None, deadline))
        waiting = download_row(staging.job(61, job), False)
        self.assertEqual((waiting['bucket'], waiting['wait_reason']), ('waiting', 'TDL 账号限流'))
        self.assertGreater(waiting['retry_in'], 0)
        with closing(staging.connect()) as db:
            self.assertEqual(db.execute('SELECT attempts,ready FROM jobs WHERE id=?', (job,)).fetchone(), (0, 0))
        staging.set_queue_paused(True)
        self.assertIn('全局暂停', download_row(staging.job(61, job), True)['status'])
        self.assertEqual(staging._claim_download(), (None, None))
        staging.control(61, job, 'pause')
        staging.set_queue_paused(False)
        paused = download_row(staging.job(61, job), False)
        self.assertEqual((paused['status'], paused['wait_reason']), ('已暂停', 'TDL 账号限流'))
        bot.tdl.download_media.assert_not_awaited()
        bot.tdl_queue.blocked_until = 0
        self.assertEqual(staging._claim_download(), (None, None))
        staging.control(61, job, 'resume')
        await asyncio.wait_for(wait_until(lambda: staging.job(61, job).state == 'done'), 3)
        bot.tdl.download_media.assert_awaited_once()

    async def test_download_rate_limit_stays_visible_after_pause_and_resume(self):
        from time import time
        from file_staging import FileStaging
        from queue_view import download_row

        root = self.bot.console_data
        staging = FileStaging(self.bot, root, root)
        job = staging.enqueue_download(61, f'https://t.me/c/{SOURCE}/7')
        deadline = time() + 900
        with closing(staging.connect()) as db, db:
            db.execute("UPDATE jobs SET ready=?, result='Telegram 限流' WHERE id=?", (deadline, job))
        staging.control(61, job, 'pause')
        paused = download_row(staging.job(61, job), False)
        self.assertEqual(paused['status'], '已暂停')
        self.assertIn('剩余', paused['progress'])
        staging.control(61, job, 'resume')
        record = staging.job(61, job)
        self.assertEqual((record.ready, record.result), (deadline, 'Telegram 限流'))
        self.assertEqual(staging._claim_download(), (None, deadline))
        waiting = download_row(record, False, detail=True)
        self.assertEqual((waiting['status'], waiting['wait_reason']), ('限流等待', 'Telegram 限流'))
        self.assertGreater(waiting['retry_in'], 0)
        global_pause = download_row(record, True)
        self.assertIn('全局暂停', global_pause['status'])
        self.assertIn('剩余', global_pause['progress'])
        with closing(staging.connect()) as db, db:
            staging.finish(db, job, 'failed', '任务重试次数已用尽')
        self.bot.tdl_queue.blocked_until = deadline + 120
        failed = download_row(staging.job(61, job), False, detail=True)
        self.assertEqual((failed['state'], failed['wait_reason']), ('failed', 'TDL 账号限流'))
        self.assertGreater(failed['retry_in'], waiting['retry_in'])
        self.assertEqual(failed['result'], '任务重试次数已用尽')

    async def test_bot_and_webui_start_while_download_database_is_readonly(self):
        from console_http import Console
        from file_staging import FileStaging

        bot = self.bot
        staging = bot.file_staging = FileStaging(bot, bot.console_data, bot.console_data)
        link = f'https://t.me/c/{SOURCE}/7'
        download_job = staging.enqueue_download(61, link)
        writable = False
        original_connect = staging.connect
        finished = asyncio.Event()

        def connect(*, timeout=5):
            if writable:
                return original_connect(timeout=timeout)
            return sqlite3.connect(staging.db_path.as_uri() + '?mode=ro', uri=True, timeout=timeout)

        async def simulate_download(job, payload):
            with closing(original_connect()) as db, db:
                staging.finish(db, job, 'done', '下载完成')
            finished.set()
            return '下载完成'

        async def wait_for_storage():
            while not staging.storage_warning:
                await asyncio.sleep(0)

        with (patch.object(staging, 'connect', side_effect=connect),
              patch.object(staging, 'download', side_effect=simulate_download),
              patch.object(bot.admin_panel, 'allowed', return_value=True),
              self.assertLogs('file_staging', 'WARNING')):
            await asyncio.wait_for(bot.start(), 3)
            await asyncio.wait_for(wait_for_storage(), 2)
            self.assertIsNone(bot._startup_phase)
            self.assertTrue(bot.task_queue.running)
            console = Console(bot, app, bot.console_data)
            state = await console.command('state', {'queue_filter': 'download'}, owner=61)
            self.assertIn('数据盘', state['tasks']['download_storage_warning'])
            self.assertFalse(staging.worker.done())
            writable = True
            await asyncio.wait_for(finished.wait(), 3)
            self.assertEqual(staging.job(61, download_job).state, 'done')
            self.assertEqual(staging.storage_warning, '')

    async def test_waiting_clone_yields_native_lane_and_runs_between_download_files(self):
        from file_staging import FileStaging

        bot, order = self.bot, []
        queue = bot.task_queue
        self.enterContext(patch.object(app, 'ADMIN_IDS', [61]))
        (bot.console_data / 'accounts' / 'tdl-home' / '.tdl').mkdir(parents=True)
        self.prepare_manual_posts({7: None, 8: None, 9: None})
        staging = FileStaging(bot, bot.console_data, bot.console_data)
        download_started, release_file, clone_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        edited, native_manual, native_automatic = asyncio.Event(), asyncio.Event(), asyncio.Event()
        original_rpc = bot.client.forward.side_effect

        async def rpc(request):
            if request.id == [7]:
                raise app.errors.ChatForwardsRestricted(None)
            if request.id == [9]:
                native_manual.set()
            if request.id == [10]:
                native_automatic.set()
            return original_rpc(request)

        async def download(url, path, *, on_progress):
            mid = int(url.rsplit('/', 1)[1])
            order.append(mid)
            if mid == 20:
                download_started.set()
                await release_file.wait()
            Path(path).write_bytes(b'X' * 8)

        async def clone(_, task, channel, ids, *, progress=None):
            order.append('clone')
            clone_started.set()
            return Delivered({7: 107}, 777)

        async def edit(*args, **kwargs):
            edited.set()

        bot.client.forward.side_effect = rpc
        bot.client.edit_message.side_effect = edit
        bot.tdl.download_media = AsyncMock(side_effect=download)
        bot.monitor_message_map().remember(SOURCE, TARGET, {8: 108}, 'bot')
        staging._read_source = AsyncMock(return_value=(None, None, [photo(20), photo(21)]))
        manifest = dict(channel=SOURCE, title='test', items=[
            dict(mid=mid, group=None, expected=8, name='照片.jpg', mime='image/jpeg')
            for mid in (20, 21)])
        job = staging.enqueue_download(61, f'https://t.me/c/{SOURCE}/20', plan=manifest)
        staging.start()
        self.addAsyncCleanup(staging.stop)
        with (patch.object(app, 'MONITOR_TDL_FALLBACK', True),
              patch.object(app.relay_delivery, 'clone', side_effect=clone)):
            await asyncio.wait_for(download_started.wait(), 3)
            await self.enqueue(self.event(7))
            await self.enqueue(self.event(7))
            await queue.add_task(None, f'https://t.me/c/{SOURCE}/8', None, 61, mode='monitor_edit',
                                 source_chat_id=SOURCE, target_chat_id=TARGET, message_ids=[8])
            await queue.add_task(None, f'https://t.me/c/{SOURCE}/9', None, 61, target_chat_id=TARGET)
            await self.enqueue(self.event(10))
            await queue.start()
            await asyncio.wait_for(asyncio.gather(edited.wait(), native_manual.wait(), native_automatic.wait()), 3)
            self.assertFalse(clone_started.is_set())
            self.assertEqual(queue.snapshot()['tdl_count'], 1)
            release_file.set()
            await asyncio.wait_for(queue.queue.join(), 3)
            async def wait_download():
                while staging.job(61, job).state != 'done':
                    await asyncio.sleep(.01)
            await asyncio.wait_for(wait_download(), 3)
        self.assertEqual(order, [20, 'clone', 21])
        self.assertEqual(bot.monitor_message_map().get(SOURCE, 7, TARGET), 107)
        self.assertEqual(queue.journal.reviews()[0], 0)

    async def test_native_edit_requires_original_account_id_when_recorded(self):
        self.bot.client.account_id = 100
        await self.enqueue(self.event(10))
        self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
        self.assertEqual(self.bot.monitor_message_map().sender_role(SOURCE, 10, TARGET), 'bot:100')
        self.bot.client.account_id = 101
        await self.enqueue(self.event(10), edited=True)
        self.assertEqual((await self.process()).status, app.TaskStatus.FAILED)
        self.bot.client.edit_message.assert_not_awaited()

    async def test_monitor_restriction_uses_one_clone_and_edits_with_original_actor(
        self,
    ):
        (self.bot.console_data / "accounts" / "tdl-home" / ".tdl").mkdir(parents=True)
        self.bot.report_monitor_status = AsyncMock()
        self.bot.client.get_messages.side_effect = lambda _, ids: [
            photo(i, 12) for i in (7, 9) if i in ids
        ]
        self.bot.client.forward.side_effect = app.errors.ChatForwardsRestricted(
            None
        )
        fake = AsyncMock(return_value=Delivered({7: 80, 9: 81}, 777))
        with (
            patch.object(app, "MONITOR_TDL_FALLBACK", True),
            patch.object(app.relay_delivery, "clone", fake),
        ):
            await self.enqueue(self.event(7, 9, album=12))
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
            self.assertEqual(fake.await_args.args[-1], [7, 9])
            m = self.bot.monitor_message_map()
            self.assertEqual(m.sender_role(SOURCE, 7, TARGET), "tdl:777")
            self.assertEqual(m.get(SOURCE, 9, TARGET), 81)
            await self.enqueue(self.event(9, album=12), edited=True)
            self.assertEqual((await self.process()).status, app.TaskStatus.COMPLETED)
            self.assertEqual(fake.await_args.args[-3:], ([9], 81, "777"))
            self.assertEqual(fake.await_count, 2)
            self.assertEqual(self.bot.client.forward.await_count, 1)
