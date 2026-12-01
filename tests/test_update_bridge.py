import asyncio
import json
import os
from pathlib import Path
import signal
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from launch import notify_update_result
import update_bridge as bridge


class UpdateBridgeTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(signal, 'SIGKILL', getattr(signal, 'SIGKILL', 9), create=True))
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.pending = self.root / bridge.REQUEST
        self.pending.parent.mkdir()
        self.active = self.root / bridge.ACTIVE
        self.digest = 'sha256:' + 'f' * 64
        self.script = Path('/installed/install.sh')
        self.popen = self.enterContext(patch.object(bridge.subprocess, 'Popen'))
        self.killpg = self.enterContext(patch.object(bridge.os, 'killpg', create=True, side_effect=ProcessLookupError))

    def submit(self):
        bridge.submit(self.root, 123, '2.4.1', self.digest)

    def test_host_handoff_records_success_failure_or_verified_rollback(self):
        def execute(*args, **kwargs):
            self.assertFalse(self.pending.exists())
            self.assertTrue(self.active.is_file())
            self.assertEqual(bridge.read_status(self.root)['phase'], 'running')
            self.popen.assert_called_with(
                ['/bin/sh', str(self.script)],
                env={**os.environ, 'BOTUI_HOST_UPDATE': '1', 'BOTUI_TARGET_VERSION': '2.4.1',
                     'BOTUI_TARGET_DIGEST': self.digest},
                start_new_session=True, pass_fds=(),
            )
            with self.assertRaisesRegex(ValueError, '已有更新'):
                self.submit()
            return Mock(pid=4321, **{'poll.return_value': exit_code})

        self.popen.side_effect = execute
        for exit_code, phase in ((0, 'succeeded'), (1, 'failed'), (3, 'rolled_back')):
            with self.subTest(phase=phase):
                self.submit()
                with self.assertRaisesRegex(ValueError, '已有更新'):
                    self.submit()
                bridge.run_host_update(self.root, self.script)
                status = bridge.read_status(self.root)
                self.assertEqual((status['phase'], status['owner']), (phase, 123))
                self.assertFalse(bridge.busy(self.root))

    def test_invalid_requests_do_not_launch_host_commands(self):
        self.submit()
        original = json.loads(self.pending.read_text('utf-8'))
        for updates in ({'digest': '--help'}, {'owner': False}, {'script': '/tmp/evil.sh'}):
            with self.subTest(updates=updates):
                self.pending.write_text(json.dumps({**original, **updates}), encoding='utf-8')
                bridge.run_host_update(self.root, self.script)
                self.assertFalse(bridge.busy(self.root))
                self.assertIsNone(bridge.read_status(self.root))
        self.popen.assert_not_called()

    def test_recovered_active_request_is_reported_but_not_replayed(self):
        self.submit()
        self.pending.replace(self.active)
        bridge.run_host_update(self.root, self.script)
        self.popen.assert_not_called()
        self.assertFalse(bridge.busy(self.root))
        self.assertEqual(bridge.read_status(self.root)['phase'], 'interrupted')

    def exercise_stop(self, *, external=False, code=None, group_survives=False, kill_works=True):
        self.submit()
        now = 0
        process = Mock(pid=4321, **{'poll.return_value': None})
        self.popen.return_value = process

        def pause(seconds):
            nonlocal now
            self.assertTrue(bridge.busy(self.root))
            self.assertTrue(self.active.exists())
            now += seconds

        def terminate():
            self.assertEqual(now, 1 if external else 2)
            process.poll.return_value = code

        def signal_group(pid, sig):
            nonlocal group_survives
            self.assertEqual(pid, process.pid)
            self.assertTrue(self.active.exists())
            if sig == 0 and not group_survives:
                raise ProcessLookupError
            if sig == signal.SIGKILL:
                self.assertEqual(now, (1 if external else 2) + 3)
                if kill_works:
                    process.poll.return_value = -signal.SIGKILL if code is None else code
                    group_survives = False

        process.terminate.side_effect = terminate
        self.killpg.side_effect = signal_group
        with patch.multiple(bridge, UPDATE_TIMEOUT=2, STOP_TIMEOUT=3, REAP_TIMEOUT=2), \
                patch.object(bridge.time, 'monotonic', side_effect=lambda: now), \
                patch.object(bridge.time, 'sleep', side_effect=pause):
            if kill_works:
                bridge.run_host_update(self.root, self.script, stop_requested=lambda: external and now >= 1)
            else:
                with self.assertRaisesRegex(RuntimeError, '保留 active.json'):
                    bridge.run_host_update(self.root, self.script)
                self.assertEqual(now, 7)
        process.terminate.assert_called_once_with()
        return bridge.read_status(self.root)['phase']

    def test_execution_timeout_reaps_before_accepting_new_request(self):
        self.assertEqual(self.exercise_stop(), 'interrupted')
        self.killpg.assert_any_call(4321, signal.SIGKILL)
        self.assertFalse(bridge.busy(self.root))
        self.submit()

    def test_service_stop_gives_verified_rollback_time_to_complete(self):
        self.assertEqual(self.exercise_stop(external=True, code=3), 'rolled_back')
        self.killpg.assert_called_once_with(4321, 0)
        self.assertFalse(bridge.busy(self.root))

    def test_rollback_exit_code_with_surviving_children_is_interrupted(self):
        self.assertEqual(self.exercise_stop(code=3, group_survives=True), 'interrupted')
        self.killpg.assert_any_call(4321, signal.SIGKILL)
        self.assertFalse(bridge.busy(self.root))

    def test_keeps_active_if_group_exit_cannot_be_confirmed(self):
        self.assertEqual(self.exercise_stop(code=3, group_survives=True, kill_works=False), 'running')
        self.assertTrue(bridge.busy(self.root))
        with self.assertRaisesRegex(ValueError, '已有更新'):
            self.submit()


class UpdateNotificationTests(unittest.IsolatedAsyncioTestCase):
    async def test_send_backoff_is_capped_and_new_result_is_sent_at_next_poll(self):
        data = Path(self.enterContext(tempfile.TemporaryDirectory()))
        now = 0
        old = dict(id='old', owner=123, phase='failed', version='2.4.0')
        new = dict(id='new', owner=456, phase='succeeded', version='2.4.1')
        attempts = []

        async def send(owner, _):
            attempts.append((owner, now))
            if owner == old['owner']:
                self.assertFalse((data / 'update-notified.json').exists())
                raise OSError('Telegram unavailable')

        async def advance(seconds):
            nonlocal now
            now += seconds
            if now > 915:
                raise asyncio.CancelledError

        panel = SimpleNamespace(update_root=data, allowed=Mock(return_value=True))
        bot = SimpleNamespace(_startup_phase=None, admin_panel=panel, client=SimpleNamespace(send_message=send))
        with patch('launch.monotonic', side_effect=lambda: now), patch('launch.asyncio.sleep', side_effect=advance), \
                patch.object(bridge, 'read_status', side_effect=lambda _: old if now < 915 else new), \
                self.assertLogs('launch', 'WARNING') as logs, self.assertRaises(asyncio.CancelledError):
            await notify_update_result(bot, data)
        self.assertEqual(attempts, [(123, t) for t in (0, 10, 30, 70, 150, 310, 610, 910)] + [(456, 915)])
        self.assertIn('通知发送失败，300 秒后重试', logs.output[-1])
        self.assertIn('OSError: Telegram unavailable', logs.output[-1])
        self.assertEqual(json.loads((data / 'update-notified.json').read_text('utf-8')), 'new')

    async def test_notification_record_retries_without_sending_again_or_requiring_status(self):
        from launch import accounts

        data = Path(self.enterContext(tempfile.TemporaryDirectory()))
        record = data / 'update-notified.json'
        now = 0
        status = dict(id='sent', owner=123, phase='succeeded', version='2.4.1')
        write = accounts.private_write
        writes = []

        async def deliver(*_):
            self.assertFalse(record.exists())

        def save(path, request_id, **kwargs):
            writes.append(now)
            if now == 0:
                raise OSError('write failed')
            if now == 10:
                with patch.object(accounts, 'sync_parent_directory', side_effect=OSError('fsync failed')):
                    write(path, request_id, **kwargs)
            else:
                write(path, request_id, **kwargs)

        async def advance(seconds):
            nonlocal now
            if now == 10:
                self.assertEqual(json.loads(record.read_text('utf-8')), 'sent')
            now += seconds
            if now > 35:
                raise asyncio.CancelledError

        send = AsyncMock(side_effect=deliver)
        panel = SimpleNamespace(update_root=data, allowed=Mock(return_value=True))
        bot = SimpleNamespace(_startup_phase=None, admin_panel=panel, client=SimpleNamespace(send_message=send))
        with patch('launch.monotonic', side_effect=lambda: now), patch('launch.asyncio.sleep', side_effect=advance), \
                patch.object(bridge, 'read_status', side_effect=lambda _: status if now != 10 and now != 30 else None), \
                patch.object(accounts, 'private_write', side_effect=save), self.assertLogs('launch', 'WARNING') as logs, \
                self.assertRaises(asyncio.CancelledError):
            await notify_update_result(bot, data)
        send.assert_awaited_once()
        self.assertEqual(writes, [0, 10, 30])
        self.assertIn('通知记录写入失败', logs.output[0])
        self.assertIn('通知记录已替换，但无法同步父目录', logs.output[1])

    async def test_delivers_to_initiating_admin_after_readiness_and_skips_sent_result_on_restart(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        update_root, data = root / 'control', root / 'data'
        (update_root / bridge.REQUEST).parent.mkdir(parents=True)
        data.mkdir()
        bridge.submit(update_root, 123, '2.4.1', 'sha256:' + 'a' * 64)
        with patch.object(bridge.subprocess, 'Popen', return_value=Mock(pid=4321, **{'poll.return_value': 3})), \
                patch.object(bridge.os, 'killpg', create=True, side_effect=ProcessLookupError):
            bridge.run_host_update(update_root, Path('/installed/install.sh'))
        panel = SimpleNamespace(update_root=update_root, allowed=Mock(return_value=True))
        bot = SimpleNamespace(_startup_phase='启动', admin_panel=panel,
                              client=SimpleNamespace(send_message=AsyncMock()))

        async def advance_startup(_):
            if bot._startup_phase is None:
                raise asyncio.CancelledError
            bot.client.send_message.assert_not_awaited()
            bot._startup_phase = None

        with patch('launch.asyncio.sleep', side_effect=advance_startup):
            with self.assertRaises(asyncio.CancelledError):
                await notify_update_result(bot, data)
        status = bridge.read_status(update_root)
        panel.allowed.assert_called_once_with(123)
        bot.client.send_message.assert_awaited_once_with(123, bridge.status_text(status))
        self.assertEqual(json.loads((data / 'update-notified.json').read_text('utf-8')), status['id'])
        with patch('launch.asyncio.sleep', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await notify_update_result(bot, data)
        self.assertEqual(bot.client.send_message.await_count, 1)
