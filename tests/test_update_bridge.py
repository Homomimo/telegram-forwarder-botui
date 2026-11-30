import asyncio
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from launch import notify_update_result
import update_bridge as bridge


class UpdateBridgeTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.pending = self.root / bridge.REQUEST
        self.pending.parent.mkdir()
        self.active = self.root / bridge.ACTIVE
        self.digest = 'sha256:' + 'f' * 64
        self.script = Path('/installed/install.sh')
        self.run = self.enterContext(patch.object(bridge.subprocess, 'run'))

    def submit(self):
        bridge.submit(self.root, 123, '2.4.1', self.digest)

    def test_host_handoff_records_success_failure_or_verified_rollback(self):
        def execute(*args, **kwargs):
            self.assertFalse(self.pending.exists())
            self.assertTrue(self.active.is_file())
            self.assertEqual(bridge.read_status(self.root)['phase'], 'running')
            self.run.assert_called_with(
                ['/bin/sh', str(self.script)],
                env={**os.environ, 'BOTUI_HOST_UPDATE': '1', 'BOTUI_TARGET_VERSION': '2.4.1',
                     'BOTUI_TARGET_DIGEST': self.digest},
                check=False,
            )
            with self.assertRaisesRegex(ValueError, '已有更新'):
                self.submit()
            return Mock(returncode=exit_code)

        self.run.side_effect = execute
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
        self.run.assert_not_called()

    def test_recovered_active_request_is_reported_but_not_replayed(self):
        self.submit()
        self.pending.replace(self.active)
        bridge.run_host_update(self.root, self.script)
        self.run.assert_not_called()
        self.assertFalse(bridge.busy(self.root))
        self.assertEqual(bridge.read_status(self.root)['phase'], 'interrupted')


class UpdateNotificationTests(unittest.IsolatedAsyncioTestCase):
    async def test_delivers_to_initiating_admin_after_readiness_and_skips_sent_result_on_restart(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        update_root, data = root / 'control', root / 'data'
        (update_root / bridge.REQUEST).parent.mkdir(parents=True)
        data.mkdir()
        bridge.submit(update_root, 123, '2.4.1', 'sha256:' + 'a' * 64)
        with patch.object(bridge.subprocess, 'run', return_value=Mock(returncode=3)):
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
