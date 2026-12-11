"""Startup observability without connecting accounts, invoking TDL or publishing posts."""
import asyncio
import sqlite3
import sys
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from telegram_client import RelayClient
from tdl_monitor import TDLMonitor


class StartupLogTests(MonitorHarness, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.bot.tdl.tdl_path = sys.executable  # An executable file; must not actually be invoked.
        self.bot.tdl._run_command = AsyncMock(side_effect=AssertionError('unexpected subprocess'))
        patch.multiple(app, API_ID=123, API_HASH='fake-api-secret', BOT_TOKEN='fake-token-secret',
                       USER_SESSION_STRING='fake-session-secret', USER_SESSION_FILE='private-session-location',
                       MONITOR_MAP_RETENTION_DAYS=0).start()

    def test_tdl_owns_automatic_listener_and_preserves_configured_routes(self):
        self.bot.tdl_monitor = monitor = TDLMonitor(self.bot, Path(app.MONITOR_MAP_FILE).parent)
        monitor._actor = 42
        monitor.process = SimpleNamespace(returncode=None)
        self.bot.monitor_chat_ids = [SOURCE]
        self.bot.target_chat_id = TARGET
        with patch.object(self.bot.client, 'watch_channels') as watch:
            self.bot.register_monitor_events(self.bot.client, fallback=True)
        self.assertFalse(watch.call_args.args[0](SOURCE))
        self.bot.register_monitor_events(monitor, tdl=True)
        self.assertTrue(monitor._watches_channel(SOURCE))
        self.assertEqual(self.bot.automatic_target(SOURCE), TARGET)
        self.assertEqual(self.bot.automatic_listener_status(), 'TDL 已连接')

    def test_tdl_upgrade_seeds_latest_channel_cursor_without_rewinding(self):
        journal = self.bot.task_queue.journal
        journal.save_channel_pts('bot:1', SOURCE, 12, 50)
        journal.save_channel_pts('user:2', SOURCE, 13, 51)
        journal.seed_tdl_channel_cursors('tdl:42')
        self.assertEqual(journal.channel_pts('tdl:42', SOURCE), 13)
        self.assertEqual(journal.channel_post_id('tdl:42', SOURCE), 51)
        journal.save_channel_pts('user:2', SOURCE, 14, 52)
        journal.seed_tdl_channel_cursors('tdl:42')
        self.assertEqual(journal.channel_pts('tdl:42', SOURCE), 13)

    async def test_successful_startup_is_ordered_and_reports_empty_queue(self):
        with self.assertLogs(app.logger, 'INFO') as logs:
            await self.bot.start()
        out = '\n'.join(logs.output)
        stages = ['[启动/配置]', '[启动/TDL]', '正在连接 Telegram', 'Bot 身份验证成功', '[启动/用户监听]',
                  '正在恢复持久化任务', '读取 0 条持久化记录', '[启动/就绪]']
        self.assertEqual(sorted(stages, key=out.index), stages)
        for expected in (str(SOURCE), str(TARGET), '未检查 TDL 登录状态', '仅 Bot', '永久保留', '待核对 0'):
            self.assertIn(expected, out)
        for secret in (app.API_HASH, app.BOT_TOKEN, app.USER_SESSION_STRING, app.USER_SESSION_FILE):
            self.assertNotIn(secret, out)
        self.bot.tdl._run_command.assert_not_awaited()

    async def test_missing_tdl_and_target_warn_without_blocking_login(self):
        self.bot.tdl.tdl_path = str(Path(app.MONITOR_MAP_FILE).parent / 'no-tdl')
        self.bot.target_chat_id = None
        with self.assertLogs(app.logger, 'INFO') as logs:
            await self.bot.start()
        self.assertTrue(any(r.levelname == 'WARNING' and '请检查挂载' in r.getMessage() for r in logs.records))
        self.assertIn('自动同步=等待设置目标频道', '\n'.join(logs.output))
        self.bot.client.start.assert_awaited_once()

    async def test_failed_panel_does_not_leak_exception_or_claim_delivery(self):
        self.bot.admin_panel.open = AsyncMock(side_effect=[None, ValueError(app.BOT_TOKEN)])
        with patch.object(app, 'ADMIN_IDS', [10, 20]), self.assertLogs(app.logger, 'INFO') as logs:
            await self.bot.start()
        out = '\n'.join(logs.output)
        self.assertIn('启动面板发送失败（ValueError）', out)
        self.assertIn('管理员面板成功 1/2', out)
        self.assertNotIn(app.BOT_TOKEN, out)
        self.assertEqual([call.kwargs for call in self.bot.admin_panel.open.await_args_list],
                         [{'fresh_home': True}, {'fresh_home': True}])

    async def test_stalled_admin_panel_does_not_block_readiness_or_next_admin(self):
        async def open_panel(uid, send, *, fresh_home):
            self.assertTrue(fresh_home)
            if uid == 10:
                await asyncio.Future()

        self.bot.admin_panel.open = AsyncMock(side_effect=open_panel)
        with patch.multiple(app, ADMIN_IDS=[10, 20], STATUS_RPC_TIMEOUT=0.05), self.assertLogs(app.logger, 'INFO') as logs:
            await asyncio.wait_for(self.bot.start(), 1)
        self.assertEqual(self.bot.admin_panel.open.await_count, 2)
        self.assertIn('管理员面板成功 1/2', '\n'.join(logs.output))
        self.bot.client.run_until_disconnected.assert_awaited_once()

    async def test_network_reconnect_does_not_resend_startup_panel(self):
        started = asyncio.Event()
        started.set()
        transport = SimpleNamespace(_client=SimpleNamespace(
            is_connected=True, session=SimpleNamespace(is_started=started)))
        transport.resume_channel_updates = self.bot.client.resume_channel_updates = Mock()
        polls = 0

        async def poll_interval(_):
            nonlocal polls
            polls += 1
            if polls == 1:
                started.clear()
                asyncio.get_running_loop().call_soon(started.set)
            else:
                transport._client.is_connected = False

        async def wait_for_transport():
            with patch('telegram_client.asyncio.sleep', side_effect=poll_interval):
                await RelayClient.run_until_disconnected(transport)

        self.bot.client.run_until_disconnected.side_effect = wait_for_transport
        self.bot.admin_panel.open = AsyncMock()
        with patch.object(app, 'ADMIN_IDS', [10]):
            await self.bot.start()
        self.assertEqual(polls, 2)
        self.assertTrue(started.is_set())
        self.assertEqual(transport.resume_channel_updates.call_count, 2)  # Login and internal reconnect.
        self.bot.admin_panel.open.assert_awaited_once()

    async def test_stalled_notification_cannot_block_user_monitor_fallback(self):
        async def send(uid, text):
            if uid == 10:
                await asyncio.Future()
        self.bot.client.send_message.side_effect = send
        with patch.multiple(app, ADMIN_IDS=[10, 20], STATUS_RPC_TIMEOUT=0.05), self.assertLogs(app.logger, 'ERROR'):
            await asyncio.wait_for(self.bot.notify_admins('test'), 1)
        self.assertEqual([c.args[0] for c in self.bot.client.send_message.await_args_list], [10, 20])

    async def test_restore_counts_are_measured_not_assumed(self):
        q = self.bot.task_queue
        for mid, state in enumerate(('pending', 'pending', 'review', 'early'), 1):
            task = app.ForwardTask(None, 'hidden-payload', None, 1, TARGET, source_chat_id=SOURCE,
                                   message_ids=[mid], mode='monitor_edit' if state == 'early' else 'clone')
            if mid == 2:
                task.ready_at = time.time() + 3600
            q.journal.save(task, state)
        with self.assertLogs(app.logger, 'INFO') as logs:
            q._restore()
        out = '\n'.join(logs.output)
        self.assertIn('读取 4 条持久化记录：立即入队 1，定时重试 1，等待编辑映射 1，待核对 1', out)
        self.assertNotIn('hidden-payload', out)

    async def test_failure_reports_stage_not_secret_or_ready(self):
        self.bot.task_queue.start = AsyncMock(side_effect=sqlite3.OperationalError(app.USER_SESSION_STRING))
        with patch.object(app, 'TelegramBot', return_value=self.bot), self.assertLogs(app.logger, 'INFO') as logs:
            with self.assertRaises(SystemExit) as exc:
                await app.main()
        self.assertEqual(exc.exception.code, 1)
        out = '\n'.join(logs.output)
        self.assertIn('阶段=队列恢复，异常=OperationalError', out)
        self.assertNotIn('[启动/就绪]', out)
        self.assertNotIn(app.USER_SESSION_STRING, out)

    def test_invalid_source_setting_does_not_echo_raw_input(self):
        with self.assertLogs(app.logger, 'WARNING') as logs:
            self.assertEqual(app.parse_chat_ids(f'{app.BOT_TOKEN},{SOURCE}'), [SOURCE])
        self.assertNotIn(app.BOT_TOKEN, '\n'.join(logs.output))
