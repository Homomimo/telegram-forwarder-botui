"""Exercise the TDL production listener and publisher without sending Telegram posts."""

import json
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import accounts
import relay_delivery
from bot_fixture import MonitorHarness, SOURCE, TARGET, app
from tdl_monitor import TDLMonitor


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

    async def test_rate_limit_releases_only_the_rejected_intent(self):
        self.bot.tdl._run_command = AsyncMock(side_effect=lambda c: self.reply(c, rate=120, receipt=False))
        task = self.task([24])
        await self.bot.process_monitor_task(task)
        self.assertIsNone(task.auto_tdl_attempt)
        self.assertFalse(task.send_started)
        self.assertGreater(task.ready_at, time.time() + 100)
        self.assertEqual(self.bot.monitor_message_map().copy_state(SOURCE, 24, TARGET), app.TaskStatus.PENDING)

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
