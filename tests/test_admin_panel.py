"""Drive the registered bot handlers with real Kurigram keyboard objects, without a Telegram session."""
import asyncio
import itertools
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from time import time
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

from pyrogram.raw import types
import admin_panel
import update_bridge
import versions
from telegram_client import EventKind, reply_markup
from bot_fixture import app, FakeClient, SOURCE, TARGET
from web_sessions import WebSessions
from file_staging import FileStaging, staged_name
from test_monitor_tdl_fallback import photo

UID = 61


class PrivatePanelTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(patch.stopall)
        self.fetch_latest_version = patch.object(admin_panel, 'fetch_latest_image_version', return_value='1.10.0').start()
        for key, val in dict(ADMIN_IDS=[UID], SUBMITTER_IDS={71}, USER_MONITOR_ENABLED=False,
                             MONITOR_MAP_RETENTION_DAYS=0, MONITOR_MAP_FILE=str(Path(tmp.name)/'map.db'),
                             RelayClient=FakeClient, ForwardLog=Mock).items():
            patch.object(app, key, val).start()
        self.bot = app.TelegramBot()
        self.bot.monitor_chat_ids, self.bot.target_chat_id = [SOURCE], TARGET
        self.client = self.bot.client
        self.message_ids = itertools.count(1)
        self.messages = {}
        self.client.send_message.side_effect = self.send
        self.client.edit_message.side_effect = self.edit
        self.client.delete_messages = AsyncMock(side_effect=self.delete_messages)
        self.bot.task_queue.start = AsyncMock()  # keep admitted tasks available for inspection
        await self.bot.start()
        self.new, self.cb = (self.client.handlers[k] for k in (EventKind.NEW_MESSAGE, EventKind.CALLBACK))
        self.bot.do_forward = AsyncMock()
        self.addAsyncCleanup(self.bot.stop)

    def send(self, chat, text, **kw):
        mid = next(self.message_ids)
        msg = NS(id=mid, chat_id=chat, raw_text=text, out=True, buttons=kw.get('buttons'),
                 client=self.client, edit=AsyncMock(), delete=AsyncMock())
        self.messages[mid] = msg
        return msg

    def edit(self, chat, mid, text, **kw):
        msg = self.messages[mid]
        self.assertEqual(msg.chat_id, chat)
        msg.raw_text = text
        if 'buttons' in kw:
            msg.buttons = kw['buttons']
        return msg

    def delete_messages(self, chat, mids):
        for mid in mids:
            self.assertEqual(self.messages[mid].chat_id, chat)
            del self.messages[mid]

    @property
    def session(self):
        return self.bot.admin_panel.sessions[UID]

    @property
    def page(self):
        return self.messages[self.session.mid]

    def button(self, label):
        current = self.messages[self.session.mid or self.session.sync_controls_mid]
        markup = reply_markup(current.buttons)
        return next(b.type.data for row in markup.rows for b in row.buttons if b.text == label)

    async def hit(self, data, uid=UID, chat=UID, mid=None, via_inline=False, message=None):
        ev = NS(data=data, sender_id=uid, chat_id=chat,
                message_id=(self.session.mid or self.session.sync_controls_mid) if mid is None else mid,
                via_inline=via_inline, answer=AsyncMock(), respond=AsyncMock(side_effect=lambda t, **kw: self.send(chat,t,**kw)),
                client=self.client, get_message=AsyncMock(return_value=message))
        await self.cb(ev)
        return ev

    async def click(self, label):
        ev = await self.hit(self.button(label))
        ev.answer.assert_awaited_once()
        self.assertFalse(ev.answer.await_args.kwargs.get('alert'))
        return ev

    async def text(self, value, *, reply=None, uid=UID, chat=UID, forwarded=False):
        msg = NS(id=next(self.message_ids), text=value, raw_text=value, forward=forwarded, grouped_id=None,
                 post=False, peer_id=types.PeerUser(user_id=uid) if chat > 0 else types.PeerChat(chat_id=-chat),
                 reply_to_msg_id=reply, media=None)
        ev = NS(message=msg, sender_id=uid, chat_id=chat, out=False, is_channel=False,
                raw_text=value, client=self.client, get_reply_message=AsyncMock(return_value=self.messages.get(reply)),
                respond=AsyncMock(side_effect=lambda t, **kw: self.send(chat,t,**kw)))
        await self.new(ev)
        return ev

    async def reply(self, text):
        return await self.text(text, reply=self.session.prompt_id)

    async def test_sync_replaces_home_with_controls_and_force_reply_and_cancels_both(self):
        home = self.page
        await self.click('🔄 手动同步')
        prompt = self.session.prompt_id
        controls = self.session.sync_controls_mid
        self.assertEqual(list(self.messages), [controls, prompt])
        self.client.delete_messages.assert_awaited_once_with(UID, [home.id])
        self.client.edit_message.assert_not_awaited()
        key = self.button('⬅️ 取消并返回')
        await self.click('⬅️ 取消并返回')
        self.assertEqual(self.session.prompt_id, 0)
        self.assertNotIn(prompt, self.messages)
        self.assertNotIn(controls, self.messages)
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])
        duplicate = await self.hit(key, mid=controls)
        self.assertTrue(duplicate.answer.await_args.kwargs['alert'])
        for mid in (prompt, controls):
            old = await self.text(f'https://t.me/c/{SOURCE}/42', reply=mid)
            self.assertIn('已失效', old.respond.await_args.args[0])
        self.bot.do_forward.assert_not_awaited()
        self.assertTrue(self.bot.task_queue.queue.empty())

    async def test_sync_prompt_can_return_to_home_without_a_text_reply(self):
        self.bot.channel_names[TARGET] = '归档频道'
        await self.click('🔄 手动同步')
        prompt = self.session.prompt_id
        controls = self.messages[self.session.sync_controls_mid]
        self.assertIn('手动同步', controls.raw_text)
        self.assertIn(f'当前目标：归档频道（{TARGET}）', controls.raw_text)
        self.assertNotIn('回复「取消」', controls.raw_text)
        self.assertIsInstance(self.messages[prompt].buttons, types.ReplyKeyboardForceReply)
        markup = reply_markup(controls.buttons)
        self.assertEqual([[button.text for button in row.buttons] for row in markup.rows],
                         [['⬅️ 取消并返回']])
        await self.click('⬅️ 取消并返回')
        self.assertEqual(list(self.messages), [self.page.id])
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])
        self.assertTrue(self.bot.task_queue.queue.empty())

    async def test_sync_force_reply_send_failure_removes_staged_controls(self):
        home = self.page

        def send(chat, text, **kwargs):
            if isinstance(kwargs.get('buttons'), types.ReplyKeyboardForceReply):
                raise ConnectionError('reply prompt unavailable')
            return self.send(chat, text, **kwargs)

        with patch.object(self.client, 'send_message', side_effect=send), self.assertLogs('admin_panel', 'ERROR'):
            await self.click('🔄 手动同步')
        self.assertIs(self.page, home)
        self.assertEqual([message.id for message in self.messages.values() if message.buttons], [home.id])
        await self.click('🔄 手动同步')
        self.assertIn(self.session.prompt_id, self.messages)

    async def test_channel_input_buttons_cancel_and_reject_late_replies(self):
        self.bot.channel_pairs = {SOURCE: (TARGET, True, 0)}
        await self.click('📡 频道管理')
        paths = [
            ('✏️ 更换默认目标',),
            ('📡 管理监听频道', '➕ 添加'),
            ('🔀 频道配对', '➕ 新增配对'),
            ('🔀 频道配对', f'{SOURCE} → {TARGET} · 启用', '✏️ 更改目标'),
        ]
        for path in paths:
            with self.subTest(input=path[-1]):
                for label in path:
                    await self.click(label)
                controls, prompt = self.session.sync_controls_mid, self.session.prompt_id
                self.assertEqual(list(self.messages)[-2:], [controls, prompt])
                self.assertIsInstance(self.messages[prompt].buttons, types.ReplyKeyboardForceReply)
                await self.click('⬅️ 取消并返回')
                self.assertNotIn(controls, self.messages)
                self.assertNotIn(prompt, self.messages)
                self.assertTrue(self.page.raw_text.startswith('📡 频道管理\n'))
                for mid in (controls, prompt):
                    old = await self.text(f'https://t.me/c/{SOURCE}/42', reply=mid)
                    self.assertIn('已失效', old.respond.await_args.args[0])
                    self.assertEqual(old.respond.await_args.kwargs['buttons'][0][0].text, '⬅️ 返回面板')
        self.assertEqual(self.bot.target_chat_id, TARGET)
        self.assertEqual(self.bot.monitor_chat_ids, [SOURCE])
        self.assertEqual(self.bot.channel_pairs, {SOURCE: (TARGET, True, 0)})
        self.assertTrue(self.bot.task_queue.queue.empty())
        self.bot.do_forward.assert_not_awaited()

    async def test_clone_media_switch_requires_confirmation(self):
        self.bot.listener_engine = 'kurigram'
        self.bot.set_clone_media_mode = Mock()
        await self.text('/syncpace')
        self.assertIn('媒体发送：自动选择', self.page.raw_text)
        await self.click('切换到强制重新上传…')
        self.bot.set_clone_media_mode.assert_not_called()
        await self.click('确认切换')
        self.bot.set_clone_media_mode.assert_called_once_with('upload', 'auto')

    async def test_listener_switch_requires_confirmation(self):
        self.bot.listener_engine = 'kurigram'
        self.bot.switch_listener = AsyncMock()
        await self.text('/syncpace')
        self.assertIn('Kurigram', self.page.raw_text)
        await self.click('切换到 TDL 监听…')
        self.bot.switch_listener.assert_not_awaited()
        await self.click('确认切换')
        self.bot.switch_listener.assert_awaited_once_with('tdl', 'kurigram')

    async def test_sync_pacing_command_and_channel_menu_open_same_panel_and_save(self):
        journal = self.bot.task_queue.journal
        other = TARGET + 1
        self.bot.channel_pairs = {SOURCE: (other, True, 0)}
        self.bot.channel_names.update({TARGET: '新闻归档', other: '图片备份'})
        self.bot.set_sync_pacing(other, 12)
        await self.text('/syncpace')
        initial = self.page.raw_text
        self.assertIn('自动同步设置', initial)
        self.assertIn(f'新闻归档（{TARGET}）　不等待', initial)
        self.assertIn(f'图片备份（{other}）　12 秒', initial)
        self.assertIn('编辑等待时间\n所有频道　不等待', initial)
        await self.click('返回频道管理')
        await self.click('自动同步设置')
        self.assertEqual(self.page.raw_text, initial)

        await self.click('设置频道发送间隔')
        await self.click(f'新闻归档（{TARGET}） · 不等待')
        self.assertIn('请回复秒数，输入 0 可关闭这项等待。', self.session.prompt.raw_text)
        await self.reply('3601')
        self.assertIn('请输入 0 到 3600 之间的整数，单位是秒。',
                      self.messages[self.session.sync_controls_mid].raw_text)
        self.assertEqual(journal.sync_pacing(TARGET)[0], 0)
        await self.reply('5')
        self.assertIn('频道发送间隔已保存', self.page.raw_text)
        self.assertTrue(self.button(f'新闻归档（{TARGET}） · 5 秒'))
        self.assertEqual(journal.sync_pacing(TARGET)[0], 5)

        await self.click('返回自动同步设置')
        await self.click('设置编辑等待时间')
        await self.reply('3')
        self.assertIn('编辑等待时间已保存', self.page.raw_text)
        self.assertIn('编辑等待时间\n所有频道　3 秒', self.page.raw_text)
        self.assertIn(f'新闻归档（{TARGET}）　5 秒', self.page.raw_text)
        await self.text('/syncpace edit 0')
        await self.text(f'/syncpace -100{TARGET} 8')
        self.assertEqual((journal.sync_pacing(0)[0], journal.sync_pacing(TARGET)[0]), (0, 8))
        await self.text('/syncpace')
        self.assertEqual(self.page.raw_text, initial.replace(f'新闻归档（{TARGET}）　不等待', f'新闻归档（{TARGET}）　8 秒'))
        await self.click('设置频道发送间隔')
        self.assertTrue(self.button(f'新闻归档（{TARGET}） · 8 秒'))

    async def test_sync_pacing_stale_forms_keep_newer_bot_and_web_values(self):
        from console_http import Console

        self.bot.task_queue.running = True
        console = Console(self.bot, app, self.bot.task_queue.journal.path.parent)
        await self.text('/syncpace')
        await self.click('设置编辑等待时间')
        await console.command('sync-pacing', {'seconds': 25, 'previous': 0}, owner=UID)
        await self.reply('5')
        self.assertIn('当前为25 秒', self.messages[self.session.sync_controls_mid].raw_text)
        self.assertEqual(self.bot.task_queue.journal.sync_pacing(0)[0], 25)
        await self.reply('6')
        self.assertEqual(self.bot.task_queue.journal.sync_pacing(0)[0], 6)

        await self.text(f'/syncpace {TARGET} 12')
        for old_form in ({'previous': 0}, {}):
            with self.assertRaises(ValueError):
                await console.command('sync-pacing', {'target': str(TARGET), 'seconds': 5, **old_form}, owner=UID)
        self.assertEqual(self.bot.task_queue.journal.sync_pacing(TARGET)[0], 12)

    async def test_sync_pacing_displays_edit_wait_without_target_channels(self):
        self.bot.target_chat_id = None
        await self.text('/syncpace edit 3')
        await self.text('/syncpace')
        self.assertIn('频道发送间隔\n还没有设置目标频道', self.page.raw_text)
        self.assertIn('编辑等待时间\n所有频道　3 秒', self.page.raw_text)
        await self.click('设置编辑等待时间')
        await self.reply('0')
        self.assertIn('还没有设置目标频道', self.page.raw_text)
        self.assertIn('编辑等待时间\n所有频道　不等待', self.page.raw_text)

    async def test_sync_pacing_pages_large_channel_lists_without_hiding_edit_wait(self):
        self.bot.channel_pairs = {SOURCE + i: (TARGET + i, True, 0) for i in range(1, 25)}
        self.bot.channel_names = {TARGET + i: '新闻归档' + '📷' * 50 for i in range(25)}
        await self.text('/syncpace')
        self.assertIn('第 1/2 页', self.page.raw_text)
        self.assertIn(f'（{TARGET}）　不等待', self.page.raw_text)
        self.assertLess(len(self.page.raw_text.encode('utf-16-le')) // 2, 4096)
        await self.click('下一页')
        self.assertIn(f'（{TARGET + 24}）　不等待', self.page.raw_text)
        self.assertIn('编辑等待时间\n所有频道　不等待', self.page.raw_text)
        await self.click('设置编辑等待时间')
        await self.reply('5')
        self.assertIn('第 2/2 页', self.page.raw_text)
        self.assertIn('所有频道　5 秒', self.page.raw_text)
        await self.click('上一页')
        self.assertIn('第 1/2 页', self.page.raw_text)

    async def test_replayed_cancel_after_restart_never_reports_missing_prompt(self):
        await self.click('🔄 手动同步')
        prompt = self.session.prompt_id
        cancel = await self.reply('取消')
        self.assert_input_receipt(cancel, '已取消')
        self.assertNotIn(prompt, self.messages)
        await self.text('/start')
        self.bot.admin_panel.sessions.clear()
        self.bot.task_queue.journal.close()
        self.bot._bot_message_ids.clear()
        cancel.respond.reset_mock()
        cancel.get_reply_message.return_value = None
        await self.new(cancel)
        cancel.respond.assert_not_awaited()
        cancel.get_reply_message.assert_not_awaited()
        (await self.text('取消', reply=prompt)).respond.assert_not_awaited()
        self.bot.do_forward.assert_not_awaited()

    async def test_start_reopens_home_when_telegram_is_still_replying_to_prompt(self):
        await self.click('🔄 手动同步')
        prompt = self.session.prompt_id
        opened = await self.text('/start', reply=prompt)
        opened.respond.assert_awaited_once()
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])
        self.assertEqual(list(self.messages), [self.page.id])
        self.assertFalse(self.session.prompt_id)

    async def test_clicking_legacy_panel_cleans_only_its_verified_message(self):
        current = self.page
        key = self.button('📡 频道管理')
        legacy = self.send(UID, '旧面板', buttons=current.buttons)
        legacy.reply_markup = reply_markup(legacy.buttons)
        failed = await self.hit(key + b'forged', mid=legacy.id, message=legacy)
        self.assertTrue(failed.answer.await_args.kwargs['alert'])
        self.assertIn(legacy.id, self.messages)
        await self.hit(key, mid=legacy.id, message=legacy)
        self.assertEqual(list(self.messages), [current.id])
        await self.text('/start')
        self.assertNotEqual(self.page.id, current.id)
        self.assertEqual(list(self.messages), [self.page.id])

    async def test_prompt_failure_preserves_old_panel(self):
        root = self.page
        with patch.object(self.client, 'send_message', side_effect=ConnectionError('prompt unavailable')):
            with self.assertLogs('admin_panel', 'ERROR'):
                await self.click('🔄 手动同步')
        self.client.delete_messages.assert_not_awaited()
        self.assertIn(root.id, self.messages)
        await self.click('🔄 手动同步')
        self.assertEqual(list(self.messages), [self.session.sync_controls_mid, self.session.prompt_id])

    async def test_delete_failure_disables_previous_panel_buttons(self):
        replacement = self.page
        with patch.object(self.client, 'delete_messages', side_effect=ConnectionError('delete unavailable')):
            with self.assertLogs('admin_panel', 'WARNING'):
                await self.click('🔄 手动同步')
        self.assertIsNone(replacement.buttons)
        self.assertEqual(replacement.raw_text, '此面板已关闭，请使用最新的管理面板。')
        self.assert_input_receipt(await self.reply('取消'), '已取消')

    async def test_replacement_is_durable_before_the_previous_panel_is_deleted(self):
        home = self.page
        panel = self.bot.admin_panel

        def delete(chat, mids):
            current = panel.journal.reusable_panel(panel.bot_id, UID)
            self.assertEqual(current, self.session.mid)
            self.assertNotIn(current, mids)
            self.assertIn(current, self.messages)
            self.delete_messages(chat, mids)

        with patch.object(self.client, 'delete_messages', side_effect=delete):
            await self.text('/start')
        self.assertNotIn(home.id, self.messages)
        self.assertEqual(list(self.messages), [self.page.id])

    async def test_failed_persistence_retracts_the_new_prompt_and_keeps_old_buttons(self):
        home = self.page
        with patch.object(self.bot.admin_panel.journal, 'activate_panel', side_effect=OSError('disk full')):
            with self.assertLogs('admin_panel', 'ERROR'):
                await self.click('🔄 手动同步')
        self.assertIs(self.page, home)
        self.assertEqual([m.id for m in self.messages.values() if m.buttons], [home.id])
        await self.click('📡 频道管理')
        self.assertIs(self.page, home)
        self.assertIn('默认目标', self.page.raw_text)

    async def test_flog_pages_keep_position_as_records_arrive_expire_or_clear(self):
        self.bot.channel_names.update({SOURCE: '素材<库>', TARGET: '归档频道'})
        rows = [dict(id=str(i), date='date', to=TARGET, success=True,
                     **{'from': f'https://t.me/c/{SOURCE}/{i}'}) for i in range(1, 13)]
        rows[0].update(timestamp=time(), success=False)
        rows[-1].update(timestamp=time(), members=[(1, 101), (2, 102), (3, 103)])
        self.bot.forward_log.get_all.side_effect = lambda: list(rows)
        await self.text('/flog 2')
        self.assertIn('今日已送达 3 条目标消息', self.page.raw_text)
        self.assertIn('#7　', self.page.raw_text)
        self.assertIn(f'源频道：素材&lt;库&gt;（{SOURCE}）', self.page.raw_text)
        rows.append(dict(rows[-1], id='13', members=[(4, 104), (5, 105), (6, 106)]))
        await self.click('#7 详情'); self.assertIn('#7　', self.page.raw_text)
        self.assertIn(f'目标频道：归档频道（{TARGET}）', self.page.raw_text)
        await self.click('⬅️ 返回记录'); self.assertIn('第 2/3 页', self.page.raw_text)
        self.assertNotIn('#8　', self.page.raw_text)
        await self.click('上一页'); self.assertNotIn('#13　', self.page.raw_text)
        self.assertIn('今日已送达 3 条目标消息', self.page.raw_text)
        await self.click('🔄 刷新'); self.assertIn('#13　', self.page.raw_text)
        self.assertIn('今日已送达 6 条目标消息', self.page.raw_text)
        await self.text('/flog id 1'); self.assertIn('#1　', self.page.raw_text)
        await self.click('⬅️ 返回记录'); self.assertIn('第 3/3 页', self.page.raw_text)
        rows.pop(0)
        await self.click('#1 详情'); self.assertIn('已过期', self.page.raw_text)
        rows.clear()
        await self.click('⬅️ 返回记录'); self.assertIn('暂无转发记录', self.page.raw_text)

    async def test_mappings_menu_and_command_are_private_and_paginated(self):
        self.bot.channel_names[SOURCE] = '来源 <频道>'
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {mid: 100 + mid for mid in range(1, 12)},
                                                album_member=True)
        await self.click('🔗 源帖映射')
        self.assertTrue(self.page.raw_text.startswith('自动复制的源帖映射\n'))
        self.assertNotIn('占位帖', self.page.raw_text)
        self.assertIn('第 1/2 页 · 共 11 条', self.page.raw_text)
        self.assertIn('来源 &lt;频道&gt;', self.page.raw_text)
        self.assertIn(f'href="https://t.me/c/{TARGET}/111?single"', self.page.raw_text)
        await self.click('下一页')
        self.assertIn('第 2/2 页', self.page.raw_text)
        self.assertIn(f'href="https://t.me/c/{SOURCE}/1?single"', self.page.raw_text)
        await self.text('/mappings 1')
        self.assertIn('第 1/2 页', self.page.raw_text)
        group = await self.text('/mappings', chat=-456)
        self.assertIn('私聊', group.respond.await_args.args[0])
        self.assertNotIn('https://', group.respond.await_args.args[0])

    async def test_mappings_clear_requires_panel_confirmation_and_retains_deduplication(self):
        mappings = self.bot.monitor_message_map()
        mappings.remember(SOURCE, TARGET, {42: 101})
        await self.click('🔗 源帖映射')
        await self.click('🗑 清理全部映射…')
        await self.click('取消')
        self.assertEqual(mappings.get(SOURCE, 42, TARGET), 101)
        await self.click('🔗 源帖映射')
        await self.click('🗑 清理全部映射…')
        await self.click('确认执行')
        self.assertIn('已清理 1 条源帖映射', self.page.raw_text)
        self.assertEqual(mappings.copy_state(SOURCE, 42, TARGET), app.TaskStatus.COMPLETED)
        await self.text('/mappings')
        self.assertIn('暂无已确认的源帖映射', self.page.raw_text)
        self.assertNotIn('ask:mapclear', self.session.choices.values())

    async def test_bot_saves_mapping_retention_only_after_confirmation(self):
        await self.click('🔗 源帖映射')
        self.assertIn('永久保留', self.page.raw_text)
        await self.click('设置映射保留天数…')
        self.assertIn('从 Bot 确认目标帖已发出时开始算',
                      self.messages[self.session.sync_controls_mid].raw_text)
        await self.reply('36501')
        self.assertEqual(self.bot.monitor_mapping_retention(), 0)
        await self.reply('30')
        self.assertEqual(self.bot.monitor_mapping_retention(), 0)
        await self.click('取消')
        self.assertIn('永久保留', self.page.raw_text)
        await self.click('设置映射保留天数…')
        await self.reply('30')
        self.assertIn('已经超过 30 天的记录会在接下来的检查中清理', self.page.raw_text)
        await self.click('确认保存')
        self.assertIn('当前保留 30 天', self.page.raw_text)
        self.assertIn('Bot 和 WebUI 都会使用这个设置', self.page.raw_text)
        self.assertEqual(self.bot.monitor_mapping_retention(), 30)
        await self.click('设置映射保留天数…')
        await self.reply('0')
        self.assertIn('将映射设为永久保留吗？保存后，Bot 会停止按天数自动清理映射。', self.page.raw_text)
        self.assertNotIn('已经超过', self.page.raw_text)
        self.assertEqual(self.bot.monitor_mapping_retention(), 30)
        await self.click('确认保存')
        self.assertIn('当前永久保留', self.page.raw_text)
        self.assertEqual(self.bot.monitor_mapping_retention(), 0)

    async def test_bot_clears_only_confirmed_held_edit(self):
        queue = self.bot.task_queue
        def held(mid):
            task = app.ForwardTask(None, f'https://t.me/c/{SOURCE}/{mid}', None, UID, TARGET,
                                   mode='monitor_edit', source_chat_id=SOURCE, message_ids=[mid])
            queue.note_early_edit(task)
            return task

        first, _ = held(51), held(52)
        await self.text('/queue')
        await self.click('待映射编辑 2 项')
        await self.click(f'转发 #{first.job_id} 详情')
        self.assertIn('首次转发可能还在排队', self.page.raw_text)
        self.assertIn('把原帖的最新内容同步过去', self.page.raw_text)
        await self.click('⬅️ 返回队列')
        await self.click('清理任务队列')
        await self.click('☐ 待映射编辑')
        await self.click('预览清理数量')
        self.assertIn('待映射编辑 2 项', self.page.raw_text)
        self.assertIn('频道帖子和已确认的映射会保留。', self.page.raw_text)
        await self.click('⬅️ 取消并返回')
        self.assertEqual(len(queue.held_edits()), 2)
        await self.click('预览清理数量')
        await self.click('确认清理')
        self.assertIn('已清理 2 项（待映射编辑 2 项）', self.page.raw_text)
        self.assertEqual(list(queue.held_edits()), [])
        self.assertEqual(queue.journal.restore(), [])

    async def test_bot_can_add_activate_and_pause_channel_pair(self):
        await self.click('📡 频道管理')
        await self.click('🔀 频道配对')
        self.assertIn('自动复制仍使用默认目标频道', self.page.raw_text)
        self.assertNotIn('pair:activate', self.session.choices.values())
        await self.click('➕ 新增配对')
        destination = TARGET + 1
        await self.reply(f'{SOURCE}，{destination}')
        self.assertIn(f'{SOURCE} → {destination}', self.page.raw_text)
        self.assertFalse(self.bot.channel_pairs)
        await self.click('确认执行')
        self.assertEqual(self.bot.automatic_target(SOURCE), TARGET)
        await self.click('⬅️ 返回频道管理')
        await self.click('🔀 频道配对')
        await self.click('启用严格一对一')
        await self.click('确认执行')
        self.assertEqual(self.bot.automatic_target(SOURCE), destination)
        await self.click('⬅️ 返回频道管理')
        self.assertIn('严格一对一 · 已启用 1 组配对', self.page.raw_text)
        await self.click('📡 管理监听频道')
        self.assertNotIn('input:add', self.session.choices.values())
        await self.click('⬅️ 返回频道管理')
        await self.click('🔀 频道配对')
        await self.click(f'{SOURCE} → {destination} · 启用')
        await self.click('暂停…')
        await self.click('确认执行')
        self.assertIsNone(self.bot.automatic_target(SOURCE))
        self.assertEqual(self.bot.target_chat_id, TARGET)
        await self.click('⬅️ 返回频道管理')
        self.assertIn('严格一对一 · 暂无启用的配对', self.page.raw_text)
        await self.click('🔀 频道配对')
        await self.click(f'{SOURCE} → {destination} · 暂停')
        await self.click('⬅️ 返回频道管理')
        self.assertIn('默认目标', self.page.raw_text)

    async def test_bot_saves_recognized_pair_names_after_confirmation(self):
        await self.click('📡 频道管理')
        await self.click('🔀 频道配对')
        await self.click('➕ 新增配对')
        destination = TARGET + 1
        resolve = AsyncMock(side_effect=[(SOURCE, '科技快讯'), (destination, '快讯归档')])
        with patch.object(self.bot, 'resolve_channel', resolve):
            await self.reply('@news,@archive')
        self.assertIn('科技快讯', self.page.raw_text)
        self.assertNotIn(SOURCE, self.bot.channel_names)
        await self.click('确认执行')
        await self.click('⬅️ 返回频道管理')
        await self.click('🔀 频道配对')
        self.assertTrue(self.button(f'科技快讯（{SOURCE}） → 快讯归档（{destination}） · 启用'))

    async def test_bot_confirms_disabling_strict_pairs_without_legacy_settings(self):
        bot = self.bot
        bot.target_chat_id = None
        bot.monitor_chat_ids = []
        bot.change_channel_pair('add', SOURCE, TARGET, expected=bot.pairing_revision)
        bot.change_channel_pair('activate', expected=bot.pairing_revision)
        await self.click('📡 频道管理')
        await self.click('🔀 频道配对')
        await self.click('关闭严格一对一…')
        self.assertIn('旧版监听源：未设置', self.page.raw_text)
        self.assertIn('默认目标频道：未设置', self.page.raw_text)
        self.assertIn('关闭后不会自动转发', self.page.raw_text)
        await self.click('取消')
        self.assertTrue(bot.strict_pairs)
        self.assertIn('默认目标：未设置', self.page.raw_text)
        self.assertIn('监听频道：1 个', self.page.raw_text)
        await self.click('🔀 频道配对')
        await self.click('关闭严格一对一…')
        await self.click('确认执行')
        self.assertFalse(bot.strict_pairs)
        self.assertEqual(bot.channel_pairs[SOURCE][:2], (TARGET, True))

    async def test_webui_url_only_appears_beside_guide_in_configured_private_home(self):
        label = '🌐 打开 WebUI'
        panel = self.bot.admin_panel
        self.assertFalse(any(b.text == label for row in self.page.buttons for b in row))
        self.assertNotIn('扫码登录', self.page.raw_text)
        await self.click('⚙️ 系统管理')
        self.assertFalse(any(b.text == label for row in self.page.buttons for b in row))
        await self.click('⬅️ 返回面板')

        panel.webui_url = 'https://203.0.113.10:9443'
        await self.text('/start')
        markup = reply_markup(self.page.buttons)
        home_link, guide_button = markup.rows[0].buttons
        self.assertEqual(home_link.text, label)
        self.assertIsInstance(home_link.type, types.InlineButtonTypeCallback)
        self.assertEqual(guide_button.text, '📖 使用向导')
        self.assertEqual([[b.text for b in row.buttons] for row in markup.rows], [
            [label, '📖 使用向导'],
            ['📥 下载暂存', '📡 频道管理'],
            ['🔄 手动同步', '📦 批量转发'],
            ['📋 任务队列', '📝 转发记录'],
            ['🔗 源帖映射', '⚙️ 系统管理'],
        ])
        self.assertTrue(self.page.raw_text.endswith(
            '🌐 首次使用：点击「🌐 打开 WebUI」获取一次性登录链接，打开后进入「工作台设置」，'
            '按需扫码登录 TDL 转发账号或 Kurigram 用户会话。\n\n'
            '命令用法和扫码说明见「📖 使用向导」。'
        ))
        home = self.page.raw_text
        self.assertEqual(home.count('\n• '), 3)
        await self.click('📖 使用向导')
        guide = self.page.raw_text
        self.assertEqual(guide, app.HELP_MESSAGE_ADMIN)
        for cmd in ('/showto', '/forwardto', '/channelname', '/monitor', '/resync',
                    '/export_range', '/queue', '/tdlstop', '/flog', '/mappings', '/restart'):
            self.assertNotIn(cmd, home)
            self.assertIn(cmd, guide)
        await self.click('⬅️ 返回面板')
        await self.click('🔗 源帖映射')
        self.assertIn('暂无已确认的源帖映射。', self.page.raw_text)
        await self.click('⬅️ 返回面板')
        await self.click('⚙️ 系统管理')
        markup = reply_markup(self.page.buttons)
        self.assertFalse(any(isinstance(b.type, types.InlineButtonTypeUrl) for row in markup.rows for b in row.buttons))
        self.assertEqual(set(self.session.choices.values()), {'ask:restart', 'home'})
        await self.click('⬅️ 返回面板')
        self.assertEqual(self.page.buttons[0][0].text, label)
        self.assertEqual(self.page.buttons[0][1].text, '📖 使用向导')
        self.assertIn('扫码登录', self.page.raw_text)

        for uid, chat in [(UID, -90), (71, 71)]:
            event = await self.text('/start', uid=uid, chat=chat)
            self.assertNotIn('buttons', event.respond.await_args.kwargs)

    async def test_download_uses_current_panel_for_completion(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        await self.click('📥 下载暂存')
        self.assertTrue(self.button('下载记录'))
        await self.click('按原帖链接下载')
        self.assertIsInstance(self.session.prompt.buttons, types.ReplyKeyboardForceReply)
        self.assertIn('请回复要下载的 Telegram 帖子链接', self.session.prompt.raw_text)
        self.assertTrue(self.session.sync_controls_mid)
        self.assertTrue(self.button('⬅️ 取消并返回'))
        source_link = f'https://t.me/c/{SOURCE}/99'
        members = [photo(mid, group=7) for mid in (99, 100)]
        self.client.get_messages.side_effect = lambda _, ids: members if isinstance(ids, list) else members[0]
        await self.reply(source_link)
        self.assertIn('已识别为相册，共 2 个文件', self.page.raw_text)
        await self.click('下载整组（2 项）')
        job = staging.recent(UID)[0].id
        current = self.page.id
        jobs_button = self.button('查看任务队列')
        self.assertTrue(await self.bot.admin_panel.file_download_progress(UID, job, '已完成 1/2 项 · 当前第 2 项\n4 B / 8 B · 50%'))
        self.assertEqual(self.button('查看任务队列'), jobs_button)
        self.assertIn('50%', self.page.raw_text)
        with closing(staging.connect()) as db, db:
            staging.finish(db, job, 'done', '下载完成，已暂存 2 项。')
        self.assertTrue(await self.bot.admin_panel.file_download_ready(UID, job, '下载完成，已暂存 2 项。'))
        self.assertEqual(self.page.id, current)
        self.assertTrue(self.button('暂存文件列表'))
        self.assertFalse(await self.bot.admin_panel.file_download_ready(UID, job, '重复回执'))
        await self.click('下载记录')
        self.assertIn(f'下载 #{job} · 原帖下载 · 已完成', self.page.raw_text)
        await self.click(f'下载 #{job} 详情')
        record = staging.recent(UID)[0]
        self.assertIn(f'下载 #{job} · 已完成', self.page.raw_text)
        self.assertIn(f'原帖链接：{source_link}', self.page.raw_text)
        for label, timestamp in (('提交时间', record.created_at), ('结束时间', record.finished_at)):
            shown = datetime.fromtimestamp(timestamp).astimezone().strftime('%Y-%m-%d %H:%M:%S %z')
            self.assertIn(f'{label}：{shown}', self.page.raw_text)
        await self.click('查看原帖链接')
        self.assertIn(source_link, self.page.raw_text)
        await self.click('返回任务详情')
        await self.click('🔄 重新下载…')
        await self.click('确认重新下载')
        new_job = staging.recent(UID)[0].id
        self.assertNotEqual(new_job, job)
        await self.click('⬅️ 返回队列')
        self.assertTrue(self.button(f'下载 #{new_job} 详情'))
        self.assertNotIn(f'下载 #{job} 详情', [btn.text for row in self.page.buttons for btn in row])

    async def test_download_jobs_show_link_for_records_created_before_timestamps(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        source_link = f'https://t.me/c/{SOURCE}/88?single'
        with closing(sqlite3.connect(root / 'file_staging.sqlite3')) as db, db:
            db.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, owner INTEGER NOT NULL, "
                       "kind TEXT NOT NULL, state TEXT NOT NULL, payload TEXT NOT NULL, result TEXT NOT NULL DEFAULT '', "
                       "ready REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0)")
            db.execute("INSERT INTO jobs(owner,kind,state,payload) VALUES(?,'download','done',?)",
                       (UID, json.dumps({'link': source_link, 'album': False})))
        self.bot.file_staging = FileStaging(self.bot, root, root)
        await self.click('📥 下载暂存')
        await self.click('下载记录')
        await self.click('下载 #1 详情')
        self.assertIn(f'原帖链接：{source_link}', self.page.raw_text)
        self.assertIn('提交时间：未记录', self.page.raw_text)
        self.assertIn('结束时间：未记录', self.page.raw_text)

    async def test_completed_download_disappears_from_open_queue_and_history_is_owner_scoped(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        own = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/98')
        other = staging.enqueue_download(UID + 1, f'https://t.me/c/{SOURCE}/99')
        failed = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/100')
        await self.text('/download tasks')
        self.assertTrue(self.button(f'下载 #{own} 详情'))
        with closing(staging.connect()) as db, db:
            for job in (own, other):
                staging.finish(db, job, 'done', '已完成')
            staging.finish(db, failed, 'failed', '下载失败')
        self.assertTrue(await self.bot.admin_panel.file_download_ready(UID, own, '已完成'))
        labels = {btn.text for row in self.page.buttons for btn in row}
        self.assertNotIn(f'下载 #{own} 详情', labels)
        self.assertIn(f'下载 #{failed} 详情', labels)
        await self.click('下载记录')
        self.assertTrue(self.button(f'下载 #{own} 详情'))
        self.assertNotIn(f'下载 #{other}', self.page.raw_text)
        self.assertNotIn(f'下载 #{failed}', self.page.raw_text)

    async def test_clear_one_download_record_requires_confirmation_and_keeps_files(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        job = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/15')
        file_id = f'{job}-15'
        (root / f'relay-{file_id}').write_bytes(b'file')
        with closing(staging.connect()) as db, db:
            staging.finish(db, job, 'done', '已完成')
            db.execute('INSERT INTO files VALUES(?,?,?)',
                       (file_id, job, json.dumps({'name': 'photo.jpg', 'mime': 'image/jpeg', 'size': 4})))

        await self.click('📥 下载暂存')
        await self.click('下载记录')
        await self.click(f'下载 #{job} 详情')
        await self.click('清理这条记录…')
        self.assertEqual(staging.job(UID, job).state, 'done')
        await self.click('取消')
        self.assertEqual(staging.job(UID, job).state, 'done')
        await self.click('清理这条记录…')
        confirmation = self.button('确认清理')
        await self.click('确认清理')
        self.assertIn('已清理 1 条下载记录', self.page.raw_text)
        self.assertIn('暂无已完成的下载', self.page.raw_text)
        self.assertEqual(staging.completed_job_ids(UID), ())
        self.assertTrue((await self.hit(confirmation)).answer.await_args.kwargs['alert'])
        with staging.open_media(staging.get(file_id)) as media:
            self.assertEqual(media.read(), b'file')

    async def test_clear_all_download_records_uses_confirmed_owner_snapshot(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/15'
        own = [staging.enqueue_download(UID, link) for _ in range(6)]
        late = staging.enqueue_download(UID, link)
        other = staging.enqueue_download(UID + 1, link)
        failed = staging.enqueue_download(UID, link)
        paused = staging.enqueue_download(UID, link)
        with closing(staging.connect()) as db, db:
            for job in [*own, other]:
                staging.finish(db, job, 'done', '已完成')
            staging.finish(db, failed, 'failed', '下载失败')
            staging.finish(db, paused, 'paused', '')
            legacy = db.execute("INSERT INTO jobs(owner,kind,state,payload) VALUES(?,'publish','done','{}')",
                                (UID,)).lastrowid
        self.assertEqual(staging.clear_completed_jobs(UID, (late, other, failed, paused, legacy)), 0)

        await self.click('📥 下载暂存')
        await self.click('下载记录')
        await self.click('下一页')
        await self.click('清理全部记录…')
        self.assertIn('6 条已完成下载记录', self.page.raw_text)
        with closing(staging.connect()) as db, db:
            staging.finish(db, late, 'done', '已完成')
        await self.click('确认清理')
        self.assertIn('已清理 6 条下载记录', self.page.raw_text)
        self.assertTrue(self.button(f'下载 #{late} 详情'))
        self.assertEqual(staging.completed_job_ids(UID), (late,))
        self.assertEqual(staging.completed_job_ids(UID + 1), (other,))
        self.assertEqual(staging.job(UID, failed).state, 'failed')
        self.assertEqual(staging.job(UID, paused).state, 'paused')
        self.assertIn(legacy, [record.id for record in staging.recent(UID)])

    async def test_range_download_matches_name_and_id_and_confirms_album_boundary(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        self.bot.channel_names = {SOURCE: '素材 频道', SOURCE + 1: '素材 频道'}
        posts = [photo(99, group=8), photo(100, group=8), photo(102)]
        self.client.get_messages.side_effect = lambda _, ids: [post for post in posts if post.id in ids]
        await self.text('/download 素材 频道 100-102')
        self.assertIn('找到同名频道', self.page.raw_text)
        await self.click(f'素材 频道（{SOURCE}）')
        self.assertIn('一并下载范围外的相册成员：99', self.page.raw_text)
        self.assertFalse(staging.recent(UID))
        await self.text(f'/download -100{SOURCE} 100-102')
        self.assertIn(f'来源：素材 频道（{SOURCE}）', self.page.raw_text)
        await self.click('确认下载（3 项）')
        task = staging.recent(UID)[0]
        self.assertEqual([item['mid'] for item in task.plan['items']], [99, 100, 102])
        self.assertEqual(task.plan['range'], [100, 102])
        await self.text('/download tasks')
        self.assertIn('消息 ID：100–102（含起止）', self.page.raw_text)

    async def test_download_commands_control_global_and_individual_pause(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        own = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/99')
        other = staging.enqueue_download(90, f'https://t.me/c/{SOURCE}/100')
        await self.text(f'/download pause {other}')
        self.assertIn('找不到这个下载任务', self.page.raw_text)
        await self.text(f'/download pause {own}')
        self.assertEqual(staging.job(UID, own).state, 'paused')
        await self.text('/download pause all')
        self.assertTrue(staging.queue_paused())
        self.assertIn('下载队列已暂停', self.page.raw_text)
        await self.click('▶️ 恢复全部下载')
        self.assertEqual(staging.job(UID, own).state, 'paused')
        await self.text(f'/download restart {own}')
        self.assertIn('将从第 1 项重新下载', self.page.raw_text)
        self.assertEqual(staging.job(UID, own).state, 'paused')
        await self.click('确认重新下载')
        self.assertEqual(staging.job(UID, own).state, 'pending')

    async def test_multi_link_download_deduplicates_albums_and_resumes_across_channels(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        second = SOURCE + 1
        self.bot.channel_names = {SOURCE: '同名频道', second: '同名频道'}
        posts = {SOURCE: [photo(99, group=7), photo(100, group=7)],
                 second: [photo(99, group=7), photo(101, group=7)]}

        def get_messages(peer, *, ids):
            candidates = posts[peer.channel_id]
            if isinstance(ids, int):
                return next((post for post in candidates if post.id == ids), None)
            return [post for post in candidates if post.id in ids]

        self.client.get_messages.side_effect = get_messages
        first = f'https://t.me/c/{SOURCE}/99'
        other_member = f'https://t.me/c/{SOURCE}/100'
        single = f'https://t.me/c/{second}/99?single'
        await self.click('📥 下载暂存')
        await self.click('按原帖链接下载')
        self.assertIn('最多 20 条', self.session.prompt.raw_text)
        await self.reply(f'{first}\n{other_member} {single}\n{single}')
        self.assertIn('已识别 4 条链接，来自 2 个频道。', self.page.raw_text)
        self.assertIn('去重后共 3 个文件，包含 1 组相册。', self.page.raw_text)
        self.assertFalse(staging.recent(UID))
        await self.click('确认下载（3 项）')
        task, = staging.recent(UID)
        self.assertEqual(task.plan['links'], [first, other_member, single, single])
        self.assertEqual([(item['channel'], item['mid']) for item in task.plan['items']],
                         [(SOURCE, 99), (SOURCE, 100), (second, 99)])

        interrupted = asyncio.Event()
        attempts = []

        async def download(url, path, *, on_progress):
            attempts.append(url)
            if url == single.removesuffix('?single') and not interrupted.is_set():
                interrupted.set()
                await asyncio.Future()
            Path(path).write_bytes(b'12345678')

        async def wait_state(state):
            async def poll():
                while staging.job(UID, task.id).state != state:
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(poll(), 5)

        self.bot.tdl.download_media = AsyncMock(side_effect=download)
        staging.start()
        await asyncio.wait_for(interrupted.wait(), 5)
        staging.control(UID, task.id, 'pause')
        await wait_state('paused')
        self.assertEqual(staging.job(UID, task.id).completed, 2)
        staging.control(UID, task.id, 'resume')
        await wait_state('done')
        self.assertEqual(attempts, [first, other_member, single.removesuffix('?single'), single.removesuffix('?single')])
        files, _, total = staging.files()
        self.assertEqual(total, 3)
        self.assertEqual(len({item['id'] for item in files}), 3)
        self.assertEqual(len({item['storage_name'] for item in files}), 3)
        for item in files:
            self.assertEqual(staging.get(item['id']), item)
            with staging.open_media(item) as media:
                self.assertEqual(media.read(), b'12345678')
        staging.set_queue_paused(True)
        repeated = staging.control(UID, task.id, 'restart')
        self.assertEqual(staging.job(UID, repeated).plan, dict(task.plan, refresh_items=True))
        self.assertEqual(staging.files()[2], 3)

    async def test_multi_link_download_flags_invalid_links_without_submitting_valid_ones(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        good = f'https://t.me/c/{SOURCE}/99'
        unavailable = f'https://t.me/c/{SOURCE}/102'
        invalid = 'https://example.com/source'
        self.client.get_messages.side_effect = lambda _, ids: photo(99) if ids == 99 else None
        await self.text(f'/download {good} {invalid} {unavailable}')
        self.assertIn(f'第 2 条：{invalid}', self.page.raw_text)
        self.assertIn(f'第 3 条：{unavailable}', self.page.raw_text)
        self.assertIn('未创建下载任务', self.page.raw_text)
        self.assertTrue(self.button('修改链接'))
        self.assertFalse(staging.recent(UID))
        await self.text('/download ' + ' '.join([good] * 21))
        self.assertIn('每次可提交 1–20 条', self.page.raw_text)
        self.assertFalse(staging.recent(UID))

    async def test_download_shutdown_with_locked_checkpoint_preserves_the_partial(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        self.client.get_messages.return_value = photo(7)
        job = staging.enqueue_download(UID, link, plan=await staging.plan(link=link))
        self.client.get_messages.return_value = [photo(7)]
        started = asyncio.Event()

        async def transfer(url, path, *, on_progress):
            Path(path).write_bytes(b'half')
            started.set()
            await asyncio.Future()

        self.bot.tdl.download_media = AsyncMock(side_effect=transfer)
        staging.start()
        await asyncio.wait_for(started.wait(), 3)
        with closing(staging.connect()) as lock:
            part = staging._work_directory(lock, job) / '.7.part'
            lock.execute('BEGIN IMMEDIATE')
            await asyncio.wait_for(staging.stop(), 3)
        restarted = FileStaging(self.bot, root, root)
        restarted._recover_jobs()
        restarted.control(UID, job, 'pause')
        with self.assertRaisesRegex(ValueError, '已保留'):
            restarted.control(UID, job, 'discard')
        self.assertEqual(part.read_bytes(), b'half')

    async def test_download_worker_recovers_after_sqlite_lock(self):
        root = Path(self.bot.task_queue.journal.path).parent
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        first = staging.enqueue_download(61, 'https://t.me/c/1012345678/1')
        staging.download = AsyncMock(side_effect=ValueError('test download'))
        staging.start()
        lock = staging.connect()
        try:
            lock.execute('BEGIN EXCLUSIVE')
            with self.assertLogs('file_staging', 'WARNING'):
                await asyncio.sleep(0.3)
            self.assertFalse(staging.worker.done())
        finally:
            lock.close()
        second = staging.enqueue_download(61, 'https://t.me/c/1012345678/2')
        async def wait_for_both():
            while any(staging.job(61, job).state != 'failed' for job in (first, second)):
                await asyncio.sleep(0.01)
        try:
            with patch.object(self.bot.admin_panel, 'allowed', return_value=True):
                await asyncio.wait_for(wait_for_both(), 3)
            self.assertEqual(staging.download.await_count, 2)
        finally:
            await staging.stop()

    async def test_download_worker_resumes_when_database_becomes_writable(self):
        from queue_view import unified_queue

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        first = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/1')
        connected = staging.connect
        restored = False
        finished = asyncio.Event()

        def connect(*, timeout=5):
            if restored:
                return connected(timeout=timeout)
            return sqlite3.connect(staging.db_path.as_uri() + '?mode=ro', uri=True, timeout=timeout)

        async def download(job, payload):
            with closing(connected()) as db, db:
                staging.finish(db, job, 'done', '下载完成')
            if job != first:
                finished.set()
            return '下载完成'

        async def wait_for_warning():
            while not staging.storage_warning:
                await asyncio.sleep(0)

        staging.start()
        with (patch.object(staging, 'connect', side_effect=connect),
              patch.object(staging, 'download', side_effect=download) as transfer,
              self.assertLogs('file_staging', 'WARNING')):
            try:
                await asyncio.wait_for(wait_for_warning(), 2)
                self.assertIn('数据盘', unified_queue(self.bot, UID)['download_storage_warning'])
                self.assertFalse(staging.worker.done())
                restored = True
                second = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/2')
                await asyncio.wait_for(finished.wait(), 2)
                self.assertEqual([call.args[0] for call in transfer.await_args_list], [first, second])
                self.assertEqual(staging.storage_warning, '')
            finally:
                await staging.stop()

    async def test_stalled_download_ready_notification_releases_the_worker(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        first = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/1')
        second = staging.enqueue_download(UID + 1, f'https://t.me/c/{SOURCE}/2')
        blocked, delivered = asyncio.Event(), asyncio.Event()

        async def download(job, payload):
            with closing(staging.connect()) as db, db:
                staging.finish(db, job, 'done', '下载完成')
            return '下载完成'

        async def notify(owner, job, result):
            if job == first:
                blocked.set()
                await asyncio.Future()
            delivered.set()
            return True

        panel = self.bot.admin_panel
        with (patch.object(panel, 'allowed', return_value=True),
              patch.object(panel, 'file_download_ready', side_effect=notify),
              patch.object(staging, 'download', side_effect=download),
              patch('file_staging.DOWNLOAD_PANEL_TIMEOUT', 0.1),
              self.assertLogs('file_staging', 'WARNING') as logs):
            staging.start()
            try:
                await asyncio.wait_for(blocked.wait(), 2)
                self.assertEqual(staging.job(UID, first).state, 'done')
                self.assertEqual(staging.job(UID + 1, second).state, 'pending')
                await asyncio.wait_for(delivered.wait(), 2)
                self.assertEqual(staging.job(UID + 1, second).state, 'done')
            finally:
                await staging.stop()
        self.assertIn(f'文件任务 {first} 的 Bot 通知未送达', logs.output[0])

    async def test_download_resume_preserves_telegram_wait_and_retry_count(self):
        root = Path(self.bot.task_queue.journal.path).parent
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        job = staging.enqueue_download(UID, 'https://t.me/c/1012345678/1')
        ready = time() + 900
        with closing(staging.connect()) as db, db:
            db.execute("UPDATE jobs SET ready=?,attempts=2,result='limited' WHERE id=?", (ready, job))
        staging.control(UID, job, 'pause')
        staging.control(UID, job, 'resume')
        with closing(staging.connect()) as db:
            self.assertEqual(db.execute('SELECT ready,attempts FROM jobs WHERE id=?', (job,)).fetchone(), (ready, 2))
        self.assertEqual(staging._claim_download(), (None, ready))
        staging.control(UID, job, 'pause')
        staging.control(UID, job, 'restart')
        self.assertEqual(staging._claim_download(), (None, ready))

    async def test_download_worker_keeps_checkpoints_across_pause_and_restart(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        members = [photo(mid, group=7) for mid in (99, 100)]
        self.client.get_messages.side_effect = lambda _, ids: members if isinstance(ids, list) else members[0]
        link = f'https://t.me/c/{SOURCE}/99'
        plan = await staging.plan(link=link)
        job = staging.enqueue_download(UID, link, plan=plan)
        second_started = asyncio.Event()
        calls = []

        async def download(url, path, *, on_progress):
            mid = int(url.rsplit('/', 1)[1])
            calls.append(mid)
            if mid == 100 and not second_started.is_set():
                Path(path).write_bytes(b'partial')
                second_started.set()
                await asyncio.Future()
            Path(path).write_bytes(b'12345678')

        async def wait_for_state(service, state, task_id=job):
            async def poll():
                while service.job(UID, task_id).state != state:
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(poll(), 3)

        self.bot.tdl.download_media = AsyncMock(side_effect=download)
        staging.start()
        await asyncio.wait_for(second_started.wait(), 3)
        self.assertEqual(staging.control(UID, job, 'pause'), 'pausing')
        await wait_for_state(staging, 'paused')
        self.assertEqual(staging.job(UID, job).completed, 1)
        self.assertEqual(staging.files()[2], 0)
        staging.set_queue_paused(True)
        await staging.stop()
        restarted = self.bot.file_staging = FileStaging(self.bot, root, root)
        self.assertTrue(restarted.queue_paused())
        self.assertEqual(restarted.job(UID, job).state, 'paused')
        restarted.start()
        restarted.control(UID, job, 'resume')
        self.assertEqual(restarted.job(UID, job).state, 'pending')
        restarted.set_queue_paused(False)
        await wait_for_state(restarted, 'done')
        self.assertEqual(calls, [99, 100, 100])
        self.assertEqual(restarted.files()[2], 2)
        active = asyncio.Event()

        async def running_again(*args, **kwargs):
            active.set()
            await asyncio.Future()

        self.bot.tdl.download_media = AsyncMock(side_effect=running_again)
        restarted.set_queue_paused(True)
        new_job = restarted.control(UID, job, 'restart')
        self.assertNotEqual(new_job, job)
        restarted.set_queue_paused(False)
        await asyncio.wait_for(active.wait(), 3)
        restarted.set_queue_paused(True)
        await wait_for_state(restarted, 'pending', new_job)
        self.assertEqual(restarted.files()[2], 2)

    async def test_redownload_refreshes_replaced_attachment_for_the_original_message(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/99'
        post = photo(99, group=7)
        old_plan = dict(link=link, channel=SOURCE, title='素材库',
                        items=[dict(mid=99, group=7, name='旧.pdf', mime='application/pdf', expected=3)])
        original = staging.enqueue_download(UID, link, plan=old_plan)
        with closing(staging.connect()) as db, db:
            staging.finish(db, original, 'done', '下载完成')
        post.media = types.MessageMediaDocument(document=types.Document(
            id=100, access_hash=1, file_reference=b'ref', date=datetime.now(timezone.utc),
            mime_type='text/plain', size=4, dc_id=2,
            attributes=[types.DocumentAttributeFilename(file_name='新.txt')]))
        self.client.get_messages.return_value = [post]

        async def transfer(url, path, *, on_progress):
            self.assertEqual(url, link)
            Path(path).write_bytes(b'four')

        job = staging.control(UID, original, 'restart')
        with patch.object(self.bot.tdl, 'download_media', side_effect=transfer) as download:
            await staging.download(job, staging.job(UID, job).plan)
            download.assert_awaited_once()
            self.assertEqual(self.client.get_messages.await_args.kwargs['ids'], [99])
            record = staging.files()[0][0]
            self.assertEqual((record['name'], record['mime'], record['size']), ('素材库_99_新.txt', 'text/plain', 4))
            self.assertEqual(staging.job(UID, original).plan, old_plan)

            for state in ('paused', 'failed'):
                with self.subTest(state=state):
                    retry = staging.enqueue_download(UID, link, plan=old_plan)
                    old_name = staged_name('素材库', '旧.pdf', 99)
                    part = dict(id=f'{retry}-99', storage_name=old_name, size=3)
                    with closing(staging.connect()) as db, db:
                        working = staging._work_directory(db, retry)
                        working.mkdir()
                        (working / old_name).write_bytes(b'old')
                        db.execute('INSERT INTO download_parts VALUES(?,?,?)', (retry, 99, json.dumps(part)))
                        staging.finish(db, retry, state, '')
                    self.assertEqual(staging.control(UID, retry, 'restart'), retry)
                    await staging.download(retry, staging.job(UID, retry).plan)
                    refreshed = staging.get(part['id'])
                    self.assertEqual((refreshed['name'], refreshed['mime'], refreshed['size']),
                                     ('素材库_99_新.txt', 'text/plain', 4))
                    self.assertFalse((root / f'relay-job-{retry}' / old_name).exists())

            download.reset_mock()
            next_job = staging.control(UID, original, 'restart')
            post.grouped_id = 8
            with self.assertRaisesRegex(ValueError, '相册归属已变化'):
                await staging.download(next_job, staging.job(UID, next_job).plan)
            download.assert_not_awaited()

    async def test_download_directory_conflict_logs_both_paths_and_preserves_contents(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        job = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/99', album=False)
        with closing(staging.connect()) as db:
            working = staging._work_directory(db, job)
        destination = root / f'relay-job-{job}'
        for path in (working, destination):
            path.mkdir()
            (path / 'keep').write_text(path.name, encoding='utf-8')
        with self.assertLogs('file_staging', 'WARNING') as logs, self.assertRaisesRegex(OSError, '目录冲突'):
            await staging.download(job, {'items': []})
        for path in (working, destination):
            self.assertIn(str(path), logs.output[0])
            self.assertEqual((path / 'keep').read_text('utf-8'), path.name)

    async def test_only_checkpointed_destination_is_recovered_after_download_rename(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        item = dict(mid=7, group=None, name='clip.mp4', mime='video/mp4', expected=4)
        plan = dict(link=link, channel=SOURCE, title='素材', items=[item])
        name = staged_name('素材', item['name'], 7)
        with patch.object(self.bot.tdl, 'download_media', new_callable=AsyncMock) as transfer:
            job = staging.enqueue_download(UID, link, plan=plan)
            destination = root / f'relay-job-{job}'
            destination.mkdir()
            existing = destination / name
            existing.write_bytes(b'host file')
            with self.assertRaisesRegex(ValueError, '目录与任务记录不匹配'):
                await staging.download(job, plan)
            self.assertEqual(existing.read_bytes(), b'host file')
            with closing(staging.connect()) as db:
                self.assertFalse(staging._work_directory(db, job).exists())

            job = staging.enqueue_download(UID, link, plan=plan)
            destination = root / f'relay-job-{job}'
            destination.mkdir()
            (destination / name).write_bytes(b'data')
            record = dict(id=f'{job}-7', name=name, storage_name=name, mime='video/mp4', size=4, link=link)
            with closing(staging.connect()) as db, db:
                db.execute('INSERT INTO download_parts VALUES(?,?,?)', (job, 7, json.dumps(record)))
            await staging.download(job, plan)
            self.assertEqual(staging.job(UID, job).state, 'done')
            self.assertEqual(staging.get(record['id']), record)
            self.assertEqual((destination / name).read_bytes(), b'data')
            transfer.assert_not_awaited()

    async def test_new_download_never_adopts_an_old_same_numbered_work_directory(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        item = dict(mid=7, group=None, name='照片.jpg', mime='image/jpeg', expected=8)
        self.client.get_messages.return_value = [photo(7)]
        plan = dict(link=link, channel=SOURCE, title='素材', items=[item])
        job = staging.enqueue_download(UID, link, plan=plan)
        name = staged_name('素材', item['name'], 7)
        reused_mount = root / f'.relay-job-{job}.work'
        reused_mount.mkdir()
        old_file = reused_mount / name
        old_file.write_bytes(b'old bytes')

        async def transfer(url, path, *, on_progress):
            Path(path).write_bytes(b'new-data')

        # A fresh worker uses the directory identity persisted with the new job.
        reopened = FileStaging(self.bot, root, root)
        with patch.object(self.bot.tdl, 'download_media', side_effect=transfer):
            await reopened.download(job, plan)
        self.assertEqual(old_file.read_bytes(), b'old bytes')
        self.assertEqual((root / f'relay-job-{job}' / name).read_bytes(), b'new-data')
        self.assertEqual(reopened.job(UID, job).state, 'done')

    async def test_download_only_removes_owned_partials_even_when_they_exceed_the_plan(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        original = photo(7)
        replacement = photo(7, media_id=8)
        replacement.media.photo.sizes[0].size = 12
        self.client.get_messages.return_value = original
        plan = await staging.plan(link=link)

        async def transfer(url, path, *, on_progress):
            self.client.get_messages.return_value = [replacement]
            Path(path).write_bytes(b'abcdefghijkl')

        self.bot.tdl.download_media = AsyncMock(side_effect=transfer)
        for action in ('restart', 'discard'):
            with self.subTest(action=action):
                self.client.get_messages.return_value = [original]
                job = staging.enqueue_download(UID, link, plan=plan)
                with self.assertRaisesRegex(ValueError, '下载文件不完整'):
                    await staging.download(job, plan)
                with closing(staging.connect()) as db, db:
                    part = staging._work_directory(db, job) / '.7.part'
                    staging.finish(db, job, 'failed', '下载文件不完整')
                self.assertEqual(part.stat().st_size, 12)
                self.assertEqual(staging.job(UID, job).completed, 0)
                staging = FileStaging(self.bot, root, root)
                staging.control(UID, job, action)
                self.assertFalse(part.exists())
                if action == 'restart':
                    await staging.download(job, staging.job(UID, job).plan)
                    record = staging.get(f'{job}-7')
                    self.assertEqual((record['size'], record['media_key']), (12, 'photo:8:False'))

    async def test_download_preserves_unregistered_partial_on_resume_restart_and_discard(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        self.client.get_messages.return_value = photo(7)
        plan = await staging.plan(link=link)
        job = staging.enqueue_download(UID, link, plan=plan)
        staging.control(UID, job, 'pause')
        with closing(staging.connect()) as db:
            working = staging._work_directory(db, job)
        working.mkdir()
        foreign = working / '.7.part'
        foreign.write_bytes(b'host')
        for action in ('discard', 'restart'):
            with self.assertRaisesRegex(ValueError, r'\.7\.part.*已保留'):
                staging.control(UID, job, action)
        staging.control(UID, job, 'resume')
        self.client.get_messages.return_value = [photo(7)]
        with patch.object(self.bot.tdl, 'download_media', new_callable=AsyncMock) as transfer:
            with self.assertRaisesRegex(ValueError, r'\.7\.part.*已保留'):
                await staging.download(job, staging.job(UID, job).plan)
            transfer.assert_not_awaited()
        self.assertEqual(foreign.read_bytes(), b'host')
        staging.control(UID, job, 'pause')
        foreign.rename(root / 'kept')
        self.assertEqual(staging.control(UID, job, 'restart'), job)
        self.assertEqual((root / 'kept').read_bytes(), b'host')

    async def test_discard_failed_download_cleans_checkpoints_after_bot_and_web_confirmation(self):
        from console_http import Console

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        plan = dict(link=link, channel=SOURCE, title='素材',
                    items=[dict(mid=mid, group=1, name='照片.jpg', mime='image/jpeg', expected=8)
                           for mid in (7, 8)])
        self.client.get_messages.return_value = [photo(7, group=1), photo(8, group=1)]

        async def transfer(url, path, *, on_progress):
            Path(path).write_bytes(b'fullsize' if url.endswith('/7') else b'ab')

        async def failed_job():
            job = staging.enqueue_download(UID, link, plan=plan)
            with (patch.object(self.bot.tdl, 'download_media', side_effect=transfer),
                  self.assertRaisesRegex(ValueError, '下载文件不完整')):
                await staging.download(job, plan)
            with closing(staging.connect()) as db, db:
                staging.finish(db, job, 'failed', '下载文件不完整')
            with closing(staging.connect()) as db:
                working = staging._work_directory(db, job)
            self.assertEqual(sorted(path.stat().st_size for path in working.iterdir()), [2, 8])
            self.assertEqual(staging.job(UID, job).completed, 1)
            return job, working

        bot_job, bot_files = await failed_job()
        await self.text('/download tasks')
        await self.click(f'下载 #{bot_job} 详情')
        await self.click('放弃任务并清理…')
        self.assertTrue(bot_files.is_dir())
        await self.click('确认放弃并清理')
        self.assertFalse(bot_files.exists())

        web_job, web_files = await failed_job()
        console = Console(self.bot, app, root)
        payload = dict(action='discard', id=web_job)
        with self.assertRaisesRegex(ValueError, '请确认'):
            await console.command('download-control', payload, owner=UID)
        self.assertTrue(web_files.is_dir())
        foreign = web_files / 'host-note.txt'
        foreign.write_bytes(b'keep')
        for action in ('discard', 'restart'):
            with self.assertRaisesRegex(ValueError, '已保留'):
                staging.control(UID, web_job, action)
            self.assertEqual(foreign.read_bytes(), b'keep')
            self.assertEqual(sorted(path.stat().st_size for path in web_files.iterdir()), [2, 4, 8])
            self.assertEqual(staging.job(UID, web_job).completed, 1)
        foreign.unlink()
        # A matching planned name and byte count are not a download checkpoint.
        unregistered = web_files / staged_name('素材', '照片.jpg', 8)
        unregistered.write_bytes(b'new data')
        for action in ('discard', 'restart'):
            with self.assertRaisesRegex(ValueError, '已保留'):
                staging.control(UID, web_job, action)
        with self.assertRaisesRegex(ValueError, '未登记的同名文件'):
            await staging.download(web_job, plan)
        self.assertEqual(unregistered.read_bytes(), b'new data')
        unregistered.unlink()
        unexpected = root / f'relay-job-{web_job}'
        unexpected.mkdir()
        (unexpected / 'keep').write_bytes(b'external')
        with self.assertRaisesRegex(ValueError, '目录与任务记录不匹配'):
            await console.command('download-control', dict(payload, confirmed=True), owner=UID)
        self.assertEqual((unexpected / 'keep').read_bytes(), b'external')
        self.assertTrue(web_files.is_dir())
        (unexpected / 'keep').unlink()
        unexpected.rmdir()
        self.assertEqual(await console.command('download-control', dict(payload, confirmed=True), owner=UID),
                         {'id': web_job, 'state': 'discarded'})
        self.assertFalse(web_files.exists())
        with closing(staging.connect()) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM download_parts').fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT count(*) FROM jobs').fetchone()[0], 0)

    async def test_file_cleanup_preserves_replaced_files_including_during_recovery(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/7'
        self.client.get_messages.side_effect = lambda _, ids: [photo(7)] if isinstance(ids, list) else photo(7)

        async def transfer(url, path, *, on_progress):
            Path(path).write_bytes(b'original')

        job = staging.enqueue_download(UID, link)
        with patch.object(self.bot.tdl, 'download_media', side_effect=transfer):
            await staging.download(job, staging.job(UID, job).plan)
        record, = staging.files()[0]
        path = staging.media_path(record)
        updated = root / 'new'
        updated.write_bytes(b'replaced')
        updated.replace(path)
        with self.assertRaisesRegex(OSError, '暂存文件已变化'):
            staging.open_media(record)
        with self.assertLogs('file_staging', 'WARNING'):
            self.assertEqual(staging.clean([record['id']]), ([], 0, 1))
        self.assertEqual(path.read_bytes(), b'replaced')
        self.assertEqual(staging.get(record['id']), record)

        # Legacy catalogs only have a size. An unfinished cleanup must recheck it too.
        legacy = root / 'relay-99-1'
        legacy.write_bytes(b'changed size')
        with closing(staging.connect()) as db, db:
            db.execute("INSERT INTO files VALUES('99-1',99,?)", (json.dumps({'size': 4}),))
            db.execute("INSERT INTO file_cleanup VALUES('99-1')")
        with self.assertLogs('file_staging', 'WARNING'):
            self.assertEqual(FileStaging(self.bot, root, root)._finish_cleanups(), ([], 1))
        self.assertEqual(legacy.read_bytes(), b'changed size')
        self.assertIsNotNone(staging.get('99-1'))

    async def test_file_cleanup_keeps_file_until_intent_is_saved_and_recovers_after_unlink(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = FileStaging(self.bot, root, root)
        file_id = '1-7'
        media = root / f'relay-{file_id}'
        media.write_bytes(b'fixture')
        with closing(staging.connect()) as db, db:
            db.execute('INSERT INTO files VALUES(?,?,?)', (file_id, 1, json.dumps({'size': 7})))

        with closing(staging.connect(timeout=0)) as lock:
            lock.execute('BEGIN IMMEDIATE')
            with self.assertRaisesRegex(sqlite3.OperationalError, 'locked'):
                staging.clean({file_id})
            self.assertTrue(media.is_file())
            self.assertIsNotNone(staging.get(file_id))
            lock.rollback()
            unlink = Path.unlink

            def unlink_then_lock(path, *args, **kwargs):
                unlink(path, *args, **kwargs)
                if path == media:
                    lock.execute('BEGIN IMMEDIATE')

            with patch.object(Path, 'unlink', unlink_then_lock):
                with self.assertRaisesRegex(sqlite3.OperationalError, 'locked'):
                    staging.clean({file_id})
            self.assertFalse(media.exists())
            self.assertIsNone(staging.get(file_id))
            self.assertEqual(staging.files()[2], 0)
            lock.rollback()

        restarted = FileStaging(self.bot, root, root)
        restarted.start()
        try:
            await asyncio.sleep(0)
            with closing(restarted.connect()) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM file_cleanup').fetchone()[0], 0)
                self.assertEqual(db.execute('SELECT count(*) FROM files').fetchone()[0], 0)
        finally:
            await restarted.stop()

    async def test_protected_album_download_preserves_filenames_and_channel_prefix(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        posts = [photo(mid, group=123) for mid in (99, 100, 101)]
        for post in posts:
            post.noforwards = True
        for post in (posts[0], posts[2]):
            post.media = types.MessageMediaDocument(document=types.Document(
                id=post.id, access_hash=1, file_reference=b'ref', date=datetime.now(timezone.utc), mime_type='video/mp4', size=8, dc_id=2,
                attributes=[types.DocumentAttributeFilename(file_name='原始 片段.mp4')]))
        self.client.get_entity.return_value = NS(noforwards=True, title='素材库/归档')
        self.client.get_messages.side_effect = lambda peer, *, ids: posts if isinstance(ids, list) else posts[0]

        snapshots = []

        async def write_media(link, path, *, on_progress):
            on_progress('\x1b[34mchannel:99 → file\x1b[0m … [4 B in 1s; 4 B/s]')
            snapshots.append(staging.progress[job])
            Path(path).write_bytes(b'12345678')

        download = self.bot.tdl.download_media = AsyncMock(side_effect=write_media)
        link = f'https://t.me/c/{SOURCE}/99'
        job = staging.enqueue_download(UID, link, album=True)
        await staging.download(job, {'link': link, 'album': True})
        self.assertEqual([call.args[0] for call in download.await_args_list],
                         [link, f'https://t.me/c/{SOURCE}/100', f'https://t.me/c/{SOURCE}/101'])
        self.client.get_entity.assert_awaited_once()
        items, _, count = staging.files()
        self.assertEqual(count, 3)
        self.assertEqual({item['name'] for item in items},
                         {'素材库_归档_99_原始 片段.mp4', '素材库_归档_100_照片.jpg', '素材库_归档_101_原始 片段.mp4'})
        folder = root / f'relay-job-{job}'
        self.assertEqual({path.name for path in folder.iterdir()}, {item['name'] for item in items})
        for item in items:
            with staging.open_media(staging.get(item['id'])) as media:
                self.assertEqual(media.read(), b'12345678')
        self.assertEqual(staging.recent(UID)[0].state, 'done')
        self.assertIn('已完成 0/3 项', snapshots[0])
        self.assertIn('4 B / 8 B · 50%', snapshots[0])
        self.assertIn('已完成 2/3 项', snapshots[2])
        removed, skipped, failed = staging.clean({item['id'] for item in items})
        self.assertEqual((len(removed), skipped, failed), (3, 0, 0))
        self.assertFalse(folder.exists())

    async def test_file_cleanup_keeps_unselected_downloads(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        with closing(staging.connect()) as db, db:
            for mid in (1, 2):
                file_id = f'1-{mid}'
                (root / f'relay-{file_id}').write_bytes(b'file')
                db.execute('INSERT INTO files VALUES(?,1,?)',
                           (file_id, json.dumps({'name': f'{mid}.jpg', 'mime': 'image/jpeg', 'size': 4})))
        await self.click('📥 下载暂存')
        await self.click('暂存文件列表')
        await self.click('⬜ 1. 1.jpg')
        await self.click('删除所选')
        self.assertIn('将删除 1 项', self.page.raw_text)
        await self.click('确认删除')
        self.assertIsNone(staging.get('1-1'))
        self.assertFalse((root / 'relay-1-1').exists())
        self.assertIsNotNone(staging.get('1-2'))
        self.assertTrue((root / 'relay-1-2').is_file())

    async def test_staging_start_retires_legacy_publications_without_replaying(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        with closing(staging.connect()) as db, db:
            db.executemany("INSERT INTO jobs(owner,kind,state,payload) VALUES(?,?,?,'{}')",
                           [(UID, kind, state) for kind, state in [
                               ('publish', 'pending'), ('publish', 'working'), ('publish', 'sending'),
                               ('publish', 'done'), ('download', 'working')]])
        staging.set_queue_paused(True)
        staging.start()
        try:
            await asyncio.sleep(0)
            jobs = [(job.kind, job.state) for job in reversed(staging.recent(UID))]
            self.assertEqual(jobs, [('publish', 'failed'), ('publish', 'failed'), ('publish', 'review'),
                                    ('publish', 'done'), ('download', 'pending')])
        finally:
            await staging.stop()

    async def test_webui_link_is_issued_only_from_admin_private_current_panel(self):
        panel = self.bot.admin_panel
        panel.webui_url = 'https://203.0.113.10:9443'
        await self.text('/start')
        root = self.page.id
        key = self.button('🌐 打开 WebUI')
        sessions = WebSessions()
        with patch('admin_panel.SESSIONS', sessions):
            for kwargs in (dict(uid=71, chat=71), dict(chat=-90), dict(mid=root + 100)):
                event = await self.hit(key, **kwargs)
                event.respond.assert_not_awaited()
            self.assertFalse(sessions.links)
            event = await self.click('🌐 打开 WebUI')
            event.respond.assert_awaited_once()
            url = event.respond.await_args.kwargs['buttons'][0][0].type.url
            self.assertTrue(url.startswith(panel.webui_url + '/#login='))
            code = url.split('#login=')[1]
            self.assertEqual(self.page.id, root)
            self.assertEqual(self.button('🌐 打开 WebUI'), key)
            self.assertTrue(sessions.redeem(code, panel.allowed)[0])
            self.assertEqual(sessions.redeem(code, panel.allowed), (None, None))

    async def test_home_pages_refresh_back_and_context(self):
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])
        self.assertEqual(len(self.page.buttons), 5)
        for label, expected in [('📡 频道管理', f'默认目标：{TARGET}\n监听频道：1 个\n自动转发：使用默认目标'),
                                ('📋 任务队列', '队列为空'), ('📝 转发记录', '暂无转发'),
                                ('🔗 源帖映射', '暂无已确认的源帖映射。'),
                                ('📖 使用向导', '第一次用，先转发一条试试'), ('⚙️ 系统管理', '系统管理')]:
            with self.subTest(page=label):
                if label == '📝 转发记录':
                    self.bot.forward_log.get_all.return_value = []
                await self.click(label)
                self.assertIn(expected, self.page.raw_text)
                if label not in ('⚙️ 系统管理', '📖 使用向导'):
                    await self.click('🔄 刷新')
                    self.assertIn(expected, self.page.raw_text)
                await self.click('⬅️ 返回面板')
        self.client.send_message.assert_awaited_once()  # navigation edits the startup panel
        group = await self.text('/start', chat=-90)
        self.assertNotIn('buttons', group.respond.await_args.kwargs)
        user = await self.text('/start', uid=71, chat=71)
        self.assertNotIn('buttons', user.respond.await_args.kwargs)
        await self.text('/help')
        self.assertEqual(self.page.raw_text, app.HELP_MESSAGE_ADMIN)
        self.assertIn('TDL 账号用于自动复制、编辑同步和下载。', self.page.raw_text)
        self.assertIn('Kurigram 用户会话默认监听新帖和编辑，也可用于手动转发和人工核对。', self.page.raw_text)
        self.assertIn('文件暂存区 → 下载记录', self.page.raw_text)
        self.assertIn('9. 处理队列和限流', self.page.raw_text)
        self.assertLessEqual(len(self.page.raw_text.encode('utf-16-le')) // 2, 4000)
        await self.click('⬅️ 返回面板')

    async def test_channel_management_refreshes_when_configuration_changes(self):
        self.bot.target_chat_id = None
        self.bot.monitor_chat_ids = []
        await self.click('📡 频道管理')
        self.assertIn('默认目标：未设置\n监听频道：未设置', self.page.raw_text)
        self.bot.target_chat_id = TARGET
        self.bot.monitor_chat_ids = [SOURCE]
        self.bot.channel_names[TARGET] = '归档频道'
        await self.click('🔄 刷新')
        self.assertIn(f'默认目标：归档频道（{TARGET}）\n监听频道：1 个', self.page.raw_text)
        self.assertTrue(self.button('✏️ 更换默认目标'))

    async def test_system_management_displays_versions_and_recovers_after_lookup_failure(self):
        self.fetch_latest_version.side_effect = [OSError('offline'), '1.10.0']
        await self.click('⚙️ 系统管理')
        self.assertIn(f'当前版本：{versions.VERSION}', self.page.raw_text)
        self.assertIn('最新版本：暂时无法获取', self.page.raw_text)
        self.assertTrue(self.button('🔄 重启机器人…'))
        await self.click('⬅️ 返回面板')
        await self.click('⚙️ 系统管理')
        self.fetch_latest_version.assert_called_once()

        self.bot.admin_panel._version_expires = 0
        await self.click('⬅️ 返回面板')
        await self.click('⚙️ 系统管理')
        self.assertIn('最新版本：1.10.0', self.page.raw_text)
        await self.click('⬅️ 返回面板')
        await self.click('⚙️ 系统管理')
        self.assertEqual(self.fetch_latest_version.call_count, 2)

    def test_registry_lookup_selects_the_highest_stable_numeric_tag(self):
        replies = [
            BytesIO(b'{"token":"anonymous"}'),
            BytesIO(b'{"tags":["latest","1.2.4","1.10.0","1.2.3","2.0.0-rc1",null]}'),
        ]
        replies[1].headers = {}
        with patch.object(versions, 'urlopen', side_effect=replies) as open_url:
            self.assertEqual(versions.fetch_latest_image_version(), '1.10.0')
        self.assertEqual(open_url.call_args.args[0].get_header('Authorization'), 'Bearer anonymous')

    def test_registry_lookup_follows_pagination_and_rejects_incomplete_results(self):
        def first_page(next_link):
            page = BytesIO(b'{"tags":["latest","1.1.9"]}')
            page.headers = {'Link': f'<{next_link}>; rel="next"'}
            return page

        second = BytesIO(b'{"tags":["1.1.14","2.0.0-rc1"]}')
        second.headers = {}
        with patch.object(versions, '_anonymous_token', return_value='anonymous'):
            with patch.object(versions, 'urlopen', side_effect=[first_page('?last=1.1.9'), second]) as fetch:
                self.assertEqual(versions.fetch_latest_image_version(), '1.1.14')
                requests = [call.args[0] for call in fetch.call_args_list]
                self.assertEqual([req.full_url for req in requests],
                                 [versions.TAGS_URL, versions.TAGS_URL + '?last=1.1.9'])
                self.assertEqual([req.get_header('Authorization') for req in requests], ['Bearer anonymous'] * 2)

            with patch.object(versions, 'urlopen', side_effect=[first_page('?last=1.1.9'), TimeoutError]):
                with self.assertRaises(TimeoutError):
                    versions.fetch_latest_image_version()
            with patch.object(versions, 'urlopen', return_value=first_page(versions.TAGS_URL)) as fetch:
                with self.assertRaisesRegex(ValueError, '分页链接重复'):
                    versions.fetch_latest_image_version()
                fetch.assert_called_once()
            with patch.object(versions, 'urlopen', return_value=first_page('https://example.com/tags')) as fetch:
                with self.assertRaisesRegex(ValueError, '分页链接无效'):
                    versions.fetch_latest_image_version()
                fetch.assert_called_once()

    async def test_system_update_requires_private_confirmation_and_empty_queues(self):
        self.enterContext(patch.object(admin_panel, 'VERSION', '1.0.0'))
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        panel = self.bot.admin_panel
        panel.update_root = root
        request = root / update_bridge.REQUEST
        digest = 'sha256:' + 'b' * 64
        lookup = self.enterContext(patch.object(admin_panel, 'fetch_image_digest', return_value=digest))
        queue = self.enterContext(patch.object(self.bot.task_queue, 'get_queue_status'))
        self.bot.file_staging = Mock()
        self.bot.file_staging.stop = AsyncMock()
        self.bot.file_staging.has_pending.return_value = False

        await self.click('⚙️ 系统管理')
        self.assertIn('宿主机更新服务未配置', self.page.raw_text)
        await self.click('⬅️ 返回面板')
        request.parent.mkdir()

        async def confirmation():
            await self.click('⚙️ 系统管理')
            await self.click('⬆️ 更新到 1.10.0')
            self.assertIn('1.0.0 → 1.10.0', self.page.raw_text)
            self.assertFalse(request.exists())

        await confirmation()
        code = self.button('确认执行')
        await self.hit(code, uid=71, chat=71)
        await self.hit(code, chat=-90)
        self.assertFalse(request.exists())
        await self.click('⬅️ 取消并返回')
        self.assertFalse(request.exists())

        await confirmation()
        queue.return_value = dict(queue_size=1, current_task=None)
        await self.click('确认执行')
        self.assertIn('转发队列有任务', self.page.raw_text)
        self.assertFalse(request.exists())
        await self.click('⬅️ 返回面板')

        await confirmation()
        queue.return_value = dict(queue_size=0, current_task=None)
        self.bot.file_staging.has_pending.return_value = True
        await self.click('确认执行')
        self.assertIn('有未完成的文件任务', self.page.raw_text)
        self.assertFalse(request.exists())
        await self.click('⬅️ 返回面板')

        await confirmation()
        self.bot.file_staging.has_pending.return_value = False
        await self.click('确认执行')
        self.assertIn('已受理', self.page.raw_text)
        payload = json.loads(request.read_text('utf-8'))
        self.assertEqual((payload['owner'], payload['version'], payload['digest']), (UID, '1.10.0', digest))
        self.assertEqual(lookup.call_count, 4)
        await self.click('⬅️ 返回面板')
        await self.click('⚙️ 系统管理')
        self.assertIn('宿主机正在处理', self.page.raw_text)
        with self.assertRaises(StopIteration):
            self.button('⬆️ 更新到 1.10.0')

    def test_registry_digest_uses_the_specific_version_and_checks_the_header(self):
        digest = 'sha256:' + 'd' * 64
        for header, expected in ((digest, digest), ('unverified', None)):
            with self.subTest(header=header):
                response = BytesIO()
                response.headers = {'Docker-Content-Digest': header}
                with patch.object(versions, 'urlopen', side_effect=[BytesIO(b'{"token":"anonymous"}'), response]) as url:
                    self.assertEqual(versions.fetch_image_digest('1.10.0'), expected)
                request = url.call_args.args[0]
                self.assertEqual(request.get_method(), 'HEAD')
                self.assertTrue(request.full_url.endswith('/manifests/1.10.0'))

    async def test_start_sends_new_home_and_navigation_edits_it_in_place(self):
        root = self.page
        await self.click('⚙️ 系统管理')
        self.client.edit_message.reset_mock()
        first = await self.text('/start')
        first_panel = self.page
        await self.new(first)
        second = await self.text('/start')
        self.assertGreater(first_panel.id, root.id)
        self.assertGreater(self.page.id, first_panel.id)
        self.assertEqual(list(self.messages), [self.page.id])
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])
        first.respond.assert_awaited_once()
        second.respond.assert_awaited_once()
        self.client.edit_message.assert_not_awaited()
        self.client.send_message.assert_awaited_once()
        current = self.page
        await self.click('📖 使用向导')
        self.assertIs(self.page, current)
        self.assertEqual(self.page.raw_text, app.HELP_MESSAGE_ADMIN)
        self.assertEqual(self.client.edit_message.await_args.args[:2], (UID, current.id))

    async def test_start_disables_old_buttons_when_deletion_is_rejected(self):
        old = self.page
        old_button = self.button('📡 频道管理')
        with patch.object(self.client.delete_messages, 'side_effect', app.errors.MessageDeleteForbidden(None)):
            with self.assertLogs('admin_panel', 'WARNING'):
                event = await self.text('/start')
        event.respond.assert_awaited_once()
        self.assertNotEqual(self.session.mid, old.id)
        self.assertIsNone(old.buttons)
        self.assertEqual(old.raw_text, '此面板已关闭，请使用最新的管理面板。')
        stale = await self.hit(old_button, mid=old.id, message=old)
        self.assertIn('此面板已失效', stale.answer.await_args.args[0])
        await self.click('📡 频道管理')

    async def test_start_send_failure_preserves_panel_or_active_input(self):
        for waiting in (False, True):
            if waiting:
                await self.click('🔄 手动同步')
            previous = self.session
            original_ids = set(self.messages)
            send = self.send

            def fail_panel(chat, text, **options):
                if text.startswith(app.START_MESSAGE_ADMIN):
                    raise ConnectionError('new panel unavailable')
                return send(chat, text, **options)

            self.client.delete_messages.reset_mock()
            with patch.object(self, 'send', side_effect=fail_panel):
                with self.assertLogs(app.logger, 'ERROR'):
                    event = await self.text('/start', reply=previous.prompt_id or None)
            self.assertIs(self.session, previous)
            self.assertTrue(original_ids.issubset(self.messages))
            self.client.delete_messages.assert_not_awaited()
            self.assertEqual(event.respond.await_count, 2)
            self.assertEqual(event.respond.await_args.args[0], '暂时无法打开管理面板，请稍后发送 /start 重试。')
            self.assertEqual(event.respond.await_args.kwargs['buttons'][0][0].text, '⬅️ 返回面板')
        await self.click('⬅️ 取消并返回')
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])

    async def test_all_panel_commands_keep_one_message_per_admin(self):
        self.bot.forward_log.get_all.return_value = []
        with patch.object(app, 'ADMIN_IDS', [UID, 72]), patch.object(self.bot, 'schedule_command_delete') as cleanup:
            await self.text('/help', uid=72, chat=72)
            other = self.bot.admin_panel.sessions[72].mid
            for command in ('/help', '/start', '/flog', '/mappings', '/start'):
                await self.text(command)
                self.assertEqual(set(self.messages), {other, self.page.id})
            await self.click('🔄 手动同步')
            await asyncio.gather(self.text('/help'), self.text('/start'))
            self.assertEqual(set(self.messages), {other, self.page.id})
            self.assertEqual(self.messages[other].raw_text, app.HELP_MESSAGE_ADMIN)
            cleanup.assert_not_called()

    async def restart_panel_bot(self):
        await self.bot.stop()
        with patch.object(app, 'RelayClient', return_value=self.client):
            self.bot = app.TelegramBot()
        self.bot.target_chat_id = TARGET
        self.bot.task_queue.start = AsyncMock()
        self.addAsyncCleanup(self.bot.stop)
        await self.bot.start()
        self.new, self.cb = (self.client.handlers[k] for k in (EventKind.NEW_MESSAGE, EventKind.CALLBACK))

    async def test_restart_sends_fresh_home_and_recovers_interrupted_prompt_cleanup(self):
        original = self.page.id
        key = self.button('📡 频道管理')
        await self.restart_panel_bot()
        self.assertGreater(self.page.id, original)
        self.assertEqual(list(self.messages), [self.page.id])
        self.assertTrue((await self.hit(key, mid=original)).answer.await_args.kwargs['alert'])
        previous = self.page.id
        with patch.object(self.client, 'delete_messages', side_effect=ConnectionError('offline')), self.assertLogs('admin_panel', 'WARNING'):
            await self.click('🔄 手动同步')
        prompt = self.session.prompt_id
        controls = self.session.sync_controls_mid
        self.assertEqual(set(self.messages), {previous, controls, prompt})
        await self.restart_panel_bot()
        self.assertEqual(list(self.messages), [self.page.id])
        self.assertNotIn(self.page.id, (original, previous, controls, prompt))
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])

    async def test_restart_preserves_old_message_on_send_failure_then_disables_its_buttons(self):
        old = self.page
        self.client.delete_messages.reset_mock()
        with patch.object(self.client, 'send_message', side_effect=ConnectionError('offline')):
            with self.assertLogs(app.logger, 'WARNING'):
                await self.restart_panel_bot()
        self.assertEqual(list(self.messages), [old.id])
        self.assertIsNotNone(old.buttons)
        self.client.delete_messages.assert_not_awaited()
        with patch.object(self.client, 'delete_messages', side_effect=app.errors.MessageDeleteForbidden(None)):
            with self.assertLogs('admin_panel', 'WARNING'):
                await self.restart_panel_bot()
        self.assertGreater(self.page.id, old.id)
        self.assertIsNone(old.buttons)
        self.assertEqual(old.raw_text, '此面板已关闭，请使用最新的管理面板。')

    async def test_button_owner_generation_and_message_binding(self):
        key = self.button('📡 频道管理')
        for kw in (dict(uid=71, chat=71), dict(uid=71), dict(chat=-90), dict(mid=999), dict(via_inline=True)):
            ev = await self.hit(key, **kw)
            self.assertTrue(ev.answer.await_args.kwargs['alert'])
        with patch.object(app, 'ADMIN_IDS', [UID, 72]):
            ev = await self.hit(key, uid=72, chat=72)
            self.assertTrue(ev.answer.await_args.kwargs['alert'])
        with patch.object(app, 'ADMIN_IDS', []):
            ev = await self.hit(key)
            self.assertTrue(ev.answer.await_args.kwargs['alert'])
        ev = await self.hit(key + b'forged')
        self.assertTrue(ev.answer.await_args.kwargs['alert'])
        self.client.edit_message.assert_not_awaited()
        old_mid = self.session.mid
        await self.text('/start')
        self.client.edit_message.reset_mock()
        stale = await self.hit(key, mid=old_mid)
        self.assertTrue(stale.answer.await_args.kwargs['alert'])
        self.client.edit_message.assert_not_awaited()

    def assert_input_receipt(self, event, expected):
        event.respond.assert_awaited_once()
        call = event.respond.await_args
        self.assertEqual(call.kwargs['reply_to'], event.message.id)
        self.assertIn(expected, call.args[0])
        self.assertEqual(self.page.raw_text, call.args[0])

    async def test_replayed_commands_and_plain_submissions_are_only_handled_once(self):
        query = await self.text('/showto')
        await self.new(query)
        query.respond.assert_awaited_once()

        command = await self.text(f'/export_range {SOURCE} 100 110')
        await self.new(command)
        command.respond.assert_awaited_once()
        self.assertEqual(self.bot.task_queue.queue.qsize(), 1)

        link = f'https://t.me/c/{SOURCE}/7'
        submission = await self.text(link)
        await self.new(submission)
        self.bot.do_forward.assert_awaited_once_with(submission)
        await self.text(link)
        self.assertEqual(self.bot.do_forward.await_count, 2)

    async def test_private_command_receipts_reopen_home_and_group_replies_stay_plain(self):
        current = self.page
        for command in ('/showto', '/forwardto', '/monitor', '/channelname',
                        '/resync', '/queue done', '/mappings x',
                        '/flog x', '/export_range', '/tdlstop extra'):
            with self.subTest(command=command):
                event = await self.text(command)
                event.respond.assert_awaited_once()
                button = event.respond.await_args.kwargs['buttons'][0][0]
                self.assertEqual(button.text, '⬅️ 返回面板')
                self.assertIs(self.page, current)
        receipt_id = max(self.messages)
        # The response is a separate message and its button is usable without the old session.
        self.bot.admin_panel.sessions.clear()
        denied = await self.hit(button.type.data, uid=71, chat=71, mid=receipt_id)
        self.assertTrue(denied.answer.await_args.kwargs['alert'])
        allowed = await self.hit(button.type.data, mid=receipt_id)
        allowed.answer.assert_awaited_once()
        self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])
        self.assertNotEqual(self.page.id, current.id)
        for command, kwargs in (('/showto', {'chat': -90}), ('/start', {'uid': 71, 'chat': 71})):
            event = await self.text(command, **kwargs)
            self.assertNotIn('buttons', event.respond.await_args.kwargs)

    async def test_range_status_and_failed_private_query_have_return_buttons(self):
        event = await self.text(f'/export_range {SOURCE} 42 44')
        self.assertEqual(event.respond.await_args.kwargs['buttons'][0][0].text, '⬅️ 返回面板')
        with patch.object(self.bot, 'list_monitor_mappings', side_effect=OSError('offline')):
            with self.assertLogs(app.logger, 'ERROR'):
                failed = await self.text('/mappings')
        self.assertIn('暂时无法确认操作结果', failed.respond.await_args.args[0])
        self.assertEqual(failed.respond.await_args.kwargs['buttons'][0][0].text, '⬅️ 返回面板')

    async def test_sync_is_reply_only_and_mapped_edit_only(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 91})
        link = f'https://t.me/c/{SOURCE}/7'
        await self.click('🔄 手动同步')
        prompt = self.session.prompt_id
        self.assertIsInstance(self.messages[prompt].buttons, types.ReplyKeyboardForceReply)
        await self.text(link)
        self.bot.do_forward.assert_awaited_once()
        submitted = await self.reply(link)
        self.assert_input_receipt(submitted, '任务已入队，尚未完成同步。')
        await self.new(submitted)  # Telegram may deliver the same reply update again.
        self.assert_input_receipt(submitted, '任务已入队，尚未完成同步。')
        submitted.get_reply_message.assert_not_awaited()
        self.assertIn(f'https://t.me/c/{TARGET}/91', submitted.respond.await_args.args[0].split())
        q = self.bot.task_queue.queue
        self.assertEqual(q.qsize(), 1)
        task = q.get_nowait(); q.task_done()
        self.assertEqual((task.mode, task.source_chat_id, task.message_ids, task.target_chat_id),
                         ('monitor_edit', SOURCE, [7], TARGET))
        stale = await self.text(link, reply=prompt)
        self.assertIn('已失效', stale.respond.await_args.args[0])
        self.assertTrue(q.empty())
        self.bot.do_forward.assert_awaited_once()
        await self.click('⬅️ 返回面板'); await self.click('🔄 手动同步')
        missing = await self.reply(f'https://t.me/c/{SOURCE}/8')
        self.assert_input_receipt(missing, '没有转发映射')
        self.assertNotIn('https://t.me/', missing.respond.await_args.args[0])
        self.assertTrue(q.empty())

    async def test_sync_input_rejections_reply_to_the_submitted_message(self):
        link = f'https://t.me/c/{SOURCE}/7'
        for value, expected in [('不是链接', '链接无效'), ('取消', '已取消'), (link, '已改变'),
                                (link, '已过期'), (link, '不要转发消息')]:
            with self.subTest(expected=expected):
                await self.text('/start'); await self.click('🔄 手动同步')
                if expected == '已改变':
                    self.bot.target_chat_id += 1
                elif expected == '已过期':
                    self.session.expires = 1
                ev = await self.text(value, reply=self.session.prompt_id, forwarded=expected == '不要转发消息')
                self.assert_input_receipt(ev, expected)
                self.assertTrue(self.bot.task_queue.queue.empty())
                self.bot.do_forward.assert_not_awaited()

    async def test_sync_receipt_uses_queue_admission_result(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 91})
        for position, expected in [(None, '未加入同步队列'), (0, '任务已入队，尚未完成同步。')]:
            with self.subTest(position=position), patch.object(self.bot.task_queue, 'enqueue_edit',
                                                                new=AsyncMock(return_value=position)) as enqueue:
                await self.text('/start'); await self.click('🔄 手动同步')
                self.assert_input_receipt(await self.reply(f'https://t.me/c/{SOURCE}/7'), expected)
                enqueue.assert_awaited_once()

    async def test_sync_receipt_needs_no_panel_edit_and_does_not_replay(self):
        link = f'https://t.me/c/{SOURCE}/7'
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 91})
        await self.click('🔄 手动同步')
        prompt = self.session.prompt_id
        self.client.edit_message.side_effect = ConnectionError('old panel deleted')
        ev = await self.text(link, reply=prompt)
        self.assert_input_receipt(ev, '任务已入队，尚未完成同步。')
        self.client.edit_message.assert_not_awaited()
        with patch.object(self.bot.task_queue, 'enqueue_edit', new_callable=AsyncMock) as enqueue:
            stale = await self.text(link, reply=prompt)
            self.assertIn('已失效', stale.respond.await_args.args[0])
            enqueue.assert_not_awaited()
        self.assertEqual(self.bot.task_queue.queue.qsize(), 1)
        self.bot.do_forward.assert_not_awaited()

    async def test_sync_receipt_send_failure_falls_back_to_panel(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 91})
        await self.click('🔄 手动同步')
        with patch.object(self, 'send', side_effect=ConnectionError('receipt failed')), self.assertLogs('admin_panel', 'WARNING'):
            ev = await self.reply(f'https://t.me/c/{SOURCE}/7')
        ev.respond.assert_awaited_once()
        self.assertIn('任务已入队，尚未完成同步。', self.page.raw_text)
        self.assertEqual(self.bot.task_queue.queue.qsize(), 1)
        self.assertFalse(self.session.prompt_id)

    async def test_old_prompt_never_becomes_submission_and_plain_reply_is_preserved(self):
        link = f'https://t.me/c/{SOURCE}/23'
        for reason in ('cancel', 'expired', 'restart', 'new_panel', 'unauthorized', 'forwarded'):
            with self.subTest(reason=reason):
                await self.text('/start'); await self.click('🔄 手动同步')
                mid = self.session.prompt_id
                if reason == 'cancel':
                    await self.reply('取消')
                elif reason == 'expired':
                    self.session.expires = 1
                elif reason == 'restart':
                    self.bot.admin_panel.sessions.clear()
                elif reason == 'new_panel':
                    await self.text('/help')
                if reason == 'unauthorized':
                    with patch.object(app, 'ADMIN_IDS', []):
                        await self.text(link, reply=mid)
                else:
                    await self.text(link, reply=mid, forwarded=reason == 'forwarded')
                self.bot.do_forward.assert_not_awaited()
                self.assertTrue(self.bot.task_queue.queue.empty())
        normal = self.send(UID, 'ordinary message')
        await self.text(link, reply=normal.id)
        self.bot.do_forward.assert_awaited_once()

    async def test_export_preview_and_concurrent_confirmation_admit_once(self):
        self.bot.channel_names.update({SOURCE: '素材库', TARGET: '归档频道'})
        await self.click('📦 批量转发')
        first = await self.reply(f'https://t.me/c/{SOURCE}/100')
        first.respond.assert_not_awaited()  # the second ForceReply prompt is already the receipt
        self.assertEqual(self.client.send_message.await_args.kwargs['reply_to'], first.message.id)
        self.assertIn('尚未入队', self.messages[self.session.prompt_id].raw_text)
        self.assertIn(f'当前目标：归档频道（{TARGET}）', self.messages[self.session.prompt_id].raw_text)
        last = await self.reply(f'https://t.me/c/{SOURCE}/110')
        self.assert_input_receipt(last, '待确认')
        for detail in (f'源频道：素材库（{SOURCE}）', f'目标频道：归档频道（{TARGET}）', '100 至 110'):
            self.assertIn(detail, self.page.raw_text)
        self.assertTrue(self.bot.task_queue.queue.empty())
        confirm = self.button('确认执行')
        clicks = await asyncio.gather(self.hit(confirm), self.hit(confirm))
        q = self.bot.task_queue.queue
        self.assertEqual(q.qsize(), 1)
        task = q.get_nowait(); q.task_done()
        self.assertEqual((task.mode, task.source_chat_id, task.message_ids, task.target_chat_id),
                         ('export_range', SOURCE, [100,110], TARGET))
        self.assertNotEqual(task.status_msg_id, self.session.mid)
        self.assertEqual(sum(click.respond.await_count for click in clicks), 1)
        status = self.messages[task.status_msg_id]
        self.assertIn('已加入范围导出队列', status.edit.await_args.args[0])
        self.assertEqual(self.page.raw_text, '转发进度见状态消息，也可在任务队列查看。')
        self.bot.do_forward.assert_not_awaited()

    async def test_export_cancel_returns_home_without_accepting_late_replies(self):
        for step in ('start', 'end', 'confirm'):
            with self.subTest(step=step):
                await self.click('📦 批量转发')
                if step != 'start':
                    await self.reply(f'https://t.me/c/{SOURCE}/100')
                prompt = self.session.prompt_id
                controls = self.session.sync_controls_mid
                if step == 'confirm':
                    await self.reply(f'https://t.me/c/{SOURCE}/110')
                await self.click('⬅️ 取消并返回')
                self.assertEqual(list(self.messages), [self.page.id])
                self.assertNotIn(prompt, self.messages)
                self.assertNotIn(controls, self.messages)
                self.assertEqual(self.session.start_link, '')
                self.assertEqual(self.page.raw_text, self.bot.admin_panel.home_view()[0])
                self.assertFalse(self.session.prompt_id)
                with patch.object(self.bot.admin_panel, '_error_notice', new_callable=AsyncMock) as notice:
                    await self.text(f'https://t.me/c/{SOURCE}/120', reply=prompt)
                    notice.assert_awaited_once()
                self.assertTrue(self.bot.task_queue.queue.empty())
                self.bot.do_forward.assert_not_awaited()

    async def test_invalid_export_and_changed_destination_are_never_admitted(self):
        for case in ('wrong_channel', 'reversed', 'bad_link', 'changed_before_confirm'):
            with self.subTest(case=case):
                await self.text('/start'); await self.click('📦 批量转发')
                await self.reply(f'https://t.me/c/{SOURCE}/100')
                dst = SOURCE + (case == 'wrong_channel')
                last = 99 if case == 'reversed' else 105
                await self.reply(f'https://t.me/c/{dst}/{last}' + ('?comment=3' if case == 'bad_link' else ''))
                if case == 'changed_before_confirm':
                    self.bot.target_chat_id += 1
                    await self.click('确认执行')
                    self.assertIn('已改变', self.page.raw_text)
                self.assertTrue(self.bot.task_queue.queue.empty())
                self.bot.do_forward.assert_not_awaited()

    async def test_target_and_monitor_changes_preview_and_share_command_state(self):
        home_mid = self.session.mid
        await self.click('📡 频道管理')
        mid = self.session.mid
        self.assertEqual(home_mid, mid)
        await self.click('🔄 刷新')
        self.assertEqual(self.session.mid, mid)
        old = self.button('✏️ 更换默认目标')
        await self.click('✏️ 更换默认目标')
        self.assertNotIn(mid, self.messages)
        preview = await self.reply(str(TARGET+1))
        self.assert_input_receipt(preview, f'{TARGET} → {TARGET+1}')
        self.assertNotEqual(mid, self.session.mid)
        self.assertTrue((await self.hit(old, mid=mid)).answer.await_args.kwargs['alert'])
        self.assertEqual(self.bot.target_chat_id, TARGET)
        clicked = await self.click('确认执行')
        self.assertIn('已收到确认', clicked.answer.await_args.args[0])
        self.assertIn('目标频道已更新', self.page.raw_text)
        self.assertEqual(self.bot.target_chat_id, TARGET+1)
        await self.click('⬅️ 返回频道管理'); await self.click('📡 管理监听频道'); await self.click('➕ 添加')
        self.assert_input_receipt(await self.reply('12345'), '已添加自动监听源频道：12345')
        self.assertIn(12345, self.bot.monitor_chat_ids)
        await self.click('⬅️ 返回频道管理')
        self.assertIn('监听频道：2 个', self.page.raw_text)
        await self.click('📡 管理监听频道')
        labels = {button.text for row in self.page.buttons for button in row}
        self.assertEqual(labels, {'➕ 添加', '➖ 点选移除', '🔄 刷新', '⬅️ 返回频道管理'})
        await self.click('➖ 点选移除'); await self.click('12345')
        cancelled = await self.click('取消')
        self.assertIn('已取消', cancelled.answer.await_args.args[0])
        self.assertEqual(self.bot.monitor_chat_ids, [SOURCE, 12345])
        await self.click('📡 管理监听频道'); await self.click('➖ 点选移除')
        await self.click('12345'); await self.click('确认执行')
        self.assertEqual(self.bot.monitor_chat_ids, [SOURCE])

    async def test_stop_clear_history_and_restart_require_fresh_confirmation(self):
        self.bot._restart = AsyncMock()
        self.bot.task_queue.stop_tdl_tasks = AsyncMock(return_value=(True, 2))
        self.bot.forward_log.get_all.return_value = []
        for page, control, op in [('📝 转发记录','🗑 清空本地记录…', self.bot.forward_log.clear),
                                  ('📋 任务队列','⏹ 停止任务…',self.bot.task_queue.stop_tdl_tasks),
                                  ('⚙️ 系统管理','🔄 重启机器人…',self.bot._restart)]:
            with self.subTest(action=control):
                await self.text('/start'); await self.click(page); await self.click(control)
                old = self.button('确认执行')
                self.session.expires = 1
                await self.hit(old)
                op.assert_not_called()
                await self.text('/start'); await self.click(page); await self.click(control)
                confirm = self.button('确认执行')
                await self.hit(old); op.assert_not_called()
                await asyncio.gather(self.hit(confirm), self.hit(confirm))
                op.assert_called_once()

    async def test_queue_clear_reviews_requires_fresh_confirmation(self):
        q = self.bot.task_queue
        await q.add_task(None, f'https://t.me/c/{SOURCE}/8', None, UID, target_chat_id=TARGET)
        task = q.queue.get_nowait(); q.queue.task_done(); q.journal.save(task, 'review')
        await q.add_task(None, f'https://t.me/c/{SOURCE}/9', None, UID, target_chat_id=TARGET)
        await self.text('/start'); await self.click('📋 任务队列')
        self.assertIn('排队中', self.page.raw_text)
        self.assertIn(f'转发 #{task.job_id} · 手动转发 · 待核对', self.page.raw_text)
        await self.click('清理任务队列')
        await self.click('☐ 普通待核对')
        await self.click('预览清理数量')
        old = self.button('确认清理')
        self.session.expires = 1
        await self.hit(old)
        self.assertEqual(q.journal.reviews()[0], 1)
        await self.text('/start'); await self.click('📋 任务队列'); await self.click('清理任务队列')
        await self.click('☐ 普通待核对')
        await self.click('预览清理数量')
        await self.hit(old)
        self.assertEqual(q.journal.reviews()[0], 1)
        await self.click('确认清理')
        self.assertIn('已清理 1 项（普通待核对 1 项）', self.page.raw_text)
        self.assertEqual(q.journal.reviews()[0], 0)
        self.assertEqual(q.queue.qsize(), 1)

    async def test_download_queue_can_open_and_pause_the_last_item_after_100_jobs(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        for mid in range(1, 102):
            last = staging.enqueue_download(UID, f'https://t.me/c/{SOURCE}/{mid}')
        await self.text('/queue')
        await self.click('下载')
        for _ in range(20):
            await self.click('下一页')
        self.assertIn('第 21/21 页', self.page.raw_text)
        await self.click(f'下载 #{last} 详情')
        self.assertIn(f'下载 #{last}', self.page.raw_text)
        await self.click('⏸ 暂停下载')
        self.assertEqual(staging.job(UID, last).state, 'paused')

    async def test_unified_queue_filters_and_review_details_keep_download_ids_separate(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        staging = self.bot.file_staging = FileStaging(self.bot, root, root)
        link = f'https://t.me/c/{SOURCE}/42'
        download_id = staging.enqueue_download(UID, link)
        hidden = staging.enqueue_download(90, f'https://t.me/c/{SOURCE}/99')
        staging.control(UID, download_id, 'pause')
        q = self.bot.task_queue
        await q.add_task(None, link, None, UID, target_chat_id=TARGET)
        task = q.queue.get_nowait()
        q.queue.task_done()
        q.journal.save(task, 'review')
        self.assertEqual(task.job_id, download_id)
        self.bot.forward_log.get_all.return_value = [
            {'job_id': task.job_id, 'to': TARGET, 'members': [[42, 612], [43, 613], [44, 0]], 'album': True},
        ]
        await self.text('/queue')
        self.assertIn('任务队列 · 全部', self.page.raw_text)
        self.assertIn(f'下载 #{download_id}', self.page.raw_text)
        self.assertIn(f'转发 #{task.job_id}', self.page.raw_text)
        self.assertNotIn(f'下载 #{hidden}', self.page.raw_text)
        await self.click('下载')
        self.assertNotIn('手动转发', self.page.raw_text)
        await self.click(f'下载 #{download_id} 详情')
        self.assertIn('已暂停', self.page.raw_text)
        await self.click('查看原帖链接')
        self.assertIn(link, self.page.raw_text)
        await self.click('⬅️ 返回队列')
        self.assertIn('任务队列 · 下载', self.page.raw_text)
        await self.click('待核对')
        self.assertNotIn(f'下载 #{download_id}', self.page.raw_text)
        await self.click(f'转发 #{task.job_id} 详情')
        self.assertIn('已确认送达 2/3 条', self.page.raw_text)
        await self.click('⬅️ 返回队列')
        await self.click('清理任务队列')
        await self.click('☐ 普通待核对')
        await self.click('预览清理数量')
        await self.click('确认清理')
        self.assertEqual(q.journal.reviews()[0], 0)
        self.assertEqual(staging.job(UID, download_id).state, 'paused')

    async def test_resync_opens_paused_copy_and_requires_explicit_skip(self):
        q = self.bot.task_queue
        q.journal.ordered = True
        link = f'https://t.me/c/{SOURCE}/42'
        await q.add_task(None, link, None, UID, target_chat_id=TARGET, mode='monitor_copy',
                         source_chat_id=SOURCE, message_ids=[42])
        task = q.queue.get_nowait()
        q.queue.task_done()
        q.journal.save(task, 'review')
        await self.text('/resync ' + link)
        await self.click('跳过此帖…')
        self.assertIsNotNone(q.journal.review(task.job_id))
        await self.click('确认跳过')
        self.assertIsNone(q.journal.review(task.job_id))
        self.assertTrue(self.bot.monitor_message_map().dismissed_copy(SOURCE, TARGET, [42]))
    async def test_bot_cleanup_can_toggle_categories_and_remove_the_selected_records(self):
        q = self.bot.task_queue
        await q.add_task(None, f'https://t.me/c/{SOURCE}/42', None, UID, target_chat_id=TARGET,
                         mode='monitor_copy', source_chat_id=SOURCE, message_ids=[42])
        task = q.queue.get_nowait()
        q.queue.task_done()
        q.journal.ordered = True
        q.journal.save(task, 'review')
        await q.add_task(None, f'https://t.me/c/{SOURCE}/43', None, UID, target_chat_id=TARGET)
        other = q.queue.get_nowait()
        q.queue.task_done()
        q.journal.save(other, 'review')
        held = app.ForwardTask(None, f'https://t.me/c/{SOURCE}/44', None, UID, TARGET,
                               mode='monitor_edit', source_chat_id=SOURCE, message_ids=[44])
        q.note_early_edit(held)
        await self.text('/queue')
        await self.click('清理任务队列')
        await self.click('☐ 普通待核对')
        await self.click('☐ 待映射编辑')
        await self.click('预览清理数量')
        self.assertIn('共清理 2 项', self.page.raw_text)
        self.assertIn('待映射编辑 1 项', self.page.raw_text)
        self.assertIn('普通待核对 1 项', self.page.raw_text)
        await self.click('⬅️ 取消并返回')
        self.assertIsNotNone(q.journal.review(task.job_id))
        self.assertEqual(len(q.held_edits()), 1)
        await self.click('预览清理数量')
        await self.click('确认清理')
        self.assertIsNotNone(q.journal.review(task.job_id))
        self.assertIsNone(q.journal.review(other.job_id))
        self.assertEqual(list(q.held_edits()), [])
        self.client.forward.assert_not_awaited()

    async def test_input_is_not_a_command_and_cancel_never_submits(self):
        self.bot._restart = AsyncMock()
        for arg in ('/restart', '取消', f'https://t.me/c/{SOURCE}/8?comment=3'):
            await self.text('/start'); await self.click('🔄 手动同步')
            await self.reply(arg)
            self.assertTrue(self.bot.task_queue.queue.empty())
            self.bot.do_forward.assert_not_awaited()
            self.bot._restart.assert_not_awaited()
        await self.text('/start'); await self.click('📦 批量转发')
        invalid = await self.reply(f'https://t.me/c/{SOURCE}/2147483648')
        self.assertEqual(self.session.prompt_id, 0)
        self.assert_input_receipt(invalid, '无效')

    async def test_changed_monitor_list_and_authorization_in_flight(self):
        await self.click('📡 频道管理'); await self.click('📡 管理监听频道'); await self.click('➖ 点选移除'); await self.click(str(SOURCE))
        self.bot.monitor_chat_ids.append(123)
        await self.click('确认执行')
        self.assertIn('已改变', self.page.raw_text)
        self.assertEqual(self.bot.monitor_chat_ids, [SOURCE, 123])
        await self.click('⬅️ 返回频道管理')
        await self.click('⬅️ 返回面板'); await self.click('📋 任务队列'); await self.click('⏹ 停止任务…')
        self.bot.task_queue.stop_tdl_tasks = AsyncMock()
        key = self.button('确认执行')
        with patch.object(app, 'ADMIN_IDS', []):
            await self.hit(key)
        self.bot.task_queue.stop_tdl_tasks.assert_not_awaited()

    async def test_remove_pagination_does_not_assume_channel_index(self):
        self.bot.monitor_chat_ids = list(range(11, 22))
        await self.click('📡 频道管理'); await self.click('📡 管理监听频道'); await self.click('➖ 点选移除'); await self.click('下一页')
        await self.click('20'); self.assertIn('移除 20', self.page.raw_text)
        await self.click('确认执行')
        self.assertNotIn(20, self.bot.monitor_chat_ids)
        self.assertIn(19, self.bot.monitor_chat_ids)

    async def test_feedback_failure_does_not_replay_a_completed_action(self):
        self.bot.forward_log.get_all.return_value = []
        await self.click('📝 转发记录'); await self.click('🗑 清空本地记录…')
        key, mid = self.button('确认执行'), self.session.mid
        self.client.edit_message.side_effect = ConnectionError('screen update failed')
        self.client.send_message.side_effect = ConnectionError('cannot deliver replacement')
        with self.assertLogs('admin_panel', 'ERROR'):
            await self.hit(key, mid=mid)
        self.assertNotIn(UID, self.bot.admin_panel.sessions)
        await self.hit(key, mid=mid)
        self.bot.forward_log.clear.assert_called_once()
        self.assertIn('核对当前状态', self.client.send_message.await_args.args[1])

    async def test_monitor_input_rejections_report_the_outcome_at_the_reply(self):
        for value, expected in [('not-an-id', '输入无效'), ('取消', '已取消'), ('123', '输入已过期')]:
            with self.subTest(expected=expected):
                await self.text('/start'); await self.click('📡 频道管理'); await self.click('📡 管理监听频道'); await self.click('➕ 添加')
                prompt = self.session.prompt_id
                if expected == '输入已过期':
                    self.session.expires = 1
                self.assert_input_receipt(await self.reply(value), expected)
                stale = await self.text('123', reply=prompt)
                self.assertIn('已失效', stale.respond.await_args.args[0])
                self.assertEqual(self.bot.monitor_chat_ids, [SOURCE])
                self.bot.do_forward.assert_not_awaited()

    async def test_confirmation_reply_failure_sends_an_actionable_confirmation_panel(self):
        await self.click('📡 频道管理')
        old_mid = self.session.mid
        await self.click('✏️ 更换默认目标')
        with patch.object(self, 'send', side_effect=ConnectionError('receipt failed')), self.assertLogs('admin_panel', 'WARNING'):
            await self.reply(str(TARGET+1))
        self.assertNotIn(old_mid, self.messages)
        self.assertNotEqual(self.session.mid, old_mid)
        self.assertIn('尚未执行', self.page.raw_text)
        self.assertEqual(self.bot.target_chat_id, TARGET)
        await self.click('确认执行')
        self.assertEqual(self.bot.target_chat_id, TARGET+1)

    async def test_missing_confirmation_card_replies_with_actual_result_without_replay(self):
        self.bot.forward_log.get_all.return_value = []
        await self.click('📝 转发记录'); await self.click('🗑 清空本地记录…')
        old_mid, key = self.session.mid, self.button('确认执行')
        self.client.edit_message.side_effect = ConnectionError('card gone')
        with self.assertLogs('admin_panel', 'WARNING'):
            await self.hit(key)
        self.assertNotEqual(self.session.mid, old_mid)
        self.assertIn('已清除所有转发记录', self.page.raw_text)
        self.assertTrue(self.button('⬅️ 返回面板'))
        self.assertTrue((await self.hit(key, mid=old_mid)).answer.await_args.kwargs['alert'])
        self.bot.forward_log.clear.assert_called_once()

    async def test_standalone_id_gets_guidance_without_consuming_prompt_or_rerouting_posts(self):
        (await self.text('12345')).respond.assert_not_awaited()
        await self.click('📡 频道管理'); await self.click('📡 管理监听频道'); await self.click('➕ 添加')
        prompt = self.session.prompt_id
        ev = await self.text('12345')
        self.assertIn('没有回复到输入提示', ev.respond.await_args.args[0])
        self.assertEqual(ev.respond.await_args.kwargs['reply_to'], ev.message.id)
        self.assertEqual(self.session.prompt_id, prompt)
        self.assertNotIn(12345, self.bot.monitor_chat_ids)
        await self.text(f'https://t.me/c/{SOURCE}/8')
        self.bot.do_forward.assert_awaited_once()
        self.assert_input_receipt(await self.reply('12345'), '已添加')

    async def test_prompt_expiry_deletes_prompt_and_sends_an_expiry_panel(self):
        root = self.page
        with patch('admin_panel.TTL', 0.02):
            await self.click('📦 批量转发')
            prompt = self.session.prompt
            await asyncio.wait_for(self.session.timer, 2)
        self.assertNotIn(prompt.id, self.messages)
        self.assertNotIn(root.id, self.messages)
        self.assertNotEqual(prompt.id, self.page.id)
        self.assertIn('过期', self.page.raw_text)
        self.assertEqual(self.session.prompt_id, 0)
        self.assertTrue(self.button('⬅️ 返回面板'))
        self.assertTrue(self.bot.task_queue.queue.empty())

    async def test_confirmation_timeout_updates_current_card_after_old_panel_was_deleted(self):
        root = self.page
        await self.click('📡 频道管理'); await self.click('✏️ 更换默认目标')
        with patch('admin_panel.TTL', 0.02):
            await self.reply(str(TARGET+1))
            card, confirm = self.page, self.button('确认执行')
            await asyncio.wait_for(self.session.timer, 2)
        self.assertNotIn(root.id, self.messages)
        self.assertIs(card, self.page)
        card.delete.assert_not_awaited()
        self.assertIn('过期', self.page.raw_text)
        self.assertTrue((await self.hit(confirm, mid=card.id)).answer.await_args.kwargs['alert'])
        self.assertEqual(self.bot.target_chat_id, TARGET)

        self.assertTrue(self.button('⬅️ 返回频道管理'))

    async def test_used_prompt_and_retired_card_cleanup_never_targets_active_panel(self):
        with patch.object(self.bot, 'schedule_delete', wraps=self.bot.schedule_delete) as schedule:
            await self.click('📡 频道管理'); await self.click('✏️ 更换默认目标')
            prompt = self.session.prompt
            first_timer = self.session.timer
            await self.reply(str(TARGET+1))
            self.assertNotIn(prompt.id, self.messages)
            card, wait = self.page, self.session.timer
            await self.click('确认执行')
            await asyncio.sleep(0)
            self.assertTrue(first_timer.cancelled() and wait.cancelled())
            self.assertIs(card, self.page)
            await self.text('/help')
            self.assertEqual(list(self.messages), [card.id])
            self.assertEqual(card.raw_text, app.HELP_MESSAGE_ADMIN)
            schedule.assert_not_called()

    async def test_receipt_retention_by_outcome_and_sync_override(self):
        self.bot.monitor_message_map().remember(SOURCE, TARGET, {7: 91})
        link = f'https://t.me/c/{SOURCE}/7'
        with patch.object(self.bot, 'schedule_delete', wraps=self.bot.schedule_delete) as schedule:
            for button, text, delay in [('➕ 添加', '12345', 120), ('➕ 添加', '取消', 120),
                                        ('➕ 添加', 'invalid', 600), ('🔄 手动同步', link+'1', 600),
                                        ('🔄 手动同步', link, 0), ('🔄 手动同步', link, 17)]:
                with self.subTest(text=text, delay=delay), patch.object(app, 'AUTO_DELETE_SYNC_RECEIPT_SECONDS',
                                                                        17 if delay == 17 else 0):
                    await self.text('/start')
                    if button == '➕ 添加':
                        await self.click('📡 频道管理')
                        await self.click('📡 管理监听频道')
                    await self.click(button)
                    ev = await self.reply(text)
                    receipt, actual_delay = schedule.call_args.args
                    self.assertEqual(actual_delay, delay)
                    self.assertEqual(receipt.raw_text, ev.respond.await_args.args[0])
                    self.assertIs(receipt, self.page)
                    self.assertNotEqual(receipt.id, ev.message.id)

    async def test_cleanup_switch_off_preserves_expiry_checks_without_any_timers(self):
        with patch.object(app, 'AUTO_DELETE_BOT_MESSAGES', False):
            await self.click('📡 频道管理'); await self.click('✏️ 更换默认目标')
            prompt = self.session.prompt
            self.assertIsNone(self.session.timer)
            await self.reply(str(TARGET+1))
            card = self.page
            self.assertIsNone(self.session.timer)
            self.session.expires = 1
            await self.click('确认执行')
            self.assertIn('过期', self.page.raw_text)
            self.assertEqual(self.bot.target_chat_id, TARGET)
            await self.text('/start')
            self.assertFalse(self.bot._delete_tasks)
            prompt.delete.assert_not_awaited()
            card.delete.assert_not_awaited()
