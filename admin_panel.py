"""Private admin UI. Only the current screen owns its actions; receipts can reopen the home."""
import asyncio
import logging
import math
import re
import secrets
import sqlite3
import time
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import partial
from html import escape
from http.client import HTTPException

from pyrogram import errors
from pyrogram.raw import types

from telegram_client import Button
from channel_input import parse_reference
from file_staging import MAX_DOWNLOAD_LINKS, MAX_DOWNLOAD_RANGE, PAGE_SIZE as FILE_PAGE_SIZE, parse_link, size_label
from forward_records import PAGE_SIZE, history_list, history_detail
from forward_records import post_url
from queue_view import QUEUE_CLEANUP_LABELS, QUEUE_FILTERS, QUEUE_ICONS, download_row, forward_task, queue_excerpt, unified_queue
from task_journal import SyncWriteDeferred
import update_bridge
from versions import STABLE_TAG, VERSION, fetch_image_digest, fetch_latest_image_version
from web_sessions import LINK_TTL, SESSIONS

logger = logging.getLogger(__name__)

PREFIX = b'ap1:'
RETURN_HOME = PREFIX + b'return-home'
PROMPT = '⌨️ 管理面板输入｜'
TTL = 300
VERSION_CACHE_TTL = 300
VERSION_RETRY_TTL = 60
DOWNLOAD_HISTORY = ('下载记录', 'files:history:1')
DOWNLOAD_RANGE_INPUT = re.compile(r'(.+?)\s+([1-9][0-9]{0,9})\s*[-–]\s*([1-9][0-9]{0,9})')
DOWNLOAD_USAGE = ('用法：/download · /download <一条或多条原帖链接> · /download <频道名称或 ID> <起始ID-结束ID>'
                  '\n/download range <起始原帖链接> <结束原帖链接>'
                  '\n/download tasks · /download pause <任务ID|all> · /download resume <任务ID|all>'
                  ' · /download restart <任务ID>')
SYNC_PACING_MAX = 3600
SYNC_PACING_SECONDS_ERROR = '请输入 0 到 3600 之间的整数，单位是秒。'
SYNC_PACING_HELP = (
    '/syncpace — 打开自动同步设置\n'
    '/syncpace <目标频道ID> <秒数> — 设置这个频道每次发送之间隔多久\n'
    '/syncpace edit <秒数> — 设置源帖改完后等多久再同步'
)
SYNC_SEND_HINT = '同一个目标频道，两次自动发送或更新至少隔这么久。一个相册算一次。每个频道单独计时。'
SYNC_EDIT_HINT = '原帖每改一次，就重新计时。等这段时间里没有再改，Bot 就同步最新内容。'
SYNC_WAIT_HINT = '填 0 表示不加等待。Telegram 要求等得更久时，以 Telegram 的等待时间为准。'
SYNC_SETTINGS_BACK = [('返回自动同步设置', 'syncpace')]
HOME = [[('📖 使用向导', 'help')],
        [('📥 下载暂存', 'files:downloads'), ('📡 频道管理', 'channels')],
        [('🔄 手动同步', 'input:sync'), ('📦 批量转发', 'input:export')],
        [('📋 任务队列', 'queue'), ('📝 转发记录', 'history')],
        [('🔗 源帖映射', 'mappings:1'), ('⚙️ 系统管理', 'system')]]
BACK = [('⬅️ 返回面板', 'home')]
CHANNELS_BACK = [('⬅️ 返回频道管理', 'channels')]
QUESTIONS = {
    'sync': '请粘贴源频道原帖链接（如 https://t.me/c/1234567890/42）。机器人会回复是否已入队。',
    'export': '第 1 步：请回复起始原帖的 t.me/c 消息链接。',
    'end': '已收到起始链接，尚未入队。第 2 步：请回复这条提示，粘贴同一源频道的结束原帖链接。',
    'target': '请回复目标频道的 ID、@用户名或 t.me 链接。',
    'add': '请回复监听频道的 ID、@用户名或 t.me 链接。',
    'pair-add': '请回复两个频道，用逗号分隔，顺序为「源频道,目标频道」。支持 ID、@用户名和 t.me 链接。',
    'pair-edit': '请回复新的目标频道 ID、@用户名或 t.me 链接。',
    'file-download': (f'请回复要下载的 Telegram 帖子链接。可一次粘贴最多 {MAX_DOWNLOAD_LINKS} 条，每行一条或用空格分隔。\n'
                      '相册默认下载整组。链接末尾加 ?single 可只下载当前一项。'),
    'file-range': ('请回复「频道名称或频道 ID + 消息 ID 范围」。\n'
                   '例如：素材频道 100-120 或 -1001234567890 100-120。\n'
                   '也可以发送同一频道的起止原帖链接，用空格分隔。'),
    'review-bind': '请回复目标频道中的帖子链接。若是相册，提供整组中任意一项的链接。',
}
CHANNEL_INPUT_TITLES = {
    'target': '🎯 更换默认目标',
    'add': '📡 添加监听频道',
    'pair-add': '🔀 新增频道配对',
    'pair-edit': '🔀 更改配对目标',
}
DANGERS = {
    'logclear': (('/flog', 'clear'), '清空全部本地转发记录。不会删除频道消息或同步映射。'),
    'mapclear': (('clear_mappings',), '清理全部已确认的源帖映射。源帖和目标帖会保留，'
                 '已清理的对应关系将无法用于自动编辑同步或手动同步，已复制的帖子不会因此重发。'),
    'stop': (('/tdlstop',), '停止当前手动转发，清空等待任务和定时重试；已开始的自动同步不会被强停。'),
    'restart': (('/restart',), '重启机器人进程。运行中的任务可能中断，临时配置和面板输入不会保留。'),
}


def return_panel_buttons():
    return [[Button.inline(BACK[0][0], RETURN_HOME)]]


def parse_sync_pacing_seconds(value):
    if not re.fullmatch(r'[0-9]{1,4}', value) or int(value) > SYNC_PACING_MAX:
        raise ValueError(SYNC_PACING_SECONDS_ERROR)
    return int(value)


def sync_pacing_label(target):
    return '频道发送间隔' if target else '编辑等待时间'


def sync_pacing_value(seconds):
    return f'{seconds} 秒' if seconds else '不等待'


@dataclass
class Session:
    owner: int
    mid: int = 0
    choices: dict[bytes, str] = field(default_factory=dict)
    history_ids: set | None = None
    result_receipt: bool = False  # Open a fresh home instead of reusing a receipt scheduled for cleanup.
    prompt: object = None
    sync_controls_mid: int = 0
    timer: asyncio.Task | None = None
    stage: str = ''
    start_link: str = ''
    command: tuple[str, ...] = ()
    guard: object = None
    expires: float = 0
    pair_revision: int = 0
    pair_source: int | None = None
    pair_titles: tuple[str, str] = ('', '')
    file_plan: dict | None = None
    file_range: tuple[int, int] | None = None
    file_selection: set[str] = field(default_factory=set)
    file_cleanup: frozenset[str] = frozenset()
    queue_return: str = 'queue:download:1'
    queue_visible: tuple = ()
    review_job: int | None = None
    in_channels: bool = False

    @property
    def prompt_id(self):
        return self.prompt.id if self.prompt else 0

    @property
    def back(self):
        return CHANNELS_BACK if self.in_channels else BACK


class AdminPanel:
    def __init__(self, bot, *, bot_id, allowed, home, guide, source_id, post_link, export_range):
        self.bot, self.allowed = bot, allowed
        self.bot_id = bot_id
        self.journal = bot.task_queue.journal
        self.home, self.guide = home, guide
        self.webui_url: str | None = None
        self.source_id = source_id
        self.post_link, self.export_range = post_link, export_range
        self.sessions: dict[int, Session] = {}  # At most one current panel and lock per administrator.
        self.locks: dict[int, asyncio.Lock] = {}
        self._version_lock = asyncio.Lock()
        self._latest_version = None
        self._version_expires = 0.0
        self.update_root = update_bridge.MOUNT

    def _lock(self, uid):
        if uid not in self.locks:
            self.locks[uid] = asyncio.Lock()
        return self.locks[uid]

    @staticmethod
    def _keyboard(session, rows):
        token = PREFIX + secrets.token_hex(8).encode() + b':'
        buttons, choices = [], {}
        for row in rows:
            line = []
            for button in row:
                if isinstance(button, types.KeyboardButton):
                    line.append(button)
                    continue
                label, action = button
                data = token + str(len(choices)).encode()
                choices[data] = action
                line.append(Button.inline(label, data))
            buttons.append(line)
        session.choices = choices
        return buttons

    def home_view(self):
        guide_hint = '\n\n命令用法和扫码说明见「📖 使用向导」。'
        if not self.webui_url:
            return self.home + guide_hint, HOME
        hint = ('\n\n🌐 首次使用：点击「🌐 打开 WebUI」获取一次性登录链接，打开后进入「工作台设置」，'
                '按需扫码登录 TDL 转发账号或 Kurigram 用户会话。')
        first_row = [('🌐 打开 WebUI', 'webui'), *HOME[0]]
        return self.home + hint + guide_hint, [first_row, *HOME[1:]]

    async def open(self, uid, send, *, guide=False, history=None, mappings=None, queue=False, review=None,
                   placeholders=False, sync_pacing=False, fresh_home=False):
        if not self.allowed(uid):
            return
        async with self._lock(uid):
            if not self.allowed(uid):
                return
            session = Session(uid)
            if review is not None:
                session.queue_return = 'queue:review:1'
                await self._forward_job(session, review)
                return
            if placeholders:
                await self._placeholder_settings(session)
                return
            if sync_pacing:
                session.mid = self.journal.reusable_panel(self.bot_id, uid)
                await self._sync_pacing_settings(session, send=send)
                return
            if queue:
                session.mid = self.journal.reusable_panel(self.bot_id, uid)
                await self._queue_panel(session, 'all', 1, send=send)
                return
            if mappings is not None:
                text, rows = await self.mappings_view(mappings)
                if not self.allowed(uid):
                    return
            else:
                text, rows = (self.history_view(session, history) if history is not None else
                              (self.guide, [BACK]) if guide else self.home_view())
            if not fresh_home:
                session.mid = self.journal.reusable_panel(self.bot_id, uid)
            mode = 'html' if history is not None or mappings is not None else None
            await self._screen(session, text, rows, send=send, parse_mode=mode)

    def history_view(self, s, action):
        rows = self.bot.forward_log.get_all()[::-1]
        if action == 'history' or s.history_ids is None:
            s.history_ids = {str(r['id']) for r in rows}
        else:
            rows = [r for r in rows if str(r['id']) in s.history_ids]
        if action.startswith('hdetail:'):
            _, origin, rid, part = action.split(':', 3)
            index = next((i for i, r in enumerate(rows) if str(r['id']) == rid), None)
            if index is None:
                text, buttons = '此记录不存在、已过期或已清除。', [[('⬅️ 返回记录', f'hpage:{origin}')]]
            else:
                text, buttons = history_detail(rows[index], int(origin) or index // PAGE_SIZE + 1, int(part),
                                               labels=self.bot.history_channel_labels)
        else:
            page = 1 if action == 'history' else int(action.partition(':')[2])
            text, buttons = history_list(rows, page, labels=self.bot.history_channel_labels)
            buttons += [[('🔄 刷新', 'history'), ('🗑 清空本地记录…', 'ask:logclear')]]
        if self.bot.forward_log.write_failed is True:
            text += '\n⚠️ 历史文件写入失败，部分记录仅在内存中。'
        return text, [*buttons, BACK]

    async def mappings_view(self, page):
        result = await self.bot.list_monitor_mappings(page)
        page, pages = result['page'], result['pages']
        days = result['retention_days']
        retention = f'保留 {days} 天' if days else '永久保留'
        lines = ['自动复制的源帖映射', '占位帖发出后显示为待补齐。可打开任务，确认后手动补齐。',
                 f'当前{retention}', f"第 {page}/{pages} 页 · 共 {result['total']} 条"]
        for row in result['rows']:
            links = []
            target_label = '占位帖' if row['placeholder_job'] else '目标帖'
            for side, label in (('source', '源帖'), ('target', target_label)):
                message = row[f'{side}_message']
                channel = escape(row[f'{side}_label'])
                url = row[f'{side}_url']
                post = f'<a href="{url}">{label} #{message}</a>' if url else f'{label} #{message}'
                links.append(f'{channel} {post}')
            lines.append(' → '.join(links))
        if not result['rows']:
            lines.append('暂无已确认的源帖映射。')
        navigation = []
        if page > 1:
            navigation.append(('上一页', f'mappings:{page - 1}'))
        if page < pages:
            navigation.append(('下一页', f'mappings:{page + 1}'))
        buttons = [navigation] if navigation else []
        pending_jobs = dict.fromkeys(row['placeholder_job'] for row in result['rows'] if row['placeholder_job'])
        buttons.extend([(f'待补齐任务 #{job}', f'mapping-marker:{page}:{job}')] for job in pending_jobs)
        if result['confirmed_total']:
            buttons.append([('🗑 清理全部映射…', 'ask:mapclear')])
        buttons.append([('设置映射保留天数…', f'mapretention:{page}')])
        buttons.append([('🔄 刷新', f'mappings:{page}'), *BACK])
        return '\n\n'.join(lines), buttons

    def _end_wait(self, s):
        if s.timer:
            s.timer.cancel()
            s.timer = None
        s.prompt = None

    def _arm_wait(self, s):
        # Start after delivery so network latency does not shorten the input window.
        s.expires = time.monotonic() + TTL
        s.timer = self.bot.schedule_cleanup(partial(self._expire_wait, s), TTL)

    async def _expire_wait(self, s):
        async with self._lock(s.owner):
            if self.sessions.get(s.owner) is not s or s.timer is not asyncio.current_task() or not self.allowed(s.owner):
                return
            s.timer = None
            s.prompt = None
            text = '⌛ 操作已过期，未执行。请返回面板重新开始。'
            try:
                await self._result(s, text)
            except Exception:
                await self._unavailable(s)

    async def _error_notice(self, send, text, **kwargs):
        msg = await send(text, **kwargs)
        self.bot.schedule_panel_receipt(msg, 'error')

    @staticmethod
    def _fit(text):
        # Both the panel and its receipts may contain long runtime lists.
        encoded = text.encode('utf-16-le', errors='replace')
        if len(encoded) > 8192:
            return encoded[:8000].decode('utf-16-le', errors='ignore') + '\n…（列表已截短）'
        return text

    async def _screen(self, s, text, rows, *, replace=False, send=None, parse_mode=None):
        options = dict(buttons=self._keyboard(s, rows), parse_mode=parse_mode, link_preview=False)
        if parse_mode is None:
            text = self._fit(text)
        if s.mid and not replace:
            try:
                await self.bot.client.edit_message(s.owner, s.mid, text, **options)
            except (errors.MessageIdInvalid, errors.MessageEditTimeExpired):
                pass
            else:
                # On open, also finish any cleanup interrupted by a previous shutdown.
                if send is not None:
                    await self._activate(s, s.mid, 'panel', edited=True)
                return
        deliver = send or partial(self.bot.client.send_message, s.owner)
        msg = await deliver(text, **options)
        await self._activate(s, msg.id, 'panel')

    async def _activate(self, s, mid, kind, *, edited=False, controls_mid=0):
        try:
            retired = self.journal.activate_panel(self.bot_id, s.owner, mid, kind, controls_mid=controls_mid)
        except Exception:
            if not edited:
                # The previous pointer is intact. Remove the untracked replacement if possible.
                try:
                    await self.bot.client.delete_messages(s.owner, [mid])
                except Exception:
                    logger.exception('持久化失败后未能撤回新面板')
            raise
        s.mid = 0 if kind == 'prompt' else mid
        s.sync_controls_mid = controls_mid
        s.result_receipt = kind == 'receipt'
        previous = self.sessions.get(s.owner)
        if previous is not s and self.allowed(s.owner):
            if previous:
                self._end_wait(previous)
            self.sessions[s.owner] = s
        for old_mid, old_kind in retired:
            try:
                await self.bot.client.delete_messages(s.owner, [old_mid])
            except Exception as exc:
                logger.warning('未能删除旧面板，尝试移除旧按钮', exc_info=True)
                # Keep a retired input recognizable if someone replies to it later.
                notice = (PROMPT if old_kind in ('prompt', 'sync-controls') else '') + '此面板已关闭，请使用最新的管理面板。'
                try:
                    await self.bot.client.edit_message(s.owner, old_mid, notice, buttons=None)
                except errors.MessageIdInvalid:
                    pass  # The old message is already gone.
                except Exception:
                    continue
                else:
                    if not isinstance(exc, errors.MessageDeleteForbidden):
                        continue  # Retry transient deletion failures on the next open or replacement.
            try:
                self.journal.forget_retired_panel(self.bot_id, s.owner, old_mid)
            except sqlite3.Error:
                logger.warning('未能清除已停用面板的记录', exc_info=True)

    async def callback(self, event):
        if not isinstance(event.data, bytes) or not event.data.startswith(PREFIX):
            return
        uid = event.sender_id
        if uid != event.chat_id or getattr(event, 'via_inline', False) or not self.allowed(uid):
            await event.answer('仅限管理员在与机器人的私聊中操作。', alert=True)
            return
        if event.data == RETURN_HOME:
            await event.answer()
            await self.bot.show_admin_page(event)
            return
        async with self._lock(uid):
            s = self.sessions.get(uid)
            if not self.allowed(uid):
                return
            prompt_controls = bool(s and s.prompt_id and s.sync_controls_mid
                                   and event.message_id == s.sync_controls_mid)
            if not s or (event.message_id != s.mid and not prompt_controls) or event.data not in s.choices:
                await event.answer('此面板已失效。请使用最新的管理面板，或发送 /start 重新打开。', alert=True)
                if s and event.message_id != s.mid:
                    await self._remove_old_keyboard(event)
                return
            action = s.choices[event.data]
            if prompt_controls:
                await self._exit_prompt(s, event, action)
                return
            if action == 'webui':
                await self._send_webui_link(s, event)
                return
            # A failed navigation can keep its previous keyboard. Execution must never be replayed.
            previous = replace(s, file_selection=set(s.file_selection)) if not s.command and action != 'confirm' else None
            s.choices = {}
            self._end_wait(s)
            try:
                if action == 'confirm':
                    await event.answer('已收到确认，正在核对操作…')
                elif action == 'cancel':
                    await event.answer('已取消，本次操作未执行。')
                else:
                    await event.answer()
                if not self.allowed(uid):
                    return
                if s.expires and time.monotonic() >= s.expires and action not in ('home', 'cancel'):
                    await self._result(s, '⌛ 操作已过期，未执行。')
                elif action == 'confirm':
                    await self._execute(s, event, s.command, s.guard, partial(self._confirmed_result, s))
                else:
                    s.command, s.stage, s.expires = (), '', 0
                    await self._navigate(s, event, action)
            except Exception:
                if previous and s.mid == previous.mid and self.sessions.get(uid) is s:
                    self.sessions[uid] = previous
                    logger.exception('面板切换失败，保留原面板')
                    try:
                        await self._error_notice(partial(self.bot.client.send_message, uid), '面板切换失败，请重试或发送 /start。')
                    except Exception:
                        logger.warning('未能发送面板切换失败提示', exc_info=True)
                else:
                    await self._unavailable(s)

    async def _exit_prompt(self, s, event, action):
        choices = s.choices
        await event.answer()
        if not self.allowed(s.owner):
            return
        try:
            await self._navigate(s, event, action)
        except Exception:
            if s.mid:
                await self._unavailable(s)
                return
            s.choices = choices
            logger.exception('无法从输入提示返回面板')
            await self._error_notice(event.respond, '面板未能打开，请重试或发送 /start。')
            return
        self._end_wait(s)
        s.stage, s.expires, s.start_link = '', 0, ''

    async def _send_webui_link(self, s, event):
        if not self.webui_url:
            await event.answer('WebUI 尚未配置。', alert=True)
            return
        await event.answer('正在生成一次性登录链接…')
        if not self.allowed(s.owner):
            return
        url = f'{self.webui_url}/#login={SESSIONS.issue_link(s.owner)}'
        try:
            message = await event.respond(
                '🌐 WebUI 登录链接\n\n2 分钟内可使用一次。过期后请从首页重新获取。',
                buttons=[[Button.url('进入 WebUI', url)]], link_preview=False, parse_mode=None,
            )
        except Exception:
            logger.warning('WebUI 登录链接发送失败')
            await self._error_notice(event.respond, '登录链接未能发出，请重新点击「打开 WebUI」。')
            return
        self.bot.schedule_delete(message, LINK_TTL)

    async def _remove_old_keyboard(self, event):
        # Pre-upgrade panels lack a stored message ID. A click identifies the exact message.
        uid, mid = event.sender_id, event.message_id
        if self.journal.is_active_panel(self.bot_id, uid, mid):
            return
        try:
            message = await event.get_message()
            markup = getattr(message, 'reply_markup', None)
            if not getattr(message, 'out', False) or not isinstance(markup, types.ReplyInlineMarkup):
                return
            if not any(isinstance(button, types.KeyboardButton)
                       and isinstance(button.type, types.InlineButtonTypeCallback) and button.type.data == event.data
                       for row in markup.rows for button in row.buttons):
                return
            await self.bot.client.delete_messages(uid, [mid])
        except Exception:
            logger.debug('无法清理已点击的旧面板', exc_info=True)

    async def _unavailable(self, s):
        self.sessions.pop(s.owner, None)
        self._end_wait(s)
        logger.exception('管理面板操作或消息更新失败')
        try:
            await self._error_notice(partial(self.bot.client.send_message, s.owner), '面板未能完成反馈。请用 /start 重开并核对当前状态，不要直接重复操作。')
        except Exception:
            logger.warning('无法投递面板恢复提示，旧面板已失效', exc_info=True)

    async def _navigate(self, s, event, action):
        if action == 'cancel' and s.in_channels:
            action = 'channels'
        s.in_channels = (action in ('channels', 'monitor', 'input:target', 'input:add', 'syncpace')
                         or action.startswith(('pairs:', 'pair:', 'remove:', 'del:', 'syncpace:',
                                               'syncpace-targets:', 'syncpace-edit:', 'listener:')))
        if action in ('home', 'cancel'):
            s.start_link = ''
            await self._screen(s, *self.home_view(), replace=s.result_receipt)
        elif action == 'help':
            await self._screen(s, self.guide, [BACK])
        elif action == 'system':
            await self._system_view(s)
        elif action.startswith('update:'):
            await self._confirm_update(s, action.partition(':')[2])
        elif action == 'placeholder-settings':
            await self._placeholder_settings(s)
        elif action.startswith('placeholder-toggle:'):
            target = int(action.partition(':')[2])
            enabled = not self.bot.review_placeholders.enabled(target)
            await self._confirm(s, ('placeholder-config', str(target), str(int(enabled))),
                                f'{"启用" if enabled else "关闭"} {self.bot.channel_label(target)} 的转发占位。')
        elif action == 'queue' or action.startswith('queue:'):
            _, selected, page = ('queue:all:1' if action == 'queue' else action).split(':')
            await self._queue_panel(s, selected, int(page))
        elif action.startswith('queue-job:'):
            _, selected, page, kind, job = action.split(':')
            s.queue_return = f'queue:{selected}:{page}'
            if kind == 'download':
                await self._file_job(s, int(job))
            else:
                await self._forward_job(s, int(job))
        elif action.startswith(('queue-cleanup:', 'queue-cleanup-preview:')):
            verb, selected, page, mask = action.split(':')
            await self._queue_cleanup(s, selected, int(page), int(mask), preview=verb.endswith('-preview'))
        elif action.startswith('repair:'):
            _, verb, job = action.split(':')
            await self._review_action(s, verb, int(job))
        elif action.startswith('files:'):
            await self._files_action(s, action.split(':')[1:])
        elif action == 'history' or action.startswith(('hpage:', 'hdetail:')):
            text, rows = self.history_view(s, action)
            await self._screen(s, text, rows, parse_mode='html')
        elif action.startswith('mappings:'):
            text, rows = await self.mappings_view(int(action.partition(':')[2]))
            await self._screen(s, text, rows, parse_mode='html')
        elif action.startswith('mapping-marker:'):
            _, page, job = action.split(':')
            s.queue_return = f'mappings:{page}'
            await self._forward_job(s, int(job))
        elif action.startswith('mapretention:'):
            await self._mapping_retention_input(s, int(action.split(':')[1]))
        elif action == 'channels':
            await self._channels_view(s)
        elif action in ('listener:tdl', 'listener:kurigram'):
            engine = action.partition(':')[2]
            name = 'TDL' if engine == 'tdl' else 'Kurigram'
            await self._confirm(
                s, ('listener', engine, self.bot.listener_engine),
                f'切换到 {name} 监听新帖、编辑和补拉更新？已入队任务保留，发布与编辑仍由 TDL Clone 执行。',
                ok_label='确认切换', cancel_action='syncpace',
            )
        elif action == 'syncpace' or action.startswith('syncpace:'):
            await self._sync_pacing_settings(s, int(action.partition(':')[2] or 0))
        elif action.startswith('syncpace-targets:'):
            await self._sync_pacing_targets(s, int(action.split(':')[1]))
        elif action.startswith('syncpace-edit:'):
            await self._sync_pacing_input(s, *(int(value) for value in action.split(':')[1:]))
        elif action == 'monitor':
            text = self.bot.format_monitor_chat_ids() + '\n\n更改备注：/channelname <频道 ID> <备注>'
            controls = [] if self.bot.strict_pairs else [[('➕ 添加', 'input:add'), ('➖ 点选移除', 'remove:0')]]
            await self._screen(s, text, [*controls, [('🔄 刷新', 'monitor')], CHANNELS_BACK])
        elif action.startswith(('pairs:', 'pair:')):
            await self._pairs(s, action)
        elif action.startswith('remove:'):
            ids = self.bot.monitor_chat_ids
            page = min(int(action.split(':')[1]), max(0, (len(ids) - 1) // 8))
            rows = [[(self.bot.channel_label(cid), f'del:{cid}')] for cid in ids[page*8:page*8+8]]
            nav = []
            if page:
                nav.append(('上一页', f'remove:{page-1}'))
            if (page+1)*8 < len(ids):
                nav.append(('下一页', f'remove:{page+1}'))
            await self._screen(s, '请选择要移除的源频道：' if ids else '监听列表为空。',
                               rows + ([nav] if nav else []) + [CHANNELS_BACK])
        elif action.startswith('del:'):
            cid = action.split(':')[1]
            await self._confirm(s, ('/monitor', 'del', cid), f'从监听列表移除 {self.bot.channel_label(int(cid))}。')
        elif action.startswith('ask:'):
            cmd, warning = DANGERS[action.split(':')[1]]
            await self._confirm(s, cmd, warning)
        elif action.startswith('input:'):
            stage = action.split(':')[1]
            if (stage == 'export' or (stage == 'sync' and not self.bot.strict_pairs)) and self.bot.target_chat_id is None:
                await self._result(s, '❌ 请先在「频道管理 → 更换默认目标」设置接收频道。')
                return
            s.guard = self._snapshot(('/resync',)) if stage == 'sync' else self.bot.target_chat_id if stage == 'export' else None
            await self._prompt(s, stage)

    async def _channels_view(self, s):
        target = self.bot.channel_label(self.bot.target_chat_id)
        if self.bot.strict_pairs:
            count = len(self.bot.channel_pairs)
            enabled = sum(pair[1] for pair in self.bot.channel_pairs.values())
            status = f'已启用 {enabled} 组配对' if enabled else '暂无启用的配对'
            mode = f'严格一对一 · {status}'
            description = '手动转发和批量转发使用默认目标。自动转发按已启用的频道配对投递。'
        else:
            count = len(self.bot.monitor_chat_ids)
            mode = '使用默认目标'
            description = '手动转发、批量转发和自动转发使用默认目标。'
        sources = f'{count} 个' if count else '未设置'
        text = f'📡 频道管理\n\n默认目标：{target}\n监听频道：{sources}\n自动转发：{mode}\n\n{description}'
        await self._screen(s, text, [
            [('✏️ 更换默认目标', 'input:target'), ('📡 管理监听频道', 'monitor')],
            [('🔀 频道配对', 'pairs:1'), ('🔄 刷新', 'channels')],
            [('自动同步设置', 'syncpace')],
            BACK,
        ], replace=s.result_receipt)

    async def _sync_pacing_settings(self, s, page=0, *, notice='', send=None):
        s.in_channels = True
        targets = self.bot.placeholder_targets()
        page_size = 24
        pages = max(1, (len(targets) + page_size - 1) // page_size)
        page = min(page, pages - 1)
        intervals = []
        for target in targets[page * page_size:(page + 1) * page_size]:
            name = self.bot.channel_label(target, name_limit=28)
            seconds = sync_pacing_value(self.journal.sync_pacing(target)[0])
            intervals.append(f'• {name}　{seconds}')
        lines = ['自动同步设置']
        listener_rows = []
        if self.bot.listener_engine:
            lines.extend(('', f'监听状态：{self.bot.automatic_listener_status()}', '发布与编辑：TDL Clone'))
            if self.bot.listener_engine == 'kurigram':
                listener_rows.append([('切换到 TDL 监听…', 'listener:tdl')])
            else:
                listener_rows.append([('切换到 Kurigram 监听…', 'listener:kurigram')])
        lines.extend(('', '频道发送间隔', *(intervals or ['还没有设置目标频道'])))
        nav = []
        if page > 0:
            nav.append(('上一页', f'syncpace:{page - 1}'))
        if page + 1 < pages:
            nav.append(('下一页', f'syncpace:{page + 1}'))
        if nav:
            lines.append(f'第 {page + 1}/{pages} 页')
        window = sync_pacing_value(self.journal.sync_pacing(0)[0])
        lines.extend(('', SYNC_SEND_HINT, '', '编辑等待时间', f'所有频道　{window}', '',
                      SYNC_EDIT_HINT, '', SYNC_WAIT_HINT))
        if notice:
            lines.extend(('', notice))
        await self._screen(s, '\n'.join(lines), [
            *([nav] if nav else []),
            *listener_rows,
            [('设置频道发送间隔', 'syncpace-targets:0')],
            [('设置编辑等待时间', f'syncpace-edit:0:{page}')],
            [('返回频道管理', 'channels')],
        ], send=send)

    async def _sync_pacing_targets(self, s, page, *, notice=''):
        targets = self.bot.placeholder_targets()
        page_size = 8
        page = min(page, max(0, (len(targets) - 1) // page_size))
        text = f'频道发送间隔\n\n{SYNC_SEND_HINT}'
        if notice:
            text += f'\n\n{notice}'
        if not targets:
            text += '\n\n尚未配置目标频道。'
        rows = []
        for target in targets[page * page_size:(page + 1) * page_size]:
            seconds = sync_pacing_value(self.journal.sync_pacing(target)[0])
            name = self.bot.channel_label(target, name_limit=28)
            rows.append([(f'{name} · {seconds}', f'syncpace-edit:{target}:{page}')])
        nav = []
        if page:
            nav.append(('上一页', f'syncpace-targets:{page - 1}'))
        if (page + 1) * page_size < len(targets):
            nav.append(('下一页', f'syncpace-targets:{page + 1}'))
        await self._screen(s, text, [*rows, *([nav] if nav else []), SYNC_SETTINGS_BACK])

    async def _sync_pacing_input(self, s, target, page, *, notice=''):
        if target and target not in self.bot.placeholder_targets():
            s.stage, s.expires = '', 0
            await self._sync_pacing_targets(s, page, notice='请选择已配置的目标频道。')
            return
        previous = self.journal.sync_pacing(target)[0]
        s.stage, s.guard = 'syncpace-input', (target, page, previous)
        current = sync_pacing_value(previous)
        lines = [sync_pacing_label(target)]
        if target:
            lines.append(self.bot.channel_label(target))
        lines.append(f'当前 {current}')
        if notice:
            lines.append(notice)
        await self._prompt_with_cancel(
            s, PROMPT + '请回复秒数，输入 0 可关闭这项等待。', '\n'.join(lines),
            cancel_action=f'syncpace-targets:{page}' if target else f'syncpace:{page}',
        )

    async def _mapping_retention_input(self, s, page, *, notice=''):
        async with self.bot._monitor_db_lock:
            days = self.bot.monitor_mapping_retention()
        s.stage, s.guard = 'mapping-retention', (page, days)
        current = f'保留 {days} 天' if days else '永久保留'
        text = (f'映射保留天数\n\n当前{current}\n\n'
                '源帖映射记录了每篇原帖对应哪一条目标帖。Bot 同步编辑时，会用这份记录找到要更新的帖子。\n\n'
                '保留天数从 Bot 确认目标帖已发出时开始算。比如，设为 7 天，这份记录从确认送达起保留 7 天。'
                '填 0 可以永久保留。')
        if notice:
            text += '\n' + notice
        await self._prompt_with_cancel(s, PROMPT + '请回复这条消息，输入 0 到 36500 之间的整数。填 0 可以永久保留。',
                                       text, cancel_action=f'mappings:{page}')

    async def _system_view(self, s):
        async with self._version_lock:
            if time.monotonic() >= self._version_expires:
                try:
                    self._latest_version = await asyncio.wait_for(
                        asyncio.to_thread(fetch_latest_image_version), timeout=5,
                    )
                except (OSError, ValueError, HTTPException):
                    self._latest_version = None
                ttl = VERSION_CACHE_TTL if self._latest_version else VERSION_RETRY_TTL
                self._version_expires = time.monotonic() + ttl
        latest = self._latest_version or '暂时无法获取'
        text = f'⚙️ 系统管理\n\n当前版本：{VERSION}\n最新版本：{latest}'
        rows = []
        if update_bridge.enabled(self.update_root):
            status = update_bridge.read_status(self.update_root)
            if update_bridge.busy(self.update_root):
                text += '\n\n更新已受理，宿主机正在处理。'
            else:
                if status:
                    text += '\n\n' + update_bridge.status_text(status)
                if self._update_available(latest):
                    rows.append([(f'⬆️ 更新到 {latest}', f'update:{latest}')])
        elif self._update_available(latest):
            text += '\n\n宿主机更新服务未配置。'
        await self._screen(s, text, [*rows, [('转发占位设置', 'placeholder-settings')],
                                    [('🔄 重启机器人…', 'ask:restart')], BACK])

    async def _placeholder_settings(self, s):
        service = self.bot.review_placeholders
        rows = []
        for target in self.bot.placeholder_targets():
            state = '已启用' if service.enabled(target) else '未启用'
            rows.append([(f'{self.bot.channel_label(target, name_limit=28)} · {state}', f'placeholder-toggle:{target}')])
        text = '转发占位设置\n\n为目标频道启用后，已确认未送达的自动转发可创建静默占位帖。'
        if not rows:
            text += '\n暂无已配置的目标频道。'
        await self._screen(s, text, [*rows, [('⬅️ 返回系统管理', 'system')], BACK])

    @staticmethod
    def _update_available(version):
        return (len(version) <= 128 and STABLE_TAG.fullmatch(version) and STABLE_TAG.fullmatch(VERSION)
                and tuple(map(int, version.split('.'))) > tuple(map(int, VERSION.split('.'))))

    async def _confirm_update(self, s, version):
        if not self._update_available(version) or not update_bridge.enabled(self.update_root):
            await self._result(s, '当前无法从 Bot 更新。请重新打开系统管理。')
            return
        if update_bridge.busy(self.update_root):
            await self._result(s, '已有更新正在处理，请稍后查看系统管理。')
            return
        try:
            digest = await asyncio.wait_for(asyncio.to_thread(fetch_image_digest, version), timeout=5)
        except (OSError, ValueError, HTTPException):
            digest = None
        if not digest:
            await self._result(s, '无法核实目标镜像，请稍后重试。')
            return
        await self._confirm(s, ('update', version, digest),
                            f'更新 {VERSION} → {version}。\n宿主机将检查队列、备份数据并短暂停机。')

    async def _pairs(self, s, action):
        _, verb, *args = action.split(':')
        state = self.bot.pairing_state()
        back = CHANNELS_BACK
        if action.startswith('pairs:'):
            page = max(1, min(int(verb), (len(state['rows']) + 5) // 6))
            mode = '严格一对一已启用' if state['strict'] else '准备切换 · 自动复制仍使用默认目标频道'
            lines = ['🔀 频道配对', mode]
            if not state['strict'] and state['missing']:
                lines.append(f"还有 {len(state['missing'])} 个现有监听源需要启用配对。")
            if not state['rows']:
                lines.append('尚未配置频道配对。')
            rows = []
            for row in state['rows'][(page - 1) * 6:page * 6]:
                src, dst = int(row['source']), int(row['target'])
                status = '启用' if row['enabled'] else '暂停'
                route = f'{self.bot.channel_label(src, name_limit=16)} → {self.bot.channel_label(dst, name_limit=16)}'
                rows.append([(f'{route} · {status}', f'pair:view:{src}')])
            nav = []
            if page > 1:
                nav.append(('上一页', f'pairs:{page - 1}'))
            if page * 6 < len(state['rows']):
                nav.append(('下一页', f'pairs:{page + 1}'))
            if nav:
                rows.append(nav)
            rows.append([('➕ 新增配对', 'pair:add')])
            if state['strict']:
                rows.append([('关闭严格一对一…', 'pair:deactivate')])
            elif not state['missing'] and any(row['enabled'] for row in state['rows']):
                rows.append([('启用严格一对一', 'pair:activate')])
            s.pair_revision = state['revision']
            await self._screen(s, '\n\n'.join(lines), [*rows, back])
            return

        source = int(args[0]) if args else None
        pair = self.bot.channel_pairs.get(source)
        if verb == 'view' and pair:
            target, enabled, _ = pair
            s.pair_revision = state['revision']
            text = f'🔀 频道配对\n\n{self.bot.channel_label(source)} → {self.bot.channel_label(target)}\n'
            text += '状态：启用' if enabled else '状态：暂停'
            await self._screen(s, text, [[('✏️ 更改目标', f'pair:edit:{source}')],
                                          [('暂停…' if enabled else '恢复…', f'pair:toggle:{source}'),
                                           ('🗑 删除…', f'pair:delete:{source}')], back])
        elif s.pair_revision != state['revision'] or (source is not None and not pair):
            await self._screen(s, '频道配对已改变，请刷新后重试。', [back])
        elif verb in ('add', 'edit'):
            s.pair_source = source
            await self._prompt(s, f'pair-{verb}')
        elif verb == 'activate':
            await self._confirm(s, ('pairs', verb), '启用严格一对一自动复制。手动和批量转发继续使用默认目标，已入队任务保留原目标。')
        elif verb == 'deactivate':
            target = self.bot.monitor_target_channel_id()
            sources = self.bot.monitor_chat_ids
            labels = [self.bot.channel_label(cid) for cid in sources[:20]]
            if len(sources) > len(labels):
                labels.append(f'另有 {len(sources) - len(labels)} 个')
            source_summary = '、'.join(labels) or '未设置'
            detail = ('关闭严格一对一，恢复默认目标频道。\n'
                      f'旧版监听源：{source_summary}\n'
                      f'默认目标频道：{self.bot.channel_label(target) if target else "未设置"}。')
            if not target or not any(self.bot.normalize_source_chat_id(cid) != target for cid in sources):
                detail += '\n当前配置下，关闭后不会自动转发。'
            detail += '\n已保存的配对、源帖映射和已入队任务会保留。'
            await self._confirm(s, ('pairs', verb), detail)
        elif pair and verb in ('toggle', 'delete'):
            label = '暂停' if pair[1] else '恢复'
            if verb == 'delete':
                label = '删除'
            await self._confirm(s, ('pairs', verb, str(source)),
                                f'{label}配对：{self.bot.channel_label(source)} → {self.bot.channel_label(pair[0])}。')

    async def _files_action(self, s, parts):
        staging = getattr(self.bot, 'file_staging', None)
        if staging is None:
            await self._result(s, '文件暂存区尚未配置。请为容器挂载 /downloads。')
            return
        action, *args = parts
        if action == 'downloads':
            s.file_plan = None
            await self._screen(s, '📥 下载暂存', [
                [('按原帖链接下载', 'files:link'), ('按消息 ID 范围下载', 'files:range')],
                [DOWNLOAD_HISTORY, ('暂存文件列表', 'files:list:0')], BACK,
            ])
        elif action == 'link':
            await self._prompt(s, 'file-download')
        elif action == 'range':
            await self._prompt(s, 'file-range')
        elif action == 'range-source' and s.file_range is not None:
            first, last = s.file_range
            s.file_range = None
            await self._file_preview(s, source=int(args[0]), first=first, last=last)
        elif action in ('single', 'submit'):
            if not s.file_plan:
                await self._result(s, '下载链接已失效，请重新输入。')
                return
            plan, s.file_plan = s.file_plan, None
            if action == 'single':
                plan = {**plan, 'items': [item for item in plan['items'] if item['mid'] == plan['anchor']],
                        'groups': 0, 'expanded': [], 'incomplete': False}
            if plan.get('incomplete'):
                await self._result(s, '无法确认相册的全部文件。请重试，或只下载当前这一项。')
                return
            job = staging.enqueue_download(s.owner, plan.get('link'), plan=plan)
            paused = '下载队列当前暂停，恢复后将开始处理。' if staging.queue_paused() else '完成后 Bot 会通知。'
            s.stage = f'file-wait:{job}'
            await self._screen(s, f'📥 下载任务 #{job} 已入队。{paused}', [
                [('查看任务队列', 'queue:download:1'), ('返回下载暂存', 'files:downloads')], BACK])
        elif action == 'history':
            await self._file_history(s, int(args[0]))
        elif action == 'job':
            await self._file_job(s, int(args[0]))
        elif action in ('clear-history', 'clear-record'):
            cancel = s.queue_return
            if action == 'clear-record':
                job = int(args[0])
                try:
                    if staging.job(s.owner, job).state != 'done':
                        raise ValueError('只能清理已完成的下载记录。')
                except ValueError as exc:
                    await self._file_job_list(s, f'❌ {exc}')
                    return
                job_ids = (job,)
                description = f'清理已完成的下载记录 #{job}。'
                cancel = f'files:job:{job}'
            else:
                job_ids = staging.completed_job_ids(s.owner)
                if not job_ids:
                    await self._file_job_list(s, '暂无可清理的下载记录。')
                    return
                description = f'清理你的 {len(job_ids)} 条已完成下载记录。'
            await self._confirm(s, ('clear-download-history', *map(str, job_ids)),
                                description + ' 已暂存的文件可继续在「暂存文件列表」管理。',
                                ok_label='确认清理', cancel_action=cancel)
        elif action == 'links':
            job = int(args[0])
            try:
                links = download_row(staging.job(s.owner, job), staging.queue_paused(), detail=True)['links']
            except ValueError as exc:
                await self._file_job_list(s, f'❌ {exc}')
                return
            await self._screen(s, f'下载 #{job} · 原帖链接\n\n' + ('\n'.join(links) or '暂无原帖链接。'), [
                [('返回任务详情', f'files:job:{job}')],
                [self._file_job_back(s)],
            ])
        elif action in ('pause-all', 'resume-all'):
            paused = action == 'pause-all'
            staging.set_queue_paused(paused)
            if paused:
                counts = staging.queue_counts()
                notice = (f'⏸ 下载队列已暂停。有 {counts.get("paused", 0)} 项已单独暂停，'
                          f'另有 {counts.get("pending", 0)} 项排队等待。')
                if counts.get('working') or counts.get('pausing'):
                    notice += '\n正在暂停当前下载，已完成的文件会保留。'
            else:
                notice = '▶️ 下载队列已恢复，将按队列顺序继续下载。'
            if args:
                await self._queue_panel(s, args[0], int(args[1]), notice=notice)
            else:
                await self._queue_panel(s, 'download', 1, notice=notice)
        elif action in ('pause', 'resume', 'restart', 'restart-yes'):
            await self._file_control(s, int(args[0]), action)
        elif action == 'discard':
            job = int(args[0])
            await self._confirm(s, ('discard-download', str(job)),
                                f'放弃下载任务 #{job} 并删除它的临时文件和下载进度。确认后无法继续此任务。',
                                ok_label='确认放弃并清理', cancel_action=f'files:job:{job}')
        elif action in ('list', 'toggle'):
            if action == 'toggle':
                file_id, page = args
                if file_id in s.file_selection:
                    s.file_selection.remove(file_id)
                elif staging.get(file_id):
                    s.file_selection.add(file_id)
            else:
                page = args[0]
            await self._file_list(s, staging, int(page))
        elif action in ('clean-selected', 'clean-all'):
            eligible = staging.cleanup_candidates(s.file_selection if action == 'clean-selected' else None)
            s.file_cleanup = frozenset(item['id'] for item in eligible)
            if not eligible:
                await self._file_list(s, staging, 0, notice='没有可清理的文件。')
                return
            size = size_label(sum(item['size'] for item in eligible))
            await self._screen(s, f'🧹 确认清理暂存区\n\n将删除 {len(eligible)} 项，预计释放 {size}。'
                               '\n只清理已下载完成的文件。', [
                                   [('确认删除', 'files:delete'), ('取消', 'files:list:0')]])
            s.expires = time.monotonic() + TTL
        elif action == 'delete':
            try:
                removed, skipped, failed = staging.clean(s.file_cleanup)
            except (OSError, sqlite3.Error):
                logger.warning('暂存文件清理尚未完成', exc_info=True)
                await self._result(s, '暂存文件清理尚未完成，请刷新文件列表后查看。')
                return
            s.file_cleanup = frozenset()
            s.file_selection.clear()
            size = size_label(sum(item['size'] for item in removed))
            await self._screen(s, f'✅ 已清理 {len(removed)} 项，释放 {size}。\n跳过 {skipped} 项，失败 {failed} 项。', [
                [('查看剩余文件', 'files:list:0')], BACK])
        else:
            await self._result(s, '操作已失效，请返回面板。')

    async def download_command(self, event, args):
        uid = event.sender_id
        if event.chat_id != uid:
            await event.respond('请在与 Bot 的私聊中使用 /download。', link_preview=False)
            return
        async with self._lock(uid):
            if not self.allowed(uid):
                return
            current = self.sessions.get(uid)
            s = current if current and not current.prompt_id and not current.result_receipt else Session(uid)
            if current:
                self._end_wait(current)
            s.command, s.stage, s.expires = (), '', 0
            s.file_plan = s.file_range = None
            s.queue_return = 'queue:download:1'
            s.in_channels = False
            if getattr(self.bot, 'file_staging', None) is None:
                await self._result(s, '文件暂存区尚未配置。请为容器挂载 /downloads。')
                return
            if not args:
                await self._files_action(s, ['downloads'])
            elif args == ['tasks']:
                await self._queue_panel(s, 'download', 1)
            elif args[0] in ('pause', 'resume', 'restart'):
                if len(args) == 2 and args[1] == 'all' and args[0] != 'restart':
                    await self._files_action(s, [args[0] + '-all'])
                elif len(args) == 2 and re.fullmatch(r'[1-9][0-9]{0,18}', args[1]) and int(args[1]) < 2**63:
                    await self._files_action(s, args)
                else:
                    await self._result(s, DOWNLOAD_USAGE)
            elif args[0] == 'range':
                if len(args) == 1:
                    await self._files_action(s, ['range'])
                else:
                    await self._file_range_input(s, ' '.join(args[1:]))
            elif DOWNLOAD_RANGE_INPUT.fullmatch(' '.join(args)):
                await self._file_range_input(s, ' '.join(args))
            else:
                await self._file_links_preview(s, args)

    async def _file_range_input(self, s, value):
        parts = value.split()
        try:
            if len(parts) == 2 and all(part.lower().startswith('https://t.me/') for part in parts):
                source, first = parse_link(parts[0])
                other, last = parse_link(parts[1])
                if source != other:
                    source, _ = await self.bot.resolve_channel(parts[0])
                    other, _ = await self.bot.resolve_channel(parts[1])
                    if source != other:
                        raise ValueError('起止链接必须来自同一频道。')
            else:
                matched = DOWNLOAD_RANGE_INPUT.fullmatch(value)
                if not matched:
                    raise ValueError(QUESTIONS['file-range'])
                name, first, last = matched.groups()
                first, last = int(first), int(last)
                if not 0 < first <= last < 2**31 or last - first >= MAX_DOWNLOAD_RANGE:
                    raise ValueError(f'消息 ID 范围无效，每次最多 {MAX_DOWNLOAD_RANGE} 个 ID（含起止）。')
                try:
                    source = parse_reference(name).peer
                except ValueError:
                    channels = [cid for cid, title in self.bot.channel_names.items()
                                if ' '.join(title.split()).casefold() == ' '.join(name.split()).casefold()]
                    if not channels:
                        raise ValueError('找不到此频道名称，请输入数字 ID、@用户名或原帖链接。') from None
                    if len(channels) > 1:
                        s.file_range = first, last
                        rows = [[(self.bot.channel_label(cid, name_limit=32), f'files:range-source:{cid}')]
                                for cid in sorted(channels)[:20]]
                        await self._screen(s, '找到同名频道，请按 ID 选择来源。', [
                            *rows, [('⬅️ 取消并返回', 'files:downloads')],
                        ], replace=True)
                        self._arm_wait(s)
                        return
                    source = channels[0]
            await self._file_preview(s, source=source, first=first, last=last)
        except ValueError as exc:
            await self._result(s, f'❌ {exc}')

    async def _file_links_preview(self, s, links):
        s.file_plan = None
        if len(links) == 1:
            await self._file_preview(s, link=links[0])
            return
        try:
            plan, invalid = await self.bot.file_staging.plan_links(links)
        except ValueError as exc:
            await self._file_link_errors(s, str(exc))
            return
        if invalid:
            await self._file_link_errors(s, '以下链接未能识别：', invalid)
            return
        s.file_plan = plan
        count = len(plan['items'])
        text = (f'📥 多链接下载确认\n已识别 {len(links)} 条链接，来自 {plan["channels"]} 个频道。\n'
                f'去重后共 {count} 个文件，包含 {plan["groups"]} 组相册。')
        await self._screen(s, text, [
            [(f'确认下载（{count} 项）', 'files:submit'), ('修改链接', 'files:link')],
            [('⬅️ 取消并返回', 'files:downloads')],
        ], replace=True)
        self._arm_wait(s)

    async def _file_link_errors(self, s, message, invalid=()):
        lines = [f'❌ {message}']
        for index, link, reason in invalid:
            link = link if len(link) <= 90 else link[:89] + '…'
            lines.append(f'第 {index} 条：{link}\n{reason[:80]}')
        lines.append('请修改链接后重新提交。未创建下载任务。')
        await self._screen(s, '\n\n'.join(lines), [
            [('修改链接', 'files:link'), ('⬅️ 取消并返回', 'files:downloads')],
        ], replace=True)

    async def _file_preview(self, s, **source):
        link = source.get('link')
        try:
            plan = await asyncio.wait_for(self.bot.file_staging.plan(**source), timeout=30)
        except ValueError as exc:
            if link:
                await self._file_link_errors(s, '此链接未能识别：', [(1, link, str(exc))])
            else:
                await self._result(s, f'❌ {exc}')
            return
        except (errors.RPCError, TimeoutError, OSError):
            message = '暂时无法读取源频道，请稍后重试。'
            if link:
                await self._file_link_errors(s, message, [(1, link, '请核对源频道权限。')])
            else:
                await self._result(s, message)
            return
        s.file_plan = plan
        count = len(plan['items'])
        if plan['range']:
            first, last = plan['range']
            text = (f'📥 范围下载确认\n来源：{plan["title"]}（{plan["channel"]}）\n'
                    f'消息 ID：{first}–{last}（含起止）\n共 {count} 个文件，包含 {plan["groups"]} 组相册。')
            if plan['expanded']:
                text += '\n一并下载范围外的相册成员：' + '、'.join(map(str, plan['expanded']))
            rows = [[(f'确认下载（{count} 项）', 'files:submit'), ('修改范围', 'files:range')]]
        else:
            text = f'📥 下载确认\n原帖链接：{plan["link"]}\n已识别 1 条链接，包含 {plan["groups"]} 组相册。'
            if plan['incomplete']:
                text += '\n无法确认相册的全部文件。你可以重试，或只下载当前这一项。'
                rows = [[('只下载此项', 'files:single')]]
            elif plan['groups']:
                text += f'\n已识别为相册，共 {count} 个文件。'
                rows = [[(f'下载整组（{count} 项）', 'files:submit'), ('只下载此项', 'files:single')]]
            else:
                text += f'\n共 {count} 个文件。'
                rows = [[('确认下载', 'files:submit')]]
        await self._screen(s, text, [*rows, [('⬅️ 取消并返回', 'files:downloads')]], replace=True)
        self._arm_wait(s)

    async def _file_list(self, s, staging, page, *, notice=''):
        files, page, total = staging.files(page=page)
        rows, lines = [], [f'暂存文件列表 · {total} 项']
        if notice:
            lines.append(notice)
        for index, item in enumerate(files, start=1):
            key = item['id']
            lines.append(f'{index}. {item["name"]} · {size_label(item["size"])}')
            label = '☑️' if key in s.file_selection else '⬜'
            rows.append([(f'{label} {index}. {item["name"][:40]}', f'files:toggle:{key}:{page}')])
        nav = []
        if page:
            nav.append(('上一页', f'files:list:{page-1}'))
        if (page + 1) * FILE_PAGE_SIZE < total:
            nav.append(('下一页', f'files:list:{page+1}'))
        if nav:
            rows.append(nav)
        if total:
            rows.append([('删除所选', 'files:clean-selected'), ('🧹 清理全部暂存文件', 'files:clean-all')])
        rows.append([('返回下载暂存', 'files:downloads'), *BACK])
        await self._screen(s, '\n'.join(lines), rows)

    async def _queue_panel(self, s, selected, page, *, notice='', send=None, update_job=None):
        view = unified_queue(self.bot, s.owner, selected=selected, page=page, page_size=5)
        page, pages, visible = view['page'], view['pages'], view['items']
        visible_ids = tuple((item['type'], item['id']) for item in visible)
        signature = (view['download_paused'], visible_ids)
        if update_job is not None:
            previous_ids = s.queue_visible[1] if s.queue_visible else ()
            if ('download', update_job) not in visible_ids and ('download', update_job) not in previous_ids:
                return False
        counts = view['counts']
        lines = [f'📋 任务队列 · {QUEUE_FILTERS[selected]}', '',
                 ('队列总计 · ' if selected != 'all' else '') +
                 f'执行中 {counts["active"]} 项 · 排队 {counts["waiting"]} 项 · '
                 f'已暂停 {counts["paused"]} 项 · 待核对 {counts["review"]} 项']
        if notice:
            lines.append(notice)
        if view['forward_stopping'] and selected in ('all', 'forward'):
            lines.append('转发队列正在停止。')
        if view['downloads_configured'] and view['download_paused'] and selected in ('all', 'download'):
            lines.append('⏸ 下载队列当前暂停。')
        if view['download_storage_warning'] and selected in ('all', 'download'):
            lines.append(view['download_storage_warning'])
        if view['followups'] and selected in ('all', 'forward'):
            lines.append(f'已合并后续编辑 {view["followups"]} 项。')
        rows = [[(label, f'queue:{key}:1') for key, label in QUEUE_FILTERS.items() if key != 'held']]
        if view['held_edits'] or selected == 'held':
            rows.append([(f'待映射编辑 {view["held_edits"]} 项', 'queue:held:1')])
        for task in visible:
            label = f'{QUEUE_FILTERS[task["type"]]} #{task["id"]}' if task['id'] is not None else QUEUE_FILTERS[task['type']]
            lines.append(f'\n{QUEUE_ICONS.get(task["bucket"], "•")} {label} · {task["label"]} · {task["status"]}')
            source = task['source'] or task['link'] or ''
            if task.get('target'):
                source = f'{source} → {task["target"]}'
            if source:
                lines.append(queue_excerpt(source, 180))
            if task['type'] == 'download' and task.get('link') and task['link'] != source:
                lines.append(f'原帖链接：{task["link"]}')
            if task['progress']:
                lines.append(queue_excerpt(task['progress'], 180))
            if task['id'] is not None:
                rows.append([(label + ' 详情', f'queue-job:{selected}:{page}:{task["type"]}:{task["id"]}')])
        if not visible:
            lines.append('目前没有等待同步的编辑。' if selected == 'held' else
                         '文件暂存区尚未配置。' if selected == 'download' and not view['downloads_configured']
                         else '当前筛选下队列为空。')
        nav = []
        if page > 1:
            nav.append(('上一页', f'queue:{selected}:{page - 1}'))
        if page < pages:
            nav.append(('下一页', f'queue:{selected}:{page + 1}'))
        if nav:
            rows.append(nav)
        if pages > 1:
            lines.append(f'\n第 {page}/{pages} 页')
        actions = []
        if selected in ('all', 'forward'):
            actions.append(('⏹ 停止任务…', 'ask:stop'))
        actions.append(('清理任务队列', f'queue-cleanup:{selected}:{page}:0'))
        if actions:
            rows.append(actions)
        if selected in ('all', 'download') and view['downloads_configured']:
            action = ('▶️ 恢复全部下载', 'resume-all') if view['download_paused'] else ('⏸ 暂停全部下载', 'pause-all')
            rows.append([(action[0], f'files:{action[1]}:{selected}:{page}')])
        bottom = [('刷新' if selected == 'download' else '🔄 刷新', f'queue:{selected}:{page}')]
        if selected == 'download':
            bottom.append(DOWNLOAD_HISTORY)
            rows.append(bottom)
            bottom = [('返回下载暂存', 'files:downloads')]
        rows.append([*bottom, *BACK])
        text = '\n'.join(lines)
        if update_job is not None and signature == s.queue_visible:
            try:
                await self.bot.client.edit_message(s.owner, s.mid, self._fit(text), parse_mode=None, link_preview=False)
            except errors.MessageNotModified:
                pass
        else:
            await self._screen(s, text, rows, send=send)
        s.queue_visible = signature
        s.stage = f'queue:{selected}:{page}'
        return True

    async def _queue_cleanup(self, s, selected, page, mask, *, preview=False):
        scope = f'{selected}:{page}'
        categories = [kind for bit, kind in enumerate(QUEUE_CLEANUP_LABELS) if mask & (1 << bit)]
        if preview:
            candidates, snapshot = self.bot.task_queue.queue_cleanup(categories)
            total = sum(map(len, candidates.values()))
            detail = '\n'.join(f'{QUEUE_CLEANUP_LABELS[kind]} {len(ids)} 项' for kind, ids in candidates.items())
            back = f'queue-cleanup:{scope}:{mask}'
            if not total:
                await self._screen(s, detail + '\n\n当前所选范围没有可清理的记录。', [[('返回选择', back)]])
                return
            if 'placeholder' in categories:
                detail += '\n\n清理占位帖待核对会结束对应任务的补齐。'
            if 'held' in categories:
                detail += '\n\n清理待映射编辑会放弃这次等待同步。'
            await self._confirm(s, ('queue-cleanup', selected, page, snapshot, *categories),
                                f'共清理 {total} 项\n{detail}\n\n频道帖子和已确认的映射会保留。',
                                ok_label='确认清理', cancel_action=back)
            return
        rows = [[(f'{"☑" if kind in categories else "☐"} {label}', f'queue-cleanup:{scope}:{mask ^ (1 << bit)}')]
                for bit, (kind, label) in enumerate(QUEUE_CLEANUP_LABELS.items())]
        if categories:
            rows.append([('预览清理数量', f'queue-cleanup-preview:{scope}:{mask}')])
        rows.append([('⬅️ 返回队列', f'queue:{scope}')])
        await self._screen(s, '清理任务队列\n\n选择一项或多项，再预览清理数量。', rows)

    async def _forward_job(self, s, job, *, replace_panel=False):
        task = forward_task(self.bot, job)
        back_label = '⬅️ 返回源帖映射' if s.queue_return.startswith('mappings:') else '⬅️ 返回队列'
        back = [(back_label, s.queue_return)]
        if not task:
            await self._screen(s, '任务已离开当前队列，请返回刷新。', [back], replace=replace_panel)
            return
        target_label = '目标频道' if task['bucket'] == 'held' else '目标'
        lines = [f'{QUEUE_ICONS[task["bucket"]]} 转发 #{job} · {task["status"]}', '',
                 f'类型：{task["label"]}', f'来源：{task["source"]}', f'{target_label}：{task["target"]}',
                 f'原帖链接：{task["link"]}']
        controls = []
        if task['bucket'] == 'held':
            lines.append(f'原帖消息 ID：{task["message_id"]}')
            if task['created_at']:
                lines.append(f'开始等待时间：{self._format_timestamp(task["created_at"])}')
            lines.extend((
                '', '原帖已经改过了，Bot 还在等它和目标频道里的一条帖子对应起来。'
                    '比如，原帖刚发出就改了，首次转发可能还在排队。',
                '', '找到对应的目标帖后，Bot 会把原帖的最新内容同步过去。',
            ))
        elif task['bucket'] == 'review':
            review = self.journal.review(job)
            marker = (self.bot.review_placeholders.get(job)
                      if review and review['mode'] == 'monitor_copy' else None)
            if task['count'] is not None:
                lines.append(f'已确认送达 {task["confirmed"]}/{task["count"]} 条。')
            lines.append('请到目标频道核对投递结果。')
            if task['target_url']:
                controls.append(Button.url('打开目标频道', task['target_url']))
            if task['target_posts']:
                controls.append(Button.url('打开已确认目标帖', task['target_posts'][0]))
            if review and review.get('boundary_review'):
                lines.append(task['resolution_hint'])
            elif review and review['mode'] == 'monitor_copy':
                if marker and marker['mid']:
                    lines.append(f'占位帖：消息 #{marker["mid"]}')
                    controls.append(Button.url('打开占位帖', post_url(marker['target'], marker['mid'])))
                if marker and marker['phase'] in ('ready', 'editing', 'link_pending'):
                    label = {'ready': '补齐占位帖…', 'editing': '核对原地编辑…',
                             'link_pending': '更新占位帖链接…'}[marker['phase']]
                    controls.append((label, f'repair:apply:{job}'))
                    if marker['phase'] == 'ready':
                        controls.append(('绑定已有目标帖…', f'repair:bind:{job}'))
                    elif marker['phase'] == 'link_pending':
                        lines.append('正式映射已保存，只需更新占位帖链接。')
                elif marker and marker['phase'] == 'creating':
                    lines.append('占位帖发送结果待核对。请在目标频道核实是否已发出。')
                    controls.append(('绑定已有占位帖…', f'repair:bind:{job}'))
                elif not marker or marker['phase'] in ('new', 'publishing', 'binding'):
                    controls.append(('绑定已有目标帖…', f'repair:bind:{job}'))
                    if (not marker or marker['phase'] == 'new') and not task['confirmed'] and (
                            self.bot.review_placeholders.enabled(review['target_chat_id'])):
                        controls.append(('确认缺失…' if not marker else '重试创建占位帖…', f'repair:missing:{job}'))
        elif task['progress']:
            lines.append(task['progress'])
        if task['status'] == '等待相册补齐':
            lines.append(f'核对相册后，使用 /queue album {job} <实际项数>。')
        rows = [controls[i:i+2] for i in range(0, len(controls), 2)]
        await self._screen(s, '\n'.join(lines), [*rows, back], replace=replace_panel)

    async def _review_action(self, s, verb, job):
        try:
            task = self.bot.review_copy_task(job)
        except ValueError as exc:
            await self._result(s, f'❌ {exc}')
            return
        if task.boundary_review:
            await self._result(s, '请先核实原帖的发布时间，再按任务详情中的命令确认。')
            return
        if verb == 'bind':
            s.review_job = job
            await self._prompt(s, 'review-bind')
            return
        marker = self.bot.review_placeholders.get(job)
        label = self.bot.channel_label(task.target_chat_id)
        if verb == 'missing':
            detail = (f'请先核对「{label}」，确认任务 #{job} 的全部原内容均未送达。'
                      '\n确认后会发送一条静默占位帖。')
            ok = '确认创建占位帖'
        elif marker and marker['phase'] == 'ready' and marker['album']:
            detail = (f'相册共 {len(marker["members"])} 项。确认后将整组发布到「{label}」，'
                      f'并在占位帖 #{marker["mid"]} 写回相册链接。')
            ok = '确认发布整组'
        elif marker and marker['phase'] == 'ready':
            detail = f'将原地补齐「{label}」的消息 #{marker["mid"]}。完成后保留原消息 ID。'
            ok = '确认补齐'
        elif marker and marker['phase'] in ('editing', 'link_pending'):
            detail = f'将核对「{label}」中占位帖 #{marker["mid"]} 的状态并保存结果。'
            ok = '确认核对'
        else:
            await self._result(s, '占位状态已变化，请从任务队列重新打开。')
            return
        await self._confirm(s, ('review-repair', verb, str(job)), detail,
                            ok_label=ok, cancel_action=s.queue_return)

    async def _file_history(self, s, page, notice=''):
        page_size = 5
        staging = self.bot.file_staging
        records = staging.completed_jobs(s.owner, page_size + 1, (page - 1) * page_size)
        if page > 1 and not records:
            page = 1
            records = staging.completed_jobs(s.owner, page_size + 1, 0)
        lines = ['📥 下载记录', '']
        if notice:
            lines.append(notice)
        rows = []
        for record in records[:page_size]:
            task = download_row(record, False)
            label = f'下载 #{record.id}'
            lines.append(f'{label} · {task["label"]} · {task["status"]}')
            if task['source']:
                lines.append(queue_excerpt(task['source'], 180))
            if record.link:
                lines.append(f'原帖链接：{record.link}')
            lines.append(f'结束时间：{self._format_timestamp(record.finished_at)}')
            rows.append([(label + ' 详情', f'files:job:{record.id}')])
        if not records:
            lines.append('暂无已完成的下载。')
        nav = []
        if page > 1:
            nav.append(('上一页', f'files:history:{page - 1}'))
        if len(records) > page_size:
            nav.append(('下一页', f'files:history:{page + 1}'))
        if nav:
            rows.append(nav)
        if records:
            rows.append([('清理全部记录…', 'files:clear-history')])
        s.queue_return = f'files:history:{page}'
        rows.extend([[('查看任务队列', 'queue:download:1'), ('返回下载暂存', 'files:downloads')], BACK])
        await self._screen(s, '\n'.join(lines), rows)

    def _file_job_back(self, s):
        label = '⬅️ 返回下载记录' if s.queue_return.startswith('files:history:') else '⬅️ 返回队列'
        return (label, s.queue_return)

    async def _file_job_list(self, s, notice):
        if s.queue_return.startswith('files:history:'):
            await self._file_history(s, int(s.queue_return.rsplit(':', 1)[1]), notice)
        else:
            _, selected, page = s.queue_return.split(':')
            await self._queue_panel(s, selected, int(page), notice=notice)

    async def _file_job(self, s, job, notice=''):
        try:
            record = self.bot.file_staging.job(s.owner, job)
        except ValueError as exc:
            await self._file_job_list(s, f'❌ {exc}')
            return
        rows = []
        if record.state in ('pending', 'working'):
            rows.append([('⏸ 暂停下载', f'files:pause:{job}')])
        if record.state in ('paused', 'failed'):
            rows.append([('▶️ 恢复下载', f'files:resume:{job}'), ('🔄 重新开始…', f'files:restart:{job}')])
            rows.append([('放弃任务并清理…', f'files:discard:{job}')])
        if record.state == 'done':
            if not s.queue_return.startswith('files:history:'):
                s.queue_return = 'files:history:1'
            rows.append([('🔄 重新下载…', f'files:restart:{job}'), ('清理这条记录…', f'files:clear-record:{job}')])
        if record.link or record.plan.get('links') or record.plan.get('range'):
            rows.append([('查看原帖链接', f'files:links:{job}')])
        rows.append([('刷新', f'files:job:{job}'), self._file_job_back(s)])
        await self._screen(s, self._file_job_text(record, notice), rows)
        s.stage = f'file-job:{job}'

    async def _file_control(self, s, job, action):
        staging = self.bot.file_staging
        try:
            record = staging.job(s.owner, job)
            if action == 'restart':
                if record.state not in ('paused', 'failed', 'done'):
                    raise ValueError('任务当前不能重新下载。')
                text = (f'将为任务 #{job} 创建新的下载任务，已暂存的文件会保留。' if record.state == 'done'
                        else f'将从第 1 项重新下载任务 #{job}。确认后会清除本次未完成任务的暂存进度。')
                await self._screen(s, text, [[('确认重新下载', f'files:restart-yes:{job}'),
                                             ('⬅️ 取消并返回', f'files:job:{job}')]])
                self._arm_wait(s)
                return
            if action == 'restart-yes':
                new_job = staging.control(s.owner, job, 'restart')
                if record.state == 'done':
                    s.queue_return = 'queue:download:1'
                await self._file_job(s, new_job, f'🔄 下载任务 #{new_job} 已入队，将从第 1 项开始。')
                return
            state = staging.control(s.owner, job, action)
        except ValueError as exc:
            await self._file_job_list(s, f'❌ {exc}')
            return
        if action == 'pause':
            notice = (f'正在暂停下载任务 #{job}，已完成的文件会保留。' if state == 'pausing'
                      else f'⏸ 下载任务 #{job} 已暂停。')
        elif staging.queue_paused():
            notice = f'下载任务 #{job} 已重新入队。下载队列当前暂停，恢复后将开始处理。'
        elif record.plan.get('items') and record.completed == len(record.plan['items']):
            notice = f'▶️ 下载任务 #{job} 已重新入队，将整理已完成的文件。'
        else:
            notice = f'▶️ 下载任务 #{job} 已重新入队，将从第 {record.completed + 1} 项继续。'
        await self._file_job(s, job, notice)

    @staticmethod
    def _format_timestamp(value):
        if value is None:
            return '未记录'
        return datetime.fromtimestamp(value).astimezone().strftime('%Y-%m-%d %H:%M:%S %z')

    def _file_job_text(self, record, notice=''):
        paused = self.bot.file_staging.queue_paused()
        task = download_row(record, paused, detail=True)
        lines = [f'📥 下载 #{record.id} · {task["status"]}', '']
        if notice:
            lines.append(notice)
        if paused and record.state != 'done':
            lines.append('⏸ 下载队列当前暂停。')
        if task['source']:
            lines.append(f'来源：{task["source"]}')
        if record.plan.get('range') and task['links']:
            lines.append('原帖范围：' + ' → '.join(task['links']))
        elif record.link:
            lines.append(f'原帖链接：{record.link}')
        elif not task['links']:
            lines.append('原帖链接：未记录')
        lines.append(f'提交时间：{self._format_timestamp(record.created_at)}')
        if record.state in ('done', 'failed'):
            lines.append(f'结束时间：{self._format_timestamp(record.finished_at)}')
        if task['progress']:
            lines.append(f'进度：{task["progress"]}')
        if record.state == 'paused' and record.completed < task['count']:
            lines.append(f'恢复后将从第 {record.completed + 1} 项继续。')
        if record.result and record.result not in (task['progress'], notice):
            lines.append(record.result)
        return '\n'.join(lines)

    async def file_download_progress(self, owner, job, progress):
        async with self._lock(owner):
            s = self.sessions.get(owner)
            if not self.allowed(owner) or not s or not s.mid:
                return False
            if s.stage.startswith(('queue:all:', 'queue:download:')):
                _, selected, page = s.stage.split(':')
                return await self._queue_panel(s, selected, int(page), update_job=job)
            if s.stage not in (f'file-wait:{job}', f'file-job:{job}'):
                return False
            if s.stage == f'file-job:{job}':
                record = self.bot.file_staging.job(owner, job)
                if record.state != 'working':
                    await self._file_job(s, job, progress)
                    return True
                text = self._file_job_text(record)
            else:
                text = f'📥 下载任务 #{job}\n\n{progress}'
            try:
                # Omit reply markup so existing callback buttons keep their original tokens.
                await self.bot.client.edit_message(owner, s.mid, self._fit(text), parse_mode=None, link_preview=False)
            except errors.MessageNotModified:
                pass
            return True

    async def file_download_ready(self, owner, job, result):
        async with self._lock(owner):
            s = self.sessions.get(owner)
            if not self.allowed(owner) or not s:
                return False
            if s.stage == f'file-job:{job}' and s.mid:
                await self._file_job(s, job, result)
                return True
            if s.stage.startswith(('queue:all:', 'queue:download:')) and s.mid:
                _, selected, page = s.stage.split(':')
                return await self._queue_panel(s, selected, int(page), update_job=job,
                                               notice=f'✅ 下载 #{job} 已完成，可在「下载记录」查看。')
            if s.stage != f'file-wait:{job}':
                return False
            old_choices = s.choices
            try:
                await self._screen(s, f'✅ 文件任务 #{job}\n{result}', [
                    [DOWNLOAD_HISTORY, ('暂存文件列表', 'files:list:0')],
                    [('返回下载暂存', 'files:downloads')], BACK])
            except Exception:
                s.choices = old_choices
                logger.warning('未能刷新已完成的下载面板', exc_info=True)
                return False
            s.stage = ''
            return True

    def _snapshot(self, cmd):
        if cmd[0] == 'pairs' or (cmd[0] == '/resync' and self.bot.strict_pairs):
            return ('pairs', self.bot.pairing_revision)
        if cmd[0] in ('/forwardto', '/export_range', '/resync'):
            return self.bot.target_chat_id
        if cmd[0] == '/monitor':
            return tuple(self.bot.monitor_chat_ids)
        return None

    async def _prompt(self, s, stage, *, reply_to=None):
        s.stage = stage
        text = PROMPT + QUESTIONS[stage]
        if stage == 'sync':
            target = ('目标按源频道配对自动选择。' if self.bot.strict_pairs
                      else f'当前目标：{self.bot.channel_label(s.guard)}')
            await self._prompt_with_cancel(s, text, f'🔄 手动同步\n\n可更新已映射的目标帖，或打开待核对任务。输入 5 分钟内有效。\n{target}')
            return
        if stage == 'review-bind':
            await self._prompt_with_cancel(s, text, '绑定已有目标帖。请先在频道里核对内容。', cancel_action=s.queue_return)
            return
        if stage in ('file-download', 'file-range'):
            await self._prompt_with_cancel(
                s, text, '📥 下载暂存\n\n输入 5 分钟内有效。',
                cancel_action='files:downloads',
            )
            return
        if stage in ('export', 'end'):
            step = '起始链接' if stage == 'export' else '结束链接'
            text += f'\n当前目标：{self.bot.channel_label(s.guard)}'
            await self._prompt_with_cancel(s, text, f'📦 批量转发 · {step}\n\n输入 5 分钟内有效。', reply_to=reply_to)
            return
        await self._prompt_with_cancel(
            s, text, f'{CHANNEL_INPUT_TITLES[stage]}\n\n输入 5 分钟内有效。',
            reply_to=reply_to, cancel_action='channels',
        )

    async def _prompt_with_cancel(self, s, text, description, *, reply_to=None, actions=(), cancel_action='home'):
        client = self.bot.client
        rows = ([actions] if actions else []) + [[('⬅️ 取消并返回', cancel_action)]]
        controls = await client.send_message(
            s.owner, PROMPT + description,
            buttons=self._keyboard(s, rows), parse_mode=None, link_preview=False,
        )
        try:
            self.journal.stage_panel(self.bot_id, s.owner, controls.id, 'sync-controls')
            # ForceReply must be the last new message so Telegram focuses the reply composer.
            prompt = await client.send_message(s.owner, text, buttons=Button.force_reply(single_use=True),
                                               link_preview=False, reply_to=reply_to)
            await self._activate(s, prompt.id, 'prompt', controls_mid=controls.id)
        except Exception:
            if s.sync_controls_mid != controls.id:
                try:
                    await client.delete_messages(s.owner, [controls.id])
                    self.journal.forget_retired_panel(self.bot_id, s.owner, controls.id)
                except Exception:
                    logger.warning('未能清理未完成的输入按钮', exc_info=True)
            raise
        s.prompt = prompt
        self._arm_wait(s)

    async def remind_if_waiting(self, event):
        """An unthreaded, otherwise ignored text is not consent to run a panel action."""
        uid = event.sender_id
        if uid != event.chat_id or not self.allowed(uid) or getattr(event.message, 'reply_to_msg_id', None):
            return
        s = self.sessions.get(uid)
        if s and s.prompt_id and time.monotonic() < s.expires:
            await self._error_notice(event.respond, '↩️ 这条消息没有回复到输入提示，未执行操作。请对「⌨️ 管理面板输入」那条消息点「回复」，再发送内容。',
                                reply_to=event.message.id)

    async def reply(self, event):
        """Return True for a panel input, including stale replies; never reinterpret one as a post."""
        uid = event.sender_id
        reply_id = getattr(event.message, 'reply_to_msg_id', None)
        if not reply_id or uid != event.chat_id or not uid or uid <= 0:
            return False
        async with self._lock(uid):
            s = self.sessions.get(uid)
            if self.journal.panel_reply_handled(self.bot_id, uid, event.message.id):
                return True
            value = (event.raw_text or '').strip()
            invalid_input = event.message.forward or (event.message.media and not isinstance(
                event.message.media, types.MessageMediaWebPage))
            if not s or not s.prompt_id or reply_id not in (s.prompt_id, s.sync_controls_mid):
                try:
                    original = await event.get_reply_message()
                except Exception:
                    original = None
                missing = original is None or isinstance(original, types.MessageEmpty)
                if not missing and (not original.out or not (original.raw_text or '').startswith(PROMPT)):
                    return False
                if self.allowed(uid):
                    self.journal.remember_panel_reply(self.bot_id, uid, event.message.id)
                    if value != '取消' or invalid_input:
                        text = ('无法识别被回复的消息，原提示可能已失效。未执行或投稿，请重新打开面板或单独发送。'
                                if missing else '此输入提示已失效，未执行或投稿。请使用最新面板。')
                        await self._error_notice(event.respond, text, reply_to=event.message.id,
                                                 buttons=return_panel_buttons())
                return True
            if not self.allowed(uid):
                return True
            self.journal.remember_panel_reply(self.bot_id, uid, event.message.id)
            self._end_wait(s)  # a second reply cannot consume the same prompt
            result = partial(self._input_result, s, event)
            try:
                if time.monotonic() >= s.expires:
                    await result('⌛ 输入已过期，未执行或投稿。')
                elif invalid_input:
                    await result('请回复纯文本或原帖链接，不要转发消息。未执行或投稿。')
                else:
                    await self._submit(s, event, value, result)
            except Exception:
                await self._unavailable(s)
            return True

    def _is_post(self, value):
        if len(value.split()) != 1:
            return False
        src, mid = self.post_link(value)
        return src is not None and self.source_id(str(src)) is not None and mid is not None and 0 < mid < 2**31

    async def _submit(self, s, event, value, result):
        stage = s.stage
        if value == '取消':
            await result('已取消。', receipt_kind='command')
            return
        if stage == 'mapping-retention':
            page, previous = s.guard
            if not re.fullmatch(r'[0-9]{1,5}', value) or int(value) > 36500:
                await self._mapping_retention_input(s, page, notice='请输入 0 到 36500 之间的整数。')
                return
            days = int(value)
            if days == 0:
                detail = '将映射设为永久保留吗？保存后，Bot 会停止按天数自动清理映射。'
            else:
                detail = (f'将映射保留时间设为 {days} 天吗？已经超过 {days} 天的记录会在接下来的检查中清理。'
                          '帖子会保留，Bot 将无法再通过这些记录找到目标帖来同步编辑。')
            await self._confirm(s, ('set-mapping-retention', days, previous, page), detail,
                                event=event, ok_label='确认保存', cancel_action=f'mappings:{page}')
            return
        if stage == 'syncpace-input':
            target, page, previous = s.guard
            try:
                self.bot.set_sync_pacing(target, parse_sync_pacing_seconds(value), previous=previous)
            except ValueError as exc:
                await self._sync_pacing_input(s, target, page, notice=str(exc))
            else:
                s.stage, s.guard, s.expires = '', None, 0
                notice = sync_pacing_label(target) + '已保存'
                if target:
                    await self._sync_pacing_targets(s, page, notice=notice)
                else:
                    await self._sync_pacing_settings(s, page, notice=notice)
            return
        if stage == 'review-bind':
            try:
                task = self.bot.review_copy_task(s.review_job)
                ref = parse_reference(value)
                target, _ = await self.bot.resolve_channel(value)
                if target != task.target_chat_id or ref.post is None:
                    raise ValueError('请提供本任务目标频道内的帖子链接。')
            except ValueError as exc:
                await result(f'❌ {exc}')
                return
            await self._confirm(s, ('review-repair', 'bind', str(task.job_id), str(ref.post)),
                                f'将核对目标消息 #{ref.post} 和源内容，再保存映射或占位记录。',
                                event=event, ok_label='确认绑定', cancel_action=s.queue_return)
            return
        if stage == 'file-download':
            s.stage, s.expires = '', 0
            await self._file_links_preview(s, value.split())
            return
        if stage == 'file-range':
            s.stage, s.expires = '', 0
            await self._file_range_input(s, value)
            return
        if ((stage == 'sync' and self._snapshot(('/resync',)) != s.guard)
                or (stage in ('export', 'end') and self.bot.target_chat_id != s.guard)):
            await result('目标频道已改变，请重新开始。')
            return
        if stage in ('pair-add', 'pair-edit'):
            action = stage.removeprefix('pair-')
            try:
                if action == 'add':
                    values = value.replace('，', ',').split(',')
                    if len(values) != 2:
                        raise ValueError('请用逗号分隔源频道和目标频道。')
                    source, source_title = await self.bot.resolve_channel(values[0])
                    target_value = values[1]
                else:
                    source, source_title, target_value = s.pair_source, '', value
                target, target_title = await self.bot.resolve_channel(target_value)
            except ValueError as exc:
                await result(f'❌ {exc}')
                return
            if s.pair_revision != self.bot.pairing_revision:
                await result('频道配对已改变，请重新开始。')
                return
            source_label = f'{source_title}（{source}）' if source_title else self.bot.channel_label(source)
            target_label = f'{target_title}（{target}）' if target_title else self.bot.channel_label(target)
            s.pair_titles = source_title, target_title
            label = '新增配对' if action == 'add' else '更改配对'
            await self._confirm(s, ('pairs', action, str(source), str(target)),
                                f'{label}：{source_label} → {target_label}。'
                                '\n请核对频道，Bot 尚未验证读写权限。', event=event)
        elif stage == 'sync':
            if self._is_post(value):
                await self._execute(s, event, ('/resync', value), s.guard, result)
            else:
                await result('❌ 链接无效，未加入同步队列。请重新点「手动同步」，回复源频道原帖链接，如 https://t.me/c/1234567890/42。')
        elif stage in ('export', 'end') and self._is_post(value):
            if stage == 'export':
                s.start_link = value
                await self._prompt(s, 'end', reply_to=event.message.id)
            else:
                cmd = ('/export_range', s.start_link, value)
                src, first, last, error = self.export_range(cmd)
                if not error:
                    await self._confirm(s, cmd,
                                        f'源频道：{self.bot.channel_label(src)}\n'
                                        f'目标频道：{self.bot.channel_label(s.guard)}\n消息 ID 范围：{first} 至 {last}',
                                        event=event)
                else:
                    await result('❌ 起止链接必须是同一频道的有效原帖，并按 ID 升序填写。未入队。')
        elif stage in ('target', 'add'):
            try:
                cid, title = await self.bot.resolve_channel(value)
            except ValueError as exc:
                await result(f'❌ {exc}')
                return
            label = f'{title}（{cid}，权限未验证）' if title else self.bot.channel_label(cid)
            if stage == 'target':
                current = self.bot.channel_label(self.bot.target_chat_id) if self.bot.target_chat_id else '未设置'
                await self._confirm(s, ('/forwardto', str(cid)), f'更换默认目标：{current} → {label}', event=event)
            elif title:
                await self._confirm(s, ('/monitor', 'add', str(cid)), f'添加监听：{label}', event=event)
            else:
                await self._execute(s, event, ('/monitor', 'add', str(cid)), self._snapshot(('/monitor',)), result)
        else:
            await result('❌ 输入无效，未执行或投稿。请从面板重新开始。')

    async def _confirm(self, s, cmd, detail, *, event=None, ok_label='确认执行', cancel_action='cancel'):
        s.command, s.guard = cmd, self._snapshot(cmd)
        cancel_label = '⬅️ 取消并返回' if cmd[0] in ('/export_range', 'update', 'review-repair', 'queue-cleanup') else '取消'
        text = f'⚠️ 待确认 · 尚未执行\n\n{detail}\n\n请在 5 分钟内选择「{ok_label}」或「{cancel_label}」。'
        rows = [[(ok_label, 'confirm'), (cancel_label, cancel_action)]]
        if event is not None:
            # Put the actionable card next to the input, not above the ForceReply prompt.
            try:
                card = await event.respond(text, reply_to=event.message.id, buttons=self._keyboard(s, rows),
                                           parse_mode=None, link_preview=False)
            except Exception:
                logger.warning('确认卡片发送失败，尝试更新原面板', exc_info=True)
            else:
                await self._activate(s, card.id, 'panel')
                self._arm_wait(s)
                return
        await self._screen(s, text, rows)
        self._arm_wait(s)

    async def _result(self, s, text, **kwargs):
        s.command, s.stage, s.expires = (), '', 0
        await self._screen(s, text, [s.back])

    async def _confirmed_result(self, s, text, **kwargs):
        # Update the clicked card. If it disappeared, deliver the actual result, not a retry.
        try:
            await self._result(s, text)
        except Exception:
            logger.warning('确认结果未能写入面板，改发新面板', exc_info=True)
            await self._screen(s, text, [s.back], replace=True)

    async def _input_result(self, s, event, text, *, link_preview=False, receipt_kind='error'):
        try:
            receipt = await event.respond(self._fit(text), reply_to=event.message.id,
                                          buttons=self._keyboard(s, [s.back]), parse_mode=None, link_preview=link_preview)
        except Exception:
            logger.warning('输入回执发送失败，尝试单独发送结果', exc_info=True)
            await self._result(s, text)
            return
        s.command, s.stage, s.expires = (), '', 0
        await self._activate(s, receipt.id, 'receipt')
        self.bot.schedule_panel_receipt(receipt, receipt_kind)

    async def _execute(self, s, event, cmd, guard, result):
        if not cmd or not self.allowed(s.owner) or self._snapshot(cmd) != guard:
            await result('配置已改变或操作已失效。未执行，请重新开始。')
            return
        s.command, s.expires = (), 0
        if cmd[0] == 'listener':
            try:
                await self.bot.switch_listener(cmd[1], cmd[2])
                notice = '已切换监听引擎。'
            except ValueError as exc:
                notice = str(exc)
            except (OSError, sqlite3.Error):
                notice = '监听设置保存失败，请检查数据卷。'
            await self._sync_pacing_settings(s, notice=notice)
            return
        if cmd[0] == 'placeholder-config':
            target, enabled = map(int, cmd[1:])
            if target not in self.bot.placeholder_targets():
                await result('目标频道配置已改变，请重新选择。')
            else:
                self.bot.review_placeholders.set_enabled(target, bool(enabled))
                await self._placeholder_settings(s)
            return
        if cmd[0] == 'review-repair':
            verb, job, *args = cmd[1:]
            service = self.bot.review_placeholders
            try:
                task = self.bot.review_copy_task(int(job))
                if verb == 'missing':
                    await service.confirm_missing(task)
                    await self._forward_job(s, task.job_id)
                    return
                if verb == 'bind':
                    notice = await service.bind(task, int(args[0]))
                    if self.journal.review(task.job_id):
                        await self._forward_job(s, task.job_id)
                        return
                else:
                    url = await service.repair(task)
                    notice = f'转发任务 #{job} 已补齐，正式映射已保存。\n目标帖：{url}'
            except SyncWriteDeferred as exc:
                seconds = max(1, math.ceil(exc.ready_at - time.time()))
                await result(f'⏳ 这条转发还需要等待 {seconds} 秒，请到时再试。')
            except ValueError as exc:
                await result(f'⚠️ {exc}')
            except (errors.RPCError, OSError, TimeoutError, sqlite3.Error):
                logger.warning('占位任务 #%s 的操作未完成', job, exc_info=True)
                await result('⚠️ 暂未确认操作结果，请回到待核对任务查看。')
            else:
                await result(f'✅ {notice}')
            return
        if cmd[0] == 'update':
            version, digest = cmd[1:]
            try:
                queue = self.bot.task_queue.get_queue_status()
                if queue['queue_size'] or queue['current_task']:
                    raise ValueError('转发队列有任务，请处理完再更新。')
                if self.bot.file_staging and self.bot.file_staging.has_pending():
                    raise ValueError('有未完成的文件任务，请处理完再更新。')
                update_bridge.submit(self.update_root, s.owner, version, digest)
            except ValueError as exc:
                await result(f'❌ {exc}')
            except (OSError, sqlite3.Error):
                await result('❌ 无法核对任务或提交更新，请查看宿主机更新服务。')
            else:
                await result(f'更新到 {version} 已受理。更新结果会在 Bot 恢复后通知你。')
            return
        if cmd[0] == 'pairs':
            source_title, target_title = s.pair_titles
            s.pair_titles = ('', '')
            try:
                self.bot.change_channel_pair(cmd[1], *(int(cid) for cid in cmd[2:]), expected=guard[1],
                                             source_title=source_title, target_title=target_title)
            except ValueError as exc:
                await result(f'❌ {exc}')
            else:
                await result('✅ 频道配对已更新。')
            return
        if cmd == ('clear_mappings',):
            try:
                removed = await self.bot.clear_monitor_mappings()
            except ValueError as exc:
                await result(str(exc))
            else:
                await result(f'✅ 已清理 {removed} 条源帖映射。')
            return
        if cmd[0] == 'queue-cleanup':
            selected, page, snapshot, *categories = cmd[1:]
            try:
                removed = await self.bot.task_queue.confirm_queue_cleanup(categories, snapshot)
            except ValueError as exc:
                notice = str(exc)
            except (sqlite3.Error, OSError):
                logger.warning('队列清理未全部完成', exc_info=True)
                notice = '清理未全部完成，请重新预览。'
            else:
                detail = '、'.join(f'{QUEUE_CLEANUP_LABELS[kind]} {count} 项' for kind, count in removed.items())
                notice = f'已清理 {sum(removed.values())} 项（{detail}）。'
            await self._queue_panel(s, selected, page, notice=notice)
            return
        if cmd[0] == 'set-mapping-retention':
            days, previous, page = cmd[1:]
            try:
                await self.bot.set_monitor_mapping_retention(days, previous=previous)
            except ValueError as exc:
                await self._mapping_retention_input(s, page, notice=str(exc))
            else:
                s.stage, s.guard = '', None
                text, rows = await self.mappings_view(page)
                await self._screen(s, '已保存。Bot 和 WebUI 都会使用这个设置。\n\n' + text, rows, parse_mode='html')
            return
        if cmd[0] == 'clear-download-history':
            staging = self.bot.file_staging
            if staging is None:
                await result('文件暂存区尚未配置。')
                return
            try:
                removed = staging.clear_completed_jobs(s.owner, tuple(map(int, cmd[1:])))
            except (OSError, sqlite3.Error):
                logger.warning('清理下载记录失败', exc_info=True)
                await result('下载记录暂时无法清理，请稍后重试。')
                return
            notice = f'✅ 已清理 {removed} 条下载记录。' if removed else '所选记录已不在下载记录中。'
            await self._file_job_list(s, notice)
            return
        if cmd[0] == 'discard-download':
            staging = self.bot.file_staging
            if staging is None:
                await result('文件暂存区尚未配置。')
                return
            job = int(cmd[1])
            try:
                staging.control(s.owner, job, 'discard')
            except ValueError as exc:
                await self._file_job_list(s, f'❌ {exc}')
            except (OSError, sqlite3.Error):
                logger.warning('清理未完成下载任务 %s 失败', job, exc_info=True)
                await result('临时文件暂时无法清理，请稍后重试。')
            else:
                await self._file_job_list(s, f'已放弃下载任务 #{job} 并清理临时文件。')
            return
        if cmd[:2] == ('/monitor', 'add'):
            result = partial(result, receipt_kind='command')
        async def open_review(job):
            s.queue_return = 'queue:review:1'
            await self._forward_job(s, job, replace_panel=True)

        if cmd[0] == '/resync':
            await self.bot.run_admin_action(event, list(cmd), result, panel_feedback=True, review_panel=open_review)
        else:
            await self.bot.run_admin_action(event, list(cmd), result, panel_feedback=True)
