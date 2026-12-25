import os
import re
import json
import hashlib
import logging
import math
from logging.handlers import RotatingFileHandler
import asyncio
import time
import sys
from collections import deque
from itertools import islice
from contextlib import asynccontextmanager, closing, contextmanager, nullcontext
from pathlib import Path
from textwrap import wrap
from urllib.parse import parse_qsl
import tempfile
import secrets
import signal
import socket
import sqlite3
import threading
from pyrogram import __version__ as KURIGRAM_VERSION, errors, utils
from pyrogram.raw import functions, types
from typing import Awaitable, Callable, Optional
from dataclasses import dataclass, replace
from datetime import datetime
from enum import Enum
from functools import partial

from forward_records import (Delivery, UNKNOWN, FAILED, MANUAL_TDL_ROUTE,
                             confirmed_target_count, counts as delivery_counts, post_url)
from channel_input import MAX_CHANNEL_ID, numeric_channel, parse_reference
import manual_forward
import relay_delivery
from delivery_review import COPY_WAIT, REJECTED as DEFINITELY_REJECTED, DeliveryReview
import accounts
from admission_alerts import AdmissionAlerts, read_receipts, storage_error
from admin_panel import (
    SYNC_PACING_HELP, SYNC_PACING_MAX, SYNC_PACING_SECONDS_ERROR, AdminPanel, Session as PanelSession,
    parse_sync_pacing_seconds, return_panel_buttons, sync_pacing_label,
)
from file_staging import size_label, tdl_transfer_bytes
from queue_view import QUEUE_CLEANUP_LABELS, queue_excerpt, render_queue_status
from task_journal import SyncWriteDeferred, TaskJournal
from telegram_client import AUTOMATIC_CURSOR, EventKind, FLOOD_WAIT, SERVER_ERRORS, MessageEvent, RelayClient, input_media
from monitor_clone import AlbumNotReady, read_members, media_key, source_posts, upload_batch, uploaded_media_key, publish_request, receipt_pairs

# ─────────────────────────── Logging ───────────────────────────
logger = logging.getLogger(__name__)


def configure_logging() -> None:
    handlers = [logging.StreamHandler()]
    try:
        handlers.append(RotatingFileHandler("bot.log", maxBytes=5 * 1024 * 1024, backupCount=3,
                                            encoding="utf-8", errors="backslashreplace"))
    except OSError as exc:
        file_error = type(exc).__name__
    else:
        file_error = None
    logging.basicConfig(format='%(asctime)s - %(levelname)s - %(message)s', level=logging.INFO, handlers=handlers)
    logging.getLogger('pyrogram').setLevel(logging.WARNING)
    logging.getLogger('asyncio').setLevel(logging.WARNING)
    if file_error:
        logger.warning("无法打开 bot.log（%s），日志仅写入标准错误", file_error)


if __name__ == "__main__":
    configure_logging()
    logger.info("[启动/环境] Python %s | Kurigram %s | SQLite %s | 本地时区 %s；开始读取配置",
                sys.version.split()[0], KURIGRAM_VERSION, sqlite3.sqlite_version, time.strftime('%Z %z'))

# ─────────────────────────── Config ────────────────────────────
try:
    API_ID = int(os.getenv("API_ID") or 0)
except ValueError:
    raise SystemExit("配置错误：API_ID 必须是正整数") from None
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
USER_SESSION_STRING = os.getenv("KURIGRAM_USER_SESSION_STRING", "").strip()
USER_SESSION_FILE = os.getenv("KURIGRAM_USER_SESSION_FILE", "").strip()
USER_MONITOR_ENABLED = os.getenv("USER_MONITOR_ENABLED", "1").lower() not in ("0", "false", "no", "off")
TDL_PATH = "/usr/local/bin/tdl"
MONITOR_TDL_FALLBACK = os.getenv("MONITOR_TDL_FALLBACK", "").strip().lower() in ("1", "true", "yes", "on")
MANUAL_FORWARD_MODE = (os.getenv('MANUAL_FORWARD_MODE') or 'auto').strip().lower()
if MANUAL_FORWARD_MODE not in ('auto', 'tdl'):
    raise SystemExit('MANUAL_FORWARD_MODE 必须为 auto 或 tdl')
FORWARD_LOG_FILE = os.getenv("FORWARD_LOG_FILE") or "forward_history.json"
FORWARD_LOG_MAX_DAYS = 7  # 保留最近7天
MONITOR_MAP_FILE = os.getenv("MONITOR_MAP_FILE", "").strip() or "monitor_message_map.sqlite3"
MONITOR_ADMISSION_DELAYS = (1, 3)
MONITOR_ALERT_WINDOW = 1.0
MANUAL_ALBUM_CACHE_SIZE = 500
BOT_MESSAGE_CACHE_SIZE = 1024
MONITOR_ALBUM_WAIT = 1.0  # seconds from the first grouped NewMessage
MONITOR_ALBUM_RECHECK = 60  # seconds between source reads for parked albums
USER_MONITOR_RETRY_SECONDS = 30
MONITOR_CLEANUP_INTERVAL = 86400
try:
    MONITOR_MAP_RETENTION_DAYS = int(os.getenv("MONITOR_MAP_RETENTION_DAYS") or 7)
    if not 0 <= MONITOR_MAP_RETENTION_DAYS <= 36500:
        raise ValueError
except ValueError:
    raise SystemExit("MONITOR_MAP_RETENTION_DAYS 必须是 0 到 36500 之间的整数（0 表示不清理）") from None
TELEGRAM_LINK_PATTERN = re.compile(
    r"https://t\.me/(?:c/[1-9][0-9]*|(?!c/)[A-Za-z0-9_]+)/[1-9][0-9]*(?=/(?:[?#\s]|$)|(?![A-Za-z0-9_/%-]))"
)
EXCLUDE_KEYWORDS = ["addlist"]
AUTO_DELETE_BOT_MESSAGES = os.getenv("AUTO_DELETE_BOT_MESSAGES", "1").lower() not in ("0", "false", "no", "off")


def delete_delay(name: str, default: int, *, zero="不删除") -> int:
    value = os.getenv(name, '').strip()
    if not value:
        return default
    if not re.fullmatch(r'[0-9]{1,10}', value) or int(value) > 2_147_483_647:
        raise SystemExit(f"配置错误：{name} 必须是 0 到 2147483647 之间的秒数（0 表示{zero}）")
    return int(value)


AUTO_DELETE_STATUS_SECONDS = delete_delay("AUTO_DELETE_STATUS_SECONDS", 300)
AUTO_DELETE_COMMAND_SECONDS = delete_delay("AUTO_DELETE_COMMAND_SECONDS", 120)
AUTO_DELETE_ERROR_SECONDS = delete_delay("AUTO_DELETE_ERROR_SECONDS", 600)
AUTO_DELETE_SYNC_RECEIPT_SECONDS = delete_delay("AUTO_DELETE_SYNC_RECEIPT_SECONDS", 0)
TDL_TIMEOUT_SECONDS = delete_delay("TDL_TIMEOUT_SECONDS", 7200, zero="不限时")
STATUS_RPC_TIMEOUT = 5
TDL_REAP_GRACE_SECONDS = 5


def monitor_visual_media(media) -> Optional[types.InputMediaPhoto | types.InputMediaDocument]:
    """可原地同步的图片/视频；网页预览、贴纸、视频留言等仍只同步文字。"""
    if isinstance(media, types.MessageMediaPhoto) and isinstance(media.photo, types.Photo):
        result = input_media(media)
    elif isinstance(media, types.MessageMediaDocument) and isinstance(media.document, types.Document):
        doc = media.document
        if any(isinstance(a, types.DocumentAttributeSticker) or
               (isinstance(a, types.DocumentAttributeVideo) and a.round_message) for a in doc.attributes):
            return None
        if not (doc.mime_type.startswith(("video/", "image/")) or
                any(isinstance(a, types.DocumentAttributeVideo) for a in doc.attributes)):
            return None
        result = input_media(media)
    else:
        return None
    # 显式沿用源帖的剧透标记。
    result.spoiler = media.spoiler
    return result


class TaskStatus(Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    UNCONFIRMED = "unconfirmed"


def target_post_ref(channel_id: int, message_id: Optional[int], *, album_member=False) -> str:
    return post_url(channel_id, message_id, album_member) or str(channel_id)



class CopyOutcomeUnknown(Exception):
    """已保留发送意图，不能证明 Telegram 未发送。"""

    def __init__(self, message: str, *, confirmed_pairs: Optional[dict[int, int]] = None):
        super().__init__(message)
        self.confirmed_pairs = confirmed_pairs or {}

    @classmethod
    def missing_confirmations(cls, operation, unknown, pairs):
        status = '部分消息已确认，其余待核对' if pairs else '尚未确认消息是否送达'
        return cls(f'{operation}：{status}。不会自动重发。\n待核对的源消息 ID：{unknown}', confirmed_pairs=pairs)


class ClippedTDLRecord(str):
    """Diagnostic excerpt; the omitted bytes cannot be checked for delivery errors."""


class TDLNotStarted(Exception):
    """The OS rejected the executable before it could attempt delivery."""


class UnconfirmedReceipt(str):
    """TDL diagnostics without proof of complete delivery (still JSON-compatible)."""


def sqlite_is_busy(exc) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    code = getattr(exc, 'sqlite_errorcode', None)
    if code is not None:
        return (code & 0xff) in (5, 6)  # SQLITE_BUSY / SQLITE_LOCKED, including extended codes.
    # Python 3.10 has no sqlite_errorcode. Only recognize SQLite's lock messages.
    return str(exc).lower().partition(':')[0] in {
        'database is locked', 'database is busy', 'database table is locked', 'database schema is locked'}


class MonitorPeerMissing(ValueError):
    """A channel ID is known but this session cannot yet resolve its input peer."""


@dataclass(frozen=True)
class RejectedCopy:
    # InputPeer access hashes and random IDs must stay with the account that made the request.
    client: RelayClient
    request: functions.messages.ForwardMessages


COPY_RETRY_DELAYS = (10, 30, 60, 180, 300)

@dataclass
class ForwardTask:
    event: MessageEvent | None
    link: str
    status_msg_id: Optional[int]
    chat_id: int
    target_chat_id: int
    status_client: Optional[RelayClient] = None
    status: TaskStatus = TaskStatus.PENDING
    error_msg: str = ""
    created_at: float = 0
    grouped_id: Optional[int] = None
    album_event_ids: Optional[list[int]] = None  # Album event or source IDs verified against an admin-confirmed count
    mode: str = "clone"  # clone、export_range、monitor_copy、monitor_edit
    message_ids: Optional[list[int]] = None
    source_chat_id: Optional[int] = None
    retries: int = 0
    store_retries: int = 0  # Lock contention must not consume RPC/album retry budgets.
    # Only set while waiting after an explicit RPC rejection, never during an in-flight send.
    rejected_copy: Optional[RejectedCopy] = None
    rejected_route: Optional[tuple] = None  # Role, verified account ID and source ID/random ID pairs.
    job_id: Optional[int] = None
    ready_at: float = 0
    retry_ready_at: Optional[float] = None
    sync_wait_forwarding: Optional[bool] = None
    edit_ready_at: float = 0
    last_edit_at: float = 0
    send_started: bool = False
    followup: Optional['ForwardTask'] = None
    observer: Optional[str] = None  # Account role only. Never persist a session or access hash.
    verify_edit: bool = False
    edit_media_intent: Optional[list[str]] = None  # Source and uploaded target keys for an interrupted edit.
    waiting_for_album: bool = False
    delivery_recorded: bool = False
    manual_meta: Optional[dict] = None  # Durable checkpoint; no peers, credentials or media.
    manual_review_album: Optional[bool] = None
    refused_role: Optional[str] = None
    started_at: float = 0  # Monotonic, not journaled.
    origin: str = "bot"
    message_count: Optional[int] = None  # Verified manual source count, when available.
    copy_receipts: Optional[list[tuple[int, int]]] = None
    auto_tdl_attempt: Optional[dict] = None
    source_date: int = 0
    pause_reason: str = ''
    retry_safe: bool = False
    retry_edit_binding: Optional[list[int]] = None  # Original destination message and TDL account IDs.
    boundary_review: Optional[str] = None  # A startup or stop second without an exact post boundary.
    retry_reason: str = ''  # Fixed retry deadline only. Never include raw RPC errors.
    wait_reason: str = ''  # Recomputed when pacing or edit deadlines change.

    @property
    def edit_key(self):
        return (self.source_chat_id, self.message_ids[0], self.target_chat_id)

    def update_album(self, posts):
        """Keep the queue's sorting keys and link tied to the verified first member."""
        self.message_ids = [post.id for post in posts]
        self.album_event_ids = self.message_ids
        self.link = f'https://t.me/c/{self.source_chat_id}/{self.message_ids[0]}'
        date = getattr(posts[0], 'date', None)
        if date is not None:
            self.source_date = int(date.timestamp())


@dataclass(frozen=True)
class HeldEdit:
    job_id: int
    created_at: float


async def edit_status(message, text: str) -> bool:
    if message is None:
        return False
    try:
        await asyncio.wait_for(message.edit(text, parse_mode=None, link_preview=False), STATUS_RPC_TIMEOUT)
    except Exception as exc:
        logger.debug("状态提示未更新：%s", type(exc).__name__)
        return False
    return True


async def send_status(event, text: str, **kwargs):
    try:
        return await asyncio.wait_for(event.respond(text, **kwargs), STATUS_RPC_TIMEOUT)
    except Exception as exc:
        logger.warning("无法发送状态提示（%s），不影响任务执行", type(exc).__name__)
        return None


class ForwardFIFO(asyncio.Queue):
    def __init__(self):
        super().__init__()
        self.available = asyncio.Event()

    def _put(self, item):
        super()._put(item)
        self.available.set()

    def _get(self):
        item = super()._get()
        if self.empty():
            self.available.clear()
        return item


class TaskQueue:
    def __init__(self, bot_instance):
        self.bot = bot_instance
        self.queue = ForwardFIFO()
        self.current_task: Optional[ForwardTask] = None
        self.worker_task: Optional[asyncio.Task] = None
        self._native = asyncio.Lock()
        self._account_admission = asyncio.Lock()
        self._running = {}
        self._tdl_steps = {}
        self._tdl_running = set()
        self.running = False
        self._control = asyncio.Lock()
        self._resume = asyncio.Event()
        self._resume.set()
        self._albums: dict[tuple[int, int, int], tuple[ForwardTask, asyncio.TimerHandle]] = {}
        self._album_rechecks: dict[int, asyncio.TimerHandle] = {}
        self._early_edit_count = 0  # Snapshot only; the journal owns the waiting records.
        self._early_retry = set()
        self._retry_timers: dict[asyncio.TimerHandle, ForwardTask] = {}
        self._edits: dict[tuple[int, int, int], ForwardTask] = {}
        self._sync_writes = set()
        self._slow_mode_waits = {}
        self.journal = TaskJournal(MONITOR_MAP_FILE)
        self._loaded = False
        self._peer_wait = {}
        self._store_wait = {}
        self._head_watch = None
        self._manual_receipt_timer = None
        self.admission_epoch = 0

    async def finish_copy(self, task, unresolved, delivery, pairs):
        if not unresolved and pairs:
            # Only retry the local receipt write. Keep the sending job until it is durable.
            delivery.members = pairs
            for delay in (0.05, 0.2, None):
                try:
                    await asyncio.to_thread(self.bot.forward_log.add, task.link, task.target_chat_id, True,
                                            target_message_id=pairs[min(pairs)], delivery=delivery)
                except sqlite3.OperationalError as exc:
                    if not sqlite_is_busy(exc) or delay is None:
                        raise
                    await asyncio.sleep(delay)
                else:
                    break
        self.record_copy_result(task, unresolved)

    def record_copy_result(self, task, unresolved, *, represented=None, already_review=False):
        if unresolved:
            if represented is None:
                represented = self.journal.reviewed_copy_ids(task)
            unresolved = [mid for mid in unresolved if mid not in represented]
        if unresolved:
            if not already_review or unresolved != task.message_ids:
                task.message_ids = unresolved
                task.link = f'https://t.me/c/{task.source_chat_id}/{unresolved[0]}'
                self.journal.save(task, 'review')
            represented.update(unresolved)
        else:
            self.journal.discard([task.job_id])
        task.delivery_recorded = True

    def _needs_edit_followup(self, task):
        # During a status notification even a terminal task still owns its edit key.
        if task.status != TaskStatus.PENDING:
            return True
        if not task.auto_tdl_attempt:
            return False
        # A restart may have queued a receipt check. Only a successful receipt or
        # a proven preflight failure can be superseded before that check runs.
        try:
            relay_delivery.recover_automatic_clone(self.bot, task)
        except (OSError, ValueError, KeyError, relay_delivery.Uncertain, relay_delivery.TDLRateLimited):
            return True
        return False

    def _restore(self):
        if self._loaded:
            return
        self._restore_rows(self.journal.restore(), startup=True)
        self._loaded = True

    def _restore_rows(self, rows, *, startup):
        # Do not rewrite or replay newer/invalid states as pending, even partially.
        for jid, state, _ in rows:
            if state not in ('pending', 'early', 'wait_peer', 'wait_album', 'wait_store',
                             'sending', 'review', 'retry_rejected'):
                raise RuntimeError(f'队列任务 #{jid} 的状态无法识别；已保留原记录，未恢复，请核对数据库或程序版本')
        ready, early, edits = [], {}, {}
        reviewed_members = {}
        legacy_copies = {
            jid: {} for jid, state, fields in rows
            if state in ('sending', 'review') and fields.get('mode') == 'monitor_copy'
            and fields.get('copy_receipts') is None
        }
        legacy_manual = {jid for jid, state, fields in rows if state == 'review'
                         and fields.get('mode') in ('clone', 'export_range') and not fields.get('manual_meta')
                         and fields.get('manual_review_album') is None}
        manual_evidence = {}
        if legacy_copies or legacy_manual:
            for history in self.bot.forward_log.get_all(include_expired=True):
                job = history.get('job_id')
                if type(job) is int and job in legacy_manual and history.get('members'):
                    manual_evidence[job, history['to']] = history
                if history.get('origin') != 'monitor' or type(job) is not int or job not in legacy_copies:
                    continue
                source = history.get('source_channel')
                if source is None:
                    try:
                        source = parse_reference(history['from']).peer
                    except ValueError:
                        continue
                scope = (source, numeric_channel(str(history['to'])))
                receipts = legacy_copies[job].setdefault(scope, {})
                receipts.update((mid, dest) for mid, dest in history.get('members') or () if dest > 0)
        # A later copy receipt can restore the mapping an older held edit needs.
        # Keep job order within both groups so deduplication still sees older jobs first.
        rows.sort(key=lambda row: row[1] == 'early')
        for jid, state, fields in rows:
            # Older jobs only recorded the combined deadline. Keep it as a safe floor.
            if fields.get('retry_ready_at') is None:
                fields['retry_ready_at'] = fields.get('ready_at', 0)
            task = ForwardTask(event=None, job_id=jid, **fields)
            if task.mode == 'monitor_copy' and self.bot.monitor_message_map().dismissed_copy(
                    task.source_chat_id, task.target_chat_id, task.message_ids, task.grouped_id):
                self.journal.discard([jid])
                continue
            if state == 'review' and task.boundary_review:
                continue
            if evidence := manual_evidence.get((jid, task.target_chat_id)):
                self.journal.import_manual_review(task, evidence)
            if jid in legacy_copies:
                scope = (task.source_chat_id, numeric_channel(str(task.target_chat_id)))
                if receipts := legacy_copies[jid].get(scope):
                    self.save_copy_receipts(task, receipts, state=state)
            if state == 'wait_store':
                task.store_retries = 0
            if task.mode == 'monitor_edit' and task.auto_tdl_attempt:
                self._restore_tdl_edit(task, state)
            if state in ('sending', 'review', 'retry_rejected'):
                if task.mode == 'monitor_copy':
                    m = self.bot.monitor_message_map()
                    received_at = None
                    recovered_route = '回执恢复'
                    if task.auto_tdl_attempt and state in ('sending', 'review'):
                        try:
                            reserved = dict(task.auto_tdl_attempt['reserved'])
                            if not set(task.message_ids).issubset(reserved):
                                raise CopyOutcomeUnknown('TDL 回执与待核对任务不一致')
                            try:
                                pairs = relay_delivery.recover_automatic_clone(
                                    self.bot, replace(task, message_ids=list(reserved)))
                            except relay_delivery.TDLRateLimited as exc:
                                self.save_tdl_wait(task.target_chat_id, exc)
                                task.retry_ready_at = max(task.retry_ready_at or 0, exc.ready_at)
                                task.retry_reason = 'Telegram 限流' if exc.forwarding else '目标频道慢速模式'
                                task.sync_wait_forwarding = exc.forwarding
                                pairs = None
                            if state == 'review' and not startup and not pairs:
                                continue  # Only a complete receipt may resolve an existing review.
                            if pairs is None:
                                if task.copy_receipts or task.message_ids != list(reserved):
                                    raise CopyOutcomeUnknown('已保存的成员回执或投递范围与本次预检不一致')
                                if state == 'review' and not m.owns_rejected_copy(
                                        task.source_chat_id, task.target_chat_id, reserved):
                                    raise CopyOutcomeUnknown('待核对任务的投递记录已变化')
                                m.release_rejected(task.source_chat_id, task.target_chat_id, reserved)
                                task.auto_tdl_attempt = None
                                if state == 'sending':
                                    self.journal.save(task)
                                    ready.append(task)
                                    continue
                                # Older command timeouts could create a review even before dispatch.
                                task.retry_safe = True
                                task.pause_reason = '已核实目标帖未发送，可手动重试。'
                                self.journal.save(task, 'review')
                            new = {}
                            for src, dst in (pairs or {}).items():
                                existing = m.get(task.source_chat_id, src, task.target_chat_id)
                                if existing is None:
                                    new[src] = dst
                                elif existing != dst:
                                    raise CopyOutcomeUnknown('TDL 回执与已保存的目标帖不一致')
                            if pairs:
                                m.remember(task.source_chat_id, task.target_chat_id, new, f'tdl:{pairs.actor}',
                                           pairs.source_keys, pairs.target_keys,
                                           album_member=task.grouped_id is not None)
                                if pairs.route:
                                    recovered_route = pairs.route + ' · 回执恢复'
                                self.bot.confirm_alert_delivery(task, pairs)
                                self.save_copy_receipts(task, pairs, state=state)
                                received_at = pairs.received_at
                        except relay_delivery.ReceiptUnavailable:
                            if not task.auto_tdl_attempt.get('receipt_pending') or state != 'review':
                                task.auto_tdl_attempt['receipt_pending'] = True
                                self.journal.save(task, 'review')
                            continue
                        except (OSError, ValueError, KeyError, TypeError, relay_delivery.Uncertain, CopyOutcomeUnknown):
                            if state == 'review' and not startup:
                                continue
                            logger.warning('未能恢复 TDL 自动投递回执，保留待核对：任务=%s', task.job_id)
                    if state == 'retry_rejected' and task.rejected_route:
                        reserved = dict(task.rejected_route[2])
                        if reserved and reserved.keys() <= set(task.message_ids):
                            if m.owns_rejected_copy(task.source_chat_id, task.target_chat_id, reserved):
                                ready.append(task)
                                continue
                            expanded = len(reserved) < len(task.message_ids)
                            if expanded and all(m.copy_state(task.source_chat_id, mid, task.target_chat_id) == TaskStatus.PENDING
                                                for mid in reserved):
                                # The previous RPC was explicitly rejected and its reservations were released.
                                task.rejected_route = None
                                self.journal.save(task)
                                ready.append(task)
                                continue
                    # Explicit /tdlstop may already have released it before a crash; then there is nothing to review.
                    unresolved_states = {TaskStatus.UNCONFIRMED}
                    if state != 'retry_rejected':
                        unresolved_states.add(TaskStatus.PENDING)
                    receipts = dict(task.copy_receipts or ())
                    unresolved = [mid for mid in task.message_ids if m.copy_state(
                        task.source_chat_id, mid, task.target_chat_id) in unresolved_states or (
                            mid in receipts and m.get(task.source_chat_id, mid, task.target_chat_id) is None)]
                    if not unresolved and receipts and all(
                            mid in receipts and receipts[mid] == m.get(task.source_chat_id, mid, task.target_chat_id)
                            for mid in self.bot.delivery_review.members(task)):
                        # A temporary read failure can move sending to review before the first
                        # history write. Retain the original receipt time, including across midnight.
                        missing_receipt = (task.auto_tdl_attempt or {}).get('receipt_pending')
                        if state == 'sending':
                            received_at = received_at or task.created_at
                        elif not missing_receipt:
                            received_at = None
                        try:
                            self.bot.forward_log.confirm_copy(task, receipts, recovered_route, received_at=received_at)
                        except sqlite3.OperationalError as exc:
                            if not (startup and self.journal.ordered and sqlite_is_busy(exc)):
                                raise
                            if state == 'review' and not missing_receipt:
                                raise
                            self._park_copy(task, storage_error(exc))
                            continue
                    # Rows are ordered by job ID, so legacy overlaps retain the first record.
                    scope = (task.source_chat_id, task.target_chat_id)
                    self.record_copy_result(task, unresolved, represented=reviewed_members.setdefault(scope, set()),
                                            already_review=state == 'review')
                    continue
                if task.manual_meta:
                    self._recover_manual(task)
                    continue
                if state == 'review':
                    continue
                if task.mode != 'monitor_edit':
                    self.journal.save(task, 'review')
                    continue
                # TDL checks its own intent and receipt before deciding whether the edit ran.
                # Keep any earlier uncertainty, but a restart alone is not evidence of dispatch.
                if not task.auto_tdl_attempt:
                    task.verify_edit = True
                self.journal.save(task)
            if state == 'early':
                m = self.bot.monitor_message_map()
                if m.get(*task.edit_key) is None:
                    if m.can_await_mapping(*task.edit_key):
                        if old := early.get(task.edit_key):
                            self.journal.discard([old])
                        early[task.edit_key] = jid
                    else:
                        self.journal.discard([jid])
                    continue
                if not task.last_edit_at:
                    task.last_edit_at = task.created_at  # Older held edits only stored the arrival time.
                self.journal.save(task)
                if not startup:
                    # A later merge or deadline read can fail after the early row became pending.
                    self._store_wait[jid] = task
                    self._early_retry.discard(task.edit_key)
                    self._early_edit_count -= 1
            if task.mode == 'monitor_edit':
                if task.edit_key in edits:
                    existing = edits[task.edit_key]
                    if existing.followup is None and self._needs_edit_followup(existing):
                        existing.followup = task
                        continue
                    existing = existing.followup or existing
                    if task.last_edit_at >= existing.last_edit_at:
                        existing.auto_tdl_attempt = task.auto_tdl_attempt
                    existing.edit_ready_at = max(existing.edit_ready_at, task.edit_ready_at)
                    existing.last_edit_at = max(existing.last_edit_at, task.last_edit_at)
                    if task.retry_ready_at > existing.retry_ready_at:
                        existing.retry_ready_at = task.retry_ready_at
                        existing.retry_reason = task.retry_reason
                    if task.sync_wait_forwarding is not None:
                        existing.sync_wait_forwarding = task.sync_wait_forwarding
                    self.refresh_deadline(existing)
                    self.journal.save(existing)
                    self.journal.discard([jid])
                    continue
                edits[task.edit_key] = task
            ready.append(task)  # Publish only after all fallible recovery operations.
        if startup:
            count, _ = self.journal.reviews()
        for task in ready:
            self.refresh_deadline(task)
        self._edits.update(edits)
        if startup:
            self._early_edit_count = len(early)
        delayed = 0
        for task in ready:
            if task.ready_at > time.time():
                self._schedule_retry(task, task.ready_at - time.time())
                delayed += 1
            else:
                self.queue.put_nowait(task)
        if not startup:
            return
        logger.info('[启动/队列] 读取 %d 条持久化记录：立即入队 %d，定时重试 %d，等待编辑映射 %d，待核对 %d（不重发）',
                    len(rows), len(ready) - delayed, delayed, len(early), count)

    def _restore_tdl_edit(self, task, state):
        # Install every publisher wait before any earlier job can take the TDL slot.
        try:
            pairs = relay_delivery.recover_automatic_clone(self.bot, task)
        except relay_delivery.TDLRateLimited as exc:
            self.save_tdl_wait(task.target_chat_id, exc, editing=True)
            pairs = None
        except (OSError, relay_delivery.Uncertain):
            return  # Keep the attempt for the worker or an existing review.
        if state != 'review':
            return
        # Legacy timeouts could leave a proven outcome in review. Never replay
        # a reviewed edit or apply its evidence to a changed binding.
        maps = self.bot.monitor_message_map()
        actor = task.auto_tdl_attempt['actor']
        mapped = task.auto_tdl_attempt['edit_target']
        sender = maps.sender_role(*task.edit_key) or ''
        if maps.get(*task.edit_key) != mapped or sender.partition(':')[2] != str(actor):
            return
        if pairs:
            self.bot.save_tdl_edit_result(task, mapped, pairs)
            self.bot.confirm_alert_delivery(task, mapped)
            self.journal.discard([task.job_id])
        elif not task.verify_edit:
            task.auto_tdl_attempt = None
            task.retry_safe = True
            task.retry_edit_binding = [mapped, actor]
            task.pause_reason = '已核实目标帖未编辑，可手动重试。'
            self.journal.save(task, 'review')

    def save_tdl_wait(self, target, exc, *, editing=False):
        # Slow mode is chat-local. Treat other publisher flood waits as shared across TDL steps.
        if self.journal.ordered and exc.forwarding:
            self.bot.tdl_queue.blocked_until = max(self.bot.tdl_queue.blocked_until, exc.ready_at)
            self.journal.save_sync_wait(0, exc.ready_at, exc.at)
        elif not exc.forwarding:
            self._slow_mode_waits[target] = max(self._slow_mode_waits.get(target, 0), exc.ready_at)
        self.journal.save_sync_wait(target, exc.ready_at, exc.at, forwarding=exc.forwarding and not editing)
        if not exc.forwarding and exc.ready_at >= self._slow_mode_waits[target]:
            self._slow_mode_waits.pop(target)

    def begin_send(self, task):
        self.journal.save(task, 'sending')
        task.send_started = True

    def sync_write_at(self, target, *, forwarding=False):
        ready_at, last_write, _ = self._sync_write_window(target, forwarding=forwarding)
        return ready_at, last_write

    def _sync_write_window(self, target, *, forwarding):
        now = time.time()
        seconds, last_write, server_until, forward_until, rejected_at, forward_rejected_at = self.journal.sync_pacing(target)
        server_until = max(server_until, self._slow_mode_waits.get(target, 0))
        if self.journal.ordered:
            server_until = max(server_until, self.bot.tdl_queue.blocked_until)
        if forwarding:
            rejected_at = max(rejected_at, forward_rejected_at)
            server_until = max(server_until, forward_until)
        ready_at = max(last_write, rejected_at) + seconds
        reason = f'目标频道发送间隔 {seconds} 秒'
        if server_until >= ready_at:
            ready_at, reason = server_until, 'Telegram 限流'
        if target in self._sync_writes and now + 1 > ready_at:
            ready_at, reason = now + 1, '目标频道正在处理另一条同步任务'
        return ready_at, last_write, reason

    def check_sync_write(self, target, *, forwarding=False):
        ready_at, last_write = self.sync_write_at(target, forwarding=forwarding)
        if ready_at > time.time():
            raise SyncWriteDeferred(ready_at, forwarding=forwarding)
        return last_write

    @contextmanager
    def sync_write(self, task, *, forwarding=False):
        target = task.target_chat_id
        last_write = self.check_sync_write(target, forwarding=forwarding)
        self.journal.save_sync_write(target, time.time())
        self._sync_writes.add(target)
        try:
            yield
        except relay_delivery.TDLRateLimited as exc:
            # Apply the server wait while still owning the publisher slot.
            # A failed SQLite checkpoint must not let another TDL command run.
            self.save_tdl_wait(target, exc, editing=task.mode == 'monitor_edit')
            self.journal.save_sync_write(target, time.time())
            raise
        except DEFINITELY_REJECTED as exc:
            if isinstance(exc, COPY_WAIT):
                # ForwardMessages can be rate limited while a separate SendMessage is still possible.
                # Slowmode explicitly applies to posting in the target channel.
                rejected_at = time.time()
                self.journal.save_sync_wait(target, rejected_at + max(1, exc.seconds), rejected_at,
                    forwarding=forwarding and not isinstance(exc, errors.SlowmodeWait))
            self.journal.save_sync_write(target, last_write)
            raise
        except BaseException:
            # A write without a definitive response may already have reached Telegram.
            self.journal.save_sync_write(target, time.time())
            raise
        else:
            self.journal.save_sync_write(target, time.time())
        finally:
            self._sync_writes.remove(target)

    @contextmanager
    def sync_edit(self, task):
        if task.followup and task.followup.edit_ready_at:
            # A newer edit arrived during preparation. Re-read it after its window.
            task.last_edit_at = task.followup.last_edit_at
            raise SyncWriteDeferred(0)
        if task.edit_ready_at > time.time():
            raise SyncWriteDeferred(0)
        with self.sync_write(task):
            self.begin_send(task)
            yield

    def save_copy_receipts(self, task, pairs, *, state='sending'):
        task.copy_receipts = list((dict(task.copy_receipts or ()) | pairs).items())
        self.journal.save(task, state)

    @asynccontextmanager
    async def between_tasks(self):
        async with self._account_admission:
            # TDL steps can leave the native lane and reacquire it before their task finishes.
            if self._running:
                await asyncio.wait(tuple(self._running))
            async with self._native:
                yield

    async def start(self):
        async with self._control:
            if self.worker_task is not None and not self.worker_task.done():
                return
            self._restore()
            self.running = True
            self.worker_task = asyncio.create_task(self._worker())
            if self.journal.ordered:
                self._head_watch = asyncio.create_task(self._watch_copy_heads())
            logger.info("任务队列已启动")

    async def _watch_copy_heads(self):
        while self.running and not self.bot._stopping:
            await asyncio.sleep(5)
            if not self._resume.is_set() or self.bot._stopping:
                continue
            try:
                await self._recover_copy_heads()
            except (sqlite3.Error, OSError, ValueError, RuntimeError):
                logger.warning('队首存储暂不可用，保留原顺序并继续核对', exc_info=True)

    async def _recover_copy_heads(self):
        try:
            self._recover_stored_edits()
        except (sqlite3.Error, OSError, ValueError, RuntimeError):
            logger.warning('编辑恢复暂时失败，继续检查各目标频道', exc_info=True)
        # The durable head may have survived a failed retry/review write while
        # its runner exited. Never replay a live task or a manual review.
        heads = self.journal.copy_heads()
        if not heads:
            return
        live = {task.job_id for task in self.active_tasks()}
        for category, entries in self.task_groups().items():
            if category != 'store':
                live.update(task.job_id for task, _ in entries)
        checked_queue = False
        for target, (job, _) in heads.items():
            if job in live:
                continue
            try:
                row = self.journal.recoverable_head(job)
                if row is None:
                    self._store_wait.pop(job, None)
                    continue
                _, state, fields = row
                task = ForwardTask(event=None, job_id=job, **fields)
                if state == 'review' and self.bot.delivery_review.busy(task):
                    continue
                if state != 'review' and job not in self._store_wait:
                    self._park_copy(task, '队首任务缺少运行记录')
            except (sqlite3.Error, OSError, ValueError, TypeError, RuntimeError):
                logger.warning('目标频道 %s 队首 #%s 读取失败，稍后重试', target, job, exc_info=True)
                continue
            # A locked shared journal must stop this entire pass.
            if not checked_queue:
                with closing(sqlite3.connect(self.journal.path, timeout=0)) as db:
                    db.execute("BEGIN IMMEDIATE")
                checked_queue = True
            try:
                self._restore_rows([row], startup=False)
                self._store_wait.pop(job, None)
                if not self.queue.empty():
                    self.queue.available.set()
                if state in ('sending', 'review') and self._early_edit_count:
                    pairs = self.bot.monitor_message_map().receipts(
                        task.source_chat_id, task.target_chat_id, task.message_ids)
                    if len(pairs) == len(task.message_ids):
                        confirmed = dict(zip(sorted(task.message_ids), (mid for mid, _ in pairs)))
                        await self.reconcile_early_edits(task, confirmed)
            except (sqlite3.Error, OSError, ValueError, RuntimeError) as exc:
                if job in self._store_wait:
                    self._store_wait[job].wait_reason = storage_error(exc)
                logger.warning('目标频道 %s 队首 #%s 恢复失败，稍后重试', target, job, exc_info=True)

    def _recover_stored_edits(self):
        # Re-read the durable attempt, including any receipt, before resuming an edit.
        waiting = {job: task for job, task in self._store_wait.items() if task.mode == 'monitor_edit'}
        if not waiting and not self._early_retry:
            return
        with closing(sqlite3.connect(self.journal.path, timeout=0)) as db:
            db.execute('BEGIN IMMEDIATE')
        busy = {task.edit_key for category, entries in self.task_groups().items() if category != 'store'
                for task, _ in entries if task.mode == 'monitor_edit'}
        busy.update(task.edit_key for task in self.active_tasks() if task.mode == 'monitor_edit')
        groups = {}
        for job, task in waiting.items():
            if task.edit_key not in busy:
                groups.setdefault(task.edit_key, []).append(job)
        for key in self._early_retry.copy():
            if key in busy:
                continue
            held = self.journal.held_edit(key)
            if not held or self.bot.monitor_message_map().get(*key) is None:
                self._early_retry.discard(key)
                continue
            groups.setdefault(key, []).append(held[0])
        for key, jobs in groups.items():
            try:
                # Keep follow-ups together but publish independent edits separately.
                rows = self.journal.recoverable_edits(jobs)
                self._restore_rows(rows, startup=False)
            except (sqlite3.Error, OSError, ValueError, RuntimeError):
                logger.warning('编辑 %s 恢复失败，保留重试', key, exc_info=True)
                continue
            for job in jobs:
                self._store_wait.pop(job, None)
                if job in waiting and self._edits.get(key) is waiting[job]:
                    self._edits.pop(key)

    def _park_copy(self, task, reason):
        task.status = TaskStatus.PENDING
        self._store_wait[task.job_id] = task
        self.bot._record_monitor_failure('monitor_copy', task.source_chat_id, task.target_chat_id,
                                         task.message_ids, f'队首任务 #{task.job_id} · {reason}')

    async def stop(self):
        async with self._control:
            self.running = False
            runners = list(self._running)
            if self._head_watch is not None:
                runners.append(self._head_watch)
                self._head_watch = None
            if self.worker_task and not self.worker_task.done():
                runners.append(self.worker_task)
            for runner in runners:
                runner.cancel()
            await asyncio.gather(*runners, return_exceptions=True)
            if self._manual_receipt_timer is not None:
                self._manual_receipt_timer.cancel()
                self._manual_receipt_timer = None
            # Service shutdown keeps account-bound rejected copies and their retry deadlines.
            self._take_pending()
            self._edits.clear()
            self.journal.close()
            self._loaded = False
            logger.info("任务队列已停止")

    async def _get_status(self, task: ForwardTask):
        if task.status_msg_id is not None:
            try:
                client = task.status_client or self.bot.client
                return await asyncio.wait_for(client.get_messages(task.chat_id, ids=task.status_msg_id), STATUS_RPC_TIMEOUT)
            except Exception as exc:
                logger.debug("无法读取状态提示：%s", type(exc).__name__)
        return None

    def retry_later(self, task: ForwardTask, delay: float, *, store=False, reason='') -> None:
        if store:
            task.store_retries += 1
            reason = '映射数据库忙'
        else:
            task.retries += 1
        self.defer_until(task, time.time() + delay, reason=reason)

    def refresh_deadline(self, task):
        if task.retry_ready_at is None:
            task.retry_ready_at = task.ready_at
        if task.last_edit_at:
            window = self.journal.sync_pacing(0)[0]
            task.edit_ready_at = task.last_edit_at + window if window else 0
        task.ready_at = max(task.retry_ready_at, task.edit_ready_at)
        task.wait_reason = task.retry_reason
        if task.edit_ready_at > task.retry_ready_at:
            task.wait_reason = '等待合并同一原帖的连续编辑'
        if task.sync_wait_forwarding is not None:
            write_at, _, reason = self._sync_write_window(task.target_chat_id, forwarding=task.sync_wait_forwarding)
            if write_at > task.ready_at:
                task.ready_at, task.wait_reason = write_at, reason

    def set_sync_interval(self, target, seconds, *, previous=None):
        self.journal.set_sync_interval(target, seconds, previous=previous)
        # These timers use durable inputs and are also recalculated on restart.
        now = time.time()
        for timer, task in list(self._retry_timers.items()):
            affected = (task.last_edit_at if target == 0 else
                        task.target_chat_id == target and task.sync_wait_forwarding is not None)
            if affected:
                old = task.ready_at
                self.refresh_deadline(task)
                if task.ready_at != old:
                    timer.cancel()
                    del self._retry_timers[timer]
                    self._schedule_retry(task, max(0, task.ready_at - now))
        if target == 0:
            for task in self._edits.values():
                if task.last_edit_at:
                    self.refresh_deadline(task)
                if task.followup and task.followup.last_edit_at:
                    self.refresh_deadline(task.followup)

    def defer_until(self, task: ForwardTask, ready_at: float = 0, *, forwarding=None, reschedule=True,
                    reason='') -> None:
        fixed = task.retry_ready_at if task.retry_ready_at is not None else task.ready_at
        if ready_at > fixed or (ready_at == fixed and reason):
            task.retry_reason = reason
        task.retry_ready_at = max(fixed, ready_at)
        if forwarding is not None:
            task.sync_wait_forwarding = forwarding
        self.refresh_deadline(task)
        state = ('retry_rejected' if task.rejected_copy is not None or task.rejected_route
                 else 'sending' if task.send_started else 'pending')
        self.journal.save(task, state)
        if reschedule:
            self._schedule_retry(task, max(0, task.ready_at - time.time()))

    def observed_album_ids(self, task):
        observed = set(task.message_ids).union(task.album_event_ids or ())
        observed.update(self.journal.album_observations(task.source_chat_id, task.target_chat_id, task.grouped_id))
        return observed

    def require_album_boundary_confirmation(self, task, ids):
        if self.journal.boundary_review_for(task.source_chat_id, task.target_chat_id, ids, task.grouped_id):
            raise AlbumNotReady('相册包含待核对的帖子，等待确认后整组发送')

    def requeue_expanded_album(self, task, ids, client, mappings, reserved):
        role = 'bot' if client is self.bot.client else 'user'
        ready = replace(task, message_ids=ids, album_event_ids=ids, observer=role,
                        link=f'https://t.me/c/{task.source_chat_id}/{ids[0]}', send_started=False,
                        rejected_route=task.rejected_route or (role, getattr(client, 'account_id', None), list(reserved.items())))
        # Save the larger membership before releasing the old, explicitly rejected RPC.
        # The map and queue use separate databases, so restore handles either checkpoint.
        self.journal.save(ready, 'retry_rejected')
        task.status = TaskStatus.PENDING
        try:
            mappings.release_rejected(task.source_chat_id, task.target_chat_id, reserved)
            ready.rejected_copy = ready.rejected_route = None
            self.journal.save(ready)
        except (sqlite3.Error, OSError):
            self._store_wait[task.job_id] = task
            logger.exception('相册重建尚未完成，任务已保留，重启后继续：%s', task.link)
            return
        self.queue.put_nowait(ready)

    async def read_album_snapshot(self, task, client, peer, *, expected=(), confirm_extra=False, reader=read_members):
        observed = self.observed_album_ids(task).union(expected)
        if len(observed) < 2 and client is not self.bot.automatic_listener():
            raise AlbumNotReady('等待更多已观察的相册成员')
        posts = await reader(client, peer, sorted(observed), task.grouped_id)
        ids = [post.id for post in posts]
        if set(ids) != observed:
            if not confirm_extra:
                raise AlbumNotReady('已观察的相册成员与源频道回读结果不同')
            # A missed update can already be behind the channel cursor. Verify the
            # larger source group independently before adopting any extra members.
            posts = await reader(client, peer, ids, task.grouped_id)
            if [post.id for post in posts] != ids:
                raise AlbumNotReady('两次回读的源相册成员不同')
        return observed, posts

    def defer_album(self, task, exc):
        if task.retries < 2:
            self.retry_later(task, 2 ** (task.retries + 1), reason='尚未确认源相册的完整成员')
        else:
            recheck_members = self.bot.tdl_monitor is not None or len(self.observed_album_ids(task)) >= 2
            self.journal.save(task, 'wait_album')
            task.status = TaskStatus.PENDING
            task.waiting_for_album = True
            self._peer_wait[task.job_id] = task
            logger.warning('相册未收齐，等待同组更新：%s（%s）', task.link, exc)
            if recheck_members:
                def recheck():
                    self._leave_album_wait(task)
                    if not self.bot._stopping:
                        self.queue.put_nowait(task)

                self._album_rechecks[task.job_id] = asyncio.get_running_loop().call_later(MONITOR_ALBUM_RECHECK, recheck)

    def _leave_album_wait(self, task):
        del self._peer_wait[task.job_id]
        if timer := self._album_rechecks.pop(task.job_id, None):
            timer.cancel()
        task.waiting_for_album = False

    def expanded_album_boundary(self, task, listener, posts):
        """A member count verifies completeness. Only /queue confirm approves a time boundary."""
        source, target = task.source_chat_id, task.target_chat_id
        ids = [post.id for post in posts]
        if self.bot.tdl_monitor is None or self.journal.boundary_approved(source, target, ids):
            return None
        _, stop_id, _ = self.journal.channel_stop_boundary(source)
        if ids[0] <= stop_id:
            return 'history'
        cutoff, reason = listener.post_boundary(source)
        since = self.bot.route_since(source) if self.bot.automatic_target(source) == target else 0
        if since or cutoff is not None:
            earliest = min(int(post.date.timestamp()) for post in posts)
            if self.bot.before_post_boundary(earliest, since, cutoff, reason):
                return 'history'
            if earliest == cutoff:
                return reason
        return None

    async def recover_album(self, job_id, expected_count):
        task = self._peer_wait.get(job_id)
        if task is None or not task.waiting_for_album:
            raise ValueError('该任务不在等待相册补齐，请用 /queue 核对任务 ID。')
        observed = sorted(self.observed_album_ids(task))
        client, source_peer = await self.bot.monitor_album_reader(task)
        posts = await read_members(client, source_peer, observed, task.grouped_id)
        ids = [post.id for post in posts]
        # A real Album event, /tdlstop or another recovery may win while reading Telegram.
        if self.bot._stopping or self._peer_wait.get(job_id) is not task:
            raise ValueError('等待任务状态已改变，请用 /queue 查看；本次未重复入队。')
        if len(ids) != expected_count:
            raise ValueError(f'源频道回读到 {len(ids)} 项，与确认的 {expected_count} 项不符；本次未入队。')
        if not self.observed_album_ids(task).issubset(ids):
            raise ValueError('回读结果未包含全部已观察成员，本次未入队。')
        ready = replace(task, waiting_for_album=False)
        ready.update_album(posts)
        boundary = self.expanded_album_boundary(ready, client, posts)
        if boundary == 'history':
            self.journal.discard([job_id])
            self._leave_album_wait(task)
            if not self.queue.empty():
                self.queue.available.set()
            return f'任务 #{job_id} 的相册含监听或停止边界之前的成员，已跳过整组。'
        if boundary:
            ready.boundary_review = boundary
            self.record_copy_result(ready, ids)
            self._leave_album_wait(task)
            return (f'任务 #{job_id} 的相册与监听或停止时间同秒，已留待核对。'
                    f'确认整组属于之后的时段，再使用 /queue confirm {job_id} {expected_count}。')
        self.journal.save(ready)  # Same job ID; publish to the worker only after the durable write.
        self._leave_album_wait(task)
        self.queue.put_nowait(ready)

    async def confirm_boundary_copy(self, job_id, expected_count):
        self._restore()
        row = self.journal.review(job_id)
        if not row or not row.get('boundary_review'):
            raise ValueError('找不到这个待核对的边界任务。')
        task = ForwardTask(event=None, **row)
        epoch = self.admission_epoch
        if task.grouped_id is not None:
            if expected_count is None:
                raise ValueError('请填写源相册的实际项数。')
            client, peer = await self.bot.monitor_album_reader(task)
            posts = await read_members(client, peer, task.message_ids, task.grouped_id)
            if len(posts) != expected_count:
                raise ValueError(f'源频道回读到 {len(posts)} 项，与确认的 {expected_count} 项不符。')
            task.update_album(posts)
        elif expected_count is not None:
            raise ValueError('单帖核对无需填写相册项数。')
        if self.bot._stopping or epoch != self.admission_epoch or self.journal.review(job_id) != row:
            raise ValueError('任务状态已改变，请刷新后重试。')
        ready = replace(task, boundary_review=None)
        self.journal.confirm_boundary_copy(ready)
        self.queue.put_nowait(ready)

    def _schedule_retry(self, task, delay):
        task.status = TaskStatus.PENDING
        def requeue():
            self._retry_timers.pop(timer, None)
            remaining = task.ready_at - time.time()
            if remaining > 0:
                self._schedule_retry(task, remaining)
            else:
                self.queue.put_nowait(task)

        timer = asyncio.get_running_loop().call_later(delay, requeue)
        self._retry_timers[timer] = task

    def _take_pending(self) -> list[ForwardTask]:
        pending = list(self._retry_timers.values())
        pending.extend(self._store_wait.values())
        self._store_wait.clear()
        self._early_retry.clear()
        pending.extend(self._peer_wait.values())
        self._peer_wait.clear()
        for timer in self._album_rechecks.values():
            timer.cancel()
        self._album_rechecks.clear()
        for task, timer in self._albums.values():
            timer.cancel()
            pending.append(task)
        self._albums.clear()
        self._early_edit_count = 0
        for timer in self._retry_timers:
            timer.cancel()
        self._retry_timers.clear()
        while not self.queue.empty():
            pending.append(self.queue.get_nowait())
            self.queue.task_done()
        for task in pending:
            if task.mode == "monitor_edit":
                self._edits.pop(task.edit_key, None)
        return pending

    def _held_edit_count(self) -> int:
        # Neither early edits nor a running edit's follow-up have a slot in the FIFO.
        return self._early_edit_count + sum(task.followup is not None for task in self.active_tasks())

    def active_tasks(self):
        return tuple(self._running.values()) or ((self.current_task,) if self.current_task else ())

    def active_copy(self, task):
        members = set(task.album_event_ids or task.message_ids)
        return next((active for active in self.active_tasks()
                     if active is not task and active.mode == 'monitor_copy'
                     and active.source_chat_id == task.source_chat_id
                     and active.target_chat_id == task.target_chat_id
                     and members.intersection(active.album_event_ids or active.message_ids)), None)

    def _cancel_pending(self, stop_current=False, *, cancel_tdl=()):
        clients = [self.bot.client]
        if self.bot.user_client is not None:
            clients.append(self.bot.user_client)
        if self.bot.tdl_monitor is not None:
            clients.append(self.bot.tdl_monitor)
        cursors = [row for client in clients for row in client.observed_channel_cursors()]
        stops = self.journal.cancel_waiters(
            self.current_task.job_id if self.current_task else None,
            [t.job_id for t in self._retry_timers.values()], stop_current,
            protected_ids=tuple(self._tdl_steps.keys() - {task.job_id for task in cancel_tdl}),
            channel_cursors=[row for row in cursors if row[0] is not None],
            tdl_sources=self.bot.tdl_monitor.watched_sources() if self.bot.tdl_monitor is not None else (),
        )
        for _, channel, pts in cursors:
            stops[channel] = max(stops.get(channel, 0), pts)
        self.admission_epoch += 1
        for client in clients:
            client.cancel_channel_updates(stops)
        held = self._held_edit_count()
        pending = self._take_pending()
        for task in cancel_tdl:
            if task.mode == 'monitor_edit':
                self._edits.pop(task.edit_key, None)
            pending.append(task)
        for task in self.active_tasks():
            task.followup = None
        return pending, held

    async def _finish_pending(self, pending) -> int:
        for task in pending:
            if task.mode == 'monitor_edit' and (task.verify_edit or task.auto_tdl_attempt):
                task.status, task.error_msg = TaskStatus.UNCONFIRMED, '已停止后续核验；此前编辑结果待核对'
            else:
                task.status, task.error_msg = TaskStatus.FAILED, '已停止并清空等待队列'
            if task.rejected_copy is not None or task.rejected_route:
                try:
                    if task.rejected_copy is not None:
                        await self.bot.release_rejected_request(task, task.rejected_copy.request)
                    else:
                        async with self.bot._monitor_db_lock:
                            self.bot.monitor_message_map().release_rejected(
                                task.source_chat_id, task.target_chat_id, dict(task.rejected_route[2]))
                    self.journal.discard([task.job_id])
                except (sqlite3.Error, OSError):
                    # Retain the journal row so recovery can surface any reservation still present.
                    task.error_msg += "；未能清理发送记录，需人工核对"
                    logger.exception("停止任务时清理发送记录失败：%s -> %s", task.link, task.target_chat_id)
                else:
                    task.rejected_copy = None
                    task.rejected_route = None
        for task in pending:
            msg = await self._get_status(task)
            await edit_status(msg, "⏹️ " + task.error_msg)
            self.bot.schedule_status_delete(msg, failed=True)
        return len(pending)

    async def stop_tdl_tasks(self) -> tuple[bool, int]:
        async with self._control:
            # No await until the worker, its current task and all previously queued work are fixed.
            self._restore()
            manual = [(runner, task) for runner, task in self._running.items()
                      if task.mode in ("clone", "export_range") and task.status == TaskStatus.PROCESSING]
            waiting_ids = self._tdl_steps.keys() - self._tdl_running
            waiting = [(runner, task) for runner, task in self._running.items()
                       if task.mode in ('monitor_copy', 'monitor_edit') and task.job_id in waiting_ids]
            # A rejected native copy may still own reservations until its fallback unwinds.
            fallback = [(runner, task) for runner, task in waiting if task.send_started and task.mode == 'monitor_copy']
            pending, held = self._cancel_pending(cancel_tdl=[task for _, task in waiting])
            self._resume.clear()
            try:
                cancelled = [runner for runner, _ in manual + waiting]
                for runner in cancelled:
                    runner.cancel()
                await asyncio.gather(*cancelled, return_exceptions=True)
                for runner, task in fallback:
                    if runner.cancelled() and not task.send_started:
                        try:
                            self.journal.discard([task.job_id])
                        except (sqlite3.Error, OSError):
                            logger.exception("停止回退任务时清理发送记录失败：任务=%s", task.job_id)
                for _, current in manual:
                    # A manual step still in preflight has no attempted members.
                    if current.manual_meta is None and not current.send_started:
                        self.journal.discard([current.job_id])
                    if current.status == TaskStatus.PROCESSING:
                        if current.send_started:
                            current.status = TaskStatus.UNCONFIRMED
                            current.error_msg = '管理员已停止转发；投递结果待核对，不要直接重发'
                        else:
                            current.status = TaskStatus.FAILED
                            current.error_msg = '管理员已停止转发，尚未发送'
                    msg = await self._get_status(current)
                    await edit_status(msg, '⏹️ ' + (current.error_msg or '停止前已确认送达，请查看转发记录'))
                    self.bot.schedule_status_delete(msg, failed=current.status != TaskStatus.COMPLETED)
                cleared = await self._finish_pending(pending)
                return bool(manual), cleared + held
            finally:
                self._resume.set()

    def note_early_edit(self, task: ForwardTask) -> None:
        # Keep queue metadata only. No copy RPC is triggered by an unmapped edit.
        if self.journal.hold_edit(task):
            self._early_edit_count += 1
        task.delivery_recorded = True  # Keep the early row when this worker returns.

    def held_edits(self, *, job_id=None, limit=-1, offset=0):
        return [((source, mid, target), HeldEdit(jid, created_at))
                for source, mid, target, jid, created_at in self.journal.held_edit_rows(
                    job_id=job_id, limit=limit, offset=offset)]

    def clear_held_edit(self, job_id):
        if self.bot._stopping:
            raise ValueError('Bot 正在停止，请稍后重试。')
        if self.journal.discard_held_edit(job_id):
            self._early_edit_count -= 1
            return
        raise ValueError('这条记录已更新或离开队列。请刷新列表后再核对。')

    def queue_cleanup(self, categories):
        if (not isinstance(categories, (list, tuple)) or not categories
                or any(not isinstance(kind, str) or kind not in QUEUE_CLEANUP_LABELS for kind in categories)):
            raise ValueError('请选择至少一种要清理的记录。')
        candidates = {kind: [] for kind in QUEUE_CLEANUP_LABELS if kind in categories}
        digest = hashlib.sha256()
        active = {task.job_id for task in self.active_tasks()}
        if 'review' in candidates:
            for row in self.journal.reviews(limit=-1)[1]:
                if row['job_id'] in active or (self.journal.ordered and row['mode'] == 'monitor_copy'):
                    continue
                if isinstance((row.get('manual_meta') or {}).get('tdl_attempt'), dict):
                    continue
                # Late album members can change a review without changing its job ID.
                digest.update(json.dumps(row, sort_keys=True).encode('ascii'))
                candidates['review'].append(row['job_id'])
        if 'held' in candidates:
            candidates['held'] = [job for _, _, _, job, _ in self.journal.held_edit_rows()]
        digest.update(json.dumps(candidates).encode('ascii'))
        return candidates, digest.hexdigest()

    async def confirm_queue_cleanup(self, categories, snapshot):
        if self.bot._stopping:
            raise ValueError('Bot 正在停止，请稍后重试。')
        candidates, current = self.queue_cleanup(categories)
        if snapshot != current:
            raise ValueError('清理对象已变化，请重新预览后确认。')
        removed = dict.fromkeys(candidates, 0)
        if 'review' in candidates:
            removed['review'] = self.journal.resolve_reviews(candidates['review'])
        if 'held' in candidates:
            removed['held'] = self.journal.discard_held_edits(candidates['held'])
            self._early_edit_count -= removed['held']
        return removed

    async def enqueue_edit(self, event, source_id: int, mid: int, target_id: int, *, admission_epoch=None) -> Optional[int]:
        return await self.add_task(event, f"https://t.me/c/{source_id}/{mid}", None, event.chat_id,
                                   mode="monitor_edit", message_ids=[mid], source_chat_id=source_id,
                                   target_chat_id=target_id, admission_epoch=admission_epoch)

    async def reconcile_early_edits(self, task: ForwardTask, confirmed: dict[int, int]) -> None:
        if self.journal.ordered:
            if not self._early_edit_count:
                return
            self._early_retry.update((task.source_chat_id, mid, task.target_chat_id) for mid in confirmed)
            try:
                self._recover_stored_edits()
            except (sqlite3.Error, OSError):
                logger.warning('已确认转发，待映射编辑将在存储恢复后继续核对', exc_info=True)
            return
        for mid in confirmed:
            key = (task.source_chat_id, mid, task.target_chat_id)
            if held := self.journal.held_edit(key):
                job_id, last_edit_at = held
                accepted = await self.add_task(task.event, f'https://t.me/c/{task.source_chat_id}/{mid}', None,
                                               task.chat_id, mode='monitor_edit', message_ids=[mid],
                                               source_chat_id=task.source_chat_id, target_chat_id=task.target_chat_id,
                                               last_edit_at=last_edit_at)
                if accepted is not None and self.journal.discard_held_edit(job_id):
                    self._early_edit_count -= 1

    def _collect_album(self, task: ForwardTask, member_only: bool) -> None:
        key = (task.source_chat_id, task.grouped_id, task.target_chat_id)
        pending = self._albums.get(key)
        if pending:
            first, timer = pending
            task.message_ids = sorted(set(first.message_ids).union(task.message_ids))
            if first.message_ids[0] <= task.message_ids[0]:
                task.source_date = first.source_date
            first.source_date = task.source_date
            task.link = f"https://t.me/c/{task.source_chat_id}/{task.message_ids[0]}"
            task.job_id = first.job_id
            self.journal.save(task)
            first.message_ids, first.link = task.message_ids, task.link
            first.album_event_ids = task.album_event_ids
            if member_only:
                return
            timer.cancel()
            del self._albums[key]
            task = first
        else:
            self.journal.save(task)
        if not pending and member_only:
            def flush():
                del self._albums[key]
                if not self.bot._stopping:
                    self.queue.put_nowait(task)
            timer = asyncio.get_running_loop().call_later(MONITOR_ALBUM_WAIT, flush)
            self._albums[key] = (task, timer)
            return
        self.queue.put_nowait(task)

    async def add_task(self, event, link: str, status_msg_id: Optional[int], chat_id: int,
                       grouped_id: Optional[int] = None, mode: str = "clone",
                       message_ids: Optional[list[int]] = None, source_chat_id: Optional[int] = None,
                       status_client: Optional[RelayClient] = None, *, target_chat_id: int,
                       album_member: bool = False, admission_epoch: Optional[int] = None, web_key=None,
                       last_edit_at=0, boundary_review=None, admission_errors=None) -> Optional[int]:
        if self.bot._stopping or (admission_epoch is not None and admission_epoch != self.admission_epoch):
            return None  # The queue may already be drained and its worker gone.
        try:
            self._restore()
            return self._admit(event, link, status_msg_id, chat_id, grouped_id, mode, message_ids,
                               source_chat_id, status_client, target_chat_id, album_member, web_key, last_edit_at,
                               boundary_review)
        except (sqlite3.Error, OSError) as exc:
            if admission_errors is not None:
                admission_errors.append(storage_error(exc))
            logger.exception('未能保存入队记录：%s → %s', link, target_chat_id)
            return None

    def admission_error(self, result='任务未入队', *, admission_epoch=None):
        if self.bot._stopping:
            return f'⏹️ 服务正在停止，{result}'
        if admission_epoch is not None and admission_epoch != self.admission_epoch:
            return f'⏹️ 管理员已清空队列，{result}'
        return f'⚠️ 无法保存队列记录，{result}。请检查数据卷空间和写入权限。'

    def _admit(self, event, link, status_msg_id, chat_id, grouped_id, mode, message_ids,
               source_chat_id, status_client, target_chat_id, album_member, web_key=None, last_edit_at=0,
               boundary_review=None):
        observer = None
        if (mode in ('monitor_copy', 'monitor_edit') and event is not None and source_chat_id
                and getattr(event, 'chat_id', None) == utils.get_peer_id(types.PeerChannel(channel_id=source_chat_id))):
            observer = 'bot' if event.client is self.bot.client else 'user'
        source_date = 0
        if mode == 'monitor_copy':
            first = getattr(event, 'message', None)
            if grouped_id is not None:
                # Recovery may have expanded event.messages after constructing event.message.
                first = next((post for post in getattr(event, 'messages', ()) if post.id == message_ids[0]), first)
            date = getattr(first, 'date', None)
            if date is not None:
                source_date = int(date.timestamp())
            if self.bot.monitor_message_map().dismissed_copy(source_chat_id, target_chat_id, message_ids, grouped_id):
                return self.queue.qsize()
            review = self.journal.boundary_review_for(source_chat_id, target_chat_id, message_ids, grouped_id)
            if boundary_review or review:
                if not review and self.journal.boundary_approved(source_chat_id, target_chat_id, message_ids):
                    return self.queue.qsize()  # This update is a replay of already approved work.
                if review:
                    held = ForwardTask(event=None, **review)
                    held.message_ids = sorted(set(held.message_ids).union(message_ids))
                    held.link = f'https://t.me/c/{source_chat_id}/{held.message_ids[0]}'
                    if message_ids[0] == held.message_ids[0] and source_date:
                        held.source_date = source_date
                else:
                    mappings = self.bot.monitor_message_map()
                    if mappings.batch_copy_state(source_chat_id, target_chat_id, message_ids,
                                                 whole_album=grouped_id is not None) == TaskStatus.COMPLETED:
                        return self.queue.qsize()
                    held = ForwardTask(event=None, link=link, status_msg_id=None, chat_id=chat_id,
                                       target_chat_id=target_chat_id, source_chat_id=source_chat_id,
                                       created_at=time.time(), source_date=source_date, mode=mode, message_ids=message_ids,
                                       grouped_id=grouped_id, observer=observer, boundary_review=boundary_review)
                    logger.warning('来源边界需核对：%s → %s（%s）', link, target_chat_id, boundary_review)
                self.journal.save(held, 'review')
                return self.queue.qsize()
        if observer is not None:
            merged_album = False
            for jid, waiting in list(self._peer_wait.items()):
                if waiting.waiting_for_album:
                    if (mode != 'monitor_copy' or waiting.source_chat_id != source_chat_id
                            or waiting.grouped_id != grouped_id or waiting.target_chat_id != target_chat_id):
                        continue
                    observed = sorted(set(waiting.message_ids).union(message_ids))
                    snapshot = waiting.album_event_ids
                    if not album_member and len(message_ids) >= 2 and set(snapshot or ()).issubset(message_ids):
                        snapshot = list(message_ids)
                    first_date = source_date if message_ids[0] == observed[0] and source_date else waiting.source_date
                    first_link = f'https://t.me/c/{source_chat_id}/{observed[0]}'
                    self.journal.save(replace(waiting, message_ids=observed, album_event_ids=snapshot, observer=observer,
                                              source_date=first_date, link=first_link))
                    waiting.message_ids, waiting.album_event_ids = observed, snapshot
                    waiting.source_date, waiting.link = first_date, first_link
                    waiting.event, waiting.observer = event, observer
                    self._leave_album_wait(waiting)
                    self.queue.put_nowait(waiting)
                    merged_album = True
                    continue
                if waiting.source_chat_id == source_chat_id:
                    waiting.event, waiting.observer = event, observer
                    self.journal.save(waiting)
                    del self._peer_wait[jid]
                    self.queue.put_nowait(waiting)
            if merged_album:
                return self.queue.qsize()
        task = ForwardTask(
            event=event,
            link=link,
            status_msg_id=status_msg_id,
            chat_id=chat_id,
            status_client=status_client or getattr(event, 'client', None),
            created_at=time.time(),
            source_date=source_date,
            grouped_id=grouped_id,
            album_event_ids=list(message_ids) if (mode == 'monitor_copy' and grouped_id is not None
                                                  and not album_member and len(message_ids) >= 2) else None,
            mode=mode,
            message_ids=message_ids,
            source_chat_id=source_chat_id,
            observer=observer,
            target_chat_id=target_chat_id,
        )
        if web_key is not None:
            task.origin = "web"
            job_id, created = self.journal.admit_web(task, web_key)
            if created:
                self.queue.put_nowait(task)
            return job_id
        if mode == "monitor_edit":
            if (self.journal.ordered and self.journal.pending_copy(source_chat_id, target_chat_id, message_ids[0])
                    and not self.active_copy(task)
                    and self.bot.monitor_message_map().copy_state(*task.edit_key) == TaskStatus.PENDING):
                # Clone reads the current source. An edit during a send must still be reconciled.
                self.bot.admission_alerts.merge_edit(task.edit_key, last_edit_at)
                return self.queue.qsize()
            if last_edit_at:
                task.last_edit_at = last_edit_at
                self.refresh_deadline(task)
            existing = self._edits.get(task.edit_key)
            if existing is not None:
                if existing.followup is None and self._needs_edit_followup(existing):
                    self.journal.save(task)
                    existing.followup = task
                merged = existing.followup or existing
                if task is not merged and task.last_edit_at > merged.last_edit_at:
                    updated = replace(merged, last_edit_at=task.last_edit_at, auto_tdl_attempt=None)
                    self.refresh_deadline(updated)
                    self.journal.save(updated)
                    merged.last_edit_at = updated.last_edit_at
                    merged.auto_tdl_attempt = updated.auto_tdl_attempt
                    merged.retry_ready_at = updated.retry_ready_at
                    merged.wait_reason = updated.wait_reason
                    merged.edit_ready_at, merged.ready_at = updated.edit_ready_at, updated.ready_at
                if observer:
                    merged.event, merged.observer = event, observer
                logger.info('频道编辑已合并：任务=%s 来源=%s/%s 目标=%s',
                            merged.job_id, source_chat_id, message_ids[0], target_chat_id)
                return self.queue.qsize()
        if mode == "monitor_copy" and grouped_id is not None:
            self._collect_album(task, album_member)
        else:
            self.journal.save(task)
            if mode == 'monitor_edit':
                self._edits[task.edit_key] = task
                logger.info('频道编辑已入队：任务=%s 来源=%s/%s 目标=%s',
                            task.job_id, source_chat_id, message_ids[0], target_chat_id)
            if task.ready_at > time.time():
                self._schedule_retry(task, task.ready_at - time.time())
            else:
                self.queue.put_nowait(task)
        position = self.queue.qsize()
        logger.info(f"任务已加入队列，位置: {position}, mode: {mode}")
        return position

    def next_ready(self):
        if not self.journal.ordered:
            return self.queue.get_nowait()
        heads = self.journal.copy_heads()
        active = {task.target_chat_id for task in self.active_tasks() if task.mode == 'monitor_copy'}
        pending = self.queue._queue
        for index, task in enumerate(pending):
            if task.mode == 'monitor_copy':
                if task.target_chat_id in active or heads.get(task.target_chat_id, (None,))[0] != task.job_id:
                    continue
            # Preserve the relative order of other channels and manual tasks.
            pending.rotate(-index)
            ready = self.queue.get_nowait()
            pending.rotate(index)
            return ready
        self.queue.available.clear()
        return None

    def order_wait(self, task):
        if not self.journal.ordered:
            return ''
        target = task.target_chat_id
        head = self.journal.copy_heads().get(target)
        if not head:
            return '正在核对队列记录'
        if head[0] != task.job_id:
            return f'等待前序任务 #{head[0]} 完成'
        listener = self.bot.automatic_listener()
        if listener is None or not listener.is_connected():
            return self.bot.automatic_listener_status()
        routes = self.bot._configured_monitor_routes(
            self.bot.target_chat_id, self.bot.monitor_chat_ids, self.bot.channel_pairs, self.bot.strict_pairs)
        sources = [source for source, (_, destination, _) in routes.items() if destination == target]
        # Start recovery for all contributing sources together, even if one is still catching up.
        published = task.source_date if len(sources) > 1 else 0
        waiting = [source for source in sources if not listener.order_ready(source, published)]
        if waiting:
            return f'正在补拉源频道 {waiting[0]} 的更新，等待确认发帖顺序'
        return ''

    async def _worker(self):
        while self.running and not self.bot._stopping:
            await self._resume.wait()
            await self.queue.available.wait()
            async with self._account_admission:
                await self._native.acquire()
                if self.queue.empty() or not self._resume.is_set() or self.bot._stopping:
                    if self.queue.empty():
                        self.queue.available.clear()
                    self._native.release()
                    continue
                try:
                    task = self.next_ready()
                except sqlite3.Error:
                    logger.exception('读取转发顺序失败，稍后重试')
                    self._native.release()
                    await asyncio.sleep(2)
                    continue
                if task is None:
                    self._native.release()
                    continue
                self.current_task = task
                task.started_at = time.monotonic()
                task.status = TaskStatus.PROCESSING
                runner = asyncio.create_task(self._run_task(task))
                self._running[runner] = task
                runner.add_done_callback(self._task_finished)

    async def _run_task(self, task):
        try:
            await self._process_task(task)
        except Exception as exc:
            task.status, task.error_msg = TaskStatus.FAILED, str(exc)
            logger.exception("队列处理异常")
            if (self.journal.ordered and task.mode == 'monitor_copy' and not task.delivery_recorded
                    and isinstance(exc, (sqlite3.Error, OSError))):
                self._park_copy(task, storage_error(exc))
            if self.journal.ordered and task.mode == 'monitor_edit' and isinstance(exc, (sqlite3.Error, OSError)):
                for edit in (task, task.followup):
                    if edit is None or edit.delivery_recorded:
                        continue
                    edit.status = TaskStatus.PENDING
                    self._store_wait[edit.job_id] = edit
                    self.bot._record_monitor_failure('monitor_edit', edit.source_chat_id, edit.target_chat_id,
                                                     edit.message_ids, '编辑存储 · ' + storage_error(exc),
                                                     edit.last_edit_at)

    def _task_finished(self, runner):
        task = self._running.pop(runner)
        self._tdl_steps.pop(task.job_id, None)
        if self.current_task is task:
            self.current_task = None
            self._native.release()
        if not self.queue.empty():
            self.queue.available.set()
        self.queue.task_done()

    @asynccontextmanager
    async def tdl_step(self, task):
        scheduled = self._running.get(asyncio.current_task()) is task
        if scheduled:
            self._tdl_steps[task.job_id] = task
            self.current_task = None
            self._native.release()
        try:
            async with self.bot.tdl_queue.slot(f'转发任务 #{task.job_id}'):
                if scheduled:
                    self._tdl_running.add(task.job_id)
                yield
        finally:
            if scheduled:
                # Keep started steps protected while they wait to process the receipt.
                try:
                    if not asyncio.current_task().cancelling():
                        await self._native.acquire()
                        self.current_task = task
                finally:
                    self._tdl_running.discard(task.job_id)
                    self._tdl_steps.pop(task.job_id, None)

    def _clean_progress_line(self, line: str, max_len: int = 800) -> str:
        clean_line = re.sub(r'\x1b\[[0-9;]*[A-Za-z]', '', line).strip()
        if len(clean_line) > max_len:
            clean_line = clean_line[-max_len:]
        return clean_line

    def _format_last_output(self, output: str, max_len: int = 1000) -> str:
        lines = [self._clean_progress_line(line, 300) for line in output.splitlines() if line.strip()]
        if not lines:
            return ""
        text = "\n".join(lines[-3:])
        if len(text) > max_len:
            text = text[-max_len:]
        return text

    async def _process_task(self, task: ForwardTask):
        try:
            await self._deliver(task)
        except Exception as exc:
            if self.journal.ordered and task.auto_tdl_attempt and isinstance(exc, sqlite3.Error):
                # The durable attempt still owns the receipt. Let the watcher
                # reconcile it instead of converting it to a manual review.
                raise
            if not task.delivery_recorded and (task.send_started or
                    (self.journal.ordered and task.mode == 'monitor_copy')):
                task.pause_reason = '任务异常中断，请核对目标频道'
                self.journal.save(task, 'review')
                task.delivery_recorded = True
            raise
        if task.mode not in ('monitor_copy', 'monitor_edit'):
            return  # Manual delivery is finalized before updating the status message.
        if task.delivery_recorded:
            return
        if task.status == TaskStatus.UNCONFIRMED:
            if task.mode == 'monitor_copy':
                try:
                    unresolved = [mid for mid in task.message_ids if self.bot.monitor_message_map().copy_state(
                        task.source_chat_id, mid, task.target_chat_id) != TaskStatus.COMPLETED]
                except sqlite3.OperationalError as exc:
                    if not sqlite_is_busy(exc):
                        raise
                    # Post-dispatch lock: keep the whole job. Recovery can narrow it when the map is readable.
                    self.journal.save(task, 'review')
                else:
                    self.record_copy_result(task, unresolved)
            else:
                self.journal.save(task, 'review')
        elif task.status != TaskStatus.PENDING:
            self.journal.discard([task.job_id])

    async def _deliver(self, task: ForwardTask):
        if task.mode == "monitor_edit":
            if task.edit_ready_at > time.time():
                self.defer_until(task)
                return
            task.status = TaskStatus.PROCESSING
            logger.info('开始执行频道编辑：任务=%s 来源=%s/%s 目标=%s',
                        task.job_id, task.source_chat_id, task.message_ids[0], task.target_chat_id)
            try:
                await self.bot.process_monitor_task(task)
            except BaseException:
                if self._edits.get(task.edit_key) is task:
                    self._edits.pop(task.edit_key)
                raise
            if task.status == TaskStatus.PENDING:  # The retry already reads the latest source.
                if task.auto_tdl_attempt:
                    return  # Deferred receipt check still owns its separate follow-up.
                if task.followup:
                    if task.followup.last_edit_at > task.last_edit_at:
                        task.last_edit_at = task.followup.last_edit_at
                        task.auto_tdl_attempt = None
                        self.refresh_deadline(task)
                        if task.job_id in self._peer_wait:
                            self.journal.save(task, 'wait_peer')
                        elif task.job_id in self._store_wait:
                            self.journal.save(task, 'wait_store')
                        else:
                            self.defer_until(task, reschedule=False)
                    self.journal.discard([task.followup.job_id])
            elif task.followup:
                self._edits[task.edit_key] = task.followup
                self.refresh_deadline(task.followup)
                if task.followup.ready_at > time.time():
                    self._schedule_retry(task.followup, task.followup.ready_at - time.time())
                else:
                    self.queue.put_nowait(task.followup)
            else:
                self._edits.pop(task.edit_key, None)
            task.followup = None
            return
        if task.mode == "monitor_copy":
            await self.bot.process_monitor_task(task)
            return

        msg = await self._get_status(task)
        target = task.target_chat_id
        first = task.message_ids[0] if task.message_ids else None
        details = [self.bot.transfer_context(task.link, target, source=task.source_chat_id, first=first)]
        if task.mode == 'export_range' and task.message_ids:
            details.append(f'范围：{first}-{task.message_ids[-1]}')
        title = "正在转发"

        last_update = None

        async def progress(line):
            nonlocal last_update
            clean = self._clean_progress_line(line)
            if not clean or re.search(r'\b(?:CPU|Memory|Goroutines):', clean):
                return
            now = time.monotonic()
            if msg is None or (last_update is not None and now - last_update < 2):
                return
            last_update = now
            text = "\n".join([title, *details, "", "进度：", clean])
            await edit_status(msg, text[:3900])

        async def clone_progress(confirmed, total, batch, batches, record):
            amount = None if record is None else tdl_transfer_bytes(record)
            if record is not None and amount is None:
                return
            text = f'TDL clone · 正在发送第 {batch}/{batches} 批\n已确认 {confirmed}/{total} 条'
            if amount is not None:
                text += f'\n当前传输：{size_label(amount)}'
            await progress(text)

        is_range = task.mode == 'export_range'
        d = Delivery('范围转发' if is_range else '手动转发', '未发布')
        output = ''
        unknown_size_pending = False
        retry_receipt = False

        def mark(changes):
            self.journal.mark_manual(task, changes)
            if d.members is not None:
                d.members.update(changes)
            if UNKNOWN in changes.values():
                task.send_started = True

        try:
            if task.mode not in ('clone', 'export_range'):
                raise ValueError(f'未知手动任务类型：{task.mode}，未发送')
            if target is None:
                raise ValueError('未配置目标频道 ID')
            with tempfile.TemporaryDirectory(prefix='manual-forward-') as directory:
                export = os.path.join(directory, 'export.json')
                integrated = getattr(self.bot, 'console_data', None) is not None
                if integrated:
                    route, batches = await relay_delivery.plan(self.bot, task)
                    source = route[1].channel_id
                    ids = [mid for batch in batches for mid in batch]
                    mid = ids[0]
                    d.members = dict.fromkeys(ids, FAILED)
                elif is_range:
                    first, last = task.message_ids
                    source = task.source_chat_id
                    title = '正在导出消息范围'
                    await edit_status(msg, "\n".join([title, *details]))
                    ok, diag = await self.bot.tdl.export_range(source, first, last, export, progress)
                    if not ok:
                        raise ValueError(diag)
                    ids = await asyncio.to_thread(manual_forward.read_export, export, source, first, last)
                    d.members = dict.fromkeys(ids, FAILED)
                    task.message_count = len(ids)
                    if not ids:
                        raise ValueError('导出结果为空，未发送')
                    mid = ids[0]
                else:
                    source, mid = self.bot.tdl.parse_message_link(task.link)
                    ids = [mid] if mid and task.link.endswith('?single') else None
                    d.members = None if ids is None else dict.fromkeys(ids, FAILED)
                d.source_channel = source
                details[0] = self.bot.transfer_context(task.link, target, source=source, first=first)
                if not integrated:
                    route = (await manual_forward.select_route(self.bot, task, source, mid)
                             if MANUAL_FORWARD_MODE == 'auto' else None)
                group = None
                if route:
                    client, peer, _, post = route
                    d.source_channel = peer.channel_id
                    details[0] = self.bot.transfer_context(task.link, target, source=peer.channel_id, first=first)
                    d.route = 'Bot 发布' if client is self.bot.client else '用户账号发布'
                    if not is_range and not integrated:
                        group = None if task.link.endswith('?single') else post.grouped_id
                        ids = ([p.id for p in await read_members(client, peer, [mid], group)]
                               if group is not None else [mid])
                        d.members, d.album = dict.fromkeys(ids, FAILED), group is not None
                else:
                    d.route = MANUAL_TDL_ROUTE
                if integrated:
                    d.route = '原生转发'
                    d.album_groups = [batch for batch in batches if len(batch) > 1]
                    d.album = len(batches) == 1 and len(batches[0]) > 1
                task.message_count = len(d.members) if d.members is not None else None
                title = '正在转发：' + d.route
                await edit_status(msg, "\n".join([title, *details]))
                task.manual_meta = dict(key=secrets.token_hex(16), kind=d.kind, route=d.route,
                                        album=d.album, known=d.members is not None, source=d.source_channel)
                if d.album_groups:
                    task.manual_meta["album_groups"] = d.album_groups
                try:
                    self.journal.prepare_manual(task, d.members)
                except Exception:
                    task.manual_meta = None  # No publication started and no checkpoint committed.
                    raise
                if integrated:
                    await relay_delivery.publish(self.bot, task, route, source, batches, mark, d, progress=clone_progress)
                elif route:
                    await manual_forward.publish(self.bot, route, ids, group, mark,
                                                 tdl_step=partial(self.tdl_step, task))
                else:
                    async with self.bot.tdl_queue.slot(f'转发任务 #{task.job_id}'):
                        mark(dict.fromkeys(ids or (), UNKNOWN))
                        task.send_started = True
                        if is_range:
                            ok, diag = await self.bot.tdl.forward_from_export(export, target, progress, scope=(source, d.members))
                        else:
                            ok, diag = await self.bot.tdl.forward_clone(task.link, target, progress)
                    pending = ok or isinstance(diag, UnconfirmedReceipt)
                    unknown_size_pending = d.members is None and pending
                    if not pending:
                        mark(dict.fromkeys(ids or (), FAILED))
                    elif d.members is not None:
                        mark(dict.fromkeys(getattr(diag, 'failed_members', ()), FAILED))
                    output = str(diag)
        except asyncio.CancelledError:
            # The journal already distinguishes attempted members from the unsent tail.
            if task.manual_meta:
                self._recover_manual(task)
            raise
        except Exception as exc:
            output = str(exc) or type(exc).__name__
            retry_receipt = isinstance(exc, relay_delivery.ReceiptUnavailable)
            if isinstance(exc, errors.SlowmodeWait):
                output = f'目标频道开启了慢速模式，本批未发送。请等待 {exc.seconds} 秒后再试。'
            unknown_size_pending = d.members is None and task.send_started
            logger.warning('手动任务停止：%s：%s', task.link, output)

        ok = bool(d.members) and all(r > 0 for r in d.members.values())
        pending = unknown_size_pending or UNKNOWN in (d.members or {}).values()
        task.status = TaskStatus.COMPLETED if ok else TaskStatus.UNCONFIRMED if pending else TaskStatus.FAILED
        task.error_msg = UnconfirmedReceipt(output) if pending else '' if ok else output
        if task.manual_meta:
            task.manual_meta.update(pending=pending, ok=ok, diagnostic=str(task.error_msg))
        record_id = self._log_manual(task, d, ok)
        if task.manual_meta:
            if isinstance(record_id, str):
                task.manual_meta['history_id'] = record_id
            self.journal.save(task, 'review' if retry_receipt else 'sending')
            # Do not throw away the only durable receipts before JSON is on disk.
            flushed = await asyncio.to_thread(self.bot.forward_log.flush)
            if retry_receipt:
                self._schedule_manual_receipt_retry()
            elif flushed:
                self._finish_manual(task, pending)
        else:
            self.journal.discard([task.job_id])
        heading = '✅ 转发已确认' if ok else '⚠️ 投递结果待核对' if pending else '❌ 转发未全部完成'
        links = [target_post_ref(target, r, album_member=d.album)
                 for r in islice((r for r in (d.members or {}).values() if r > 0), 5)]
        summary = [heading, *details, f'发送方式：{d.route}', delivery_counts(d.fields())]
        if links:
            summary += ['目标帖：', *links]
        else:
            summary.append('未取得目标消息 ID，暂无链接')
        if output:
            summary.append(self._format_last_output(output))
        summary.append(f'完整转发记录：/flog id {record_id}')
        await edit_status(msg, "\n".join(summary))
        self.bot.schedule_status_delete(msg, failed=not ok)

    def _log_manual(self, task, d, ok, *, replay=False):
        link = task.link
        if task.mode == 'export_range':
            link += ' · 范围 ' + '–'.join(map(str, task.message_ids))
        meta = task.manual_meta or {}
        return self.bot.forward_log.add(link, task.target_chat_id, ok, task.error_msg, delivery=d,
                                        operation_key=meta.get('key'), replay=replay, job_id=task.job_id,
                                        origin=task.origin, previous_id=meta.get('history_id'))

    def _finish_manual(self, task, review):
        meta, task.manual_meta = task.manual_meta, None
        task.manual_review_album = bool(meta['album']) if review else None
        try:
            self.journal.finish_manual(task, review)
        except BaseException:
            task.manual_meta = meta
            task.manual_review_album = None
            raise

    def _schedule_manual_receipt_retry(self):
        if self._manual_receipt_timer is None and not self.bot._stopping:
            self._manual_receipt_timer = asyncio.get_running_loop().call_later(10, self._retry_manual_receipts)

    def _retry_manual_receipts(self):
        self._manual_receipt_timer = None
        if self.bot._stopping:
            return
        try:
            for job, fields in self.journal.manual_receipt_waiters():
                self._recover_manual(ForwardTask(event=None, job_id=job, **fields))
        except (OSError, sqlite3.Error):
            logger.exception('TDL 回执恢复暂时无法读取队列或写入结果，将重试')
            self._schedule_manual_receipt_retry()

    def _recover_manual(self, task):
        meta = task.manual_meta
        members = self.journal.manual_members(task) if meta['known'] else None
        retry_receipt = False
        try:
            recovered = relay_delivery.recover_manual_receipt(self.bot, task, members)
        except relay_delivery.ReceiptUnavailable:
            retry_receipt = True
        else:
            if recovered:
                self.journal.mark_manual(task, recovered)
                members.update(recovered)
        d = Delivery(meta['kind'], meta['route'], members, meta['album'], meta.get('source'))
        d.album_groups = meta.get('album_groups')
        pending = meta.get('pending', True) if members is None else UNKNOWN in members.values()
        ok = bool(members) and all(r > 0 for r in members.values())
        text = meta.get('diagnostic', '任务中断，已保存取得的回执；请查看成员明细核对。')
        if retry_receipt:
            text = 'TDL 回执暂时无法读取，后台将继续核对，请勿直接重发。'
        task.status = TaskStatus.COMPLETED if ok else TaskStatus.UNCONFIRMED if pending else TaskStatus.FAILED
        task.error_msg = UnconfirmedReceipt('待核对：' + text) if pending else '' if ok else text
        if retry_receipt:
            self.journal.save(task, 'review')
            self._schedule_manual_receipt_retry()
        record_id = self._log_manual(task, d, ok, replay=True)
        if isinstance(record_id, str) and meta.get('history_id') != record_id:
            meta['history_id'] = record_id
            self.journal.save(task, 'review' if retry_receipt else 'sending')
        flushed = self.bot.forward_log.flush()
        if not retry_receipt and flushed:
            self._finish_manual(task, pending)
        elif not flushed and meta.get('tdl_attempt'):
            self.journal.save(task, 'review')
            self._schedule_manual_receipt_retry()

    def task_groups(self):
        # Consume these iterators synchronously on the owning loop without moving tasks.
        def entries(tasks):
            return ((task, None) for task in tasks)

        timers = sorted(self._retry_timers.items(), key=lambda pair: pair[0].when())
        return {
            'current_task': entries([self.current_task] if self.current_task is not None else ()),
            'tdl_steps': entries(self._tdl_steps.values()),
            'queued': entries(self.queue._queue),
            'retry': ((task, timer.when()) for timer, task in timers),
            'albums': ((task, timer.when()) for task, timer in self._albums.values()),
            'peer': entries(self._peer_wait.values()),
            'store': entries(self._store_wait.values()),
        }

    def describe_task(self, category, task, ready_at=None):
        now, monotonic_now = time.time(), time.monotonic()
        if category == 'peer' and task.job_id in self._album_rechecks:
            ready_at = self._album_rechecks[task.job_id].when()
        ids = task.message_ids or ()
        bounds = (ids[0], ids[-1]) if task.mode == 'export_range' and ids else None
        count = task.message_count
        if count is None:
            if ids and not bounds:
                count = len(ids)
            elif task.mode == 'clone' and task.link.endswith('?single'):
                count = 1
        link = (post_url(task.source_chat_id, bounds[0]) if bounds else None) or task.link
        # Deliberate allowlist; Task objects can also contain clients, events and live requests.
        info = dict(job_id=task.job_id, mode=task.mode, link=link, target_chat_id=task.target_chat_id,
                    source_label=self.bot.source_channel_label(task.link, task.source_chat_id),
                    target_label=self.bot.channel_label(task.target_chat_id),
                    count=count, range=bounds, age=max(0, int(now - task.created_at)) if task.created_at else 0,
                    retries=task.retries, store_retries=task.store_retries,
                    ready_in=max(0, math.ceil(ready_at - monotonic_now)) if ready_at is not None else 0,
                    waiting_for_album=task.waiting_for_album)
        if category == 'current_task':
            info.update(followup=task.followup is not None,
                        elapsed=max(0, int(monotonic_now - task.started_at)) if task.started_at else 0)
        if category == 'queued' and task.mode == 'monitor_copy' and self.journal.ordered:
            head = self.journal.copy_heads().get(task.target_chat_id)
            if head and head[0] != task.job_id:
                info['wait_reason'] = f'等待前序任务 #{head[0]} 完成'
                info['blocked_by'] = head[0]
        if category == 'retry':
            info['wait_reason'] = task.wait_reason
        elif category == 'tdl_steps':
            info['tdl_running'] = task.job_id in self._tdl_running
            if not info['tdl_running']:
                activity = self.bot.tdl_queue.activity
                remaining = math.ceil(self.bot.tdl_queue.blocked_until - time.time())
                if remaining > 0:
                    info['wait_reason'] = f'TDL 账号限流，剩余 {remaining} 秒'
                elif activity:
                    info['wait_reason'] = f'{activity} 正在使用 TDL'
                elif accounts.runtime_lock.locked():
                    info['wait_reason'] = '账号会话正在更新'
                else:
                    info['wait_reason'] = '等待 TDL 空闲'
        elif category == 'queued' and not info.get('blocked_by'):
            if not self._resume.is_set():
                info['wait_reason'] = '队列正在停止'
            elif self.current_task:
                info['wait_reason'] = f'正在处理转发任务 #{self.current_task.job_id}'
            else:
                info['wait_reason'] = '等待队列按顺序处理'
        elif category == 'peer' and task.waiting_for_album:
            info['wait_reason'] = '尚未确认源相册的完整成员'
        elif category == 'peer':
            info['wait_reason'] = '频道信息尚未就绪，等待频道更新'
        elif category == 'store':
            if self._head_watch is not None:
                info['wait_reason'] = ('等待存储恢复，自动核对编辑' if task.mode == 'monitor_edit'
                                       else '等待存储恢复，自动核对队首任务')
                if task.wait_reason:
                    info['wait_reason'] += f' · {task.wait_reason}'
            else:
                info['wait_reason'] = '映射库被锁定，解锁后重启可恢复'
        return info

    def snapshot(self, limit: int = 10) -> dict:
        """Read live queue metadata without rescheduling work or consulting the journal."""
        limit = max(0, limit)
        groups = self.task_groups()
        current = self.current_task
        current_info = self.describe_task('current_task', current) if current is not None else None
        counts = dict(queued=self.queue.qsize(), retry=len(self._retry_timers), albums=len(self._albums),
                      peer=len(self._peer_wait), store=len(self._store_wait),
                      early_edits=self._early_edit_count, followup=int(bool(current_info and current_info['followup'])))
        del groups['current_task']
        return dict(running=self.running, stopping=not self._resume.is_set(), counts=counts,
                    retrying_held=bool(self._early_retry),
                    current_task=current_info, tdl_count=len(self._tdl_steps), tdl_running=len(self._tdl_running),
                    **{category: [self.describe_task(category, task, ready_at)
                                  for task, ready_at in islice(entries, limit)]
                       for category, entries in groups.items()})

    def get_queue_status(self) -> dict:
        current = self.current_task or next(iter(self._tdl_steps.values()), None)
        return {
            "queue_size": (self.queue.qsize() + len(self._retry_timers) + len(self._albums)
                           + len(self._peer_wait) + len(self._store_wait) + self._held_edit_count()),
            "waiting_for_store": len(self._store_wait),
            "current_task": {
                "link": current.link[:50],
                "status": current.status.value
            } if current else None,
            "running": self.running
        }

# 管理员启动通知和 /start 使用简明首页；/help 提供分步向导和命令用法。
START_MESSAGE_ADMIN = """🤖 消息转发助手 · 管理面板

• 转发帖子：直接发送原消息或帖子链接。
• 自动转发：配置监听频道和目标频道后，新帖会自动转发，原帖编辑会同步到目标帖。
• 手动同步：点击「🔄 手动同步」后发送原帖链接，可更新已有映射的帖子，也可打开对应的待核对任务。"""

HELP_MESSAGE_ADMIN = """消息转发助手使用向导

在与 Bot 的私聊中发送 /start 打开管理面板，发送 /help 随时查看本向导。

1. 第一次用，先转发一条试试

打开「频道管理 → 更换默认目标」，选择接收消息的频道。然后把一条频道消息转发给 Bot，或直接发送原帖链接。打开「任务队列」就能看到处理进度。

• /showto 查看当前默认目标
• /forwardto 1234567890 把这个频道设为默认目标
• /channelname <频道ID> <备注> 给频道加备注，输入 - 可清除备注

设置频道时，可以使用数字 ID、以 -100 开头的频道 ID、@用户名 或 t.me 链接。频道备注用来方便辨认。

2. 想在网页上操作

在 Bot 首页点「打开 WebUI」，再打开 Bot 发来的一次性登录链接。链接 2 分钟内有效。

进入 WebUI 后，可在「工作台设置」扫码登录所需账号。

• TDL 账号用于自动复制、编辑同步和下载。请先确认这个账号已加入源频道，并有目标频道发帖权限。
• Kurigram 用户会话默认监听新帖和编辑，也可用于手动转发和人工核对。可在「频道管理 → 自动同步设置」切换到 TDL 监听。

WebUI 和 Bot 共用设置，配置保存在 /data 数据卷中。

3. 让源频道自动同步

打开「频道管理 → 管理监听频道」，添加要跟踪的源频道。以后这个频道发新帖，Bot 就会把它发到目标频道。源帖正文、媒体说明或支持的图片和视频有改动时，Bot 会更新对应的目标帖。

如果多个源频道要分别发往不同目标，打开「频道管理 → 频道配对」，为每个源频道选好目标，再启用「严格一对一」。手动转发和批量转发使用默认目标频道。

在使用默认目标的模式下，也可以用命令管理监听频道。

• /monitor 查看监听列表
• /monitor add 9876543210 添加监听频道
• /monitor del 9876543210 移除监听频道，填写频道的裸 ID

例如，原帖链接是 https://t.me/c/9876543210/42，其中 9876543210 是频道裸 ID，42 是消息 ID。

4. 调整发帖间隔和编辑等待时间

在 Bot 打开「频道管理 → 自动同步设置」，或直接发送 /syncpace。网页入口在「工作台设置 → 自动同步」。

• 频道发送间隔。同一个目标频道，两次自动发送或更新至少隔这么久。一个相册算一次。每个频道单独计时。
• 编辑等待时间。源帖每改一次，就重新计时。等这段时间里没有再改，Bot 就同步最新版本。

两项都以秒为单位，可填 0 到 3600 的整数。输入 0 可关闭这项等待。保存后立即生效。Telegram 要求等待更久时，以更晚的时间为准。

• /syncpace 1234567890 5 将这个目标频道的发送间隔设为 5 秒
• /syncpace edit 3 将编辑等待时间设为 3 秒

5. 原帖改了，目标帖还没更新

点「手动同步」，按提示发送原帖链接。也可以发下面任一条命令。

• /resync https://t.me/c/9876543210/42
• /resync 9876543210 42

如果 Bot 已记录原帖对应哪条目标帖，就会更新那条目标帖。看到「待映射编辑」时，表示编辑正在等这个对应关系。常见情况是原帖刚发布就被改了，首次转发还在排队。点「任务队列 → 待映射编辑 → 详情」可以查看原帖和目标频道。建立对应关系后，Bot 会自动同步源帖的最新版本。
人工核对后决定放弃本次等待，可在详情中选择「清理这条待映射编辑…」并确认。

如果看到「待核对」，请先打开详情，再到目标频道确认实际发出了哪些内容。

6. 一次转发多条旧帖

点「批量转发」，按提示发送同一频道的起始和结束原帖链接。也可以直接发下面这条命令。

/export_range 9876543210 100 200

100 和 200 分别是起始和结束消息 ID。Bot 会按这个范围处理，包含起止两条。

7. 下载图片、视频和其他文件

点「下载暂存」，选择按原帖链接下载，或按消息 ID 范围下载。一次最多提交 20 条原帖链接，用空格或换行分隔。相册默认整组下载。只想下载其中一项时，可以选择「只下载此项」，或在原帖链接末尾加 ?single。

• /download 打开下载暂存
• /download <原帖链接> 预览要下载的内容
• /download <频道名称或ID> 100-120 预览这个消息范围内的文件
• /download range <起始原帖链接> <结束原帖链接> 用同一频道的起止链接指定范围
• /download tasks 查看下载任务
• /download pause <任务ID或all> 暂停下载
• /download resume <任务ID或all> 恢复下载
• /download restart <任务ID> 确认后重新下载

下载完成后，在 Bot 的「下载暂存 → 下载记录」，或 WebUI 的「文件暂存区 → 下载记录」查看来源和完成时间。下载好的文件在「文件暂存区」预览，在 Bot 的「暂存文件列表」管理。

8. 查看和清理记录

• 转发记录可查看发送结果、目标帖链接和失败提示。Bot 和 WebUI 都可清空管理员共用的本地转发记录。
• 源帖映射可查看一条原帖对应哪条目标帖，也可设置映射保留天数。填 0 可永久保留。
• 下载记录可查看自己已完成的下载。可以在详情清理单条，也可以在列表清理全部。下载好的文件由暂存区单独管理。

常用命令

• /flog [页码] 查看转发记录
• /flog id <记录号> [详情页码] 查看一条转发的详情
• /flog clear 清空全部本地转发记录
• /mappings [页码] 查看源帖映射

9. 处理队列和限流

• /queue 打开任务队列，查看转发、下载、待映射编辑和待核对任务。
• /queue done <任务ID> 移除一项已核对的普通待核对记录。/queue done all 可移除全部普通待核对记录。
• /queue album <任务ID> <实际项数> 用于已经发完、仍在等待补齐的源相册。先数清源相册的实际项数，再提交 2 到 10 之间的数字。Bot 核对一致后会重新入队。
• /queue confirm <任务ID> [实际项数] 用于核实发布时间与启动或停止同秒的原帖。相册需填写实际项数。
• /tdlstop 停止手动转发并清空等候中的转发任务。
• 自动转发按目标频道顺序发布。队首异常时请打开 /queue 核对原帖，确认未发送后可重试，或明确跳过。
• /restart 重启 Bot。"""


# ─────────────────────────── Helpers ───────────────────────────
def parse_admin_ids(raw: str, name: str = 'ADMIN_IDS') -> list[int]:
    result = {}
    for item in raw.split(','):
        item = item.strip()
        if not item:
            continue
        if not re.fullmatch(r'[0-9]{1,19}', item) or not 0 < int(item) < 2**63:
            logger.warning("忽略 %s 中的无效用户 ID（须为正整数）", name)
            continue
        result[int(item)] = None  # Keep notification order without notifying twice.
    return list(result)


def parse_chat_id(text: str) -> Optional[int]:
    # Environment settings also accept private links (no network during startup).
    try:
        peer = parse_reference(text).peer
    except ValueError:
        return None
    return peer if isinstance(peer, int) else None


def targets_submessage(query: str) -> bool:
    return any(key.lower() in {'comment', 'thread'} for key, _ in parse_qsl(query, keep_blank_values=True))


def parse_private_channel_link(text: str) -> tuple[Optional[int], Optional[int]]:
    """Return the bare channel and optional post. A comment/thread is not its parent post."""
    path, _, query = text.partition('?')
    if targets_submessage(query):
        return None, None
    match = re.fullmatch(r"https?://t\.me/c/([1-9][0-9]{0,18})(?:/([0-9]{1,10}))?/?", path)
    if not match:
        return None, None
    channel = int(match[1])
    mid = int(match[2]) if match[2] is not None else None
    if channel > MAX_CHANNEL_ID or (mid is not None and not 0 < mid < 2**31):
        return None, None
    return channel, mid


def parse_export_range_args(parts: list[str]) -> tuple[Optional[int], Optional[int], Optional[int], Optional[str]]:
    """Accept exactly a chat + two IDs, or a starting post + one ID/post in the same chat."""
    def invalid(reason):
        return None, None, None, reason

    def message_id(value):
        return int(value) if re.fullmatch(r'[0-9]{1,10}', value) else None

    args = parts[1:]
    if not args:
        return invalid('missing')
    source = args[0]
    if source.startswith(('http://', 'https://')):
        chat_id, start = parse_private_channel_link(source)
        if chat_id is None:
            return invalid('invalid_source_link')
    else:
        chat_id = numeric_channel(source)
        start = None
    if not chat_id or not -(2**63) <= chat_id < 2**63:
        return invalid('invalid_range_id')

    if start is None:
        if len(args) != 3:
            return invalid('missing_range' if len(args) < 3 else 'extra_args')
        start, end = message_id(args[1]), message_id(args[2])
    else:
        if len(args) != 2:
            return invalid('missing_end_id' if len(args) < 2 else 'extra_args')
        if args[1].startswith(('http://', 'https://')):
            end_chat, end = parse_private_channel_link(args[1])
            if end is None:
                return invalid('invalid_end_id')
            if end_chat != chat_id:
                return invalid('chat_mismatch')
        else:
            end = message_id(args[1])
    if not all(mid is not None and 1 <= mid <= 2**31 - 1 for mid in (start, end)):
        return invalid('invalid_range_id')
    if start > end:
        return invalid('reversed_range')
    return chat_id, start, end, None


def parse_monitor_chat_id(text: str) -> Optional[int]:
    return parse_chat_id(text)


def parse_chat_ids(raw: str) -> list[int]:
    result = []
    for item in raw.replace('，', ',').split(','):
        chat_id = parse_monitor_chat_id(item)
        if chat_id is None:
            if item.strip():
                logger.warning("忽略 MONITOR_CHAT_IDS 中的无效频道 ID；请填写以英文逗号分隔的数字频道 ID 或私有频道链接")
            continue
        result.append(chat_id)
    return list(dict.fromkeys(result))


ADMIN_IDS: list[int] = parse_admin_ids(os.getenv("ADMIN_IDS", ""))
SUBMITTER_IDS = set(parse_admin_ids(os.getenv("SUBMITTER_IDS", ""), "SUBMITTER_IDS"))


def can_submit(sender_id: Optional[int]) -> bool:
    return bool(sender_id and sender_id > 0 and (sender_id in ADMIN_IDS or sender_id in SUBMITTER_IDS))

TARGET_CHAT_ID: Optional[int] = parse_chat_id(os.getenv("FORWARD_TO_CHAT_ID", ""))
if os.getenv("FORWARD_TO_CHAT_ID", "").strip() and TARGET_CHAT_ID is None:
    logger.warning("FORWARD_TO_CHAT_ID 不是有效频道 ID；设置有效目标前不会转发")
MONITOR_CHAT_IDS: list[int] = parse_chat_ids(os.getenv("MONITOR_CHAT_IDS", ""))


# ─────────────────────────── ForwardLog ────────────────────────
class ForwardLog:
    def __init__(self, log_file: str = FORWARD_LOG_FILE):
        self.log_file = Path(log_file)
        self.writable = True
        self.logs: list[dict] = self._load()
        logger.info('[启动/存储] 转发历史：%s；载入 %d 条；%s', self.log_file, len(self.logs),
                    '允许写入' if self.writable else '已停用写入以保护原件')
        self._last_id = max((int(r['id']) for r in self.logs if re.fullmatch(r'[0-9]{1,20}', str(r['id']))), default=0)
        self.counter_file = self.log_file.with_name(self.log_file.name + '.last-id')
        try:
            self._saved_id = int(self.counter_file.read_text('ascii'))
            if self._saved_id < 0:
                raise ValueError('Invalid forward history sequence')
        except FileNotFoundError:
            self._saved_id = 0
        except (OSError, ValueError):
            self._saved_id = 0
            self.writable = False
            logger.exception('无法读取转发历史编号，已停用历史写入以保护记录')
        self._last_id = max(self._last_id, self._saved_id)
        self._counter_durable = False
        self._state_lock, self._disk_lock = threading.Lock(), threading.Lock()
        self._version = self._saved = 0
        self._daily_success = None
        # Recovery can load a visible replacement from a process that exited before syncing it.
        self._sync_pending = bool(self.logs)
        self._scheduled = self.write_failed = False
        # The JSON history is an asynchronous snapshot. Keep confirmed deliveries
        # separately until that snapshot is durable, without creating sendable jobs.
        self._pending_file = self.log_file.with_name(self.log_file.name + '.pending.sqlite3')
        self._cleared_through = 0
        self._pending_seq = 0
        if self._pending_file.exists():
            self._recover_history()

    @contextmanager
    def _history_db(self, *, timeout=5):
        self._pending_file.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self._pending_file, timeout=timeout)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS pending('
                       'seq INTEGER PRIMARY KEY AUTOINCREMENT, record_id TEXT UNIQUE, payload TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS cleared(through_id INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS cleared_copies(job_id INTEGER PRIMARY KEY)')
            yield db

    def _recover_history(self):
        with self._history_db() as db:
            cleared = db.execute('SELECT max(through_id) FROM cleared').fetchone()[0]
            self._cleared_through = cleared or 0
            pending = db.execute('SELECT seq,record_id,payload FROM pending ORDER BY seq').fetchall()
        self._last_id = max(self._last_id, self._cleared_through)
        # SQLite commits the clear before the JSON replacement. A crash between them
        # must not expose old rows, including reconciliations queued during the clear.
        old_count = len(self.logs)
        if cleared is not None:
            # New IDs are numeric and monotonic. Non-numeric legacy IDs predate any clear.
            self.logs = [row for row in self.logs if re.fullmatch(r'[0-9]{1,20}', str(row['id']))
                         and int(row['id']) > cleared]
        positions = {str(row['id']): i for i, row in enumerate(self.logs)}
        for seq, record_id, payload in pending:
            self._pending_seq = seq
            if int(record_id) <= self._cleared_through:
                continue
            row = json.loads(payload)
            if not self._valid_row(row) or str(row['id']) != record_id:
                raise ValueError('待补写的转发记录不完整，请核对历史数据库。')
            if record_id in positions:
                self.logs[positions[record_id]] = row
            else:
                self.logs.append(row)
            self._last_id = max(self._last_id, int(record_id))
        if pending or len(self.logs) != old_count:
            self._version += 1
            self.flush()

    @staticmethod
    def _valid_row(row) -> bool:
        if not isinstance(row, dict):
            return False
        if 'members' in row:
            members = row['members']
            if (not isinstance(row.get('kind'), str) or not isinstance(row.get('route'), str)
                    or type(row.get('album')) is not bool or (members is not None and
                    (not isinstance(members, list) or not all(isinstance(pair, list) and len(pair) == 2
                     and type(pair[0]) is int and 0 < pair[0] < 2**31 and type(pair[1]) is int
                     and FAILED <= pair[1] < 2**31 for pair in members)))):
                return False
        timestamp = row.get('timestamp')
        return (type(timestamp) in (int, float) and 0 <= timestamp < float('inf')
                and type(row.get('success')) is bool and type(row.get('to')) is int
                and type(row.get('id')) in (int, str)
                and isinstance(row.get('from'), str) and isinstance(row.get('date'), str)
                and isinstance(row.get('error', '' if row['success'] else None), str))

    def _load(self) -> list[dict]:
        try:
            text = self.log_file.read_text(encoding="utf-8-sig")
            if not text.strip():
                return []
            rows = json.loads(text)
            if not isinstance(rows, list) or not all(self._valid_row(row) for row in rows):
                raise ValueError("转发历史格式不正确")
            return rows
        except FileNotFoundError:
            return []
        except (UnicodeError, ValueError):
            backup = self.log_file.with_name(f"{self.log_file.name}.corrupt-{secrets.token_hex(8)}")
            try:
                self.log_file.rename(backup)
                logger.warning("转发历史已损坏，原件已保留在 %s", backup)
            except OSError:
                self.writable = False
                logger.exception("无法备份损坏的转发历史；为保护原件，已停用历史写入")
        except OSError:
            self.writable = False
            logger.exception("无法读取转发历史；为保护原件，已停用历史写入")
        return []

    def _retained(self) -> list[dict]:
        if FORWARD_LOG_MAX_DAYS <= 0:
            return list(self.logs)
        cutoff = time.time() - FORWARD_LOG_MAX_DAYS * 86400
        return [row for row in self.logs if row['timestamp'] > cutoff]

    def _save(self, snapshot) -> bool:
        if not self.writable:
            return False
        tmp = None
        try:
            self.log_file.parent.mkdir(parents=True, exist_ok=True)
            last_id = self._last_id
            if last_id > self._saved_id:
                accounts.private_write(self.counter_file, last_id)
                self._saved_id = last_id
                self._counter_durable = False
            # If the new snapshot cannot recover the maximum on its own, commit the
            # counter before replacing it. The history JSON keeps its legacy format.
            if self._saved_id and not self._counter_durable and not any(str(row['id']) == str(last_id) for row in snapshot):
                if not self._sync_directory():
                    return False
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.log_file.parent,
                                             prefix=".forward-history-", delete=False) as f:
                tmp = Path(f.name)
                json.dump(snapshot, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.log_file)
            return True
        except (OSError, ValueError, TypeError):
            logger.exception("保存转发历史失败，原文件未被截断")
            return False
        finally:
            if tmp is not None:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    logger.warning("无法清除转发历史临时文件：%s", tmp)

    def _sync_directory(self) -> bool:
        try:
            accounts.sync_parent_directory(self.log_file)
        except OSError:
            logger.warning("转发历史已替换，但无法同步父目录：%s", self.log_file.parent, exc_info=True)
            return False
        self._counter_durable = True
        return True

    def confirm_copy(self, task, pairs, reason, *, received_at=None):
        """Reconcile a fully verified automatic post, never an in-place edit."""
        members = dict(sorted(pairs.items()))
        first = next(iter(members))
        delivery = Delivery('自动复制', reason, members, album=task.grouped_id is not None,
                            source_channel=task.source_chat_id, job_id=task.job_id)
        self.add(f'https://t.me/c/{task.source_chat_id}/{first}', task.target_chat_id, True,
                 target_message_id=members[first], delivery=delivery, replay=True, received_at=received_at)

    def add(self, from_link: str, to_chat_id: int, success: bool, error_msg: str = "", *,
            target_message_id: Optional[int] = None, delivery: Optional[Delivery] = None,
            operation_key: Optional[str] = None, replay: bool = False, job_id=None, origin=None,
            received_at=None, previous_id=None) -> Optional[str]:
        with self._state_lock:
            if replay and previous_id and int(previous_id) <= self._cleared_through:
                return None  # Reconcile the journal, but respect an explicit history clear.
            index = None
            row = None
            if replay and delivery and delivery.job_id is not None and delivery.kind == '自动复制':
                for position in range(len(self.logs) - 1, -1, -1):
                    existing = self.logs[position]
                    if (existing.get('origin') != 'monitor' or existing.get('job_id') != delivery.job_id
                            or existing['to'] != to_chat_id or existing.get('kind') != delivery.kind):
                        continue
                    # Older automatic records only carry the channel in their source link.
                    if not existing['from'].startswith(f'https://t.me/c/{delivery.source_channel}/'):
                        continue
                    if existing['success']:
                        return str(existing['id'])
                    if existing.get('unconfirmed'):
                        index, row = position, dict(existing)
                        delivery.route = f"{existing['route']} · {delivery.route}"
                    break
                if row is None and not received_at:
                    return None
            elif operation_key and replay:
                for position in range(len(self.logs) - 1, -1, -1):
                    existing = self.logs[position]
                    if existing.get('operation_key') == operation_key:
                        previous = dict(existing.get('members') or ())
                        if not (existing.get('unconfirmed') and delivery and any(
                                dest > 0 and previous.get(mid, 0) <= 0 for mid, dest in (delivery.members or {}).items())):
                            return str(existing['id'])
                        index, row = position, dict(existing)
                        break
            if row is None:
                self._last_id += 1
                timestamp = received_at or time.time()
                date = datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')
                row = dict(id=str(self._last_id), to=to_chat_id, timestamp=timestamp, date=date, **{'from': from_link})
            record_id = str(row['id'])
            row.update(success=success, error=error_msg)
            if isinstance(error_msg, UnconfirmedReceipt):
                row['unconfirmed'] = True
            else:
                row.pop('unconfirmed', None)
            if target_message_id is not None:
                row['target_message_id'] = target_message_id
            if delivery is not None:
                row.update(delivery.fields())
            if origin:
                row['origin'] = origin
            if job_id is not None:
                row['job_id'] = job_id
            if operation_key:
                row['operation_key'] = operation_key
            if success and delivery is not None and delivery.kind == '自动复制':
                # Never wait for a database lock while holding the shared in-memory state.
                with self._history_db(timeout=0) as db:
                    if replay and db.execute('SELECT 1 FROM cleared_copies WHERE job_id=?',
                                             (delivery.job_id,)).fetchone():
                        return None
                    self._pending_seq = db.execute(
                        'INSERT OR REPLACE INTO pending(record_id,payload) VALUES(?,?)',
                        (record_id, json.dumps(row, ensure_ascii=False)),
                    ).lastrowid
            if index is None:
                self.logs.append(row)
            else:
                self.logs[index] = row
            self._version += 1
            if self._scheduled:
                return record_id
            self._scheduled = True
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self.flush()  # Synchronous callers have no service loop to drain on shutdown.
        else:
            loop.run_in_executor(None, self.flush)
        return record_id

    def flush(self) -> bool:
        with self._disk_lock:
            while True:
                with self._state_lock:
                    snapshot = self._retained()
                    if len(snapshot) != len(self.logs):
                        self.logs = list(snapshot)  # An add during disk I/O must not mutate the writer's snapshot.
                        self._version += 1  # Pruning is a write too, even on an otherwise idle shutdown.
                    if self._saved == self._version and not self._sync_pending:
                        self._scheduled = False
                        return True
                    version = self._version
                    pending_seq = self._pending_seq
                visible = self._saved == version or self._save(snapshot)
                durable = visible and self._sync_directory()
                if durable and pending_seq:
                    try:
                        with self._history_db() as db:
                            db.execute('DELETE FROM pending WHERE seq<=?', (pending_seq,))
                    except (OSError, sqlite3.Error):
                        logger.warning('转发历史已保存，暂时无法清除待补写记录', exc_info=True)
                    else:
                        with self._state_lock:
                            if self._pending_seq == pending_seq:
                                self._pending_seq = 0
                with self._state_lock:
                    if visible:
                        self._saved = version
                        self._sync_pending = not durable
                    self.write_failed = not durable
                    if not durable:
                        self._scheduled = False
                        return False  # Retain dirty records; next add or shutdown retries.

    def get_all(self, *, include_expired=False) -> list[dict]:
        with self._state_lock:
            return list(self.logs) if include_expired else self._retained()

    def get_recent(self, count: int = 10) -> list[dict]:
        if count <= 0:
            return []
        with self._state_lock:
            return self._recent(count, time.time())

    def _recent(self, count, now):
        if FORWARD_LOG_MAX_DAYS <= 0:
            return self.logs[-count:]
        cutoff = now - FORWARD_LOG_MAX_DAYS * 86400
        rows = (row for row in reversed(self.logs) if row['timestamp'] > cutoff)
        return list(islice(rows, count))[::-1]

    def dashboard_history(self, start):
        with self._state_lock:
            now = time.time()
            cutoff = now - FORWARD_LOG_MAX_DAYS * 86400 if FORWARD_LOG_MAX_DAYS > 0 else float('-inf')
            # A requested interval spanning the retention boundary can change without a write.
            key = (self._version, start)
            if start > cutoff and self._daily_success and self._daily_success[0] == key:
                total = self._daily_success[1]
            else:
                total = confirmed_target_count(self.logs, start, cutoff)
                self._daily_success = (key, total) if start > cutoff else None
            return self._recent(100, now), total

    def clear(self, *, deadline=None) -> bool:
        with self._disk_lock:
            with self._state_lock:
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError
                if not self.writable:
                    return False
                boundary = self._version
                old_count = len(self.logs)
                through = self._last_id
                copies = [(row['job_id'],) for row in self.logs
                          if row.get('kind') == '自动复制' and type(row.get('job_id')) is int]
            try:
                with self._history_db() as db:
                    db.execute('BEGIN IMMEDIATE')
                    if deadline is not None and time.monotonic() >= deadline:
                        raise TimeoutError
                    db.executemany('INSERT OR IGNORE INTO cleared_copies VALUES(?)', copies)
                    db.execute('DELETE FROM pending WHERE cast(record_id AS INTEGER)<=?', (through,))
                    db.execute('DELETE FROM cleared')
                    db.execute('INSERT INTO cleared VALUES(?)', (through,))
            except (OSError, sqlite3.Error):
                logger.exception('清空转发历史未提交，原记录已保留')
                return False
            visible = self._save([])
            durable = visible and self._sync_directory()
            with self._state_lock:
                self._cleared_through = through
                # Keep additions accepted during the clear. A later writer takes a fresh snapshot.
                # With the disk lock held, reconciliation can replace rows but only new IDs append.
                self.logs = self.logs[old_count:]
                self._daily_success = None
                self._saved = boundary if self.logs else self._version
                if not visible:
                    self._saved = -1  # Retry replacing the stale snapshot on flush.
                self._sync_pending = self.write_failed = not durable
            return durable


class MonitorMessageMap:
    """自动复制的精确消息关联，独立于会过期、可清理的转发历史。"""

    def __init__(self, path: str):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.db = sqlite3.connect(path)
        try:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("""
                    CREATE TABLE IF NOT EXISTS monitor_messages (
                        source_chat_id INTEGER NOT NULL,
                        source_message_id INTEGER NOT NULL,
                        target_chat_id INTEGER NOT NULL,
                        target_message_id INTEGER NOT NULL,
                        confirmed_at INTEGER NOT NULL,
                        PRIMARY KEY (source_chat_id, source_message_id, target_chat_id)
                    )
                """)
                columns = {row[1] for row in self.db.execute("PRAGMA table_info(monitor_messages)")}
                if "confirmed_at" not in columns:
                    # 无法推断旧回执时间，给旧映射一个完整保留期。DDL 和回填一同提交。
                    self.db.execute("ALTER TABLE monitor_messages ADD COLUMN confirmed_at INTEGER NOT NULL DEFAULT 0")
                    self.db.execute("UPDATE monitor_messages SET confirmed_at=?", (int(time.time()),))
                if 'sender_role' not in columns:
                    self.db.execute('ALTER TABLE monitor_messages ADD COLUMN sender_role TEXT')
                self.db.execute("CREATE INDEX IF NOT EXISTS monitor_confirmed_at ON monitor_messages(confirmed_at)")
                self.db.execute("CREATE TABLE IF NOT EXISTS monitor_cleanup "
                                "(id INTEGER PRIMARY KEY CHECK(id=1), last_run INTEGER NOT NULL, retention_days INTEGER)")
                if 'retention_days' not in {row[1] for row in self.db.execute('PRAGMA table_info(monitor_cleanup)')}:
                    self.db.execute('ALTER TABLE monitor_cleanup ADD COLUMN retention_days INTEGER')
                self.db.execute("CREATE TABLE IF NOT EXISTS monitor_pruned_ids (source_chat_id INTEGER NOT NULL, "
                                "source_message_id INTEGER NOT NULL, target_chat_id INTEGER NOT NULL, "
                                "PRIMARY KEY(source_chat_id, source_message_id, target_chat_id)) WITHOUT ROWID")
                self.db.execute("CREATE TABLE IF NOT EXISTS monitor_pruned_targets (target_chat_id INTEGER NOT NULL, "
                                "target_message_id INTEGER NOT NULL, PRIMARY KEY(target_chat_id, target_message_id)) "
                                "WITHOUT ROWID")
                self.db.execute("""
                    CREATE TABLE IF NOT EXISTS monitor_pruned_through (
                        source_chat_id INTEGER NOT NULL, target_chat_id INTEGER NOT NULL,
                        last_id INTEGER NOT NULL, PRIMARY KEY (source_chat_id, target_chat_id)
                    )
                """)
                # Old archives retained source IDs only. A matching caption cannot establish
                # ownership of a pre-upgrade target in one of these channels.
                if not self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                       "AND name='monitor_legacy_target_cutoffs'").fetchone():
                    self.db.execute("CREATE TABLE monitor_legacy_target_cutoffs "
                                    "(target INTEGER PRIMARY KEY, migrated_at INTEGER NOT NULL)")
                    self.db.execute("INSERT INTO monitor_legacy_target_cutoffs SELECT target_chat_id, ? FROM "
                                    "(SELECT target_chat_id FROM monitor_pruned_ids UNION "
                                    "SELECT target_chat_id FROM monitor_pruned_through)", (int(time.time()),))
                if 'cloned_media_key' not in columns:
                    self.db.execute('ALTER TABLE monitor_messages ADD COLUMN cloned_media_key TEXT')
                if 'target_media_key' not in columns:
                    self.db.execute('ALTER TABLE monitor_messages ADD COLUMN target_media_key TEXT')
                if 'album_member' not in columns:
                    self.db.execute('ALTER TABLE monitor_messages ADD COLUMN album_member INTEGER NOT NULL DEFAULT 0')
                # Legacy TDL CLI completions have no target ID; preserve their deduplication records.
                self.db.execute("""
                    CREATE TABLE IF NOT EXISTS monitor_copy_intents (
                        source_chat_id INTEGER NOT NULL,
                        source_message_id INTEGER NOT NULL,
                        target_chat_id INTEGER NOT NULL,
                        random_id INTEGER NOT NULL UNIQUE,
                        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                        transport TEXT NOT NULL DEFAULT 'telegram',
                        completed INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (source_chat_id, source_message_id, target_chat_id)
                    )
                """)
                intent_columns = {row[1] for row in self.db.execute("PRAGMA table_info(monitor_copy_intents)")}
                for name, definition in (("transport", "TEXT NOT NULL DEFAULT 'telegram'"),
                                         ("completed", "INTEGER NOT NULL DEFAULT 0")):
                    if name not in intent_columns:
                        self.db.execute(f"ALTER TABLE monitor_copy_intents ADD COLUMN {name} {definition}")
                self.db.execute("""CREATE TABLE IF NOT EXISTS skipped_posts(
                    source INTEGER, target INTEGER, mid INTEGER, grouped_id INTEGER,
                    admin INTEGER, skipped_at INTEGER, reason TEXT, PRIMARY KEY(source,target,mid))""")
                if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='review_markers'").fetchone():
                    # Retire unfinished legacy markers without replaying the original posts.
                    self.db.execute("""INSERT OR IGNORE INTO skipped_posts
                        SELECT source,target,member.value,json_extract(payload,'$.grouped_id'),NULL,NULL,'legacy'
                        FROM review_markers,json_each(payload,'$.members') AS member
                        WHERE phase NOT IN ('done','link_pending')""")
                    self.db.execute('DROP TABLE review_markers')
                self.db.execute('DROP TABLE IF EXISTS review_marker_targets')
        except Exception:
            self.db.close()
            raise

    def get(self, source_chat_id: int, source_message_id: int, target_chat_id: int) -> Optional[int]:
        return self.mapped_post(source_chat_id, source_message_id, target_chat_id)[0]

    def receipts(self, source, target, ids):
        return read_receipts(self.db, source, target, ids)

    def mapped_post(self, source_chat_id, source_message_id, target_chat_id):
        row = self.db.execute(
            "SELECT target_message_id,album_member FROM monitor_messages "
            "WHERE source_chat_id = ? AND source_message_id = ? AND target_chat_id = ?",
            (source_chat_id, source_message_id, target_chat_id),
        ).fetchone()
        return row or (None, False)

    def list_mappings(self, page: int, page_size: int) -> dict:
        total = self.db.execute('SELECT COUNT(*) FROM monitor_messages').fetchone()[0]
        pages = max(1, (total + page_size - 1) // page_size)
        page = min(max(1, page), pages)
        offset = (page - 1) * page_size
        rows = self.db.execute(
            'SELECT source_chat_id, source_message_id, target_chat_id, target_message_id, '
            'confirmed_at, album_member FROM monitor_messages '
            'ORDER BY confirmed_at DESC, rowid DESC LIMIT ? OFFSET ?', (page_size, offset),
        ).fetchall()
        return dict(page=page, pages=pages, total=total, confirmed_total=total, rows=[
            dict(source_channel=source, source_message=src_mid, target_channel=target, target_message=dst_mid,
                 source_url=post_url(source, src_mid, album),
                 target_url=post_url(target, dst_mid, album), confirmed_at=confirmed_at)
            for source, src_mid, target, dst_mid, confirmed_at, album in rows
        ])

    def copy_state(self, source_chat_id: int, source_message_id: int, target_chat_id: int) -> TaskStatus:
        # A missing receipt is still unresolved even if a higher message ID has since expired.
        row = self.db.execute("""
            SELECT CASE
                WHEN EXISTS (SELECT 1 FROM monitor_messages WHERE source_chat_id=:src
                    AND source_message_id=:mid AND target_chat_id=:dst) THEN 'completed'
                WHEN EXISTS (SELECT 1 FROM monitor_copy_intents WHERE source_chat_id=:src
                    AND source_message_id=:mid AND target_chat_id=:dst
                    AND transport='tdl' AND completed=1) THEN 'completed'
                WHEN EXISTS (SELECT 1 FROM monitor_copy_intents WHERE source_chat_id=:src
                    AND source_message_id=:mid AND target_chat_id=:dst) THEN 'unconfirmed'
                WHEN EXISTS (SELECT 1 FROM monitor_pruned_ids WHERE source_chat_id=:src
                    AND source_message_id=:mid AND target_chat_id=:dst) THEN 'completed'
                WHEN EXISTS (SELECT 1 FROM monitor_pruned_through WHERE source_chat_id=:src
                    AND target_chat_id=:dst AND last_id=:mid) THEN 'completed'
                WHEN EXISTS (SELECT 1 FROM monitor_pruned_through WHERE source_chat_id=:src
                    AND target_chat_id=:dst AND last_id>:mid) THEN 'unconfirmed'
                ELSE 'pending' END
        """, {"src": source_chat_id, "mid": source_message_id, "dst": target_chat_id}).fetchone()
        return TaskStatus(row[0])

    def dismissed_copy(self, source_id, target_id, ids, grouped_id=None):
        return self.db.execute("""
            SELECT 1 FROM skipped_posts WHERE source=? AND target=?
              AND (grouped_id=? OR mid IN (SELECT value FROM json_each(?))) LIMIT 1
        """, (source_id, target_id, grouped_id, json.dumps(ids))).fetchone() is not None

    def can_await_mapping(self, source_id, mid, target_id):
        if self.dismissed_copy(source_id, target_id, [mid]):
            return False
        # An explicitly rate-limited native copy still owns a live reservation and can acquire a mapping.
        return (self.copy_state(source_id, mid, target_id) == TaskStatus.PENDING or
                bool(self.db.execute('SELECT 1 FROM monitor_copy_intents WHERE source_chat_id=? AND '
                                     "source_message_id=? AND target_chat_id=? AND transport IN ('telegram','tdl_upload')",
                                     (source_id, mid, target_id)).fetchone()))

    def sender_role(self, source_id, mid, target_id):
        row = self.db.execute('SELECT sender_role FROM monitor_messages WHERE source_chat_id=? '
                              'AND source_message_id=? AND target_chat_id=?', (source_id, mid, target_id)).fetchone()
        return row[0] if row else None

    def cloned_media_keys(self, source_id, mid, target_id):
        row = self.db.execute('SELECT cloned_media_key,target_media_key FROM monitor_messages WHERE source_chat_id=? '
                             'AND source_message_id=? AND target_chat_id=?', (source_id, mid, target_id)).fetchone()
        return row or (None, None)

    def update_cloned_media_keys(self, source_id, mid, target_id, key, target_key):
        with self.db:
            self.db.execute('UPDATE monitor_messages SET cloned_media_key=?,target_media_key=? WHERE source_chat_id=? '
                            'AND source_message_id=? AND target_chat_id=?', (key, target_key, source_id, mid, target_id))

    def batch_copy_state(self, source_id: int, target_id: int, ids: list[int], *, whole_album=False) -> TaskStatus:
        states = {self.copy_state(source_id, mid, target_id) for mid in ids}
        if states == {TaskStatus.PENDING} or (TaskStatus.PENDING in states and not whole_album):
            return TaskStatus.PENDING
        if TaskStatus.UNCONFIRMED in states or TaskStatus.PENDING in states:
            # A mixed album cannot be republished as a partial batch or safely sent in full.
            logger.warning("复制结果待核对，不重发：source=%s/%s target=%s", source_id, ids, target_id)
            return TaskStatus.UNCONFIRMED
        return TaskStatus.COMPLETED

    def retention_days(self, default: int) -> int:
        row = self.db.execute('SELECT retention_days FROM monitor_cleanup WHERE id=1').fetchone()
        return default if not row or row[0] is None else row[0]

    def set_retention_days(self, days: int, *, reset_schedule: bool) -> None:
        with self.db:
            self.db.execute(
                'INSERT INTO monitor_cleanup(id,last_run,retention_days) VALUES (1,0,?) '
                'ON CONFLICT(id) DO UPDATE SET retention_days=excluded.retention_days, '
                'last_run=CASE WHEN ? THEN 0 ELSE last_run END', (days, reset_schedule),
            )

    def cleanup_if_due(self, retention_days: int, *, protected_edits=()) -> int:
        """原子保留确切已投递 ID，仅删除过期的目标映射。"""
        if retention_days <= 0:
            return MONITOR_CLEANUP_INTERVAL
        started = time.monotonic()
        now = int(time.time())
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            last = self.db.execute("SELECT last_run FROM monitor_cleanup WHERE id=1").fetchone()
            if last and 0 <= now - last[0] < MONITOR_CLEANUP_INTERVAL:
                return MONITOR_CLEANUP_INTERVAL - (now - last[0])
            removed = self._prune_mappings(now - retention_days * 86400, protected_edits=protected_edits)
            self.db.execute("INSERT INTO monitor_cleanup(id,last_run) VALUES (1,?) "
                            "ON CONFLICT(id) DO UPDATE SET last_run=excluded.last_run", (now,))
        logger.info("monitor-data 清理完成：移除 %s 条已确认映射，保留期 %s 天，耗时 %.3f 秒",
                    removed, retention_days, time.monotonic() - started)
        return MONITOR_CLEANUP_INTERVAL

    def _prune_mappings(self, cutoff=None, *, protected_edits=()) -> int:
        # The caller holds a write transaction so deduplication and removal are committed together.
        where, args = ('', ()) if cutoff is None else (' WHERE confirmed_at <= ?', (cutoff,))
        if cutoff is not None and protected_edits:
            where += (' AND json_array(source_chat_id,source_message_id,target_chat_id) '
                      'NOT IN (SELECT value FROM json_each(?))')
            args += (json.dumps(protected_edits),)
        self.db.execute(
            'INSERT OR IGNORE INTO monitor_pruned_targets (target_chat_id, target_message_id) '
            'SELECT target_chat_id, target_message_id FROM monitor_messages' + where, args)
        self.db.execute(
            'INSERT OR IGNORE INTO monitor_pruned_ids (source_chat_id, source_message_id, target_chat_id) '
            'SELECT source_chat_id, source_message_id, target_chat_id FROM monitor_messages' + where, args)
        return self.db.execute('DELETE FROM monitor_messages' + where, args).rowcount

    def clear_mappings(self, *, deadline=None) -> int:
        if deadline is None:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                return self._prune_mappings()

        original_timeout, = self.db.execute('PRAGMA busy_timeout').fetchone()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        wait = min(original_timeout, int(remaining * 1000))
        self.db.execute(f'PRAGMA busy_timeout={wait}')
        try:
            with self.db:
                # In rollback-journal mode a reader can otherwise block the commit.
                self.db.execute('BEGIN EXCLUSIVE')
                if time.monotonic() >= deadline:
                    raise TimeoutError
                removed = self._prune_mappings()
                if time.monotonic() >= deadline:
                    raise TimeoutError
                return removed
        except sqlite3.OperationalError as exc:
            if wait < original_timeout and sqlite_is_busy(exc):
                raise TimeoutError from exc
            raise
        finally:
            self.db.execute(f'PRAGMA busy_timeout={original_timeout}')

    def reserve(self, source_chat_id: int, target_chat_id: int, ids: list[int], *, whole_album=False, nonces=None) -> dict[int, int]:
        """RPC 前提交意图；已有映射或未确认的意图都不能重新发送。"""
        reserved = {}
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            for mid in ids:
                key = (source_chat_id, mid, target_chat_id)
                if self.copy_state(*key) != TaskStatus.PENDING:
                    continue
                nonce = nonces[mid] if nonces is not None else (secrets.randbits(63) or 1)
                cursor = self.db.execute(
                    "INSERT INTO monitor_copy_intents (source_chat_id,source_message_id,target_chat_id,random_id) "
                    "VALUES (?,?,?,?) ON CONFLICT(source_chat_id,source_message_id,target_chat_id) DO NOTHING",
                    (*key, nonce),
                )
                if cursor.rowcount == 1:
                    reserved[mid] = nonce
                else:
                    logger.warning("复制结果待核对，不重复发送：source=%s/%s target=%s", *key)
            if whole_album and reserved and len(reserved) != len(ids):
                # Roll back every new reservation instead of publishing a partial group.
                raise ValueError('相册已有已发送或待核对成员，未拆散发送，请人工核对')
        return reserved

    def start_tdl_upload(self, source_id, target_id, reserved):
        # All members change transport in ONE transaction, immediately before publication.
        with self.db:
            for mid, nonce in reserved.items():
                changed = self.db.execute("UPDATE monitor_copy_intents SET transport='tdl_upload' "
                    "WHERE source_chat_id=? AND source_message_id=? AND target_chat_id=? AND random_id=? "
                    "AND transport='telegram' AND completed=0", (source_id, mid, target_id, nonce)).rowcount
                if changed != 1:
                    raise CopyOutcomeUnknown('自动复制的发送记录已变化，未重复发送')

    def release_rejected(self, source_id: int, target_id: int, reserved: dict[int, int]) -> None:
        # 只用于 Telegram 明确拒绝本次请求的情形，不用于网络中断或缺回执。
        with self.db:
            self.db.executemany(
                "DELETE FROM monitor_copy_intents WHERE source_chat_id=? AND source_message_id=? "
                "AND target_chat_id=? AND random_id=? AND transport='telegram'",
                [(source_id, mid, target_id, nonce) for mid, nonce in reserved.items()],
            )

    def owns_rejected_copy(self, source_id, target_id, reserved):
        return all(self.db.execute(
            "SELECT 1 FROM monitor_copy_intents WHERE source_chat_id=? AND source_message_id=? "
            "AND target_chat_id=? AND random_id=? AND transport='telegram' AND completed=0",
            (source_id, mid, target_id, nonce),
        ).fetchone() for mid, nonce in reserved.items())

    def remember(self, source_chat_id: int, target_chat_id: int, pairs: dict[int, int], sender_role=None,
                 cloned_media_keys=None, target_media_keys=None, *, album_member=False) -> None:
        with self.db:
            self.db.executemany(
                "INSERT INTO monitor_messages (source_chat_id,source_message_id,target_chat_id,target_message_id,confirmed_at,sender_role,cloned_media_key,target_media_key,album_member) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(source_chat_id, src, target_chat_id, dst, int(time.time()), sender_role,
                  (cloned_media_keys or {}).get(src), (target_media_keys or {}).get(src), album_member) for src, dst in pairs.items()],
            )
            self.db.executemany(
                "DELETE FROM monitor_copy_intents WHERE source_chat_id=? AND source_message_id=? AND target_chat_id=?",
                [(source_chat_id, mid, target_chat_id) for mid in pairs],
            )

    def close(self) -> None:
        self.db.close()


# ─────────────────────────── TDLDownloader ─────────────────────
class TDLDownloader:
    def __init__(self, tdl_path: str = TDL_PATH):
        self.tdl_path = tdl_path
        self.active_processes: set[asyncio.subprocess.Process] = set()

    @staticmethod
    def normalize_chat_id(to_chat_id: int) -> str:
        """Keep bare IDs intact; remove Telegram's numeric peer mark only for marked IDs."""
        return str(utils.get_raw_peer_id(to_chat_id))

    @staticmethod
    def parse_message_link(link: str) -> tuple[Optional[int], Optional[int]]:
        """从 t.me 链接解析 chat_id 和 message_id
        支持格式:
        - https://t.me/username/123
        - https://t.me/c/123456789/123 (私有频道，数字 ID)
        - http://t.me/... 也支持
        - 带查询参数如 ?single 也支持
        返回的 chat_id 为链接中的原始数字，直接供 tdl 使用
        """
        path, _, query = link.strip().partition('?')
        if targets_submessage(query):
            return None, None
        if re.match(r'https?://t\.me/c/', path):
            return parse_private_channel_link(link.strip())
        match = re.fullmatch(r'https?://t\.me/([A-Za-z0-9_]+)/([1-9][0-9]{0,9})/?', path)
        if not match or int(match[2]) >= 2**31:
            return None, None
        # Public usernames require lookup; only /c/ paths encode a numeric channel ID.
        return None, int(match[2])

    async def _run_command(
        self,
        cmd: list[str],
        progress_callback: Optional[Callable[[str], Awaitable[None]]] = None,
        *, on_record: Optional[Callable[[str], None]] = None,
    ) -> tuple[int, str, str]:
        """执行命令并实时回调 stdout/stderr 输出。"""
        logger.info("执行 TDL：%s", " ".join(cmd[1:3]) if cmd[1:2] == ['chat'] else cmd[1])
        # One bounded diagnostic tail per pipe. TDL progress may use CR or no newline at all.
        stdout_lines, stderr_lines = deque(maxlen=16), deque(maxlen=16)

        progress_task = None

        async def deliver_progress(text):
            try:
                await asyncio.wait_for(progress_callback(text), STATUS_RPC_TIMEOUT)
            except Exception as exc:
                logger.debug('TDL 进度通知未送达：%s', type(exc).__name__)

        async def read_stream(stream, collector, prefix: str) -> None:
            nonlocal progress_task
            def bounded(record):
                return record if len(record) <= 2048 else record[:1024] + record[-1024:]

            tail, clipped = b"", False
            while True:
                chunk = await stream.read(8192)
                # Retain bounded diagnostics, but tell the receipt parser if bytes were lost.
                parts = (tail + chunk).replace(b"\r", b"\n").split(b"\n")
                rest = parts.pop() if chunk else b""
                for line in parts:
                    text = bounded(line).decode("utf-8", errors="replace").strip()
                    if clipped or len(line) > 2048:
                        text = ClippedTDLRecord(text)
                    clipped = False
                    if text or isinstance(text, ClippedTDLRecord):
                        collector.append(text)
                        logger.debug("TDL %s: %s", prefix, text)
                        if on_record:
                            on_record(text)  # machine-readable errors must never be dropped with UI updates
                        if progress_callback and (progress_task is None or progress_task.done()):
                            progress_task = asyncio.create_task(deliver_progress(text))
                clipped = clipped or len(rest) > 2048
                tail = bounded(rest)
                if not chunk:
                    return

        # Shield creation: cancellation may arrive after the OS has spawned the child but before
        # asyncio hands us its Process. In that case still take ownership and reap it.
        spawn = asyncio.create_task(asyncio.create_subprocess_exec(
            *cmd, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        ))
        readers = []
        try:
            process = await asyncio.shield(spawn)
        except (FileNotFoundError, PermissionError) as exc:
            raise TDLNotStarted(f'TDL 未启动，请检查可执行文件及权限：{exc}') from exc
        except asyncio.CancelledError:
            try:
                process = await spawn
            except Exception as exc:
                # No child to reap. Do not turn cancellation into a normal TDL failure:
                # /tdlstop is waiting for this worker to exit, not to fetch another task.
                logger.debug("已取消的进程未启动：%s", type(exc).__name__)
            else:
                self.active_processes.add(process)
                await self._reap(process, readers)
            raise
        self.active_processes.add(process)
        completion = None
        try:
            readers = [asyncio.create_task(read_stream(process.stdout, stdout_lines, "stdout")),
                       asyncio.create_task(read_stream(process.stderr, stderr_lines, "stderr"))]
            async def complete():
                await asyncio.gather(*readers)
                return await process.wait()

            completion = asyncio.create_task(complete())
            # Keep external cancellation distinct from a child exit at the deadline.
            done, _ = await asyncio.wait({completion}, timeout=TDL_TIMEOUT_SECONDS or None)
            if not done:
                diagnostics = " | ".join([*stderr_lines, *stdout_lines])[-1000:]
                raise TimeoutError(f'TDL 超过 {TDL_TIMEOUT_SECONDS} 秒，已停止：{diagnostics}')
            return completion.result(), "\n".join(stdout_lines).strip(), "\n".join(stderr_lines).strip()
        finally:
            async def cleanup_command():
                if progress_task is not None:
                    progress_task.cancel()
                try:
                    if completion is not None:
                        completion.cancel()
                        await asyncio.gather(completion, return_exceptions=True)
                    await self._reap(process, readers)
                finally:
                    if progress_task is not None:
                        await asyncio.gather(progress_task, return_exceptions=True)

            cleanup = asyncio.create_task(cleanup_command())
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
                raise

    async def _reap(self, process, readers) -> None:
        for reader in readers:
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)

        async def drain(stream):
            while await stream.read(65536):
                pass

        # Keep draining even after cancellation, so a full OS pipe cannot deadlock wait().
        drains = asyncio.gather(drain(process.stdout), drain(process.stderr), return_exceptions=True)
        try:
            if process.returncode is None:
                try:
                    process.terminate()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(process.wait(), timeout=TDL_REAP_GRACE_SECONDS)
                except asyncio.TimeoutError:
                    if process.returncode is None:
                        try:
                            process.kill()
                        except ProcessLookupError:
                            pass
        finally:
            try:
                await asyncio.wait_for(drains, timeout=TDL_REAP_GRACE_SECONDS)
            except asyncio.TimeoutError:
                # A descendant may still hold the write ends. Process exposes no public reader
                # close API; close only its parent-side read transports before awaiting exit.
                for fd in (1, 2):
                    pipe = process._transport.get_pipe_transport(fd)
                    if pipe is not None:
                        pipe.close()
            await process.wait()
            self.active_processes.discard(process)

    async def export_range(
        self,
        chat_id: int,
        start_id: int,
        end_id: int,
        output_file: str,
        progress_callback: Optional[Callable[[str], Awaitable[None]]] = None,
    ) -> tuple[bool, str]:
        """导出消息 ID 范围到文件"""
        ids_str = f"{start_id},{end_id}"
        chat_arg = self.normalize_chat_id(chat_id)
        cmd = [
            self.tdl_path, "chat", "export",
            "-c", chat_arg,
            "-T", "id", "--all",
            "-i", ids_str,
            "-o", output_file,
        ]
        try:
            return_code, out, err = await self._run_command(cmd, progress_callback)
            if return_code == 0 and os.path.exists(output_file):
                return True, out or f"导出成功: {output_file}"
            return False, err or out or "导出失败"
        except Exception as e:
            logger.error(f"TDL export range 执行异常: {e}")
            return False, str(e)

    async def forward_from_export(
        self,
        export_file: str,
        to_chat_id: int,
        progress_callback: Optional[Callable[[str], Awaitable[None]]] = None,
        *, scope=None,
    ) -> tuple[bool, str]:
        """从导出文件转发"""
        to_arg = self.normalize_chat_id(to_chat_id)
        cmd = [
            self.tdl_path, "forward",
            "--from", export_file,
            "--to", to_arg,
            "--mode", "clone",
            "--desc", "--single",  # Do not expand beyond the exported IDs. The input is still a batch.
        ]
        return await self._forward_receipt(cmd, progress_callback, scope=scope, target=int(to_arg))

    async def forward_clone(
        self,
        from_link: str,
        to_chat_id: int,
        progress_callback: Optional[Callable[[str], Awaitable[None]]] = None,
        *, single: bool = False,
    ) -> tuple[bool, str]:
        to_arg = self.normalize_chat_id(to_chat_id)
        cmd = [
            self.tdl_path, "forward",
            "--from", from_link.removesuffix("?single"),
            "--to", to_arg,
            "--mode", "clone",
        ]
        single = single or from_link.endswith('?single')  # extract_link persists the canonical form.
        if single:
            cmd.append("--single")
        source, mid = self.parse_message_link(from_link)
        scope = (source, {mid}) if single and source and mid else None
        return await self._forward_receipt(cmd, progress_callback, single=single, scope=scope, target=int(to_arg))

    async def download_media(self, link: str, output_file: str, *, on_progress=None) -> None:
        # One explicit member, isolated directory, no album expansion or resume prompts.
        path = Path(output_file)
        cmd = [self.tdl_path, 'download', '--url', link, '--dir', str(path.parent),
               '--template', path.name, '--restart']
        options = {'on_record': on_progress} if on_progress is not None else {}
        code, out, err = await self._run_command(cmd, **options)
        if code or not path.is_file() or path.stat().st_size <= 0:
            raise ValueError(f'TDL 媒体下载失败：{(err or out)[-1000:]}')

    async def _forward_receipt(self, cmd, progress_callback, *, single=False, scope=None, target=None):
        if progress_callback is not None:
            cmd = [*cmd, '--disable-progress-ps']
        failed, definite = {}, set()
        clipped = overflow = False
        sample_limit = 32
        pattern = re.compile(r'\((-?\d{1,19})\):(\d{1,10})\s*->.*?\((-?\d{1,19})\)\s+error\s*:\s*(.*)', re.I)

        def inspect(line):
            nonlocal clipped, overflow
            clipped |= isinstance(line, ClippedTDLRecord)
            clean = re.sub(r'\x1b\[[0-9;]*[A-Za-z]', '', line)
            match = pattern.search(clean)
            if match:
                key = (match[1], match[2])
                # A timeout or a generic transport error can follow publication. Only count
                # explicit rejections for the selected peer and the validated input IDs.
                if (scope and not isinstance(line, ClippedTDLRecord) and int(match[1]) == scope[0]
                        and int(match[3]) == target and int(match[2]) in scope[1]
                        and re.search(r'(?i)^(?:denied$)|\b(?:CHAT_WRITE_FORBIDDEN|CHAT_ADMIN_REQUIRED|'
                                      r'CHANNEL_PRIVATE|MESSAGE_ID_INVALID|CHAT_FORWARDS_RESTRICTED)\b', match[4])):
                    definite.add(int(match[2]))
                if key not in failed and len(failed) >= sample_limit:
                    overflow = True
                else:
                    failed[key] = match[4][:300]

        try:
            code, out, err = await self._run_command(cmd, progress_callback, on_record=inspect)
            if not clipped:
                for line in (out + '\n' + err).splitlines():
                    inspect(line)
        except TDLNotStarted as exc:
            return False, str(exc)
        except Exception as e:
            code, out, err = -1, '', str(e)
        if failed:
            ids = ', '.join(f'{src}/{mid}' for src, mid in failed)
            detail = next(iter(failed.values()))
            count = f'超过 {sample_limit} 条，仅列前 {sample_limit} 条' if overflow else f'{len(failed)} 条'
            text = f'逐条报错 {count}：{ids}（{detail}）'
            if single and definite:
                return False, text
            detail = UnconfirmedReceipt(text + '；其余消息可能已送达，请核对，不自动重发整批。')
            detail.failed_members = definite
            return False, detail
        if code:
            return False, UnconfirmedReceipt(f'TDL 未正常结束（{code}），不能确认投递结果：{err or out}')
        if clipped:
            return False, UnconfirmedReceipt('TDL 输出含超长记录，无法排除逐条错误；请核对目标频道，不自动重发。')
        return False, UnconfirmedReceipt('TDL 命令已结束，但没有可核验的逐条投递回执；请核对目标频道，不自动重发。')


# ─────────────────────────── TelegramBot ───────────────────────
class TelegramBot:
    def __init__(self):
        self._startup_phase = '初始化'
        self.client = RelayClient('relay-bot', API_ID, API_HASH)
        self.user_client: Optional[RelayClient] = None
        self.user_monitor_running = False
        self._user_monitor_watch: Optional[asyncio.Task] = None
        self.console_data = None
        self.tdl = TDLDownloader()
        self.tdl_monitor = None
        self._tdl_monitor_task = None
        self.listener_engine = None  # Standalone deployments retain the native Bot/user route.
        self.clone_media_mode = 'auto'
        self._listener_change = None
        self._publisher_session = None
        self._publisher_id = None
        self.target_chat_id: Optional[int] = TARGET_CHAT_ID
        self.monitor_chat_ids: list[int] = MONITOR_CHAT_IDS.copy()
        self.channel_pairs: dict[int, tuple[int, bool, int]] = {}  # source -> (target, enabled, since)
        self.strict_pairs = False
        self.legacy_resumed_at = 0
        self.legacy_source_since: dict[int, int] = {}
        self.pairing_revision = 0
        self._monitor_route_revisions: dict[int, int] = {}
        self.channel_names: dict[int, str] = {}  # Bare ID, shared across roles.
        self.forward_log = ForwardLog()
        self._pending_albums: set[tuple[int, int]] = set()
        self._album_processed: dict[tuple[int, int], None] = {}
        self._album_read_ready_at: dict[str, float] = {}
        self._forward_status_ids: dict[tuple[int, int], None] = {}
        self._bot_message_ids: dict[tuple[int, int], None] = {}
        self._stopping = False
        self._delete_tasks: set[asyncio.Task] = set()
        self.restart_requested = False
        self._bot_handlers_registered = False
        self._bot_username: Optional[str] = None
        self._monitor_db_lock = asyncio.Lock()
        self._monitor_message_map: Optional[MonitorMessageMap] = None
        self._monitor_cleanup_task: Optional[asyncio.Task] = None
        self._monitor_cleanup_wake = asyncio.Event()
        self._admission_alert = None
        self._admission_watch = None
        self.admission_alerts = AdmissionAlerts(self, MONITOR_MAP_FILE)
        self.tdl_queue = accounts.TDLQueue()
        self.task_queue = TaskQueue(self)
        self.delivery_review = DeliveryReview(self)
        self.file_staging = None
        bot_id = BOT_TOKEN.partition(':')[0]
        self.admin_panel = AdminPanel(self, bot_id=int(bot_id) if bot_id.isdecimal() else 0,
                                      allowed=lambda uid: not self._stopping and uid in ADMIN_IDS,
                                      home=START_MESSAGE_ADMIN, guide=HELP_MESSAGE_ADMIN,
                                      source_id=parse_monitor_chat_id, post_link=parse_private_channel_link,
                                      export_range=parse_export_range_args)

    # ── Link utilities ──────────────────────────────────────────

    def extract_link(self, text: str) -> Optional[str]:
        if not text:
            return None
        match = TELEGRAM_LINK_PATTERN.search(text)
        if not match:
            return None
        # Never strip a routing query and silently submit the parent post instead.
        query = re.match(r"/?\?([^\s#]*)", text[match.end():])
        if query and targets_submessage(query[1]):
            return None
        link = match.group(0)
        if TDLDownloader.parse_message_link(link)[1] is None:
            return None
        if any(kw in link.lower() for kw in EXCLUDE_KEYWORDS):
            return None
        if query and any(k.lower() == 'single' for k, _ in parse_qsl(query[1], keep_blank_values=True)):
            return link + '?single'
        return link

    async def resolve_link(self, event) -> Optional[str]:
        message = event.message
        fwd = message.forward
        if fwd:
            peer, mid = getattr(fwd, 'from_id', None), getattr(fwd, 'channel_post', None)
            if (isinstance(peer, types.PeerChannel) and 0 < peer.channel_id <= MAX_CHANNEL_ID
                    and type(mid) is int and 0 < mid < 2**31):
                return f"https://t.me/c/{peer.channel_id}/{mid}"
            # A forwarded caption is content, not evidence of that post's origin.
            return None
        return self.extract_link(message.text or "")

    @staticmethod
    def normalize_source_chat_id(chat_id: int) -> int:
        return utils.get_raw_peer_id(chat_id)

    def is_monitor_post(self, message) -> bool:
        return (
            bool(message.post)
            and isinstance(message.peer_id, types.PeerChannel)
            and self.has_monitor_chat_id(message.peer_id.channel_id)
        )

    def has_monitor_chat_id(self, chat_id: int) -> bool:
        normalized_chat_id = self.normalize_source_chat_id(chat_id)
        if self.strict_pairs:
            pair = self.channel_pairs.get(normalized_chat_id)
            return bool(pair and pair[1])
        return any(self.normalize_source_chat_id(source_id) == normalized_chat_id for source_id in self.monitor_chat_ids)

    async def resolve_channel(self, value: str) -> tuple[int, str]:
        ref = parse_reference(value)
        if isinstance(ref.peer, int):
            return ref.peer, ''
        client = self.user_client if self.is_user_monitor_active() else self.client
        if not client.is_connected():
            raise ValueError('Telegram 账号尚未连接；可以直接填写频道数字 ID。')
        try:
            entity = await asyncio.wait_for(client.get_entity('@' + ref.peer), timeout=6)
        except (errors.RPCError, ValueError, OSError, asyncio.TimeoutError) as exc:
            raise ValueError('无法查询公开频道：请检查用户名、账号连接或稍后再试。') from exc
        if not isinstance(entity, types.Channel) or not entity.broadcast:
            raise ValueError('这个用户名不是广播频道，未保存。')
        return entity.id, entity.title

    def review_copy_task(self, job):
        record = self.task_queue.journal.review(job)
        if not record or record['mode'] != 'monitor_copy':
            raise ValueError('找不到这个待核对的自动转发任务。')
        return ForwardTask(event=None, **record)

    def retryable_edit(self, record):
        if self._stopping:
            raise ValueError('服务正在停止，请稍后重试。')
        if not record or record['mode'] != 'monitor_edit' or not record.get('retry_safe'):
            raise ValueError('找不到可安全重试的编辑任务，请刷新队列。')
        task = ForwardTask(event=None, **record)
        if task.auto_tdl_attempt or task.verify_edit or not task.retry_edit_binding:
            raise ValueError('上次编辑结果不明，请先核对目标帖。')
        if task.edit_key in self.task_queue._edits:
            raise ValueError('该原帖已有编辑任务，请等待处理。')
        maps = self.monitor_message_map()
        mapped, actor = task.retry_edit_binding
        sender = maps.sender_role(*task.edit_key) or ''
        if maps.get(*task.edit_key) != mapped or sender.partition(':')[2] != str(actor):
            raise ValueError('目标帖映射或原发送账号已变化，未重试编辑。')
        return task

    def retry_edit(self, job):
        queue = self.task_queue
        queue._restore()
        task = self.retryable_edit(queue.journal.review(job))
        task.retries = task.store_retries = 0
        task.pause_reason = task.retry_reason = ''
        task.retry_safe = False
        queue.refresh_deadline(task)
        queue.journal.save(task)
        queue._edits[task.edit_key] = task
        queue.queue.put_nowait(task)
        return f'编辑任务 #{job} 已重新排队，仅同步已有目标帖。'

    def resolve_copy(self, job, action, owner):
        queue = self.task_queue
        task = self.review_copy_task(job)
        if self._stopping or queue.active_copy(task):
            raise ValueError('任务仍在处理或服务正在停止。')
        if self.delivery_review.busy(task):
            raise ValueError('该任务正在核对目标帖。')
        maps = self.monitor_message_map()
        if action == 'retry':
            if not self.delivery_review.can_retry(task):
                raise ValueError('未能确认全部未发送，请先核对目标频道。')
            task.retries = task.store_retries = 0
            task.pause_reason = ''
            task.retry_safe = False
            queue.journal.save(task)
            queue.queue.put_nowait(task)
            return f'任务 #{job} 已按原顺序重新排队。'
        if action != 'skip':
            raise ValueError('无效的任务操作。')
        members = self.delivery_review.members(task)
        unmapped = [mid for mid in members if maps.get(task.source_chat_id, mid, task.target_chat_id) is None]
        with maps.db:
            maps.db.executemany(
                'INSERT OR IGNORE INTO skipped_posts VALUES(?,?,?,?,?,?,?)',
                [(task.source_chat_id, task.target_chat_id, mid, task.grouped_id,
                  owner, int(time.time()), task.pause_reason or task.boundary_review or '管理员确认跳过')
                 for mid in members],
            )
        queue._early_edit_count -= queue.journal.discard_skipped_copy(task, unmapped)
        queue.queue.available.set()
        logger.info('管理员 %s 确认跳过自动任务 #%s 来源=%s 目标=%s', owner, job, task.link, task.target_chat_id)
        return f'已跳过任务 #{job}，后续帖子按顺序继续。'

    def sync_targets(self):
        targets = {dst for dst, _, _ in self.channel_pairs.values()}
        if self.target_chat_id is not None:
            targets.add(self.normalize_source_chat_id(self.target_chat_id))
        return sorted(targets)

    def set_sync_pacing(self, target, seconds, *, previous=None):
        if target != 0 and target not in self.sync_targets():
            raise ValueError('请填写已配置的目标频道 ID。')
        if type(seconds) is not int or not 0 <= seconds <= SYNC_PACING_MAX:
            raise ValueError(SYNC_PACING_SECONDS_ERROR)
        self.task_queue.set_sync_interval(target, seconds, previous=previous)

    def channel_label(self, chat_id: int | None, *, name_limit=None) -> str:
        if not chat_id:
            return '未设置'
        channel = numeric_channel(str(chat_id))
        name = self.channel_names.get(channel)
        if name and name_limit is not None and len(name) > name_limit:
            name = name[:name_limit - 1] + '…'
        display_id = channel if channel is not None else chat_id
        return f'{name}（{display_id}）' if name else str(display_id)

    def source_channel_label(self, link: str, source=None) -> str:
        if source:
            return self.channel_label(source)
        if link.startswith('chat_id:'):
            source = numeric_channel(link.removeprefix('chat_id:'))
            if source:
                return self.channel_label(source)
        link_source, post = self.tdl.parse_message_link(link)
        if link_source:
            return self.channel_label(link_source)
        if post:
            # Older records and pending public links can have a handle but no known numeric ID.
            return '@' + link.strip().split('/')[3]
        return '未识别频道'

    def history_channel_labels(self, row):
        return dict(source_label=self.source_channel_label(row['from'], row.get('source_channel')),
                    target_label=self.channel_label(row['to']))

    def transfer_context(self, link, target, *, source=None, first=None):
        """Format display text only. Use the task destination, never the current default."""
        link_source, post = self.tdl.parse_message_link(link)
        source = source or link_source
        source_label = self.source_channel_label(link, source)
        target_label = self.channel_label(target)
        text = f'来源：{source_label}\n目标：{target_label}'
        # Numeric range submissions historically store chat_id:<id>, which is not a link.
        source_post = link if post else post_url(source, first)
        if source_post:
            text += f'\n源帖：\n{source_post}'
        return text

    def add_monitor_chat_id(self, chat_id: int, name=None) -> bool:
        if self.has_monitor_chat_id(chat_id):
            return False
        self.update_channels(sources=[*self.monitor_chat_ids, chat_id],
                             names={chat_id: name} if name is not None else None)
        return True

    def remove_monitor_chat_id(self, chat_id: int) -> bool:
        normalized_chat_id = self.normalize_source_chat_id(chat_id)
        before = len(self.monitor_chat_ids)
        new_sources = [
            source_id for source_id in self.monitor_chat_ids
            if self.normalize_source_chat_id(source_id) != normalized_chat_id
        ]
        self.update_channels(sources=new_sources)
        return len(self.monitor_chat_ids) != before

    @staticmethod
    def validate_channel_pairs(pairs, default_target=None):
        if any(type(src) is not int or not 1 <= src <= MAX_CHANNEL_ID or
               type(dst) is not int or not 1 <= dst <= MAX_CHANNEL_ID for src, (dst, _, _) in pairs.items()):
            raise ValueError('请填写有效的源频道和目标频道 ID。')
        targets = {target for target, _, _ in pairs.values()}
        if len(targets) != len(pairs):
            raise ValueError('每个目标频道只能绑定一个源频道。')
        if targets.intersection(pairs):
            raise ValueError('源频道不能同时作为自动配对的目标频道。')
        if default_target is not None and default_target in pairs:
            raise ValueError('手动转发的默认目标不能同时作为自动配对的源频道。')

    def load_channel_pairs(self, saved):
        records = saved.get('pairs', [])
        strict = saved.get('strict_pairs', False)
        resumed_at = saved.get('legacy_resumed_at', 0)
        legacy_since = saved.get('legacy_source_since', {})
        if (not isinstance(records, list) or type(strict) is not bool
                or type(resumed_at) is not int or resumed_at < 0 or not isinstance(legacy_since, dict)):
            raise ValueError('频道配对配置无效，未覆盖原配置。')
        if any(not numeric_channel(str(source)) or type(since) is not int or since < 0
               for source, since in legacy_since.items()):
            raise ValueError('旧版监听源生效时间无效，未覆盖原配置。')
        pairs = {}
        for row in records:
            if not isinstance(row, dict):
                raise ValueError('频道配对配置无效，未覆盖原配置。')
            source, target = (numeric_channel(str(row.get(key))) for key in ('source', 'target'))
            enabled, since = row.get('enabled'), row.get('since', 0)
            if not source or not target or source in pairs or type(enabled) is not bool or type(since) is not int or since < 0:
                raise ValueError('频道配对配置无效，未覆盖原配置。')
            pairs[source] = (target, enabled, since)
        self.validate_channel_pairs(pairs, self.monitor_target_channel_id() if strict else None)
        self.channel_pairs, self.strict_pairs = pairs, strict
        self.legacy_resumed_at = resumed_at
        self.legacy_source_since = {numeric_channel(str(source)): since for source, since in legacy_since.items()}

    def pairing_state(self):
        legacy = {self.normalize_source_chat_id(cid) for cid in self.monitor_chat_ids}
        return dict(strict=self.strict_pairs, revision=self.pairing_revision,
                    missing=[str(cid) for cid in sorted(legacy - {src for src, pair in self.channel_pairs.items() if pair[1]})],
                    rows=[dict(source=str(src), target=str(target), enabled=enabled)
                          for src, (target, enabled, _) in sorted(self.channel_pairs.items())])

    def change_channel_pair(self, action, source=None, target=None, *, expected, source_title='', target_title=''):
        if type(expected) is not int or expected != self.pairing_revision:
            raise ValueError('频道配置已改变，请刷新后重新确认。')
        pairs, strict = self.channel_pairs.copy(), self.strict_pairs
        now = int(time.time())
        if action == 'activate':
            if strict:
                raise ValueError('已经在使用严格一对一配对。')
            if not any(pair[1] for pair in pairs.values()) or self.pairing_state()['missing']:
                raise ValueError('请先为所有现有监听源配置并启用配对。')
            pairs = {src: (dst, enabled, now) for src, (dst, enabled, _) in pairs.items()}
            strict = True
        elif action == 'deactivate':
            if not strict:
                raise ValueError('严格一对一已关闭。')
            strict = False
        elif action == 'add':
            if source in pairs:
                raise ValueError('此源频道已有配对，请编辑原配对。')
            pairs[source] = (target, True, now)
        elif source not in pairs:
            raise ValueError('频道配对已不存在，请刷新。')
        else:
            old_target, enabled, since = pairs[source]
            if action == 'edit':
                pairs[source] = (target, enabled, since if target == old_target else now)
            elif action == 'toggle':
                pairs[source] = (old_target, not enabled, now if not enabled else since)
            elif action == 'delete':
                del pairs[source]
            else:
                raise ValueError('无效的频道配对操作。')
        names = {}
        if action in ('add', 'edit'):
            for cid, title in ((source, source_title), (target, target_title)):
                if cid in self.channel_names or not title:
                    continue
                # Recognized titles are defaults. Normalize them to the existing remark format.
                printable = ''.join(char if char.isprintable() else ' ' for char in title)
                if name := ' '.join(printable.split())[:48].strip():
                    names[cid] = name
        self.update_channels(pairs=pairs, strict_pairs=strict, names=names)

    def update_channels(self, *, target=None, sources=None, names=None, pairs=None, strict_pairs=None):
        target = self.target_chat_id if target is None else target
        if sources is not None and self.strict_pairs:
            raise ValueError('已启用严格一对一，请在「频道配对」管理监听源。')
        sources = self.monitor_chat_ids if sources is None else sources
        pairs = self.channel_pairs if pairs is None else pairs
        strict = self.strict_pairs if strict_pairs is None else strict_pairs
        now = int(time.time())
        resumed_at = now if self.strict_pairs and not strict else self.legacy_resumed_at
        default = self.normalize_source_chat_id(target) if target is not None else None
        self.validate_channel_pairs(pairs, default if strict else None)
        legacy_sources = {self.normalize_source_chat_id(cid) for cid in sources}
        previous_sources = {self.normalize_source_chat_id(cid) for cid in self.monitor_chat_ids}
        default_changed = default != self.monitor_target_channel_id()
        legacy_since = {source: now if default_changed or source not in previous_sources
                        else self.legacy_source_since.get(source, 0) for source in legacy_sources}
        active = legacy_sources.copy()
        active.update(pairs)
        active.update(dst for dst, _, _ in pairs.values())
        if target is not None:
            active.add(self.normalize_source_chat_id(target))
        labels = {cid: name for cid, name in self.channel_names.items() if cid in active}
        for cid, name in (names or {}).items():
            bare = self.normalize_source_chat_id(cid)
            if bare not in active:
                raise ValueError('该频道已不在目标或监听列表中')
            if not isinstance(name, str) or (name and not name.isprintable()) or len(name.strip()) > 48:
                raise ValueError('频道备注限 48 个可打印字符，不支持换行')
            if name.strip():
                labels[bare] = name.strip()
            else:
                labels.pop(bare, None)
        if self.console_data is not None:
            saved = {'target': target, 'sources': sources, 'names': labels}
            if pairs or strict:
                saved.update(strict_pairs=strict, pairs=[dict(source=src, target=dst, enabled=on, since=since)
                                                        for src, (dst, on, since) in sorted(pairs.items())])
            if resumed_at:
                saved['legacy_resumed_at'] = resumed_at
            if any(legacy_since.values()):
                saved['legacy_source_since'] = legacy_since
            accounts.private_write(self.console_data / 'channels.json', saved)
        newly_watched = set()
        if (target, sources, pairs, strict) != (self.target_chat_id, self.monitor_chat_ids, self.channel_pairs, self.strict_pairs):
            self.pairing_revision += 1
            previous_routes = self._configured_monitor_routes(
                self.target_chat_id, self.monitor_chat_ids, self.channel_pairs, self.strict_pairs)
            routes = self._configured_monitor_routes(target, sources, pairs, strict)
            newly_watched = routes.keys() - previous_routes.keys()
            self._monitor_route_revisions = {
                source: (self._monitor_route_revisions.get(source, 0)
                         if previous_routes.get(source) == route else self.pairing_revision)
                for source, route in routes.items()
            }
        self.target_chat_id, self.monitor_chat_ids, self.channel_names = target, sources, labels
        self.channel_pairs, self.strict_pairs = pairs, strict
        self.legacy_resumed_at = resumed_at
        self.legacy_source_since = legacy_since
        if newly_watched:
            if self.listener_engine:
                self.prepare_listener_cursors(now)
                listener = self.automatic_listener()
                if listener is not None:
                    listener.resume_channel_updates(since=now)
            elif self.tdl_monitor is not None:
                self.tdl_monitor.resume_channel_updates(since=now)
            else:
                self.client.resume_channel_updates(since=now)
                if self.is_user_monitor_active():
                    self.user_client.resume_channel_updates(since=now)

    def format_monitor_chat_ids(self) -> str:
        if self.strict_pairs:
            enabled = sum(pair[1] for pair in self.channel_pairs.values())
            return f'📡 严格一对一已启用（{enabled}/{len(self.channel_pairs)} 组启用）。请在「频道配对」查看和管理。'
        if not self.monitor_chat_ids:
            return (
                "ℹ️ 尚未配置自动监听源频道\n\n"
                "用法：\n"
                "/monitor add <源频道>\n"
                "/monitor del <源频道>"
            )
        total = len(self.monitor_chat_ids)
        lines = [f"📡 当前自动监听源频道（共 {total} 个）：\n"]
        remaining_bytes = 6800  # UTF-16; reserve room for status and command receipts.
        shown = 0
        for chat_id in self.monitor_chat_ids[:200]:
            line = f"- {self.channel_label(chat_id)}\n"
            remaining_bytes -= len(line.encode('utf-16-le'))
            if remaining_bytes < 0:
                break
            lines.append(line)
            shown += 1
        if total > shown:
            lines.append(f"… 另有 {total - shown} 个；可在管理面板的「点选移除」中翻页查看。\n")
        if self.listener_engine:
            lines.append(f"\n监听客户端：{self.automatic_listener_status()}，发布与编辑：TDL Clone\n")
        elif self.is_user_monitor_active():
            lines.append("\n监听客户端：用户账号与 Bot 同时接收，各自使用本账号的频道权限。\n")
        elif self.user_client:
            lines.append("\n监听客户端：Bot 回退监听（用户账号当前不可用）\n")
        else:
            lines.append("\n监听客户端：bot 推送监听\n")
        return "".join(lines)

    async def notify_admins(self, text: str, *, recipients=None) -> dict[int, int]:
        sent = {}
        if recipients is None:
            recipients = ADMIN_IDS
        for admin_id in recipients:
            try:
                message = await asyncio.wait_for(self.client.send_message(admin_id, text), STATUS_RPC_TIMEOUT)
                if message is not None:
                    sent[admin_id] = message.id
            except Exception as e:
                logger.error('向管理员发送通知失败（%s）', type(e).__name__)
        return sent

    def schedule_cleanup(self, action, delay: int):
        """One process-local timer, governed by the global switch and shutdown."""
        if self._stopping or not AUTO_DELETE_BOT_MESSAGES or delay <= 0:
            return None

        async def later():
            await asyncio.sleep(delay)
            try:
                await action()
            except Exception:
                logger.debug('自动清理消息失败', exc_info=True)

        job = asyncio.create_task(later())
        self._delete_tasks.add(job)
        job.add_done_callback(self._delete_tasks.discard)
        return job

    def schedule_delete(self, message, delay: int) -> None:
        if message:
            self.schedule_cleanup(lambda: message.delete(), delay)

    def schedule_panel_receipt(self, message, kind):
        delay = {'command': AUTO_DELETE_COMMAND_SECONDS, 'error': AUTO_DELETE_ERROR_SECONDS,
                 'sync': AUTO_DELETE_SYNC_RECEIPT_SECONDS}[kind]
        self.schedule_delete(message, delay)

    def schedule_status_delete(self, message, failed: bool = False) -> None:
        delay = AUTO_DELETE_ERROR_SECONDS if failed else AUTO_DELETE_STATUS_SECONDS
        self.schedule_delete(message, delay)

    def schedule_command_delete(self, message) -> None:
        self.schedule_delete(message, AUTO_DELETE_COMMAND_SECONDS)

    def remember_forward_status(self, chat_id: int, message_id: int) -> None:
        self._forward_status_ids[(chat_id, message_id)] = None
        if len(self._forward_status_ids) > 1024:
            self._forward_status_ids.pop(next(iter(self._forward_status_ids)))

    def is_user_monitor_active(self) -> bool:
        return self.user_monitor_running and self.user_client is not None and self.user_client.is_connected()

    def automatic_listener(self):
        if self._listener_change is not None:
            return None
        if self.listener_engine == 'kurigram':
            return self.user_client if self.is_user_monitor_active() else None
        return self.tdl_monitor

    def prepare_listener_cursors(self, now):
        journal = self.task_queue.journal
        journal.ordered = True
        self.tdl_queue.blocked_until = journal.sync_pacing(0)[2]
        # Both engines consume the same channel PTS. Seed once from pre-upgrade listeners.
        journal.seed_tdl_channel_cursors(AUTOMATIC_CURSOR)
        routes = self._configured_monitor_routes(
            self.target_chat_id, self.monitor_chat_ids, self.channel_pairs, self.strict_pairs)
        for source in routes:
            since = self.route_since(source)
            journal.begin_channel_bootstrap(AUTOMATIC_CURSOR, source, min(now, since or now))

    def set_clone_media_mode(self, mode, previous):
        if not self.listener_engine or not self.console_data or mode not in ('auto', 'upload'):
            raise ValueError('TDL 媒体发送方式无效。')
        if previous != self.clone_media_mode:
            raise ValueError('媒体发送方式已变化，请刷新后重新确认。')
        if self._stopping or not self.task_queue.running:
            raise ValueError('队列尚未就绪，请稍后重试。')
        accounts.private_write(self.console_data / 'clone-media.json', mode)
        self.clone_media_mode = mode

    async def switch_listener(self, engine, previous):
        if self.listener_engine is None or engine not in ('kurigram', 'tdl'):
            raise ValueError('监听引擎无效。')
        if previous != self.listener_engine or self._listener_change is not None:
            raise ValueError('监听设置已变化，请刷新后重新确认。')
        if self._stopping or not self.task_queue.running:
            raise ValueError('队列尚未就绪，请稍后重试。')
        if engine == self.listener_engine:
            return
        if engine == 'kurigram' and not self.is_user_monitor_active():
            raise ValueError('请先在工作台登录 Kurigram 用户会话，等待连接成功后再切换。')
        if engine == 'tdl' and not self.tdl_monitor.session.is_file():
            raise ValueError('请先在工作台登录 TDL 转发账号。')
        self.prepare_listener_cursors(int(time.time()))
        accounts.private_write(self.console_data / 'listener.json', engine)
        old = self.user_client if self.listener_engine == 'kurigram' else self.tdl_monitor
        self.listener_engine = engine
        # A WebUI timeout must not interrupt the handoff after the setting is saved.
        self._listener_change = asyncio.create_task(self._replace_listener(old))
        await asyncio.shield(self._listener_change)

    async def _replace_listener(self, old):
        try:
            if self._tdl_monitor_task is not None:
                self._tdl_monitor_task.cancel()
                await asyncio.gather(self._tdl_monitor_task, return_exceptions=True)
                self._tdl_monitor_task = None
            elif old is not None:
                await old.pause_channel_updates()
        finally:
            self._listener_change = None
        if self._stopping:
            return
        if self.listener_engine == 'tdl':
            self._tdl_monitor_task = asyncio.create_task(self.tdl_monitor.run())
        elif self.is_user_monitor_active():
            self.user_client.resume_channel_updates()

    def automatic_listener_status(self):
        if self._listener_change is not None:
            return '正在切换监听引擎'
        if self.listener_engine == 'kurigram':
            return 'Kurigram 已连接' if self.is_user_monitor_active() else 'Kurigram 等待授权或重连'
        if self.tdl_monitor is not None:
            return 'TDL 已连接' if self.tdl_monitor.is_connected() else 'TDL 等待授权或重连'
        return '用户会话已连接' if self.is_user_monitor_active() else '仅 Bot / 用户会话未连接'

    def monitor_target_channel_id(self) -> Optional[int]:
        if not self.target_chat_id:
            return None
        return utils.get_raw_peer_id(self.target_chat_id)

    def automatic_target(self, source: int) -> Optional[int]:
        if not self.strict_pairs:
            return self.monitor_target_channel_id()
        pair = self.channel_pairs.get(source)
        return pair[0] if pair and pair[1] else None

    def _configured_monitor_routes(self, target, sources, pairs, strict):
        if strict:
            return {source: (strict, target, since) for source, (target, enabled, since) in pairs.items() if enabled}
        target = self.normalize_source_chat_id(target) if target else None
        return {self.normalize_source_chat_id(source): (strict, target, 0) for source in sources}

    async def _admit_monitor(self, event, source, target, ids, *, mode, epoch, route_revision,
                             grouped_id=None, album_member=False, boundary_review=None):
        queue = self.task_queue
        link = f'https://t.me/c/{source}/{ids[0]}'
        last_edit_at = time.time() if mode == 'monitor_edit' else 0
        admission_errors = []
        for delay in (0, *MONITOR_ADMISSION_DELAYS):
            if delay:
                await asyncio.sleep(delay)
            if self._stopping:
                return False
            if epoch != queue.admission_epoch:
                return True  # An explicit stop consumed the update, without queuing a write.
            if (self._monitor_route_revisions.get(source, 0) != route_revision
                    or self.automatic_target(source) != target or not self.has_monitor_chat_id(source)):
                logger.info('跳过尚未入队的更新：频道配对已改变，来源=%s/%s 原目标=%s', source, ids, target)
                return True
            position = await queue.add_task(event, link, None, event.chat_id, mode=mode, message_ids=ids,
                                            source_chat_id=source, target_chat_id=target, grouped_id=grouped_id,
                                            album_member=album_member, admission_epoch=epoch,
                                            last_edit_at=last_edit_at, boundary_review=boundary_review,
                                            admission_errors=admission_errors)
            if position is not None:
                return True
        if mode == 'monitor_copy':
            try:
                if len(self.monitor_message_map().receipts(source, target, ids)) == len(ids):
                    logger.info('重复更新已有完整转发映射：%s → %s', link, target)
                    return True
            except (sqlite3.Error, OSError):
                logger.exception('无法核对重复更新，保留告警')
        reason = admission_errors[-1] if admission_errors else '未返回入队结果'
        self._record_monitor_failure(mode, source, target, ids, '保存队列 · ' + reason, last_edit_at)
        return False

    def confirm_alert_delivery(self, task, receipt):
        # A notification failure cannot change a verified Telegram outcome.
        try:
            if task.mode == 'monitor_edit':
                self.admission_alerts.confirm_edit(task, receipt)
            else:
                self.admission_alerts.confirm_clone(task, receipt)
        except Exception:
            logger.exception('投递已确认，更新告警失败：任务 #%s', task.job_id)

    def _record_monitor_failure(self, mode, source, target, ids, reason, edit_at=0):
        self.admission_alerts.record(mode, source, target, ids, reason, edit_at)
        if self._admission_alert is None or self._admission_alert.done():
            self._admission_alert = asyncio.create_task(self._report_admission_failures())

    def _cursor_status(self, source, error):
        target = self.automatic_target(source)
        if target is None or self._stopping:
            return
        if error is None:
            self.admission_alerts.cursor_recovered(source, target)
        else:
            self._record_monitor_failure('listener_cursor', source, target, [], '监听游标 · ' + storage_error(error))

    async def _report_admission_failures(self):
        await asyncio.sleep(MONITOR_ALERT_WINDOW)
        await self.admission_alerts.refresh(ADMIN_IDS, STATUS_RPC_TIMEOUT)

    def route_since(self, source):
        if self.strict_pairs:
            return self.channel_pairs[source][2]
        return max(self.legacy_resumed_at, self.legacy_source_since.get(source, 0))

    @staticmethod
    def before_post_boundary(timestamp, since, cutoff, reason):
        if cutoff is not None and timestamp < cutoff:
            return True
        if not since or timestamp > since:
            return False
        # The first listening second needs confirmation. Rebinding an existing
        # route keeps the entire change second on the previous side of the cut.
        return not (timestamp == since == cutoff and reason == 'bootstrap')

    async def enqueue_monitor_post(self, event, messages, *, edited: bool = False, album_member: bool = False) -> bool:
        if self._stopping:
            return False
        if not messages:
            return True
        message = messages[0]
        if not self.is_monitor_post(message) or (event.chat_id, message.id) in self._forward_status_ids:
            return True
        source_id = message.peer_id.channel_id
        target_id = self.automatic_target(source_id)
        if target_id is None or target_id == source_id:
            logger.warning("跳过频道同步：未配置目标频道或目标就是源频道，source=%s", source_id)
            return True
        # Only observed posts of this source may be forwarded, never inferred adjacent IDs.
        members = {m.id: m for m in messages if m.peer_id == message.peer_id and m.grouped_id == message.grouped_id}
        accepted = True
        epoch = self.task_queue.admission_epoch
        route_revision = self._monitor_route_revisions.get(source_id, 0)
        copy_allowed = not edited
        since = self.route_since(source_id)
        bootstrap_since = getattr(event, 'bootstrap_since', None)
        boundary_reason = getattr(event, 'boundary_reason', 'bootstrap')
        boundary_review = 'gap' if getattr(event, 'review_gap', False) and not edited else None
        if since or bootstrap_since is not None:
            for mid, item in list(members.items()):
                date = getattr(item, 'date', None)
                # Telegram timestamps round to seconds, so the change second itself can contain old posts.
                if date is None:
                    continue
                timestamp = date.timestamp()
                if self.before_post_boundary(timestamp, since, bootstrap_since, boundary_reason):
                    if message.grouped_id is not None:
                        # A route change must never turn an observed album into a partial album.
                        copy_allowed = False
                    if edited or getattr(item, 'edit_date', None) is not None:
                        try:
                            async with self._monitor_db_lock:
                                mapped = self.monitor_message_map().get(source_id, mid, target_id)
                        except (sqlite3.Error, OSError) as exc:
                            self._record_monitor_failure('monitor_edit', source_id, target_id, [mid],
                                                         '读取历史映射 · ' + storage_error(exc), time.time())
                            return False
                        if mapped is not None:
                            admitted = await self._admit_monitor(event, source_id, target_id, [mid], mode='monitor_edit',
                                                                 epoch=epoch, route_revision=route_revision)
                            accepted = admitted and accepted
                    del members[mid]
                elif timestamp == bootstrap_since and not edited and boundary_review is None:
                    boundary_review = boundary_reason
        if not members:
            return accepted
        if copy_allowed:
            ids = sorted(members)
            admitted = await self._admit_monitor(event, source_id, target_id, ids, mode='monitor_copy', epoch=epoch,
                                                 route_revision=route_revision, grouped_id=message.grouped_id,
                                                 album_member=album_member, boundary_review=boundary_review)
            accepted = admitted and accepted
        # NewMessage can be an edited snapshot of an already mapped post. Copy dedup alone
        # would leave its caption stale. Always read the actual latest content in the worker.
        for mid, item in members.items():
            if epoch != self.task_queue.admission_epoch:
                return accepted
            if edited or getattr(item, "edit_date", None) is not None:
                admitted = await self._admit_monitor(event, source_id, target_id, [mid], mode='monitor_edit',
                                                     epoch=epoch, route_revision=route_revision)
                accepted = admitted and accepted
        return accepted

    def register_monitor_events(self, client: RelayClient, *, fallback: bool = False, tdl: bool = False) -> None:
        def selected():
            if self.tdl_monitor is not None:
                return client is self.automatic_listener() and client.is_connected()
            return fallback or (client is self.user_client and self.is_user_monitor_active())

        role = 'tdl' if tdl else 'bot' if fallback else 'user'
        if self.listener_engine and not fallback:
            role = 'automatic'
        client.cursor_status = self._cursor_status
        client.watch_channels(lambda channel: not self._stopping and selected() and self.has_monitor_chat_id(channel),
                              self.task_queue.journal, role,
                              sources=lambda: self._configured_monitor_routes(
                                  self.target_chat_id, self.monitor_chat_ids, self.channel_pairs, self.strict_pairs),
                              resolve_peer=lambda channel: self.get_monitor_channel_peer(client, channel))

        @client.on(EventKind.ALBUM)
        async def monitor_album(event):
            if selected():
                await self.enqueue_monitor_post(event, event.messages)

        @client.on(EventKind.RECOVERED_POST)
        async def monitor_recovered_post(event):
            if not selected():
                return False
            source = event.message.peer_id.channel_id
            target = self.automatic_target(source)
            epoch = self.task_queue.admission_epoch
            revision = self._monitor_route_revisions.get(source, 0)
            grouped_id = event.message.grouped_id
            album_member = grouped_id is not None and len(event.messages) == 1
            if grouped_id is not None and target is not None and target != source:
                observed = {message.id for message in event.messages}
                if not event.history_top:
                    # Earlier difference pages or live updates may already have persisted members.
                    try:
                        observed.update(self.task_queue.journal.album_observations(source, target, grouped_id))
                    except (sqlite3.Error, OSError) as exc:
                        self._record_monitor_failure('monitor_copy', source, target, sorted(observed),
                                                     '读取相册成员 · ' + storage_error(exc))
                        return False
                if event.history_top or len(observed) > len(event.messages):
                    try:
                        members = await asyncio.wait_for(read_members(client, event.source_peer, sorted(observed), grouped_id), 15)
                    except ValueError:
                        album_member = True
                    else:
                        if members[0].id <= getattr(event, 'history_stop_id', 0):
                            return True  # A history scan cannot reopen a cancelled album.
                        album_member = (members[-1].id > event.history_top if event.history_top
                                        else {member.id for member in members} != observed)
                        if not album_member:
                            event.messages = members
                if epoch != self.task_queue.admission_epoch or revision != self._monitor_route_revisions.get(source, 0):
                    return True  # The stop or route change happened while verifying source membership.
                if not selected():
                    return False
            return await self.enqueue_monitor_post(event, event.messages, album_member=album_member)

        @client.on(EventKind.EDITED_MESSAGE)
        async def monitor_edit(event):
            if selected():
                if self.is_monitor_post(event.message):
                    logger.info('收到频道编辑：监听=%s 来源=%s/%s 方式=%s', role,
                                event.message.peer_id.channel_id, event.message.id,
                                '补拉' if getattr(event, 'recovered', False) else '实时')
                return await self.enqueue_monitor_post(event, [event.message], edited=True)

    async def get_monitor_channel_peer(self, client: RelayClient, channel_id: int):
        try:
            return await client.get_input_entity(types.PeerChannel(channel_id=channel_id))
        except (ValueError, errors.PeerIdInvalid, errors.ChannelInvalid) as exc:
            # 用户 session 初次运行时可能尚未缓存频道的 access hash。
            if client is not self.client:
                async for dialog_id in client.iter_dialogs():
                    if utils.get_channel_id(dialog_id) == channel_id:
                        return await client.get_input_entity(types.PeerChannel(channel_id=channel_id))
            raise MonitorPeerMissing(f'频道 {channel_id} 的实体尚未缓存') from exc

    async def monitor_route(self, task, preferred=None, *, exact=False):
        """Resolve both peers on one connected account before any write; never transfer access hashes."""
        clients = [self.client]
        if self.is_user_monitor_active():
            clients = [self.client, self.user_client] if (preferred or task.observer) == 'bot' else [self.user_client, self.client]
        clients = [c for c in clients if ('bot' if c is self.client else 'user') != task.refused_role]
        if exact and preferred:
            clients = [c for c in clients if ('bot' if c is self.client else 'user') == preferred]
        if not clients:
            raise ValueError('没有其他在线且可用的发送账号')
        missing = None
        for client in clients:
            try:
                source = await self.monitor_source_peer(client, task.event, task.source_chat_id)
                target = await self.get_monitor_channel_peer(client, task.target_chat_id)
                return client, source, target
            except (MonitorPeerMissing, ValueError) as exc:
                missing = MonitorPeerMissing(str(exc))
            except errors.ChannelPrivate:
                if client is clients[-1] and missing is None:
                    raise
        raise missing or MonitorPeerMissing('无法解析源或目标频道')

    async def monitor_album_reader(self, task):
        if self.tdl_monitor is not None:
            listener = self.automatic_listener()
            if listener is None or not listener.is_connected():
                raise MonitorPeerMissing('监听账号尚未连接')
            return listener, await self.get_monitor_channel_peer(listener, task.source_chat_id)
        client, source, _ = await self.monitor_route(task)
        return client, source

    def monitor_publisher(self, client):
        role = 'bot' if client is self.client else 'user'
        account = getattr(client, 'account_id', None)
        return f'{role}:{account}' if self.console_data is not None and account else role

    async def monitor_source_peer(self, client, event, source_id):
        if event is not None and client is event.client and event.chat_id == utils.get_peer_id(types.PeerChannel(channel_id=source_id)):
            peer = await event.get_input_chat()
            if peer is not None:
                return peer
        # A cache miss can return None. Never read a channel-scoped message ID without its peer.
        return await self.get_monitor_channel_peer(client, source_id)

    async def report_monitor_status(self, text: str, *, failed: bool = False) -> None:
        if ADMIN_IDS:
            try:
                status_msg = await asyncio.wait_for(self.client.send_message(ADMIN_IDS[0], text, parse_mode=None, link_preview=False), STATUS_RPC_TIMEOUT)
                self.schedule_status_delete(status_msg, failed=failed)
            except Exception as exc:
                logger.debug("发送频道同步状态失败：%s", exc)

    @staticmethod
    async def edit_monitor_message(client, target_peer, target_msg_id, current, write_scope=nullcontext, *, verify=False,
                                   cloned=False, replacement=None, target=None) -> None:
        file = replacement if cloned else monitor_visual_media(current.media)
        if file is not None or verify:
            if target is None:
                target = await client.get_messages(target_peer, ids=target_msg_id)
            if target is None or isinstance(target, types.MessageEmpty):
                raise ValueError(f"目标消息 {target_msg_id} 已删除或不可读取，不能原地编辑")
            previous = monitor_visual_media(target.media)
            # 同一媒体重新读取时 file_reference 可以变化；仅改说明不重新挂载媒体。
            if (file is not None and type(previous) is type(file) and previous.id.id == file.id.id and
                    bool(previous.spoiler) == bool(file.spoiler)):
                file = None
            if (verify and file is None and (current.raw_text or '') == (target.raw_text or '')
                    and (current.entities or []) == (target.entities or [])
                    and isinstance(current.media, types.MessageMediaWebPage) == isinstance(target.media, types.MessageMediaWebPage)):
                return
        try:
            with write_scope():
                await client.edit_message(
                    target_peer, target_msg_id, text=current.raw_text or "", file=file,
                    formatting_entities=current.entities or [], parse_mode=None,
                    link_preview=isinstance(current.media, types.MessageMediaWebPage),
                )
        except errors.MessageNotModified:
            pass

    async def release_rejected_request(self, task, request) -> None:
        async with self._monitor_db_lock:
            self.monitor_message_map().release_rejected(task.source_chat_id, task.target_chat_id,
                                                        dict(zip(request.id, request.random_id)))

    async def restore_rejected_copy(self, task):
        role, account, pairs = task.rejected_route
        reserved = dict(pairs)
        if not self.monitor_message_map().owns_rejected_copy(task.source_chat_id, task.target_chat_id, reserved):
            raise CopyOutcomeUnknown('原转发的发送记录已变化，请核对目标频道。')
        client = self.client if role == 'bot' else self.user_client
        if (type(account) is not int or account <= 0 or client is None or not client.is_connected()
                or getattr(client, 'account_id', None) != account):
            raise CopyOutcomeUnknown('原转发账号当前不可用，请核对目标频道。')
        try:
            _, source, target = await self.monitor_route(task, role, exact=True)
        except COPY_WAIT:
            raise
        except (MonitorPeerMissing, ValueError, errors.ChannelPrivate) as exc:
            raise CopyOutcomeUnknown('原转发账号无法解析频道，请核对发送记录。') from exc
        request = functions.messages.ForwardMessages(from_peer=source, to_peer=target, drop_author=True,
                                                     id=list(reserved), random_id=list(reserved.values()))
        return RejectedCopy(client, request)

    async def defer_flooded_copy(self, task, exc, rejected: Optional[RejectedCopy] = None, *, client=None, target=None) -> bool:
        deadline = time.time() + max(1, exc.seconds)
        rate_reason = 'Telegram 限流'
        queue = self.task_queue
        if rejected is not None:
            account = getattr(rejected.client, 'account_id', None)
            if type(account) is int and account > 0:
                role = 'bot' if rejected.client is self.client else 'user'
                task.rejected_route = (role, account, list(zip(rejected.request.id, rejected.request.random_id)))
        if isinstance(exc, errors.SlowmodeWait):
            # The target explicitly rejected posting in this chat.
            rate_reason = '目标频道慢速模式'
        if task.retries >= 2:
            return False
        task.rejected_copy = rejected
        task.retries += 1
        queue.defer_until(task, deadline, forwarding=True, reason=rate_reason)
        delay = max(0, math.ceil(task.ready_at - time.time()))
        logger.warning("频道复制限流，%s 秒后重试（%s/2）：%s", delay, task.retries, task.link)
        return True

    async def defer_copy_preparation(self, task, exc, stage, *, client=None, target=None):
        """Only for a read/upload preparation known not to have published a target post."""
        delay = max(1, exc.seconds)
        if not await self.defer_flooded_copy(task, exc, client=client, target=target):
            raise ValueError(f'{stage}仍被 Telegram 限流（要求等待 {delay} 秒）；'
                             '本任务的重试次数已用完，未发布目标帖。') from exc
        delay = max(0, math.ceil(task.ready_at - time.time()))
        await self.report_monitor_status(f'⏳ {stage}遇到限流，{delay} 秒后重试。尚未发布，无需重新提交。\n'
            f'重试：{task.retries}/2\n{self.monitor_context(task)}')

    def monitor_context(self, task, mapped=None, *, album_member=False):
        text = self.transfer_context(task.link, task.target_chat_id, source=task.source_chat_id)
        target_link = post_url(task.target_chat_id, mapped, album_member)
        return text + (f'\n目标帖：\n{target_link}' if target_link else '')

    async def report_copy_success(self, task, delivery, pairs):
        # Only called after the per-member receipts and mappings have been confirmed.
        targets = [pairs[mid] for mid in sorted(pairs)]
        links = '\n'.join(target_post_ref(task.target_chat_id, mid, album_member=delivery.album) for mid in targets)
        route = f'\n{pairs.route}' if getattr(pairs, 'route', None) else ''
        await self.report_monitor_status(f'✅ 自动复制成功 · 已发布 {len(targets)} 条消息{route}\n{self.monitor_context(task)}\n目标帖：\n{links}')

    async def clone_restricted_posts(self, task: ForwardTask, reserved: dict[int, int],
                                     client, source_peer, target_peer, delivery: Delivery) -> None:
        """Republish with this session; only media needs a TDL download."""
        source_id, target_id = task.source_chat_id, task.target_chat_id
        reserved = dict(reserved)
        publishing = False
        preparation_wait = None
        stage = '读取源帖时'
        delivery.route = '重新发布（尚未确定内容类型）'
        logger.info('源帖不支持直接复制，正在读取源帖：%s', task.link)
        try:
            posts = await source_posts(client, source_peer, task.message_ids, task.grouped_id)
            ids = [p.id for p in posts]
            if task.grouped_id is not None and ids != task.album_event_ids:
                raise AlbumNotReady('重新发布前发现相册成员已变化')
            async with self._monitor_db_lock:
                mappings = self.monitor_message_map()
                # Previously sent/uncertain members cannot be joined into a new album safely.
                if any(mid not in reserved and mappings.copy_state(source_id, mid, target_id)
                       != TaskStatus.PENDING for mid in ids):
                    raise ValueError('相册已有已发送或待核对成员，未重复或拆散发送，请人工核对')
                task.message_ids = ids
                self.task_queue.journal.save(task, 'sending')
                reserved.update(mappings.reserve(source_id, target_id, [i for i in ids if i not in reserved]))
                if set(reserved) != set(ids):
                    raise ValueError('相册成员未能完整预留，未发送')
            if self.console_data is not None:
                delivery.route = 'TDL clone'
                try:
                    async with self.task_queue.tdl_step(task):
                        if not accounts.summary(self.console_data)['tdl']:
                            raise ValueError('尚未在网页扫码授权 TDL，未发布')
                        async with self._monitor_db_lock:
                            self.task_queue.check_sync_write(target_id, forwarding=True)
                            if task.grouped_id is not None:
                                self.task_queue.require_album_boundary_confirmation(task, ids)
                            if task.grouped_id is not None and not self.task_queue.observed_album_ids(task).issubset(reserved):
                                raise AlbumNotReady('准备发布期间收到新的相册成员')
                            self.monitor_message_map().start_tdl_upload(source_id, target_id, reserved)
                            publishing = True
                        with self.task_queue.sync_write(task, forwarding=True):
                            pairs = await relay_delivery.clone(self, task, source_id, ids)
                        self.task_queue.save_copy_receipts(task, pairs)
                    async with self._monitor_db_lock:
                        self.monitor_message_map().remember(source_id, target_id, pairs, 'tdl:' + pairs.actor,
                                                            album_member=task.grouped_id is not None)
                    await self.task_queue.finish_copy(task, [], delivery, pairs)
                except Exception as exc:
                    if not publishing:
                        raise
                    raise CopyOutcomeUnknown('TDL clone 回执待核对，不自动重发：' + str(exc),
                                             confirmed_pairs=dict(task.copy_receipts or ())) from exc
                await self.task_queue.reconcile_early_edits(task, pairs)
                task.status = TaskStatus.COMPLETED
                await self.report_copy_success(task, delivery, pairs)
                return
            publisher = 'Bot 发布' if client is self.client else '用户账号发布'
            has_media = any(media_key(p) != 'text' for p in posts)
            delivery.route = f'TDL 下载、{publisher}' if has_media else f'{publisher}文字'
            action = '将下载媒体后上传到目标频道' if has_media else '将重新发布文字到目标频道'
            await self.report_monitor_status(f'源帖不支持直接复制，{action}。\n{self.monitor_context(task)}')
            with tempfile.TemporaryDirectory(prefix='monitor-tdl-') as directory:
                stage = '准备媒体时'
                if has_media:
                    async with self.task_queue.tdl_step(task):
                        media = await upload_batch(self.tdl, client, source_peer, target_peer, source_id, posts, directory)
                else:
                    media = dict.fromkeys(ids)
                # Re-read after slow transfers: latest caption, never attach an obsolete media snapshot.
                stage = '发布前复核源帖时'
                latest = {p.id: p for p in await source_posts(client, source_peer, ids, task.grouped_id)}
                if task.grouped_id is not None and set(latest) != set(ids):
                    raise AlbumNotReady('下载期间发现更多相册成员')
                if any(media_key(latest[p.id]) != media_key(p) for p in posts):
                    raise ValueError('发布前发现源媒体或相册已变化，未发送，请重新同步')
                posts = [latest[mid] for mid in ids]
                request = publish_request(target_peer, posts, media, reserved)
                async with self._monitor_db_lock:
                    if self._stopping:
                        raise asyncio.CancelledError
                    self.task_queue.check_sync_write(target_id, forwarding=True)
                    if task.grouped_id is not None:
                        self.task_queue.require_album_boundary_confirmation(task, ids)
                    if task.grouped_id is not None and not self.task_queue.observed_album_ids(task).issubset(reserved):
                        raise AlbumNotReady('准备发布期间收到新的相册成员')
                    # Set before commit: an uncertain commit must not enable a duplicate send.
                    publishing = True
                    try:
                        self.monitor_message_map().start_tdl_upload(source_id, target_id, reserved)
                    except Exception as exc:
                        raise CopyOutcomeUnknown('未能确认发送意图已落库，未启动发布；请核对数据库状态') from exc
                pairs = {}
                try:
                    with self.task_queue.sync_write(task, forwarding=True):
                        sent = await client(request)
                    pairs = receipt_pairs(sent, reserved)
                    if pairs:
                        self.task_queue.save_copy_receipts(task, pairs)
                    async with self._monitor_db_lock:
                        mappings = self.monitor_message_map()
                        mappings.remember(source_id, target_id, pairs,
                            'bot' if client is self.client else 'user', {p.id: media_key(p) for p in posts},
                            {mid: uploaded_media_key(media[mid]) for mid in pairs}, album_member=task.grouped_id is not None)
                        unknown = [mid for mid in ids if mappings.copy_state(source_id, mid, target_id)
                                   != TaskStatus.COMPLETED]
                    await self.task_queue.finish_copy(task, unknown, delivery, pairs)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise CopyOutcomeUnknown(f'{delivery.route}：发布结果须核对，不自动重发：{exc}', confirmed_pairs=pairs) from exc
                await self.task_queue.reconcile_early_edits(task, pairs)
                if unknown:
                    raise CopyOutcomeUnknown.missing_confirmations(delivery.route, unknown, pairs)
        except FLOOD_WAIT as exc:
            if publishing:
                raise  # Never requeue a publication via the preparation retry path.
            preparation_wait = exc
        finally:
            if not publishing:
                # Downloads and uploadMedia do not publish any channel posts.
                async with self._monitor_db_lock:
                    self.monitor_message_map().release_rejected(source_id, target_id, reserved)
                task.send_started = False
        if preparation_wait is not None:
            # Only now are both the rejected native send and its reservations cleared.
            # retry_later must journal a pending job with its deadline, not an in-flight send.
            task.send_started = False
            await self.defer_copy_preparation(task, preparation_wait, stage, client=client, target=target_peer)
            return
        task.status = TaskStatus.COMPLETED
        await self.report_copy_success(task, delivery, pairs)

    async def _edit_mapped_post(self, task, client, source_peer, target_peer, mapped, cloned_keys):
        cloned_key, target_key = cloned_keys
        source_msg_id = task.message_ids[0]
        source_id = task.source_chat_id
        current = await client.get_messages(source_peer, ids=source_msg_id)
        if current is None or isinstance(current, types.MessageEmpty):
            raise ValueError(f"源帖 {source_msg_id} 已删除或不可读取，未修改目标消息 {mapped}")
        if cloned_key is None:
            await self.edit_monitor_message(client, target_peer, mapped, current,
                partial(self.task_queue.sync_edit, task), verify=task.verify_edit)
        else:
            key = media_key(current)
            if key == 'text' and cloned_key != 'text':
                # Omitting media on EditMessage changes the caption, not the attachment.
                raise ValueError('源帖附件已移除；不支持将带媒体的目标帖原地改为纯文字，未修改目标帖')
            target = None
            replace_media = key != cloned_key and key != 'text'
            if task.verify_edit:
                target = await client.get_messages(target_peer, ids=mapped)
                if target is None or isinstance(target, types.MessageEmpty):
                    raise ValueError(f'无法读取目标消息 {mapped}，不能核验编辑')
                actual = media_key(target)
                if key == 'text':
                    if actual != 'text':
                        raise ValueError('目标帖仍有附件，不能仅凭文字确认编辑')
                    target_key = 'text'
                else:
                    # A lost edit may have changed the target even if the source reverted (A -> B -> A).
                    expected = target_key if key == cloned_key else None
                    if task.edit_media_intent and task.edit_media_intent[0] == key:
                        expected = task.edit_media_intent[1]
                    if expected is None:
                        raise ValueError('没有与当前源媒体对应的目标媒体指纹，无法核验编辑')
                    target_key = expected
                    replace_media = actual != expected
            with tempfile.TemporaryDirectory(prefix='monitor-edit-') as directory:
                replacement = None
                if replace_media:
                    async with self.task_queue.tdl_step(task):
                        media = await upload_batch(self.tdl, client, source_peer, target_peer, source_id, [current], directory)
                    replacement = media[source_msg_id]
                    target_key = uploaded_media_key(replacement)
                    latest = await client.get_messages(source_peer, ids=source_msg_id)
                    if latest is None or isinstance(latest, types.MessageEmpty):
                        raise ValueError('下载期间源帖已删除，未编辑目标消息')
                    if media_key(latest) != key:
                        raise errors.FileReferenceExpired(None)
                    current = latest
                # begin_send journals these keys before the edit RPC, never the file reference/access hash.
                task.edit_media_intent = [key, target_key] if target_key is not None else None
                await self.edit_monitor_message(client, target_peer, mapped, current,
                    partial(self.task_queue.sync_edit, task), verify=task.verify_edit,
                    cloned=True, replacement=replacement, target=target)
            if (key, target_key) != cloned_keys:
                task.verify_edit = True  # A DB failure after the RPC must not discard its journaled intent.
                async with self._monitor_db_lock:
                    self.monitor_message_map().update_cloned_media_keys(*task.edit_key, key, target_key)

    async def automatic_publisher_id(self):
        """Called inside tdl_step, which also serializes session replacement."""
        if self.listener_engine != 'kurigram':
            return self.tdl_monitor.account_id
        try:
            session = self.tdl_monitor.session.stat()
            identity = (session.st_dev, session.st_ino)
            if identity == self._publisher_session:
                return self._publisher_id
            command = [self.tdl.tdl_path, '--reconnect-timeout', '0', 'relay-identity']
            code, output, _ = await asyncio.wait_for(self.tdl._run_command(command), 20)
            if code:
                return None
            payload = json.loads(output)
            actor = payload.get('actor') if isinstance(payload, dict) else None
            if type(actor) is not int or actor <= 0:
                return None
        except (OSError, ValueError, TDLNotStarted):
            self._publisher_session = None
            return None
        self._publisher_session = identity
        self._publisher_id = actor
        return actor

    async def _run_automatic_tdl(self, task, command):
        # _run_command reaps the child before returning or raising. A timeout can
        # follow a successful RPC, so the caller still needs to inspect the receipt.
        try:
            code, stdout, stderr = await self.tdl._run_command(command)
            # A diagnostic may explain a missing intent, never override a receipt.
            if code and any(reason in output for output in (stdout, stderr)
                            for reason in ('relay source content is protected', 'relay album content is protected')):
                task.auto_tdl_attempt['protected'] = True
        except Exception as exc:
            if any(process.returncode is None for process in self.tdl.active_processes):
                raise CopyOutcomeUnknown('TDL 进程尚未退出，请核对目标帖') from exc
            logger.warning('TDL 命令异常退出，按投递凭据核对：任务=%s 异常=%s', task.job_id, type(exc).__name__)

    async def process_tdl_monitor_copy(self, task, delivery):
        queue = self.task_queue
        source, target = task.source_chat_id, task.target_chat_id
        whole_album = task.grouped_id is not None
        if self.tdl_queue.blocked_until > time.time():
            queue.defer_until(task, self.tdl_queue.blocked_until, forwarding=True, reason='TDL 账号限流')
            return
        if reason := queue.order_wait(task):
            queue.defer_until(task, time.time() + 2, reason=reason)
            return
        if self.listener_engine != 'kurigram' and self.tdl_monitor.account_id is None:
            queue.defer_until(task, time.time() + 5, forwarding=True, reason='TDL 监听账号尚未连接')
            return
        if active := queue.active_copy(task):
            if set(task.album_event_ids or task.message_ids).issubset(active.album_event_ids or active.message_ids):
                task.status = TaskStatus.COMPLETED
            else:
                queue.defer_until(task, time.time() + 1, reason='同一源帖已有转发任务在处理')
            return
        if whole_album:
            listener = self.automatic_listener()
            if listener is None:
                queue.defer_until(task, time.time() + 5, reason=self.automatic_listener_status())
                return
            if not listener.album_caught_up(source):
                queue.defer_until(task, time.time() + 1, reason='正在补拉源频道更新，等待确认完整相册')
                return
            client, peer = await self.monitor_album_reader(task)
            try:
                observed, posts = await queue.read_album_snapshot(task, client, peer, confirm_extra=True)
            except (AlbumNotReady, OSError) as exc:
                queue.defer_album(task, exc)
                return
            except FLOOD_WAIT as exc:
                queue.defer_until(task, time.time() + max(1, exc.seconds), reason='读取源相册时遇到 Telegram 限流')
                return
            if queue.observed_album_ids(task) != observed:
                queue.defer_album(task, AlbumNotReady('相册回读期间收到新成员'))
                return
            # Do not turn a newly discovered member into an observed one if the
            # boundary lookup fails and the queue has to persist a retry.
            boundary = None
            if {post.id for post in posts} != observed:
                boundary = queue.expanded_album_boundary(task, listener, posts)
                if boundary == 'history':
                    task.status = TaskStatus.COMPLETED
                    return
            previous_ids, previous_date = task.message_ids, task.source_date
            task.update_album(posts)
            ids = task.message_ids
            if boundary:
                task.boundary_review = boundary
                task.status = TaskStatus.UNCONFIRMED
                queue.record_copy_result(task, ids)
                return
            if ids != previous_ids or task.source_date != previous_date:
                # The second order check must see the verified first member, including
                # after a restart or a wait for the shared TDL session.
                queue.journal.save(task, 'retry_rejected' if task.rejected_route else 'pending')
            observed = set(ids)
        else:
            ids = task.message_ids
        async with queue.tdl_step(task):
            actor = await self.automatic_publisher_id()
            if actor is None:
                queue.defer_until(task, time.time() + 5, forwarding=True, reason='TDL 转发账号未就绪，等待授权或重连')
                return
            async with self._monitor_db_lock:
                if reason := queue.order_wait(task):
                    queue.defer_until(task, time.time() + 2, reason=reason)
                    return
                if whole_album and (listener is not self.automatic_listener() or not listener.album_caught_up(source)):
                    queue.defer_until(task, time.time() + 1, reason='正在补拉源频道更新，等待确认完整相册')
                    return
                queue.check_sync_write(target, forwarding=True)
                if queue.journal.boundary_review_for(source, target, ids, task.grouped_id):
                    task.status = TaskStatus.COMPLETED
                    return
                mappings = self.monitor_message_map()
                if task.rejected_route:
                    # Old Kurigram retries were explicitly rejected. Release only that request.
                    previous = dict(task.rejected_route[2])
                    mappings.release_rejected(source, target, previous)
                    task.rejected_route = task.rejected_copy = None
                    queue.journal.save(task)
                state = mappings.batch_copy_state(source, target, ids, whole_album=whole_album)
                if state != TaskStatus.PENDING:
                    task.status = state
                    return
                if whole_album and queue.observed_album_ids(task) != observed:
                    queue.defer_album(task, AlbumNotReady('相册回读期间收到新成员'))
                    return
                reserved = {mid: secrets.randbits(63) or 1 for mid in ids}
                command = relay_delivery.prepare_automatic_clone(self, task, actor, reserved)
                self.admission_alerts.bind_clone(task)
                queue.journal.save(task, 'sending')
                if not mappings.reserve(source, target, ids, whole_album=whole_album, nonces=reserved):
                    task.status = mappings.batch_copy_state(source, target, ids, whole_album=whole_album)
                    return
            try:
                with queue.sync_write(task, forwarding=True):
                    task.send_started = True
                    await self._run_automatic_tdl(task, command)
                    pairs = relay_delivery.recover_automatic_clone(self, task)
            except SyncWriteDeferred:
                async with self._monitor_db_lock:
                    self.monitor_message_map().release_rejected(source, target, reserved)
                    task.auto_tdl_attempt = None
                    task.send_started = False
                raise
            except relay_delivery.TDLRateLimited as exc:
                rate_reason = 'Telegram 限流' if exc.forwarding else '目标频道慢速模式'
                async with self._monitor_db_lock:
                    self.monitor_message_map().release_rejected(source, target, reserved)
                    task.auto_tdl_attempt = None
                    task.send_started = False
                    queue.defer_until(task, exc.ready_at, forwarding=exc.forwarding, reason=rate_reason)
                return
            except relay_delivery.ReceiptUnavailable as exc:
                task.auto_tdl_attempt['receipt_pending'] = True
                raise CopyOutcomeUnknown(str(exc)) from exc
            except (OSError, relay_delivery.Uncertain) as exc:
                raise CopyOutcomeUnknown(str(exc)) from exc
        if pairs is None:
            self._publisher_session = None
            async with self._monitor_db_lock:
                self.monitor_message_map().release_rejected(source, target, reserved)
                protected = task.auto_tdl_attempt.get('protected')
                task.auto_tdl_attempt = None
                task.send_started = False
                if protected:
                    raise ValueError('源帖已开启内容保护，未复制。请核对授权或跳过该帖。')
                if task.retries < len(COPY_RETRY_DELAYS):
                    queue.retry_later(task, COPY_RETRY_DELAYS[task.retries], reason='TDL 发布前检查未通过')
                else:
                    raise ValueError('TDL 发布前检查失败，源帖未发送')
            return
        try:
            queue.save_copy_receipts(task, pairs)
            delivery.route = pairs.route or 'TDL Clone'
            async with self._monitor_db_lock:
                self.monitor_message_map().remember(source, target, pairs, f'tdl:{pairs.actor}',
                                                    pairs.source_keys, pairs.target_keys,
                                                    album_member=whole_album)
                self.confirm_alert_delivery(task, pairs)
            await queue.finish_copy(task, [], delivery, pairs)
        except sqlite3.Error as exc:
            if queue.journal.ordered:
                raise
            raise CopyOutcomeUnknown('TDL 投递已确认，但未能保存映射', confirmed_pairs=pairs) from exc
        await queue.reconcile_early_edits(task, pairs)
        await self.report_copy_success(task, delivery, pairs)
        task.status = TaskStatus.COMPLETED

    async def process_tdl_monitor_edit(self, task, mapped, sender_role):
        queue = self.task_queue

        def recover_edit():
            # Record a live rejection before releasing the shared TDL slot.
            try:
                return relay_delivery.recover_automatic_clone(self, task)
            except relay_delivery.TDLRateLimited as exc:
                queue.save_tdl_wait(task.target_chat_id, exc, editing=True)
                raise

        try:
            if not task.auto_tdl_attempt:
                queue.check_sync_write(task.target_chat_id)
                async with queue.tdl_step(task):
                    actor = await self.automatic_publisher_id()
                    if actor is None:
                        queue.defer_until(task, time.time() + 5, forwarding=False, reason='TDL 转发账号未就绪，等待授权或重连')
                        return
                    if not sender_role or sender_role.partition(':')[2] != str(actor):
                        raise CopyOutcomeUnknown('历史目标帖由其他账号发布，需使用原账号核对编辑')
                    if task.retry_edit_binding:
                        maps = self.monitor_message_map()
                        if ([mapped, actor] != task.retry_edit_binding or maps.get(*task.edit_key) != mapped
                                or maps.sender_role(*task.edit_key) != sender_role):
                            raise CopyOutcomeUnknown('重试前目标帖映射或发送账号已变化，未编辑目标帖')
                    with queue.sync_edit(task):
                        command = relay_delivery.prepare_automatic_clone(
                            self, task, actor, dict.fromkeys(task.message_ids, 0), edit_target=mapped,
                        )
                        queue.journal.save(task, 'sending')
                        await self._run_automatic_tdl(task, command)
                        pairs = relay_delivery.recover_automatic_clone(self, task)
            elif (task.auto_tdl_attempt.get('edit_target') != mapped or not sender_role
                  or sender_role.partition(':')[2] != str(task.auto_tdl_attempt.get('actor'))):
                raise CopyOutcomeUnknown('TDL 编辑对应的目标帖已变化')
            else:
                pairs = recover_edit()
        except relay_delivery.TDLRateLimited as exc:
            task.auto_tdl_attempt = None
            task.send_started = False
            reason = 'Telegram 限流' if exc.forwarding else '目标频道慢速模式'
            queue.defer_until(task, exc.ready_at, forwarding=False, reason=reason)
            return
        except (OSError, relay_delivery.Uncertain) as exc:
            raise CopyOutcomeUnknown('TDL 原地编辑未获确认，不另发新帖') from exc
        if pairs is None:
            self._publisher_session = None
            actor = task.auto_tdl_attempt['actor']
            protected = task.auto_tdl_attempt.get('protected')
            task.auto_tdl_attempt = None
            task.send_started = False
            if not protected and task.retries < 2:
                queue.retry_later(task, 2 ** (task.retries + 1), reason='TDL 编辑前检查未通过')
                return
            reason = '源帖已开启内容保护，未编辑目标帖。' if protected else 'TDL 编辑前检查失败，未编辑目标帖。'
            # Only a missing durable send intent proves that this edit was never dispatched.
            if not task.verify_edit and not task.followup:
                task.retry_safe = True
                task.retry_edit_binding = [mapped, actor]
                task.pause_reason = reason + '修复后可重试编辑。'
                queue.journal.save(task, 'review')
                task.delivery_recorded = True
            raise ValueError(reason)
        self.save_tdl_edit_result(task, mapped, pairs)
        logger.info("已同步 TDL 频道编辑：任务=%s %s → %s/%s",
                    task.job_id, task.link, task.target_chat_id, mapped)
        self.confirm_alert_delivery(task, mapped)
        task.status = TaskStatus.COMPLETED

    def save_tdl_edit_result(self, task, mapped, pairs):
        mid = task.message_ids[0]
        if mid in pairs.source_keys:
            self.monitor_message_map().update_cloned_media_keys(
                *task.edit_key, pairs.source_keys[mid], pairs.target_keys[mid])
        if pairs.route:
            delivery = Delivery('自动编辑', pairs.route, dict(pairs), source_channel=task.source_chat_id,
                                job_id=task.job_id)
            self.forward_log.add(task.link, task.target_chat_id, True, target_message_id=mapped,
                                 delivery=delivery, operation_key=f'edit:{task.job_id}',
                                 replay=True, received_at=pairs.received_at)

    async def process_monitor_task(self, task: ForwardTask) -> None:
        source_id, target_id = task.source_chat_id, task.target_chat_id
        message_ids = task.message_ids
        original_link = task.link
        log_ids = message_ids
        kind = '自动编辑' if task.mode == 'monitor_edit' else '自动复制'
        delivery = Delivery(kind, 'TDL Clone' if self.tdl_monitor is not None else '原生复制',
                            album=task.grouped_id is not None)
        if self.console_data is not None:
            delivery.job_id = task.job_id
        mapped, album_member = None, False
        try:
            if task.mode == "monitor_edit":
                source_msg_id = message_ids[0]
                async with self._monitor_db_lock:
                    m = self.monitor_message_map()
                    mapped, album_member = m.mapped_post(*task.edit_key)
                    sender_role = m.sender_role(*task.edit_key) if mapped is not None else None
                    cloned_keys = m.cloned_media_keys(*task.edit_key) if mapped is not None else (None, None)
                    if mapped is None and task.retry_edit_binding:
                        raise CopyOutcomeUnknown('重试前目标帖映射已移除，未编辑目标帖')
                    if mapped is None and task.auto_tdl_attempt:
                        raise CopyOutcomeUnknown('目标帖映射已移除，请核对上次编辑是否生效')
                    if mapped is None and task.verify_edit:
                        raise ValueError('无法确认上次编辑是否生效，也找不到对应的目标帖')
                    if mapped is None and m.can_await_mapping(*task.edit_key):
                        self.task_queue.note_early_edit(task)
                    elif mapped is None and m.copy_state(*task.edit_key) == TaskStatus.COMPLETED:
                        raise ValueError('目标帖映射已清理，本次编辑未同步')
                if mapped is None:
                    logger.info('没有转发映射，未执行编辑：任务=%s %s → %s', task.job_id, task.link, target_id)
                    task.status = TaskStatus.COMPLETED
                    return
                # 出队后取源帖最新版本，避免较旧的编辑事件覆盖新的正文或媒体。
                if self.tdl_monitor is not None or (sender_role and sender_role.startswith('tdl:')):
                    if self.tdl_monitor is not None:
                        await self.process_tdl_monitor_edit(task, mapped, sender_role)
                        return
                    actor = sender_role[4:]
                    try:
                        async with self.task_queue.tdl_step(task):
                            with self.task_queue.sync_edit(task):
                                await relay_delivery.clone(self, task, source_id, [source_msg_id], mapped, actor)
                    except (SyncWriteDeferred, *COPY_WAIT):
                        raise
                    except Exception as exc:
                        raise CopyOutcomeUnknown('TDL 原地编辑未获确认，不另发新帖') from exc
                else:
                    role, _, actor = (sender_role or '').partition(':')
                    exact = self.console_data is not None and role in ('bot', 'user')
                    client, source_peer, target_peer = await self.monitor_route(task, role or None, exact=exact)
                    if actor and str(getattr(client, 'account_id', None)) != actor:
                        raise ValueError('目标帖由另一 Kurigram 账号发布，请恢复原账号后同步。')
                    try:
                        await self._edit_mapped_post(task, client, source_peer, target_peer, mapped, cloned_keys)
                    except (errors.ChatWriteForbidden, errors.ChatAdminRequired,
                            errors.MessageAuthorRequired):
                        if (exact or not task.send_started or task.refused_role is not None
                                or not self.is_user_monitor_active()):
                            raise
                        task.refused_role = 'bot' if client is self.client else 'user'
                        task.send_started = False
                        self.task_queue.journal.save(task)
                        client, source_peer, target_peer = await self.monitor_route(task, sender_role)
                        await self._edit_mapped_post(task, client, source_peer, target_peer, mapped, cloned_keys)
                logger.info("已同步频道编辑：任务=%s %s -> %s/%s", task.job_id, task.link, target_id, mapped)
                self.confirm_alert_delivery(task, mapped)
            else:
                if self.monitor_message_map().dismissed_copy(source_id, target_id, message_ids, task.grouped_id):
                    task.status = TaskStatus.COMPLETED
                    return
                if self.tdl_monitor is not None:
                    await self.process_tdl_monitor_copy(task, delivery)
                    return
                rejected = task.rejected_copy
                if rejected is None and task.rejected_route:
                    try:
                        rejected = task.rejected_copy = await self.restore_rejected_copy(task)
                    except COPY_WAIT as exc:
                        if task.retries >= 2:
                            raise CopyOutcomeUnknown('原转发账号仍被限流，请核对队列。') from exc
                        self.task_queue.retry_later(task, max(1, exc.seconds), reason='Telegram 限流')
                        return
                    except (TimeoutError, asyncio.TimeoutError, OSError, *SERVER_ERRORS):
                        self.task_queue.defer_until(task, time.time() + MONITOR_ALBUM_RECHECK, forwarding=True,
                                                    reason='暂时无法重新读取转发频道')
                        return
                whole_album = task.grouped_id is not None
                if rejected is None:
                    active_copy = self.task_queue.active_copy(task)
                    if active_copy:
                        members = set(task.album_event_ids or message_ids)
                        if members.issubset(active_copy.album_event_ids or active_copy.message_ids):
                            task.status = TaskStatus.COMPLETED  # The active job owns these deliveries.
                        else:
                            self.task_queue.defer_until(task, time.time() + 1, reason='同一源帖已有转发任务在处理')
                        return
                    async with self._monitor_db_lock:
                        if self.task_queue.journal.boundary_review_for(source_id, target_id, message_ids, task.grouped_id):
                            task.status = TaskStatus.COMPLETED  # The review owns the decision to publish.
                            return
                        mappings = self.monitor_message_map()
                        state = mappings.batch_copy_state(source_id, target_id, message_ids, whole_album=whole_album)
                        if state != TaskStatus.PENDING:
                            if (whole_album and state == TaskStatus.UNCONFIRMED
                                    and self.task_queue.journal.boundary_approved(source_id, target_id, message_ids)
                                    and self.task_queue.journal.scheduled_album_delivery(task)):
                                # The existing delivery can now use all approved members.
                                state = TaskStatus.COMPLETED
                            task.status = state
                            return
                    self.task_queue.check_sync_write(target_id, forwarding=True)
                    client = target_peer = None
                    try:
                        client, source_peer, target_peer = await self.monitor_route(task)
                        if task.grouped_id is not None:
                            role = 'bot' if client is self.client else 'user'
                            ready_at = self._album_read_ready_at.get(role, 0)
                            if ready_at > time.time():
                                self.task_queue.defer_until(task, ready_at, reason='读取源相册时遇到 Telegram 限流')
                                return
                            try:
                                observed, posts = await self.task_queue.read_album_snapshot(
                                    task, client, source_peer, confirm_extra=task.retries >= 2,
                                )
                            except FLOOD_WAIT as exc:
                                # Other albums on this account use the same source-read RPC.
                                self._album_read_ready_at[role] = time.time() + max(1, exc.seconds)
                                raise
                            snapshot = [post.id for post in posts]
                    except AlbumNotReady as exc:
                        self.task_queue.defer_album(task, exc)
                        return
                    except FLOOD_WAIT as exc:
                        if whole_album and task.retries >= 2:
                            self.task_queue.defer_until(task, time.time() + max(1, exc.seconds),
                                                        reason='读取源相册时遇到 Telegram 限流')
                            return
                        await self.defer_copy_preparation(task, exc, '自动复制读取频道或源帖时',
                                                          client=client, target=target_peer)
                        return
                    except (ConnectionError, TimeoutError, asyncio.TimeoutError, socket.gaierror, MonitorPeerMissing,
                            *SERVER_ERRORS) as exc:
                        if whole_album and task.retries >= 2:
                            self.task_queue.defer_album(task, exc)
                            return
                        if isinstance(exc, MonitorPeerMissing):
                            raise  # Preserve wait_peer handling for single posts.
                        if task.retries >= 2:
                            raise
                        delay = 2 ** (task.retries + 1)
                        self.task_queue.retry_later(task, delay, reason='暂时无法读取频道或源帖')
                        logger.warning("发送前解析频道失败（%s），%s 秒后重试：%s", type(exc).__name__, delay, task.link)
                        return
                    async with self._monitor_db_lock:
                        self.task_queue.check_sync_write(target_id, forwarding=True)
                        mappings = self.monitor_message_map()
                        checked_ids = snapshot if whole_album else message_ids
                        if self.task_queue.journal.boundary_review_for(source_id, target_id, checked_ids, task.grouped_id):
                            task.status = TaskStatus.COMPLETED
                            return
                        if whole_album:
                            # A new member can be admitted during the source RPC or while acquiring the map lock.
                            if self.task_queue.observed_album_ids(task) != observed:
                                self.task_queue.defer_album(task, AlbumNotReady('回读期间相册成员记录已变化'))
                                return
                            task.album_event_ids = snapshot
                            task.message_ids = message_ids = snapshot
                            task.link = f'https://t.me/c/{source_id}/{message_ids[0]}'
                        # Journal first for crash recovery; a rolled-back reservation has not sent any RPC.
                        self.task_queue.journal.save(task, 'sending')
                        reserved = mappings.reserve(source_id, target_id, message_ids, whole_album=whole_album)
                        if not reserved:
                            task.status = mappings.batch_copy_state(source_id, target_id, message_ids, whole_album=whole_album)
                            return
                    task.send_started = True
                    request = functions.messages.ForwardMessages(
                        from_peer=source_peer, id=list(reserved), random_id=list(reserved.values()),
                        to_peer=target_peer, drop_author=True,
                    )
                else:
                    client, request = rejected.client, rejected.request
                    self.task_queue.check_sync_write(target_id, forwarding=True)
                    if not client.is_connected():
                        # Prior call was explicitly rejected and no retry has gone out.
                        await self.release_rejected_request(task, request)
                        task.rejected_copy = None
                        raise ConnectionError("限流重试取消：原发送账号已断开，未换号重发")
                    task.send_started = False  # The previous request was explicitly rejected.
                    if whole_album:
                        try:
                            self.task_queue.require_album_boundary_confirmation(task, request.id)
                            observed, posts = await self.task_queue.read_album_snapshot(
                                task, client, request.from_peer, confirm_extra=True,
                            )
                        except FLOOD_WAIT as exc:
                            self.task_queue.defer_until(task, time.time() + max(1, exc.seconds), forwarding=True,
                                                        reason='读取源相册时遇到 Telegram 限流')
                            return
                        except (AlbumNotReady, ConnectionError, TimeoutError, socket.gaierror, *SERVER_ERRORS):
                            self.task_queue.defer_until(task, time.time() + MONITOR_ALBUM_RECHECK, forwarding=True,
                                                        reason='尚未确认源相册的完整成员')
                            return
                        async with self._monitor_db_lock:
                            self.task_queue.check_sync_write(target_id, forwarding=True)
                            ids = [post.id for post in posts]
                            try:
                                self.task_queue.require_album_boundary_confirmation(task, ids)
                            except AlbumNotReady:
                                self.task_queue.defer_until(task, time.time() + MONITOR_ALBUM_RECHECK, forwarding=True,
                                                            reason='等待确认源相册边界')
                                return
                            if self.task_queue.observed_album_ids(task) != observed:
                                self.task_queue.defer_until(task, time.time() + MONITOR_ALBUM_WAIT, forwarding=True,
                                                            reason='源相册有新成员，等待重新核对')
                                return
                            if ids != list(request.id):
                                mappings = self.monitor_message_map()
                                previous = dict(zip(request.id, request.random_id))
                                if not mappings.owns_rejected_copy(source_id, target_id, previous):
                                    raise CopyOutcomeUnknown('原相册的发送记录已变化，请核对目标频道。')
                                self.task_queue.requeue_expanded_album(task, ids, client, mappings, previous)
                                return
                            self.task_queue.begin_send(task)
                    else:
                        self.task_queue.begin_send(task)  # Transition retry_rejected before another RPC starts.
                reserved = dict(zip(request.id, request.random_id))
                log_ids = list(reserved)
                task.rejected_copy = None  # From this point cancellation does NOT release any intent.
                task.rejected_route = None
                try:
                    with self.task_queue.sync_write(task, forwarding=True):
                        sent = await client(request)
                except COPY_WAIT as exc:
                    if await self.defer_flooded_copy(task, exc, RejectedCopy(client, request)):
                        return
                    await self.release_rejected_request(task, request)
                    raise
                except errors.ChatForwardsRestricted:
                    if MONITOR_TDL_FALLBACK:
                        try:
                            await self.clone_restricted_posts(task, reserved, client, request.from_peer, request.to_peer, delivery)
                        except AlbumNotReady as exc:
                            # Native RPC was rejected and the fallback released its unpublished reservations.
                            task.send_started = False
                            self.task_queue.defer_album(task, exc)
                        return
                    await self.release_rejected_request(task, request)
                    raise
                except (errors.ChatWriteForbidden,
                        errors.ChatAdminRequired, errors.ChannelPrivate):
                    await self.release_rejected_request(task, request)
                    if self.is_user_monitor_active() and task.refused_role is None and rejected is None:
                        # Explicit permission denial: nothing was delivered. Re-resolve both peers on
                        # the other account. Never do this for a restricted post or an uncertain send.
                        task.refused_role = 'bot' if client is self.client else 'user'
                        task.send_started = False
                        self.task_queue.retry_later(task, 0, reason='当前账号无发送权限，准备切换账号')
                        return
                    raise
                except DEFINITELY_REJECTED:
                    await self.release_rejected_request(task, request)
                    raise
                except Exception as exc:
                    raise CopyOutcomeUnknown(f"发送未获确认（{type(exc).__name__}），请核对源消息 {list(reserved)}") from exc
                # Telegram 回传 random_id 到目标消息 ID 的映射；不能按相册顺序或频道最后一帖猜测。
                try:
                    pairs = receipt_pairs(sent, reserved, allow_short=False)
                except ValueError as exc:
                    raise CopyOutcomeUnknown(f'无法确认目标消息 ID，未建立编辑映射：{exc}') from exc
                try:
                    if pairs:
                        self.task_queue.save_copy_receipts(task, pairs)
                    async with self._monitor_db_lock:
                        mappings = self.monitor_message_map()
                        mappings.remember(source_id, target_id, pairs, self.monitor_publisher(client),
                                          album_member=whole_album)
                        unknown = [mid for mid in message_ids
                                   if mappings.copy_state(source_id, mid, target_id) != TaskStatus.COMPLETED]
                except sqlite3.Error as exc:
                    raise CopyOutcomeUnknown('目标 ID 未能持久化，请核对后处理', confirmed_pairs=pairs) from exc
                try:
                    await self.task_queue.finish_copy(task, unknown, delivery, pairs)
                except sqlite3.Error as exc:
                    raise CopyOutcomeUnknown('队列状态未能更新，将按已保存的消息映射逐条核对', confirmed_pairs=pairs) from exc
                await self.task_queue.reconcile_early_edits(task, pairs)
                if unknown:
                    raise CopyOutcomeUnknown.missing_confirmations(delivery.route, unknown, pairs)
                logger.info("已复制频道帖子并记录映射：%s -> %s, ids=%s", task.link, target_id, pairs)
                await self.report_copy_success(task, delivery, pairs)
            task.status = TaskStatus.COMPLETED
        except SyncWriteDeferred as exc:
            self.task_queue.defer_until(task, exc.ready_at if exc.forwarding is None else 0,
                                        forwarding=exc.forwarding)
        except MonitorPeerMissing as exc:
            # No send RPC was made. Preserve admission and its original target through a cold cache.
            if task.retries < 2:
                self.task_queue.retry_later(task, 2 ** (task.retries + 1), reason='频道信息尚未就绪')
            else:
                task.status = TaskStatus.PENDING
                self.task_queue.journal.save(task, 'wait_peer')
                self.task_queue._peer_wait[task.job_id] = task
                await self.report_monitor_status(f'⏳ 频道实体尚未就绪，任务已保留\n{self.monitor_context(task, mapped, album_member=album_member)}\n{exc}', failed=True)
        except CopyOutcomeUnknown as exc:
            task.status = TaskStatus.UNCONFIRMED
            task.error_msg = str(exc)
            if task.mode == 'monitor_edit':
                # A newer edit can arrive, or the process can stop, while notifying the admin.
                task.pause_reason = str(exc)
                self.task_queue.journal.save(task, 'review')
                task.delivery_recorded = True
            logger.error("%s待核对：%s -> %s: %s", kind, task.link, target_id, exc)
            delivery.members = dict.fromkeys(log_ids, UNKNOWN) | exc.confirmed_pairs
            self.forward_log.add(original_link, target_id, False, UnconfirmedReceipt(str(exc)),
                                 delivery=delivery)
            if task.mode == 'monitor_copy':
                task.pause_reason = '发送结果不明，请先核对目标频道'
            notice = f"⚠️ {kind}结果待核对\n{self.monitor_context(task, mapped, album_member=album_member)}\n{exc}"
            if exc.confirmed_pairs:
                confirmed = (f'源消息 {mid}：\n{target_post_ref(target_id, dest, album_member=task.grouped_id is not None)}'
                             for mid, dest in exc.confirmed_pairs.items())
                notice += '\n已确认的成员：\n' + '\n'.join(confirmed)
            await self.report_monitor_status(notice, failed=True)
        except Exception as exc:
            if self.task_queue.journal.ordered and task.auto_tdl_attempt and isinstance(exc, sqlite3.Error):
                raise
            if (self.task_queue.journal.ordered and task.mode == 'monitor_copy'
                    and not task.send_started and not task.auto_tdl_attempt
                    and isinstance(exc, (OSError, *SERVER_ERRORS)) and task.retries < len(COPY_RETRY_DELAYS)):
                self.task_queue.retry_later(task, COPY_RETRY_DELAYS[task.retries], reason='发送前连接异常')
                return
            if not task.send_started and sqlite_is_busy(exc):
                if task.store_retries < 2:
                    self.task_queue.retry_later(task, 2 ** (task.store_retries + 1), store=True)
                    logger.warning('映射库忙，发送前退避重试：%s', task.link)
                else:
                    task.ready_at = task.retry_ready_at = 0
                    self.task_queue.journal.save(task, 'wait_store')
                    task.status = TaskStatus.PENDING
                    self.task_queue._store_wait[task.job_id] = task
                    recovery = '解锁后重启可恢复'
                    if self.task_queue.journal.ordered and task.mode == 'monitor_copy':
                        recovery = '解锁后自动核对'
                    await self.report_monitor_status(f'⏳ 映射库仍被锁定，本次未发送。任务已保留，{recovery}。\n{self.monitor_context(task)}', failed=True)
                return
            # 编辑重试重新读取映射、最新正文和媒体引用，不执行复制请求。
            if task.mode == "monitor_edit" and task.retries < 2:
                delay = None
                if isinstance(exc, COPY_WAIT):
                    delay = max(1, exc.seconds)
                    reason = 'Telegram 限流'
                elif isinstance(exc, (ConnectionError, TimeoutError, asyncio.TimeoutError,
                                      *SERVER_ERRORS,
                                      errors.FileReferenceExpired, errors.FileReferenceInvalid)):
                    delay = 2 ** (task.retries + 1)
                    reason = '编辑请求暂时失败，等待重新读取源帖'
                if delay is not None:
                    if task.send_started:
                        # Only an existing mapped post can be edited. For ambiguous responses,
                        # compare it to the fresh source before another edit, including after restart.
                        task.verify_edit = task.verify_edit or not isinstance(exc, (*COPY_WAIT,
                            errors.FileReferenceExpired, errors.FileReferenceInvalid))
                        task.send_started = False
                    task.retries += 1
                    self.task_queue.defer_until(task, time.time() + delay, forwarding=False, reason=reason)
                    logger.warning("频道编辑 %s 秒后重试（%s/2）：任务=%s %s", delay, task.retries, task.job_id, task.link)
                    return
            task.error_msg = str(exc)
            # A failed verification does not resolve an earlier edit's lost receipt. Likewise
            # a failed post-reservation DB write can leave a durable intent without a mapping.
            ambiguous_rpc = isinstance(exc, (ConnectionError, TimeoutError, asyncio.TimeoutError,
                                             *SERVER_ERRORS))
            uncertain_edit = task.mode == 'monitor_edit' and (task.verify_edit or (task.send_started and ambiguous_rpc))
            uncertain_copy = False
            if task.mode == 'monitor_copy' and task.send_started and isinstance(exc, (sqlite3.Error, OSError)):
                # A failed release can leave an unresolved intent. If the DB is locked, fail closed.
                uncertain_copy = sqlite_is_busy(exc) or any(
                    self.monitor_message_map().copy_state(source_id, mid, target_id) == TaskStatus.UNCONFIRMED
                    for mid in message_ids)
            task.status = TaskStatus.UNCONFIRMED if uncertain_edit or uncertain_copy else TaskStatus.FAILED
            if task.status == TaskStatus.UNCONFIRMED:
                task.error_msg = UnconfirmedReceipt(f'结果待核对，不自动重发：{exc}')
            logger.error("频道同步失败（%s）：任务=%s %s -> %s: %s",
                         task.mode, task.job_id, task.link, target_id, exc, exc_info=True)
            if task.mode == "monitor_copy":
                delivery.members = dict.fromkeys(log_ids, UNKNOWN if uncertain_copy else FAILED)
                self.forward_log.add(original_link, target_id, False, task.error_msg, delivery=delivery)
                notice = f"⚠️ 自动复制\n{self.monitor_context(task)}\n{task.error_msg}"
                if self.task_queue.journal.ordered:
                    task.retry_safe = not task.send_started and not task.auto_tdl_attempt and not task.copy_receipts
                    task.pause_reason = ('发布前检查失败，请检查源帖、权限和账号' if task.retry_safe
                                         else '投递结果需核对，不能直接重试')
                    task.status = TaskStatus.UNCONFIRMED
                    notice += f'\n该目标频道已暂停，请在 /queue 中处理任务 #{task.job_id}。'
                await self.report_monitor_status(notice, failed=True)
            else:
                if uncertain_edit:
                    self.task_queue.journal.save(task, 'review')
                    task.delivery_recorded = True
                await self.report_monitor_status(f"⚠️ 频道编辑\n{self.monitor_context(task, mapped, album_member=album_member)}\n{task.error_msg}", failed=True)

    def prepare_user_monitor(self, *, saved_credentials=...):
        if not USER_MONITOR_ENABLED:
            logger.info('[启动/用户监听] USER_MONITOR_ENABLED 已关闭')
            return
        saved = self.console_data / 'accounts' / 'kurigram.json' if self.console_data else None
        api_id, api_hash = API_ID, API_HASH
        if saved_credentials is ...:
            saved_credentials = accounts.read_kurigram_credentials(saved) if saved and saved.is_file() else None
        if saved_credentials is not None:
            api_id, api_hash, session = saved_credentials
        elif USER_SESSION_STRING and not USER_SESSION_STRING.startswith("填入"):
            logger.info('[启动/用户监听] 使用字符串会话；正在验证登录状态')
            session = USER_SESSION_STRING
        elif USER_SESSION_FILE:
            logger.info('[启动/用户监听] 使用文件会话；正在验证登录状态')
            session = None
        else:
            logger.info('[启动/用户监听] 未配置用户会话')
            return
        name, workdir = 'relay-user', None
        if session is None:
            session_file = Path(USER_SESSION_FILE).resolve(strict=True)
            if session_file.suffix != '.session':
                raise ValueError('Kurigram 会话文件必须使用 .session 后缀')
            name, workdir = session_file.stem, session_file.parent
        client = RelayClient(name, api_id, api_hash, session_string=session, workdir=workdir)

        @client.on(EventKind.NEW_MESSAGE)
        async def user_monitor_handler(event):
            try:
                if self.tdl_monitor is not None and client is not self.automatic_listener():
                    return
                if event.client is self.user_client and self.is_user_monitor_active():
                    return await self.enqueue_monitor_post(event, [event.message], album_member=event.message.grouped_id is not None)
            except Exception as e:
                logger.error(f"用户账号监听消息处理异常: {e}", exc_info=True)
                return False

        self.register_monitor_events(client)
        return client

    async def start_user_monitor(self) -> None:
        try:
            client = self.prepare_user_monitor()
        except Exception as exc:
            logger.warning("用户 session 初始化失败（%s）", type(exc).__name__)
            await self.notify_admins("⚠️ 用户 session 无效或无法读取，请检查 Kurigram 用户会话。")
            return
        if client is None:
            if self.listener_engine == 'kurigram':
                await self.notify_admins('⚠️ 自动监听尚未启动。请启用并登录 Kurigram 用户会话，或在自动同步设置中切换到 TDL 监听。')
            return
        self.user_client = client
        retry_after = await self._connect_user_monitor(client, initial=True)
        if self.user_monitor_running or retry_after is not None:
            self._user_monitor_watch = asyncio.create_task(self._watch_user_monitor(client, retry_after))

    @staticmethod
    async def user_monitor_identity(client):
        authorized = await client.connect()
        return await client.get_me() if authorized is not False else None

    async def _connect_user_monitor(self, client, *, initial: bool) -> Optional[int]:
        """Verify identity before selecting this listener; return a delay only for retryable failures."""
        retry_after = None
        try:
            me = await self.user_monitor_identity(client)
            if me is not None and me.is_bot:
                logger.warning('用户监听会话属于 Bot，未作为用户账号启用')
                await self.notify_admins('⚠️ 用户监听会话属于 Bot，请使用用户账号重新生成。')
            elif me is not None:
                self.user_monitor_running = True
                client.resume_channel_updates()
                logger.info("Kurigram 用户会话已授权并连接")
                if not initial:
                    await self.notify_admins("✅ Kurigram 用户会话已恢复。")
                return None
            else:
                logger.warning('用户会话未授权或已失效')
                await self.notify_admins("⚠️ Kurigram 用户会话未授权或已失效，请重新登录。")
        except (ConnectionError, TimeoutError, asyncio.TimeoutError, socket.gaierror, *SERVER_ERRORS, *FLOOD_WAIT) as exc:
            retry_after = max(USER_MONITOR_RETRY_SECONDS, (getattr(exc, 'seconds', None) or 0))
            logger.warning("用户监听连接暂时失败（%s），%d 秒后重试", type(exc).__name__, retry_after)
            if initial:
                await self.notify_admins("⚠️ Kurigram 用户会话暂时无法连接，将自动重试。")
        except Exception as exc:
            logger.error("用户账号监听连接失败（%s）", type(exc).__name__)
            await self.notify_admins("⚠️ Kurigram 用户会话连接失败，请检查 session 并重启。")
        await self._disconnect_user_monitor(client)
        return retry_after

    async def _disconnect_user_monitor(self, client) -> None:
        try:
            await client.disconnect()
        except Exception as exc:
            logger.warning("断开用户监听客户端时出错：%s", type(exc).__name__)

    async def _watch_user_monitor(self, client, retry_after: Optional[int] = None) -> None:
        delay = USER_MONITOR_RETRY_SECONDS
        while True:
            if self.user_monitor_running:
                try:
                    await client.disconnected
                except Exception as exc:
                    logger.warning("用户监听连接终止：%s", type(exc).__name__)
                self.user_monitor_running = False
                await self.notify_admins("⚠️ Kurigram 用户会话已断开，将自动重试。")
                await self._disconnect_user_monitor(client)
                delay = USER_MONITOR_RETRY_SECONDS
            elif retry_after is None:
                return  # Invalid session or configuration; do not keep trying credentials.
            await asyncio.sleep(max(delay, retry_after or 0))
            retry_after = await self._connect_user_monitor(client, initial=False)
            delay = min(delay * 2, 300)

    # ── Core forward logic ──────────────────────────────────────

    async def do_forward(self, event) -> None:
        epoch = self.task_queue.admission_epoch
        target_id = self.target_chat_id
        gid = getattr(event.message, 'grouped_id', None)
        key = (event.chat_id, gid) if gid is not None else None
        link = await self.resolve_link(event)
        if key is not None and (key in self._pending_albums or key in self._album_processed):
            return  # Don't create a second status while the first submitter awaits Telegram.

        if target_id is None:
            problem = "❌ 未配置目标频道ID，请管理员使用 /forwardto 设置"
        elif not link:
            problem = "❌ 无法确认原帖，请直接发送原帖的 https://t.me/... 消息链接"
        elif any(kw in link.lower() for kw in EXCLUDE_KEYWORDS):
            problem = f"❌ 链接包含排除关键词，已跳过: {link}"
        else:
            problem = None
        if problem:
            self.schedule_status_delete(await send_status(event, problem), failed=True)
            return  # A later album member may carry usable source metadata.

        if key is not None:
            self._pending_albums.add(key)
        try:
            status_msg = await send_status(event, "⏳ 正在加入转发队列...")
            status_chat_id = getattr(status_msg, 'chat_id', event.chat_id)
            if status_msg is not None:
                self.remember_forward_status(status_chat_id, status_msg.id)
            position = await self.task_queue.add_task(
                event, link, getattr(status_msg, 'id', None), status_chat_id, gid,
                status_client=getattr(status_msg, 'client', None) or self.client, target_chat_id=target_id,
                admission_epoch=epoch,
            )
            if position is None:
                reason = self.task_queue.admission_error(admission_epoch=epoch)
                await edit_status(status_msg, reason)
                self.schedule_status_delete(status_msg, failed=True)
                return
            if key is not None:
                self._album_processed[key] = None
                if len(self._album_processed) > MANUAL_ALBUM_CACHE_SIZE:
                    self._album_processed.pop(next(iter(self._album_processed)))
        finally:
            if key is not None:
                self._pending_albums.discard(key)
        await edit_status(status_msg,
            f"⏳ 已加入转发队列（手动提交）\n"
            f"队列位置: {position}\n"
            + self.transfer_context(link, target_id)
        )

    # ── Admin commands ──────────────────────────────────────────

    async def command_is_for_me(self, username: Optional[str]) -> bool:
        if not username:
            return True
        if self._bot_username is None:
            me = await self.client.get_me()
            self._bot_username = (getattr(me, 'username', None) or '').lower() or None
        return username.lower() == self._bot_username

    async def show_admin_page(self, event, *, guide=False):
        if event.chat_id == event.sender_id and event.sender_id in ADMIN_IDS:
            try:
                await self.admin_panel.open(event.sender_id, event.respond, guide=guide, fresh_home=not guide)
            except Exception:
                logger.exception('无法打开管理员面板')
                await event.respond('暂时无法打开管理面板，请稍后发送 /start 重试。',
                                    buttons=return_panel_buttons(), link_preview=False)
        else:  # /start and /help in groups retain plain text; never attach management buttons.
            await event.respond(HELP_MESSAGE_ADMIN if guide else START_MESSAGE_ADMIN, link_preview=False)

    async def handle_admin_command(self, event, *, command: Optional[str] = None) -> bool:
        if event.sender_id not in ADMIN_IDS:
            return False

        raw = event.message.text or ""
        parts = raw.split()
        if not parts:
            return False
        parts[0] = command or parts[0].lower()

        private = getattr(event, 'chat_id', None) == event.sender_id

        async def respond(text, **kwargs):
            if parts[0] in ('/channelname', '/showto', '/forwardto', '/monitor', '/resync', '/syncpace'):
                kwargs.update(parse_mode=None, link_preview=False)
            if private:
                kwargs['buttons'] = return_panel_buttons()
            message = await event.respond(text, **kwargs)
            self.schedule_command_delete(message)
            return message

        try:
            if parts[0] == '/help':
                await self.show_admin_page(event, guide=True)
                return True
            if parts[0] == '/download':
                if not self._stopping:
                    await self.admin_panel.download_command(event, parts[1:])
                return True
            if parts == ['/queue'] and private:
                if not self._stopping:
                    await self.admin_panel.open(event.sender_id, event.respond, queue=True)
                return True
            return await self.run_admin_action(event, parts, respond)
        except Exception:
            if not private:
                raise
            logger.exception('管理员指令未能完成')
            await respond('⚠️ 暂时无法确认操作结果，请返回面板核对当前状态。')
            return True

    async def run_admin_action(self, event, parts, respond, *, panel_feedback=False, review_panel=None) -> bool:
        """Shared authorization and execution for typed commands and private panel actions."""
        if self._stopping or event.sender_id not in ADMIN_IDS:
            return False
        command = parts[0]
        if command == '/syncpace':
            if getattr(event, 'chat_id', None) != event.sender_id:
                await respond('请在与 Bot 的私聊中打开自动同步设置。')
                return True
            if len(parts) == 1:
                await self.admin_panel.open(event.sender_id, event.respond, sync_pacing=True)
            elif len(parts) == 3:
                target = 0 if parts[1].lower() == 'edit' else numeric_channel(parts[1])
                try:
                    self.set_sync_pacing(target, parse_sync_pacing_seconds(parts[2]))
                except ValueError as exc:
                    await respond(str(exc))
                else:
                    await respond(sync_pacing_label(target) + '已保存')
            else:
                await respond(SYNC_PACING_HELP)
            return True
        if command == '/monitor' and len(parts) > 1 and self.strict_pairs:
            await respond('已启用严格一对一，请在「频道配对」管理监听源。')
            return True
        if command in ('/restart', '/tdlstop') and len(parts) != 1:
            await respond(f"❌ {command} 不接受其他参数，未执行")
            return True

        if command == '/restart':
            try:
                await asyncio.wait_for(respond("🔄 正在重启机器人..."), STATUS_RPC_TIMEOUT)
            except Exception as exc:
                logger.warning('无法发送重启提示（%s），仍将重启', type(exc).__name__)
            await self._restart()
            return True

        slot = None
        if (command == '/forwardto' and len(parts) == 2) or (command == '/channelname' and len(parts) >= 3):
            slot = 1
        elif command == '/monitor' and len(parts) >= 3 and parts[1].lower() in ('add', 'del', 'delete', 'remove'):
            slot = 2
        if slot is not None:
            args = list(parts)
            try:
                cid, title = await self.resolve_channel(parts[slot])
                args[slot] = str(cid)
            except ValueError as exc:
                await respond(f'❌ {exc}')
                return True
            if title:
                text = f'已识别频道，未验证读写权限，尚未修改设置：\n{title}（{cid}）\n确认后发送：\n' + ' '.join(args)
                if len(text.encode('utf-16-le')) > 8000:
                    text = '输入太长，无法完整确认。请缩短内容后重试。'
                await respond(text)
                return True
            parts = args

        if command == '/channelname':
            cid = parse_chat_id(parts[1]) if len(parts) >= 2 else None
            if cid is None or len(parts) < 3:
                await respond('用法：/channelname <已配置的频道 ID> <备注>；用 - 清除备注。')
                return True
            name = ' '.join(parts[2:])
            try:
                self.update_channels(names={cid: '' if name == '-' else name})
            except ValueError as exc:
                await respond(str(exc))
            else:
                await respond(f'✅ 频道备注已更新：{self.channel_label(cid)}')
            return True

        if command == '/forwardto':
            if len(parts) != 2:
                await respond(
                    "❌ 请指定且只指定一个目标频道 ID\n\n"
                    "用法：/forwardto <频道ID>\n"
                    "示例：/forwardto 1234567890\n\n"
                    "说明：可使用数字频道 ID、@用户名或 t.me 频道／原帖链接；机器人和 tdl 账号需要具备发帖权限。"
                )
                return True
            new_id = parse_chat_id(parts[1])
            if not new_id:
                await respond(
                    "❌ 频道 ID 格式无效\n\n"
                    "请输入频道裸 ID 或 Telegram 标记后的频道 ID，例如：\n"
                    "/forwardto 1234567890"
                )
                return True
            try:
                self.update_channels(target=new_id)
            except ValueError as exc:
                await respond(f'❌ {exc}')
                return True
            await respond(
                f"✅ 目标频道已更新\n"
                f"当前目标频道：{self.channel_label(self.target_chat_id)}\n\n"
                "之后收到的有效消息会转发到该频道。"
            )
            return True

        if command == '/resync':
            epoch = self.task_queue.admission_epoch
            source_id = mid = None
            if len(parts) in (2, 3):
                try:
                    ref = parse_reference(parts[1])
                    if len(parts) == 2:
                        mid = ref.post
                    elif ref.post is None and re.fullmatch(r'[0-9]{1,10}', parts[2]):
                        mid = int(parts[2])
                    if mid:
                        source_id, _ = await self.resolve_channel(parts[1])
                except ValueError as exc:
                    await respond(f'❌ {exc}')
                    return True
            if not source_id or source_id > MAX_CHANNEL_ID or mid is None or not 1 <= mid < 2**31:
                await respond("❌ 用法：/resync https://t.me/c/1234567890/42\n"
                              "或 /resync <源频道> <源消息ID>。请使用源频道原帖链接，不要使用评论或话题链接。")
                return True
            target_id = self.automatic_target(source_id)
            if not self.has_monitor_chat_id(source_id) or not target_id or target_id == source_id:
                await respond("❌ 请检查监听源频道与当前目标频道设置")
                return True
            async with self._monitor_db_lock:
                if self._stopping:
                    mapped, album_member = None, False
                    review = None
                else:
                    mapped, album_member = self.monitor_message_map().mapped_post(source_id, mid, target_id)
                    review = self.task_queue.journal.copy_review_for(source_id, mid, target_id)
            if self._stopping:
                await respond("⏹️ 服务正在停止，未加入同步队列")
            elif review is not None:
                if review_panel:
                    await review_panel(review)
                elif getattr(event, 'chat_id', None) == event.sender_id:
                    await self.admin_panel.open(event.sender_id, event.respond, review=review)
                else:
                    await respond(f'任务 #{review} 待核对。请在 Bot 私聊打开「任务队列 → 待核对」。')
            elif mapped is None:
                await respond("ℹ️ 当前目标没有转发映射，未修改或补发任何消息")
            elif await self.task_queue.enqueue_edit(event, source_id, mid, target_id, admission_epoch=epoch) is None:
                await respond(self.task_queue.admission_error('未加入同步队列', admission_epoch=epoch))
            else:
                await respond(
                    "⏳ 任务已入队，尚未完成同步。\n"
                    + self.transfer_context(post_url(source_id, mid), target_id, source=source_id)
                    + f"\n🔗 查看目标帖：\n{target_post_ref(target_id, mapped, album_member=album_member)}",
                    link_preview=False, **({"receipt_kind": "sync"} if panel_feedback else {}),
                )
            return True

        if command == '/showto':
            if self.target_chat_id is None:
                await respond(
                    "ℹ️ 尚未设置目标频道\n\n"
                    "请使用以下命令设置：\n"
                    "/forwardto 1234567890"
                )
            else:
                await respond(
                    f"🎯 当前目标频道：{self.channel_label(self.target_chat_id)}\n\n"
                    + ("手动转发和批量转发使用此频道，自动复制使用频道配对。" if self.strict_pairs
                       else "所有新加入队列的任务都会转发到该频道。")
                )
            return True

        if command == '/tdlstop':
            current_stopped, cleared = await self.task_queue.stop_tdl_tasks()
            await respond(
                f"⏹️ 已执行全局停止\n当前 TDL 任务已停止：{'是' if current_stopped else '否'}\n"
                f"清空等待任务数：{cleared}\n待核对记录不受影响，请用 /queue done 处理。"
                + ("\n若中断时已开始发送，请通过 /queue 核对投递结果。" if current_stopped else "")
            )
            return True

        if command == '/monitor':
            if len(parts) == 1:
                await respond(self.format_monitor_chat_ids())
                return True

            action = parts[1].lower()
            if action in ('add', 'del', 'delete', 'remove'):
                if len(parts) != 3:
                    await respond(
                        "❌ 请指定且只指定一个频道 ID\n\n"
                        "用法：\n"
                        "/monitor add <源频道>\n"
                        "/monitor del <源频道>"
                    )
                    return True
                chat_id = parse_monitor_chat_id(parts[2])
                if chat_id is None:
                    await respond("❌ 监听源频道 ID 格式无效，请检查输入，例如：/monitor add 1234567890")
                    return True

                if action == 'add':
                    added = self.add_monitor_chat_id(chat_id)
                    if added:
                        await respond(f"✅ 已添加自动监听源频道：{self.channel_label(chat_id)}\n\n{self.format_monitor_chat_ids()}")
                    else:
                        await respond(f"ℹ️ 该频道已在监听列表中：{self.channel_label(chat_id)}")
                    return True

                label = self.channel_label(chat_id)
                removed = self.remove_monitor_chat_id(chat_id)
                if removed:
                    await respond(f"✅ 已删除自动监听源频道：{label}\n\n{self.format_monitor_chat_ids()}")
                else:
                    await respond(f"ℹ️ 该频道不在监听列表中：{label}")
                return True

            await respond(
                "❌ 未知 /monitor 子命令\n\n"
                "可用命令：\n"
                "/monitor\n"
                "/monitor add <源频道>\n"
                "/monitor del <源频道>"
            )
            return True

        if command == '/mappings':
            if event.sender_id != getattr(event, 'chat_id', None):
                await respond('请在与机器人的私聊中查看源帖映射。')
            elif len(parts) > 2 or (len(parts) == 2 and not re.fullmatch(r'[1-9][0-9]{0,8}', parts[1])):
                await respond('用法：/mappings [页码]')
            else:
                await self.admin_panel.open(event.sender_id, event.respond, mappings=int(parts[1]) if len(parts) == 2 else 1)
            return True

        if command == '/flog':
            if len(parts) > 1 and parts[1].lower() == 'clear':
                if len(parts) != 2:
                    await respond("❌ /flog clear 不接受其他参数，历史未清除")
                    return True
                ok = await asyncio.to_thread(self.forward_log.clear)
                await respond("🗑️ 已清除所有转发记录" if ok else "⚠️ 转发记录清空未完全确认，请刷新记录并检查服务日志")
                return True

            positive = r'[1-9][0-9]{0,19}'
            if len(parts) == 1:
                action = 'history'
            elif len(parts) == 2 and re.fullmatch(positive, parts[1]):
                action = f'hpage:{parts[1]}'
            elif (len(parts) in (3, 4) and parts[1].lower() == 'id'
                  and all(re.fullmatch(positive, n) for n in parts[2:])):
                action = f'hdetail:0:{parts[2]}:{parts[3] if len(parts) == 4 else 1}'
            else:
                await respond('用法：/flog [页码] · /flog id <记录号> [详情页码] · /flog clear')
                return True
            if event.sender_id == getattr(event, 'chat_id', None):
                await self.admin_panel.open(event.sender_id, event.respond, history=action)
            else:
                text, _ = self.admin_panel.history_view(PanelSession(event.sender_id), action)
                await respond(text, parse_mode='html', link_preview=False)
            return True

        if command == '/queue':
            def valid_job_id(value):
                return re.fullmatch(r'[1-9][0-9]{0,18}', value) is not None and int(value) < 2**63

            queue = self.task_queue
            if len(parts) > 1 and parts[1].lower() == 'album':
                if len(parts) != 4 or not valid_job_id(parts[2]) or not re.fullmatch(r'[2-9]|10', parts[3]):
                    await respond('用法：/queue album <任务ID> <源相册实际项数（2–10）>。请先核对源相册和目标频道，不要猜数。')
                    return True
                try:
                    notice = await asyncio.wait_for(queue.recover_album(int(parts[2]), int(parts[3])), timeout=30)
                except ValueError as exc:
                    await respond(str(exc), parse_mode=None)
                except FLOOD_WAIT as exc:
                    await respond(f'频道读取被限流，请在 {exc.seconds} 秒后重试。')
                except (TimeoutError, OSError, errors.RPCError, sqlite3.Error):
                    await respond('暂时无法核对源相册或保存任务，请稍后用 /queue 核对后重试。')
                else:
                    await respond(notice or f'任务 #{parts[2]} 已核对 {parts[3]} 项并重新入队；发送前仍会检查投递记录。')
                return True

            if len(parts) > 1 and parts[1].lower() == 'confirm':
                if (len(parts) not in (3, 4) or not valid_job_id(parts[2])
                        or (len(parts) == 4 and not re.fullmatch(r'[2-9]|10', parts[3]))):
                    await respond('用法：/queue confirm <任务ID> [源相册实际项数]。请确认原帖属于监听或停止之后的时段。')
                    return True
                try:
                    count = int(parts[3]) if len(parts) == 4 else None
                    await asyncio.wait_for(queue.confirm_boundary_copy(int(parts[2]), count), timeout=30)
                except ValueError as exc:
                    await respond(str(exc), parse_mode=None)
                except (TimeoutError, OSError, errors.RPCError, sqlite3.Error):
                    await respond('暂时无法核对源帖或保存任务，请稍后重试。')
                else:
                    await respond(f'任务 #{parts[2]} 已确认并入队，发送前仍会检查已有投递记录。')
                return True

            if len(parts) > 1 and parts[1].lower() == 'done':
                args = parts[2:]
                if len(args) == 1 and args[0].lower() == 'all':
                    ids = None
                elif args and all(valid_job_id(value) for value in args):
                    ids = [int(value) for value in args]
                else:
                    await respond('用法：/queue done <任务ID> [任务ID…] 或 /queue done all')
                    return True
                current = queue.current_task
                missing = []
                try:
                    removed = queue.journal.resolve_reviews(ids, current_id=current.job_id if current else None,
                                                            missing=missing)
                except (sqlite3.Error, OSError):
                    logger.exception('无法移除待核对记录')
                    await respond('⚠️ 无法移除待核对记录，请检查队列数据库后重试。')
                    return True
                text = (f'✅ 已移除 {removed} 项待核对记录\n'
                        '只修改待核对列表；未删除频道消息，也不会重新发送。')
                skipped = wrap(' '.join(f'#{jid}' for jid in missing), width=3600)
                if skipped:
                    text += '\n未处理（不存在、不在待核对列表或仍在处理）：' + skipped[0]
                await respond(text, parse_mode=None)
                for line in skipped[1:]:
                    await respond('未处理（续）：' + line, parse_mode=None)
                return True

            before = None
            if len(parts) != 1:
                if len(parts) != 2 or not valid_job_id(parts[1]):
                    await respond('用法：/queue · /queue <上一页末尾的任务 ID> · /queue album <任务ID> <源相册实际项数> · /queue done <任务ID> [任务ID…] · /queue done all')
                    return True
                before = int(parts[1])
            snapshot = queue.snapshot()
            review_count, recent = queue.journal.reviews(before, limit=6)
            if not (any(snapshot['counts'].values()) or snapshot['current_task'] or review_count):
                await respond("📋 转发队列为空，当前没有正在处理或等待中的任务。")
                return True

            lines = []
            if review_count:
                lines.append(f'待核对：共 {review_count} 项（不自动重发）：\n')
                if not recent:
                    lines.append('没有更早的记录。\n')
                for item in recent[:5]:
                    detail = " " + queue_excerpt(str(item['message_ids']), 120) if item['mode'] in ('export_range', 'monitor_copy') else ''
                    target = item['target_chat_id']
                    mapped, album_member = None, False
                    if item['mode'] == 'monitor_edit' and item['message_ids']:
                        try:
                            async with self._monitor_db_lock:
                                if not self._stopping:
                                    mapped, album_member = self.monitor_message_map().mapped_post(
                                        item['source_chat_id'], item['message_ids'][0], target)
                        except (sqlite3.Error, OSError):
                            logger.warning('无法读取待核对编辑的目标映射：任务 #%s', item['job_id'], exc_info=True)
                    source = queue_excerpt(item['link'])
                    source_label = self.source_channel_label(item['link'], item.get('source_chat_id'))
                    target_label = self.channel_label(target)
                    target_ref = f' · {target_post_ref(target, mapped, album_member=album_member)}' if mapped else ''
                    lines.append(f"#{item['job_id']} {item['mode']}：{source}{detail} · {source_label} → {target_label}{target_ref}\n")
                    if item.get('boundary_review'):
                        count = ' <相册实际项数>' if item.get('grouped_id') is not None else ''
                        reason = '旧频道游标缺少消息边界' if item['boundary_review'] == 'gap' else '发布时间与监听或停止边界同秒'
                        lines.append(f"{reason}，核实后用 /queue confirm {item['job_id']}{count}\n")
                if len(recent) > 5:
                    lines.append(f"下一页：/queue {recent[4]['job_id']}\n")
                lines.append('核对完成后：/queue done <任务ID> 或 /queue done all')
            await respond(render_queue_status(snapshot, "".join(lines)), parse_mode=None, link_preview=False)
            return True

        if command == '/export_range':
            args = list(parts)
            # Resolve public references to the numeric form accepted by the range parser.
            for pos in (1, 2):
                if pos >= len(args) or not args[pos].startswith(('@', 'https://t.me/')):
                    continue
                try:
                    ref = parse_reference(args[pos])
                    if pos == 2 and ref.post is None:
                        raise ValueError('结束位置需要帖子链接或消息 ID，不能是频道地址。')
                    if isinstance(ref.peer, str):
                        cid, _ = await self.resolve_channel(args[pos])
                        args[pos] = f'https://t.me/c/{cid}/{ref.post}' if ref.post else str(cid)
                except ValueError as exc:
                    await respond(f'❌ {exc}')
                    return True
            chat_id, start_id, end_id, parse_error = parse_export_range_args(args)
            if parse_error:
                error_tips = {
                    "missing": (
                        "❌ 缺少范围导出参数\n\n"
                        "用法 1：/export_range <Chat ID> <起始消息ID> <结束消息ID>\n"
                        "用法 2：/export_range <频道链接> <起始消息ID> <结束消息ID>\n"
                        "用法 3：/export_range <起始消息链接> <结束消息链接>\n\n"
                        "示例：\n"
                        "/export_range 3482276715 100 200\n"
                        "/export_range https://t.me/c/3482276715 100 200\n"
                        "/export_range https://t.me/c/3482276715/100 https://t.me/c/3482276715/200"
                    ),
                    "missing_range": (
                        "❌ 缺少起始或结束消息 ID\n\n"
                        "频道链接后面还需要填写起始消息 ID 和结束消息 ID。\n"
                        "示例：/export_range https://t.me/c/3482276715 100 200"
                    ),
                    "missing_end_id": (
                        "❌ 缺少结束消息 ID\n\n"
                        "使用消息链接作为起点时，需要再提供结束消息 ID 或结束消息链接。\n"
                        "示例：/export_range https://t.me/c/3482276715/100 200"
                    ),
                    "extra_args": "❌ 范围导出参数过多，未创建任务。",
                    "reversed_range": "❌ 消息范围无效：起始消息 ID 不能大于结束消息 ID。",
                    "invalid_end_id": (
                        "❌ 结束消息 ID 格式错误\n\n"
                        "结束位置请填写数字，或填写同一频道的消息链接。\n"
                        "示例：/export_range https://t.me/c/3482276715/100 200"
                    ),
                    "invalid_range_id": (
                        "❌ 参数格式错误\n\n"
                        "Chat ID 不能为 0；起始及结束消息 ID 必须为 1 至 2147483647 的整数。\n"
                        "示例：/export_range 3482276715 100 200"
                    ),
                    "chat_mismatch": (
                        "❌ 起始消息链接和结束消息链接不属于同一个频道\n\n"
                        "请确认两个链接中的 Chat ID 一致。"
                    ),
                    "invalid_source_link": (
                        "❌ 来源必须是有效的频道 ID、公开用户名、频道或原帖链接，不接受评论或话题链接。\n\n"
                        "请改用 t.me/c/<Chat ID>/<消息ID> 链接，或手动填写 Chat ID。\n"
                        "示例：/export_range 3482276715 100 200"
                    ),
                }
                await respond(error_tips.get(parse_error, "❌ 参数解析失败，请检查 /export_range 用法。"))
                return True

            logger.info(f"处理 export_range 命令, chat_id: {chat_id}, range: {start_id}-{end_id}")

            # 用于显示的链接占位
            display_link = f"chat_id:{chat_id}"

            target_id = self.target_chat_id
            if target_id is None:
                await respond("❌ 未配置目标频道ID，请先使用 /forwardto 设置")
                return True
            epoch = self.task_queue.admission_epoch
            status_options = {}
            if not panel_feedback and getattr(event, 'chat_id', None) == event.sender_id:
                status_options['buttons'] = return_panel_buttons()
            status_msg = await send_status(event, "⏳ 正在加入范围导出队列...", **status_options)
            if status_msg is not None:
                self.remember_forward_status(status_msg.chat_id, status_msg.id)
            gid = None
            position = await self.task_queue.add_task(
                event, display_link, getattr(status_msg, "id", None), event.chat_id, gid,
                mode="export_range",
                message_ids=[start_id, end_id],
                source_chat_id=chat_id,
                status_client=getattr(status_msg, 'client', None) or self.client, target_chat_id=target_id,
                admission_epoch=epoch,
            )
            if position is None:
                reason = self.task_queue.admission_error(admission_epoch=epoch)
                await edit_status(status_msg, '未入队。原因见批量转发确认卡。' if panel_feedback else reason)
                self.schedule_status_delete(status_msg, failed=True)
                if panel_feedback or status_msg is None:
                    await respond(reason)
                return True
            text = (
                f"⏳ 已加入范围导出队列\n"
                f"队列位置: {position}\n"
                f"范围：{start_id}-{end_id}\n"
                + self.transfer_context(display_link, target_id, source=chat_id, first=start_id)
            )
            updated = await edit_status(status_msg, text)
            if panel_feedback:
                await respond('转发进度见状态消息，也可在任务队列查看。' if updated else text)
            elif status_msg is None:
                await respond(text)
            return True

        return False

    # ── Restart ─────────────────────────────────────────────────

    def begin_shutdown(self) -> None:
        # Close admissions even while the listener is still unwinding its connection.
        self.task_queue.admission_epoch += 1
        self._stopping = True
        self.admin_panel.sessions.clear()

    async def _restart(self) -> None:
        self.begin_shutdown()
        self.restart_requested = True
        await self.client.disconnect()  # main closes resources before replacing this process.

    # ── Lifecycle ───────────────────────────────────────────────

    def monitor_message_map(self) -> MonitorMessageMap:
        if self._monitor_message_map is None:
            self._monitor_message_map = MonitorMessageMap(MONITOR_MAP_FILE)
        return self._monitor_message_map

    async def list_monitor_mappings(self, page: int) -> dict:
        async with self._monitor_db_lock:
            result = self.monitor_message_map().list_mappings(page, page_size=10)
            result['retention_days'] = self.monitor_mapping_retention()
        for row in result['rows']:
            row['source_label'] = self.channel_label(row['source_channel'])
            row['target_label'] = self.channel_label(row['target_channel'])
        return result

    def monitor_mapping_retention(self) -> int:
        return self.monitor_message_map().retention_days(MONITOR_MAP_RETENTION_DAYS)

    async def set_monitor_mapping_retention(self, days, *, previous, deadline=None) -> None:
        if type(days) is not int or not 0 <= days <= 36500:
            raise ValueError('请输入 0 到 36500 之间的整数。')
        async with self._monitor_db_lock:
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError
            if self._stopping:
                raise ValueError('Bot 正在停止，请稍后重试。')
            current = self.monitor_mapping_retention()
            if type(previous) is not int or previous != current:
                raise ValueError('保留天数已被修改。请刷新，查看当前设置后再保存。')
            self.monitor_message_map().set_retention_days(days, reset_schedule=days != current)
            self._monitor_cleanup_wake.set()

    async def clear_monitor_mappings(self, *, deadline=None) -> int:
        async with self._monitor_db_lock:
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError
            if self._stopping:
                raise ValueError('Bot 正在停止，请稍后重试。')
            if any(task.mode == 'monitor_edit' for task in self.task_queue.active_tasks()):
                raise ValueError('正在同步目标帖，请等本次同步结束后再清理。')
            return self.monitor_message_map().clear_mappings(deadline=deadline)

    @staticmethod
    def cleanup_monitor_db(path: str, retention_days: int, protected_edits=()) -> int:
        with closing(MonitorMessageMap(path)) as mappings:
            return mappings.cleanup_if_due(retention_days, protected_edits=protected_edits)

    async def monitor_cleanup_loop(self) -> None:
        while True:
            self._monitor_cleanup_wake.clear()
            try:
                # Wait asynchronously for maintenance, never for its SQLite writer lock on the event loop.
                async with self._monitor_db_lock:
                    days = self.monitor_mapping_retention()
                    if not days:
                        delay = None
                    elif (not self.admission_alerts.loaded
                          or any(batch.get('damage') for batch in self.admission_alerts.batches)
                          or any(task.mode == 'monitor_edit' for task in self.task_queue.active_tasks())):
                        # Unknown pending edits may still depend on expired mappings.
                        delay = 60
                    else:
                        alerts = self.admission_alerts
                        protected = self.task_queue.journal.edit_mapping_keys()
                        protected.extend((row['source'], row['ids'][0], row['target'])
                                         for row in alerts.pending() if row['mode'] == 'monitor_edit')
                        job = asyncio.create_task(asyncio.to_thread(
                            self.cleanup_monitor_db, MONITOR_MAP_FILE, days, protected))
                        try:
                            delay = await asyncio.shield(job)
                        except asyncio.CancelledError:
                            # Cancelling to_thread does not stop SQLite.
                            await asyncio.gather(job, return_exceptions=True)
                            raise
            except (OSError, sqlite3.Error):
                logger.exception("monitor-data 清理失败，一小时后重试")
                delay = 3600
            try:
                await asyncio.wait_for(self._monitor_cleanup_wake.wait(), delay)
            except TimeoutError:
                pass

    def _register_bot_handlers(self) -> None:
        self.client.on(EventKind.CALLBACK)(self.admin_panel.callback)

        @self.client.on(EventKind.NEW_MESSAGE)
        async def message_handler(event):
            if self._stopping:
                return
            try:
                text = event.message.text or ""
                logger.info(
                    f"收到消息: chat_id={event.chat_id}, msg_id={event.message.id}, "
                    f"sender_id={event.sender_id}, is_channel={event.is_channel}, "
                    f"post={getattr(event.message, 'post', None)}"
                )

                if self.tdl_monitor is None and self.is_monitor_post(event.message):
                    return await self.enqueue_monitor_post(event, [event.message], album_member=event.message.grouped_id is not None)

                peer = event.message.peer_id
                if event.out or (isinstance(peer, types.PeerChannel) and
                                 (event.message.post or peer.channel_id == self.monitor_target_channel_id())):
                    return
                # Claim the update before a reply lookup or command can yield to a duplicate.
                message_key = (event.chat_id, event.message.id)
                if message_key in self._bot_message_ids:
                    return
                self._bot_message_ids[message_key] = None
                if len(self._bot_message_ids) > BOT_MESSAGE_CACHE_SIZE:
                    self._bot_message_ids.pop(next(iter(self._bot_message_ids)))
                # Forward headers and broadcast posts are data, even if the caption is an admin command.
                forwarded = bool(event.message.forward)
                parts = text.split(maxsplit=1)
                match = (re.fullmatch(r"(/[A-Za-z0-9_]+)(?:@([A-Za-z0-9_]+))?", parts[0])
                         if parts and not forwarded and not event.out else None)
                command = match[1].lower() if match else None
                # Keep explicit panel entry points available while ForceReply is selected.
                private_control = ((command in ('/start', '/download')
                                    or command in ('/queue', '/syncpace') and len(parts) == 1)
                                   and event.chat_id == event.sender_id
                                   and event.sender_id in ADMIN_IDS)
                if not private_control and await self.admin_panel.reply(event):
                    return  # Other prompt replies must never fall through to commands or forwarding.
                if command:
                    if not await self.command_is_for_me(match[2]):
                        return
                    if command == '/start':
                        if event.sender_id in ADMIN_IDS:
                            await self.show_admin_page(event)
                        elif can_submit(event.sender_id):
                            await event.respond("🤖 你可以转发消息或发送 Telegram 消息链接。")
                        else:
                            await event.respond("🤖 此机器人仅接受授权用户投稿。")
                    else:
                        await self.handle_admin_command(event, command=command)
                    return  # Unknown commands are not link submissions.
                if not can_submit(event.sender_id):
                    return
                if event.message.forward or TELEGRAM_LINK_PATTERN.search(text):
                    await self.do_forward(event)
                elif text.strip():
                    await self.admin_panel.remind_if_waiting(event)

            except Exception as e:
                logger.error(f"消息处理异常: {e}", exc_info=True)
                return False

        self.register_monitor_events(self.client, fallback=True)

    def _log_startup_settings(self) -> None:
        sources = ([src for src, pair in self.channel_pairs.items() if pair[1]]
                   if self.strict_pairs else self.monitor_chat_ids)
        preview = ', '.join(map(str, sources[:8])) or '无'
        if len(sources) > 8:
            preview += f'，另有 {len(sources) - 8} 个'
        logger.info('[启动/配置] 目标频道=%s；源频道 %d 个（%s）；管理员 %d 人；额外投稿名单 %d 人',
                    self.monitor_target_channel_id() or '未设置', len(sources), preview, len(ADMIN_IDS), len(SUBMITTER_IDS))
        logger.info('[启动/配置] 自动复制路由：%s', '严格一对一' if self.strict_pairs else '默认目标频道')
        logger.info('[启动/配置] MONITOR_TDL_FALLBACK：%s；状态消息自动删除：%s',
                    '开启' if MONITOR_TDL_FALLBACK else '关闭',
                    (f'普通 {AUTO_DELETE_STATUS_SECONDS}s / 错误 {AUTO_DELETE_ERROR_SECONDS}s / 命令 {AUTO_DELETE_COMMAND_SECONDS}s'
                     if AUTO_DELETE_BOT_MESSAGES else '关闭'))
        logger.info('[启动/配置] 手动转发模式=%s',
                    'Kurigram，禁转时使用 TDL Clone' if self.console_data is not None else MANUAL_FORWARD_MODE)
        retention = self.monitor_mapping_retention()
        logger.info('[启动/存储] 编辑映射=%s；任务队列=%s；映射清理：%s',
                    MONITOR_MAP_FILE, self.task_queue.journal.path,
                    (f'每天检查，保留 {retention} 天' if retention else '关闭，永久保留'))
        path = self.tdl.tdl_path
        if os.path.isfile(path) and os.access(path, os.X_OK):
            logger.info('[启动/TDL] %s 存在且可执行；未检查 TDL 登录状态', path)
        else:
            logger.warning('[启动/TDL] %s 不存在或不可执行；请检查挂载和执行权限。需要 TDL 的任务不可用，Bot 继续启动', path)
        if not ADMIN_IDS:
            logger.warning('[启动/配置] ADMIN_IDS 为空；无人可使用管理面板或接收管理员通知')
        if not self.target_chat_id:
            logger.warning('[启动/配置] 未设置目标频道；转发前请用 /forwardto 或配置 FORWARD_TO_CHAT_ID')

    async def _start_storage(self, *, cursor_since=None):
        # Keep the original bootstrap boundary across retries, including time
        # spent waiting for SQLite before the Bot can log in.
        delay = 1
        while not self._stopping:
            try:
                if cursor_since is not None:
                    self.prepare_listener_cursors(cursor_since)
                else:
                    await self.task_queue.start()
                return
            except (sqlite3.Error, OSError) as exc:
                # Startup exceptions can include account data. Persist only
                # the exception class and the database or system error code.
                reason = storage_error(exc, include_reason=False)
                if cursor_since is not None:
                    # Pre-login failures are persisted now. The notification
                    # watcher will reconcile them once the client is ready.
                    routes = self._configured_monitor_routes(
                        self.target_chat_id, self.monitor_chat_ids, self.channel_pairs, self.strict_pairs)
                    for source, (_, target, _) in routes.items():
                        if target and target != source:
                            self.admission_alerts.record('listener_cursor', source, target, [],
                                                         '启动监听游标 · ' + reason)
                    self.admission_alerts.record('queue_start', None, None, [], '启动存储 · ' + reason)
                else:
                    self._record_monitor_failure('queue_start', None, None, [], '队列恢复 · ' + reason)
                if not sqlite_is_busy(exc):
                    logger.error('[启动/存储] 无法初始化，停止启动：%s', reason)
                    raise
                logger.warning('[启动/存储] 数据库繁忙，%s 秒后重试：%s', delay, reason)
                await asyncio.sleep(delay)
                delay = min(30, delay * 2)
        raise asyncio.CancelledError

    async def start(self) -> None:
        started = time.monotonic()
        self._stopping = False
        self._startup_phase = '配置'
        if self.listener_engine:
            await self._start_storage(cursor_since=int(time.time()))
        self._log_startup_settings()
        self._startup_phase = 'Bot 登录'
        if not self._bot_handlers_registered:
            self._register_bot_handlers()
            self._bot_handlers_registered = True
        logger.info('[启动/Bot 登录] 消息和按钮处理器已注册；正在连接 Telegram 并验证 Bot 身份')
        await self.client.start(bot_token=BOT_TOKEN)
        self.client.resume_channel_updates()
        logger.info('[启动/Bot 登录] Bot 身份验证成功')
        self._startup_phase = '用户监听'
        await self.start_user_monitor()
        self._startup_phase = '队列恢复'
        logger.info('[启动/队列] 正在恢复持久化任务')
        await self._start_storage()
        self.admission_alerts.queue_recovered(time.time())
        if self._admission_watch is None:
            self._admission_watch = asyncio.create_task(self.admission_alerts.watch(ADMIN_IDS, STATUS_RPC_TIMEOUT))
        if self.tdl_monitor is not None and self.listener_engine != 'kurigram':
            self._tdl_monitor_task = asyncio.create_task(self.tdl_monitor.run())
        if self._monitor_cleanup_task is None:
            self._monitor_cleanup_task = asyncio.create_task(self.monitor_cleanup_loop())
        if self.file_staging:
            self.file_staging.start()

        self._startup_phase = '管理员通知'
        notified = 0
        if ADMIN_IDS:
            logger.info('[启动/通知] 正在向 %d 位管理员发送启动面板', len(ADMIN_IDS))
        for admin_id in ADMIN_IDS:
            try:
                await asyncio.wait_for(
                    self.admin_panel.open(admin_id, partial(self.client.send_message, admin_id), fresh_home=True),
                    STATUS_RPC_TIMEOUT,
                )
                notified += 1
            except Exception as e:
                logger.warning('[启动/通知] 启动面板发送失败（%s）；不影响 Bot 运行', type(e).__name__)

        target = self.monitor_target_channel_id()
        if self.strict_pairs:
            sync = '等待源频道更新（严格一对一）' if any(pair[1] for pair in self.channel_pairs.values()) else '所有配对已暂停或移除'
        elif not self.monitor_chat_ids:
            sync = '未配置监听源'
        elif not target:
            sync = '等待设置目标频道'
        elif all(source == target for source in self.monitor_chat_ids):
            sync = '源频道与目标相同，跳过复制'
        else:
            sync = '等待源频道更新'
        listener = self.automatic_listener_status()
        logger.info('[启动/就绪] Bot 已启动，开始接收更新；监听客户端=%s；自动同步=%s；管理员面板成功 %d/%d；启动耗时 %.2f 秒',
                    listener, sync, notified, len(ADMIN_IDS), time.monotonic() - started)

        self._startup_phase = None
        await self.client.run_until_disconnected()

    async def stop(self) -> None:
        self.begin_shutdown()
        if self._listener_change is not None:
            await asyncio.gather(self._listener_change, return_exceptions=True)
        if self._tdl_monitor_task is not None:
            self._tdl_monitor_task.cancel()
            await asyncio.gather(self._tdl_monitor_task, return_exceptions=True)
            self._tdl_monitor_task = None
        # Stop publication and reap TDL before waiting for notifications or disconnecting its client.
        if self.file_staging:
            await self.file_staging.stop()
        await self.task_queue.stop()
        if self._admission_alert is not None:
            self._admission_alert.cancel()
            await asyncio.gather(self._admission_alert, return_exceptions=True)
            self._admission_alert = None
        if self._admission_watch is not None:
            self._admission_watch.cancel()
            await asyncio.gather(self._admission_watch, return_exceptions=True)
            self._admission_watch = None
        self.admission_alerts.save()
        self.user_monitor_running = False
        jobs = tuple(self._delete_tasks)
        for job in jobs:
            job.cancel()
        if jobs:
            await asyncio.gather(*jobs, return_exceptions=True)
        if self._user_monitor_watch is not None:
            self._user_monitor_watch.cancel()
            await asyncio.gather(self._user_monitor_watch, return_exceptions=True)
            self._user_monitor_watch = None
        if self.user_client:
            await self._disconnect_user_monitor(self.user_client)
        if not await asyncio.to_thread(self.forward_log.flush):
            logger.error("停服时未能刷新转发历史；部分内存记录未保存")
        if self._monitor_cleanup_task is not None:
            self._monitor_cleanup_task.cancel()
            try:
                await self._monitor_cleanup_task
            except asyncio.CancelledError:
                pass
            self._monitor_cleanup_task = None
        if self._monitor_message_map is not None:
            self._monitor_message_map.close()
            self._monitor_message_map = None
        try:
            await self.client.disconnect()
        except Exception as e:
            logger.error(f"断开连接时出错: {e}")


# ─────────────────────────── Entry ─────────────────────────────
async def main() -> None:
    missing = [name for name, valid in (("API_ID", API_ID > 0), ("API_HASH", API_HASH.strip()),
                                        ("BOT_TOKEN", BOT_TOKEN.strip())) if not valid]
    if missing:
        raise SystemExit(f"请在 .env 或运行环境中配置：{', '.join(missing)}")
    logger.info('[启动/配置] 必填项 API_ID、API_HASH、BOT_TOKEN 已填写；尚未验证凭据')
    try:
        bot = TelegramBot()
    except Exception as exc:
        logger.error('[启动/失败] 阶段=初始化，异常=%s；请检查本地存储和客户端配置', type(exc).__name__)
        raise SystemExit(1) from None
    loop = asyncio.get_running_loop()
    runner = asyncio.create_task(bot.start())
    terminating = False
    installed = False

    def request_shutdown():
        nonlocal terminating
        if not terminating:
            terminating = True
            bot.begin_shutdown()
            logger.info("收到 SIGTERM，正在停止服务")
            runner.cancel()  # Cancel startup/listening only; never interrupt the cleanup below.

    try:
        try:
            loop.add_signal_handler(signal.SIGTERM, request_shutdown)
            installed = True
        except (NotImplementedError, RuntimeError):
            # Windows and non-main-thread loops do not support asyncio signal handlers.
            pass
        await runner
    except asyncio.CancelledError:
        if not terminating:
            raise
    except KeyboardInterrupt:
        logger.info("用户手动停止")
    except (errors.AccessTokenInvalid, errors.AccessTokenExpired):
        logger.error('[%s] 机器人令牌无效或已过期，请检查 .env 中的 BOT_TOKEN 并重建容器；不要分享令牌。',
                     bot._startup_phase or '运行')
        raise SystemExit(2) from None
    except FLOOD_WAIT as exc:
        logger.error('[%s] Telegram 限流，请在 %s 秒后重试', bot._startup_phase or '运行', exc.seconds)
        raise SystemExit(1) from None
    except Exception as exc:
        if bot._startup_phase is not None:
            hint = {'Bot 登录': '请检查 Telegram 网络连接和应用凭据',
                    '队列恢复': '请检查任务队列文件及 monitor-data 卷权限和剩余空间',
                    '用户监听': '请检查用户会话配置和网络连接'}.get(bot._startup_phase, '请检查上一条启动日志')
            logger.error('[启动/失败] 阶段=%s，异常=%s；Bot 未就绪。%s', bot._startup_phase, type(exc).__name__, hint)
        else:
            logger.exception("机器人异常退出")
        raise SystemExit(1) from None
    finally:
        try:
            await bot.stop()
        finally:
            if installed:
                loop.remove_signal_handler(signal.SIGTERM)
    if not terminating and bot.restart_requested:
        os.execv(sys.executable, [sys.executable, *sys.argv])


if __name__ == "__main__":
    asyncio.run(main())
