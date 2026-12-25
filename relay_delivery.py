"""Album-aware publication used by both front ends in the integrated deployment."""

import asyncio
import logging
import json
from pathlib import Path
import re
import secrets
import stat
from collections import defaultdict
from types import SimpleNamespace

from pyrogram import errors
from pyrogram.raw import functions

from telegram_client import FLOOD_WAIT

import accounts
from channel_input import numeric_channel, parse_reference
from clone_receipts import prepare_clone, read_receipts, ReceiptUnavailable, Uncertain
from forward_records import FAILED, TDL_CLONE_FALLBACK_LABEL, UNKNOWN
from manual_forward import select_route
from monitor_clone import read_members, receipt_pairs


logger = logging.getLogger(__name__)


def album_batches(by_id, first, last, *, is_range, single, low, high):
    groups = defaultdict(list)
    for mid, group in by_id.items():
        if group:
            groups[group].append(mid)
    selected = sorted(mid for mid in by_id if first <= mid <= last)
    if not selected:
        raise ValueError("未找到指定源消息，未发送")
    batches, seen = [], set()
    for mid in selected:
        group = by_id[mid]
        if single or not group:
            batches.append([mid])
        elif group not in seen:
            members = sorted(groups[group])
            if (
                not 2 <= len(members) <= 10
                or (members[0] == low and low > 1)
                or (members[-1] == high and high < 2**31 - 1)
            ):
                raise ValueError("无法确认完整相册，未拆分发送")
            if is_range and not first <= members[0] <= members[-1] <= last:
                raise ValueError(
                    f"范围截断相册 {members[0]}–{members[-1]}，整次任务未发送"
                )
            batches.append(members)
            seen.add(group)
    return batches


async def plan(bot, task):
    is_range = task.mode == "export_range"
    if is_range:
        channel = numeric_channel(str(task.source_chat_id))
        first, last = task.message_ids
        if not channel or not 0 < first <= last < 2**31 or last - first >= 500:
            raise ValueError("每次范围最多 500 个 ID，请分段并避开相册边界")
        low, high = max(1, first - 100), min(2**31 - 1, last + 100)
        route = await select_route(bot, task, channel, first, read_ids=list(range(low, high + 1)))
    else:
        ref = parse_reference(task.link)
        first = ref.post
        if first is None:
            raise ValueError("请提供原帖链接，未发送")
        channel = ref.peer if isinstance(ref.peer, int) else None
        route = await select_route(bot, task, channel, first)
    if route is None:
        raise ValueError("无法读取源帖或确认发布权限。请检查 Bot 或 Kurigram 用户会话的频道权限，未发送")
    client, source, target, selected = route
    if source.channel_id == target.channel_id:
        raise ValueError("源和目标频道相同，未发送")
    if is_range:
        by_id = {post.id: post.grouped_id for post in selected if post is not None}
        batches = album_batches(by_id, first, last, is_range=True, single=False, low=low, high=high)
    elif task.link.lower().endswith("?single") or not selected.grouped_id:
        batches = [[first]]
    else:
        batches = [[post.id for post in await read_members(client, source, [first], selected.grouped_id)]]
    return route, batches


async def clone(bot, task, channel, ids, target=None, actor=None, *, progress=None):
    request = SimpleNamespace(
        channel=channel, ids=ids, grouped=len(ids) > 1, target=target, actor=actor
    )
    dest = bot.tdl.normalize_chat_id(task.target_chat_id)
    args, receipt, token = prepare_clone(
        bot.console_data, bot.tdl.tdl_path, {"id": task.job_id, "dest": dest}, request
    )
    if bot.clone_media_mode == 'upload':
        args.append('--relay-upload')
    if task.manual_meta is not None:
        task.manual_meta['tdl_attempt'] = dict(directory=receipt.parent.name, token=token,
                                               members=ids, source=channel, dest=dest)
        bot.task_queue.journal.save(task, 'sending')
    if progress is not None:
        code, _, _ = await bot.tdl._run_command([*args, "--disable-progress-ps"], progress)
    else:
        code, _, _ = await bot.tdl._run_command(args)
    pairs = read_receipts(receipt, token, channel, dest, ids, target, actor)
    if code:
        logger.warning("TDL clone 任务 %s 退出码为 %s，已按完整回执确认投递", task.job_id, code)
    return pairs


def recover_manual_receipt(bot, task, members):
    attempt = task.manual_meta.get('tdl_attempt')
    if not attempt or not bot.console_data or not members:
        return {}
    directory, ids = attempt['directory'], attempt['members']
    if (not re.fullmatch(rf'{task.job_id}-[a-z0-9_]+', directory)
            or attempt['source'] != task.manual_meta.get('source')
            or attempt['dest'] != bot.tdl.normalize_chat_id(task.target_chat_id)
            or not all(members.get(mid) == UNKNOWN for mid in ids)):
        return {}
    receipt = Path(bot.console_data) / 'receipts' / directory / 'result.jsonl'
    try:
        return read_receipts(receipt, attempt['token'], attempt['source'], attempt['dest'], ids)
    except ReceiptUnavailable:
        raise
    except Uncertain:
        return {}


def prepare_automatic_clone(bot, task, actor, reserved, *, edit_target=None):
    channel, ids = task.source_chat_id, task.message_ids
    request = SimpleNamespace(channel=channel, ids=ids, grouped=len(ids) > 1,
                              target=edit_target, actor=actor, durable_intent=True)
    dest = bot.tdl.normalize_chat_id(task.target_chat_id)
    command, receipt, token = prepare_clone(bot.console_data, bot.tdl.tdl_path,
                                            {"id": task.job_id, "dest": dest}, request)
    if bot.clone_media_mode == 'upload':
        command.append('--relay-upload')
    if edit_target is not None:
        source_key, target_key = bot.monitor_message_map().cloned_media_keys(*task.edit_key)
        if source_key and target_key:
            command.extend(['--relay-media-pair', f'{source_key}|{target_key}'])
    task.auto_tdl_attempt = {
        "directory": receipt.parent.name, "token": token, "actor": actor,
        "reserved": list(reserved.items()), "edit_target": edit_target,
    }
    return [*command, "--disable-progress-ps"]


async def verify_automatic_copy(bot, task, members, target_mid):
    """Read both posts with the original TDL account. This command cannot publish."""
    attempt = task.auto_tdl_attempt
    if not isinstance(attempt, dict):
        raise ValueError('缺少 TDL 原发布账号记录。')
    actor = attempt.get('actor')
    source, target = task.source_chat_id, task.target_chat_id
    group = task.grouped_id or 0
    try:
        reserved = dict(attempt['reserved'])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('TDL 投递成员记录不完整。') from exc
    if (task.mode != 'monitor_copy' or attempt.get('edit_target') is not None
            or any(type(n) is not int or n <= 0 for n in (actor, source, target)) or source == target
            or not 1 <= len(members) <= 10 or list(reserved) != members or len(attempt['reserved']) != len(members)
            or any(type(mid) is not int or not 0 < mid < 2**31 for mid in [*reserved, target_mid])
            or any(type(nonce) is not int or not 0 < nonce < 2**63 for nonce in reserved.values())
            or type(group) is not int or bool(group) != (len(members) > 1)):
        raise ValueError('TDL 原发布账号、频道或投递成员记录不匹配。')

    command = [
        bot.tdl.tdl_path, '--reconnect-timeout', '0', 'relay-identity', 'verify',
        '--actor', str(actor), '--from', str(source), '--to', str(target),
        '--members', ','.join(map(str, members)), '--group', str(group), '--target', str(target_mid),
    ]
    try:
        async with asyncio.timeout(30):
            async with bot.tdl_queue.slot('核对 TDL 原发布账号和目标帖'):
                code, output, _ = await bot.tdl._run_command(command)
    except Exception as exc:
        raise ValueError('TDL 核对未完成，请检查原发布账号和连接后重试。') from exc
    if code:
        raise ValueError('无法核对 TDL 原发布账号、内容或完整相册。请检查登录账号和目标帖链接。')
    try:
        rows = [json.loads(line) for line in output.splitlines()]
        previous = 0
        for mid, row in zip(members, rows, strict=True):
            if (not isinstance(row, dict)
                    or any(type(row.get(k)) is not int for k in ('actor', 'from', 'to', 'group', 'source', 'target', 'date'))
                    or (row['actor'], row['from'], row['to'], row['group'], row['source']) != (actor, source, target, group, mid)
                    or not previous < row['target'] < 2**31 or row['date'] <= 0):
                raise ValueError
            for key in (row['source_key'], row['target_key']):
                if key == 'text' and not group:
                    continue
                if not re.fullmatch(r'(photo|document):-?[1-9][0-9]*:(True|False)', key):
                    raise ValueError
            previous = row['target']
        if not any(row['target'] == target_mid for row in rows):
            raise ValueError
    except (TypeError, KeyError, ValueError) as exc:
        raise ValueError('TDL 核对结果不完整或与原任务不匹配。') from exc
    return rows


class TDLRateLimited(Exception):
    def __init__(self, at, wait, slow):
        self.at = at
        self.ready_at = at + wait
        self.forwarding = not slow


def recover_automatic_clone(bot, task):
    attempt = task.auto_tdl_attempt
    if not isinstance(attempt, dict) or not bot.console_data:
        raise Uncertain("缺少 TDL 投递记录，请核对目标频道")
    directory = attempt.get("directory", "")
    token = attempt.get("token")
    actor = attempt.get("actor")
    target = attempt.get("edit_target")
    try:
        reserved = dict(attempt["reserved"])
    except (KeyError, TypeError, ValueError) as exc:
        raise Uncertain("TDL 投递成员记录不完整，请核对目标频道") from exc
    if (not isinstance(directory, str) or not re.fullmatch(rf"{task.job_id}-[a-z0-9_]+", directory)
            or not isinstance(token, str) or not token or type(actor) is not int or actor <= 0
            or (task.mode == 'monitor_edit') != (target is not None)
            or (target is not None and (type(target) is not int or target <= 0))
            or set(reserved) != set(task.message_ids)):
        raise Uncertain("TDL 投递记录不匹配，请核对目标频道")
    base = Path(bot.console_data) / "receipts" / directory
    receipt = base / "result.jsonl"
    intent = base / "intent"
    rejected_path = base / "intent.rejected"
    try:
        return read_receipts(receipt, token, task.source_chat_id,
                             bot.tdl.normalize_chat_id(task.target_chat_id), task.message_ids,
                             target=target, actor=actor)
    except ReceiptUnavailable:
        raise
    except Uncertain as error:
        # TDL can create an empty result before preflight. A nonempty invalid
        # result is conflicting evidence, even when the intent file is missing.
        try:
            info = receipt.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_size:
                raise error
        except FileNotFoundError:
            pass
        try:
            marker = intent.lstat()
        except FileNotFoundError:
            try:
                rejected_path.lstat()
            except FileNotFoundError:
                if stat.S_ISDIR(base.lstat().st_mode):
                    return None
            raise error
        if not stat.S_ISREG(marker.st_mode) or marker.st_size != len(token) or intent.read_bytes() != token.encode():
            raise error
        try:
            rejected = json.loads(rejected_path.read_text("utf-8"))
            if (rejected["token"] == token and type(rejected["at"]) is int
                    and rejected["at"] > 0 and type(rejected["wait"]) is int and rejected["wait"] > 0
                    and type(rejected["slow"]) is bool):
                raise TDLRateLimited(rejected["at"], rejected["wait"], rejected["slow"])
        except (FileNotFoundError, ValueError, TypeError, KeyError):
            pass
        raise


async def publish(bot, task, route, channel, batches, mark, delivery, *, progress=None):
    client, source, target, _ = route
    total = sum(map(len, batches))
    confirmed = 0
    for index, ids in enumerate(batches, start=1):
        nonces = {mid: secrets.randbits(63) or 1 for mid in ids}
        request = functions.messages.ForwardMessages(
            from_peer=source,
            to_peer=target,
            id=ids,
            random_id=list(nonces.values()),
            drop_author=True,
        )
        mark(dict.fromkeys(ids, UNKNOWN))
        try:
            result = await client(request)
        except errors.ChatForwardsRestricted:
            mark(
                dict.fromkeys(ids, FAILED)
            )  # Explicit rejection: safe to switch this batch only.
        except (
            *FLOOD_WAIT,
            errors.SlowmodeWait,
            errors.ChatWriteForbidden,
            errors.ChatAdminRequired,
            errors.ChannelPrivate,
            errors.MessageIdInvalid,
        ):
            mark(dict.fromkeys(ids, FAILED))
            raise
        else:
            pairs = receipt_pairs(result, nonces, allow_short=False)
            mark(pairs)
            if set(pairs) != set(ids):
                raise Uncertain(
                    "原生转发回执不完整，已停止后续任务；不会自动换通道重发"
                )
            confirmed += len(pairs)
            continue
        delivery.route = TDL_CLONE_FALLBACK_LABEL
        options = {}
        if progress is not None:
            async def report(record=None):
                await progress(confirmed, total, index, len(batches), record)
            await report()
            options["progress"] = report
        async with bot.task_queue.tdl_step(task):
            if not accounts.summary(bot.console_data)['tdl']:
                raise ValueError('原生转发受限。请先在 WebUI 授权 TDL，未发布。')
            task.manual_meta["route"] = delivery.route
            bot.task_queue.journal.save(task, "sending")
            mark(dict.fromkeys(ids, UNKNOWN))
            pairs = await clone(bot, task, channel, ids, **options)
            if getattr(pairs, 'route', None):
                delivery.route = pairs.route
                task.manual_meta['route'] = delivery.route
        mark(pairs)
        task.manual_meta.pop('tdl_attempt', None)
        confirmed += len(pairs)
