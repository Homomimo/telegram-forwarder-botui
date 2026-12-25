"""Authenticated HTTP adapter; all accesses to Bot state run on its asyncio loop."""

import asyncio
import hashlib
import hmac
import json
import re
import sqlite3
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from time import monotonic
from urllib.parse import parse_qs, quote, urlsplit
import accounts
from channel_input import numeric_channel, parse_reference
from file_staging import PREVIEW_PAGE_SIZE, PREVIEW_TYPES
from forward_records import display_route, post_channel_url, post_url
from queue_view import QUEUE_FILTERS, download_row, forward_task, unified_queue
from versions import VERSION
import web_sessions

ROOT = Path(__file__).resolve().parent
SESSIONS = web_sessions.SESSIONS
DISPATCH_TIMEOUT = 15
HISTORY_WRITE_ERRORS = {
    '/api/clear-download-history': '下载记录暂时无法清理，请稍后重试。',
    '/api/clear-forward-history': '转发记录清空未完全确认，请刷新记录并检查服务日志。',
}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def download_history_snapshot(job_ids):
    return hashlib.sha256(json.dumps(job_ids).encode('ascii')).hexdigest()


def media_range(header, size):
    if header is None:
        return 0, size - 1
    match = re.fullmatch(r"bytes=([0-9]{0,20})-([0-9]{0,20})", header)
    if not match or not any(match.groups()):
        raise ValueError("无效的媒体字节范围")
    first, last = match.groups()
    if not first:
        length = int(last)
        if length == 0:
            raise ValueError("空的媒体字节范围")
        return max(0, size - length), size - 1
    start = int(first)
    end = min(size - 1, int(last)) if last else size - 1
    if end < start:
        raise ValueError("媒体字节范围超出文件")
    return start, end


class Console:
    def __init__(self, bot, core, data):
        self.bot, self.core, self.data = bot, core, data
        self.loop = asyncio.get_running_loop()

    def dispatch(self, op, payload=None, *, owner=None):
        timeout = min(2, DISPATCH_TIMEOUT) if op == 'storage' else DISPATCH_TIMEOUT
        deadline = monotonic() + timeout
        future = asyncio.run_coroutine_threadsafe(
            self.command(op, payload or {}, owner=owner, deadline=deadline), self.loop
        )
        try:
            return future.result(max(0, deadline - monotonic()))
        except TimeoutError:
            future.cancel()
            raise

    async def command(self, op, p, *, owner=None, deadline=None):
        if deadline is not None and monotonic() >= deadline:
            raise TimeoutError
        bot, queue = self.bot, self.bot.task_queue
        if owner is not None:
            check(bot.admin_panel.allowed(owner), '请重新登录工作台')
        if op == "storage":
            alerts = bot.admission_alerts
            await alerts.check_storage()
            return alerts.snapshot()
        if op == "mappings":
            page = p.get("page", "1")
            check(isinstance(page, str) and re.fullmatch(r"[1-9][0-9]{0,8}", page), "页码必须是正整数")
            return await bot.list_monitor_mappings(int(page))
        if op == "state":
            selected, page = p.get("queue_filter", "all"), p.get("queue_page", "1")
            status = p.get("queue_status", "all")
            check(status in ("all", "active", "waiting", "review", "paused", "failed"), "无效的任务状态")
            size = p.get("queue_size", "20")
            check(size in ("6", "20"), "无效的分页大小")
            check(isinstance(selected, str) and selected in QUEUE_FILTERS, "无效的队列筛选")
            route = p.get("queue_route")
            if route is not None:
                check(selected == "forward" and isinstance(route, str)
                      and re.fullmatch(r"[1-9][0-9]{0,11}:[1-9][0-9]{0,11}", route), "无效的频道配对")
                route = tuple(map(int, route.split(":")))
            check(isinstance(page, str) and re.fullmatch(r"[1-9][0-9]{0,8}", page), "页码必须是正整数")
            channel_ids = {*bot.monitor_chat_ids, bot.target_chat_id, *bot.channel_pairs}
            channel_ids.update(pair[0] for pair in bot.channel_pairs.values())
            since = p.get("day_start")
            compact = p.get("compact") == "1"
            today = None
            if since is not None:
                check(isinstance(since, str) and re.fullmatch(r"[0-9]{1,11}", since), "无效的统计起点")
                # Midnight in the viewer's timezone. Keep the response limited to 100 records.
                history, today = bot.forward_log.dashboard_history(int(since))
            else:
                history = bot.forward_log.get_recent(100)
            recent = [
                {
                    k: display_route(row[k]) if k == "route" else row[k]
                    for k in (
                        "id",
                        "job_id",
                        "origin",
                        "from",
                        "to",
                        "kind",
                        "route",
                        "members",
                        "timestamp",
                        "album",
                        "album_groups",
                        "success",
                        "unconfirmed",
                        "error",
                    )
                    if k in row
                }
                | bot.history_channel_labels(row)
                | {
                    "target_post_base": post_channel_url(row["to"]),
                    "legacy_target_url": post_url(row["to"], row.get("target_message_id"), row.get("album"))
                    if row.get("success") else None,
                }
                for row in reversed(history)
            ]
            total, reviews = queue.journal.reviews(limit=0 if compact else 100)
            snapshot = queue.snapshot(limit=0 if compact else 60)
            targets = bot.sync_targets()
            intervals = queue.journal.sync_intervals([0, *targets])
            state = dict(
                mode="live",
                version=VERSION,
                admission=bot.admission_alerts.snapshot(),
                config={
                    "target": str(bot.target_chat_id or ""),
                    "edit_window": intervals.get(0, 0),
                    "sync_intervals": {str(target): intervals.get(target, 0) for target in targets},
                },
                channel_names={
                    str(cid): name
                    for cid in channel_ids
                    if cid is not None
                    and (
                        name := bot.channel_names.get(bot.normalize_source_chat_id(cid))
                    )
                },
                today_forwarded=today,
                tasks=unified_queue(bot, owner, selected=selected, status=status, route=route,
                                    page=int(page), page_size=int(size), snapshot=snapshot, review_total=total),
                history=recent,
                sources=bot.monitor_chat_ids,
                pairing=bot.pairing_state(),
                accounts=accounts.summary(self.data),
                listener_engine=bot.listener_engine,
                clone_media_mode=bot.clone_media_mode,
                listener_status=bot.automatic_listener_status(),
            )
            if not compact:
                state.update(queue=snapshot, review_total=total, reviews=[
                    dict(id=r["job_id"], link=r["link"],
                         source_label=bot.source_channel_label(r["link"], r.get("source_chat_id")),
                         target_label=bot.channel_label(r["target_chat_id"]))
                    for r in reviews
                ])
            return state
        if op in ('download-history', 'clear-download-history'):
            check(owner is not None, '请重新登录工作台')
            staging = getattr(bot, 'file_staging', None)
            if op == 'download-history':
                page = p.get('page', '1')
                check(isinstance(page, str) and re.fullmatch(r'[1-9][0-9]{0,8}', page), '页码必须是正整数')
                job_ids = staging.completed_job_ids(owner) if staging else ()
                page_size, total = 20, len(job_ids)
                pages = max(1, (total + page_size - 1) // page_size)
                page = min(int(page), pages)
                records = staging.completed_jobs(owner, page_size, (page - 1) * page_size) if total else ()
                return dict(configured=staging is not None, page=page, pages=pages, total=total,
                            snapshot=download_history_snapshot(job_ids),
                            items=[download_row(record, False) | {'finished_at': record.finished_at}
                                   for record in records])
            check(not bot._stopping, 'Bot 正在停止')
            check(staging is not None, '文件暂存区尚未配置。')
            check(p.get('confirmed') is True, '请确认清理下载记录。')
            check(('id' in p) != ('snapshot' in p), '请选择要清理的下载记录。')
            if 'id' in p:
                identifier = str(p['id'])
                check(re.fullmatch(r'[1-9][0-9]{0,18}', identifier) and int(identifier) < 2**63,
                      '无效的下载任务 ID')
                job_ids = (int(identifier),)
            else:
                job_ids = staging.completed_job_ids(owner)
                check(p['snapshot'] == download_history_snapshot(job_ids),
                      '下载记录已变化，请刷新后重新确认。')
            return {'removed': staging.clear_completed_jobs(owner, job_ids)}
        if op == 'clear-forward-history':
            check(owner is not None, '请重新登录工作台')
            check(not bot._stopping, 'Bot 正在停止')
            check(p.get('confirmed') is True, '请确认清空转发记录。')
            if not await asyncio.to_thread(bot.forward_log.clear, deadline=deadline):
                raise OSError('Unable to clear forward history')
            return {'ok': True}
        if op in ('queue-task', 'download-control'):
            identifier = str(p.get('id', ''))
            valid_id = re.fullmatch(r'[1-9][0-9]{0,18}', identifier) and int(identifier) < 2**63
            if op == 'queue-task' and p.get('type') == 'forward':
                check(valid_id, '无效的任务 ID')
                item = forward_task(bot, int(identifier))
                check(item, '任务已离开当前队列，请刷新。')
                return item
            staging = getattr(bot, 'file_staging', None)
            check(staging is not None and owner is not None, '文件暂存区未配置或会话已失效')
            if op == 'queue-task':
                check(valid_id and p.get('type') == 'download', '无效的下载任务 ID')
                return download_row(staging.job(owner, int(identifier)), staging.queue_paused(), detail=True)
            check(not bot._stopping, 'Bot 正在停止')
            action = p.get('action')
            if action in ('pause-all', 'resume-all'):
                staging.set_queue_paused(action == 'pause-all')
                return {'paused': staging.queue_paused()}
            check(action in ('pause', 'resume', 'restart', 'discard') and valid_id, '无效的下载操作')
            if action == 'restart':
                check(p.get('confirmed') is True, '请确认重新下载')
            if action == 'discard':
                check(p.get('confirmed') is True, '请确认放弃任务并清理临时文件')
                staging.control(owner, int(identifier), action)
                return {'id': int(identifier), 'state': 'discarded'}
            result = staging.control(owner, int(identifier), action)
            return {'id': int(identifier) if action == 'pause' else result,
                    'state': result if action == 'pause' else 'pending'}
        check(queue.running and not bot._stopping, "Bot 队列尚未就绪")
        if op == "clone-media":
            check(p.get("confirmed") is True, "请确认切换媒体发送方式")
            bot.set_clone_media_mode(p.get("mode"), p.get("previous"))
            return {"ok": True}
        if op == "listener-engine":
            check(p.get("confirmed") is True, "请确认切换监听引擎")
            await bot.switch_listener(p.get("engine"), p.get("previous"))
            return {"ok": True}
        if op == "sync-pacing":
            target = numeric_channel(str(p["target"])) if "target" in p else 0
            check(type(p.get("previous")) is int, "请重新打开自动同步设置，核对当前值后再保存。")
            bot.set_sync_pacing(target, p.get("seconds"), previous=p["previous"])
            return {"ok": True}
        if op == "channel-pair":
            action = p.get("action")
            check(action in ("add", "edit", "toggle", "delete", "activate", "deactivate"), "无效的频道配对操作")
            check(p.get("confirmed") is True, "请确认频道配对操作")
            source = numeric_channel(str(p.get("source", "")))
            target = numeric_channel(str(p.get("target", "")))
            if action not in ("activate", "deactivate"):
                check(source, "请选择有效的源频道")
            if action in ("add", "edit"):
                check(target, "请选择有效的目标频道")
            source_title, target_title = p.get("source_title", ""), p.get("target_title", "")
            check(all(isinstance(title, str) and len(title) <= 256 for title in (source_title, target_title)),
                  "识别到的频道名称无效")
            bot.change_channel_pair(action, source, target, expected=p.get("revision"),
                                    source_title=source_title, target_title=target_title)
            return {"ok": True}
        if op == "acknowledge-damage":
            check(owner is not None and p.get("confirmed") is True, "请由管理员确认已核对备份。")
            bot.admission_alerts.acknowledge_damage(p.get("backup"), owner)
            return True
        if op == "clear-mappings":
            check(p.get("confirmed") is True, "请确认清理全部源帖映射")
            return {"removed": await bot.clear_monitor_mappings(deadline=deadline)}
        if op == "mapping-retention":
            check(p.get("confirmed") is True, "请确认保存映射保留天数。")
            await bot.set_monitor_mapping_retention(p.get("days"), previous=p.get("previous"), deadline=deadline)
            return {"ok": True}
        if op == "clear-held-edit":
            check(p.get("confirmed") is True, "请确认清理待映射编辑。")
            identifier = str(p.get("id", ""))
            check(re.fullmatch(r"[1-9][0-9]{0,18}", identifier) and int(identifier) < 2**63, "无效的任务 ID")
            queue.clear_held_edit(int(identifier))
            return {"ok": True}
        if op == "queue-cleanup":
            categories = p.get("categories")
            if p.get("confirmed") is True:
                removed = await queue.confirm_queue_cleanup(categories, p.get("snapshot"))
                return {"removed": removed, "total": sum(removed.values())}
            candidates, snapshot = queue.queue_cleanup(categories)
            counts = {kind: len(ids) for kind, ids in candidates.items()}
            return {"counts": counts, "total": sum(counts.values()), "snapshot": snapshot}
        if op == "preview-channel":
            cid, title = await bot.resolve_channel(p.get("channel", ""))
            return {
                "channel": str(cid),
                "title": title,
                "name": bot.channel_names.get(cid, ""),
            }
        if op == "submit":
            epoch = queue.admission_epoch
            key = p.get("key")
            check(
                isinstance(key, str) and re.fullmatch(r"[a-f0-9-]{32,36}", key),
                "缺少提交标识",
            )
            target = bot.target_chat_id
            check(
                target
                and numeric_channel(str(p.get("target", "")))
                == bot.normalize_source_chat_id(target),
                "目标频道已改变，请重新确认",
            )
            link = p.get("src", "")
            ref = parse_reference(link)
            check(
                ref.post is not None,
                "这里需要具体帖子链接，请粘贴带消息 ID 的原帖链接。",
            )
            check(
                isinstance(link, str)
                and len(link) <= 256
                and bot.extract_link(link) == link,
                "请输入完整有效的源帖链接",
            )
            check(p.get("kind") in ("link", "range"), "未知任务类型")
            opts = {}
            if p["kind"] == "range":
                source = link
                if isinstance(ref.peer, str):
                    resolved, _ = await bot.resolve_channel(link)
                    source = f"https://t.me/c/{resolved}/{ref.post}"
                channel, first, last, err = self.core.parse_export_range_args(
                    ["/export_range", source, str(p.get("end", ""))]
                )
                check(
                    not err and not link.endswith("?single") and last - first < 500,
                    "范围需同源、升序且不超过 500 个 ID",
                )
                opts.update(
                    mode="export_range",
                    message_ids=[first, last],
                    source_chat_id=channel,
                )
            check(target == bot.target_chat_id, "目标频道已改变，请重新确认")
            if deadline is not None and monotonic() >= deadline:
                raise TimeoutError
            job_id = await queue.add_task(
                None, link, None, 0, target_chat_id=target, web_key=key,
                admission_epoch=epoch, **opts,
            )
            check(job_id is not None, queue.admission_error(admission_epoch=epoch))
            return job_id
        if op == "target":
            target = self.core.parse_chat_id(str(p.get("target", "")))
            check(target, "目标频道 ID 无效")
            if "previous" in p:
                check(
                    p["previous"] == str(bot.target_chat_id or ""),
                    "目标已改变，请刷新重试",
                )
            name = p.get("name")
            bot.update_channels(
                target=target,
                names={target: name} if name is not None and name != "" else None,
            )
        elif op == "channel-name":
            channel = self.core.parse_chat_id(str(p.get("channel", "")))
            check(channel and isinstance(p.get("name"), str), "频道 ID 或备注无效")
            if "previous" in p:
                old_name = bot.channel_names.get(
                    bot.normalize_source_chat_id(channel), ""
                )
                check(old_name == p["previous"], "备注已改变，请刷新重试")
            bot.update_channels(names={channel: p["name"]})
        elif op in ("add-source", "remove-source"):
            channel = self.core.parse_monitor_chat_id(str(p.get("source", "")))
            check(channel, "请填写源频道数字 ID")
            if op == "add-source":
                name = p.get("name")
                changed = bot.add_monitor_chat_id(channel, name if name != "" else None)
            else:
                changed = bot.remove_monitor_chat_id(channel)
            check(
                changed,
                "该频道已在监听列表中"
                if op == "add-source"
                else "该频道不在监听列表中",
            )
        elif op == "resolve":
            job = int(p["id"])
            changed = queue.journal.resolve_reviews(
                [job], current_id=getattr(queue.current_task, "job_id", None)
            )
            check(changed, "任务不是待核对状态")
        elif op in ("resolve-copy", "retry-edit"):
            check(owner is not None and p.get("confirmed") is True, "请在任务详情中确认操作。")
            identifier = str(p.get("id", ""))
            check(re.fullmatch(r"[1-9][0-9]{0,18}", identifier) and int(identifier) < 2**63, "无效的任务 ID")
            if op == "retry-edit":
                return {"notice": bot.retry_edit(int(identifier))}
            return {"notice": bot.resolve_copy(int(identifier), p.get("action"), owner)}
        else:
            raise ValueError("不支持此操作")


class Handler(BaseHTTPRequestHandler):
    def log_request(self, code="-", size="-"):
        pass  # Do not log URLs, user input or credentials.

    def reply(self, n, body, mime="application/json; charset=utf-8", cookie=None):
        data = (
            body
            if isinstance(body, bytes)
            else json.dumps(body, ensure_ascii=False).encode()
        )
        self.send_response(n)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'",
        )
        if cookie is not None:
            self.send_header("Set-Cookie", cookie)
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def allowed(self):
        authority = self.headers.get("Host", "")
        valid_host = re.fullmatch(re.escape(self.server.vps_ip) + r"(?::[0-9]{1,5})?", authority)
        if len(self.headers.get_all("Host", [])) != 1 or not valid_host:
            self.reply(403, {"error": "不允许的 Host"})
            return False
        return True

    def token(self):
        return web_sessions.cookie_token(self.headers.get("Cookie"))

    def session(self):
        return SESSIONS.csrf(self.token(), self.server.console.bot.admin_panel.allowed)

    def identity(self):
        return SESSIONS.identity(self.token(), self.server.console.bot.admin_panel.allowed)

    def make_cookie(self, token, age=None):
        value = f"{web_sessions.COOKIE}={token}; Path=/; HttpOnly; SameSite=Strict; Secure"
        return value if age is None else value + f"; Max-Age={age}"

    def staged_media(self, file_id, *, download=False):
        staging = getattr(self.server.console.bot, "file_staging", None)
        try:
            item = staging.get(file_id) if staging else None
            if not item or item["mime"] not in PREVIEW_TYPES:
                return self.reply(404, {"error": "媒体文件不存在"})
            stream = staging.open_media(item)
        except (OSError, sqlite3.Error):
            return self.reply(404, {"error": "媒体文件暂不可用"})
        with stream:
            size = item["size"]
            ranges = self.headers.get_all("Range", [])
            try:
                if len(ranges) > 1:
                    raise ValueError("只支持一个媒体字节范围")
                start, end = media_range(ranges[0] if ranges else None, size)
            except ValueError:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{size}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(206 if ranges else 200)
            self.send_header("Content-Type", item["mime"])
            self.send_header("Content-Length", str(end - start + 1))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cross-Origin-Resource-Policy", "same-origin")
            if download:
                self.send_header("Content-Disposition", "attachment; filename*=UTF-8''" + quote(item["name"], safe=""))
            if ranges:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            if self.command == "HEAD":
                return
            stream.seek(start)
            remaining = end - start + 1
            try:
                while remaining:
                    chunk = stream.read(min(remaining, 256 * 1024))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
            except (ConnectionError, TimeoutError):
                pass  # Seeking and closing the player routinely abort a previous request.

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        if not self.allowed():
            return
        url = urlsplit(self.path)
        path = url.path
        if path == "/api/auth/session":
            csrf = self.session()
            return self.reply(
                200,
                {"authenticated": bool(csrf), "csrf": csrf},
            )
        identity = None
        if path in ("/api/state", "/api/storage", "/api/queue-task", "/api/download-history"):
            identity = self.identity()
            if not identity:
                return self.reply(401, {"error": "请先登录工作台"})
        elif (path.startswith("/api/") or path == "/health") and not self.session():
            return self.reply(401, {"error": "请先登录工作台"})
        if path == "/api/staged-files":
            values = parse_qs(url.query, keep_blank_values=True).get("page", ["1"])
            if len(values) != 1 or not re.fullmatch(r"[1-9][0-9]{0,8}", values[0]):
                return self.reply(400, {"error": "页码必须是正整数"})
            staging = getattr(self.server.console.bot, "file_staging", None)
            try:
                items, page, total = staging.files(preview=True, page=int(values[0]) - 1) if staging else ([], 0, 0)
            except (OSError, sqlite3.Error):
                return self.reply(503, {"error": "文件暂存区暂不可用"})
            return self.reply(200, {
                "configured": staging is not None, "page": page + 1, "total": total,
                "pages": max(1, (total + PREVIEW_PAGE_SIZE - 1) // PREVIEW_PAGE_SIZE),
                "items": [{key: item[key] for key in ("id", "name", "size", "mime")} for item in items],
            })
        if path.startswith("/api/staged-media/"):
            return self.staged_media(path.removeprefix("/api/staged-media/"), download=url.query == "download=1")
        if path == "/api/storage":
            try:
                return self.reply(200, self.server.console.dispatch("storage", owner=identity[0]))
            except TimeoutError:
                if self.identity() != identity:
                    return self.reply(401, {"error": "请重新登录工作台"})
                cached = self.server.console.bot.admission_alerts.cached_diagnostic
                if cached:
                    warning = '当前检测超时，以下为上次检测结果。' + cached['warning']
                    return self.reply(200, dict(cached, warning=warning))
                return self.reply(503, {"error": "存储检测超时"})
            except ValueError as exc:
                return self.reply(401, {"error": str(exc)})
        if path == "/api/state":
            params = {key: values[0] if len(values) == 1 else ""
                      for key, values in parse_qs(url.query, keep_blank_values=True).items()
                      if key in ("queue_filter", "queue_page", "queue_status", "queue_size", "day_start", "compact",
                                 "queue_route")}
            try:
                return self.reply(200, self.server.console.dispatch("state", params, owner=identity[0]))
            except (TimeoutError, sqlite3.Error, OSError):
                return self.reply(503, {"error": "队列暂不可用"})
            except ValueError as exc:
                status = 401 if not self.identity() else 400
                return self.reply(status, {"error": str(exc)})
        if path == "/api/queue-task":
            query = parse_qs(url.query)
            params = {key: query[key][0] for key in ('type', 'id') if len(query.get(key, ())) == 1}
            try:
                return self.reply(200, self.server.console.dispatch("queue-task", params, owner=identity[0]))
            except ValueError as exc:
                return self.reply(400, {"error": str(exc)})
            except (TimeoutError, sqlite3.Error, OSError):
                return self.reply(503, {"error": "任务详情暂不可用"})
        if path == "/api/download-history":
            pages = parse_qs(url.query, keep_blank_values=True).get('page', ['1'])
            try:
                check(len(pages) == 1, '请指定一个页码')
                return self.reply(200, self.server.console.dispatch('download-history', {'page': pages[0]},
                                                                    owner=identity[0]))
            except ValueError as exc:
                return self.reply(400, {"error": str(exc)})
            except (TimeoutError, sqlite3.Error, OSError):
                return self.reply(503, {"error": "下载记录暂时无法读取，请刷新重试。"})
        if path == "/api/mappings":
            pages = parse_qs(url.query, keep_blank_values=True).get("page", ["1"])
            if len(pages) != 1:
                return self.reply(400, {"error": "请指定一个页码"})
            try:
                return self.reply(200, self.server.console.dispatch("mappings", {"page": pages[0]}))
            except ValueError as exc:
                return self.reply(400, {"error": str(exc)})
            except (TimeoutError, sqlite3.Error, OSError):
                return self.reply(503, {"error": "同步映射暂不可用"})
        if path == "/health":
            return self.reply(200, {"mode": "live", "version": VERSION})
        files = {
            "/": ("index.html", "text/html; charset=utf-8"),
            "/ui.css": ("ui.css", "text/css"),
            "/app.js": ("app.js", "application/javascript"),
            "/glass.css": ("glass.css", "text/css"),
            "/prism.svg": ("prism.svg", "image/svg+xml"),
            "/vendor/artplayer.js": ("vendor/artplayer.js", "application/javascript"),
            "/vendor/icons.js": ("vendor/icons.js", "application/javascript"),
            "/login": ("index.html", "text/html; charset=utf-8"),
        }
        if path not in files:
            return self.reply(404, {"error": "页面不存在"})
        f, m = files[path]
        self.reply(200, (ROOT / "static" / f).read_bytes(), m)

    def do_POST(self):
        if not self.allowed():
            return
        origin = self.headers.get("Origin")
        same_origin = not origin or origin == "https://" + self.headers["Host"]
        if (
            self.headers.get("X-Relay-Request") != "1"
            or self.headers.get_content_type() != "application/json"
            or not same_origin
        ):
            return self.reply(403, {"error": "跨站请求已拒绝"})
        if not self.path.startswith("/api/"):
            return self.reply(404, {"error": "未知接口"})
        try:
            n = int(self.headers.get("Content-Length", 0))
            check(0 < n <= 8192, "请求大小不合法")
            p = json.loads(self.rfile.read(n))
            check(isinstance(p, dict), "请求格式不正确")
            if self.path == "/api/auth/bot-link":
                code = p.get("code")
                token, csrf = (SESSIONS.redeem(code, self.server.console.bot.admin_panel.allowed)
                               if isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9_-]{43}", code)
                               else (None, None))
                if not token:
                    return self.reply(401, {"error": "登录链接已失效，请回 Bot 获取新链接。"})
                return self.reply(200, {"csrf": csrf}, cookie=self.make_cookie(token))
            owner = None
            if self.path in ("/api/download-control", "/api/resolve-copy", "/api/retry-edit",
                             "/api/acknowledge-damage") or self.path in HISTORY_WRITE_ERRORS:
                identity = self.identity()
                owner, csrf = identity if identity else (None, None)
            else:
                csrf = self.session()
            if csrf is None:
                return self.reply(401, {"error": "请重新登录工作台"})
            if not hmac.compare_digest(
                csrf.encode(), self.headers.get("X-CSRF-Token", "").encode()
            ):
                return self.reply(403, {"error": "会话校验失败，请刷新页面"})
            if self.path == "/api/auth/logout":
                SESSIONS.revoke(self.token())
                return self.reply(200, {"ok": True}, cookie=self.make_cookie("", 0))
            if self.path.startswith("/api/login/"):
                return self.reply(
                    200,
                    accounts.manager.command(
                        self.path[11:],
                        p,
                        self.server.console.data,
                        self.server.console.bot.tdl.tdl_path,
                    ),
                )
            result = (self.server.console.dispatch(self.path[5:], p, owner=owner) if owner is not None
                      else self.server.console.dispatch(self.path[5:], p))
            self.reply(200, result if self.path in HISTORY_WRITE_ERRORS or self.path in (
                "/api/preview-channel", "/api/clear-mappings", "/api/channel-pair", "/api/download-control",
                "/api/listener-engine", "/api/clone-media", "/api/sync-pacing", "/api/mapping-retention", "/api/clear-held-edit", "/api/resolve-copy",
                "/api/queue-cleanup", "/api/retry-edit")
                       else {"id": result})
        except TimeoutError:
            self.reply(503, {"error": "请求超时，请刷新核对操作结果。"})
        except (sqlite3.Error, OSError):
            self.reply(503, {"error": HISTORY_WRITE_ERRORS.get(self.path, "服务忙或存储不可用，请刷新核对状态")})
        except (ValueError, KeyError, TypeError) as e:
            self.reply(400, {"error": str(e)})
