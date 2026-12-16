"""Bounded, read-only rendering of the Telegram task queue."""

from functools import partial
from itertools import islice
import math
import sqlite3
import time

from forward_records import post_channel_url, post_url

MODE_LABELS = {'clone': '手动转发', 'export_range': '批量转发',
               'monitor_copy': '自动复制', 'monitor_edit': '自动编辑'}
QUEUE_FILTERS = {'all': '全部', 'forward': '转发', 'download': '下载', 'review': '待核对', 'held': '待映射编辑'}
QUEUE_CLEANUP_LABELS = {'review': '普通待核对', 'held': '待映射编辑'}
FORWARD_STATES = {'current_task': '执行中', 'tdl_steps': '等待 TDL', 'queued': '排队中', 'retry': '定时重试',
                  'albums': '收集相册', 'peer': '等待频道实体', 'store': '等待存储恢复'}
DOWNLOAD_STATES = {'pending': '排队中', 'working': '执行中', 'pausing': '正在暂停', 'paused': '已暂停',
                   'done': '已完成', 'failed': '失败'}
QUEUE_ICONS = {'active': '▶️', 'waiting': '⏳', 'held': '✏️', 'paused': '⏸',
               'review': '⚠️', 'done': '✅', 'failed': '❌'}
QUEUE_TEXT_LIMIT = 3800  # UTF-16 code units; leave headroom below Telegram's limit.


def mode_label(mode):
    return MODE_LABELS.get(mode, mode or '转发')


def forward_progress(category, task):
    reason = task.get('wait_reason', '')
    seconds = task['ready_in']
    if category == 'retry':
        retry = f'{seconds} 秒后重试' if seconds else '即将重试'
        return f'{reason} · {retry}' if reason else retry
    if category == 'albums':
        return f"已收 {task['count']} 条 · {seconds} 秒后检查相册"
    if category == 'peer' and task['waiting_for_album'] and seconds:
        return f'{reason} · {seconds} 秒后重新核对'
    if category == 'current_task':
        return '已运行 ' + format_duration(task['elapsed'])
    return reason


def forward_row(category, task):
    state = '等待相册补齐' if category == 'peer' and task['waiting_for_album'] else FORWARD_STATES[category]
    if task.get('blocked_by'):
        state = '等待前序'
    active = category == 'current_task' or (category == 'tdl_steps' and task['tdl_running'])
    if category == 'tdl_steps' and active:
        state = 'TDL 执行中'
    return dict(type='forward', id=task['job_id'], label=mode_label(task['mode']),
                status=state, bucket='active' if active else 'waiting',
                source=task['source_label'], target=task['target_label'], link=task['link'],
                target_url=post_channel_url(task['target_chat_id']),
                range=task['range'], count=task['count'], progress=forward_progress(category, task),
                blocked_by=task.get('blocked_by'),
                retry_in=task['ready_in'] if category == 'retry' else None,
                wait_reason=task.get('wait_reason', ''))


def review_row(bot, row, evidence=None):
    target = row['target_chat_id']
    members = (evidence or {}).get('members')
    target_posts = [url for _, mid in members or () if (url := post_url(target, mid, (evidence or {}).get('album')))]
    if evidence and not target_posts and evidence.get('success'):
        url = post_url(target, evidence.get('target_message_id'), evidence.get('album'))
        if url:
            target_posts.append(url)
    hint = row.get('pause_reason') or ''
    recovering = isinstance((row.get('manual_meta') or {}).get('tdl_attempt'), dict)
    if recovering:
        hint = '后台正在恢复手动转发回执，请等待核对完成，勿重复发送。'
    if row.get('boundary_review'):
        action = '启动监听' if row['boundary_review'] == 'bootstrap' else '停止任务'
        count = ' <相册实际项数>' if row.get('grouped_id') is not None else ''
        reason = '旧频道游标缺少消息边界' if row['boundary_review'] == 'gap' else f'发布时间与{action}同秒'
        hint = f'{reason}。核实原帖后，在 Telegram Bot 发送 /queue confirm {row["job_id"]}{count}。'
    job = row['job_id']
    active = any(task.job_id == job for task in bot.task_queue.active_tasks())
    ordered = bot.task_queue.journal.ordered and row.get('mode') == 'monitor_copy'
    retry_edit = False
    if row.get('mode') == 'monitor_edit' and row.get('retry_safe') and not active:
        try:
            bot.retryable_edit(row)
        except ValueError as exc:
            hint = str(exc)
        else:
            retry_edit = True
    can_retry = False
    progress = ''
    blocked_by = None
    if ordered:
        head, backlog = bot.task_queue.journal.copy_heads()[target]
        if head != job:
            blocked_by = head
        progress = f'目标频道暂停，后续 {backlog} 项' if head == job else f'等待前序任务 #{head} 完成'
        if not hint:
            hint = '核对后可在 Bot 绑定已有目标帖，或确认跳过本帖。'
        if row.get('retry_safe') and not active:
            can_retry = bot.delivery_review.can_retry(bot.review_copy_task(job))
    return dict(type='forward', id=row['job_id'], label=mode_label(row.get('mode')),
                status='后台核对中' if recovering else '待核对', bucket='review',
                source=bot.source_channel_label(row['link'], row.get('source_chat_id')),
                target=bot.channel_label(target), target_url=post_channel_url(target), link=row['link'],
                target_posts=target_posts, confirmed=sum(mid > 0 for _, mid in members) if members else None,
                count=len(members) if members else None, progress=progress,
                recovering_receipt=recovering, can_resolve=not (ordered or active or recovering),
                can_retry=can_retry, can_retry_edit=retry_edit,
                can_skip=ordered and not active,
                resolution_hint=hint, blocked_by=blocked_by)


def held_edit_row(bot, key, edit):
    source, mid, target = key
    link = post_url(source, mid)
    reason = ('原帖已经改过了，Bot 还不知道要更新目标频道里的哪一条帖子。'
              '找到对应的目标帖后，Bot 会自动同步原帖的最新内容。')
    if key in bot.task_queue._early_retry:
        reason = '目标帖已确认，等待存储恢复或前一次编辑完成后自动同步。'
    return dict(type='forward', id=edit.job_id, label=mode_label('monitor_edit'),
                status=QUEUE_FILTERS['held'], bucket='held', source=bot.source_channel_label(link, source),
                target=bot.channel_label(target), target_url=post_channel_url(target), link=link,
                message_id=mid, created_at=edit.created_at, progress='',
                reason=reason)


def forward_task(bot, job):
    queue = bot.task_queue
    review = queue.journal.review(job)
    if review:
        if review.get('mode') == 'monitor_copy':
            task = bot.review_copy_task(job)
            confirmed = bot.delivery_review.confirmed_members(task)
            members = [[mid, confirmed.get(mid, 0)] for mid in bot.delivery_review.members(task)]
            return review_row(bot, review, dict(members=members, album=task.grouped_id is not None))
        if review.get('manual_review_album') is not None:
            return review_row(bot, review, dict(
                members=list(queue.journal.manual_review_members(job).items()),
                album=review['manual_review_album'],
            ))
        evidence = next((row for row in reversed(bot.forward_log.get_all())
                         if row.get('job_id') == job and row.get('to') == review['target_chat_id']), None)
        return review_row(bot, review, evidence)
    for key, edit in queue.held_edits(job_id=job):
        return held_edit_row(bot, key, edit)
    for category, entries in queue.task_groups().items():
        for task, ready_at in entries:
            if task.job_id == job:
                return forward_row(category, queue.describe_task(category, task, ready_at))


def download_row(record, paused, *, detail=False):
    plan = record.plan
    links = plan.get('links') or ([record.link] if record.link else [])
    bounds = plan.get('range')
    kind = ('跨频道多链接' if plan.get('channels', 0) > 1 else '多链接下载') if plan.get('links') else (
        '范围下载' if bounds else '原帖下载')
    channel = plan.get('channel')
    source = ''
    if bounds and channel:
        first, last = bounds
        source = f'{plan["title"]}（{channel}） · 消息 ID：{first}–{last}（含起止）'
        links = list(dict.fromkeys(filter(None, [post_url(channel, first), post_url(channel, last)])))
    elif plan.get('links'):
        source = f'{len(links)} 条原帖链接 · {plan["channels"]} 个频道 · {plan["groups"]} 组相册'
    elif channel:
        source = f'{plan["title"]}（{channel}）'
    state = record.state
    status = DOWNLOAD_STATES.get(state, state)
    if paused and state == 'pending':
        status = '全局暂停，排队等待'
    if paused and state == 'working':
        status = '正在暂停'
    bucket = 'active' if state in ('working', 'pausing') else 'waiting' if state == 'pending' else state
    total = len(plan.get('items', ()))
    progress = record.result if state == 'working' else f'已完成 {record.completed}/{total} 项' if total else ''
    row = dict(type='download', id=record.id, label=kind, status=status, bucket=bucket,
               state=state, source=source, link=links[0] if links else None, progress=progress,
               completed=record.completed, count=total)
    ready = getattr(record, 'ready', 0)
    tdl_ready = getattr(record, 'tdl_ready', 0)
    remaining = math.ceil(max(ready, tdl_ready) - time.time())
    if remaining > 0 and state in ('pending', 'paused', 'failed'):
        if state == 'pending' and not paused:
            row['status'] = '限流等待'
        reason = 'TDL 账号限流' if tdl_ready > ready else 'Telegram 限流'
        wait = f'{reason}，剩余 {remaining} 秒'
        row.update(retry_in=remaining, wait_reason=reason,
                   progress=f'{progress} · {wait}' if progress else wait)
    if detail:
        row.update(links=links, result=record.result, created_at=record.created_at, finished_at=record.finished_at)
    return row


def unified_queue(bot, owner, *, selected='all', status='all', route=None, page=1, page_size=20,
                  snapshot=None, review_total=None):
    queue = bot.task_queue
    snapshot = snapshot if snapshot is not None else queue.snapshot(limit=0)
    if review_total is None:
        review_total, _ = queue.journal.reviews(limit=0)
    staging = getattr(bot, 'file_staging', None)
    paused, download_counts = False, {}
    storage_warning = getattr(staging, 'storage_warning', '') if owner is not None else ''
    if staging is not None and owner is not None:
        try:
            paused = staging.queue_paused()
            download_counts = staging.queue_counts(owner, include_failed=True)
        except sqlite3.Error:
            if not storage_warning:
                raise
    active, waiting = [], []
    if selected in ('all', 'forward'):
        for category, entries in queue.task_groups().items():
            for task, ready_at in entries:
                if route is not None and (task.source_chat_id, task.target_chat_id) != route:
                    continue
                running = category == 'current_task' or (category == 'tdl_steps' and task.job_id in queue._tdl_running)
                (active if running else waiting).append((category, task, ready_at))

    def forwards(entries, offset, limit):
        return [forward_row(category, queue.describe_task(category, task, ready_at))
                for category, task, ready_at in islice(entries, offset, offset + limit)]

    def downloads(states, offset, limit):
        return [download_row(record, paused) for record in staging.queue_jobs(owner, states, limit, offset)]

    def reviews(offset, limit):
        return [review_row(bot, item)
                for item in queue.journal.reviews(limit=limit, offset=offset, route=route)[1]]

    def held_edits(offset, limit):
        return [held_edit_row(bot, key, edit)
                for key, edit in queue.held_edits(offset=offset, limit=limit)]

    download_active = download_counts.get('working', 0) + download_counts.get('pausing', 0)
    download_waiting = download_counts.get('pending', 0)
    download_paused = download_counts.get('paused', 0)
    show_downloads = selected in ('all', 'download')
    show_reviews = selected in ('all', 'forward', 'review')
    matching_reviews = review_total
    if route is not None:
        matching_reviews, _ = queue.journal.reviews(limit=0, route=route)
    buckets = [
        ('active', len(active), partial(forwards, active)),
        ('active', download_active if show_downloads else 0, partial(downloads, ('working', 'pausing'))),
        ('waiting', len(waiting), partial(forwards, waiting)),
        ('waiting', download_waiting if show_downloads else 0, partial(downloads, ('pending',))),
        ('paused', download_paused if show_downloads else 0, partial(downloads, ('paused',))),
        ('review', matching_reviews if show_reviews else 0, reviews),
        ('failed', download_counts.get('failed', 0) if show_downloads else 0, partial(downloads, ('failed',))),
        ('held', snapshot['counts']['early_edits'] if selected == 'held' else 0, held_edits),
    ]
    # Keep tab counts scoped to the selected type, before status filtering and pagination.
    tab_counts = {}
    for bucket, size, _ in buckets:
        tab_counts[bucket] = tab_counts.get(bucket, 0) + size
    tab_counts['all'] = sum(tab_counts.values())
    total = tab_counts[status]
    pages = max(1, (total + page_size - 1) // page_size)
    page = min(max(1, page), pages)
    offset = (page - 1) * page_size
    tasks = []
    for bucket, size, load in buckets:
        if status != 'all' and bucket != status:
            continue
        if offset >= size:
            offset -= size
            continue
        tasks.extend(load(offset, min(size - offset, page_size - len(tasks))))
        if len(tasks) == page_size:
            break
        offset = 0

    counts = snapshot['counts']
    pending = ('queued', 'retry', 'albums', 'peer', 'store')
    return dict(items=tasks, page=page, pages=pages, total=total, counts=dict(
        active=int(snapshot['current_task'] is not None) + snapshot.get('tdl_running', 0) + download_active,
        waiting=sum(counts[k] for k in pending) + snapshot.get('tdl_count', 0) - snapshot.get('tdl_running', 0)
                + download_waiting,
        paused=download_paused, review=review_total),
        tab_counts=tab_counts, failed_downloads=download_counts.get('failed', 0),
        held_edits=counts.get('early_edits', 0), followups=counts.get('followup', 0),
        forward_stopping=snapshot['stopping'], download_paused=paused, downloads_configured=staging is not None,
        download_storage_warning=storage_warning)


def queue_excerpt(text, limit=80):
    text = ' '.join(text.splitlines())
    return text if len(text) <= limit else text[:limit - 1] + '…'


def format_duration(seconds):
    seconds = max(0, int(seconds))
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f'{hours}小时{minutes}分'
    if minutes:
        return f'{minutes}分{seconds}秒'
    return f'{seconds} 秒'


def _task_label(task):
    mode = task['mode']
    label = f"#{task['job_id']} {MODE_LABELS.get(mode, queue_excerpt(mode, 24))}"
    if task['range']:
        first, last = task['range']
        label += f' {first}–{last}'
    elif mode == 'monitor_copy' and task['count'] and task['count'] > 1:
        label += f" {task['count']} 条"
    return label


def _task_row(category, task, index):
    text = _task_label(task)
    progress = forward_progress(category, task)
    source = queue_excerpt(task['link']) + f" · {task['source_label']}"
    target = task['target_label']
    if category == 'queued':
        return f"{index}. {text} · {source} → {target} · 已等 {format_duration(task['age'])} · {progress}"
    if category == 'retry':
        attempts = []
        if task['retries']:
            attempts.append(f"第 {task['retries']} 次")
        if task['store_retries']:
            attempts.append(f"映射库第 {task['store_retries']} 次")
        return ' · '.join([text, *attempts, progress, f'{source} → {target}'])
    if category == 'albums':
        return f"#{task['job_id']} {progress} · {source} → {target}"
    if category == 'peer':
        reason = '等待相册补齐' if task['waiting_for_album'] else '等待频道实体'
        text += f' · {reason}'
    if progress:
        text += f' · {progress}'
    return f'{text} · {source} → {target}'


def render_queue_status(snapshot, review_text):
    counts, current = snapshot['counts'], snapshot['current_task']
    state = '正在停止' if snapshot['stopping'] else '运行中' if snapshot['running'] else '已停止'
    breakdown = [f'{label} {counts[key]}' for key, label in (
        ('queued', '排队'), ('retry', '定时重试'), ('albums', '收集相册'),
        ('peer', '等待频道 / 相册'), ('store', '等待存储'), ('early_edits', '待映射编辑'),
    )]
    if counts['followup']:
        breakdown.append(f"后续编辑 {counts['followup']}")
    tdl_count = snapshot.get('tdl_count', 0)
    if tdl_count:
        breakdown.append(f'TDL {tdl_count}')
    heading = [f"📋 转发队列状态\n运行状态：{state}\n共 {sum(counts.values()) + tdl_count} 项：" + ' · '.join(breakdown)]
    if current:
        count = '尚未确认' if current['count'] is None else f"{current['count']} 条"
        lines = [f"▶️ 正在处理 {_task_label(current)} · 已运行 {format_duration(current['elapsed'])}",
                 f"源：{current['source_label']}", f"源帖：{queue_excerpt(current['link'])}",
                 f"目标：{current['target_label']} · 消息数：{count}"]
        if current['followup']:
            lines.append('另有 1 次后续编辑已合并，将读取源帖最新内容。')
        heading.append('\n'.join(lines))

    sections = []
    if tdl_count:
        rows = [_task_row('tdl_steps', task, i) + (' · 执行中' if task['tdl_running'] else ' · 等待中')
                for i, task in enumerate(snapshot['tdl_steps'], 1)]
        sections.append(('tdl_steps', 'TDL 步骤', tdl_count, rows))
    for key, title in (
        ('queued', '⏳ 排队中'), ('retry', '🔁 定时重试'), ('albums', '📸 收集相册'),
        ('peer', '🕓 等待频道实体 / 相册补齐（等待相关源更新或定时核对；可用 /tdlstop 清除）'),
        ('store', '🔒 等待存储恢复（可用 /tdlstop 停止等待）'),
    ):
        if counts[key]:
            rows = [_task_row(key, t, i) for i, t in enumerate(snapshot[key], 1)]
            sections.append((key, title, counts[key], rows))
    footer = []
    if any(task['waiting_for_album'] for task in snapshot['peer']):
        footer.append('源相册已发完但目标未收到？核对实际项数后，用 /queue album <任务ID> <项数> 重新核对并入队。')
    if counts['early_edits']:
        footer.append(f"✏️ 待映射编辑：{counts['early_edits']} 项（建立映射后自动同步，也可从任务详情逐条清理）")
        if snapshot.get('retrying_held'):
            footer.append('正在重新核对已建立映射的编辑，存储恢复后自动继续。')
    if review_text:
        footer.append(review_text)

    def render():
        blocks = []
        for key, title, total, rows in sections:
            if key == 'queued':
                title += f'（按执行顺序，显示前 {len(rows)} 项）' if rows else '（按执行顺序）'
            omitted = [f'…还有 {total - len(rows)} 项'] if total > len(rows) else []
            blocks.append('\n'.join([title + '：', *rows, *omitted]))
        return '\n\n'.join([*heading, *blocks, *footer])

    text = render()
    # Trim whole rows, starting with the FIFO, never cutting the review page or its cursor.
    for minimum in (1, 0):
        for _, _, _, rows in sections:
            while len(rows) > minimum and len(text.encode('utf-16-le')) // 2 > QUEUE_TEXT_LIMIT:
                rows.pop()
                text = render()
    return text
