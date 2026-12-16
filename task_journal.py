"""Persistent admissions for one bot process. Never store events, peers, or credentials."""
import json
import sqlite3
import time
from pathlib import Path


from channel_input import numeric_channel

HELD_EDIT_KEY = ("json_extract(payload,'$.source_chat_id'), json_extract(payload,'$.message_ids[0]'), "
                 "json_extract(payload,'$.target_chat_id')")

FIELDS = ('link', 'status_msg_id', 'chat_id', 'target_chat_id', 'created_at', 'grouped_id',
          'mode', 'origin', 'message_ids', 'source_chat_id', 'retries', 'store_retries', 'ready_at', 'observer',
          'verify_edit', 'edit_media_intent', 'refused_role', 'album_event_ids', 'manual_meta', 'copy_receipts',
          'source_date', 'pause_reason', 'retry_safe', 'edit_ready_at', 'rejected_route', 'retry_ready_at',
          'sync_wait_forwarding', 'boundary_review',
          'last_edit_at', 'manual_review_album', 'auto_tdl_attempt', 'retry_reason', 'retry_edit_binding')


class SyncWriteDeferred(Exception):
    def __init__(self, ready_at, *, forwarding=None):
        super().__init__(ready_at)
        self.ready_at = ready_at
        self.forwarding = forwarding


class TaskJournal:
    def __init__(self, map_path):
        self.path = Path(str(map_path) + '.queue.sqlite3')
        self.db = None
        self.ordered = False
        self._heads_version = -1

    def open(self):
        if self.db is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self.path)
            try:
                db.execute('CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, '
                           'state TEXT NOT NULL, payload TEXT NOT NULL)')
                db.execute("CREATE INDEX IF NOT EXISTS boundary_review_by_route ON jobs("
                           "json_extract(payload,'$.source_chat_id'),json_extract(payload,'$.target_chat_id')) "
                           "WHERE state='review' AND json_extract(payload,'$.boundary_review') IS NOT NULL")
                db.execute('CREATE INDEX IF NOT EXISTS jobs_by_state ON jobs(state)')
                db.execute(f"CREATE INDEX IF NOT EXISTS early_by_post ON jobs({HELD_EDIT_KEY}) WHERE state='early'")
                db.execute('CREATE TABLE IF NOT EXISTS channel_update_pts(listener TEXT NOT NULL, '
                           'channel INTEGER NOT NULL, pts INTEGER NOT NULL, post_id INTEGER NOT NULL DEFAULT 0, '
                           'bootstrap_since INTEGER, first_since INTEGER, PRIMARY KEY(listener,channel))')
                cursor_columns = {row[1] for row in db.execute('PRAGMA table_info(channel_update_pts)')}
                if 'post_id' not in cursor_columns:
                    db.execute('ALTER TABLE channel_update_pts ADD COLUMN post_id INTEGER NOT NULL DEFAULT 0')
                if 'bootstrap_since' not in cursor_columns:
                    db.execute('ALTER TABLE channel_update_pts ADD COLUMN bootstrap_since INTEGER')
                if 'first_since' not in cursor_columns:
                    # A completed first scan clears bootstrap_since, but later updates can
                    # still share the activation second. Never infer a date from a legacy PTS.
                    with db:
                        db.execute('BEGIN IMMEDIATE')
                        db.execute('ALTER TABLE channel_update_pts ADD COLUMN first_since INTEGER')
                        db.execute('UPDATE channel_update_pts SET first_since=bootstrap_since '
                                   'WHERE bootstrap_since IS NOT NULL')
                db.execute('CREATE TABLE IF NOT EXISTS channel_stop_pts(listener TEXT NOT NULL, '
                           'channel INTEGER NOT NULL, pts INTEGER NOT NULL, post_id INTEGER NOT NULL DEFAULT 0, '
                           'stopped_at INTEGER, PRIMARY KEY(listener,channel))')
                stop_columns = {row[1] for row in db.execute('PRAGMA table_info(channel_stop_pts)')}
                if 'post_id' not in stop_columns:
                    db.execute('ALTER TABLE channel_stop_pts ADD COLUMN post_id INTEGER NOT NULL DEFAULT 0')
                    db.execute('UPDATE channel_stop_pts SET post_id=coalesce((SELECT current.post_id '
                               'FROM channel_update_pts AS current WHERE current.listener=channel_stop_pts.listener '
                               'AND current.channel=channel_stop_pts.channel AND current.pts=channel_stop_pts.pts '
                               'AND current.bootstrap_since IS NULL),0)')
                if 'stopped_at' not in stop_columns:
                    db.execute('ALTER TABLE channel_stop_pts ADD COLUMN stopped_at INTEGER')
                db.execute('CREATE TABLE IF NOT EXISTS tdl_channel_stops (channel INTEGER PRIMARY KEY, stopped_at INTEGER NOT NULL)')
                db.execute('CREATE TABLE IF NOT EXISTS manual_members(job INTEGER, source INTEGER, result INTEGER, '
                           'PRIMARY KEY(job,source))')
                db.execute('CREATE TABLE IF NOT EXISTS admin_panels(bot INTEGER, owner INTEGER, mid INTEGER, '
                           'kind TEXT NOT NULL, active INTEGER NOT NULL, PRIMARY KEY(bot,owner,mid))')
                db.execute('CREATE TABLE IF NOT EXISTS admin_panel_replies(bot INTEGER, owner INTEGER, mid INTEGER, '
                           'PRIMARY KEY(bot,owner,mid))')
                # Older versions held marker jobs outside the normal review lifecycle.
                with db:
                    if db.execute("SELECT 1 FROM sqlite_master WHERE name='review_holds'").fetchone():
                        db.execute("DELETE FROM jobs WHERE id IN (SELECT job FROM review_holds) "
                                   "AND json_extract(payload,'$.mode')='monitor_copy'")
                        db.execute('DROP TABLE review_holds')
                    db.execute("DELETE FROM jobs WHERE state='wait_marker' OR "
                               "json_extract(payload,'$.flood_marker') IN ('scheduled','automatic')")
                    db.execute("UPDATE jobs SET payload=json_remove(payload,'$.flood_marker') "
                               "WHERE json_type(payload,'$.flood_marker') IS NOT NULL")
                db.execute('CREATE TABLE IF NOT EXISTS boundary_approvals('
                           'source INTEGER NOT NULL,target INTEGER NOT NULL,mid INTEGER NOT NULL,grouped_id INTEGER, '
                           'PRIMARY KEY(source,target,mid)) WITHOUT ROWID')
                db.execute('CREATE TABLE IF NOT EXISTS sync_pacing(target INTEGER PRIMARY KEY, '
                           'seconds INTEGER NOT NULL DEFAULT 0, last_write REAL NOT NULL DEFAULT 0, '
                           'server_until REAL NOT NULL DEFAULT 0, forward_until REAL NOT NULL DEFAULT 0, '
                           'rejected_at REAL NOT NULL DEFAULT 0, forward_rejected_at REAL NOT NULL DEFAULT 0)')
                columns = {row[1] for row in db.execute('PRAGMA table_info(sync_pacing)')}
                for column in ('rejected_at', 'forward_rejected_at'):
                    if column not in columns:
                        db.execute(f'ALTER TABLE sync_pacing ADD COLUMN {column} REAL NOT NULL DEFAULT 0')
            except sqlite3.Error:
                db.close()
                raise
            self.db = db
        return self.db

    def copy_heads(self):
        """One earliest unfinished post per target, including timers, incomplete albums and reviews."""
        db = self.open()
        if db.total_changes != self._heads_version:
            rows = db.execute("""
                WITH posts AS (
                    SELECT id, json_extract(payload,'$.source_chat_id') AS source,
                           json_extract(payload,'$.target_chat_id') AS target,
                           json_extract(payload,'$.message_ids[0]') AS mid,
                           coalesce(nullif(json_extract(payload,'$.source_date'),0),
                                    cast(json_extract(payload,'$.created_at') AS INTEGER),0) AS published
                    FROM jobs WHERE json_extract(payload,'$.mode')='monitor_copy'
                ), ranked AS (
                    SELECT *, row_number() OVER (PARTITION BY target,source ORDER BY mid,id) AS position,
                           count(*) OVER (PARTITION BY target) AS backlog FROM posts
                )
                SELECT target,id,backlog FROM ranked WHERE position=1 ORDER BY published,source,mid,id
            """)
            heads = {}
            for target, job, backlog in rows:
                heads.setdefault(target, (job, backlog - 1))
            self._heads = heads
            self._heads_version = db.total_changes
        return self._heads

    def monitor_states(self, source, target, ids, mode, edit_at, *, connection=None):
        db = self.open() if connection is None else connection
        rows = db.execute("""
            SELECT DISTINCT state FROM jobs WHERE json_extract(payload,'$.mode')=?
            AND json_extract(payload,'$.source_chat_id')=? AND json_extract(payload,'$.target_chat_id')=?
            AND coalesce(json_extract(payload,'$.last_edit_at'),0)>=?
            AND EXISTS (SELECT 1 FROM json_each(payload,'$.message_ids')
                        WHERE value IN (SELECT value FROM json_each(?)))
        """, (mode, source, target, edit_at, json.dumps(ids))).fetchall()
        return {state for state, in rows}

    def pending_copy(self, source, target, mid):
        # A duplicate pending row must never hide a previous dispatch or review.
        count, unsafe = self.open().execute(
            "SELECT count(*), max(state NOT IN ('pending','wait_peer','wait_album','wait_store') "
            "OR json_type(payload,'$.auto_tdl_attempt') IS 'object' "
            "OR json_type(payload,'$.copy_receipts') IS 'array') "
            "FROM jobs WHERE json_extract(payload,'$.mode')='monitor_copy' "
            "AND json_extract(payload,'$.source_chat_id')=? AND json_extract(payload,'$.target_chat_id')=? "
            "AND EXISTS (SELECT 1 FROM json_each(payload,'$.message_ids') WHERE value=?)",
            (source, target, mid),
        ).fetchone()
        return count > 0 and not unsafe

    def sync_pacing(self, target):
        # Channel IDs are positive. Row zero stores the global edit window.
        return self.open().execute(
            'SELECT seconds,last_write,server_until,forward_until,rejected_at,forward_rejected_at '
            'FROM sync_pacing WHERE target=?', (target,)).fetchone() or (0, 0, 0, 0, 0, 0)

    def sync_intervals(self, targets):
        return dict(self.open().execute('SELECT target,seconds FROM sync_pacing '
                                        'WHERE target IN (SELECT value FROM json_each(?))',
                                        (json.dumps(targets),)))

    def set_sync_interval(self, target, seconds, *, previous=None):
        with self.open() as db:
            if previous is not None:
                db.execute('BEGIN IMMEDIATE')
                current = self.sync_pacing(target)[0]
                if type(previous) is not int or current != previous:
                    value = f'{current} 秒' if current else '不等待'
                    raise ValueError(f'设置已改变，当前为{value}。请重新打开设置，核对后再保存。')
            db.execute('INSERT INTO sync_pacing(target,seconds) VALUES(?,?) '
                       'ON CONFLICT(target) DO UPDATE SET seconds=excluded.seconds', (target, seconds))

    def save_sync_write(self, target, last_write):
        with self.open() as db:
            db.execute('INSERT INTO sync_pacing(target,last_write) VALUES(?,?) '
                       'ON CONFLICT(target) DO UPDATE SET last_write=excluded.last_write', (target, last_write))

    def save_sync_wait(self, target, until, rejected_at, *, forwarding=False):
        until_column, attempt_column = ('forward_until', 'forward_rejected_at') if forwarding else (
            'server_until', 'rejected_at')
        with self.open() as db:
            db.execute(f'INSERT INTO sync_pacing(target,{until_column},{attempt_column}) VALUES(?,?,?) '
                       f'ON CONFLICT(target) DO UPDATE SET {until_column}=max({until_column},excluded.{until_column}), '
                       f'{attempt_column}=excluded.{attempt_column}', (target, until, rejected_at))

    def reusable_panel(self, bot, owner):
        row = self.open().execute("SELECT mid FROM admin_panels WHERE bot=? AND owner=? AND active=1 "
                                  "AND kind='panel'", (bot, owner)).fetchone()
        return row[0] if row else 0

    def channel_pts(self, listener, channel):
        row = self.open().execute('SELECT CASE WHEN pts=0 AND bootstrap_since IS NOT NULL THEN NULL ELSE pts END '
                                  'FROM channel_update_pts WHERE listener=? AND channel=?', (listener, channel)).fetchone()
        return row[0] if row else None

    def seed_tdl_channel_cursors(self, listener):
        # A channel's PTS belongs to the channel, independently of the previous listener.
        with self.open() as db:
            db.execute("""
                INSERT OR IGNORE INTO channel_update_pts(listener, channel, pts, post_id, bootstrap_since, first_since)
                SELECT ?, channel, pts, post_id, bootstrap_since, first_since FROM (
                    SELECT *, row_number() OVER (
                        PARTITION BY channel ORDER BY pts DESC, post_id DESC, bootstrap_since
                    ) AS priority
                    FROM channel_update_pts WHERE listener <> ?
                ) WHERE priority = 1
            """, (listener, listener))

    def channel_cursors(self, listener):
        return self.open().execute(
            'SELECT current.channel,current.pts,coalesce(stopped.pts,0),current.post_id,current.bootstrap_since,'
            'current.first_since '
            'FROM channel_update_pts AS current '
            'LEFT JOIN (SELECT channel,max(pts) AS pts FROM channel_stop_pts GROUP BY channel) AS stopped USING(channel) '
            'WHERE current.listener=? '
            'ORDER BY current.channel', (listener,)
        ).fetchall()

    def channel_stop_pts(self, _listener, channel):
        return self.channel_stop_boundary(channel)[0]

    def channel_stop_boundary(self, channel):
        return self.open().execute('SELECT pts,post_id,stopped_at FROM channel_stop_pts WHERE channel=? '
                                   'ORDER BY pts DESC,post_id DESC,stopped_at IS NULL,stopped_at LIMIT 1',
                                   (channel,)).fetchone() or (0, 0, None)

    def channel_post_id(self, listener, channel, *, connection=None):
        db = self.open() if connection is None else connection
        row = db.execute('SELECT post_id FROM channel_update_pts WHERE listener=? AND channel=?',
                         (listener, channel)).fetchone()
        return row[0] if row else 0

    def begin_channel_bootstrap(self, listener, channel, since):
        with self.open() as db:
            db.execute('INSERT OR IGNORE INTO channel_update_pts(listener,channel,pts,bootstrap_since,first_since) '
                       'VALUES(?,?,0,?,?)', (listener, channel, since, since))

    def channel_first_since(self, listener, channel):
        row = self.open().execute('SELECT first_since FROM channel_update_pts WHERE listener=? AND channel=?',
                                  (listener, channel)).fetchone()
        return row[0] if row else None

    def channel_bootstrap_since(self, listener, channel):
        row = self.open().execute('SELECT bootstrap_since FROM channel_update_pts WHERE listener=? AND channel=?',
                                  (listener, channel)).fetchone()
        return row[0] if row else None

    def save_channel_pts(self, listener, channel, pts, post_id=0, *, reset_post_id=False, finish_bootstrap=False):
        with self.open() as db:
            db.execute('INSERT INTO channel_update_pts(listener,channel,pts,post_id) VALUES(:listener,:channel,:pts,:post) '
                       'ON CONFLICT(listener,channel) DO UPDATE SET pts=excluded.pts, '
                       'post_id=CASE WHEN :reset THEN excluded.post_id ELSE max(post_id,excluded.post_id) END, '
                       'bootstrap_since=CASE WHEN :finish THEN NULL ELSE bootstrap_since END '
                       'WHERE excluded.pts >= pts', dict(listener=listener, channel=channel, pts=pts, post=post_id,
                                                         reset=reset_post_id, finish=finish_bootstrap))

    def is_active_panel(self, bot, owner, mid):
        return self.open().execute('SELECT 1 FROM admin_panels WHERE bot=? AND owner=? AND mid=? AND active=1',
                                   (bot, owner, mid)).fetchone() is not None

    def panel_reply_handled(self, bot, owner, mid):
        return self.open().execute('SELECT 1 FROM admin_panel_replies WHERE bot=? AND owner=? AND mid=?',
                                   (bot, owner, mid)).fetchone() is not None

    def remember_panel_reply(self, bot, owner, mid):
        with self.open() as db:
            db.execute('INSERT OR IGNORE INTO admin_panel_replies VALUES(?,?,?)', (bot, owner, mid))
            db.execute('DELETE FROM admin_panel_replies WHERE bot=? AND owner=? AND mid < ('
                       'SELECT mid FROM admin_panel_replies WHERE bot=? AND owner=? '
                       'ORDER BY mid DESC LIMIT 1 OFFSET 127)', (bot, owner, bot, owner))

    def stage_panel(self, bot, owner, mid, kind):
        with self.open() as db:
            db.execute('INSERT INTO admin_panels VALUES(?,?,?,?,0)', (bot, owner, mid, kind))

    def activate_panel(self, bot, owner, mid, kind, *, controls_mid=0):
        # Commit the new pointer and the outstanding deletions before contacting Telegram again.
        with self.open() as db:
            db.execute('UPDATE admin_panels SET active=0 WHERE bot=? AND owner=? AND active=1', (bot, owner))
            db.execute('INSERT OR REPLACE INTO admin_panels VALUES(?,?,?,?,1)', (bot, owner, mid, kind))
            if controls_mid:
                db.execute('UPDATE admin_panels SET active=1 WHERE bot=? AND owner=? AND mid=?',
                           (bot, owner, controls_mid))
            return db.execute('SELECT mid,kind FROM admin_panels WHERE bot=? AND owner=? AND active=0',
                              (bot, owner)).fetchall()

    def forget_retired_panel(self, bot, owner, mid):
        with self.open() as db:
            db.execute('DELETE FROM admin_panels WHERE bot=? AND owner=? AND mid=? AND active=0', (bot, owner, mid))

    def restore(self):
        with self.open() as db:
            return [(jid, state, json.loads(payload)) for jid, state, payload in db.execute(
                "SELECT id,state,payload FROM jobs ORDER BY id")]

    def recoverable_head(self, job):
        row = self.open().execute(
            "SELECT state,payload FROM jobs WHERE id=? AND (state IN "
            "('pending','sending','retry_rejected','wait_store','wait_album','wait_peer') "
            "OR (state='review' AND json_extract(payload,'$.auto_tdl_attempt.receipt_pending')=1)) "
            "AND json_extract(payload,'$.mode')='monitor_copy'", (job,)
        ).fetchone()
        if row:
            return job, row[0], json.loads(row[1])

    def recoverable_edits(self, jobs):
        rows = self.open().execute(
            "SELECT id,state,payload FROM jobs WHERE id IN (SELECT value FROM json_each(?)) "
            "AND state IN ('pending','sending','wait_store','early') "
            "AND json_extract(payload,'$.mode')='monitor_edit' ORDER BY id", (json.dumps(jobs),))
        return [(job, state, json.loads(payload)) for job, state, payload in rows]

    def album_observations(self, source, target, group):
        return {mid for mid, in self.open().execute(
            "SELECT member.value FROM jobs, json_each(payload,'$.message_ids') AS member "
            "WHERE state IN ('pending','wait_album','wait_peer','wait_store') "
            "AND member.type='integer' "
            "AND json_extract(payload,'$.mode')='monitor_copy' AND json_extract(payload,'$.source_chat_id')=? "
            "AND json_extract(payload,'$.target_chat_id')=? AND json_extract(payload,'$.grouped_id')=? "
            "UNION SELECT mid FROM boundary_approvals WHERE source=? AND target=? AND grouped_id=?",
            (source, target, group, source, target, group),
        )}

    def boundary_review_for(self, source, target, ids, group):
        row = self.open().execute(
            "SELECT id,payload FROM jobs WHERE state='review' AND json_extract(payload,'$.boundary_review') IS NOT NULL "
            "AND json_extract(payload,'$.source_chat_id')=? AND json_extract(payload,'$.target_chat_id')=? "
            "AND (json_extract(payload,'$.grouped_id')=? OR EXISTS (SELECT 1 FROM json_each(payload,'$.message_ids') "
            "WHERE value IN (SELECT value FROM json_each(?)))) ORDER BY id LIMIT 1",
            (source, target, group, json.dumps(ids)),
        ).fetchone()
        return dict(json.loads(row[1]), job_id=row[0]) if row else None

    def boundary_approved(self, source, target, ids):
        count, = self.open().execute(
            'SELECT count(*) FROM boundary_approvals WHERE source=? AND target=? '
            'AND mid IN (SELECT value FROM json_each(?))', (source, target, json.dumps(ids)),
        ).fetchone()
        return count == len(ids)

    def confirm_boundary_copy(self, task):
        with self.open() as db:
            self._save(db, task, 'pending')
            db.executemany('INSERT OR IGNORE INTO boundary_approvals VALUES(?,?,?,?)',
                           ((task.source_chat_id, task.target_chat_id, mid, task.grouped_id) for mid in task.message_ids))

    def scheduled_album_delivery(self, task):
        return self.open().execute(
            "SELECT 1 FROM jobs WHERE id!=? AND state='retry_rejected' "
            "AND json_extract(payload,'$.mode')='monitor_copy' AND json_extract(payload,'$.source_chat_id')=? "
            "AND json_extract(payload,'$.target_chat_id')=? AND json_extract(payload,'$.grouped_id')=? LIMIT 1",
            (task.job_id, task.source_chat_id, task.target_chat_id, task.grouped_id),
        ).fetchone() is not None

    def manual_receipt_waiters(self):
        return [(jid, json.loads(payload)) for jid, payload in self.open().execute(
            "SELECT id,payload FROM jobs WHERE state='review' "
            "AND json_type(payload,'$.manual_meta.tdl_attempt')='object' ORDER BY id")]

    def save(self, task, state='pending'):
        with self.open() as db:
            jid = self._save(db, task, state)
        task.job_id = jid

    def _save(self, db, task, state):
        payload = json.dumps({key: getattr(task, key) for key in FIELDS}, separators=(',', ':'))
        if task.job_id is None:
            if task.mode == 'monitor_edit' and state == 'pending':
                # A new edit reads the latest source and supersedes only proven, unsent failures.
                db.execute("DELETE FROM jobs WHERE state='review' AND json_extract(payload,'$.mode')='monitor_edit' "
                           f"AND json_extract(payload,'$.retry_safe')=1 AND ({HELD_EDIT_KEY})=(?,?,?)",
                           task.edit_key)
            return db.execute('INSERT INTO jobs(state,payload) VALUES(?,?)', (state, payload)).lastrowid
        elif not db.execute('UPDATE jobs SET state=?,payload=? WHERE id=?', (state, payload, task.job_id)).rowcount:
            raise RuntimeError('任务的持久化记录不存在')
        return task.job_id

    def admit_web(self, task, key):
        # Persist the receipt and admission together, before waking the worker.
        signature = json.dumps([task.mode, task.link, task.message_ids, task.target_chat_id])
        with self.open() as db:
            db.execute('CREATE TABLE IF NOT EXISTS web_requests(key TEXT PRIMARY KEY, job INTEGER, signature TEXT)')
            existing = db.execute('SELECT job,signature FROM web_requests WHERE key=?', (key,)).fetchone()
            if existing:
                if existing[1] != signature:
                    # A preview.2 request may have stored a marked destination ID.
                    old = json.loads(existing[1])
                    if (old[:3] != [task.mode, task.link, task.message_ids]
                            or numeric_channel(str(old[3])) != numeric_channel(str(task.target_chat_id))):
                        raise ValueError('提交标识已用于不同任务，请重新打开表单')
                return existing[0], False
            task.job_id = self._save(db, task, 'pending')
            db.execute('INSERT INTO web_requests VALUES(?,?,?)', (key, task.job_id, signature))
        return task.job_id, True

    def prepare_manual(self, task, members):
        with self.open() as db:
            jid = self._save(db, task, 'sending')
            db.executemany('INSERT INTO manual_members VALUES(?,?,?)',
                           ((jid, mid, result) for mid, result in (members or {}).items()))
        task.job_id = jid

    def mark_manual(self, task, changes):
        with self.open() as db:
            db.executemany('UPDATE manual_members SET result=? WHERE job=? AND source=?',
                           ((value, task.job_id, mid) for mid, value in changes.items()))

    def manual_members(self, task):
        return self.manual_review_members(task.job_id)

    def manual_review_members(self, job_id):
        return dict(self.open().execute('SELECT source,result FROM manual_members WHERE job=? ORDER BY source',
                                        (job_id,)))

    def import_manual_review(self, task, evidence):
        task.manual_review_album = bool(evidence.get('album'))
        with self.open() as db:
            db.executemany('INSERT OR IGNORE INTO manual_members VALUES(?,?,?)',
                           ((task.job_id, mid, result) for mid, result in evidence['members']))
            self._save(db, task, 'review')

    def finish_manual(self, task, review):
        with self.open() as db:
            if review:
                self._save(db, task, 'review')
            else:
                db.execute('DELETE FROM manual_members WHERE job=?', (task.job_id,))
                db.execute('DELETE FROM jobs WHERE id=?', (task.job_id,))

    def discard(self, ids):
        ids = [(jid,) for jid in ids if jid is not None]
        if ids:
            with self.open() as db:
                db.executemany('DELETE FROM jobs WHERE id=?', ids)

    def discard_held_edit(self, job_id):
        return bool(self.discard_held_edits([job_id]))

    def discard_skipped_copy(self, task, unmapped):
        with self.open() as db:
            db.execute("DELETE FROM jobs WHERE id=? AND state='review'", (task.job_id,))
            return db.executemany(
                f"DELETE FROM jobs WHERE state='early' AND ({HELD_EDIT_KEY})=(?,?,?)",
                ((task.source_chat_id, mid, task.target_chat_id) for mid in unmapped),
            ).rowcount

    def discard_held_edits(self, job_ids):
        with self.open() as db:
            return db.execute("DELETE FROM jobs WHERE state='early' AND id IN (SELECT value FROM json_each(?))",
                              (json.dumps(job_ids),)).rowcount

    def held_edit(self, key):
        return self.open().execute(
            "SELECT id, COALESCE(NULLIF(json_extract(payload,'$.last_edit_at'),0), "
            f"json_extract(payload,'$.created_at')) FROM jobs WHERE state='early' AND ({HELD_EDIT_KEY})=(?,?,?)",
            key).fetchone()

    def edit_mapping_keys(self):
        """Keep the original destination while an edit can still be run or retried."""
        return self.open().execute(
            f"SELECT {HELD_EDIT_KEY} FROM jobs WHERE json_extract(payload,'$.mode')='monitor_edit' "
            "AND (state!='review' OR json_extract(payload,'$.retry_safe')=1)"
        ).fetchall()

    def hold_edit(self, task):
        with self.open() as db:
            previous = self.held_edit(task.edit_key)
            jid = self._save(db, task, 'early')
            if previous and previous[0] != jid:
                db.execute("DELETE FROM jobs WHERE id=? AND state='early'", (previous[0],))
        task.job_id = jid
        return previous is None

    def held_edit_rows(self, *, job_id=None, limit=-1, offset=0):
        query = f"SELECT {HELD_EDIT_KEY}, id, json_extract(payload,'$.created_at') FROM jobs WHERE state='early'"
        if job_id is not None:
            return self.open().execute(query + ' AND id=?', (job_id,)).fetchall()
        return self.open().execute(query + ' ORDER BY id DESC LIMIT ? OFFSET ?', (limit, offset)).fetchall()

    def cancel_waiters(self, current_id, timer_ids, stop_current=False, *, protected_ids=(),
                       channel_cursors=(), tdl_sources=()):
        with self.open() as db:
            if tdl_sources:
                stopped_at = int(time.time())
                db.executemany('INSERT INTO tdl_channel_stops VALUES(?,?) ON CONFLICT(channel) DO UPDATE '
                               'SET stopped_at=max(stopped_at,excluded.stopped_at)',
                               [(channel, stopped_at) for channel in tdl_sources])
            db.executemany('INSERT INTO channel_update_pts(listener,channel,pts) VALUES(?,?,?) '
                           'ON CONFLICT(listener,channel) DO UPDATE SET pts=excluded.pts, post_id=0 '
                           'WHERE excluded.pts > pts', channel_cursors)
            # Include saved cursors that have not been loaded into memory after reconnect.
            db.execute('INSERT INTO channel_stop_pts(listener,channel,pts,post_id,stopped_at) '
                       'SELECT listener,channel,pts,CASE WHEN bootstrap_since IS NULL THEN post_id ELSE 0 END,? '
                       'FROM channel_update_pts WHERE pts>0 '
                       'ON CONFLICT(listener,channel) DO UPDATE SET '
                       'post_id=CASE WHEN excluded.pts>pts THEN excluded.post_id ELSE max(post_id,excluded.post_id) END, '
                       'stopped_at=CASE WHEN excluded.pts>pts THEN excluded.stopped_at ELSE stopped_at END,pts=excluded.pts '
                       'WHERE excluded.pts>=pts', (int(time.time()),))
            inactive = ' AND id IS NOT ? AND id NOT IN (SELECT value FROM json_each(?))'
            protected = (current_id, json.dumps(protected_ids))
            # Cancel the future verification, not the evidence of an earlier in-flight edit.
            db.execute("UPDATE jobs SET state='review' WHERE state IN ('pending','wait_peer','wait_store') " + inactive +
                       "AND json_extract(payload,'$.mode')='monitor_edit' AND "
                       "(json_extract(payload,'$.verify_edit')=1 OR json_type(payload,'$.auto_tdl_attempt')='object')",
                       protected)
            db.execute("UPDATE jobs SET state='review' WHERE state='retry_rejected' " + inactive +
                       "AND json_type(payload,'$.rejected_route')='array'", protected)
            # A worker can lose its write lock after dispatch. Preserve the evidence on an explicit stop.
            db.execute("UPDATE jobs SET state='review' WHERE state='sending' " + inactive +
                       "AND json_extract(payload,'$.mode') IN ('monitor_copy','monitor_edit')", protected)
            db.execute("DELETE FROM jobs WHERE state IN ('pending','early','wait_peer','wait_album','wait_store')" +
                       inactive, protected)
            # Those rows are the only recovery handle if cancellation cannot release the map reservation.
            db.executemany("DELETE FROM jobs WHERE id=? AND state NOT IN ('review','retry_rejected')", [(jid,) for jid in timer_ids])
            if stop_current:
                db.execute("DELETE FROM jobs WHERE id=? AND state='pending'", (current_id,))
                db.execute("UPDATE jobs SET state='review' WHERE id=? AND state='sending'", (current_id,))
            # Channel PTS belongs to the channel, even when only one account observed a post.
            stops = dict(db.execute('SELECT channel,max(pts) FROM channel_stop_pts GROUP BY channel'))
            db.executemany('UPDATE channel_update_pts SET pts=?,post_id=0 WHERE channel=? AND pts<?',
                           [(pts, channel, pts) for channel, pts in stops.items()])
            db.executemany('UPDATE channel_update_pts SET bootstrap_since=NULL WHERE channel=? AND pts<=?',
                           [(channel, pts) for channel, pts in stops.items() if pts > 0])
            return stops

    def tdl_stop_date(self, channel):
        row = self.open().execute('SELECT stopped_at FROM tdl_channel_stops WHERE channel=?', (channel,)).fetchone()
        return row[0] if row else None

    def reviewed_copy_ids(self, task):
        return {mid for (mid,) in self.open().execute(
            "SELECT member.value FROM jobs, json_each(jobs.payload, '$.message_ids') AS member "
            "WHERE state='review' AND jobs.id != ? "
            "AND json_extract(payload, '$.mode')='monitor_copy' "
            "AND json_extract(payload, '$.source_chat_id')=? AND json_extract(payload, '$.target_chat_id')=?",
            (task.job_id, task.source_chat_id, task.target_chat_id))}

    def resolve_reviews(self, ids=None, *, current_id=None, missing=None) -> int:
        """Acknowledge review rows only; never change delivery intents or mappings."""
        # A temporary read/flush failure still has a background receipt reader.
        # Keep its only durable evidence, even for /queue done all.
        delete = ("DELETE FROM jobs WHERE state='review' AND id IS NOT ? "
                  "AND json_type(payload,'$.manual_meta.tdl_attempt') IS NOT 'object' ")
        if self.ordered:
            delete += "AND json_extract(payload,'$.mode')!='monitor_copy' "
        skipped = []
        with self.open() as db:
            if ids is None:
                removed = db.execute(delete + ' RETURNING id', (current_id,)).fetchall()
                db.executemany('DELETE FROM manual_members WHERE job=?', removed)
                return len(removed)
            count = 0
            for jid in dict.fromkeys(ids):
                deleted = db.execute(delete + ' AND id=?', (current_id, jid)).rowcount
                count += deleted
                if not deleted:
                    skipped.append(jid)
                else:
                    db.execute('DELETE FROM manual_members WHERE job=?', (jid,))
        if missing is not None:
            missing.extend(skipped)
        return count

    def reviews(self, before=None, limit=5, *, offset=0, route=None):
        db = self.open()
        where, args = " WHERE state='review'", ()
        if route is not None:
            where += (" AND json_extract(payload,'$.source_chat_id')=?"
                      " AND json_extract(payload,'$.target_chat_id')=?")
            args = route
        total = db.execute("SELECT count(*) FROM jobs" + where, args).fetchone()[0]
        if before is not None:
            where += " AND id < ?"
            args = (*args, before)
        recent = [dict(json.loads(payload), job_id=jid) for jid, payload in db.execute(
            "SELECT id,payload FROM jobs" + where + " ORDER BY id DESC LIMIT ? OFFSET ?",
            (*args, limit, offset))]
        return total, recent

    def review(self, job_id):
        row = self.open().execute("SELECT payload FROM jobs WHERE id=? AND state='review'", (job_id,)).fetchone()
        return dict(json.loads(row[0]), job_id=job_id) if row else None

    def copy_review_for(self, source, mid, target):
        row = self.open().execute(
            "SELECT id FROM jobs WHERE state='review' AND json_extract(payload,'$.mode')='monitor_copy' "
            "AND json_extract(payload,'$.source_chat_id')=? AND json_extract(payload,'$.target_chat_id')=? "
            "AND (EXISTS (SELECT 1 FROM json_each(payload,'$.message_ids') WHERE value=?) OR "
            "EXISTS (SELECT 1 FROM json_each(payload,'$.album_event_ids') WHERE value=?)) ORDER BY id LIMIT 1",
            (source, target, mid, mid),
        ).fetchone()
        return row[0] if row else None

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
            self._heads_version = -1
