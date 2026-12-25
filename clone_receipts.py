"""Strict receipts from the bundled TDL extension. Never infer target IDs from history."""
import json
import logging
import os
import re
import secrets
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path

import accounts


def sweep_receipts(data, journal_path, *, limit=0):
    """Count eligible attempts, or remove at most limit. Protect every attempt of a live job."""
    root = Path(data) / 'receipts'
    if root.is_symlink() or not root.is_dir():
        return 0, 0
    cutoff = time.time() - 86400
    # IDs are AUTOINCREMENT. New admissions cannot own an attempt below this snapshot.
    uri = Path(journal_path).resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute('BEGIN')
        last_id = db.execute("SELECT coalesce(max(seq), 0) FROM sqlite_sequence WHERE name='jobs'").fetchone()[0]
        live = {row[0] for row in db.execute('SELECT id FROM jobs')}
    eligible = removed = 0
    with os.scandir(root) as entries:
        for entry in entries:
            match = re.fullmatch(r'([1-9][0-9]{0,18})-[a-z0-9_]{8}', entry.name)
            if not match:
                continue
            job = int(match[1])
            if job > last_id or job in live:
                continue
            try:
                if not entry.is_dir(follow_symlinks=False) or entry.stat(follow_symlinks=False).st_mtime > cutoff:
                    continue
                attempt = Path(entry.path)
                files = list(attempt.iterdir())
                if any(file.name not in ('intent', 'intent.rejected', 'result.jsonl')
                       or file.is_symlink() or not file.is_file() or file.stat().st_mtime > cutoff
                       for file in files):
                    continue
                eligible += 1
                if removed < limit:
                    for file in files:
                        file.unlink()
                    attempt.rmdir()
                    removed += 1
                    if removed == limit:
                        break
            except OSError:
                logging.getLogger(__name__).warning('跳过无法检查或清理的回执目录 %s', entry.name, exc_info=True)
    return eligible, removed


class Uncertain(Exception):
    """A publication may already have reached Telegram."""


class ReceiptUnavailable(Uncertain):
    """The receipt could not be read because of a filesystem error."""


class Delivered(dict):
    def __init__(self, mapping, actor, *, received_at=None):
        super().__init__(mapping)
        self.actor = str(actor)
        self.received_at = received_at
        self.source_keys = {}
        self.target_keys = {}
        self.route = None


ROUTES = {
    'protected_upload': '重新上传（源帖内容保护）',
    'text': '文字',
    'copy': '直接复制',
    'caption': '仅更新文案',
    'reference': '复用媒体引用',
    'mixed': '复用引用并重新上传部分成员（媒体引用不完整）',
    'upload': '强制重新上传',
    'missing_reference': '重新上传（媒体引用不完整）',
    'rejected_reference': '重新上传（Telegram 拒绝媒体引用）',
}


def read_receipts(path, token, channel, dest, members, target=None, actor=None):
    try:
        path = Path(path)
        metadata = path.stat()
        if not 0 < metadata.st_size <= 65536:
            raise ValueError
        rows = [json.loads(line) for line in path.read_text("utf-8").splitlines()]
        result = {}
        sender = None
        for row in rows:
            if (
                not isinstance(row, dict)
                or type(row.get("version")) is not int
                or row["version"] != 1
                or row.get("token") != token
                or any(type(row.get(k)) is not int for k in ("from", "to", "source", "target", "actor"))
                or row["from"] != int(channel)
                or row["to"] != int(dest)
                or row["source"] not in members
                or not 0 < row["target"] < 2**31
                or row["actor"] <= 0
                or row["source"] in result
                or row["target"] in result.values()
                or row.get("operation") != ("edit" if target is not None else "send")
                or (target is not None and row["target"] != int(target))
                or (actor and row["actor"] != int(actor))
                or (sender is not None and sender != row["actor"])
            ):
                raise ValueError
            result[row["source"]] = row["target"]
            sender = row["actor"]
        if set(result) != set(members) or not result:
            raise ValueError
        delivered = Delivered(result, sender, received_at=metadata.st_mtime)
        for row in rows:
            # Metadata is optional. Older receipts still prove delivery.
            source, target_key = row.get('source_key'), row.get('target_key')
            if all(isinstance(key, str) and re.fullmatch(r'(photo|document):-?[1-9][0-9]*:(True|False)', key)
                   for key in (source, target_key)):
                delivered.source_keys[row['source']] = source
                delivered.target_keys[row['source']] = target_key
        route = rows[0].get('route')
        if isinstance(route, str) and route in ROUTES and all(row.get('route') == route for row in rows):
            delivered.route = 'TDL Clone · ' + ROUTES[route]
        return delivered
    except OSError as e:
        if not isinstance(e, FileNotFoundError):
            raise ReceiptUnavailable("TDL 回执暂时无法读取，请勿直接重发") from e
        raise Uncertain("未找到 TDL 回执，请核对目标频道，勿直接重发") from e
    except (ValueError, TypeError, KeyError) as e:
        raise Uncertain("TDL 回执不完整或不匹配；请核对目标频道，勿直接重发") from e


def prepare_clone(data, binary, job, request):
    if not accounts.summary(data)["tdl"]:
        raise ValueError("TDL 未配置，请先在账号设置中扫码登录后重试")
    root = Path(data) / "receipts"
    root.mkdir(mode=0o700, exist_ok=True)
    attempt = Path(tempfile.mkdtemp(prefix=f"{job['id']}-", dir=root))
    token = secrets.token_hex(24)
    receipt = attempt / "result.jsonl"
    target = request.target
    args = [
        binary, "forward", "--from", f"https://t.me/c/{request.channel}/{request.ids[0]}",
        "--to", job["dest"], "--mode", "clone",
    ]
    if target is not None or not request.grouped:
        args.append("--single")
    args += ["--relay-receipt", str(receipt), "--relay-token", token,
             "--relay-members", ",".join(map(str, request.ids))]
    if target is not None:
        args += ["--relay-edit-target", str(target)]
    if request.actor:
        args += ["--relay-actor", str(request.actor)]
    if getattr(request, "durable_intent", False):
        args += ["--relay-intent", str(attempt / "intent")]
    return args, receipt, token
