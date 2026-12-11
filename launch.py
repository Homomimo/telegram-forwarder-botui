"""One process owns the Bot, task queue, web API and mounted credentials."""

import asyncio
import importlib.util
import json
import logging
import os
from pathlib import Path
import signal
import sys
import threading
from time import monotonic

import accounts
import update_bridge
from console_http import Console, Handler
from file_staging import FileStaging, mounted_downloads
import vps_https


logger = logging.getLogger(__name__)
UPDATE_NOTIFY_POLL = 5
UPDATE_NOTIFY_RETRY = 10
UPDATE_NOTIFY_MAX_RETRY = 300


def prepare_data():
    data = Path(os.getenv("RELAY_DATA", "/data")).resolve()
    data.mkdir(mode=0o700, parents=True, exist_ok=True)
    legacy = data / "live"
    if legacy.exists() or legacy.is_symlink():
        raise SystemExit("发现旧数据目录 /data/live。请先迁移数据到 /data，未启动服务。")
    # The bind mount itself now stores private data. Restrict it before dropping privileges.
    if sys.platform == "linux" and os.getuid() == 0 and data == Path("/data"):
        data.chmod(0o700)
        os.chown(data, 10001, 10001)
        if downloads := mounted_downloads():
            downloads.chmod(0o700)
            os.chown(downloads, 10001, 10001)
        os.setgroups([])
        os.setgid(10001)
        os.setuid(10001)
    return data


def lock_instance(data):
    lock = (data / ".instance.lock").open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock.close()
        raise SystemExit("同一数据目录已有实例在运行") from None
    return lock


async def refresh_account(bot, path):
    # Verify the replacement while the current account and queues are still active.
    unavailable = object()
    delay = 1

    def retry(exc):
        nonlocal delay
        delay = max(min(delay * 2, 30), getattr(exc, 'seconds', 0) or 0)
        logger.warning("暂时无法应用用户账号变更（%s），%s 秒后重试", type(exc).__name__, delay)

    def stamp():
        try:
            return path.stat().st_mtime_ns
        except FileNotFoundError:
            return None
        except OSError as exc:
            retry(exc)
            return unavailable

    previous = stamp()
    while True:
        await asyncio.sleep(delay)
        current = stamp()
        if current is unavailable:
            continue
        if current == previous or bot._startup_phase:
            delay = 1
            continue
        candidate = None
        try:
            try:
                credentials = accounts.read_kurigram_credentials(path) if current is not None else None
                candidate = bot.prepare_user_monitor(saved_credentials=credentials)
                if candidate is not None:
                    identity = await asyncio.wait_for(bot.user_monitor_identity(candidate), timeout=20)
                    if identity is None or identity.is_bot:
                        raise ValueError('新会话未授权为用户账号')
            except Exception as exc:
                retry(exc)
                continue

            async with bot.task_queue.between_tasks():
                if not accounts.runtime_lock.acquire(False):
                    continue
                try:
                    if stamp() != current:
                        continue  # A different session was saved during verification.
                    old_client, old_watch = bot.user_client, bot._user_monitor_watch
                    if old_watch is not None:
                        old_watch.cancel()
                    new_client, candidate = candidate, None
                    bot.user_client = new_client
                    bot.user_monitor_running = new_client is not None
                    bot._user_monitor_watch = None
                    previous, delay = current, 1
                finally:
                    accounts.runtime_lock.release()

            try:
                if new_client is not None:
                    new_client.resume_channel_updates()
                    bot._user_monitor_watch = asyncio.create_task(bot._watch_user_monitor(new_client))
                if old_watch is not None:
                    await asyncio.gather(old_watch, return_exceptions=True)
            finally:
                if old_client is not None:
                    await bot._disconnect_user_monitor(old_client)
        finally:
            if candidate is not None:
                await bot._disconnect_user_monitor(candidate)


async def notify_update_result(bot, data):
    delivered = data / 'update-notified.json'
    sent = set()
    try:
        previous = json.loads(delivered.read_text('utf-8'))
        if isinstance(previous, str):
            sent.add(previous)
    except (OSError, ValueError):
        pass
    send_id = pending = None
    send_at = write_at = 0
    send_delay = write_delay = UPDATE_NOTIFY_RETRY
    while True:
        if bot._startup_phase is None:
            status = update_bridge.read_status(bot.admin_panel.update_root)
            if (status and status['phase'] != 'running' and status['id'] not in sent
                    and bot.admin_panel.allowed(status['owner'])):
                if status['id'] != send_id:
                    send_id = status['id']
                    send_at = 0
                    send_delay = UPDATE_NOTIFY_RETRY
                if monotonic() >= send_at:
                    try:
                        await asyncio.wait_for(bot.client.send_message(status['owner'], update_bridge.status_text(status)),
                                               timeout=5)
                    except Exception:
                        logger.warning('更新结果 %s 通知发送失败，%s 秒后重试', send_id, send_delay, exc_info=True)
                        send_at = monotonic() + send_delay
                        send_delay = min(send_delay * 2, UPDATE_NOTIFY_MAX_RETRY)
                    else:
                        sent.add(send_id)
                        # The disk record tracks the latest successful send, independently of retries.
                        pending = send_id
                        write_at = 0
                        write_delay = UPDATE_NOTIFY_RETRY
        if pending is not None and monotonic() >= write_at:
            try:
                accounts.private_write(delivered, pending, sync_directory=True)
            except OSError as exc:
                problem = ('通知记录已替换，但无法同步父目录' if isinstance(exc, accounts.ParentDirectorySyncError)
                           else '通知记录写入失败')
                logger.warning('更新结果 %s：%s，%s 秒后重试写盘', pending, problem, write_delay, exc_info=True)
                write_at = monotonic() + write_delay
                write_delay = min(write_delay * 2, UPDATE_NOTIFY_MAX_RETRY)
            else:
                pending = None
        await asyncio.sleep(UPDATE_NOTIFY_POLL)


async def serve(data):
    if not all(
        os.environ.get(k, "").strip()
        for k in ("BOT_TOKEN", "ADMIN_IDS", "API_ID", "API_HASH")
    ):
        raise SystemExit("真实模式需要 BOT_TOKEN、ADMIN_IDS、API_ID、API_HASH。")
    try:
        accounts.recover_tdl_session(accounts.tdl_home(data))
    except (OSError, ValueError) as exc:
        logger.warning('[启动/TDL] 无法恢复会话：%s', exc)
    os.environ.update(
        MONITOR_MAP_FILE=str(data / "message_map.sqlite3"),
        FORWARD_LOG_FILE=str(data / "forward_history.json"),
        HOME=str(accounts.tdl_home(data)),
        MONITOR_TDL_FALLBACK="1",
    )
    spec = importlib.util.spec_from_file_location(
        "tdl_forward", Path(__file__).with_name("tdl-forward.py")
    )
    core = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = core
    spec.loader.exec_module(core)
    if (
        not core.ADMIN_IDS
        or core.API_ID <= 0
        or not core.re.fullmatch("[a-fA-F0-9]{32}", core.API_HASH)
    ):
        raise SystemExit("ADMIN_IDS、API_ID 或 API_HASH 配置无效。")
    core.logging.basicConfig(
        level=core.logging.INFO, format="%(levelname)s %(message)s"
    )
    core.logging.getLogger("pyrogram").setLevel(core.logging.WARNING)
    try:
        ip, ip_source = vps_https.resolve_ip(os.getenv("RELAY_VPS_IP"))
    except ValueError as exc:
        raise SystemExit(f"[启动/WebUI] {exc}") from None
    bot = core.TelegramBot()
    watch_dir = data / "tdl-watch"
    bot.tdl_watch_route = read_tdl_watch_route(watch_dir / "settings.json", core.numeric_channel)
    bot.console_data = data
    if downloads := mounted_downloads():
        if not os.access(downloads, os.R_OK | os.W_OK | os.X_OK):
            raise SystemExit("/downloads 必须是 Bot 可读写的独立挂载目录")
        bot.file_staging = FileStaging(bot, data, downloads)
    cfg = data / "channels.json"
    if cfg.exists():
        saved = json.loads(cfg.read_text("utf-8"))

        def saved_id(raw):
            cid = core.numeric_channel(str(raw))
            if cid is None:
                raise ValueError("已保存的频道 ID 无效，未覆盖原配置")
            return cid

        bot.target_chat_id = (
            saved_id(saved["target"]) if saved["target"] is not None else None
        )
        bot.monitor_chat_ids = list(
            dict.fromkeys(saved_id(cid) for cid in saved["sources"])
        )
        bot.channel_names = {
            saved_id(cid): name for cid, name in saved.get("names", {}).items()
        }
        bot.load_channel_pairs(saved)
    else:
        bot.update_channels()
    addr = (os.getenv("BIND", "127.0.0.1"), int(os.getenv("PORT", "8765")))
    try:
        public_port = int(os.environ.get("WEB_PORT", addr[1]))
    except ValueError:
        raise SystemExit("WEB_PORT 必须是 1 到 65535 之间的整数") from None
    if not 1 <= public_port <= 65535:
        raise SystemExit("WEB_PORT 必须是 1 到 65535 之间的整数")
    bot.admin_panel.webui_url = f"https://{ip}:{public_port}"
    server = vps_https.IPHTTPSServer(addr, Handler, ip, vps_https.tls_context(data, ip))
    accounts.private_write(vps_https.RUNTIME_IP_FILE, ip)
    print(f"[启动/WebUI] {bot.admin_panel.webui_url}（{ip_source}）", flush=True)
    expires_at = vps_https.report_certificate(data, ip)
    server.console = Console(bot, core, data)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    tasks = [
        asyncio.create_task(stop.wait()),
        asyncio.create_task(vps_https.maintain_certificate(server, data, ip, expires_at)),
        asyncio.create_task(refresh_account(bot, data / "accounts" / "kurigram.json")),
        asyncio.create_task(bot.start()),
    ]
    if update_bridge.enabled(bot.admin_panel.update_root):
        tasks.append(asyncio.create_task(notify_update_result(bot, data)))
    if bot.tdl_watch_route is not None:
        tasks.append(asyncio.create_task(run_tdl_watch(bot.tdl.tdl_path, watch_dir, bot.tdl_watch_route)))
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        bot.begin_shutdown()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await bot.stop()
        await asyncio.to_thread(server.shutdown)
        server.server_close()
    return bot.restart_requested


def read_tdl_watch_route(path, numeric_channel):
    try:
        settings = json.loads(path.read_text("utf-8"))
        source = numeric_channel(str(settings["source"]))
        target = numeric_channel(str(settings["target"]))
        if source is None or target is None or source == target:
            raise ValueError
    except FileNotFoundError:
        return None
    except (OSError, TypeError, ValueError, KeyError) as exc:
        raise SystemExit("[启动/TDL 监听] settings.json 需要两个不同的频道数字 ID。") from exc
    return source, target


async def run_tdl_watch(binary, directory, route):
    source, target = route
    home = directory / "home"
    home.mkdir(mode=0o700, exist_ok=True)
    env = {**os.environ, "HOME": str(home)}
    command = [
        binary, "-n", "relay-pilot", "--reconnect-timeout", "0", "--disable-progress-ps",
        "relay-watch", "--source", str(source), "--target", str(target),
        "--state", str(directory / "state.db"),
    ]
    logger.info("[启动/TDL 监听] 来源 %s → 目标 %s", source, target)
    while True:
        try:
            process = await asyncio.create_subprocess_exec(*command, env=env)
        except OSError as exc:
            logger.warning("[TDL 监听] 启动失败（%s），30 秒后重试。", type(exc).__name__)
        else:
            try:
                status = await process.wait()
            finally:
                if process.returncode is None:
                    try:
                        process.send_signal(signal.SIGINT if sys.platform != "win32" else signal.SIGTERM)
                        await asyncio.wait_for(process.wait(), 8)
                    except ProcessLookupError:
                        pass
                    except TimeoutError:
                        try:
                            process.kill()
                        except ProcessLookupError:
                            pass
                        await process.wait()
            logger.warning("[TDL 监听] 已退出（%s），30 秒后重试。", status)
        await asyncio.sleep(30)


if __name__ == "__main__":
    os.umask(0o077)
    if os.getenv("RELAY_MODE", "live") != "live":
        raise SystemExit("RELAY_MODE 只支持 live，未启动服务")
    if not Path("/usr/local/bin/tdl").is_file():
        raise SystemExit("镜像缺少 /usr/local/bin/tdl")
    data = prepare_data()
    with lock_instance(data):
        try:
            restart = asyncio.run(serve(data))
        except Exception as exc:
            raise SystemExit(
                f"启动或运行失败（{type(exc).__name__}），请检查凭据、数据权限、端口与网络。"
            ) from None
    if restart:
        os.execv(sys.executable, [sys.executable, *sys.argv])
