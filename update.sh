#!/bin/sh
# Standalone updater for the README's docker run deployment on a Linux VPS.
set -eu
exec python3 -u - "$@" <<'PY'
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

NAME = 'telegram-forwarder-bot'
IMAGE_REPO = 'ghcr.io/homomimo/telegram-forwarder-botui'
CONTROL = Path('/var/lib/telegram-forwarder-botui-update')
SOCKET = '/var/run/docker.sock'
BACKUPS = Path('/root/telegram-forwarder/backups')
DATA_LAYOUT_LABEL = 'io.github.homomimo.telegram-forwarder.data-layout'
QUEUE_DB = 'message_map.sqlite3.queue.sqlite3'
STAGED = NAME + '.next'
PREVIOUS = NAME + '.previous'
stop_requested = False


class RolledBack(RuntimeError):
    pass


def docker(*args, include_stderr=False):
    # Inspect and application logs can contain credentials. Never echo their output on error.
    if stop_requested:
        raise KeyboardInterrupt
    result = subprocess.run(['docker', '--host', 'unix://' + SOCKET, *args], stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT if include_stderr else subprocess.DEVNULL, start_new_session=True)
    if result.returncode:
        raise RuntimeError(f'docker {args[0]} 失败，请检查本机 Docker 服务、权限或网络。')
    return result.stdout


def inspect(kind, reference):
    return json.loads(docker(kind, 'inspect', reference))[0]


def environment(config):
    return dict(item.split('=', 1) for item in config.get('Env') or [])


def create_candidate(old, base, overrides, image_id, host):
    # Replay runtime overrides, not the previous image's CMD, PATH, version or labels.
    config = old['Config']
    payload = {key: value for key, value in config.items() if value != base.get(key)}
    if config['Hostname'] == old['Id'][:12]:
        payload.pop('Hostname', None)
    payload['Env'] = [f'{k}={v}' for k, v in overrides.items()]
    labels = base.get('Labels') or {}
    payload['Labels'] = {k: v for k, v in (config.get('Labels') or {}).items() if labels.get(k) != v}
    payload.update(Image=image_id, HostConfig=host)
    # Use the local Engine create API so secrets never appear in argv or a temporary env file.
    version = docker('version', '--format', '{{.Server.APIVersion}}').decode().strip()
    url = f'http://localhost/v{version}/containers/create?name={STAGED}'
    result = subprocess.run(['curl', '--disable', '--silent', '--show-error', '--fail', '--noproxy', '*',
                             '--unix-socket', SOCKET, '-H', 'Content-Type: application/json',
                             '--data-binary', '@-', url], input=json.dumps(payload).encode(),
                            stdout=subprocess.PIPE, start_new_session=True)
    if result.returncode:
        raise RuntimeError('无法创建候选容器；原容器未停止。')
    return json.loads(result.stdout)['Id']


def comparable_host_config(container):
    host = container['HostConfig'].copy()
    # Docker can report an unset OOM-killer opt-out as null on a running container
    # and false on its newly created replacement. An explicit true is not equivalent.
    if host.get('OomKillDisable') is None:
        host['OomKillDisable'] = False
    return host


def data_directory(old):
    host = old['HostConfig']
    mounts = old['Mounts']
    networks = old['NetworkSettings']['Networks']
    ports = host.get('PortBindings') or {}
    if old['State']['Status'] != 'running' or host.get('AutoRemove') or host.get('ContainerIDFile'):
        raise RuntimeError('需要运行中的独立容器，不支持 --rm 或 --cidfile。')
    if host['RestartPolicy']['Name'] not in ('unless-stopped', 'no', ''):
        raise RuntimeError('请使用 README 的 unless-stopped 重启策略，避免停机备份期间自动启动。')
    if any(k.startswith('com.docker.compose.') for k in old['Config'].get('Labels') or {}):
        raise RuntimeError('此脚本仅更新 docker run 部署，不接管 Compose 管理的容器。')
    if (host['NetworkMode'] not in ('bridge', 'default') or set(networks) != {'bridge'}
            or any(networks['bridge'].get(k) for k in ('IPAMConfig', 'Aliases', 'DriverOpts', 'Links'))):
        raise RuntimeError('不支持自定义网络或多个网络，请用原部署方式更新。')
    if host.get('PublishAllPorts') or not ports.get('8765/tcp') or any(
        not binding['HostPort'] or binding['HostPort'] == '0'
        for entries in ports.values() for binding in entries or []
    ):
        raise RuntimeError('需要将容器 8765/tcp 映射到固定宿主机端口。')
    destinations = {mount['Destination']: mount for mount in mounts}
    control_mount = destinations.pop('/update-control', None)
    if (len(mounts) != len(destinations) + bool(control_mount)
            or set(destinations) not in ({'/data'}, {'/data', '/downloads'})
            or any(mount['Type'] != 'bind' or not mount['RW'] for mount in mounts)
            or environment(old['Config']).get('RELAY_DATA') != '/data'):
        raise RuntimeError('部署必须可写绑定 /data，可选 /downloads 和 /update-control。')
    data = Path(destinations['/data']['Source']).resolve(strict=True)
    backups = BACKUPS.resolve()
    if not data.is_dir() or data == backups or data in backups.parents:
        raise RuntimeError('数据目录不正确，或备份目录位于数据目录内。')
    if control_mount:
        control = Path(control_mount['Source']).resolve(strict=True)
        if control != CONTROL or not control.is_dir() or any(
            control == other or control in other.parents or other in control.parents
            for other in (data, backups)
        ):
            raise RuntimeError('宿主机更新目录路径无效，或与数据、备份目录重叠。')
    return data


def downloads_directory(path, data, *, create=False):
    if not path.is_absolute() or any(c in str(path) for c in ':\r\n'):
        raise RuntimeError('/downloads 的宿主机目录必须是绝对路径，不能包含冒号或换行。')
    resolved = path.resolve()
    if any(resolved == other or resolved in other.parents or other in resolved.parents
           for other in (data, BACKUPS.resolve(), CONTROL)):
        raise RuntimeError('/downloads 必须独立于数据、备份和宿主机更新目录。')
    if create:
        resolved.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not resolved.is_dir() or any(c in str(resolved) for c in ':\r\n'):
        raise RuntimeError('/downloads 的宿主机目录无效。')
    return resolved


def check_queue(data):
    journal = data / QUEUE_DB
    # mode=ro must not silently create an empty queue if a deployment uses another layout.
    db = sqlite3.connect(journal.as_uri() + '?mode=ro', uri=True)
    try:
        if db.execute("SELECT 1 FROM jobs WHERE state != 'review' LIMIT 1").fetchone():
            raise RuntimeError('队列非空，未切换镜像。请稍后用 /queue 核对并重试。')
    finally:
        db.close()
    staging = data / 'file_staging.sqlite3'
    if staging.exists():
        db = sqlite3.connect(staging.as_uri() + '?mode=ro', uri=True)
        try:
            if db.execute("SELECT 1 FROM jobs WHERE state IN ('pending','working','sending') LIMIT 1").fetchone():
                raise RuntimeError('文件任务未完成，未切换镜像。请在 Bot 的下载暂存中查看文件任务。')
        finally:
            db.close()


def backup(data):
    BACKUPS.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=BACKUPS, prefix=time.strftime('%Y%m%d-%H%M%S-'),
                                     suffix='.tar.gz.partial', delete=False) as output:
        path = Path(output.name)
    try:
        subprocess.run(['tar', '--acls', '--xattrs', '--numeric-owner', '-czf', str(path), '-C', str(data), '.'],
                       check=True, start_new_session=True)
        archive = path.with_suffix('')
        path.rename(archive)
    except BaseException:
        if path.exists():
            path.unlink()
        raise
    print('停机备份：', archive)


# Probe only the loopback TLS endpoint inside this container; the service validates the HTTP Host header.
PROBE = '''import http.client, json, os, ssl
from pathlib import Path
try:
    host = json.loads(Path('/tmp/telegram-forwarder-webui-ip.json').read_text('utf-8'))
except FileNotFoundError:
    # Images from before auto-detection always configured their address through the environment.
    host = os.environ['RELAY_VPS_IP'].strip()
conn = http.client.HTTPSConnection('127.0.0.1', int(os.environ['PORT']), timeout=4,
                                   context=ssl._create_unverified_context())
conn.request('GET', '/api/auth/session', headers={'Host': host})
r = conn.getresponse()
raise SystemExit(0 if r.status == 200 and json.load(r).get('authenticated') is False else 1)
'''


def wait_ready(cid):
    deadline = time.monotonic() + 180
    started = inspect('container', cid)['State']['StartedAt']
    while time.monotonic() < deadline:
        state = inspect('container', cid)['State']
        if state['Status'] != 'running' or state['StartedAt'] != started:
            raise RuntimeError('容器在启动检查期间退出或重启。')
        logs = docker('logs', '--since', started, '--tail', '1000', cid, include_stderr=True)
        if '[启动/就绪] Bot 已启动'.encode() in logs:
            docker('exec', cid, 'python', '-c', PROBE)
            after = inspect('container', cid)['State']
            if after['Status'] == 'running' and after['StartedAt'] == started:
                return
            raise RuntimeError('容器在 WebUI 检查期间退出或重启。')
        time.sleep(2)
    raise RuntimeError('180 秒内未收到 Bot 就绪日志。')


def stable_version(value):
    if len(value) <= 128 and re.fullmatch(r'[1-9][0-9]*\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)', value):
        return tuple(map(int, value.split('.')))


def update(downloads=None, *, target_version=None, target_digest=None):
    global stop_requested
    old = inspect('container', NAME)
    previous_id = old['Id']
    base = inspect('image', old['Image'])['Config']
    base_labels = base.get('Labels') or {}
    if base_labels.get('org.opencontainers.image.title') != 'Telegram Forwarder · Bot + WebUI':
        raise RuntimeError('同名容器并非本项目的镜像，未改动。')
    reference = f'{IMAGE_REPO}@{target_digest}' if target_digest else f'{IMAGE_REPO}:latest'
    print('正在检查', reference)
    docker('pull', reference)
    image = inspect('image', reference)
    image_labels = image['Config'].get('Labels') or {}
    if target_version and image_labels.get('org.opencontainers.image.version') != target_version:
        raise RuntimeError('拉取的镜像与管理员确认的版本不符，取消更新。')
    names = docker('container', 'ls', '-a', '--format', '{{.Names}}').decode().splitlines()
    if STAGED in names or PREVIOUS in names:
        raise RuntimeError('发现上次更新留下的 .next 或 .previous 容器，请先检查，不会覆盖。')
    if old['Image'] == image['Id'] and downloads is None:
        if target_version:
            wait_ready(previous_id)
        print('已是最新镜像，未停止容器。')
        return
    current_version = stable_version(base_labels.get('org.opencontainers.image.version') or '')
    if target_version and current_version and stable_version(target_version) <= current_version:
        raise RuntimeError('确认的版本已过期或与当前版本相同，取消更新。')
    data = data_directory(old)
    if base_labels.get(DATA_LAYOUT_LABEL) != 'flat':
        raise RuntimeError('当前镜像未声明使用 /data 布局，取消更新。')
    if image_labels.get(DATA_LAYOUT_LABEL) != 'flat':
        raise RuntimeError('新镜像未声明使用 /data 布局，取消更新。')
    existing = next((mount for mount in old['Mounts'] if mount['Destination'] == '/downloads'), None)
    mounted = downloads_directory(Path(existing['Source']), data) if existing else None
    requested = downloads_directory(downloads, data, create=not mounted) if downloads else None
    if mounted and requested and requested != mounted:
        raise RuntimeError('容器已挂载另一个 /downloads 目录，取消更新。')
    added = requested if not mounted else None
    if old['Image'] == image['Id'] and not added:
        print('已是最新镜像，未停止容器。')
        return
    legacy = data / 'live'
    if legacy.exists() or legacy.is_symlink():
        raise RuntimeError('发现旧数据目录 /data/live，请先迁移数据到 /data，取消更新。')
    if b'GNU tar' not in subprocess.check_output(['tar', '--version'], start_new_session=True):
        raise RuntimeError('需要 GNU tar 来保留备份的所有者和权限。')
    check_queue(data)
    defaults = environment(base)
    current = environment(old['Config'])
    if defaults.keys() - current.keys():
        raise RuntimeError('不支持显式移除镜像环境变量的部署。')
    overrides = {k: v for k, v in current.items() if defaults.get(k) != v}
    host = old['HostConfig'].copy()
    if added:
        host['Binds'] = [*(host.get('Binds') or []), f'{added}:/downloads:rw']
    cid = create_candidate(old, base, overrides, image['Id'], host)
    stopping_old = False
    try:
        candidate = inspect('container', cid)
        prior_mounts = {mount['Destination']: mount for mount in old['Mounts']}
        new_mounts = {mount['Destination']: mount for mount in candidate['Mounts']}
        if added:
            mount = new_mounts.pop('/downloads', {})
            if mount.get('Type') != 'bind' or not mount.get('RW') or Path(mount.get('Source', '')).resolve() != added:
                raise RuntimeError('候选容器未按指定路径挂载 /downloads，取消更新。')
        if new_mounts != prior_mounts or len(candidate['Mounts']) != len(prior_mounts) + bool(added):
            raise RuntimeError('候选容器的数据挂载与升级计划不一致，取消更新。')
        old_host = comparable_host_config({'HostConfig': host})
        new_host = comparable_host_config(candidate)
        if old_host != new_host:
            fields = sorted(k for k in old_host.keys() | new_host.keys()
                            if k not in old_host or k not in new_host or old_host[k] != new_host[k])
            raise RuntimeError('候选容器运行参数不一致，取消更新。差异字段：' + ', '.join(fields))
        if environment(candidate['Config']) != {**environment(image['Config']), **overrides}:
            raise RuntimeError('候选容器的环境配置不符，取消更新。')
        stopping_old = True
        docker('stop', '-t', '60', previous_id)
        stopped = inspect('container', previous_id)['State']
        if stopped['Status'] != 'exited' or stopped['ExitCode'] == 137:
            raise RuntimeError('旧容器未正常停止，取消更新。')
        check_queue(data)  # Catch admissions between the first check and graceful shutdown.
        backup(data)
        docker('rename', previous_id, PREVIOUS)
        docker('rename', cid, NAME)
        docker('start', cid)
        wait_ready(cid)
    except BaseException as exc:
        # Even if a start/rename request was interrupted, act on IDs, not on a guessed name.
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, signal.SIG_IGN)
        stop_requested = False
        if inspect('container', cid)['State']['Running']:
            docker('stop', '-t', '60', cid)
        docker('rm', cid)  # Must succeed before the old process can access /data again.
        if stopping_old:
            print('更新未完成，尝试恢复旧容器（不还原数据）。', file=sys.stderr)
            old = inspect('container', previous_id)
            if old['Name'] != '/' + NAME:
                docker('rename', previous_id, NAME)
            if not old['State']['Running']:
                docker('start', previous_id)
            if target_version or not old['State']['Running']:
                wait_ready(previous_id)
            print('旧容器已恢复运行；未覆盖当前数据。')
            if target_version:
                raise RolledBack(str(exc)) from exc
        raise
    print('更新成功，Bot 与 WebUI 已就绪。镜像 ID：', image['Id'])
    try:
        docker('rm', previous_id)
    except (RuntimeError, KeyboardInterrupt):
        print('旧容器清理未完成，请检查 .previous 容器。', file=sys.stderr)
        if not target_version:
            raise


def interrupted(*_):
    # Finish any in-flight Engine request before deciding which container to roll back.
    global stop_requested
    stop_requested = True


try:
    parser = argparse.ArgumentParser(description='更新 Telegram 转发 Bot 和 WebUI 容器。')
    parser.add_argument('--downloads', type=Path, metavar='PATH', help='为旧部署添加独立的 /downloads 宿主机目录')
    parser.add_argument('--target-version', help='管理员确认的稳定版本')
    parser.add_argument('--target-digest', help='管理员确认的 GHCR 镜像摘要')
    args = parser.parse_args()
    if args.target_version is not None or args.target_digest is not None:
        if (args.downloads is not None or not stable_version(args.target_version or '')
                or not re.fullmatch(r'sha256:[0-9a-f]{64}', args.target_digest or '')):
            parser.error('--target-version 和 --target-digest 必须成对提供，且不能同时使用 --downloads。')
    if os.geteuid() != 0:
        raise RuntimeError('请在 Linux VPS 上以 root 运行。')
    os.umask(0o077)
    with open('/run/telegram-forwarder-bot-update.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, interrupted)
        update(args.downloads, target_version=args.target_version, target_digest=args.target_digest)
except RolledBack as exc:
    print(f'更新脚本：{exc}', file=sys.stderr)
    sys.exit(3)
except BlockingIOError:
    sys.exit('另一个更新正在进行，请勿重复运行。')
except KeyboardInterrupt:
    sys.exit('更新已中断。请用 docker ps -a 核对容器状态。')
except (OSError, ValueError, KeyError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as exc:
    sys.exit(f'更新脚本：{exc} 请用 docker ps -a 核对状态。')
PY
