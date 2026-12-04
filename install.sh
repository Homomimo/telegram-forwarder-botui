#!/bin/sh
# Interactive installer for a Linux VPS. Edit PRESETS below to prefill the menu.
set -eu
if [ "$#" -ne 0 ]; then
    printf '%s\n' '请运行 sh install.sh，在菜单中选择操作。' >&2
    exit 2
fi

has_install_files() {
    [ -f "$1/Dockerfile" ] && [ -f "$1/VERSION" ] && [ -f "$1/update_bridge.py" ] &&
        [ -f "$1/deploy/systemd/telegram-forwarder-botui-update.path" ] &&
        [ -f "$1/deploy/systemd/telegram-forwarder-botui-update.service" ]
}

# The systemd copy only runs the updater and already has everything it needs.
if [ "${BOTUI_HOST_UPDATE:-0}" != 1 ] && ! has_install_files "$(dirname -- "$0")"; then
    workspace=$(mktemp -d)
    trap 'rm -rf -- "$workspace"' 0
    trap 'exit 1' HUP INT TERM
    printf '%s\n' '正在下载 Telegram Forwarder 安装文件…'
    curl -fsSL --proto '=https' --proto-redir '=https' \
        'https://codeload.github.com/Homomimo/telegram-forwarder-botui/tar.gz/refs/heads/main' \
        -o "$workspace/source.tar.gz"
    mkdir "$workspace/source"
    tar -xzf "$workspace/source.tar.gz" --strip-components=1 -C "$workspace/source"
    if [ ! -f "$workspace/source/install.sh" ] || ! has_install_files "$workspace/source"; then
        printf '%s\n' '下载的源码包缺少安装文件，请稍后重试。' >&2
        exit 1
    fi
    sh "$workspace/source/install.sh"
    exit
fi

# Preserve terminal input while Python loads the embedded program.
if [ "${BOTUI_HOST_UPDATE:-0}" != 1 ]; then
    exec 3<&0
fi
exec python3 -u - "$0" <<'PY'
import fcntl
import getpass
import ipaddress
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
import warnings

NAME = 'telegram-forwarder-bot'
IMAGE_REPO = 'ghcr.io/homomimo/telegram-forwarder-botui'
CONTROL = Path('/var/lib/telegram-forwarder-botui-update')
SOCKET = '/var/run/docker.sock'
HOST_LIB = Path('/usr/local/lib/telegram-forwarder-botui')
UNITS = Path('/etc/systemd/system')
SYSTEMD_RUNTIME = Path('/run/systemd/system')
PATH_UNIT = 'telegram-forwarder-botui-update.path'
SERVICE_UNIT = 'telegram-forwarder-botui-update.service'
BACKUPS = Path('/root/telegram-forwarder/backups')
DEFAULT_DATA = Path('/root/telegram-forwarder/data')
DEFAULT_DOWNLOADS = Path('/root/telegram-forwarder/downloads')
PROJECT_TITLE = 'Telegram Forwarder · Bot + WebUI'
BOT_UPDATE_LABEL = 'io.github.homomimo.telegram-forwarder.bot-update'
DATA_LAYOUT_LABEL = 'io.github.homomimo.telegram-forwarder.data-layout'
QUEUE_DB = 'message_map.sqlite3.queue.sqlite3'
STAGED = NAME + '.next'
PREVIOUS = NAME + '.previous'
stop_requested = False
# A supervising bridge keeps these commands in the updater's process group and
# holds the lock through them. Keep the separate sessions for older bridges and the menu.
update_lock_fd = os.environ.get('BOTUI_UPDATE_LOCK_FD') if os.environ.get('BOTUI_HOST_UPDATE') == '1' else None
UPDATE_CHILD_OPTIONS = ({'pass_fds': (int(update_lock_fd),)} if update_lock_fd is not None
                        else {'start_new_session': True})

# BEGIN USER PRESETS
PRESETS = {
    'WEB_PORT': '8765',
    'TZ': 'Asia/Shanghai',
    'ADMIN_IDS': '',
    'BOT_TOKEN': '',
    'API_ID': '',
    'API_HASH': '',
    'SUBMITTER_IDS': '',
    'RELAY_VPS_IP': '',
    'DATA_DIR': str(DEFAULT_DATA),
    'DOWNLOADS_DIR': str(DEFAULT_DOWNLOADS),
    'ENABLE_BOT_UPDATE': '1',
}
# END USER PRESETS


class RolledBack(RuntimeError):
    pass


def docker(*args, include_stderr=False, env=None, timeout=None):
    # Inspect and application logs can contain credentials. Never echo their output on error.
    if stop_requested:
        raise KeyboardInterrupt
    result = subprocess.run(['docker', '--host', 'unix://' + SOCKET, *args], stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT if include_stderr else subprocess.DEVNULL,
                            env=env, timeout=timeout, **UPDATE_CHILD_OPTIONS)
    if result.returncode:
        raise RuntimeError(f'docker {args[0]} 失败，请检查本机 Docker 服务、权限或网络。')
    return result.stdout


def inspect(kind, reference, *, timeout=None):
    return json.loads(docker(kind, 'inspect', reference, timeout=timeout))[0]


def remove_candidate(cid):
    # Removal, including Docker's restart policy, must be settled before the old container can use /data.
    errors = (RuntimeError, OSError, subprocess.TimeoutExpired)
    for attempt in range(3):
        try:
            if inspect('container', cid, timeout=5)['State']['Running']:
                docker('stop', '-t', '60', cid, timeout=65)
            docker('rm', cid, timeout=10)
            return
        except errors as exc:
            # A lost response can mean the request already completed. Check the full candidate ID.
            try:
                remaining = docker('container', 'ls', '-aq', '--no-trunc', '--filter', f'id={cid}', timeout=5)
            except errors:
                pass
            else:
                if not remaining.strip():
                    return
            if attempt == 2:
                raise RuntimeError('无法确认候选容器已移除，旧容器暂未启动。请检查本机 Docker。') from exc
            time.sleep(1)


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
                            stdout=subprocess.PIPE, **UPDATE_CHILD_OPTIONS)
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
        if control != CONTROL or not control.is_dir():
            raise RuntimeError('宿主机更新目录路径无效。')
        validate_control_layout(data)
    return data


def downloads_directory(path, data, *, create=False, allow_missing=False):
    if not path.is_absolute() or any(c in str(path) for c in ':\r\n'):
        raise RuntimeError('/downloads 的宿主机目录必须是绝对路径，不能包含冒号或换行。')
    resolved = path.resolve()
    if any(overlaps(resolved, other) for other in (data, BACKUPS.resolve(), CONTROL, HOST_LIB, UNITS)):
        raise RuntimeError('/downloads 必须独立于数据、备份和宿主机更新服务目录。')
    if create:
        resolved.mkdir(mode=0o700, parents=True, exist_ok=True)
    if ((not allow_missing or resolved.exists()) and not resolved.is_dir()
            or any(c in str(resolved) for c in ':\r\n')):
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
            if db.execute("SELECT 1 FROM jobs WHERE state IN ('pending','working','pausing','sending') LIMIT 1").fetchone():
                raise RuntimeError('文件任务未完成，未切换镜像。请在 Bot 的「下载暂存 → 下载文件任务」查看。')
        finally:
            db.close()


def backup(data):
    BACKUPS.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=BACKUPS, prefix=time.strftime('%Y%m%d-%H%M%S-'),
                                     suffix='.tar.gz.partial', delete=False) as output:
        path = Path(output.name)
    try:
        subprocess.run(['tar', '--acls', '--xattrs', '--numeric-owner', '-czf', str(path), '-C', str(data), '.'],
                       check=True, **UPDATE_CHILD_OPTIONS)
        archive = path.with_suffix('')
        path.rename(archive)
    except BaseException:
        if path.exists():
            path.unlink()
        raise
    print('停机备份：', archive)


# Probe only the loopback TLS endpoint inside this container; the service validates the HTTP Host header.
PROBE = '''import http.client, json, os, ssl, subprocess, time
from pathlib import Path
try:
    host = json.loads(Path('/tmp/telegram-forwarder-webui-ip.json').read_text('utf-8'))
except FileNotFoundError:
    # Images from before auto-detection always configured their address through the environment.
    host = os.environ['RELAY_VPS_IP'].strip()
conn = http.client.HTTPSConnection('127.0.0.1', int(os.environ['PORT']), timeout=4,
                                   context=ssl._create_unverified_context())
conn.connect()
cert = conn.sock.getpeercert(binary_form=True)
dates = subprocess.run(['openssl', 'x509', '-inform', 'DER', '-noout', '-startdate', '-enddate'],
                       input=cert, stdout=subprocess.PIPE, check=True, timeout=3)
validity = dict(line.split('=', 1) for line in dates.stdout.decode('ascii').splitlines())
expires = ssl.cert_time_to_seconds(validity['notAfter'])
if not ssl.cert_time_to_seconds(validity['notBefore']) <= time.time() < expires:
    raise SystemExit(1)
conn.request('GET', '/api/auth/session', headers={'Host': host})
r = conn.getresponse()
if r.status != 200 or json.load(r).get('authenticated') is not False:
    raise SystemExit(1)
print(expires)
'''


def wait_ready(cid):
    deadline = time.monotonic() + 180
    started = inspect('container', cid)['State']['StartedAt']
    saw_ready = False
    while time.monotonic() < deadline:
        state = inspect('container', cid)['State']
        if state['Status'] != 'running' or state['StartedAt'] != started:
            raise RuntimeError('容器在启动检查期间退出或重启。')
        logs = docker('logs', '--since', started, '--tail', '1000', cid, include_stderr=True)
        saw_ready = saw_ready or '[启动/就绪] Bot 已启动'.encode() in logs
        remaining = deadline - time.monotonic()
        if saw_ready and remaining > 0:
            try:
                certificate_expiry = docker('exec', cid, 'python', '-c', PROBE, timeout=min(6, remaining)).strip()
            except (RuntimeError, subprocess.TimeoutExpired):
                pass  # Recheck the same container instance before the next probe.
            else:
                after = inspect('container', cid)['State']
                if after['Status'] == 'running' and after['StartedAt'] == started:
                    if re.fullmatch(rb'[0-9]{1,12}', certificate_expiry):
                        expires = time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime(int(certificate_expiry)))
                        print(f'WebUI HTTPS 证书到期：{expires}')
                    return
                raise RuntimeError('容器在 WebUI 检查期间退出或重启。')
        time.sleep(min(2, max(0, deadline - time.monotonic())))
    if saw_ready:
        raise RuntimeError('Bot 已就绪，但 WebUI 未在 180 秒内通过检查。')
    raise RuntimeError('180 秒内未收到 Bot 就绪日志。')


def stable_version(value):
    if len(value) <= 128 and re.fullmatch(r'[1-9][0-9]*\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)', value):
        return tuple(map(int, value.split('.')))


def container_names():
    return set(docker('container', 'ls', '-a', '--format', '{{.Names}}').decode().splitlines())


def check_previous(names):
    if STAGED in names or PREVIOUS in names:
        raise RuntimeError('发现上次操作留下的 .next 或 .previous 容器，请先检查。')


def project_container():
    old = inspect('container', NAME)
    base = inspect('image', old['Image'])['Config']
    if (base.get('Labels') or {}).get('org.opencontainers.image.title') != PROJECT_TITLE:
        raise RuntimeError('同名容器并非本项目的镜像，未改动。')
    if any(k.startswith('com.docker.compose.') for k in old['Config'].get('Labels') or {}):
        raise RuntimeError('此脚本仅管理独立容器，请使用原部署工具操作 Compose 容器。')
    return old, base


def update(*, target_version=None, target_digest=None, interactive=False, source=None):
    global stop_requested
    names = container_names()
    check_previous(names)
    if NAME not in names:
        raise RuntimeError('未找到容器，请先选择安装。')
    old, base = project_container()
    previous_id = old['Id']
    base_labels = base.get('Labels') or {}
    reference = f'{IMAGE_REPO}@{target_digest}' if target_digest else f'{IMAGE_REPO}:latest'
    print('正在检查', reference)
    docker('pull', reference)
    image = inspect('image', reference)
    image_labels = image['Config'].get('Labels') or {}
    image_version = image_labels.get('org.opencontainers.image.version') or ''
    current_label = base_labels.get('org.opencontainers.image.version') or ''
    if target_version and image_version != target_version:
        raise RuntimeError('拉取的镜像与管理员确认的版本不符，取消更新。')
    if old['Image'] == image['Id'] and not interactive:
        wait_ready(previous_id)
        print('已是目标镜像，未停止容器。')
        return
    current_version = stable_version(current_label)
    if target_version and current_version and stable_version(target_version) <= current_version:
        raise RuntimeError('确认的版本已过期或与当前版本相同，取消更新。')
    if interactive and current_version and stable_version(image_version) and stable_version(image_version) < current_version:
        raise RuntimeError('GHCR 最新镜像早于当前版本，取消更新。')
    data = data_directory(old)
    if base_labels.get(DATA_LAYOUT_LABEL) != 'flat':
        raise RuntimeError('当前镜像未声明使用 /data 布局，取消更新。')
    require_project_image(image_labels)

    mounts = {mount['Destination']: mount for mount in old['Mounts']}
    if '/update-control' in mounts and image_labels.get(BOT_UPDATE_LABEL) != '1':
        raise RuntimeError('目标镜像尚不支持 Bot 内更新，已保留当前容器。')
    additions = {}
    downloads = None
    if '/downloads' in mounts:
        downloads_directory(Path(mounts['/downloads']['Source']), data)
    elif interactive and confirm('是否添加下载目录', default=False):
        downloads = downloads_directory(Path(prompt('宿主机下载目录', str(DEFAULT_DOWNLOADS))), data,
                                       allow_missing=True)
        additions['/downloads'] = downloads

    refresh_updater = False
    if interactive:
        print(f'当前版本：{version_display(current_label)}，目标版本：{version_display(image_version)}')
        refresh_updater = '/update-control' in mounts
        if not refresh_updater and image_labels.get(BOT_UPDATE_LABEL) == '1':
            refresh_updater = confirm('是否启用 Bot 内更新', default=True)
            if refresh_updater:
                validate_control_layout(data)
                additions['/update-control'] = CONTROL

        if old['Image'] == image['Id'] and not additions and not refresh_updater:
            print('已是最新镜像。')
            return
        if not confirm('确认执行更新'):
            return

    if old['Image'] == image['Id'] and not additions:
        if refresh_updater:
            setup_host_update(source)
        print('已是最新镜像，未停止容器。')
        return
    legacy = data / 'live'
    if legacy.exists() or legacy.is_symlink():
        raise RuntimeError('发现旧数据目录 /data/live，请先迁移数据到 /data，取消更新。')
    if b'GNU tar' not in subprocess.check_output(['tar', '--version'], **UPDATE_CHILD_OPTIONS):
        raise RuntimeError('需要 GNU tar 来保留备份的所有者和权限。')
    check_queue(data)
    defaults = environment(base)
    current = environment(old['Config'])
    if defaults.keys() - current.keys():
        raise RuntimeError('不支持显式移除镜像环境变量的部署。')
    overrides = {k: v for k, v in current.items() if defaults.get(k) != v}
    if downloads:
        downloads_directory(downloads, data, create=True)
    if refresh_updater:
        setup_host_update(source)
    host = old['HostConfig'].copy()
    if additions:
        host['Binds'] = [*(host.get('Binds') or []), *(f'{path}:{dest}:rw' for dest, path in additions.items())]
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, interrupted)
    cid = create_candidate(old, base, overrides, image['Id'], host)
    stopping_old = False
    try:
        candidate = inspect('container', cid)
        prior_mounts = {mount['Destination']: mount for mount in old['Mounts']}
        new_mounts = {mount['Destination']: mount for mount in candidate['Mounts']}
        for dest, path in additions.items():
            mount = new_mounts.pop(dest, {})
            if mount.get('Type') != 'bind' or not mount.get('RW') or Path(mount.get('Source', '')).resolve() != path:
                raise RuntimeError(f'候选容器未按指定路径挂载 {dest}，取消更新。')
        if new_mounts != prior_mounts or len(candidate['Mounts']) != len(prior_mounts) + len(additions):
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
        remove_candidate(cid)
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


def prompt(label, default=''):
    value = input(f'{label} [{default}]：' if default else f'{label}：').strip()
    return value or default


def secret(label, default):
    suffix = '（已有预设，回车使用）' if default else ''
    with warnings.catch_warnings():
        warnings.simplefilter('error', getpass.GetPassWarning)
        try:
            return getpass.getpass(f'{label}{suffix}：').strip() or default
        except getpass.GetPassWarning:
            raise RuntimeError('终端无法隐藏凭据输入，请从支持隐藏输入的终端运行。') from None


def confirm(label, *, default=False):
    while True:
        value = input(f'{label} [{"Y/n" if default else "y/N"}]：').strip().lower()
        if not value:
            return default
        if value in ('y', 'yes', 'n', 'no'):
            return value in ('y', 'yes')
        print('请输入 y 或 n。')


def version_display(value):
    return value if stable_version(value) else '未知或开发版'


def require_project_image(labels):
    if labels.get('org.opencontainers.image.title') != PROJECT_TITLE or labels.get(DATA_LAYOUT_LABEL) != 'flat':
        raise RuntimeError('目标镜像未声明本项目的 /data 布局。')


def overlaps(left, right):
    return left == right or left in right.parents or right in left.parents


def validate_control_layout(data):
    if any(overlaps(CONTROL, path) for path in (data, BACKUPS.resolve())):
        raise RuntimeError('宿主机更新目录必须独立于数据、备份目录。')
    if any(overlaps(data, path) for path in (HOST_LIB, UNITS)):
        raise RuntimeError('数据目录必须独立于宿主机更新服务目录。')


def bind_directory(value):
    path = Path(value)
    if not path.is_absolute() or any(char in value for char in ':\r\n'):
        raise ValueError('宿主机目录必须是绝对路径，且不能包含冒号或换行。')
    path = path.resolve()
    if any(char in str(path) for char in ':\r\n'):
        raise ValueError('宿主机目录不能包含冒号或换行。')
    if path.exists() and not path.is_dir():
        raise ValueError('所选路径不是目录。')
    return path


def read_install_config():
    config = {'TZ': PRESETS['TZ']}
    for key, label in (
        ('WEB_PORT', 'WebUI 端口'), ('ADMIN_IDS', '管理员 Telegram 用户 ID（多个用逗号分隔）'),
        ('API_ID', 'Telegram API ID'), ('SUBMITTER_IDS', '投稿者用户 ID（可留空）'),
        ('RELAY_VPS_IP', '公网 IPv4（可留空，自动检测）'),
    ):
        config[key] = prompt(label, PRESETS[key])
    config['BOT_TOKEN'] = secret('Bot Token', PRESETS['BOT_TOKEN'])
    config['API_HASH'] = secret('Telegram API Hash', PRESETS['API_HASH'])
    port = config['WEB_PORT']
    if not re.fullmatch(r'[0-9]{1,5}', port) or not 1 <= int(port) <= 65535:
        raise ValueError('WebUI 端口必须是 1 到 65535 之间的整数。')
    config['WEB_PORT'] = str(int(port))
    for key in ('ADMIN_IDS', 'SUBMITTER_IDS'):
        ids = [value.strip() for value in config[key].split(',')]
        if key == 'SUBMITTER_IDS' and ids == ['']:
            continue
        if any(not re.fullmatch(r'[1-9][0-9]{0,18}', value) or int(value) >= 2**63 for value in ids):
            raise ValueError(f'{key} 请填写 Telegram 用户 ID，多个 ID 用逗号分隔。')
        config[key] = ','.join(ids)
    if not re.fullmatch(r'[1-9][0-9]{0,9}', config['API_ID']) or int(config['API_ID']) >= 2**31:
        raise ValueError('请填写有效的 Telegram API ID。')
    if not re.fullmatch(r'[0-9]+:[A-Za-z0-9_-]+', config['BOT_TOKEN']):
        raise ValueError('请填写有效的 Bot Token。')
    if not re.fullmatch(r'[0-9a-fA-F]{32}', config['API_HASH']):
        raise ValueError('请填写有效的 Telegram API Hash。')
    if config['RELAY_VPS_IP']:
        try:
            config['RELAY_VPS_IP'] = str(ipaddress.IPv4Address(config['RELAY_VPS_IP']))
        except ValueError:
            raise ValueError('公网地址必须是 IPv4。') from None
    return config


def systemctl(*args):
    result = subprocess.run(['systemctl', *args], start_new_session=True)
    if result.returncode:
        raise RuntimeError(f'systemctl {args[0]} 失败。')


def check_control_idle():
    if any(path.exists() or path.is_symlink()
           for path in (CONTROL / 'requests/request.json', CONTROL / 'active.json')):
        raise RuntimeError('有 Bot 更新请求正在处理，请稍后再试。')


def put_file(path, contents, mode):
    if path.is_file() and not path.is_symlink() and path.read_bytes() == contents:
        os.chown(path, 0, 0)
        path.chmod(mode)
        return
    fd, name = tempfile.mkstemp(dir=path.parent)
    temp = Path(name)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(contents)
        temp.chmod(mode)
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def setup_host_update(source):
    if not SYSTEMD_RUNTIME.is_dir():
        raise RuntimeError('启用 Bot 内更新需要运行 systemd 的 Linux 宿主机。')
    check_control_idle()
    script = source.read_bytes()
    marker = rb'(?ms)^# BEGIN USER PRESETS\n.*?^# END USER PRESETS$'
    script, matches = re.subn(marker, b'# Host service does not use interactive presets.\nPRESETS = {}', script)
    if matches != 1:
        raise RuntimeError('无法准备宿主机安装脚本，请检查预设区标记。')
    bridge = source.with_name('update_bridge.py').read_bytes()
    units = {name: (source.parent / 'deploy/systemd' / name).read_bytes() for name in (PATH_UNIT, SERVICE_UNIT)}
    for directory, group, mode in ((HOST_LIB, 0, 0o755), (CONTROL, 0, 0o755), (CONTROL / 'requests', 10001, 0o770)):
        if directory.is_symlink():
            raise RuntimeError(f'更新服务目录不能是符号链接：{directory}')
        directory.mkdir(mode=mode, exist_ok=True)
        os.chown(directory, 0, group)
        directory.chmod(mode)
    # Publish the installer before replacing any earlier host bridge.
    put_file(HOST_LIB / 'install.sh', script, 0o600)
    put_file(HOST_LIB / 'update_bridge.py', bridge, 0o644)
    for name, contents in units.items():
        put_file(UNITS / name, contents, 0o644)
    systemctl('daemon-reload')
    systemctl('enable', '--now', PATH_UNIT)
    systemctl('is-active', '--quiet', PATH_UNIT)


def install(source):
    names = container_names()
    check_previous(names)
    if NAME in names:
        raise RuntimeError('容器已存在，请在菜单中选择更新。')
    config = read_install_config()
    data = bind_directory(prompt('宿主机数据目录', PRESETS['DATA_DIR']))
    downloads = downloads_directory(bind_directory(prompt('宿主机下载目录', PRESETS['DOWNLOADS_DIR'])),
                                   data, allow_missing=True)
    if any(overlaps(data, path) for path in (BACKUPS.resolve(), CONTROL, HOST_LIB, UNITS)):
        raise ValueError('数据目录必须独立于备份目录和宿主机更新服务目录。')
    enable_update = confirm('启用 Bot 内更新', default=PRESETS['ENABLE_BOT_UPDATE'] == '1')
    build = confirm('从当前源码构建镜像', default=False)
    if build and not (source.parent / 'Dockerfile').is_file():
        raise RuntimeError('源码构建需要从完整的项目目录运行安装脚本。')
    if enable_update and not SYSTEMD_RUNTIME.is_dir():
        raise RuntimeError('启用 Bot 内更新需要 systemd。可重新进入安装并关闭此选项。')

    print(f'\nWebUI 端口：{config["WEB_PORT"]}，管理员：{config["ADMIN_IDS"]}，容器时区：{config["TZ"]}')
    print(f'API ID：{config["API_ID"]}，Bot Token：已设置，API Hash：已设置')
    print(f'公网 IPv4：{config["RELAY_VPS_IP"] or "自动检测"}，投稿者：{config["SUBMITTER_IDS"] or "未设置"}')
    print(f'数据目录：{data}\n下载目录：{downloads}')
    print(f'Bot 内更新：{"启用" if enable_update else "关闭"}，镜像来源：{"当前源码" if build else IMAGE_REPO + ":latest"}')
    if not confirm('确认安装'):
        return

    reference = f'{IMAGE_REPO}:latest'
    if build:
        version = (source.parent / 'VERSION').read_text('ascii').strip()
        if not stable_version(version):
            raise ValueError('源码 VERSION 无效。')
        reference = f'telegram-forwarder-botui:{version}'
        docker('build', '--build-arg', f'APP_VERSION={version}', '--tag', reference, str(source.parent))
    else:
        docker('pull', reference)
    image = inspect('image', reference)
    labels = image['Config'].get('Labels') or {}
    require_project_image(labels)
    if enable_update and labels.get(BOT_UPDATE_LABEL) != '1':
        raise RuntimeError('此镜像尚不支持 Bot 内更新。可选择源码构建，或关闭 Bot 内更新后使用此镜像。')

    data.mkdir(mode=0o700, parents=True, exist_ok=True)
    downloads_directory(downloads, data, create=True)
    binds = ['-v', f'{data}:/data', '-v', f'{downloads}:/downloads']
    if enable_update:
        setup_host_update(source)
        binds += ['-v', f'{CONTROL}:/update-control']
    # Docker inherits the values. Only variable names appear in its argument list.
    env_args = [arg for key in config for arg in ('-e', key)]
    docker('run', '-d', '--name', NAME, '--init', '--restart', 'unless-stopped',
           '--security-opt', 'no-new-privileges', '--log-opt', 'max-size=10m', '--log-opt', 'max-file=3',
           '-p', f'{config["WEB_PORT"]}:8765', *binds, *env_args, image['Id'], env={**os.environ, **config})
    try:
        wait_ready(NAME)
    except (RuntimeError, KeyboardInterrupt):
        print(f'容器已创建。请用 docker logs {NAME} 排查启动问题。', file=sys.stderr)
        raise
    print('安装成功，Bot 与 WebUI 已就绪。请在 Bot 私聊发送 /start，点击「打开 WebUI」。')


def uninstall():
    names = container_names()
    check_previous(names)
    check_control_idle()
    old = project_container()[0] if NAME in names else None
    unit_paths = [UNITS / name for name in (PATH_UNIT, SERVICE_UNIT)]
    units_installed = any(path.exists() or path.is_symlink() for path in unit_paths)
    host_files = [HOST_LIB / name for name in ('install.sh', 'update_bridge.py', 'update.sh')]
    if not old and not units_installed and not any(path.exists() for path in host_files):
        print('未找到已安装的容器或更新服务。')
        return
    if old:
        print(f'将移除容器 {NAME}。')
        for mount in old['Mounts']:
            if mount['Destination'] in ('/data', '/downloads'):
                print(f'保留 {mount["Destination"]}：{mount["Source"]}')
    if units_installed:
        print('将禁用并移除本项目的 systemd 更新服务。')
    print(f'保留镜像、数据、下载、更新记录和备份。备份目录：{BACKUPS}')
    if not confirm('确认卸载'):
        return
    if old:
        cid = old['Id']
        if old['State']['Status'] == 'running':
            docker('stop', '-t', '60', cid)
            state = inspect('container', cid)['State']
            if state['Status'] != 'exited' or state['ExitCode'] == 137:
                raise RuntimeError('容器未正常停止，请检查容器状态后重试卸载。')
        docker('rm', cid)
    if units_installed:
        if unit_paths[0].exists():
            systemctl('disable', '--now', PATH_UNIT)
        if unit_paths[1].exists():
            systemctl('stop', SERVICE_UNIT)
        for path in unit_paths:
            path.unlink(missing_ok=True)
        systemctl('daemon-reload')
    for path in host_files:
        path.unlink(missing_ok=True)
    print('卸载完成。')


def main(source):
    if os.geteuid() != 0:
        raise RuntimeError('请在 Linux VPS 上以 root 运行。')
    os.umask(0o077)
    host_mode = os.environ.get('BOTUI_HOST_UPDATE') == '1'
    if host_mode:
        version = os.environ.get('BOTUI_TARGET_VERSION', '')
        digest = os.environ.get('BOTUI_TARGET_DIGEST', '')
        if not stable_version(version) or not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
            raise ValueError('Bot 更新请求的版本或镜像摘要无效。')
    else:
        sys.stdin = open(3, encoding='utf-8', closefd=False)
        if not sys.stdin.isatty():
            raise RuntimeError('请在交互终端中运行 sudo sh install.sh。')
        print('Telegram Forwarder Bot + WebUI\n\n1. 安装\n2. 更新\n3. 卸载\n0. 退出')
        while (action := prompt('请选择操作')) not in {'0', '1', '2', '3'}:
            print('请输入 0、1、2 或 3。')
        if action == '0':
            return

    with open('/run/telegram-forwarder-bot-update.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if host_mode:
            for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
                signal.signal(sig, interrupted)
            update(target_version=version, target_digest=digest)
        elif action == '1':
            install(source)
        elif action == '2':
            check_control_idle()
            update(interactive=True, source=source)
        else:
            uninstall()


if __name__ == '__main__':
    try:
        main(Path(sys.argv[1]).resolve())
    except RolledBack as exc:
        print(f'安装脚本：{exc}', file=sys.stderr)
        sys.exit(3)
    except BlockingIOError:
        sys.exit('另一个部署操作正在进行，请稍后重试。')
    except (EOFError, KeyboardInterrupt):
        sys.exit('操作已中断。可用 docker ps -a 核对容器状态。')
    except (OSError, ValueError, KeyError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        sys.exit(f'安装脚本：{exc}')
PY
