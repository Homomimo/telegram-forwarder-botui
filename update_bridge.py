"""File handoff between the Bot and its systemd updater."""

import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import tempfile
import uuid


MOUNT = Path('/update-control')
HOST_STATE = Path('/var/lib/telegram-forwarder-botui-update')
REQUEST = 'requests/request.json'
ACTIVE = 'active.json'
STATUS = 'status.json'
VERSION_PATTERN = re.compile(r'[1-9][0-9]*\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)')
DIGEST = re.compile(r'sha256:[0-9a-f]{64}')
PHASES = {'running', 'succeeded', 'failed', 'rolled_back', 'interrupted'}


def valid_request(value):
    return (
        isinstance(value, dict)
        and isinstance(value.get('id'), str) and re.fullmatch(r'[0-9a-f]{32}', value['id']) is not None
        and type(value.get('owner')) is int and 0 < value['owner'] < 2**63
        and isinstance(value.get('version'), str) and len(value['version']) <= 128
        and VERSION_PATTERN.fullmatch(value['version']) is not None
        and isinstance(value.get('digest'), str) and DIGEST.fullmatch(value['digest']) is not None
    )


def enabled(root):
    return root is not None and (root / REQUEST).parent.is_dir() and os.access((root / REQUEST).parent, os.W_OK)


def busy(root):
    return (root / REQUEST).exists() or (root / ACTIVE).exists()


def _write_json(path, payload, *, exclusive=False):
    fd, name = tempfile.mkstemp(dir=path.parent, prefix='.update-')
    temp = Path(name)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            json.dump(payload, stream)
            if not exclusive:
                temp.chmod(0o644)
            stream.flush()
            os.fsync(stream.fileno())
        if exclusive:
            os.link(temp, path)
        else:
            os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def submit(root, owner, version, digest):
    if not enabled(root):
        raise ValueError('宿主机更新服务未配置。')
    if busy(root):
        raise ValueError('已有更新正在处理，请稍后查看系统管理。')
    payload = dict(id=uuid.uuid4().hex, owner=owner, version=version, digest=digest)
    if not valid_request(payload):
        raise ValueError('更新目标无效，请重新打开系统管理。')
    try:
        _write_json(root / REQUEST, payload, exclusive=True)
    except FileExistsError:
        raise ValueError('已有更新正在处理，请稍后查看系统管理。') from None


def _read_json(path):
    # The handoff directory is writable by the Bot. Never follow a request
    # symlink or block on a FIFO when reading it from the root service.
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0)
    if path.is_symlink():
        raise ValueError('Invalid update file')
    fd = os.open(path, flags)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > 2048:
            raise ValueError('Invalid update file')
        return json.loads(stream.read(2049))


def read_status(root):
    try:
        value = _read_json(root / STATUS)
    except (OSError, ValueError):
        return None
    if valid_request(value) and isinstance(value.get('phase'), str) and value['phase'] in PHASES:
        return value


def status_text(result):
    version = result['version']
    return {
        'running': f'正在更新到 {version}。',
        'succeeded': f'✅ 已更新至 {version}，Bot 与 WebUI 已就绪。',
        'failed': f'❌ 更新到 {version} 失败，请查看宿主机更新日志。',
        'rolled_back': f'❌ 更新到 {version} 失败，旧容器已恢复运行。',
        'interrupted': f'⚠️ 更新到 {version} 中断，请检查宿主机容器状态。',
    }[result['phase']]


def run_host_update(root, script):
    active = root / ACTIVE
    interrupted = active.exists() or active.is_symlink()
    if not interrupted:
        try:
            os.replace(root / REQUEST, active)
        except FileNotFoundError:
            return
    try:
        try:
            request = _read_json(active)
            if not valid_request(request) or set(request) != {'id', 'owner', 'version', 'digest'}:
                raise ValueError('Invalid update request')
        except (OSError, ValueError):
            print('忽略无效的 Bot 更新请求。', flush=True)
            return
        if interrupted:
            previous = read_status(root)
            if previous and previous['id'] == request['id'] and previous['phase'] != 'running':
                return  # The previous invocation already recorded its result.
            phase = 'interrupted'
        else:
            _write_json(root / STATUS, {**request, 'phase': 'running'})
            try:
                result = subprocess.run(
                    ['/bin/sh', str(script)],
                    env={**os.environ, 'BOTUI_HOST_UPDATE': '1', 'BOTUI_TARGET_VERSION': request['version'],
                         'BOTUI_TARGET_DIGEST': request['digest']},
                    check=False,
                )
                phase = {0: 'succeeded', 3: 'rolled_back'}.get(result.returncode, 'failed')
            except OSError:
                print('无法启动宿主机上的 install.sh。', flush=True)
                phase = 'failed'
        _write_json(root / STATUS, {**request, 'phase': phase})
    finally:
        try:
            active.unlink(missing_ok=True)
        except IsADirectoryError:
            # An invalid directory must not keep the path unit firing.
            os.replace(active, root / ('.invalid-' + uuid.uuid4().hex))


if __name__ == '__main__':
    # systemd also signals install.sh, which handles SIGTERM and can roll back.
    # Keep the bridge alive until the updater finishes and its result is saved.
    signal.signal(signal.SIGTERM, lambda *_: None)
    run_host_update(HOST_STATE, Path(__file__).with_name('install.sh'))
