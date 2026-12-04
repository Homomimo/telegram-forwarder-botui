from contextlib import redirect_stdout
from io import StringIO
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch


SOURCE = Path(__file__).resolve().parents[1] / 'install.sh'


@unittest.skipUnless(os.name == 'posix' and SOURCE.is_file(), 'requires a POSIX shell and installer source')
class InstallerShellTests(unittest.TestCase):
    def test_host_keeps_inherited_fd_three_and_menu_keeps_stdin(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for name in ('Dockerfile', 'VERSION', 'update_bridge.py',
                     'deploy/systemd/telegram-forwarder-botui-update.path',
                     'deploy/systemd/telegram-forwarder-botui-update.service'):
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        lock = root / 'lock'
        lock.write_bytes(b'lock')
        script = root / 'install.sh'
        source = SOURCE.read_text('utf-8')
        preamble, program = source.split("<<'PY'\n", 1)
        definitions = program.split('PRESETS = {', 1)[0]
        script.write_text(preamble + "<<'PY'\n" + definitions + '''
lock_fd = os.environ.get('BOTUI_UPDATE_LOCK_FD')
if lock_fd:
    assert UPDATE_CHILD_OPTIONS == {'pass_fds': (3,)}
    assert os.read(3, 4) == b'lock'
elif os.environ.get('BOTUI_HOST_UPDATE') != '1':
    assert os.read(3, 4) == b'menu'
assert 'start_new_session' in UPDATE_CHILD_OPTIONS or lock_fd
PY
''', 'utf-8')

        for host, supervised in ((True, True), (True, False), (False, False)):
            with self.subTest(host=host, supervised=supervised):
                env = {**os.environ, 'BOTUI_HOST_UPDATE': '1' if host else '0'}
                env.pop('BOTUI_UPDATE_LOCK_FD', None)
                if supervised:
                    env['BOTUI_UPDATE_LOCK_FD'] = '3'
                subprocess.run(['/bin/sh', '-c', 'exec 3<"$1"; exec /bin/sh "$2"',
                                'test', str(lock), str(script)], env=env, input=b'menu', check=True, timeout=5)


@unittest.skipUnless(SOURCE.is_file(), 'installer is only available in the source checkout')
class InstallerTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        script = SOURCE.read_text('utf-8').split("<<'PY'\n", 1)[1].rsplit('\nPY\n', 1)[0]
        self.app = ModuleType('host_installer')
        with patch.dict(sys.modules, fcntl=Mock()):
            exec(compile(script, str(SOURCE), 'exec'), vars(self.app))
        self.app.CONTROL = self.root / 'control'
        self.app.HOST_LIB = self.root / 'host'
        self.app.UNITS = self.root / 'system'
        self.app.SYSTEMD_RUNTIME = self.root
        self.app.BACKUPS = self.root / 'backups'
        self.data = self.root / 'data'
        self.downloads = self.root / 'downloads'
        self.data.mkdir()
        self.downloads.mkdir()
        self.docker = self.enterContext(patch.object(self.app, 'docker'))
        self.inspect = self.enterContext(patch.object(self.app, 'inspect'))
        self.wait_ready = self.app.wait_ready
        self.ready = self.enterContext(patch.object(self.app, 'wait_ready'))
        self.systemctl = self.enterContext(patch.object(self.app, 'systemctl'))
        self.enterContext(redirect_stdout(StringIO()))

    def image(self, version, image_id):
        return dict(Id=image_id, Config={'Env': [], 'Labels': {
            'org.opencontainers.image.title': self.app.PROJECT_TITLE,
            'org.opencontainers.image.version': version,
            self.app.DATA_LAYOUT_LABEL: 'flat',
            self.app.BOT_UPDATE_LABEL: '1',
        }})

    def test_install_uses_presets_and_hidden_input_and_passes_secrets_via_environment(self):
        app = self.app
        app.PRESETS.update(ADMIN_IDS='123, 456', API_ID='4321', BOT_TOKEN='123:secret-preset',
                           DATA_DIR=str(self.data), DOWNLOADS_DIR=str(self.downloads))
        self.docker.return_value = b''
        self.inspect.return_value = self.image('1.1.0', 'new-image')
        self.enterContext(patch.object(app, 'bind_directory', side_effect=(self.data, self.downloads)))
        self.enterContext(patch.object(app, 'downloads_directory', return_value=self.downloads))
        setup = self.enterContext(patch.object(app, 'setup_host_update'))
        # Port, four remaining visible fields, both directories, enable update,
        # use the published image, then confirm.
        fields = ('9443', '', '', '', '', '', '', '', '', 'y')
        with patch('builtins.input', side_effect=fields), patch.object(
                app.getpass, 'getpass', side_effect=('', 'a' * 32)):
            app.install(SOURCE)
        args, kwargs = self.docker.call_args
        self.assertEqual(args[:2], ('run', '-d'))
        self.assertIn('9443:8765', args)
        self.assertIn('TZ', args)
        self.assertIn(f'{app.CONTROL}:/update-control', args)
        self.assertEqual(kwargs['env']['ADMIN_IDS'], '123,456')
        self.assertEqual(kwargs['env']['BOT_TOKEN'], '123:secret-preset')
        self.assertEqual(kwargs['env']['API_HASH'], 'a' * 32)
        self.assertEqual(kwargs['env']['TZ'], 'Asia/Shanghai')
        self.assertIn('容器时区：Asia/Shanghai', sys.stdout.getvalue())
        for secret in ('123:secret-preset', 'a' * 32):
            self.assertNotIn(secret, args)
            self.assertNotIn(secret, sys.stdout.getvalue())
        setup.assert_called_once_with(SOURCE)
        self.ready.assert_called_once_with(app.NAME)

    def test_service_install_keeps_presets_out_of_the_host_copy(self):
        app = self.app
        app.UNITS.mkdir()
        source = self.root / 'install.sh'
        source.write_bytes(SOURCE.read_bytes().replace(b"'BOT_TOKEN': ''", b"'BOT_TOKEN': '123:secret-preset'"))
        (self.root / 'update_bridge.py').write_text('host bridge', encoding='utf-8')
        units = self.root / 'deploy/systemd'
        units.mkdir(parents=True)
        for name in (app.PATH_UNIT, app.SERVICE_UNIT):
            (units / name).write_bytes((SOURCE.parent / 'deploy/systemd' / name).read_bytes())
        (app.UNITS / app.SERVICE_UNIT).write_text('[Service]\nTimeoutStartSec=infinity\n', encoding='utf-8')
        with patch.object(app.os, 'chown', create=True):
            app.setup_host_update(source)
        installed = app.HOST_LIB / 'install.sh'
        self.assertIn(b'PRESETS = {}', installed.read_bytes())
        self.assertNotIn(b'secret-preset', installed.read_bytes())
        service = (app.UNITS / app.SERVICE_UNIT).read_text('utf-8')
        self.assertIn('TimeoutStartSec=25min', service)
        self.assertIn('TimeoutStopSec=300', service)
        self.assertIn('KillMode=mixed', service)
        self.systemctl.assert_any_call('daemon-reload')
        self.systemctl.assert_any_call('enable', '--now', app.PATH_UNIT)
        self.systemctl.assert_called_with('is-active', '--quiet', app.PATH_UNIT)

    def exercise_switch(self, case):
        app = self.app
        interactive = case == 'migration'
        current = self.image('1.1.0' if interactive else '1.0.0', 'old-image')
        target = self.image('1.1.0', 'old-image' if interactive else 'new-image')
        target['Config']['Env'] = ['TZ=Asia/Shanghai']
        if interactive:
            current['Config']['Env'] = target['Config']['Env']
        overrides = {'TZ': 'UTC'} if case == 'unhealthy' else {}
        current_mounts = [{'Destination': '/data', 'Type': 'bind', 'RW': True, 'Source': str(self.data)}]
        new_mounts = list(current_mounts)
        if interactive:
            new_mounts.append({'Destination': '/update-control', 'Type': 'bind', 'RW': True, 'Source': str(app.CONTROL)})
        old = dict(Id='old', Config=current['Config'], Image=current['Id'], Mounts=current_mounts, HostConfig={})
        if overrides:
            old['Config'] = {**old['Config'], 'Env': ['TZ=UTC']}
        states = {'old': [app.NAME, True], 'candidate': [app.STAGED, False]}
        events = []
        data_file = self.data / 'preserve'
        data_file.write_bytes(b'existing data')

        def inspect_container(kind, cid, **kwargs):
            if kind == 'image':
                return target
            name, running = states[cid]
            _, _, candidate_overrides, _, host = staged.call_args.args
            env = {**app.environment(target['Config']), **candidate_overrides}
            config = {**target['Config'], 'Env': [f'{key}={value}' for key, value in env.items()]}
            return dict(Name='/' + name, State=dict(Running=running, Status='running' if running else 'exited', ExitCode=0),
                        HostConfig=host, Mounts=new_mounts, Config=config)

        def docker(command, *args, **kwargs):
            events.append((command, *args))
            if command in ('start', 'stop'):
                states[args[-1]][1] = command == 'start'
                if command == 'start' and args[-1] == 'old':
                    self.assertNotIn('candidate', states)
            elif command == 'rename':
                states[args[0]][0] = args[1]
            elif command == 'rm':
                if case == 'rollback_remove_retry' and events.count(('rm', 'candidate')) == 1:
                    raise RuntimeError('temporary Docker removal failure')
                states.pop(args[-1])
            elif command == 'container' and args[0] == 'ls':
                return b'candidate\n' if 'candidate' in states else b''
            return b''

        def check(data):
            self.assertEqual(data, self.data)
            events.append(('check_queue',))
            if case == 'late_queue' and events.count(('check_queue',)) == 2:
                raise RuntimeError('late queued job')

        def ready(cid):
            events.append(('ready', cid))
            if case in ('unhealthy', 'rollback_unverified', 'rollback_remove_retry') and cid == 'candidate':
                raise RuntimeError('bad health')
            if case == 'rollback_unverified' and cid == 'old':
                raise RuntimeError('old container readiness failed')

        self.docker.side_effect = docker
        self.inspect.side_effect = inspect_container
        self.ready.side_effect = ready
        staged = self.enterContext(patch.object(app, 'create_candidate', return_value='candidate'))
        setup = self.enterContext(patch.object(app, 'setup_host_update'))
        fake_signal = SimpleNamespace(SIGTERM=15, SIGINT=2, SIGHUP=1, SIG_IGN=1, signal=Mock())
        with patch.multiple(app, container_names=Mock(return_value={app.NAME}),
                            project_container=Mock(return_value=(old, current['Config'])),
                            data_directory=Mock(return_value=self.data), check_queue=check,
                            backup=lambda data: events.append(('backup', data)), signal=fake_signal,
                            confirm=Mock(side_effect=[False, True, True])):
            with patch.object(app.subprocess, 'check_output', return_value=b'GNU tar'):
                if interactive:
                    app.update(interactive=True, source=SOURCE)
                else:
                    digest = 'sha256:' + 'a' * 64
                    error = self.assertRaises(app.RolledBack)
                    if case == 'rollback_unverified':
                        error = self.assertRaisesRegex(RuntimeError, 'old container readiness failed')
                    with error:
                        app.update(target_version='1.1.0', target_digest=digest)
                    if case == 'rollback_unverified':
                        self.assertNotIsInstance(error.exception, app.RolledBack)
                    self.assertEqual(events[0], ('pull', app.IMAGE_REPO + '@' + digest))
        stop = events.index(('stop', '-t', '60', 'old'))
        self.assertEqual(staged.call_args.args[2], overrides)
        self.assertEqual(events[stop - 1], ('check_queue',))
        self.assertEqual(events[stop + 1], ('check_queue',))
        if interactive:
            setup.assert_called_once_with(SOURCE)
            self.assertEqual(staged.call_args.args[-1]['Binds'], [f'{app.CONTROL}:/update-control:rw'])
            self.assertEqual(events[-2:], [('ready', 'candidate'), ('rm', 'old')])
        else:
            setup.assert_not_called()
            self.assertEqual(events[-2:], [('start', 'old'), ('ready', 'old')])
            self.assertEqual(states['old'], [app.NAME, True])
        self.assertEqual(data_file.read_bytes(), b'existing data')
        self.assertEqual(('backup', self.data) in events, case != 'late_queue')
        if case == 'rollback_remove_retry':
            self.assertEqual(events.count(('rm', 'candidate')), 2)

    def test_menu_can_add_update_mount_without_a_new_image(self):
        self.exercise_switch('migration')

    def test_bot_update_recovers_old_container_if_new_work_arrives(self):
        self.exercise_switch('late_queue')

    def test_bot_update_rolls_back_after_failed_health_check(self):
        self.exercise_switch('unhealthy')

    def test_bot_update_rolls_back_after_transient_candidate_removal_failure(self):
        with patch.object(self.app.time, 'sleep'):
            self.exercise_switch('rollback_remove_retry')

    def test_candidate_removal_requires_a_successful_docker_check_after_an_error(self):
        app = self.app
        self.inspect.return_value = {'State': {'Running': False}}
        for absent in (True, False):
            with self.subTest(absent=absent), patch.object(app.time, 'sleep'):
                self.docker.reset_mock()

                def docker(command, *args, **kwargs):
                    if command == 'container' and absent:
                        return b''
                    raise RuntimeError('Docker response lost')

                self.docker.side_effect = docker
                if absent:
                    app.remove_candidate('full-id')
                    self.assertEqual(self.docker.call_count, 2)
                else:
                    with self.assertRaisesRegex(RuntimeError, '无法确认候选容器已移除'):
                        app.remove_candidate('full-id')
                    self.assertEqual(self.docker.call_count, 6)

    def test_bot_update_fails_if_restored_container_readiness_cannot_be_verified(self):
        self.exercise_switch('rollback_unverified')

    def test_web_readiness_retries_one_failed_probe_on_the_same_container(self):
        app = self.app
        ready_log = '[启动/就绪] Bot 已启动'.encode()
        original = {'State': {'Status': 'running', 'StartedAt': 'original'}}
        restarted = {'State': {'Status': 'running', 'StartedAt': 'restarted'}}
        for restart in (False, True):
            with self.subTest(restart=restart), patch.object(app.time, 'sleep') as sleep:
                self.docker.reset_mock()
                self.inspect.reset_mock()
                self.inspect.side_effect = [original, original, restarted if restart else original, original]
                self.docker.side_effect = [ready_log, RuntimeError('docker exec 失败'), ready_log, b'']
                if restart:
                    with self.assertRaisesRegex(RuntimeError, '退出或重启'):
                        self.wait_ready('candidate')
                else:
                    self.wait_ready('candidate')
                execs = [call for call in self.docker.call_args_list if call.args[0] == 'exec']
                self.assertEqual(len(execs), 1 if restart else 2)
                self.assertTrue(all(0 < call.kwargs['timeout'] <= 6 for call in execs))
                sleep.assert_called_once()

    def test_web_readiness_checks_expiry_of_the_certificate_served_over_tls(self):
        import http.client
        import ssl

        app = self.app
        end = 'Jan  1 00:00:00 2030 GMT'
        expires = ssl.cert_time_to_seconds(end)
        for offset in (-1, 0):
            with self.subTest(offset=offset), patch.object(app.time, 'time', return_value=expires + offset), patch.object(
                    Path, 'read_text', return_value='"192.0.2.12"'), patch.dict(
                    os.environ, PORT='8765'), patch.object(http.client, 'HTTPSConnection') as connect, patch.object(
                    app.subprocess, 'run', return_value=SimpleNamespace(
                        stdout=f'notBefore=Jan  1 00:00:00 2029 GMT\nnotAfter={end}\n'.encode())) as openssl:
                conn = connect.return_value
                conn.sock.getpeercert.return_value = b'served DER certificate'
                conn.getresponse.return_value = SimpleNamespace(status=200, read=lambda: b'{"authenticated":false}')
                if offset == 0:
                    with self.assertRaises(SystemExit) as error:
                        exec(app.PROBE, {})
                    self.assertEqual(error.exception.code, 1)
                    conn.request.assert_not_called()
                else:
                    output = StringIO()
                    with redirect_stdout(output):
                        exec(app.PROBE, {})
                    self.assertEqual(output.getvalue().strip(), str(expires))
                    conn.request.assert_called_once_with('GET', '/api/auth/session', headers={'Host': '192.0.2.12'})
                conn.connect.assert_called_once()
                self.assertEqual(openssl.call_args.kwargs['input'], b'served DER certificate')

    def test_uninstall_removes_only_project_container_and_service_artifacts(self):
        app = self.app
        app.UNITS.mkdir()
        app.HOST_LIB.mkdir()
        for path in (app.UNITS / app.PATH_UNIT, app.UNITS / app.SERVICE_UNIT,
                     app.HOST_LIB / 'install.sh', app.HOST_LIB / 'update_bridge.py', app.HOST_LIB / 'update.sh'):
            path.touch()
        original = {'Id': 'deployed', 'State': {'Status': 'running'},
                    'Mounts': [{'Destination': '/data', 'Source': str(self.data)}]}
        important = self.data / 'keep'
        important.write_text('existing data', encoding='utf-8')
        self.inspect.return_value = {'State': {'Status': 'exited', 'ExitCode': 0}}
        with patch.multiple(app, container_names=Mock(return_value={app.NAME}),
                            project_container=Mock(return_value=(original, {})), confirm=Mock(return_value=True)):
            app.uninstall()
        self.docker.assert_any_call('stop', '-t', '60', 'deployed')
        self.docker.assert_called_with('rm', 'deployed')
        self.systemctl.assert_any_call('disable', '--now', app.PATH_UNIT)
        self.assertEqual(list(app.UNITS.iterdir()), [])
        self.assertEqual(list(app.HOST_LIB.iterdir()), [])
        self.assertEqual(important.read_text('utf-8'), 'existing data')
        self.assertTrue(self.downloads.is_dir())
