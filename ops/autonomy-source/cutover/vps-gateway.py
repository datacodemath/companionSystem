"""Install the published gateway-only failed-child repair over the verified base release."""
import base64
import hashlib
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys

repo = Path('/home/agent/work/autonomy-failed-child')
base = '02e12d8107768287b7a6847bc681e899f6c86ada'
files = ('profile_os/autonomy_store.py', 'profile_os/autonomy_native_hatchet.py')
pin = sys.argv[1]
if not re.fullmatch(r'[0-9a-f]{40}', pin):
    raise SystemExit('A full verified Git pin is required')


def git(*args):
    return subprocess.check_output(['git', *args], cwd=repo)


assert git('rev-parse', pin + '^').decode().strip() == base
assert set(git('diff', '--name-only', base, pin).decode().splitlines()) <= {
    *files, 'tests/test_autonomy_store.py', 'tests/test_autonomy_native_hatchet.py',
}
original = {file: git('show', f'{base}:{file}') for file in files}
patched = {file: git('show', f'{pin}:{file}') for file in files}
meta = {'gateway_pin': pin, 'base_pin': base, 'task_pin': '7811bfb547d31107c18544e1ae66ffbf7e0b6191',
        'original': {f: hashlib.sha256(body).hexdigest() for f, body in original.items()},
        'patched': {f: hashlib.sha256(body).hexdigest() for f, body in patched.items()}}
payload = json.dumps({f: base64.b64encode(body).decode() for f, body in patched.items()}).encode()

remote = r'''
import base64, hashlib, json, os, shlex, shutil, ssl, subprocess, sys, time, urllib.request
from pathlib import Path

meta = json.loads(sys.argv[1])
payload = {f: base64.b64decode(b, validate=True) for f,b in json.loads(sys.stdin.buffer.read(2_000_000)).items()}
assert {f: hashlib.sha256(body).hexdigest() for f,body in payload.items()} == meta['patched']
root = Path('/opt/autonomy')
link = root / 'current'
old = root / 'releases/autonomy-02e12d810776-7811bfb5/app'
assert link.resolve(strict=True) == old
assert {f: hashlib.sha256((old / f).read_bytes()).hexdigest() for f in payload} == meta['original']
release = 'autonomy-' + meta['gateway_pin'][:12] + '-' + meta['task_pin'][:8]
target = root / 'releases' / release
assert not target.exists()
backup = '/var/lib/autonomy-v1/backups/' + release + '.enc'
key = '/var/lib/autonomy-v1/secrets/' + release + '.key'
subprocess.run(['runuser', '-u', 'autonomy-v1', '--', 'env', 'XDG_RUNTIME_DIR=/run/user/992',
                'HOME=/var/lib/autonomy-v1',
                'python3', '/var/lib/autonomy-v1/backup_restore.py', 'backup', 'autonomy', backup,
                '--key-file', key], cwd='/var/lib/autonomy-v1', check=True, timeout=60)
shutil.copytree(old.parent, target, symlinks=True, ignore=shutil.ignore_patterns('__pycache__'))
for file, body in payload.items():
    destination = target / 'app' / file
    compile(body, str(destination), 'exec')
    destination.write_bytes(body)
(target / 'release.json').write_text(json.dumps({**meta, 'release': release}, indent=2) + '\n')

def activate(app):
    staging = root / ('.current-' + release)
    if staging.is_symlink():
        staging.unlink()
    staging.symlink_to(app)
    os.replace(staging, link)
    subprocess.run(['systemctl', 'restart', 'autonomy-v1-gateway.service'], check=True, timeout=60)
    values = dict(line.split('=', 1) for line in Path('/var/lib/autonomy-v1/secrets/gateway-app.env').read_text().splitlines()
                  if '=' in line and not line.startswith('#'))
    ca = shlex.split(values['AUTONOMY_PILOT_TLS_CA_FILE'])[0]
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=ca)))
    deadline = time.monotonic() + 40
    while True:
        try:
            with opener.open('https://127.0.0.1:30889/health', timeout=2) as response:
                assert response.status == 200
            pid = int(subprocess.check_output(['systemctl', 'show', '-p', 'MainPID', '--value', 'autonomy-v1-gateway.service']))
            assert Path(f'/proc/{pid}/cwd').resolve(strict=True) == app
            return
        except (OSError, AssertionError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.5)

try:
    activate(target / 'app')
except Exception:
    activate(old)
    raise
print(json.dumps({'gateway_release': release, 'gateway_pin': meta['gateway_pin'], 'backup': backup,
                  'gateway_health': 'ready', 'dependency_release_unchanged': True}))
'''

ssh = ['ssh', '-i', '/home/agent/work/vps-access/vps-root-ed25519',
       '-o', 'UserKnownHostsFile=/home/agent/work/vps-access/vps-known-hosts',
       '-o', 'StrictHostKeyChecking=yes', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=8', 'root@62.238.55.207']
result = subprocess.run([*ssh, 'python3 -c ' + shlex.quote(remote) + ' ' + shlex.quote(json.dumps(meta))],
                        input=payload, timeout=200)
sys.exit(result.returncode)
