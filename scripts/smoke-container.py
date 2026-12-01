#!/usr/bin/env python3
"""Check auth, nonroot startup, and volume persistence of a local image."""
import base64
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

image = sys.argv[1] if len(sys.argv) > 1 else 'sefo-server:integration'
name = 'sefo-smoke-' + uuid.uuid4().hex[:12]
volume = name + '-data'
token = 'container-integration-test-token'

def docker(*args):
    return subprocess.check_output(['docker', *args], text=True).strip()

def start():
    docker('run', '-d', '--name', name, '-p', '127.0.0.1::8080',
           '-e', 'SEFO_TOKEN=' + token, '-v', volume + ':/data', image)
    port = docker('port', name, '8080').rsplit(':', 1)[1]
    url = 'http://127.0.0.1:' + port
    deadline = time.monotonic() + 20
    while True:
        try:
            with urllib.request.urlopen(url + '/healthz', timeout=1) as response:
                assert response.status == 204
                return url
        except (OSError, urllib.error.URLError):
            if time.monotonic() > deadline:
                raise RuntimeError('container failed to start: ' + docker('logs', name))
            time.sleep(.05)

def request(url, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url + '/v1/vaults/smoke' + path, data=data,
            headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response) if response.status != 204 else None

try:
    docker('volume', 'create', volume)
    url = start()
    try:
        urllib.request.urlopen(url + '/v1/vaults/smoke/manifest?client_id=smoke')
        raise AssertionError('unauthenticated request accepted')
    except urllib.error.HTTPError as error:
        assert error.code == 401
    version = request(url, '/submit', {'client_id': 'smoke', 'sequence': 1,
          'file_id': 'note', 'base_revision': 0, 'path': 'note.md',
          'content': base64.b64encode(b'persistent note\n').decode(), 'deleted': False})
    request(url, '/ack', {'client_id': 'smoke', 'file_id': 'note', 'revision': version['revision']})
    assert docker('inspect', '--format', '{{.Config.User}}', name) in ('nonroot:nonroot', '65532:65532')
    docker('stop', '--time', '5', name)
    docker('rm',name)
    url = start()
    manifest = request(url, '/manifest?client_id=smoke')
    assert len(manifest['files']) == 1 and manifest['files'][0]['path'] == 'note.md'
    restored = request(url, '/files/note?client_id=smoke&revision=' + str(version['revision']))
    assert base64.b64decode(restored['content']) == b'persistent note\n'
    print('PASS: authenticated nonroot container retains its vault across restart')
finally:
    subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(['docker', 'volume', 'rm', volume], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
