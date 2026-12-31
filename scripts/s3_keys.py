#!/usr/bin/env python3
"""Runs the server with keys to its store that live for seconds.

    python3 scripts/s3_keys.py target/arc

A service like that of ECS gives the keys, and a proxy before SeaweedFS (scripts/fetch-seaweedfs.sh) refuses those that
have ended, as AWS does. The keys change while the server writes and queries, also in the middle of a query and of a DELETE. Then the
service fails until the keys have ended, and comes back: every acknowledged row has to be there once, without a
start. No key may show up in the log or in an answer. SLOW=1 also waits for the start to give up.
"""
import atexit, http.client, http.server, json, os, re, signal, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

BIN = os.path.abspath(sys.argv[1])
LIFE = 16
KEYS = [('KEYCANARY%d' % i, 'SECRETCANARY%d' % i, 'TOKENCANARY%d' % i) for i in range(200)]
PROOF = 'PROOFCANARY'

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class Service(http.server.BaseHTTPRequestHandler):
    """Gives the next key at every request, or fails."""
    status, given, ends = 200, 0, {}
    def do_GET(self):
        c = Service
        if self.headers.get('authorization') != PROOF: return self.say(401, {})
        # As the message of a real service might.
        if c.status != 200: return self.say(c.status, {'code': 'Nope', 'message': 'SECRETCANARY'})
        key, secret, token = KEYS[c.given]; end = time.time() + LIFE; c.ends[key] = end; c.given += 1
        self.say(200, {'AccessKeyId': key, 'SecretAccessKey': secret, 'Token': token, 'Expiration': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(end))})
    def say(self, status, body):
        body = json.dumps(body).encode(); self.send_response(status); self.send_header('Content-Length', str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *_): pass

class Proxy:
    """Checks the key and the token of each request. `pause` slows down reads of files."""
    def __init__(self, to):
        self.to, self.pause, self.used, self.slow, self.refused = to, 0, set(), [], 0
        self.socket = socket.create_server(('127.0.0.1', 0), backlog=100); self.port = self.socket.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while True: threading.Thread(target=self.serve, args=(self.socket.accept()[0],), daemon=True).start()
    def serve(self, client):
        try:
            with client:
                data = b''
                while b'\r\n\r\n' not in data:
                    more = client.recv(65536)
                    if not more: return
                    data += more
                head, body = data.split(b'\r\n\r\n', 1)
                fields = dict(x.split(b':', 1) for x in head.split(b'\r\n')[1:]); fields = {k.lower(): v.strip() for k, v in fields.items()}
                while len(body) < int(fields.get(b'content-length', 0)):
                    more = client.recv(1 << 20)
                    if not more: return
                    body += more
                key = re.search(rb'Credential=([^/]+)/', fields[b'authorization']).group(1).decode()
                token = fields.get(b'x-amz-security-token', b'').decode()
                if token != dict((k, t) for k, _, t in KEYS)[key] or time.time() >= Service.ends[key]:
                    self.refused += 1
                    text = b'<Error><Code>ExpiredToken</Code><Message>The provided token has expired. ' + key.encode() + b'</Message></Error>'
                    if head.startswith(b'HEAD'): text = b''
                    return client.sendall(b'HTTP/1.1 400 Bad Request\r\nContent-Type: application/xml\r\nContent-Length: %d\r\nConnection: close\r\n\r\n' % len(text) + text)
                self.used.add(key)
                if b'/slow/' in head and head.startswith(b'GET'): self.slow.append(key)
                if self.pause and head.startswith(b'GET') and b'.parquet' in head.split(b'\r\n')[0]: time.sleep(self.pause)
                lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
                with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
                    store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']) + body)
                    client.sendall(b''.join(iter(lambda: store.recv(1 << 20), b'')))
        except OSError: pass

store = s3.Store(free_port, [(k, s) for k, s, _ in KEYS]); proxy = Proxy(store.port)
assert store.call('PUT', '/keys')[0] in (200, 409)
service = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Service); threading.Thread(target=service.serve_forever, daemon=True).start()
d = tempfile.mkdtemp(prefix='arc-s3-keys-'); port = free_port(); heard = []
with open(d + '/proof', 'w') as f: f.write(PROOF + '\n')
env = {'PATH': '/usr/bin:/bin', 'HOME': d, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_PORT': str(port), 'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_STORAGE_BACKEND': 's3', 'ARC_STORAGE_S3_BUCKET': 'keys', 'ARC_LOG_LEVEL': 'debug', 'ARC_DATABASE_THREAD_COUNT': '4',
       'ARC_STORAGE_S3_ENDPOINT': 'http://127.0.0.1:%d' % proxy.port, 'ARC_STORAGE_S3_PATH_STYLE': 'true', 'ARC_WAL_ENABLED': 'true', 'ARC_WAL_RECOVERY_INTERVAL_SECONDS': '2', 'ARC_SERVER_STORAGE_CREDENTIALS_FAIL_READY': 'true',
       'AWS_CONTAINER_CREDENTIALS_FULL_URI': 'http://127.0.0.1:%d/keys' % service.server_port, 'AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE': d + '/proof'}
log = open(d + '/log', 'ab'); live = None
def start():
    global live
    live = subprocess.Popen([BIN], cwd=d, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
atexit.register(lambda: live and live.poll() is None and live.kill())

def ask(method, path, body=None, headers={}):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=60)
    try:
        c.request(method, path, body, headers); r = c.getresponse(); text = r.read().decode(); heard.append(text); return r.status, text
    finally: c.close()
def query(sql): return ask('POST', '/api/v1/query', json.dumps({'sql': sql}), {'content-type': 'application/json'})
def write(i, m='m'):
    status, text = ask('POST', '/api/v1/write/line-protocol', '%s id=%di %d\n' % (m, i, 1_700_000_000_000_000_000 + i * 3_600_000_000_000), {'x-arc-database': 'k'}); assert status == 204, (status, text)
def delete(where): return ask('POST', '/api/v1/delete', json.dumps({'database': 'k', 'measurement': 'del', 'where': where, 'confirm': True}), {'content-type': 'application/json'})
def left(): return query('SELECT count(*), sum(id) FROM k.del')[1].replace(' ', '')
def flush(): return ask('POST', '/api/v1/write/line-protocol/flush')[0]
def hot(): return json.loads(ask('GET', '/health')[1])['storage']['hot']
def until(what, good, most=30):
    end = time.monotonic() + most
    while not good():
        assert time.monotonic() < end and live.poll() is None, 'waited for: ' + what
        time.sleep(0.1)
def up():
    def ready():
        try: return ask('GET', '/ready')[0] == 200
        except OSError: return False
    until('the server', ready, 60)
def said(): return open(d + '/log', errors='replace').read()

# A service that refuses for good ends the start, with a text that names the sources.
Service.status = 403; start(); assert live.wait(20) != 0
for part in ('AWS_WEB_IDENTITY_TOKEN_FILE is not set', 'there is no AWS profile', 'CredentialsEndpointProvider: the credential service of the container answered with status 403'): assert part in said(), part
# One that does not answer yet does not; a signal ends the wait.
Service.status = 503; start(); until('the wait', lambda: 'trying again for up to 60 seconds' in said()); live.send_signal(signal.SIGTERM); assert live.wait(5) != 0
if os.environ.get('SLOW'):
    began = time.monotonic(); start(); assert live.wait(90) != 0 and 55 < time.monotonic() - began < 75, time.monotonic() - began
start(); time.sleep(2.5); assert live.poll() is None
Service.status = 200; up()

h = hot(); assert (h['credentials'], h['state'], h['source']) == ('sdk_managed', 'ok', 'CredentialsEndpointProvider') and 'expires_at' in h, h
n, end = 0, time.monotonic() + 1.6 * LIFE
while time.monotonic() < end:
    write(n); n += 1; assert flush() == 200
    status, text = query('SELECT count(*), count(DISTINCT id) FROM k.m'); assert status == 200 and '[[%d,%d]]' % (n, n) in text.replace(' ', ''), text
    time.sleep(0.2)
assert len(proxy.used) >= 3, proxy.used
print('%d rows written and counted with %d keys' % (n, len(proxy.used)))

# A query of files that DuckDB has not seen, begun just before new keys come.
for i in range(20): write(i, 'slow'); write(i, 'late')
assert flush() == 200
seen = Service.given; until('new keys', lambda: Service.given > seen); time.sleep(LIFE / 2 - 1.5)
proxy.slow.clear(); proxy.pause, before, began = 0.7, Service.given, time.monotonic()
status, text = query('SELECT count(*), sum(id) FROM k.slow'); took = time.monotonic() - began
print('a query of %.1f s, over %d changes of the keys: %d, with the keys %s' % (took, Service.given - before, status, sorted(set(proxy.slow))))
assert status == 200 and '[[20,190]]' in text and Service.given > before, text[:400]
proxy.pause = 0

# A DELETE that lasts longer than its first keys: of the rows below 100, one of the two in each file.
for i in range(10):
    status, text = ask('POST', '/api/v1/write/line-protocol', 'del id=%di %d\ndel id=%di %d\n' % (i, (t := 1_700_000_000_000_000_000 + i * 3_600_000_000_000), 100 + i, t + 1), {'x-arc-database': 'k'}); assert status == 204, text
assert flush() == 200
# The look for the rows is one statement, which has to end with the keys that it began with.
seen = Service.given; until('new keys', lambda: Service.given > seen)
proxy.pause, before, began = 0.25, Service.given, time.monotonic()
status, text = delete('id < 100'); took = time.monotonic() - began; proxy.pause = 0
print('a DELETE of %.1f s, over %d changes of the keys: %d' % (took, Service.given - before, status))
assert status == 200 and json.loads(text)['deleted_count'] == 10 and took > LIFE and '[[10,%d]]' % sum(range(100, 110)) in left(), (took, text[:600], left())

# No new keys until the old ones have ended.
Service.status = 500; until('degraded', lambda: hot()['state'] == 'degraded'); assert flush() == 200 and ask('GET', '/ready')[0] == 200 and hot()['consecutive_errors'] >= 1
# In the middle of a query: DuckDB itself meets the store's answer then, which has the key in it.
until('the last seconds', lambda: max(Service.ends.values()) - time.time() < 3); proxy.pause = 1.5
status, text = query('SELECT count(*), sum(id) FROM k.late'); proxy.pause = 0
print('a query whose keys end answers', status, text[-300:]); assert status == 503 and 'HTTP Error' in text and 'ExpiredToken' in text, text
until('expired', lambda: hot()['state'] == 'expired'); time.sleep(1)
for _ in range(5): write(n); n += 1
assert flush() == 500
status, text = query('SELECT count(*) FROM k.m'); print('with keys that have ended a query answers', status, text[:300]); assert status == 503, text
status, text = delete('id >= 100'); print('and a DELETE', status, text[:300]); assert status in (500, 503), text
status, text = ask('GET', '/ready'); assert status == 503 and json.loads(text)['reason'] == 'storage_credentials_expired' and json.loads(text)['tier'] == 'hot', text
assert ask('GET', '/health')[0] == 200
Service.status = 200; until('new keys', lambda: hot()['state'] == 'ok', 90)
assert ask('GET', '/ready')[0] == 200
def all_there():
    status, text = query('SELECT count(*), count(DISTINCT id) FROM k.m'); return status == 200 and '[[%d,%d]]' % (n, n) in text.replace(' ', '')
until('the rows that were acknowledged without keys', all_there, 60)
assert '[[10,' in left()
status, text = delete('id >= 104'); assert status == 200 and json.loads(text)['deleted_count'] == 6 and '[[4,' in left(), (text, left())
# DuckDB does not tell its secrets.
for sql in ('FROM duckdb_secrets()', 'SELECT * FROM duckdb_settings()'): assert query(sql)[0] == 400, sql
live.send_signal(signal.SIGTERM); assert live.wait(60) == 0
log.flush(); text = said()
for state in ('Cannot renew the keys', 'have ended and there are no new ones', 'are good again'): assert text.count(state) == 1, (state, text.count(state))
for where, x in [('the log', text)] + [('an answer', x) for x in heard]: assert 'CANARY' not in x, (where, x[max(0, x.find('CANARY') - 200):][:400])
store.call('GET', '/keys'); print('ok: %d rows, each once; %d requests with ended keys were refused' % (n, proxy.refused))
