#!/usr/bin/env python3
"""Ends the process that reads a Parquet import in every way, and the server while that process hangs.

    DUCKDB=target/duckdb-cli python3 scripts/import_reader.py target/arc

- While a file is read, the process has nothing of the server: no socket, no database, no log, no file of the storage, and an empty environment. On Linux the system would end it before the server.
- It ends by a signal that a process gets for what it does itself: the answer is 422, the server lives, and nothing was written.
- It is killed from outside: 503, and the same file can be sent again. A signal to stop, which a whole service gets, does nothing to it.
- It is busy in DuckDB when its standard input is closed: it ends, although nobody closed its output.
- The server and it are told to stop at once: the import comes to its end.
- It hangs: a server that is stopped ends it. When the server is killed, a new one gets the port at once, and the reader ends by itself.
- Imports at the same time have readers of their own, and one that ends doesn't touch the others.
No process and no temporary file is left behind.
"""
import http.client, json, os, struct, shutil, signal, socket, subprocess, sys, tempfile, threading, time

BIN, DUCKDB = os.path.realpath(sys.argv[1]), os.path.realpath(os.environ['DUCKDB'])
ROWS = 6_000_000
root = os.path.realpath(tempfile.mkdtemp(prefix='import-reader-'))
with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_AUTH_ENABLED': 'false',
       'ARC_INGEST_IMPORT_WRITE_CONCURRENCY': '2', 'ARC_DATABASE_TEMP_DIRECTORY': root + '/tmp', 'ARC_WAL_ENABLED': 'true', 'NOT_FOR_THE_READER': 'x'}
LINUX = sys.platform.startswith('linux')
live, old = None, []

def out(*a): return subprocess.run(a, capture_output=True, text=True).stdout

def ask(method, path, body=None, headers={}, wait=120):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=wait)
    try: c.request(method, path, body, headers); a = c.getresponse(); return a.status, a.read().decode()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e)
    finally: c.close()

def start():
    global live
    assert live is None or live.poll() is not None, 'a server still runs'
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    end = time.time() + 60
    while ask('GET', '/ready')[0] != 200:
        assert live.poll() is None and time.time() < end, 'the server does not start'
        time.sleep(0.05)

def readers(of=None):
    """The readers that the server has started."""
    found = []
    for line in out('ps', '-A', '-o', 'pid=,ppid=,command=').splitlines():
        pid, parent, command = line.split(None, 2)
        if int(parent) == (of or live.pid) and 'read-parquet' in command: found.append(int(pid))
    return found

def runs(pid): return out('ps', '-o', 'stat=', '-p', str(pid)).strip()[:1] not in ('', 'Z')

def open_files(pid):
    """Number and name of what a process has open."""
    if LINUX:
        found = []
        for n in os.listdir(f'/proc/{pid}/fd'):
            try: found.append((n, os.readlink(f'/proc/{pid}/fd/{n}')))
            except OSError: pass
        return found
    files, fd = [], ''
    for line in out('lsof', '-nP', '-w', '-p', str(pid), '-F', 'fn').splitlines():
        if line[0] == 'f': fd = line[1:]
        elif line[0] == 'n' and fd[:1].isdigit(): files.append((fd, line[1:]))
    return files

class Import:
    """An import whose reader is stopped while it reads the file. On a busy machine it can be over before, and then another one is sent."""
    def __init__(self, table, known=()):
        self.table = table
        for self.before in range(8):
            self.answer = None
            self.thread = threading.Thread(target=self.send, daemon=True); self.thread.start()
            if self.stop(known): return
            assert self.answer[0] == 200, self.answer
        raise AssertionError('no reader was caught')
    def stop(self, known):
        while self.answer is None:
            new = [p for p in readers() if p not in known]
            if not new or not any(name.endswith('upload.parquet') for _, name in open_files(new[0])): continue
            self.reader = new[0]
            try: os.kill(self.reader, signal.SIGSTOP)
            except ProcessLookupError: pass
            time.sleep(0.2)
            # Stopped, or answered in between.
            if self.answer is None: return True
        return False
    def send(self): self.answer = ask('POST', f'/api/v1/import/parquet?measurement={self.table}', BODY, {'content-type': 'multipart/form-data; boundary=EDGE', 'x-arc-database': 'd'})
    def end(self, number):
        os.kill(self.reader, number)
        if number != signal.SIGKILL: os.kill(self.reader, signal.SIGCONT)
        self.thread.join(60); assert self.answer, 'the import does not end'
        return self.answer

def gone(pid, seconds=10):
    end = time.time() + seconds
    while runs(pid): assert time.time() < end, f'the reader {pid} is still there'; time.sleep(0.05)

def nothing_left():
    end = time.time() + 10
    while (left := os.listdir(root + '/tmp/import')) or readers(): assert time.time() < end, (left, readers()); time.sleep(0.05)

def count(table):
    """Rows of each import of the table that came to its end."""
    status, body = ask('POST', '/api/v1/query', '{"sql": "SELECT count(*) AS n FROM d.%s"}' % table, {'content-type': 'application/json'})
    return json.loads(body)['data'][0][0] if status == 200 and json.loads(body)['data'] else 0

try:
    subprocess.run([DUCKDB, '-c', f"COPY (SELECT 1700000000000000 + i AS time, i AS id, 'text ' || i AS t FROM range({ROWS}) r(i)) TO '{root}/f.parquet' (FORMAT parquet, ROW_GROUP_SIZE 100000)"], check=True)
    BODY = b'--EDGE\r\nContent-Disposition: form-data; name="file"; filename="f.parquet"\r\n\r\n' + open(root + '/f.parquet', 'rb').read() + b'\r\n--EDGE--\r\n'
    start()

    one = Import('first')
    files = open_files(one.reader)
    mine = f'{root}/tmp/import/'
    for fd, name in files:
        # Pipes, and what DuckDB and the system make for themselves: event queues have no name that says more.
        good = name.startswith(mine) or not (name.startswith('/') or 'TCP' in name or '127.0.0.1' in name or 'socket' in name) or name.startswith('/proc/') or name in ('/dev/null', '/dev/urandom')
        assert good, f'the reader has {name} as {fd}'
    if LINUX:
        names = [v.split(b'=')[0] for v in open(f'/proc/{one.reader}/environ', 'rb').read().split(b'\0') if v]
        assert set(names) <= {b'LD_LIBRARY_PATH', b'MALLOC_ARENA_MAX', b'GLIBC_TUNABLES'}, names
        score = [int(open(f'/proc/{p}/oom_score_adj').read()) for p in (one.reader, live.pid, os.getpid())]
        assert score[0] == 1000 and score[1] == score[2], f'reader, server and this script have {score}'
    else: assert 'NOT_FOR_THE_READER' not in out('ps', '-E', '-o', 'command=', '-p', str(one.reader))
    status, body = one.end(signal.SIGCONT)
    assert status == 200 and f'"rows_imported":{ROWS}' in body, (status, body)
    nothing_left(); print('a reader has only its own files:', len(files), 'open')

    for name, want in [('SEGV', 422), ('ABRT', 422), ('BUS', 422), ('KILL', 503), ('TERM', 200), ('INT', 200), ('HUP', 200)]:
        caught = Import('t_' + name.lower()); status, body = caught.end(getattr(signal, 'SIG' + name))
        assert status == want and (want == 503) == ('import rejected (retry)' in body), (name, status, body)
        assert live.poll() is None and ask('GET', '/health')[0] == 200, 'the server did not live through it'
        nothing_left(); assert count(caught.table) == ROWS * (caught.before + (want == 200)), 'the rows are not those of the imports that answered 200'
        print(name, status)

    os.mkdir(root + '/alone')
    alone = subprocess.Popen([BIN, 'read-parquet'], env={}, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    try:
        def send(kind, body): alone.stdin.write(struct.pack('<QQ', kind, len(body)) + body); alone.stdin.flush()
        send(2, json.dumps({'protocol': 1, 'directory': root + '/alone', 'memory': 200_000_000, 'background_threads': False}).encode())
        assert struct.unpack('<QQ', alone.stdout.read(16)) == (1, 8) and alone.stdout.read(8) == struct.pack('<Q', 1)
        send(3, b'SELECT sum(hash(a)) FROM range(1000000000000) r(a)')
        time.sleep(1)
        for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP): alone.send_signal(number)
        time.sleep(1); assert alone.poll() is None, 'a reader at work ended by a signal to stop'
        alone.stdin.close(); assert alone.wait(20) == 0
    finally:
        if alone.poll() is None: alone.kill(); alone.wait()
    print('a reader at work ends with its standard input')

    one = Import('two_a'); other = Import('two_b', [one.reader])
    assert one.end(signal.SIGSEGV)[0] == 422 and runs(other.reader) and other.end(signal.SIGCONT)[0] == 200
    nothing_left(); print('one of two ends')

    hung = Import('hung'); live.send_signal(signal.SIGTERM)
    began = time.time(); live.wait(60); gone(hung.reader)
    assert not os.listdir(root + '/tmp/import'), 'files of a reader are left'
    print('a stopped server ends a reader that hangs')

    start(); one = Import('all'); os.kill(one.reader, signal.SIGTERM); live.send_signal(signal.SIGTERM)
    status, body = one.end(signal.SIGCONT); live.wait(60); gone(one.reader)
    assert status == 200, (status, body)
    print('an import comes to its end when server and reader are told to stop')

    # The system wakes a group of stopped processes whose parent is gone, and hangs up on it. One that runs sees the end of its standard input.
    start()
    for how in ('stopped', 'running'):
        hung = Import('hung'); old.append(hung.reader)
        if how == 'running': os.kill(hung.reader, signal.SIGCONT)
        assert hung.answer is None, hung.answer
        live.kill(); live.wait(); start(); gone(hung.reader); old.clear()
        print(f'the server is killed: the port is free at once, and the {how} reader ends')
    status, body = ask('POST', '/api/v1/import/parquet?measurement=last', BODY, {'content-type': 'multipart/form-data; boundary=EDGE', 'x-arc-database': 'd'})
    assert status == 200, (status, body)
    print('ok')
except BaseException:
    if os.path.exists(root + '/log'): print(open(root + '/log', errors='replace').read()[-4000:], file=sys.stderr)
    raise
finally:
    for p in old:
        try: os.kill(p, signal.SIGKILL)
        except OSError: pass
    if live and live.poll() is None: live.kill(); live.wait()
    shutil.rmtree(root, ignore_errors=True)
