"""Cold storage with many files in one table. Runs and ends by itself. python3 run.py TREE DATA MINUTES
TREE: a checkout with target/moves/arc and SeaweedFS. DATA: what prepare.py has made. Each result goes to results-<time>.jsonl at once."""
import atexit, datetime, json, os, re, shutil, sys, threading, time
tree, data, limit = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), float(sys.argv[3]) * 60; began = time.monotonic()
out = open(os.path.dirname(os.path.abspath(__file__)) + '/results-%s.jsonl' % time.strftime('%H%M%S'), 'w')
def note(what, **v): line = json.dumps(dict(at=round(time.monotonic() - began, 1), what=what, **v)); out.write(line + '\n'); out.flush(); print(line, flush=True)
def cut():
    note('cut off by the limit')
    try: atexit._run_exitfuncs()   # stops the servers and the store; os._exit would leave them
    finally: os._exit(3)
src = open(tree + '/scripts/cold_moves.py').read(); head = src[:src.index('def kills(a):')]
sys.argv = [tree + '/scripts/cold_moves.py', tree + '/target/moves/arc', '1']; __file__ = sys.argv[0]; os.chdir(tree)
exec(compile(head, sys.argv[0], 'exec'))
timer = threading.Timer(limit - 30, cut); timer.daemon = True; timer.start()
FILES, ROWS = map(int, re.search(r'data-(\d+)-(\d+)', data).groups()); ALL = FILES * ROWS
middle = datetime.date(2024, 12, 31) - datetime.timedelta(days=FILES // 2)
DAY = "SELECT count(*) FROM m.big WHERE time >= '%s' AND time < '%s'" % (middle, middle + datetime.timedelta(days=1))
seen = {}
def heard(line):
    k = line.split()[0]; seen[k] = seen.get(k, 0) + 1; return 'pass'
# The proxy asks `plan` only about changes. Here every request counts.
serve = proxy.forward
def forward(request): heard(request[:200].decode(errors='replace')); return serve(request)
proxy.forward = forward
def timed(what, f, **v):
    seen.clear(); t = time.monotonic(); r = f(); note(what, seconds=round(time.monotonic() - t, 3), requests=dict(seen), **v); return r
def sql(text):
    status, body = a.ask('POST', '/api/v1/query', json.dumps({'sql': text}), {'content-type': 'application/json'}, wait=600); assert status == 200, (status, body[:500]); return json.loads(body)['data']
def memory(): return int(os.popen('ps -o rss= -p %d' % a.live.pid).read() or 0) // 1024
def queries(when):
    for name, text, want in (('whole table', 'SELECT count(*) FROM m.big', [[ALL]]), ('whole table again', 'SELECT count(*) FROM m.big', [[ALL]]),
            ('one day', DAY, [[ROWS]]), ('one day again', DAY, [[ROWS]]),
            ('last 30 days of data', "SELECT count(*), sum(v) FROM m.big WHERE time >= '2024-12-02'", [[30 * ROWS, 30 * (ROWS * (ROWS - 1) // 2)]])):
        got = timed('query, %s: %s' % (when, name), lambda: sql(text)); assert got == want, (name, got, want)
def list_size(): p = a.dir + '/data/_arc_tiering/files/m/big.json'; return os.path.getsize(p) if os.path.exists(p) else 0

note('processes', me=os.getpid(), root=root)
a = Server('a'); a.env.pop('ARC_TIERED_STORAGE_MIGRATION_BATCH_SIZE'); a.env.pop('ARC_TIERED_STORAGE_MIGRATION_MAX_CONCURRENT'); a.env['ARC_DELETE_ENABLED'] = 'true'   # the defaults: 100 and 4
shutil.copytree(data, a.dir + '/data'); note('data is there', files=FILES, rows=ALL, mb=sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(data) for f in fs) >> 20)
timed('start, all hot', a.start); queries('all hot'); note('memory', mb=memory())
status, text = timed('scan', lambda: a.ask('POST', '/api/v1/tiering/scan', wait=900)); assert status == 200, text
done = {}
def move():
    try: done['answer'] = a.ask('POST', '/api/v1/tiering/migrate', wait=limit)
    except OSError as e: done['answer'] = (0, repr(e))
def one_move():
    t = threading.Thread(target=move, daemon=True); t.start(); last = time.monotonic()
    while t.is_alive():
        t.join(1)
        if time.monotonic() - last > 20 and t.is_alive():
            last = time.monotonic(); note('moving', left=len(a.hot()), list_kb=list_size() >> 10, mb=memory())
            timed('query while files move: one day', lambda: sql(DAY))
    return done['answer']
until('the store', lambda: a.ask('POST', '/api/v1/tiering/reconcile')[0] == 200, 60)
status, text = timed('move', one_move); note('answer', status=status, text=text[:600])
timed('hot copies gone', lambda: until('the hot copies', lambda: not a.hot(), 600)); note('list', kb=list_size() >> 10, mb=memory())
queries('all cold')
a.end(); timed('start after a kill, all cold', a.start); timed('first count after it', lambda: until('the lists', lambda: a.count('big')[0] == ALL, 120)); queries('all cold, new process')
status, text = timed('scan, all cold', lambda: a.ask('POST', '/api/v1/tiering/scan', wait=900)); assert status == 200, text
for path in ('status', 'files?limit=100', 'stats'): timed('GET ' + path, lambda: a.ask('GET', '/api/v1/tiering/' + path))
status, text = timed('delete the database', lambda: a.ask('DELETE', '/api/v1/databases/m?confirm=true', wait=900)); note('answer', status=status, text=text[:400])
timed('objects gone', lambda: until('the objects', lambda: json.loads(a.ask('GET', '/api/v1/tiering/status')[1])['cold_files']['to_remove'] == 0, 900))
a.stop(); note('end')
