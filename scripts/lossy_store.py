"""SeaweedFS (scripts/fetch-seaweedfs.sh) behind a proxy that loses answers and requests, for the tests that kill the server."""
import contextlib, hashlib, os, random, re, socket, struct, sys, threading, time, urllib.parse

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

def no_answer(text):
    """Whether DuckDB says that the store's answer did not come or was cut off: an end, a reset, or too few bytes. A missing or damaged file says something else."""
    return any(x in text for x in ('Server returned nothing', 'Failure when receiving data from the peer', 'Short read for HTTP GET', 'Transferred a partial file'))


class Proxy:
    """Between the server and the store. Its port is in the signed requests, and SeaweedFS takes what they say."""
    def __init__(self, port, seed):
        self.to, self.faults, self.lost, self.lost_writes, self.dropped = port, False, 0, 0, 0
        self.connections, self.reused, self.lost_used = 0, 0, 0
        # When this answers true for the first line of a request, that is the last one that the store gets.
        self.last, self.is_cut = None, False
        self.read, self.contents, self.rewritten, self.turn = None, {}, [], threading.Lock()
        # How long a request waits, by its first line.
        self.wait = None
        self.rnd, self.socket = random.Random(seed), socket.create_server(('127.0.0.1', 0), backlog=100)
        self.port = self.socket.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while True: threading.Thread(target=self.serve, args=(self.socket.accept()[0],), daemon=True).start()
    def serve(self, client):
        """The server keeps its connections, so the losses come over used ones too. Each request goes to the store over a new one."""
        self.connections += 1; count = 0
        try:
            with client:
                client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); data = b''
                while (request := self.request(client, data)) and self.pass_on(client, *request[:3], used=count > 0): count += 1; data = request[3]
        except OSError: pass
    def request(self, client, data):
        """The next request on the connection: its head, its fields, its body, and what came after it."""
        while b'\r\n\r\n' not in data:
            more = client.recv(65536)
            if not more: return None
            data += more
        head, body = data.split(b'\r\n\r\n', 1)
        fields = {k.lower(): v.strip() for k, v in (x.split(b':', 1) for x in head.split(b'\r\n')[1:])}
        size = int(fields.get(b'content-length', 0)); parts, have = [body], len(body)
        while have < size:
            more = client.recv(1 << 20)
            if not more: return None
            parts.append(more); have += len(more)
        body = b''.join(parts); return head, fields, body[:size], body[size:]
    def lose(self, client):
        """Half of the connections break, the others end."""
        if self.rnd.random() < 0.5: client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        return False
    def pass_on(self, client, head, fields, body, used=False):
        """False when the connection is at its end. `used`: it had a request before."""
        self.reused += used
        chance = self.rnd.random() if self.faults else 1; first = head.split(b'\r\n')[0]
        if self.is_cut: return False
        if chance < 0.05: self.dropped += 1; self.lost_used += used; return self.lose(client)
        if self.wait: time.sleep(self.wait(first))
        lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
        key = self.data_file(first.decode())
        # One such write at a time, so that each content is seen.
        with self.turn if key else contextlib.nullcontext():
            with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
                store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']) + body)
                answer = b''.join(iter(lambda: store.recv(1 << 20), b''))
            if key and b' 200' in answer[:12]: self.note(key)
        if self.last and self.last(first): self.is_cut = True; return False
        if chance < 0.15:
            self.lost += 1; self.lost_used += used; self.lost_writes += head[:4] in (b'PUT ', b'POST')
            # Some of them end inside the answer. For DuckDB never inside its head: it takes a file for empty then, and the
            # query fails as with a damaged file, which the tests must not accept.
            first = answer.find(b'\r\n\r\n') + 4 if b'duckdb' in fields.get(b'user-agent', b'').lower() else 1
            if chance > 0.12 and len(answer) > first: client.sendall(answer[:self.rnd.randrange(first, len(answer))])
            return self.lose(client)
        top, _, rest = answer.partition(b'\r\n\r\n'); top = [x for x in top.split(b'\r\n') if not x.lower().startswith(b'connection:')]
        ends = any(x.lower().startswith((b'content-length:', b'transfer-encoding:')) for x in top) or top[0].split(b' ')[1:2] in ([b'204'], [b'304'])
        # After some answers the store closes, as S3 does.
        stays = ends and fields.get(b'connection', b'').lower() != b'close'
        client.sendall(b'\r\n'.join(top + ([] if stays else [b'Connection: close'])) + b'\r\n\r\n' + rest)
        return stays and chance > 0.2
    def data_file(self, line):
        """The path of the data file that a request with this first line writes."""
        method, target = line.split(' ')[:2]; path, _, query = target.partition('?'); path = urllib.parse.unquote(path)
        ends = method == 'PUT' and 'uploadId' not in query or method == 'POST' and 'uploadId=' in query
        return path if ends and path.endswith('.parquet') and '/_schema/' not in path else None
    def note(self, path):
        """A data file has one content, for ever: a query reads it a part at a time, and nothing would tell it that the rest is
        of another one (pkg/query/versions.blood). So no writer may use a name again. Only the files in `_schema/` change."""
        body = self.read(path)
        if body is not None and self.contents.setdefault(path, hashlib.sha256(body).digest()) != hashlib.sha256(body).digest(): self.rewritten.append(path)
    def summary(self):
        """What it did. Without requests over used connections a test shows little about a server that keeps them."""
        assert self.lost_used, 'nothing was lost on a used connection'
        return 'the proxy lost %d answers, %d of them to writes, and %d requests; %d of its requests came over a used connection, %d of these were lost, and there were %d connections' % (self.lost, self.lost_writes, self.dropped, self.reused, self.lost_used, self.connections)
    def mend(self): self.last, self.is_cut = None, False

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class LossyStore:
    """`proxy.faults` turns the losses on. The test itself goes past the proxy."""
    bucket = 'kill'
    def __init__(self, seed):
        self.store = s3.Store(free_port); self.proxy = Proxy(self.store.port, seed)
        self.proxy.read = lambda path: (lambda a: a[1] if a[0] == 200 else None)(self.store.call('GET', path))
        assert self.store.call('PUT', '/' + self.bucket)[0] in (200, 409)
    def get(self, key):
        status, body, _ = self.store.call('GET', '/%s/%s' % (self.bucket, key)); assert status == 200, (key, status)
        return body
    def keys(self, prefix):
        """The keys that start with `prefix`, without it. Every test asks for them, so it is here that a writer is caught."""
        assert not self.proxy.rewritten, ('data files with a second content under their name', self.proxy.rewritten)
        b = s3.Bucket.__new__(s3.Bucket); b.store, b.name, b.prefix = self.store, self.bucket, prefix.rstrip('/')
        return [k.removeprefix(prefix) for k in b.list() if k.startswith(prefix)]
    def uploads(self, prefix):
        """The keys with an upload that is still open."""
        status, body, _ = self.store.call('GET', '/' + self.bucket, query=[('uploads', ''), ('prefix', prefix)]); assert status == 200, (status, body)
        return re.findall(rb'<Key>([^<]*)</Key>', body)
    def settings(self, prefix):
        """For a server with its data under `prefix`."""
        return dict(ARC_STORAGE_BACKEND='s3', ARC_STORAGE_S3_BUCKET=self.bucket, ARC_STORAGE_S3_PREFIX=prefix, ARC_STORAGE_S3_ENDPOINT='http://127.0.0.1:%d' % self.proxy.port,
            ARC_STORAGE_S3_PATH_STYLE='true', ARC_STORAGE_S3_ACCESS_KEY=s3.KEY, ARC_STORAGE_S3_SECRET_KEY=s3.SECRET)
