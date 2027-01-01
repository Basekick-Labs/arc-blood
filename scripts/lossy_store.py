"""SeaweedFS (scripts/fetch-seaweedfs.sh) behind a proxy that loses answers and requests, for the tests that kill the server."""
import contextlib, hashlib, os, random, re, socket, sys, threading, time, urllib.parse

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

class Proxy:
    """Between the server and the store. Its port is in the signed requests, and SeaweedFS takes what they say."""
    def __init__(self, port, seed):
        self.to, self.faults, self.lost, self.lost_writes, self.dropped = port, False, 0, 0, 0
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
        try:
            with client:
                data = b''
                while b'\r\n\r\n' not in data:
                    more = client.recv(65536)
                    if not more: return
                    data += more
                head, body = data.split(b'\r\n\r\n', 1)
                fields = dict(x.lower().split(b':', 1) for x in head.split(b'\r\n')[1:])
                while len(body) < int(fields.get(b'content-length', 0)):
                    more = client.recv(1 << 20)
                    if not more: return
                    body += more
                chance = self.rnd.random() if self.faults else 1
                if self.is_cut: return
                if chance < 0.05: self.dropped += 1; return
                if self.wait: time.sleep(self.wait(head.split(b'\r\n')[0]))
                lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
                key = self.data_file(head.split(b'\r\n')[0].decode())
                # One such write at a time, so that each content is seen.
                with self.turn if key else contextlib.nullcontext():
                    with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
                        store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']) + body)
                        answer = b''.join(iter(lambda: store.recv(1 << 20), b''))
                    if key and b' 200' in answer[:12]: self.note(key)
                if self.last and self.last(head.split(b'\r\n')[0]): self.is_cut = True; return
                if chance < 0.15:
                    self.lost += 1; self.lost_writes += head[:4] in (b'PUT ', b'POST')
                    return
                client.sendall(answer)
        except OSError: pass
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
