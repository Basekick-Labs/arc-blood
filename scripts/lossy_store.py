"""SeaweedFS (scripts/fetch-seaweedfs.sh) behind a proxy that loses answers and requests, for the tests that kill the server."""
import os, random, socket, sys, threading

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

class Proxy:
    """Between the server and the store. Its port is in the signed requests, and SeaweedFS takes what they say."""
    def __init__(self, port, seed):
        self.to, self.faults, self.lost, self.lost_writes, self.dropped = port, False, 0, 0, 0
        # When this answers true for the first line of a request, that is the last one that the store gets.
        self.last, self.is_cut = None, False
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
                lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
                with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
                    store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']) + body)
                    answer = b''.join(iter(lambda: store.recv(1 << 20), b''))
                if self.last and self.last(head.split(b'\r\n')[0]): self.is_cut = True; return
                if chance < 0.15:
                    self.lost += 1; self.lost_writes += head[:4] in (b'PUT ', b'POST')
                    return
                client.sendall(answer)
        except OSError: pass
    def mend(self): self.last, self.is_cut = None, False

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class LossyStore:
    """`proxy.faults` turns the losses on. The test itself goes past the proxy."""
    bucket = 'kill'
    def __init__(self, seed):
        self.store = s3.Store(free_port); self.proxy = Proxy(self.store.port, seed)
        assert self.store.call('PUT', '/' + self.bucket)[0] in (200, 409)
    def get(self, key):
        status, body, _ = self.store.call('GET', '/%s/%s' % (self.bucket, key)); assert status == 200, (key, status)
        return body
    def keys(self, prefix):
        """The keys that start with `prefix`, without it."""
        b = s3.Bucket.__new__(s3.Bucket); b.store, b.name, b.prefix = self.store, self.bucket, prefix.rstrip('/')
        return [k.removeprefix(prefix) for k in b.list() if k.startswith(prefix)]
    def settings(self, prefix):
        """For a server with its data under `prefix`."""
        return dict(ARC_STORAGE_BACKEND='s3', ARC_STORAGE_S3_BUCKET=self.bucket, ARC_STORAGE_S3_PREFIX=prefix, ARC_STORAGE_S3_ENDPOINT='http://127.0.0.1:%d' % self.proxy.port,
            ARC_STORAGE_S3_PATH_STYLE='true', ARC_STORAGE_S3_ACCESS_KEY=s3.KEY, ARC_STORAGE_S3_SECRET_KEY=s3.SECRET)
