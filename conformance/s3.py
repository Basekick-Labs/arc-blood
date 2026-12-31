"""One SeaweedFS for a run of the harness, and a bucket on it for each server directory."""
import atexit, contextlib, datetime, hashlib, hmac, http.client, os, re, shutil, signal, socket, subprocess, tempfile, threading, time
import urllib.parse, xml.etree.ElementTree
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
KEY, SECRET = "conformance", "conformance-s3-secret-0123456789"
EXTENSIONS = ROOT / "target/duckdb-extensions"      # httpfs, so that not every server downloads it
LOCK = threading.Lock()
_store = None


def weed():
    """The SeaweedFS binary, or None."""
    own = ROOT / "target/weed"
    return os.environ.get("WEED") or (str(own) if own.exists() else shutil.which("weed"))


class Store:
    def __init__(self, free_port):
        self.dir = tempfile.mkdtemp(prefix="arc-conf-s3-")
        atexit.register(self.close)
        config = Path(self.dir) / "s3.json"
        config.write_text('{"identities":[{"name":"t","credentials":[{"accessKey":"%s","secretKey":"%s"}],'
                          '"actions":["Admin","Read","Write","List"]}]}' % (KEY, SECRET))
        (Path(self.dir) / "data").mkdir()
        master, volume, filer, self.port = (free_port(10000) for _ in range(4))      # port + 10000 is for gRPC
        self.log = Path(self.dir) / "weed.log"
        with open(self.log, "wb") as log:
            # A bucket takes about seven volumes. With too few, uploads get a 500.
            self.proc = subprocess.Popen(
                [weed(), "server", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", f"-dir={self.dir}/data", f"-master.port={master}",
                 f"-volume.port={volume}", f"-filer.port={filer}", "-s3", f"-s3.port={self.port}", f"-s3.config={config}",
                 "-volume.max=1000", "-master.volumeSizeLimitMB=64", "-master.telemetry=false"],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True, cwd=self.dir)
        end = time.monotonic() + 60                 # the first upload alone takes about nine seconds
        while True:
            try:
                if self.call("PUT", "/warm")[0] in (200, 409) and self.call("PUT", "/warm/x", b"x")[0] == 200:
                    return
            except OSError:
                pass
            if self.proc.poll() is not None or time.monotonic() > end:
                raise OSError(f"SeaweedFS did not start: {self.log.read_bytes()[-600:].decode(errors='replace')}")
            time.sleep(0.2)

    def close(self):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(self.proc.pid, signal.SIGKILL)
        shutil.rmtree(self.dir, ignore_errors=True)

    def call(self, method, path, body=b"", query=(), headers=()):
        """One signed request (AWS Signature Version 4). path is not escaped yet."""
        quote = lambda s: urllib.parse.quote(s, safe="-_.~")
        path = "/".join(map(quote, path.split("/")))
        query = "&".join(f"{quote(k)}={quote(v)}" for k, v in sorted(query))
        now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        scope, digest = f"{now[:8]}/us-east-1/s3/aws4_request", hashlib.sha256(body).hexdigest()
        send = {"host": f"127.0.0.1:{self.port}", "x-amz-content-sha256": digest, "x-amz-date": now, **dict(headers)}
        names = ";".join(sorted(send))
        request = "\n".join([method, path, query, *(f"{k}:{send[k]}" for k in sorted(send)), "", names, digest])
        key = b"AWS4" + SECRET.encode()
        for part in scope.split("/"):
            key = hmac.digest(key, part.encode(), "sha256")
        text = f"AWS4-HMAC-SHA256\n{now}\n{scope}\n{hashlib.sha256(request.encode()).hexdigest()}"
        send["authorization"] = (f"AWS4-HMAC-SHA256 Credential={KEY}/{scope}, SignedHeaders={names}, "
                                 f"Signature={hmac.digest(key, text.encode(), 'sha256').hex()}")
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        with contextlib.closing(c):
            c.request(method, path + (f"?{query}" if query else ""), body, send)
            r = c.getresponse()
            return r.status, r.read()


class Bucket:
    def __init__(self, free_port, prefix):
        global _store
        with LOCK:
            _store = _store or Store(free_port)
        self.store, self.prefix, self.name = _store, prefix, "conf-" + os.urandom(6).hex()
        self.call("PUT", "")
        self.env = {
            "ARC_STORAGE_BACKEND": "s3", "ARC_STORAGE_S3_BUCKET": self.name, "ARC_STORAGE_S3_PREFIX": prefix,
            "ARC_STORAGE_S3_ENDPOINT": f"127.0.0.1:{self.store.port}", "ARC_STORAGE_S3_USE_SSL": "false",
            "ARC_STORAGE_S3_PATH_STYLE": "true", "ARC_STORAGE_S3_ACCESS_KEY": KEY, "ARC_STORAGE_S3_SECRET_KEY": SECRET}

    def call(self, method, key, body=b"", query=(), headers=()):
        status, answer = self.store.call(method, f"/{self.name}" + (f"/{key}" if key else ""), body, query, headers)
        if status not in (200, 204):
            raise OSError(f"SeaweedFS: {method} {key or 'bucket'}: status {status}: {answer[:200]!r}")
        return answer

    def list(self):
        """{key: (size, etag)}"""
        out, token = {}, None
        while True:
            page = self.call("GET", "", query=[("list-type", "2"), *([("continuation-token", token)] if token else [])])
            tree = xml.etree.ElementTree.fromstring(re.sub(rb' xmlns="[^"]*"', b"", page, count=1))
            for o in tree.iter("Contents"):
                out[o.findtext("Key")] = int(o.findtext("Size")), o.findtext("ETag").strip('"')
            token = tree.findtext("NextContinuationToken")
            if not token:
                return out

    def copy(self, source, target):
        """Every object whose key starts with source, again under target."""
        keys = [k for k in self.list() if k.startswith(source)]
        if not keys:
            raise OSError(f"no object starts with {source!r}")
        for k in keys:
            self.call("PUT", target + k[len(source):], self.call("GET", k))

    def load(self, root):
        """Make the bucket hold what the directory holds, and empty the directory."""
        root, there = Path(root), self.list()
        for p in sorted(root.rglob("*")) if root.is_dir() else ():
            if p.is_file():
                key, body = str(p.relative_to(root)), p.read_bytes()
                if there.pop(key, (0, ""))[1] != hashlib.md5(body).hexdigest():
                    self.call("PUT", key, body)
        for key in there:
            self.call("DELETE", key)
        shutil.rmtree(root, ignore_errors=True)

    def save(self, root):
        """The other way round. The bucket keeps its objects."""
        for key in self.list():
            p = Path(root) / key
            if ".." in key.split("/") or key.endswith("/") or "//" in key or key.startswith("/"):
                raise OSError(f"object {key!r} has no file name")
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(self.call("GET", key))

    def sizes(self):
        """The size of each measurement's data files together."""
        totals = {}
        for key, (size, _) in self.list().items():
            parts = key.removeprefix(self.prefix.strip("/") + "/" if self.prefix.strip("/") else "").split("/")
            if key.endswith(".parquet") and parts[0] != "_schema":
                totals[tuple(parts[:2])] = totals.get(tuple(parts[:2]), 0) + size
        return set(totals.values())

    def close(self):
        """Free its volumes."""
        with contextlib.suppress(OSError):
            for key in self.list():
                self.call("DELETE", key)
            self.call("DELETE", "")


def give_extensions(home):
    if EXTENSIONS.is_dir():
        shutil.copytree(EXTENSIONS, Path(home) / ".duckdb", dirs_exist_ok=True)


def keep_extensions(home):
    source = Path(home) / ".duckdb"
    for p in source.rglob("*"):
        kept = EXTENSIONS / p.relative_to(source)
        if p.is_file() and not kept.exists():
            kept.parent.mkdir(parents=True, exist_ok=True)
            part = kept.with_name(f"{kept.name}.{os.getpid()}-{threading.get_ident()}")
            shutil.copy2(p, part)
            part.replace(kept)
