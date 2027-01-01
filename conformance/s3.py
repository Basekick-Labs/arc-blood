"""One SeaweedFS for a run of the harness, and a bucket on it for each server directory."""
import atexit, contextlib, datetime, hashlib, hmac, http.client, json, os, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time
import urllib.parse, xml.etree.ElementTree
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
KEY, SECRET = "conformance", "conformance-s3-secret-0123456789"
EXTENSIONS = ROOT / "target/duckdb-extensions"      # httpfs and aws, so that not every server downloads them
LOCK = threading.Lock()
_store = None


def weed():
    """The SeaweedFS binary, or None."""
    own = ROOT / "target/weed"
    path = os.environ.get("WEED") or (str(own) if own.exists() else shutil.which("weed"))
    return path if path and os.path.isfile(path) and os.access(path, os.X_OK) else None


class PortTaken(OSError):
    pass


class Store:
    def __init__(self, free_port, more=()):
        """more: other keys that the store takes, each with its secret."""
        self.keys = [(KEY, SECRET), *more]
        if not weed():
            raise OSError("cases on S3 need SeaweedFS: run scripts/fetch-seaweedfs.sh")
        self.dir, self.proc = tempfile.mkdtemp(prefix="arc-conf-s3-"), None
        atexit.register(self.close)
        # `timeout` ends a script with this signal, and without a handler the store would stay.
        if threading.current_thread() is threading.main_thread() and signal.getsignal(signal.SIGTERM) == signal.SIG_DFL:
            signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
        try:
            # Between the choice of a port and its use, another process can take it.
            for last in (False, False, True):
                # A store does not go on with the files of another.
                shutil.rmtree(Path(self.dir) / "data", ignore_errors=True)
                (Path(self.dir) / "data").mkdir()
                try:
                    self.start(free_port, 60 if last else 30)
                    break
                except PortTaken:
                    if last:
                        raise
                    self.stop()
        except BaseException:
            self.close()
            raise

    def start(self, free_port, most):
        config = Path(self.dir) / "s3.json"
        config.write_text(json.dumps({"identities": [
            {"name": f"t{i}", "credentials": [{"accessKey": key, "secretKey": secret}], "actions": ["Admin", "Read", "Write", "List"]}
            for i, (key, secret) in enumerate(self.keys)]}))
        ports = {name: free_port() for name in ("master.port", "volume.port", "filer.port", "s3.port")}
        ports |= {f"{name}.grpc": free_port() for name in list(ports)} | {"s3.port.iceberg": 0, "s3.port.lance": 0}
        self.port = ports["s3.port"]
        self.log = Path(self.dir) / "weed.log"
        with open(self.log, "wb") as log:
            # One volume for a bucket, not seven: they are made during its first upload,
            # and under load that took longer than the 10 s Go Arc waits.
            self.proc = subprocess.Popen(
                [weed(), "server", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", f"-dir={self.dir}/data",
                 *(f"-{name}={port}" for name, port in ports.items()), "-s3", f"-s3.config={config}",
                 "-volume.max=1000", "-master.volumeSizeLimitMB=64", "-master.telemetry=false"],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True, cwd=self.dir,
                env={**os.environ, "WEED_MASTER_VOLUME_GROWTH_COPY_1": "1", "WEED_MASTER_VOLUME_GROWTH_ALLOCATION_DEFERRAL": "0s"})
        end = time.monotonic() + most
        while True:
            try:
                if self.call("PUT", "/warm")[0] in (200, 409) and self.call("PUT", "/warm/x", b"x")[0] == 200:
                    return
            except OSError:
                pass
            if self.proc.poll() is not None or time.monotonic() > end:
                log = self.log.read_text(errors="replace")
                # The reason comes before the stacks of all goroutines.
                why = [x for x in log.splitlines() if re.match(r"[EF]\d{4} |panic:", x)]
                # With the port of its master taken by another store, the filer finds the filer of that one.
                # And now and then its volume server never listens, while the rest runs: with other ports it does.
                taken = self.proc.poll() is None or "address already in use" in log or " bootstrap from [" in log
                raise (PortTaken if taken else OSError)("SeaweedFS did not start: " + ("\n".join(why[-5:]) or log[-600:]))
            time.sleep(0.2)

    def stop(self):
        if self.proc:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait()

    def close(self):
        self.stop()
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
            return r.status, r.read(), r.getheader("Content-Type")


class Bucket:
    def __init__(self, free_port, prefix):
        global _store
        with LOCK:
            if _store is None:
                try:
                    _store = Store(free_port)
                except OSError as e:
                    _store = e                      # the next case need not wait for the same
        if isinstance(_store, OSError):
            raise OSError(str(_store))
        self.store, self.prefix, self.name = _store, prefix, "conf-" + os.urandom(6).hex()
        self.types = {}                             # {key: content type}
        self.call("PUT", "")
        self.call("PUT", "warm", b"x")              # the volume is there before a server starts
        self.call("DELETE", "warm")
        self.env = {
            "ARC_STORAGE_BACKEND": "s3", "ARC_STORAGE_S3_BUCKET": self.name, "ARC_STORAGE_S3_PREFIX": prefix,
            "ARC_STORAGE_S3_ENDPOINT": f"127.0.0.1:{self.store.port}", "ARC_STORAGE_S3_USE_SSL": "false",
            "ARC_STORAGE_S3_PATH_STYLE": "true", "ARC_STORAGE_S3_ACCESS_KEY": KEY, "ARC_STORAGE_S3_SECRET_KEY": SECRET}

    def call(self, method, key, body=b"", query=(), headers=()):
        status, answer, self.type = self.store.call(method, f"/{self.name}" + (f"/{key}" if key else ""), body, query, headers)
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
            body = self.call("GET", k)
            self.call("PUT", target + k[len(source):], body, headers={"content-type": self.type})

    def load(self, root):
        """Make the bucket hold what the directory holds, and empty the directory."""
        root, there = Path(root), self.list()
        for p in sorted(root.rglob("*")) if root.is_dir() else ():
            if p.is_file():
                key, body = str(p.relative_to(root)), p.read_bytes()
                if there.pop(key, (0, ""))[1] != hashlib.md5(body).hexdigest():
                    self.call("PUT", key, body, headers={"content-type": self.types.get(key, "application/octet-stream")})
        for key in there:
            self.call("DELETE", key)
        shutil.rmtree(root, ignore_errors=True)

    def save(self, root):
        """The other way round. The bucket keeps its objects. Returns an error text."""
        bad = []
        uploads = self.call("GET", "", query=[("uploads", "")])
        if b"<Upload>" in uploads:
            bad.append(f"an upload was neither completed nor aborted: {re.findall(rb'<Key>([^<]*)', uploads)}")
        for key in self.list():
            p = Path(root) / key
            if ".." in key.split("/") or key.endswith("/") or "//" in key or key.startswith("/"):
                bad.append(f"object {key!r} has no file name")
                continue
            try:
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(self.call("GET", key))
                self.types[key] = self.type
            except (FileExistsError, IsADirectoryError, NotADirectoryError):
                bad.append(f"object {key!r} starts with the whole key of another")
        return "; ".join(bad) or None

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
    """DuckDB keeps other things there as well, which no other server may get."""
    source = Path(home) / ".duckdb"
    for p in [*source.glob("extensions/*/*/*.duckdb_extension"), *source.glob("extensions/*/*/*.duckdb_extension.info")]:
        kept = EXTENSIONS / p.relative_to(source)
        if p.is_file() and not kept.exists():
            kept.parent.mkdir(parents=True, exist_ok=True)
            part = kept.with_name(f"{kept.name}.{os.getpid()}-{threading.get_ident()}")
            shutil.copy2(p, part)
            part.replace(kept)
