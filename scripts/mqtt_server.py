#!/usr/bin/env python3
"""Runs the server with MQTT subscriptions and a real broker, and stops and kills it while messages come.

    python3 scripts/mqtt_server.py target/arc [SMALL]

SMALL is a directory on a small file system of its own, such as a tmpfs of 96 MB; one part fills it to the last
byte. Without it that part is left out."""
import base64, http.client, json, os, signal, socket, sqlite3, struct, subprocess, sys, threading, time
from mqtt_broker import ROOT, Broker, frame, free_port, ok, results, running

ARC, SMALL = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 else None
KEY = base64.b64encode(bytes(range(32))).decode()
# The broker keeps everything for a client that is away.
KEEPS = ("allow_anonymous true", "max_queued_messages 0", "max_inflight_messages 100")


class Arc:
    def __init__(self, name, where=ROOT, **settings):
        self.dir, self.port, self.settings = os.path.join(where, name), free_port(), settings
        os.makedirs(self.dir)
        # Outside `where`, which may be full.
        self.log = os.path.join(ROOT, name + ".log")
        self.start()

    def start(self):
        d = self.dir
        env = {k: v for k, v in os.environ.items() if not k.startswith("ARC_")}
        env.update(ARC_TELEMETRY_ENABLED="false", ARC_AUTH_ENABLED="false", ARC_SERVER_HOST="127.0.0.1", ARC_SERVER_PORT=str(self.port), ARC_STORAGE_LOCAL_PATH=d + "/data",
                   ARC_AUTH_DB_PATH=d + "/arc.db", ARC_RETENTION_DB_PATH=d + "/arc.db", ARC_CONTINUOUS_QUERY_DB_PATH=d + "/arc.db", ARC_DATABASE_TEMP_DIRECTORY=d + "/spill", ARC_WAL_DIRECTORY=d + "/wal",
                   ARC_COMPACTION_ENABLED="false", ARC_MQTT_ENABLED="true", ARC_LOG_FORMAT="json", ARC_ENCRYPTION_KEY=KEY)
        env.update(self.settings)
        self.begin = len(self.text()) if os.path.exists(self.log) else 0
        with open(self.log, "ab") as out:
            self.p = subprocess.Popen([ARC], cwd=d, env=env, stdout=out, stderr=out)
        running.append(self.p)
        self.until(self.healthy, 60) or sys.exit("the server does not start: " + self.text()[-2000:])

    def healthy(self):
        self.p.poll() is None or sys.exit("the server has ended: " + self.text()[-2000:])
        try:
            return self.ask("GET", "/health")[0] == 200
        except OSError:
            return False

    @staticmethod
    def until(true, seconds=30):
        end = time.time() + seconds
        while not (r := true()) and time.time() < end:
            time.sleep(0.05)
        return r

    def ask(self, method, path, body=None, **headers):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60)
        try:
            c.request(method, path, None if body is None else json.dumps(body), {"Content-Type": "application/json", **headers})
            r = c.getresponse()
            t = r.read().decode()
            return r.status, json.loads(t) if t.startswith("{") else t
        finally:
            c.close()

    def subscribe(self, name, broker, *topics, **more):
        s, a = self.ask("POST", "/api/v1/mqtt/subscriptions", {"name": name, "broker": f"tcp://127.0.0.1:{broker.port}", "topics": topics, "qos": 1, "database": "m", "client_id": name, "auto_start": True, "clean_session": False, **more})
        s == 201 or sys.exit(f"no subscription: {s} {a}")
        return a["subscription"]["id"]

    def change(self, id, order):
        return self.ask("POST", f"/api/v1/mqtt/subscriptions/{id}/{order}")

    def stats(self, id):
        return self.ask("GET", f"/api/v1/mqtt/subscriptions/{id}/stats")[1]["stats"]

    def connected(self, id):
        return self.until(lambda: self.stats(id).get("connected"))

    def in_order(self, *texts):
        """Whether the log of the last run has these texts, one after the other."""
        t = self.text()[self.begin:]
        at = [t.find(x) for x in texts]
        return -1 not in at and at == sorted(at)

    def rows(self):
        db = sqlite3.connect(self.dir + "/arc.db", timeout=20)
        try:
            return [x[0] for x in db.execute("SELECT status FROM mqtt_subscriptions")]
        finally:
            db.close()

    def numbers(self, table):
        """Each `n` of the table, sorted, with those that are there twice."""
        self.ask("POST", "/api/v1/write/line-protocol/flush")
        s, a = self.ask("POST", "/api/v1/query", {"sql": f"SELECT CAST(n AS BIGINT) FROM m.{table} ORDER BY 1"})
        return [r[0] for r in a["data"]] if s == 200 and a.get("data") else []

    def text(self):
        with open(self.log, errors="replace") as f:
            return f.read()

    def end(self, how=signal.SIGTERM):
        self.p.send_signal(how)
        try:
            return self.p.wait(40)
        except subprocess.TimeoutExpired:
            self.p.kill()
            self.p.wait()
            return "it did not end"


class Flow:
    """Publishes `{"n":first}` and so on until it is told to end, each one when the broker has confirmed the last.

    mosquitto_pub reads lines too, but it can end before the broker has them all."""
    def __init__(self, broker, topic, qos, first=0):
        self.topic, self.qos, self.n, self.on = topic.encode(), qos, first, True
        self.c = socket.create_connection(("127.0.0.1", broker.port), 20)
        self.c.sendall(frame(0x10, b"\0\4MQTT\4\2\0\0" + struct.pack(">H", 4) + b"flow"))
        self.answer(0x20)
        self.t = threading.Thread(target=self.run, daemon=True)
        self.t.start()

    def answer(self, first):
        got = b""
        while len(got) < 4:
            got += self.c.recv(4 - len(got)) or sys.exit("the broker closed the connection")
        assert got[0] == first, got

    def run(self):
        while self.on:
            id = struct.pack(">H", self.n % 60000 + 1)
            self.c.sendall(frame(0x30 | self.qos << 1, struct.pack(">H", len(self.topic)) + self.topic + id + json.dumps({"n": self.n}).encode()))
            if self.qos == 2:
                self.answer(0x50)
                self.c.sendall(b"\x62\2" + id)
            self.answer(0x40 if self.qos == 1 else 0x70)
            self.n += 1
            time.sleep(0.002)

    def end(self):
        """One more than the last number."""
        self.on = False
        self.t.join()
        self.c.close()
        return self.n


def all_there(a, table, n, twice=False):
    """What is wrong with the table: nothing when each number is there, and only once unless `twice`."""
    def look():
        got = a.numbers(table)
        return got if set(got) >= set(range(n)) else None
    got = a.until(look, 40)
    if got is None:
        got = a.numbers(table)
        return f"{n - len(set(got))} of {n} lost: {sorted(set(range(n)) - set(got))[:60]}"
    return "" if twice or len(got) == n else f"{len(got) - n} of {n} twice"


def basics():
    b = Broker("basics", *KEEPS)
    a = Arc("basics-arc", ARC_AUTH_ENABLED="true", ARC_MQTT_MAX_MESSAGE_BYTES="2KB", ARC_MQTT_MAX_QUEUED_BYTES="4KB", ARC_MQTT_MAX_DECODE_BYTES="1MB")
    ok("the routes are closed without a token", [a.ask(m, "/api/v1/mqtt/" + p)[0] for m, p in (("GET", "subscriptions"), ("POST", "subscriptions"), ("GET", "stats"), ("GET", "health"))] == [401] * 4)
    a.end()
    a.settings["ARC_AUTH_ENABLED"] = "false"
    a.start()
    id = a.subscribe("basics", b, "plant/#", username="u", password="hunter2-hunter2", topic_mapping={"plant/+/temp": {"measurement": "temp", "tags_from_topic": [{"position": 1, "tag_name": "site"}]}})
    ok("it is connected", a.connected(id), a.stats(id))
    b.publish("plant/x/temp", '{"n":1}', '{"n":2}')
    ok("messages are rows", a.until(lambda: a.numbers("temp") == [1, 2]), a.numbers("temp"))
    s, t = a.ask("POST", "/api/v1/query", {"sql": "SELECT DISTINCT site FROM m.temp"})
    ok("a level of the topic is a tag", t["data"] == [["x"]], t)
    b.publish("plant/x/temp", raw=b'{"n":3,"s":"' + b"x" * 2100 + b'"}')
    b.publish("plant/x/temp", "")
    for raw in (b"no json", b"{", b"[1,2", b'{"n":{"a":1}}', b'{"n":1e400}', b"\xff\xfe\x00", b"\xc1", b"\xdf\xff\xff\xff\xff", b"[" * 2000, b"\x91" * 2000, b"7", b'{"m":"..","n":1}'):  # the topic rule has the measurement, so the last one is stored
        b.publish("plant/x/temp", raw=raw)
    b.publish("plant/x/temp", '{"n":4}')
    ok("no malformed message holds up the next one", a.until(lambda: a.numbers("temp") == [1, 1, 2, 4]), a.numbers("temp"))
    n = a.stats(id)
    ok("they are counted", n["messages_received"] == 17 and n["messages_failed"] == 12, n)
    s, t = a.ask("GET", "/metrics", Accept="text/plain")
    m = dict(x.rsplit(" ", 1) for x in str(t).splitlines() if x.startswith("arc_mqtt_"))
    ok("and in the metrics", (m["arc_mqtt_messages_received_total"], m["arc_mqtt_messages_failed_total"], m["arc_mqtt_connected"]) == ("17", "12", "1"), m)
    mode = oct(os.stat(a.dir + "/arc.db").st_mode & 0o777)
    ok("arc.db is only for its owner", mode == "0o600", mode)
    ok("the server ends in order", a.end() == 0, a.text()[-1500:])
    with sqlite3.connect(a.dir + "/arc.db") as db:
        row = str(db.execute("SELECT * FROM mqtt_subscriptions").fetchall())
    ok("the password is in no file and no log", "hunter2" not in row + a.text() and "hunter2" not in "".join(open(os.path.join(r, f), errors="replace").read() for r, _, fs in os.walk(a.dir) for f in fs))
    a.settings["ARC_MQTT_ENABLED"] = "false"
    a.start()
    ok("with MQTT off the routes say so", (a.ask("GET", "/api/v1/mqtt/subscriptions")[0], a.ask("GET", "/api/v1/mqtt/health")) == (503, (200, {"healthy": False, "status": "disabled"})))
    ok("and it ends in order", a.end() == 0)


def restarts():
    """Stops while messages come, each kind of log and both QoS, then a kill."""
    b = Broker("restarts", *KEEPS)
    for name, qos, settings in (("off1", 1, {}), ("off2", 2, {}), ("durable1", 1, {"ARC_WAL_ENABLED": "true", "ARC_WAL_ACK_MODE": "durable"}), ("durable2", 2, {"ARC_WAL_ENABLED": "true", "ARC_WAL_ACK_MODE": "durable"})):
        a = Arc(name, **settings)
        id = a.subscribe(name, b, name, qos=qos)
        f = Flow(b, name, qos)
        busy, ends = [], []
        for _ in range(3):
            busy.append(a.until(lambda: a.stats(id)["messages_received"] > 20))
            ends.append(a.end())
            ends[-1] = (ends[-1], a.in_order("MQTT subscription stopped", "Requests have ended, stopping background tasks"), a.rows())
            time.sleep(0.3)
            a.start()
        time.sleep(0.5)
        n = f.end()
        wrong = all_there(a, "mqtt", n)
        ok(f"{name}: three restarts lose nothing and store nothing twice", all(busy) and ends == [(0, True, ["stopped"])] * 3 and not wrong, (n, busy, ends, wrong))
        if "ARC_WAL_ENABLED" in settings:
            f = Flow(b, name, qos, n)
            waits = []
            for _ in range(3):
                a.until(lambda: a.stats(id)["messages_received"] > 20)
                a.end(signal.SIGKILL)
                a.start()
                a.connected(id)
                waits.append(a.in_order("WAL recovery ended", "Starting MQTT subscriptions"))
            n = f.end()
            wrong = all_there(a, "mqtt", n, twice=True)
            ok(f"{name}: three kills lose nothing, and the log is read before MQTT starts", not wrong and all(waits), (n, wrong, waits))
        a.end()


def slow_broker():
    """A broker that does nothing for a while when Arc stops, and then goes on."""
    b = Broker("slow-broker", *KEEPS)
    late = "has not ended the connection in time"
    # The last one also waits for the answer to UNSUBSCRIBE, and has a shorter limit for that while Arc runs.
    for name, qos, more, options in (("slow1", 1, [], {}), ("slow2", 2, [], {}), ("slow-mixed", 1, ["$share/g/jobs"], {"connect_timeout_seconds": 1})):
        a = Arc(name)
        id = a.subscribe(name, b, name, *more, qos=qos, **options)
        f = Flow(b, name, qos)
        busy, ends, took = [], [], []
        for _ in range(2):
            busy.append(a.until(lambda: a.stats(id)["messages_received"] > 20))
            os.kill(b.p.pid, signal.SIGSTOP)
            on = threading.Timer(2, lambda: os.kill(b.p.pid, signal.SIGCONT))
            on.start()
            begun = time.time()
            ends.append(a.end())
            took.append(round(time.time() - begun, 1))
            on.join()
            # So that many messages wait, and the next stop has as many on their way as the broker sends at once.
            time.sleep(1.5)
            a.start()
        time.sleep(0.5)
        n = f.end()
        wrong = all_there(a, "mqtt", n)
        said = a.text().count(late)
        ok(f"{name}: a stop waits for a slow broker, and nothing is stored twice", all(busy) and ends == [0] * 2 and min(took) > 1.7 and not wrong and not said, (n, busy, ends, took, wrong, said))
        if more:
            a.connected(id)
            os.kill(b.p.pid, signal.SIGSTOP)
            begun = time.time()
            end, took = a.end(), time.time() - begun
            os.kill(b.p.pid, signal.SIGCONT)
            ok("but not without end, and the log says so once", end == 0 and 4 < took < 15 and a.text().count(late) == 1, (end, took, a.text()[-600:]))
        else:
            a.end()


def sessions():
    b, a = Broker("sessions", *KEEPS), None
    a = Arc("sessions-arc")
    gone, kept = a.subscribe("gone", b, "gone/#"), a.subscribe("kept", b, "kept/#", "removed/#")
    shared = a.subscribe("shared", b, "$share/g/jobs/#")
    other = Arc("other-arc")
    member = other.subscribe("member", b, "$share/g/jobs/#")
    ok("all are connected", a.connected(gone) and a.connected(kept) and a.connected(shared) and other.connected(member))
    ok("a stop by a request is confirmed", a.change(gone, "stop")[0] == 200)
    b.publish("gone/x", '{"m":"gone","n":0}')
    f = Flow(b, "jobs/x", 1)
    a.until(lambda: a.stats(shared)["messages_received"] > 20)
    a.end()
    time.sleep(0.3)
    n = f.end()
    b.publish("gone/x", '{"m":"gone","n":1}')
    b.publish("kept/x", '{"m":"kept","n":0}')
    b.publish("jobs/x", *['{"m":"jobs","n":%d}' % i for i in range(10)])
    ok("the live member of a shared group gets all while the other server is down", all_there(other, "jobs", 10) == "", other.numbers("jobs"))
    a.start()
    both = a.until(lambda: (x := sorted(a.numbers("mqtt") + other.numbers("mqtt"))) == list(range(n)) and x)
    ok("and between them the two have stored each message once that came during the stop", both, (n, len(a.numbers("mqtt")), len(other.numbers("mqtt"))))
    ok("what came for a kept session arrives", all_there(a, "kept", 1) == "", a.numbers("kept"))
    a.connected(gone)
    b.publish("gone/x", '{"m":"gone","n":2}')
    ok("what came after the stop by a request does not", a.until(lambda: a.numbers("gone") == [2]), a.numbers("gone"))
    a.end()
    # The topic goes from the table while the broker still has it in the session.
    with sqlite3.connect(a.dir + "/arc.db") as db:
        db.execute("UPDATE mqtt_subscriptions SET topics = '[\"kept/#\"]' WHERE id = ?", (kept,))
    db.close()
    b.publish("removed/x", '{"m":"removed","n":0}')
    b.publish("kept/x", '{"m":"kept","n":1}')
    a.start()
    a.connected(kept)
    n = a.until(lambda: (s := a.stats(kept)) and s["messages_received"] >= 2 and s)
    ok("a message for a removed topic counts as failed and holds up nothing", all_there(a, "kept", 2) == "" and n and n["messages_failed"] == 1 and a.numbers("removed") == [], n)
    a.end()
    other.end()


def broker_away():
    b = Broker("away", *KEEPS)
    a = Arc("away-arc")
    id = a.subscribe("away", b, "away")
    a.connected(id)
    a.end()
    b.stop()
    a.start()
    s = a.until(lambda: (x := a.ask("GET", f"/api/v1/mqtt/subscriptions/{id}")[1]["subscription"])["status"] == "error" and x)
    ok("without its broker the server starts and says what is wrong", s and s["error_message"], s)
    b.start()
    ok("and connects when the broker is back", a.until(lambda: a.stats(id).get("connected"), 60), a.stats(id))
    b.publish("away", '{"n":0}')
    ok("and stores", all_there(a, "mqtt", 1) == "", a.numbers("mqtt"))
    a.end()


def small_volume():
    if not SMALL:
        print("without SMALL a full disk is left out")
        return False
    v = os.statvfs(SMALL)
    assert v.f_blocks * v.f_frsize < 1 << 30, "SMALL gets filled: use a small file system"
    return True


def refused():
    """A normal stop while no write is accepted."""
    if not small_volume():
        return
    b, ballast = Broker("refused", *KEEPS), os.path.join(SMALL, f"mqtt-ballast-{os.getpid()}")
    a = Arc(f"mqtt-refused-{os.getpid()}", SMALL, ARC_WAL_ENABLED="true", ARC_WAL_ACK_MODE="durable")
    ids = [a.subscribe(f"q{qos}", b, f"q{qos}", qos=qos, topic_mapping={f"q{qos}": {"measurement": f"q{qos}"}}) for qos in (1, 2)]
    all(a.connected(x) for x in ids) or sys.exit("not connected")
    a.end()
    # The log wants all of the volume, but no more than a fifth counts. So less than that is left.
    a.settings["ARC_WAL_DISK_MIN_FREE_MB"] = "1000000000"
    try:
        with open(ballast, "wb", buffering=0) as f:
            while (v := os.statvfs(SMALL)).f_bavail > v.f_blocks * 0.15:
                f.write(bytes(1 << 20))
        a.start()
        for qos in (1, 2):
            b.publish(f"q{qos}", *['{"n":%d}' % i for i in range(20)], qos=qos)
        ok("without room for the log both wait", all(a.until(lambda: a.stats(x).get("waiting")) for x in ids), [a.stats(x) for x in ids])
        code = a.end()
    finally:
        os.path.exists(ballast) and os.remove(ballast)
    del a.settings["ARC_WAL_DISK_MIN_FREE_MB"]
    a.start()
    wrong = [all_there(a, f"q{qos}", 20) for qos in (1, 2)]
    ok("a normal stop then leaves all with the broker, and they are stored once afterwards", code == 0 and wrong == ["", ""], (code, wrong))
    a.end()


def locked():
    """A stop while arc.db is locked and many subscriptions are still to be started."""
    b, a = Broker("locked", *KEEPS), Arc("locked-arc")
    a.subscribe("one", b, "t", username="u", password="p", auto_start=False)
    a.end()
    db = sqlite3.connect(a.dir + "/arc.db", isolation_level=None, timeout=20)
    columns = [c[1] for c in db.execute("PRAGMA table_info(mqtt_subscriptions)")]
    row = dict(zip(columns, db.execute("SELECT * FROM mqtt_subscriptions").fetchone()))
    db.execute("BEGIN")
    for i in range(3000):
        row.update(id=f"id{i}", name=f"n{i:04}", client_id=f"c{i}", auto_start=1)
        db.execute(f"INSERT INTO mqtt_subscriptions ({','.join(row)}) VALUES ({','.join('?' * len(row))})", list(row.values()))
    db.execute("COMMIT")
    # Without the key none can run, and each one writes that into its row.
    a.settings["ARC_ENCRYPTION_KEY"] = ""
    lock = sqlite3.connect(a.dir + "/arc.db", isolation_level=None, timeout=0, check_same_thread=False)

    def take():
        a.until(lambda: "Failed to start auto-start" in a.text()[a.begin:], 60)
        for _ in range(100_000):
            try:
                return lock.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError:
                pass
    t = threading.Thread(target=take)
    began = len(a.text())
    a.begin = began
    t.start()
    a.start()
    t.join()
    left = db.execute("SELECT count(*) FROM mqtt_subscriptions WHERE status != 'error'").fetchone()[0]
    held, since = lock.in_transaction, time.time()
    code = a.end()
    took = time.time() - since
    # Each write waits 5 s for the lock; a few of them belong to the end.
    ok("a locked table and many subscriptions to start do not hold up the end", held and left > 10 and code == 0 and took < 30, (held, left, code, took))
    lock.close()
    db.close()


def full_disk():
    if not small_volume():
        return
    b, ballast = Broker("full", *KEEPS), os.path.join(SMALL, f"mqtt-ballast-{os.getpid()}")
    a = Arc(f"mqtt-full-{os.getpid()}", SMALL, ARC_WAL_ENABLED="true", ARC_WAL_ACK_MODE="durable", ARC_WAL_DISK_MIN_FREE_MB="1", ARC_DATABASE_MEMORY_LIMIT="64MB")
    id = a.subscribe("full", b, "full")
    a.connected(id)
    b.publish("full", '{"n":0}')
    all_there(a, "mqtt", 1)
    try:
        with open(ballast, "ab", buffering=0) as f:
            for size in (1 << 20, 4096, 512):
                try:
                    while f.write(bytes(size)) == size:
                        pass
                except OSError:
                    pass
        b.publish("full", *['{"n":%d}' % i for i in range(1, 50)])
        n = a.until(lambda: (s := a.stats(id)).get("waiting") and s)
        ok("on a full disk messages wait, and the stats say why", n and n["connected"] and n["messages_failed"] == 0, a.stats(id))
        h = a.ask("GET", "/api/v1/mqtt/health")
        ok("health is degraded then", h[0] == 200 and h[1]["status"] == "degraded", h)
        a.end(signal.SIGKILL)
    finally:
        os.path.exists(ballast) and os.remove(ballast)
    a.start()
    wrong = all_there(a, "mqtt", 50, twice=True)
    ok("a kill then loses none of them", not wrong, wrong)
    ok("the server ends in order", a.end() == 0, a.text()[-1500:])


for part in (basics, restarts, slow_broker, sessions, broker_away, refused, locked, full_disk):
    if len(sys.argv) < 4 or part.__name__ in sys.argv[3:]:
        part()
results()
