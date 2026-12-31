#!/usr/bin/env python3
"""Checks the driver of pkg/mqtt with a real broker: python3 scripts/mqtt_checks.py target/mqtt_probe

Starts mosquitto on free ports of 127.0.0.1 with files in a new folder, and stops only what it started."""
import atexit, json, os, shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time

PROBE = os.path.abspath(sys.argv[1])
BROKER = shutil.which("mosquitto", path=os.environ["PATH"] + ":/usr/sbin:/opt/homebrew/sbin") or sys.exit("mosquitto is not installed")
ROOT = tempfile.mkdtemp(prefix="arc-mqtt-")
running, failed, passed, last = [], 0, 0, time.time()


# `timeout` ends this with SIGTERM.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))


@atexit.register
def clean():
    for p in running:
        if p.poll() is None:
            p.kill()
            p.wait()
    shutil.rmtree(ROOT, ignore_errors=True)


def ok(what, good, seen=""):
    global failed, passed, last
    passed += good
    failed += not good
    print("ok   " if good else "FAIL ", f"{time.time() - last:5.1f} s ", what, "" if good else seen, flush=True)
    last = time.time()


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Broker:
    def __init__(self, name, *lines):
        self.port, self.dir = free_port(), os.path.join(ROOT, name)
        os.makedirs(self.dir)
        self.conf = os.path.join(self.dir, "conf")
        with open(self.conf, "w") as f:
            f.write("\n".join([f"listener {self.port} 127.0.0.1", "persistence true", f"persistence_location {self.dir}/", "autosave_interval 1", "autosave_on_changes true", *(lines or ["allow_anonymous true"])]) + "\n")
        self.start()

    def start(self):
        self.log = open(os.path.join(self.dir, "log"), "a")
        self.p = subprocess.Popen([BROKER, "-c", self.conf, "-v"], stdout=self.log, stderr=self.log)
        running.append(self.p)
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", self.port), 1).close()
                return
            except OSError:
                time.sleep(0.05)
        sys.exit("mosquitto does not start: " + open(self.log.name).read())

    def stop(self, hard=False):
        self.p.kill() if hard else self.p.terminate()
        try:
            self.p.wait(10)
        except subprocess.TimeoutExpired:
            self.p.kill()
            self.p.wait()

    def publish(self, topic, *messages, qos=1, retain=False, raw=None):
        for m in messages or [None]:
            cmd = ["mosquitto_pub", "-h", "127.0.0.1", "-p", str(self.port), "-t", topic, "-q", str(qos)] + (["-r"] if retain else [])
            subprocess.run(cmd + (["-m", m] if raw is None else ["-s"]), input=raw, check=True, timeout=20)


class Fake:
    """A broker that does what a real one does only after an accident."""
    def __init__(self):
        self.srv = socket.create_server(("127.0.0.1", 0))
        self.port = self.srv.getsockname()[1]
        self.buf = b""

    def accept(self, session=1, qos=1, seconds=20):
        self.srv.settimeout(seconds)
        self.c, _ = self.srv.accept()
        self.c.settimeout(20)
        self.buf = b""
        self.packet()
        self.c.sendall(bytes([0x20, 2, session, 0]))
        self.c.sendall(frame(0x90, self.packet()[1][:2] + bytes([qos])))

    def need(self, n):
        while len(self.buf) < n:
            self.buf += self.c.recv(65536) or sys.exit("the probe closed the connection")

    def packet(self):
        """For packets of less than 128 bytes. It answers pings itself."""
        while True:
            self.need(2)
            n = 2 + self.buf[1]
            self.need(n)
            p, self.buf = (self.buf[0], self.buf[2:n]), self.buf[n:]
            if p[0] != 0xC0:
                return p
            self.c.sendall(b"\xd0\0")


def frame(first, body):
    n, size = len(body), b""
    while n > 127:
        size, n = size + bytes([n % 128 | 128]), n // 128
    return bytes([first]) + size + bytes([n]) + body


def message(payload, qos, id, again=False):
    return frame(0x30 | qos << 1 | again << 3, struct.pack(">H", 3) + b"t/x" + struct.pack(">H", id) + payload)


class Probe:
    def __init__(self, name, room=1_000_000):
        self.dir = os.path.join(ROOT, name)
        os.makedirs(self.dir, exist_ok=True)
        self.p = subprocess.Popen([PROBE, self.dir, str(room)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        running.append(self.p)
        self.lines, self.shown = [], 0
        threading.Thread(target=lambda: [self.lines.append(x.rstrip("\n")) for x in self.p.stdout], daemon=True).start()

    def order(self, text):
        self.p.stdin.write(text + "\n")
        self.p.stdin.flush()

    def begin(self, id, broker, topic, qos=1, clean=False, insist=False, url=None, roots="", client=None):
        self.order(f"start {id} {url or f'tcp://127.0.0.1:{broker.port}'} {client or 'arc-' + id} {qos} {str(clean).lower()} {str(insist).lower()} {topic}" + (" " + roots if roots else ""))

    def up(self, *a, **k):
        self.begin(*a, **k)
        return self.until(a[0], "Connected")

    def status(self, id):
        n = sum(x.startswith(f"status {id} ") for x in self.lines)
        self.order(f"show {id}")
        self.wait(lambda: sum(x.startswith(f"status {id} ") for x in self.lines) > n)
        return [x for x in self.lines if x.startswith(f"status {id} ")][-1]

    def until(self, id, *texts, seconds=15):
        end = time.time() + seconds
        while True:
            s = self.status(id)
            if all(t in s for t in texts) or time.time() > end:
                return s
            time.sleep(0.05)

    def wait(self, true, seconds=15):
        end = time.time() + seconds
        while not true() and time.time() < end:
            time.sleep(0.02)
        return true()

    def stored(self, id=""):
        return [x.split(" ", 3)[3] for x in self.lines if x.startswith("stored " + id)]

    def got(self, *want, id=""):
        self.wait(lambda: len(self.stored(id)) >= len(want))
        time.sleep(0.2)
        return self.stored(id) == list(want)

    def logged(self, text):
        return sum(text in x for x in self.lines)

    def quit(self):
        self.p.stdin.close()
        try:
            self.p.wait(20)
        except subprocess.TimeoutExpired:
            return False
        self.wait(lambda: "ended" in self.lines, 2)
        return "ended" in self.lines and self.p.returncode == 0

    def cpu(self):
        if os.path.exists("/proc/self/stat"):
            with open(f"/proc/{self.p.pid}/stat") as f:
                w = f.read().rsplit(")", 1)[1].split()
            return (int(w[11]) + int(w[12])) / os.sysconf("SC_CLK_TCK")
        t = subprocess.run(["ps", "-o", "cputime=", "-p", str(self.p.pid)], capture_output=True, text=True, timeout=20).stdout.strip()
        return sum(float(x) * 60**i for i, x in enumerate(reversed(t.split(":"))))

    def flag(self, name, on=True):
        path = os.path.join(self.dir, name)
        open(path, "w").close() if on else os.remove(path)


def basics():
    b, p = Broker("one"), Probe("p1")
    b.publish("old/x", "kept", retain=True)
    for qos in (0, 1, 2):
        s = p.up(f"q{qos}", b, f"q{qos}/#", qos=qos)
        ok(f"QoS {qos}: connected", "Connected error=[]" in s, s)
        b.publish(f"q{qos}/a", "one", "two", "", qos=qos)
        ok(f"QoS {qos}: three messages in order, one of them empty", p.got("one", "two", "", id=f"q{qos}"), p.lines[-5:])
    p.up("r", b, "old/#")
    ok("a retained message is stored", p.got("kept", id="r"), p.stored())
    b.publish("q1/a", "never this", "after")
    b.publish("q1/a", raw=b"x" * 100_001)
    b.publish("q1/a", raw=b"y" * 100_000)
    ok("a message that can never be stored, or is too large, does not hold up the others", p.got("one", "two", "", "after", "100000 bytes", id="q1"), p.lines[-5:])
    s = p.until("q1", "stored=5")
    ok("they count as failed", "received=7 stored=5 failed=2 reconnects=0" in s, s)
    p.order("stop q1")
    s = p.until("q1", "Ended")
    b.publish("q1/a", "while stopped")
    s = p.up("q1", b, "q1/#")
    b.publish("q1/a", "again")
    ok("what comes while a subscription is stopped is not kept", p.wait(lambda: p.stored("q1")[-1] == "again") and "while stopped" not in p.stored(), p.stored())
    p.begin("q1", b, "q1b/#")
    p.wait(lambda: p.logged("MQTT subscription connected") >= 6)
    b.publish("q1b/a", "new topic")
    ok("a second start replaces the first", p.wait(lambda: "new topic" in p.stored("q1")), p.lines[-5:])
    ok("the end of the orders ends it", p.quit(), p.lines[-3:])
    b.publish("q1b/a", "while away")
    p = Probe("p1")
    p.up("q1", b, "q1b/#")
    ok("what comes while Arc is away arrives", p.got("while away"), p.lines)
    p.flag("slow")
    b.publish("q1b/a", "slow one")
    time.sleep(0.3)
    ok("a write that has begun ends before it stops", p.quit() and p.stored()[-1] == "slow one", p.lines[-4:])
    p.flag("slow", False)
    p = Probe("p1")
    p.up("q1", b, "q1b/#")
    b.publish("q1b/a", "last")
    ok("and it was acknowledged", p.got("last"), p.stored())
    p.quit()
    b.stop()


def holding():
    b, p = Broker("two"), Probe("p2", room=150)
    p.up("a", b, "a/#")
    p.up("b", b, "b/#", qos=2)
    p.flag("full")
    b.publish("a/x", "first", "second")
    s = p.until("a", "waiting=[the buffer is full]")
    ok("a message that cannot be stored now waits, and the status says so", "Connected" in s and "waiting=[the buffer is full]" in s, s)
    # Longer than twice the keep-alive of 2 seconds.
    time.sleep(5)
    s = p.status("a")
    ok("the connection stays meanwhile", "Connected" in s and "reconnects=0" in s and p.stored() == [], s)
    ok("one line in the log for it", p.logged("is tried again") == 1, p.lines)
    p.flag("full", False)
    ok("then each is stored once and in order", p.got("first", "second"), p.stored())
    ok("one line when it goes on", p.logged("are stored again") == 1, p.lines)

    # One waits with more than half of the room, so the second does not fit: it goes back to the broker.
    p.flag("full")
    b.publish("a/x", "A" * 100)
    p.until("a", "waiting=[the buffer")
    b.publish("b/x", "B" * 100)
    s = p.until("b", "too many messages wait")
    ok("a message without room goes back to the broker", "too many messages wait" in s, s)
    p.flag("full", False)
    ok("and comes again", p.wait(lambda: p.stored("b") == ["B" * 100] and p.stored("a")[-1] == "A" * 100, 30), p.stored())

    # One of which a part is stored stays all the same: with a repetition that part would come again.
    n, before = p.logged("too many messages wait"), p.status("b").split("reconnects=")[1].split()[0]
    p.flag("full")
    b.publish("a/x", "A" * 100)
    p.until("a", "waiting=[the buffer")
    b.publish("b/x", "part" + "B" * 100)
    p.wait(lambda: "first half" in p.stored("b"))
    time.sleep(1.5)
    s = p.status("b")
    p.flag("full", False)
    p.wait(lambda: "second half" in p.stored("b"))
    ok("a message of which a part is stored is not given back", p.stored("b")[-2:] == ["first half", "second half"] and f"reconnects={before} " in s and p.logged("too many messages wait") == n, (s, p.stored("b")))
    p.wait(lambda: p.stored("a").count("A" * 100) == 2)

    p.flag("full")
    b.publish("a/x", "over a restart")
    b.publish("b/x", "over a restart")
    p.until("a", "waiting=[the")
    p.until("b", "waiting=[the")
    time.sleep(1.5)
    b.stop()
    s = p.until("a", "Trying", seconds=20)
    ok("a lost connection is noticed while a message waits", "Trying" in s, s)
    b.start()
    for id in "ab":
        s = p.until(id, "Connected error=[] waiting=[the", seconds=20)
        ok(f"{id} is connected again although it waits", "Connected error=[] waiting=[the" in s, s)
    p.flag("full", False)
    ok("the broker sends it again and it is stored once", p.wait(lambda: p.stored().count("over a restart") >= 2, 20) and not p.wait(lambda: p.stored().count("over a restart") > 2, 1.5), p.stored())

    # Killed, mosquitto keeps the session but not a message that it has sent.
    for hard in (False, True):
        # Two of these do not fit into the room together.
        text = f"once {hard} " + "x" * 90
        p.flag("full")
        b.publish("a/x", text)
        p.until("a", "waiting=[the")
        b.stop(hard)
        p.until("a", "Trying", seconds=20)
        p.flag("full", False)
        ok(f"a waiting message is stored without a connection, broker killed: {hard}", p.wait(lambda: text in p.stored()), p.stored())
        b.start()
        p.until("a", "Connected")
        b.publish("a/x", "next " + text)
        p.wait(lambda: "next " + text in p.stored())
        ok("and not again when the broker is back", p.stored("a")[-2:] == [text, "next " + text] and p.stored("a").count(text) == 1, p.stored())
        b.publish("b/x", "for b " + text)
        ok("and its room is free again", p.wait(lambda: "for b " + text in p.stored("b")), p.stored())

    p.up("c", b, "c/#", clean=True)
    p.flag("full")
    b.publish("c/x", "no session")
    p.until("c", "waiting=[the")
    b.stop()
    p.until("c", "Trying", seconds=20)
    b.start()
    s = p.until("c", "Connected error=[] waiting=[the", seconds=20)
    p.flag("full", False)
    b.publish("c/x", "after it")
    ok("without a session a message in hand is stored after the reconnect", "waiting=[the" in s and p.got("no session", "after it", id="c"), s + str(p.stored("c")))
    p.order("stop c")

    p.flag("full")
    b.publish("a/x", "in hand")
    p.until("a", "waiting=[the")
    b.stop(hard=True)
    p.until("a", "Trying", seconds=20)
    b.start()
    p.until("a", "Connected error=[] waiting=[the")
    b.publish("a/x", "behind it")
    time.sleep(1)
    p.flag("full", False)
    p.wait(lambda: "behind it" in p.stored())
    ok("one that waits over a new connection comes before the others", p.stored("a")[-2:] == ["in hand", "behind it"], p.stored())

    p.flag("full")
    b.publish("a/x", "at the end")
    p.until("a", "waiting=[the")
    ok("it stops although a message waits", p.quit(), p.lines[-3:])
    p.flag("full", False)
    p = Probe("p2")
    p.up("a", b, "a/#")
    ok("that message arrives after the next start", p.got("at the end"), p.stored())

    p.up("zero", b, "zero/#", qos=0)
    p.flag("full")
    b.publish("zero/x", "only once sent", qos=0)
    p.until("zero", "waiting=[the")
    b.stop(hard=True)
    p.until("zero", "Trying", seconds=20)
    p.flag("full", False)
    ok("a message of QoS 0 is stored although its connection has ended", p.wait(lambda: "only once sent" in p.stored("zero"), 20), p.stored())
    ok("the end", p.quit(), p.lines[-3:])


def reconnecting():
    p = Probe("p3")
    port = free_port()
    p.begin("no", None, "t", url=f"tcp://127.0.0.1:{port}")
    s = p.until("no", "Ended")
    ok("a first start without a broker ends with the reason", "Ended error=[" in s and "error=[]" not in s, s)
    p.begin("name", None, "t", url="tcp://no-such-host.invalid")
    s = p.until("name", "Ended", seconds=30)
    ok("so does one with an unknown host", "cannot find the host no-such-host.invalid" in s, s)
    b = Broker("three")
    b.stop()
    p.begin("yes", b, "t/#", insist=True)
    s = p.until("yes", "Trying", "reconnects=2")
    ok("one from the start of Arc is tried again", "Trying" in s, s)
    b.start()
    s = p.until("yes", "Connected")
    ok("until the broker is there", "Connected error=[]" in s, s)
    ok("with one line in the log for all attempts", p.logged("MQTT connection failed") == 3, p.lines)
    for hard in (False, True):
        b.stop(hard)
        s = p.until("yes", "Trying")
        b.start()
        p.until("yes", "Connected")
        b.publish("t/x", f"after {hard}")
        ok(f"a restart of the broker, killed: {hard}", p.wait(lambda: f"after {hard}" in p.stored()), p.lines[-4:])
    b.stop()
    p.until("yes", "Trying")
    p.order("stop yes")
    s = p.until("yes", "Ended")
    ok("it can be stopped between two attempts", "Ended error=[]" in s, s)
    silent = socket.create_server(("127.0.0.1", 0))
    p.begin("mute", None, "t", url=f"tcp://127.0.0.1:{silent.getsockname()[1]}")
    s = p.until("mute", "Ended")
    ok("a server that says nothing is given up", "connection timeout after 3 seconds" in s, s)
    p.begin("mutetls", None, "t", url=f"ssl://127.0.0.1:{silent.getsockname()[1]}")
    s = p.until("mutetls", "Ended")
    ok("also during TLS", "connection timeout after 3 seconds" in s, s)
    ok("the end", p.quit(), p.lines[-3:])


def secured():
    d = os.path.join(ROOT, "tls")
    os.makedirs(d)

    def ssl(*a):
        subprocess.run(["openssl", *a], cwd=d, check=True, capture_output=True, timeout=60)

    for ca in ("ca", "other"):
        ssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", ca + ".key", "-out", ca + ".crt", "-days", "2", "-subj", "/CN=" + ca, "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    ssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "s.key", "-out", "s.csr", "-subj", "/CN=localhost")
    with open(d + "/ext", "w") as f:
        f.write("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\n")
    ssl("x509", "-req", "-in", "s.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-out", "s.crt", "-days", "2", "-extfile", "ext")
    with open(d + "/users", "w") as f:
        f.write("me:pa ss\n")
    os.chmod(d + "/users", 0o600)
    subprocess.run([shutil.which("mosquitto_passwd"), "-U", d + "/users"], check=True, capture_output=True, timeout=20)
    b = Broker("four", f"certfile {d}/s.crt", f"keyfile {d}/s.key", "allow_anonymous false", f"password_file {d}/users")
    p = Probe("p4")
    good = f"ssl://me:pa%20ss@localhost:{b.port}"
    s = p.up("tls", b, "t/#", url=good, roots=d + "/ca.crt")
    ok("TLS with a user and a password", "Connected error=[]" in s, s)
    subprocess.run(["mosquitto_pub", "-h", "localhost", "-p", str(b.port), "--cafile", d + "/ca.crt", "-u", "me", "-P", "pa ss", "-t", "t/x", "-q", "1", "-s"], input=b"z" * 90_000, check=True, timeout=20)
    ok("a message of several TLS records", p.got("90000 bytes"), p.lines[-3:])
    for name, url, roots, why in (
        ("ca", good, d + "/other.crt", "certificate was refused"),
        ("system", good, "", "certificate was refused"),
        ("wrongname", good.replace("localhost", "127.0.0.1"), d + "/ca.crt", "certificate was refused"),
        ("password", good.replace("pa%20ss", "secret99"), d + "/ca.crt", "refused the connection"),
        ("plain", f"tcp://me:secret99@localhost:{b.port}", "", "Ended error=["),
    ):
        p.begin(name, b, "t/#", url=url, roots=roots)
        s = p.until(name, "Ended")
        ok(f"TLS, {name}: refused with the reason", "Ended error=[" in s and "error=[]" not in s and why in s, s)
    ok("no password in what it logs", p.logged("secret99") == 0 and p.logged("pa ss") == 0, p.lines)
    ok("the end", p.quit(), p.lines[-3:])


def accidents():
    # The id of a stored message belongs to another one, whose first delivery is cut off.
    f, p = Fake(), Probe("p5", room=150)
    p.begin("two", f, "t/#", qos=2, insist=True)
    f.accept(qos=2)
    f.c.sendall(message(b"first", 2, 5))
    ok("QoS 2: a message is stored and answered", f.packet()[0] == 0x50 and p.got("first"), p.lines[-3:])
    f.c.close()
    f.accept(qos=2)
    f.c.sendall(message(b"first", 2, 5)[:-3])
    time.sleep(0.3)
    f.c.close()
    f.accept(qos=2)
    f.c.sendall(message(b"first", 2, 5, again=True))
    ok("one that has its id and its content is stored too", f.packet()[0] == 0x50 and p.got("first", "first"), p.lines[-3:])
    p.order("stop two")
    f.c.close()
    p.until("two", "Ended")

    # No room for the second one, and a broker that has forgotten it.
    a, b = Fake(), Fake()
    p.flag("full")
    p.begin("a", a, "t/#", insist=True)
    a.accept(session=0)
    a.c.sendall(message(b"A" * 100, 1, 1))
    p.until("a", "waiting=[the")
    p.begin("b", b, "t/#", insist=True)
    b.accept(session=0)
    b.c.sendall(message(b"B" * 100, 1, 1))
    s = p.until("b", "too many messages wait")
    ok("one that is given back is not counted as failed yet", "waiting=[]" in s and "failed=0" in s, s)
    while b.c.recv(4096):
        pass
    ok("its connection is closed", True)
    b.accept(session=0)
    s = p.until("b", "Connected")
    ok("but it is when the broker has no session", "waiting=[]" in s and "failed=1" in s and p.logged("has lost its session") == 1, s)

    # Its connection ends during the first attempt to store it, and there is no room for those that wait.
    p.flag("slower")
    b.c.sendall(message(b"D" * 100, 1, 3))
    time.sleep(0.2)
    p.flag("slower", False)
    # With a reset, so that the next ping fails.
    b.c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    b.c.close()
    b.accept()
    s = p.until("b", "waiting=[the")
    ok("a connection is noticed as lost during a slow write", "Connected" in s and "waiting=[the" in s, s)
    # More than the room for new ones has beside it, so it may not stay there.
    c = Fake()
    p.begin("c", c, "t/#", insist=True)
    c.accept()
    c.c.sendall(message(b"E" * 140, 1, 1))
    s = p.until("c", "received=1")
    ok("the message of a lost connection does not take the room of others", "received=1" in s, s)
    p.until("c", "too many messages wait")
    c.accept()
    p.until("c", "Connected error=[]")

    # Stopped during a write for which there is no room afterwards.
    p.flag("slow")
    c.c.sendall(message(b"E" * 140, 1, 1, again=True))
    time.sleep(0.2)
    p.order("stop c")
    ok("a stop during such a write tells the broker", c.packet()[0] == 0xA2)
    c.c.sendall(frame(0xB0, b"\0\2"))
    p.until("c", "Ended")
    p.flag("slow", False)
    p.flag("full", False)
    ok("a message without a connection is never given up", p.wait(lambda: "D" * 100 in p.stored("b")), p.lines[-3:])

    # The one that holds the room without sending does not stop the others for ever, and they get it in turn.
    p.wait(lambda: "A" * 100 in p.stored("a"))
    a.packet()
    a.c.sendall(message(b"C" * 148, 1, 2)[:20])
    time.sleep(0.3)
    b.c.sendall(message(b"behind it", 1, 2))
    time.sleep(1)
    s = p.status("b")
    a.c.close()
    ok("a message waits for the room of another and gets it", "behind it" not in p.stored("b") and p.wait(lambda: "behind it" in p.stored("b")), p.lines[-3:])

    # A replaced subscription does not look like a failed one.
    p.lines.clear()
    p.begin("b", b, "t/#")
    p.status("b")
    while b.packet()[0] != 0xA2:
        pass
    b.c.sendall(frame(0xB0, b"\0\2"))
    b.srv.settimeout(20)
    seen = [p.status("b") for _ in range(20)]
    b.accept()
    s = p.until("b", "Connected")
    ok("a replaced subscription is never shown as ended", not any("Ended" in x for x in [*seen, s]), [*seen, s])
    ok("and counts from 0", "received=0 stored=0 failed=0" in s, s)

    # Its connection is lost during a write that goes on for long. It stops, and the time for the next attempt passes.
    f = Fake()
    p.begin("f", f, "t/#", insist=True)
    f.accept()
    p.flag("slower")
    f.c.sendall(message(b"F", 1, 1))
    time.sleep(0.2)
    p.flag("slower", False)
    f.c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    f.c.close()
    p.until("f", "Trying")
    p.order("stop f")
    time.sleep(1.2)
    before = p.cpu()
    time.sleep(1.5)
    used = p.cpu() - before
    s = p.status("f")
    ok("a stop that waits for a write costs no time of the processor", used < 0.8 and "Stopping" in s, f"{used} {s}")
    ok("and ends after it", "stored=1" in p.until("f", "Ended", "stored=1"), p.lines[-3:])

    # A broker that ends every connection at once.
    p.order("stop a")
    c, n, end = Fake(), 0, time.time() + 6
    p.begin("kick", c, "t/#", insist=True)
    while time.time() < end:
        try:
            c.accept(seconds=max(end - time.time(), 0.1))
        except TimeoutError:
            break
        n += 1
        time.sleep(0.05)
        c.c.shutdown(socket.SHUT_WR)
        while c.c.recv(4096):
            pass
        c.c.close()
    ok("a broker that ends every connection is asked less and less often", 2 <= n <= 5, n)
    ok("the end", p.quit(), p.lines[-3:])


def starts():
    p = Probe("p6")
    # Both answers come in time, but not both together.
    f = Fake()
    p.begin("late", f, "t/#")
    begun = time.time()
    f.srv.settimeout(20)
    f.c, _ = f.srv.accept()
    f.c.settimeout(20)
    f.packet()
    time.sleep(2)
    f.c.sendall(frame(0x20, b"\0\0"))
    s = p.until("late", "Ended")
    ok("a first connection has one limit for all its steps", "connection timeout after 3 seconds" in s and time.time() - begun < 4.5, (time.time() - begun, s))

    # Started again and stopped while the broker does not answer the first UNSUBSCRIBE.
    f = Fake()
    p.begin("again", f, "t/#")
    f.accept()
    p.until("again", "Connected")
    p.begin("again", f, "t/#")
    ok("a second start unsubscribes the first", f.packet()[0] == 0xA2)
    s = p.status("again")
    ok("and shows as starting", "Starting" in s, s)
    p.order("stop again")
    s = p.status("again")
    ok("a stop shows at once", "Stopping" in s, s)
    s = p.until("again", "Ended")
    ok("a stopped restart ends too", "Ended error=[]" in s, s)
    f.srv.settimeout(1.5)
    try:
        f.srv.accept()
        ok("and does not connect any more", False)
    except TimeoutError:
        ok("and does not connect any more", True)

    # What the first start does last does not show in the second one.
    f = Fake()
    p.begin("twice", f, "t/#")
    f.accept()
    p.until("twice", "Connected")
    p.begin("twice", None, "t", url=f"tcp://127.0.0.1:{free_port()}")
    f.packet()
    f.c.close()
    s = p.until("twice", "Ended")
    ok("the second start reports its own end", "error=[]" not in s, s)

    # The write in hand belongs to the first start, also when the second one is stopped before it begins.
    f = Fake()
    p.begin("write", f, "t/#")
    f.accept()
    p.until("write", "Connected")
    open(os.path.join(p.dir, "slow"), "w").close()
    f.c.sendall(message(b"in hand", 1, 5))
    time.sleep(0.3)
    p.begin("write", f, "t/#")
    p.order("stop write")
    s = p.until("write", "Ended")
    os.remove(os.path.join(p.dir, "slow"))
    ok("a write of the first start does not count for the second", p.stored("write") == ["in hand"] and "received=0 stored=0" in s, (p.stored("write"), s))

    # Accepted and lost between two looks at the board.
    f = Fake()
    p.begin("lost", f, "t/#")
    f.accept()
    p.until("lost", "Connected")
    f.srv.close()
    f.c.close()
    s = p.until("lost", "Trying")
    ok("a lost connection has been up", "up=true" in s, s)
    ok("the end", p.quit(), p.lines[-3:])

    # A kept message that comes before SUBACK and has to wait for room is no fault of the broker.
    p = Probe("p7", room=150)
    a, b = Fake(), Fake()
    p.begin("a", a, "t/#")
    a.accept()
    p.until("a", "Connected")
    m = message(b"a" * 90, 1, 1)
    a.c.sendall(m[:-10])
    time.sleep(0.5)
    p.begin("b", b, "t/#")
    b.srv.settimeout(20)
    b.c, _ = b.srv.accept()
    b.c.settimeout(20)
    b.packet()
    b.c.sendall(b"\x20\x02\x01\0" + message(b"b" * 90, 1, 1))
    subscribe = b.packet()
    s = p.until("b", "Connected")
    ok("connected while a message waits for room", "Connected" in s, s)
    time.sleep(3.5)
    s = p.status("b")
    ok("and not ended by the limit of the first connection", "Connected" in s and not p.stored("b"), s)
    a.c.sendall(m[-10:])
    ok("it is stored when there is room", p.wait(lambda: p.stored("b") == ["b" * 90]), p.stored())
    b.c.sendall(frame(0x90, subscribe[1][:2] + b"\1"))
    ok("the end", p.quit(), p.lines[-3:])


def routed():
    b, p = Broker("eight"), Probe("p8")
    n = 0

    def ask(method, path, body=None):
        nonlocal n
        p.order(f"ask {method} {path}" + (" " + json.dumps(body, separators=(",", ":")) if body else ""))
        p.wait(lambda: p.logged("answer ") > n, 40)
        n += 1
        w = [x for x in p.lines if x.startswith("answer ")][-1].split(" ", 2)
        return int(w[1]), json.loads(w[2])

    def new(name, port, **more):
        return ask("POST", "/subscriptions", {"name": name, "broker": f"tcp://127.0.0.1:{port}", "topics": [name + "/#"], "database": "d"} | more)[1]["subscription"]["id"]

    a = new("a", b.port)
    r = ask("POST", f"/subscriptions/{a}/start")
    ok("a start answers when the broker has", r == (200, {"message": "Subscription started", "success": True}), r)
    b.publish("a/x", "one", "never two")
    ok("messages arrive", p.got("one", id=a), p.lines[-5:])
    p.until(a, "failed=1")
    r = ask("GET", f"/subscriptions/{a}/stats")[1]["stats"]
    ok("they are in the numbers", (r["status"], r["messages_received"], r["messages_failed"], r["bytes_received"], r["connected"]) == ("running", 2, 1, 12, True) and "last_message_at" in r, r)
    r = ask("GET", "/health")[1]
    ok("healthy", r["healthy"] and r["subscriptions"] == {"errors": 0, "running": 1, "stopped": 0, "total": 1}, r)
    r = ask("POST", f"/subscriptions/{a}/restart")
    ok("a restart answers when the new connection is there", r[0] == 200 and "Connected" in p.status(a), (r, p.status(a)))
    r = ask("POST", f"/subscriptions/{a}/pause")
    ok("a pause answers after the end", r[0] == 200 and "Ended" in p.status(a), (r, p.status(a)))
    b.publish("a/x", "while paused")
    r = ask("POST", f"/subscriptions/{a}/start")
    b.publish("a/x", "three")
    ok("what comes during a pause is not kept", p.got("one", "three", id=a), p.stored(a))
    b.stop()
    p.until(a, "Trying")
    r = ask("GET", f"/subscriptions/{a}/stats")[1]["stats"], ask("GET", "/health")[1]
    ok("without its broker it still counts as running, but not as connected", r[0]["status"] == "running" and not r[0]["connected"] and bool(r[0]["connection_error"]) and r[1]["status"] == "degraded", r)
    r = ask("POST", f"/subscriptions/{a}/restart")
    ok("a restart without the broker is refused with the reason", r[0] == 502 and r[1]["error"].startswith("could not connect to the broker: "), r)
    f = Fake()
    c = new("c", f.port, connect_timeout_seconds=1)
    begun = time.time()
    r = ask("POST", f"/subscriptions/{c}/start")
    ok("nor does it wait for a silent one longer than it should", r == (502, {"error": "could not connect to the broker: connection timeout after 1 seconds", "success": False}) and time.time() - begun < 10, (r, time.time() - begun))
    r = ask("DELETE", f"/subscriptions/{c}")[0], ask("GET", f"/subscriptions/{c}")[0], p.status(c)
    ok("a deleted one is gone", r == (200, 404, f"status {c} none"), r)
    d = new("d", free_port(), auto_start=True)
    r = ask("GET", f"/subscriptions/{d}")[1]["subscription"]
    ok("a create with a failed start is stored and says why", r["status"] == "error" and "could not connect" in r["error_message"], r)
    ok("the end", p.quit(), p.lines[-3:])

    # The next server starts what should start, and nothing counts as running that does not.
    p, n = Probe("p8"), 0
    p.order("auto")
    p.until(d, "Trying")
    r = [(x["name"], x["status"]) for x in ask("GET", "/subscriptions")[1]["subscriptions"]]
    ok("what starts with the server is tried again", r == [("a", "error"), ("d", "error")], r)
    r = ask("POST", f"/subscriptions/{d}/start")[0], p.status(d), ask("PUT", f"/subscriptions/{d}", {"qos": 0})[0]
    ok("also after a start that failed", r[0] == 502 and "Trying" in r[1] and r[2] == 409, r)
    r = ask("POST", f"/subscriptions/{d}/stop")[0], ask("GET", f"/subscriptions/{d}")[1]["subscription"]["status"]
    ok("until it is stopped", r == (200, "stopped"), r)
    ok("the end", p.quit(), p.lines[-3:])


def away():
    """What the broker keeps when the server stops."""
    # Without its own limit of 1000 messages.
    b = Broker("away", "allow_anonymous true", "max_queued_messages 0")
    for qos in (1, 2):
        total, got = 4000, []
        p = Probe(f"p9{qos}")
        p.up("many", b, "many/#", qos=qos)
        out = subprocess.Popen(["mosquitto_pub", "-h", "127.0.0.1", "-p", str(b.port), "-t", "many/x", "-q", str(qos), "-l"], stdin=subprocess.PIPE, text=True)
        running.append(out)

        def feed():
            for i in range(total):
                out.stdin.write(f"m{i}\n")
                if i % 40 == 0:
                    out.stdin.flush()
                    time.sleep(0.02)
            out.stdin.flush()

        threading.Thread(target=feed, daemon=True).start()
        clean = True
        for _ in range(5):
            time.sleep(0.3)
            clean = p.quit() and clean
            got += p.stored()
            p = Probe(f"p9{qos}")
            p.up("many", b, "many/#", qos=qos)
        p.wait(lambda: len(got) + len(p.stored()) >= total, 60)
        # It leaves at the end of its input, also with messages that it has not sent yet.
        out.stdin.close()
        time.sleep(0.5)
        got += p.stored()
        ok(f"QoS {qos}: five restarts while messages are published lose none and double none", clean and len(got) == total and len(set(got)) == total, (len(got), len(set(got))))
        p.quit()

    p, other = Probe("pa"), Probe("pb")
    p.up("mine", b, "$share/g/s/#")
    other.up("theirs", b, "$share/g/s/#")
    p.up("once", b, "once/#")
    p.up("stays", b, "stays/#")
    ok("the end", p.quit(), p.lines[-3:])
    b.publish("s/x", *[str(i) for i in range(40)])
    ok("the rest of a group gets every message meanwhile", other.wait(lambda: len(other.stored()) == 40), len(other.stored()))
    b.publish("once/x", "nobody wants this")
    b.publish("stays/x", "kept")
    p = Probe("pa")
    p.up("once", b, "once/#")
    p.up("stays", b, "stays/#")
    ok("what does not start again is not kept, the rest is", p.got("kept"), p.stored())
    p.quit()
    other.quit()

    # The broker still has a session with a topic that the subscription has no more.
    p = Probe("pc")
    p.up("less", b, "gone/#")
    p.quit()
    b.publish("gone/x", *["old"] * 60)
    p = Probe("pc")
    p.up("less", b, "left/#")
    b.publish("left/x", *[str(i) for i in range(50)])
    ok("messages for a topic that was removed do not hold up the others", p.got(*[str(i) for i in range(50)]), len(p.stored()))
    s = p.until("less", "failed=60")
    ok("they count as failed", "failed=60" in s and p.logged("does not have this topic") == 1, s)
    p.quit()

    # Somebody stops it while a message is being written, and then the server stops.
    p = Probe("pe")
    p.up("ended", b, "ended/#")
    p.flag("slow")
    b.publish("ended/x", "one")
    time.sleep(0.3)
    p.order("stop ended")
    p.quit()
    b.publish("ended/x", "nobody wants this")
    p.flag("slow", False)
    p = Probe("pe")
    p.up("ended", b, "ended/#")
    b.publish("ended/x", "new")
    ok("a server stop does not undo a stop that waits for a write", p.got("new") and p.stored() == ["new"], p.stored())
    p.quit()

    # The same with a restart, which comes back with the server.
    p = Probe("pg")
    p.up("again", b, "again/#")
    p.flag("slow")
    b.publish("again/x", "one")
    time.sleep(0.3)
    p.begin("again", b, "again/#")
    p.quit()
    b.publish("again/x", "meanwhile")
    p.flag("slow", False)
    p = Probe("pg")
    p.up("again", b, "again/#")
    ok("a restart that a server stop overtakes loses nothing", p.got("meanwhile"), p.stored())
    p.quit()

    # A silent broker holds up the end for a second only, and none of what it sends is stored.
    for name, first in (("once", 0xA2), ("stays", 0xE0)):
        p, f = Probe("pd" + name), Fake()
        p.begin(name, f, "t/#")
        f.accept()
        p.until(name, "Connected")
        p.p.stdin.close()
        begun = time.time()
        ok(f"a server stop {'unsubscribes what does not start again' if name == 'once' else 'only disconnects the rest'}", f.packet()[0] == first)
        f.c.sendall(message(b"late", 1, 9))
        try:
            p.p.wait(20)
        except subprocess.TimeoutExpired:
            pass
        ok("but waits a second at most", 0.5 < time.time() - begun < 3 and not p.stored(), (time.time() - begun, p.stored()))

    # The write in hand takes longer than that, and more messages wait unread behind it.
    p, f = Probe("pf"), Fake()
    p.flag("slower")
    p.begin("stays", f, "t/#")
    f.accept()
    p.until("stays", "Connected")
    f.c.sendall(message(b"one", 1, 1))
    time.sleep(0.5)
    f.c.sendall(b"".join(message(b"z" * 2000, 1, i) for i in range(2, 20)))
    p.p.stdin.close()
    seen = []
    while not seen or seen[-1] != 0xE0:
        seen.append(f.packet()[0])
    end = b""
    try:
        f.c.sendall(b"\xd0\0")
        end = f.c.recv(100)
    except OSError as e:
        end = e
    ok("the acknowledgement of a late write arrives, and the connection ends in order", seen == [0x40, 0xE0] and end == b"", (seen, end))
    p.p.wait(20)
    b.stop()


PARTS = {"routed": routed, "away": away, "basics": basics, "holding": holding, "reconnecting": reconnecting, "secured": secured, "accidents": accidents, "starts": starts}
for name in sys.argv[2:] or PARTS:
    PARTS[name]()
print(passed, "ok,", failed, "failed")
sys.exit(failed > 0)
