"""What scripts/mqtt_checks.py and scripts/mqtt_server.py share: mosquitto on free ports of 127.0.0.1, with files in a new folder."""
import atexit, os, shutil, signal, socket, subprocess, sys, tempfile, time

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
    if not os.environ.get("KEEP"):
        shutil.rmtree(ROOT, ignore_errors=True)


def results():
    print(passed, "ok,", failed, "failed")
    sys.exit(failed > 0)


def ok(what, good, seen=""):
    global failed, passed, last
    good = bool(good)
    passed += good
    failed += not good
    print("ok   " if good else "FAIL ", f"{time.time() - last:5.1f} s ", what, "" if good else seen, flush=True)
    last = time.time()


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def frame(first, body):
    n, size = len(body), b""
    while n > 127:
        size, n = size + bytes([n % 128 | 128]), n // 128
    return bytes([first]) + size + bytes([n]) + body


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
