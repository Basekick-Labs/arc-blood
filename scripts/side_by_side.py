#!/usr/bin/env python3
"""Runs the commands on standard input, a few at once, for CI.

    python3 scripts/side_by_side.py LANES MINUTES <<'END'
    timeout 60 python3 scripts/one.py target/arc
    timeout 60 python3 scripts/two.py target/arc && timeout 60 python3 scripts/three.py target/arc
    host: timeout 60 python3 scripts/needs_a_container.py
    END

One line is one command for bash; what shares something goes into one line, with && between. Don't use && inside a
loop or before a `;`: bash then goes on after a failure. They start in the
order of the lines, so the longest belong first. Each has a network of its own on Linux, with nothing but
127.0.0.1 and ::1: the scripts stop a server and start it again on its port, which nobody else may take in
between. They see each other's processes. `host:` leaves a command in the machine's network. An empty line and one with # are left out.

The output of a command comes when it ends. All run to their end, and the exit code is 1 when one failed. After
MINUTES, which has to be less than the limit of the step, it prints what there is of those that still run, and fails."""
import os, resource, subprocess, sys, tempfile, threading, time

# sudo sets other limits for open files than the caller's.
ALONE = 'ip link set lo up && ulimit -Hn "$5" && ulimit -Sn "$6" && exec setpriv --reuid "$1" --regid "$2" --init-groups env PATH="$3" bash -o pipefail -ec "$4"'


def argv(line, linux=sys.platform == "linux"):
    if line.startswith("host:") or not linux:
        return ["bash", "-o", "pipefail", "-ec", line.removeprefix("host:").strip()]
    return ["sudo", "-E", "unshare", "--net", "bash", "-c", ALONE, "alone", str(os.getuid()), str(os.getgid()), os.environ["PATH"], line,
            *("unlimited" if n == resource.RLIM_INFINITY else str(n) for n in reversed(resource.getrlimit(resource.RLIMIT_NOFILE)))]


def written(out):
    return os.pread(out.fileno(), os.fstat(out.fileno()).st_size, 0).decode(errors="replace")


def main():
    lanes, minutes = int(sys.argv[1]), float(sys.argv[2])
    lines = [s for s in (l.strip() for l in sys.stdin) if s and not s.startswith("#")]
    if lanes < 1 or not lines:
        sys.exit("side_by_side: no lanes or no commands")
    todo, lock, done, running, began = list(lines), threading.Lock(), [], {}, time.monotonic()

    def lane():
        while True:
            with lock:
                if not todo:
                    return
                line = todo.pop(0)
            start = time.monotonic()
            with tempfile.TemporaryFile() as out:
                with lock:
                    running[line] = out
                    print(f"started: {line}", flush=True)
                try:
                    code = subprocess.run(argv(line), stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT).returncode
                except OSError as e:
                    code = 127
                    out.write(f"{e}\n".encode())
                text = written(out)
                with lock:
                    del running[line]
            with lock:
                done.append((line, code, start - began, time.monotonic() - start))
                # What failed stays open, and so is seen at once.
                head = f"{'ok' if code == 0 else f'FAILED with {code}'} after {time.monotonic() - start:.0f} s: {line}"
                print(f"::group::{head}" if code == 0 else head)
                print(text.rstrip("\n"))
                print("::endgroup::" if code == 0 else "-" * 40, flush=True)

    threads = [threading.Thread(target=lane) for _ in range(lanes)]
    for t in threads: t.start()
    for t in threads: t.join(max(0, began + minutes * 60 - time.monotonic()))
    if any(t.is_alive() for t in threads):
        with lock:
            for line, out in running.items():
                print(f"STILL RUNNING after {minutes:g} minutes: {line}\n{written(out)}\n{'-' * 40}")
            print("not started: " + ("; ".join(todo) or "none"), flush=True)
            # The machine ends what still runs, with the job.
            os._exit(1)
    for line, code, at, took in done:
        print(f"{'ok    ' if code == 0 else 'FAILED'} from {at:4.0f} s for {took:4.0f} s  {line}")
    # A lane that broke off would leave its command out.
    sys.exit(int(len(done) != len(lines) or any(code for _, code, _, _ in done)))


main()
