"""Makes ../golden_tests.blood from Go Arc 047188b2.

    python3 golden.py ARC_CHECKOUT

It copies the metrics package out of the checkout, runs golden_test.go in it, and leaves out what
only Go Arc has: the lines about arcx, and values of the Go runtime, which get the port's numbers."""
import json, os, re, subprocess, sys, tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
# Values that Go keeps in smaller units than it shows, as golden_test.go sets them.
RAW = {"INGEST_FLUSH_FAILURE_LATCH_AGE_NS": 1_234_567_999, "BUFFER_OLDEST_UNFLUSHED_NS": 2_000_001_999,
       "INGEST_PUBLISH_DELAY_MAX_NS": 3_050_000_100, "DB_WAIT_MICROS": 4_000_009,
       "ICEBERG_OLDEST_PENDING_EXPORT_AT_NS": 0, "FILE_REGISTRATION_OLDEST_PENDING_AT_NS": 0}
SUMS = {"arc_http_latency_seconds": 5_678_901}
RESIDENT, CPUS, UPTIME = 123_456_789, 12, 7
FACTS = {"arc_uptime_seconds": UPTIME, "arc_goroutines": 0, "arc_gc_cycles_total": 0, "arc_memory_alloc_bytes": RESIDENT,
         "arc_memory_heap_alloc_bytes": RESIDENT, "arc_memory_sys_bytes": RESIDENT}


def record(checkout):
    with tempfile.TemporaryDirectory() as d:
        tar = subprocess.run(["git", "-C", checkout, "archive", "047188b2", "go.mod", "go.sum", "internal/metrics"], check=True, capture_output=True).stdout
        subprocess.run(["tar", "xf", "-", "-C", d], input=tar, check=True)
        (Path(d) / "internal/metrics/golden_test.go").write_text((HERE / "golden_test.go").read_text())
        subprocess.run(["go", "test", "-run", "TestWriteGolden", "./internal/metrics/"], cwd=d, check=True, env={**os.environ, "GOLDEN_OUT": d, "ARC_TELEMETRY_ENABLED": "false", "GOPROXY": "off"}, stdout=subprocess.DEVNULL)
        return (Path(d) / "text").read_text(), json.loads((Path(d) / "json").read_text())


def main():
    text, snap = record(sys.argv[1])
    lines = [line for line in text.split("\n")[:-1] if "arcx" not in line]
    shown = {}
    for i, line in enumerate(lines):
        if not line.startswith("#"):
            name, value = line.rsplit(" ", 1)
            if name in FACTS:
                value = FACTS[name]
                lines[i] = f"{name} {value}"
            shown[name] = str(value)
    snap = {k: v for k, v in snap.items() if not k.startswith("arcx")}
    del snap["query_engine_executions"]["arcx"]
    for k in snap:
        if k.startswith("memory_"):
            snap[k] = 0 if "stack" in k else RESIDENT
    snap |= {"uptime_seconds": 7, "goroutines": 0, "gc_cycles": 0, "gc_pause_total_ns": 0, "num_cpu": CPUS, "gomaxprocs": CPUS, "go_version": "blood", "timestamp": "2026-01-02T03:04:05Z"}

    source = (HERE.parent / "values.blood").read_text()
    sets = []
    for name, const in re.findall(r"`([^`\n]+)`.*\npub const (\w+)", source):
        value = RAW[const] if const in RAW else int(shown[name]) if name in shown else snap[name]
        sets.append(f"    Metrics.set({const}, {value})")
    for name, h in re.findall(r"/// `(\w+)`.*\n    (\w+)\n", source):
        total, before = [], 0
        for key, value in shown.items():
            if key.startswith(name + "_bucket"):
                total.append(int(value) - before)
                before = int(value)
        label = next((k[k.index("{"):] for k in shown if k.startswith(name + "_sum{")), "")
        whole, _, part = shown[f"{name}_sum{label}"].partition(".")
        places = ", ".join(map(str, total))
        # The sums of the others are short enough to be read back.
        amount = SUMS.get(name) or raw_sum(name, whole, part, snap)
        sets.append(f"    let {snake(h)}: [i64] = [{places}, {amount}]")
        sets.append(f"    fill(mut v, .{h}, {snake(h)})")
    out = ["// Written by golden/golden.py from Go Arc 047188b2. Do not edit.", "namespace arc_metrics", "",
           "priv fn set_golden() needs { Metrics } {", *[s for s in sets if "Metrics.set" in s], "}", "",
           "priv fn fill_golden(mut v: Vec<i64>) {", *[s for s in sets if "Metrics.set" not in s], "}", "",
           "priv fn golden_text() -> str {", "    let out = std.bytes.Bytes.new()"]
    out += [f"    out.push_str({quote(line)})" for line in lines]
    out += ["    std.text.from_utf8_lossy(out.view_of())", "}", "", "const GOLDEN_JSON: str = " + quote(json.dumps(snap, sort_keys=True, separators=(",", ":")), ""), ""]
    (HERE.parent / "golden_tests.blood").write_text("\n".join(out))


def raw_sum(name, whole, part, snap):
    unit = 1_000_000 if name == "arc_query_latency_seconds" else 1_000_000_000
    n = int(whole) * unit + int((part or "0").ljust(6, "0")) * (unit // 1_000_000)
    # Every number is a multiple of 1,000,003; six digits are too few to show all of a nanosecond value.
    return -(-n // 1_000_003) * 1_000_003


def snake(name):
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def quote(s, end="\\n"):
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"').replace("$", "\\$") + end + '"'


main()
