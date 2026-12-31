"""Go Arc's metrics for the harness: the Prometheus text, and leaving out arcx."""
import json, re

SAMPLE = re.compile(r'([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(?:[a-zA-Z_]\w*="[^"\\\n]*",?)*\})? (\S+)')
INT = re.compile(r"0|[1-9]\d*")
# These depend on the clock, the machine or sizes: only the form is compared.
# Open connections too: Go Arc opens them when they are needed, the port at the start.
VARY = re.compile(r"arc_(uptime_seconds|db_connections_(open|idle)|storage_(read|write)_bytes_total|\w+_seconds_sum|\w+_max_seconds)")
# A runtime may not have it, or not yet: any whole number, 0 included.
RUNTIME = re.compile(r"arc_(goroutines|memory_\w+|gc_cycles_total|buffer_memory_limit_bytes)")
MAX_UPTIME = 900


def form(name, raw):
    """0 stays 0: nothing happened. Anything else becomes the way it is written."""
    if raw == "0":
        return raw
    if INT.fullmatch(raw):
        return "<int>"
    if re.fullmatch(r"(0|[1-9]\d*)\.\d{6}", raw) and float(raw) > 0 and (name != "arc_uptime_seconds" or float(raw) <= MAX_UPTIME):
        return "<6 decimals>"
    raise ValueError(f"{name} has the value {raw!r}")


def whole(name, raw):
    if not INT.fullmatch(raw):
        raise ValueError(f"{name} has the value {raw!r}, not a whole number")
    return int(raw)


def is_arcx(line):
    """A line about arcx, an engine that only Go Arc has."""
    if line.startswith("#"):
        return bool(re.match(r"# (HELP|TYPE) \w+ ", line)) and "arcx" in line
    m = SAMPLE.fullmatch(line)
    return bool(m) and ("arcx" in m[1] or "arcx" in (m[2] or ""))


def prometheus(text, polls=0):
    """Mask what varies, line by line, without the lines about arcx. Buckets must
    rise to the histogram's count, and a sum may be 0 only without a count.

    polls: how often /ready was answered before it said 200. They count as
    failed requests, and Go Arc, which listens only once ready, has none."""
    out, buckets, sums, pool = [], {}, {}, {}
    if not text.endswith("\n"):
        raise ValueError("the last metrics line has no line end")
    for line in text.split("\n")[:-1]:
        if is_arcx(line):
            continue
        if not line or line.startswith("#"):
            out.append(line)
            continue
        m = SAMPLE.fullmatch(line)
        if not m:
            raise ValueError(f"not a metrics line: {line[:100]!r}")
        name, labels, raw = m[1], m[2] or "", m[3]
        if name in ("arc_http_requests_total", "arc_http_requests_error_total", "arc_http_latency_seconds_count") or (
                name == "arc_http_latency_seconds_bucket" and 'le="+Inf"' in labels):
            raw = str(whole(name, raw) - polls)
        if name.endswith("_bucket"):
            rest = re.sub(r',?le="[^"]*"', "", labels).replace("{}", "")
            buckets.setdefault((name[:-7], rest), []).append((labels, whole(name, raw), len(out)))
        elif name.endswith("_sum"):
            sums[name[:-4], labels] = raw
        elif name.endswith("_count") and (name[:-6], labels) in buckets:
            rows, count = buckets.pop((name[:-6], labels)), whole(name, raw)
            counts = [n for _, n, _ in rows]
            early = polls if name == "arc_http_latency_seconds_count" else 0
            if (counts[:-1] != sorted(counts[:-1]) or counts[-1] != count or 'le="+Inf"' not in rows[-1][0]
                    or any(n > count + early for n in counts[:-1]) or count and not any(counts[:-1])):
                raise ValueError(f"buckets of {name[:-6]}{labels} do not rise to its count {raw}: {counts}")
            if (sums.get((name[:-6], labels)) == "0") != (count == 0):
                raise ValueError(f"{name[:-6]}{labels}: a sum of {sums.get((name[:-6], labels))} for {raw} observations")
            for bucket, n, at in rows[:-1]:
                if count:                           # which bucket is a matter of speed
                    out[at] = f"{name[:-6]}_bucket{bucket} <count>"
        if name.startswith("arc_db_connections_"):
            pool[name[19:]] = whole(name, raw)
        if RUNTIME.fullmatch(name):
            raw = "<int0>" if whole(name, raw) >= 0 else raw
        out.append(f"{name}{labels} {form(name, raw) if VARY.fullmatch(name) else raw}")
    # A missing line shows in the comparison.
    if len(pool) == 4 and not pool["open"] == pool["in_use"] + pool["idle"] <= pool["max"]:
        raise ValueError(f"the connections do not add up: {pool}")
    if buckets:
        raise ValueError(f"histograms without a count: {sorted(buckets)}")
    return "\n".join(out) + "\n"


def metrics_json(text, polls=0):
    """JSON text without members whose name starts with arcx, and without the
    /ready answers before the 200 one."""
    dec = json.JSONDecoder()
    while m := re.search(r'"arcx\w*"\s*:\s*', text):
        end = dec.raw_decode(text, m.end())[1]
        start = m.start()
        if text[end:end + 1] == ",":
            end += 1
        elif text[start - 1] == ",":
            start -= 1
        text = text[:start] + text[end:]
    if polls:
        less = lambda m: m[1] + str(int(m[2]) - polls)
        text = re.sub(r'("http_(?:requests_total|requests_error|latency_count)":)(\d+)', less, text)
        text = re.sub(r'"http":\{[^{}]*\}', lambda h: re.sub(r'("(?:requests_total|requests_error|latency_count)":)(\d+)', less, h[0]), text)
    return text
