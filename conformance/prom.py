"""Go Arc's metrics for the harness: the Prometheus text, and leaving out arcx."""
import json, re

SAMPLE = re.compile(r'([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(?:[a-zA-Z_]\w*="[^"\\\n]*",?)*\})? (\S+)')
# These depend on the machine, the clock or the runtime: only the form is compared.
VARY = re.compile(r"arc_(uptime_seconds|buffer_memory_limit_bytes"
                  r"|storage_(read|write)_bytes_total|\w+_seconds_sum|\w+_max_seconds)")

RUNTIME = re.compile(r"arc_(goroutines|memory_\w+|gc_cycles_total)")      # a runtime may not have it: 0 is fine


def form(raw):
    """0 stays 0: nothing happened. Anything else becomes the way it is written."""
    if raw == "0":
        return raw
    if re.fullmatch(r"[1-9]\d*", raw):
        return "<int>"
    if re.fullmatch(r"\d+\.\d{6}", raw):
        return "<6 decimals>"
    raise ValueError(f"metric value {raw!r}")


def prometheus(text):
    """Mask what varies, line by line. Lines about arcx, an engine that only Go
    Arc has, are left out. Buckets must rise to the histogram's count."""
    out, buckets = [], {}
    if not text.endswith("\n"):
        raise ValueError("the last metrics line has no line end")
    for line in text.split("\n")[:-1]:
        if "arcx" in line:
            continue
        if not line or line.startswith("#"):
            out.append(line)
            continue
        m = SAMPLE.fullmatch(line)
        if not m:
            raise ValueError(f"not a metrics line: {line[:100]!r}")
        name, labels, raw = m[1], m[2] or "", m[3]
        if name.endswith("_bucket"):
            rest = re.sub(r',?le="[^"]*"', "", labels).replace("{}", "")
            buckets.setdefault((name[:-7], rest), []).append((labels, int(raw), len(out)))
        elif name.endswith("_count") and (name[:-6], labels) in buckets:
            rows = buckets.pop((name[:-6], labels))
            counts = [n for _, n, _ in rows]
            if counts != sorted(counts) or counts[-1] != int(raw) or 'le="+Inf"' not in rows[-1][0]:
                raise ValueError(f"buckets of {name[:-6]}{labels} do not rise to its count {raw}: {counts}")
            for bucket, n, at in rows[:-1]:
                if int(raw):                        # which bucket is a matter of speed
                    out[at] = f"{name[:-6]}_bucket{bucket} <count>"
        if RUNTIME.fullmatch(name) and raw.isdigit():
            raw = "<int0>"
        out.append(f"{name}{labels} {form(raw) if VARY.fullmatch(name) else raw}")
    if buckets:
        raise ValueError(f"histograms without a count: {sorted(buckets)}")
    return "\n".join(out) + "\n"


def without_arcx(text):
    """JSON text without members whose name starts with arcx."""
    dec = json.JSONDecoder()
    while m := re.search(r'"arcx\w*":', text):
        end = dec.raw_decode(text, m.end())[1]
        start = m.start()
        if text[end:end + 1] == ",":
            end += 1
        elif text[start - 1] == ",":
            start -= 1
        text = text[:start] + text[end:]
    return text
