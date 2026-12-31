"""Turns what route_probe.py recorded into route_golden_tests.blood. Bodies over 4 KB are not recorded."""
import base64, json, sys


def text(s): return json.dumps(s, ensure_ascii=False).replace("$", "\\$")


print("""// Written by golden/route_golden.py from Go Arc 047188b2. Do not edit.
namespace arc_msgpack

priv struct RouteCase {
    name: str
    /// `server.max_payload_size` in MB.
    mb: u64
    body: Vec<u8>
    headers: str
    status: u16
    answer: str
    /// What the request adds to `total_decoded`, and whether it adds to `total_errors`.
    decoded: u64
    failed: bool
    /// What it adds to `typed_decode_hits` and `typed_decode_misses`.
    hits: u64
    misses: u64
}

priv fn route_cases() -> Vec<RouteCase> {
    [""")
for path, mb in ((sys.argv[1], 1), (sys.argv[2], 64)):
    for x in json.load(open(path)):
        if x["request_b64"] is None: continue
        if mb == 64 and not x["name"].startswith(("zstd", "gzip")): continue
        body = "".join("\\x%02x" % c for c in base64.b64decode(x["request_b64"]))
        headers = "".join(f"{k}: {v}\r\n" for k, v in x["headers"].items())
        path = x["path"] or ""
        failed = "true" if "E" in path else "false"
        print(f'        RouteCase {{ name: "{x["name"]}", mb: {mb}, body: {f'b"{body}".to_vec()' if body else "[]"}, headers: {text(headers)}, status: {x["status"]}, answer: {text(x["body"])}, decoded: {x["decoded"]}, failed: {failed}, hits: {path.count("T")}, misses: {path.count("G")} }},')
print("    ]\n}")
