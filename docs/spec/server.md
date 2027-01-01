# HTTP server (pkg/server)

Reference: Go Arc `047188b2`. **[O]** = observed by running Go Arc or a Blood 0.0.28 program on macOS arm64; **[R]** = read in the source only. Linux is untested unless a line says so.
Go uses Fiber v2 on fasthttp (`internal/api/server.go`). `pkg/server` is our own loop on the byte-level parts of Blood's `http` package.

## 1. Why our own loop

Queries need, in one response: a status chosen after execution, a handler off the socket thread, trailers, keep-alive after a stream, and notice of a client that leaves during execution. No mode of `pkg/http` gives all five (see query.md, section 11).
A spike of the design below did all five [O]:

| Check | Result [O] |
|---|---|
| Every worker inside a blocking C call, one more request than workers (8, 40 and 64 workers; also with `BLOOD_THREADS=2`) | `/health` at most 1.7 ms; the extra request waited and then succeeded |
| 400 chosen after 300 ms of work, then a stream with a trailer, then a POST, on one connection | all correct |
| Client leaves during execution | the handler saw the cancel flag |
| Client sends a second request during execution | no cancel; both answered in order |
| Half a head, half a body, and a reader that stops during a 128 MB stream, at the same time | `/health` 0.5 ms; each closed at its deadline; the process stayed at about 5 MB |
| SIGTERM with a request running | new connections refused, the request finished, exit 0 |

## 2. Design

- **Loop**: the main thread owns the listener, the poller and every socket. It reads heads and bodies, writes responses, and answers inline routes (`/health`, `/ready*`). It never blocks on anything but the poller.
- **Fairness**: a connection's turn ends after 1 MiB written (256 KiB per send) or 16 to 24 requests, then it waits behind the others. It gets at most two turns between two looks at the poller. While 4 KiB or more of pipelined requests wait, the loop does not read further from that client; otherwise a client that pipelines without pause fills the memory.
- **Accept errors**: accepting pauses for at least 100 ms when descriptors or memory run out, or after 16 errors in one round. One client that went away before `accept` does not pause it.
- **Workers**: tasks of `std.tasks.PoolTasks`, all started before the loop. Never fork one per request: a task forked while others block may not start for seconds (query.md, section 11).
  `std.sys.Thread` is not usable, because its entry cannot use a stateful layer.
- **Worker count**: `min(2 x database.max_connections + 16, 160)`. It is derived, not a config key. Requests waiting for a DuckDB connection hold a worker, so it must exceed `max_connections`. Go has no such limit; extra requests queue.
- **Hand-over**: each request has a channel for its answer and one, with 4 places, for the pieces of a stream (64 KiB each, or less after a flush). A full channel blocks only that worker. The loop closes the channel when the client is gone or too slow, and the worker's next write fails with `ClientGone`.
- **Signals** are opened first in `main`, before DuckDB starts threads.

Traps found while building the spike [O]: a poller refuses an empty interest with `EINVAL`, so deregister instead; at shutdown the listener must be closed, not just deregistered, or the kernel keeps accepting.

## 3. Interface for units

A unit exports `routes(mut b: server.Routes)` and `handle(...)` for its ids. Names may still change until the first PR merges.

- `b.add(method, pattern, id, access)`; `access` is required: `Public`, `Authenticated`, `Read` (the token itself), `ReadAnywhere`, `WriteAnywhere`, `Admin` or `CheckedInHandler`. With the last one and the `Anywhere` classes the handler checks the resource. `b.add_rest(prefix, id, access)` takes what is left below a prefix (section 5). `b.add_inline(...)` is public and answered by `handle_inline` on the connection thread. Any handler can stream; the route does not say so. A route that an earlier one hides fails at startup, and so do `*` and optional parameters. The server exposes the list of `Public` and `CheckedInHandler` routes for a test.
- **Request**: `method`, `raw_path` and `raw_query` (as received; a whole-URL target gives its path), `query(name)` (decoded, first value), `param(name)`, `header(name)` and `headers(name)` (raw values), `body`, `peer` (the address of the connection without its port; no header changes it, and Go Arc has no setting for that either. A connection that its client has reset before it was accepted has none, so it is closed; Go Arc may still answer it), `caller`, `identity()`, `cancel`.
- `caller`: `AuthOff`, `Anonymous` or `Token { identity: { id: i64, name: str, permissions: Vec<str> } }`. It belongs to one request. An empty permission list is still an identity. The server answers 401 to `Anonymous` on any route that is not public, whatever auth decided.
- `cancel`: readable from any thread without blocking; the reason is client gone or shutdown, whichever came first. `cancel.server_stopping()` also tells a handler that goes on without its client when it has to end.
- **Buffered handler**: returns a `Response` (status, headers, body); the server adds `Content-Length`.
- **Streaming**: `let w = req.stream(Response.json(200, "<first bytes>"), ["Arc-Rows-Capped"])` sends the status and headers and names the trailers. Then `w.write(bytes)` (sent in pieces of 64 KiB, blocks while the client is slow), `w.flush()`, and `return w.finish(trailers)` or `return w.abort()`. `finish` may send fewer trailers than announced; `abort` sends what was written and closes without the last chunk. Before `stream` the handler can return any other answer, and the connection stays open. After `ClientGone` return `w.abort()`. HTTP/1.0 clients get the bytes without chunks or trailers, ended by closing, so they cannot tell an aborted answer from a whole one. For HEAD, 204 and 304 the client gets its headers at once; then the handler's cancel flag is set and sending gives `ClientGone`. The connection's next request waits until the handler has ended. In tests without a socket the whole answer is collected in the returned `Response`, with its `trailers`.
- **Answering later**: `req.later()` gives a `Later`, and the handler returns; its worker takes the next request. Any task calls `later.answer(response)` once, without blocking, or `later.release()` for a 500. What the handler returned does not count, and the body is freed when it returns. It is for long waits that many requests may have at once: there are about 254 threads on up to 16 processors, and the workers have most of them. A worker sends the answer, and the log line, the counters and `Observer.answered` come with it. The time stays out of the latency. The request counts as running, so a stop waits for it: answer soon after `Observer.stopping`. A client that leaves changes nothing. `None` on an inline route, after `stream`, and in tests without a socket: then the handler has to wait itself.
- **Auth** is a layer supplied by pkg/auth: `Gate.authenticate(request) -> Continue { caller } | Refuse { response }` and `Gate.authorize(access, request) -> Option<Response>`. pkg/server owns the types, since auth depends on it.

## 4. Order for one request

1. Head parsed; limits and malformed input answered (section 6).
2. CORS preflight → 204.
3. `Content-Encoding` check (section 7).
4. `authenticate`, on a worker, for every path including unknown ones. An unknown path is 401 without a token and 404 with one [O].
5. `server.max_unauthenticated_payload_size`, when there is no identity (section 8).
   A large body on a route that shares room (section 6a) also needs the permission of the route here, and waits for its place after this step.
6. Body read. Unless it was complete at step 4, `authenticate` runs again now, and this answer counts, so a token that was revoked or lost permissions in the meantime has no more rights than it would have in a new request. The token cache applies as always (auth.md). Go checks only here. The second check costs a cache hit, or a lookup when the entry has expired.
7. Routing: 404 or 405.
8. `authorize`.
9. Handler.

A wrong method on a public path is 405 without a token, since the path is public [O].

**Deliberate differences from Go**, which reads the whole body before any middleware:
- A bad token is refused before the body arrives. A `Content-Length` above `max_payload_size` is 413 with any token or none, as in Go. The connection closes after such a refusal, because the body is unread. A refusal by the second check leaves it open.
- Go checks an admin group before it looks for the route, so a token without admin rights gets 403 for an unknown path or a wrong method there. The port answers 404 or 405.
- Blood's parser refuses targets that RFC 9112 does not allow, such as raw spaces, quotes, `|`, `{}` or non-ASCII letters, with 400. Go accepts most of them. It also refuses the version strings `HTTP/2.0` and `HTTP/3.0`.

## 5. Routing [O]

- Case-insensitive. Trailing slashes are ignored, also several (`/health//`).
- Nothing else is cleaned or decoded: `//health`, `/./health`, `/a/../health`, `/%68ealth`, `/health%2F` do not match `/health`.
- `%2F` inside a parameter does not split it: `/databases/a%2Fb/measurements/c/schema` matches. Handlers get the parameter still encoded [R].
- `GET` routes also answer `HEAD` without a body.
- 404: `{"error":"Cannot GET /nope"}` with the raw path, no query string. The path is HTML-escaped and then JSON-encoded, so `<&"` becomes `\u0026lt;\u0026amp;\u0026#34;`.
- 405: `{"error":"Method Not Allowed"}` with `Allow: GET, HEAD`. `OPTIONS` that is not a preflight is 405 too.
- A unit can take everything at and below a prefix that no other route answers, with every method, by `Routes.add_rest`. Then the unit writes its own 404 and 405; the 401, 403, 415 and the preflight of section 4 keep the server's form, unless the route is `CheckedInHandler` and writes its own 403. Such a request goes through all the steps of section 4 like any other. A prefix ends at a `/` of the path as it was sent: `/iceberg%2Fx` and `/icebergx` are not below `/iceberg`, and `/iceberg/../x` is.

## 6. Refusals and limits [O]

Security headers are on every response except the CORS preflight and answers given before middleware runs ("bare"). In this table all bodies are JSON unless noted.

| Case | Answer |
|---|---|
| head over 4096 bytes | 431 `{"error":"Request Header Fields Too Large"}`, bare, close. 3000 bytes and 40 headers are fine |
| body over `server.max_payload_size` | 413 `{"error":"Request Entity Too Large"}`, bare, close. Go sends `100 Continue` first; we refuse at once |
| request not complete within `server.read_timeout` | 408 `{"error":"Request Timeout"}`, bare, close. One deadline for head and body; arriving bytes do not extend it. A new connection that sends nothing gets it too |
| no complete request within `server.idle_timeout` after a response | closed without a word. `0` means `read_timeout` |
| bad chunk size | 400 `{"error":"empty hex number"}`, bare, close |
| malformed request line | 400 `{"error":"error when reading request headers: cannot find http request method in \"GARBAGE\\r\\n\\r\\n\": buffer size=11, contents: ..."}`, bare, close |
| HTTP/1.1 without `Host` | 400 `{"error":"error when reading request headers: missing required host header in request: buffer size=24, contents: ..."}`, bare, close |
| `Transfer-Encoding` and `Content-Length` together | the request is processed, with `Connection: close` |
| unknown method | 400 `Invalid http method`, `text/plain; charset=utf-8`, no security headers, stays open |
| HTTP/1.0 | answered as HTTP/1.1 with `Connection: close` |

For the two texts that quote the input we keep the status and the text up to the first colon, and leave out the quoted bytes.
The port answers 400 and closes when a request has both `Transfer-Encoding` and `Content-Length`, or more than one `Content-Length`, even when they are equal. RFC 9112, section 6.3, allows this and it leaves no doubt about where a request ends.

`server.write_timeout` bounds writing; `cmd/arc/main.go:2976` raises it to `query.timeout` when that is higher, with a warning. In the port the deadline restarts whenever the client takes bytes.
Body ceiling: Blood refuses a `Content-Length` above 4 GiB - 1, so a larger `max_payload_size` is capped there with a warning. The buffer of a body with a `Content-Length` grows to that size in a few large steps, and from 64 MB on by doubling. A client gets room for at most sixteen times what it has sent, and for at most 512 MB more than that. What is not written yet takes no memory with the usual settings of Linux and on macOS. It counts at once where the system counts address space: with `vm.overcommit_memory=2`, or below an `ulimit -v`. Where such an allocation fails, the process ends, as it does with any other.

### 6a. Room for large bodies **[diff]**

Go Arc reads every body at once, so N clients with 300 MB each hold N times 300 MB, also when only one of them can be served. Here the routes of `b.share_room(id)` share `Options.room.bytes` for their bodies, and what doesn't fit is not read. The four import routes do so, see arc_import.md.

- **Who counts.** A body of more than 1 MB, with its whole `Content-Length` from the start. One without a length takes the largest size that is allowed once more than 1 MB of it is here, and gives back what it did not need when it is complete. So a `Content-Length` lets more bodies in at once: where the largest size is above the room, those without one come in one after the other.
- **When.** After the token, the permission of the route and the size limit, and before `100 Continue`. A caller without a valid token or without the permission gets its 401 or 403 before the body is read, and the connection closes; for a body without a length also when it is small. The check after the body stays, so a token that is revoked while its body waits gets the 401 once the body is here.
- **Order.** First come, first served: 2 MB wait behind 500 MB, else the large one might never get its place. A body above all of the room goes alone, when nobody else has a place.
- **Until when.** The place lasts until the request has ended, or until the handler calls `req.drop_body()`.
- **While it waits** the connection is not read. That holds no worker, and no memory but what the system keeps for a connection. Only a body without a length has up to 2 MB here already, so no more of them may wait than fill half the room with 1 MB each; the next one is refused at once. A client that leaves is not noticed until its turn comes or its wait is over. At most a quarter of `server.max_connections` may wait; the next one is refused at once.
- **How long it waits.** `Options.room.wait_ms`, then the answer `Options.room.full`. This time is not the client's: `server.read_timeout` stands still. So a request can take longer than before, and a client or proxy with a limit of its own may give up first.
- **How long the body may take.** `server.read_timeout` for head and body, as without this. When others wait, a client that sends nothing for 30 s gets the 408 as well, counted from its last byte or from when the first of them asked since the last place was given, whichever is later. That only matters where `server.read_timeout` is above 30 s or 0. With 0 a client that sends a little now and then keeps its place for as long as it likes, as a request there has no time limit at all.
- **In the log** there is one line a minute at most with how many were refused for lack of room. They count as requests with an error, but not in the numbers of `/api/v1/import/stats`.
- **A stop** answers those that wait with 503 at once.
- A refusal may come while the client sends. The server then closes its side and drops what still arrives for up to 2 s, as after a 413. curl 8.5 and Python's requests 2.31 showed the 503 in each of 15 tries on one machine, with 300 MB to send, as a form and as plain data, and curl with and without `Expect: 100-continue` [O]. A client that only looks for an answer once it has sent everything may see a broken connection, when sending takes longer.

Success and handler errors carry: `Date`, `Content-Type`, `Content-Length`, then
`X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `X-Xss-Protection: 1; mode=block`, `Referrer-Policy: strict-origin-when-cross-origin`, `Permissions-Policy: geolocation=(), microphone=(), camera=()`, `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'`.
A handler error without its own body is `{"error":"<text>"}`; an unexpected failure is 500 [R].
Blood cannot recover from a trap: it ends the process (exit 101), where Go answers 500. Handlers must not trap on outside input.

## 7. CORS and encoded bodies

- Preflight: 204, `Vary: Access-Control-Request-Method, Access-Control-Request-Headers, Origin`, no security headers [O]. Header lists: `server.go`, CORS config, verbatim. `Access-Control-Expose-Headers: X-Arc-Visible,X-Arc-Visible-Reason,X-Arc-Freshness,X-Arc-Freshness-Reason,X-Arc-Freshness-Wait-Ms` [O].
- A `Content-Encoding` other than `identity` is 415, except on `/write`, `/api/v2/write` and `/api/v1/write/{line-protocol,prometheus,msgpack,tle}` (`request_encoding.go`) [O]. Letter case and one slash at the end do not matter; every `Content-Encoding` line counts, and `identity, identity` is refused [O].
- Both come before the token and are neither counted nor logged [O]. A body over `server.max_unauthenticated_payload_size` needs a valid token first, so without one it gets 401 [O].
- Other answers to a request with `Origin` have `Access-Control-Allow-Origin: *` and the exposed headers, or only `Vary: Origin` for an `OPTIONS` that names no method. A request that could not be read (400, 413, 431) gets none [O].
- In the port both answers come at once when the body is chunked or longer than 64 KiB. The rest of it is thrown away for up to 2 s, then the connection closes, and requests after it are dropped. A client that reads only after it has sent everything may see an error instead of the answer. Go reads the body first and keeps the connection. A body that needs a token (see above) is read after the token was checked.

## 8. Unauthenticated body limit (`unauth_body_limit.go`) [R]

Off when the key is 0, not below `max_payload_size`, or auth is off. Otherwise a request without identity and a larger `Content-Length` gets 401 `{"error":"Authentication required","success":false}` (or `Invalid or expired token`, `Invalid forwarded request identity`). A chunked body that grows past it gets 413.
In the port no public path looks at the token, so a longer body gets 401 there even with a valid one. None of them takes a body.
While the setting is off and authentication is on, the port still holds public routes to 64 KiB, the value that Go Arc's `arc.toml` suggests. Go reads up to `max_payload_size` there.

## 9. Listening and TLS

- `server.host` empty or `::` listens on IPv6 and IPv4; `0.0.0.0` is IPv4 only. Brackets are stripped. Failure to listen is fatal. [R; default O]
- `server.port` 0 lets the system choose; Go logs the real address.
- `server.max_connections`: a configured value wins; otherwise `internal/api/max_connections.go:53-68`: 262144 without an open-file limit, else `min(262144, max(limit - reserve, limit/4, 1))` with `reserve = max(limit/4, 256 + 8 x database.max_connections)` (64 when that is unlimited). Warnings: `cmd/arc/max_connections.go`. Go raises the soft open-file limit to the hard one at startup; Blood does not, so where the soft limit is low (often 1024) set `LimitNOFILE` or `ulimit -n` for the port.
- A server that does not get a thread for every worker does not start: exit 1 after at most 10 seconds.
- **TLS**: 1.3 only, with Blood's `tls.awslc`; Go also accepts 1.2, which Blood does not offer (a 1.2 handshake was refused [O, with the other backend]). Clients that need 1.2 go through a reverse proxy. A certificate or key that cannot be used stops the start; the server never falls back to plain HTTP.

### Certificate and key

`server.tls_enabled`, `server.tls_cert_file` and `server.tls_key_file`. Both files are read before anything is created or a token is shown; a fault prints `TLS configuration error: <text>` and exits 1. As in Go, only the `CERTIFICATE` blocks of the one file and the first private key of the other count, so text around them, `EC PARAMETERS` and one file for both are fine [O]. A value for `server.tls_enabled` that is neither a clear yes nor a clear no, such as `yes`, `on`, `no` or `off`, stops the start; Go Arc reads each of them as off and serves plain HTTP. An empty environment variable counts as not set, as for every setting: then the file decides. A number other than 0 in the file is a yes. With TLS off, a path in one of the two file settings gives a warning. No text and no log line holds a part of the key. For the same reason the value of `tls_cert_file` or `tls_key_file` is shown only when that file exists: someone may have put the key there instead of a path. A pipe, a device and a file above 1 MiB are refused without being read.

These work: RSA with 2048 to 4096 bits (a multiple of 8), P-256 (the fastest), P-384 and Ed25519; PKCS#8, PKCS#1 and SEC 1; the chain of a public CA with the server's certificate first. One that has expired or is not valid yet works too, as in Go, with a warning in the log. A self-signed one:

    openssl req -x509 -newkey rsa:2048 -nodes -keyout arc.key -out arc.crt -days 365 -subj /CN=arc.example.com \
      -addext subjectAltName=DNS:arc.example.com -addext basicConstraints=critical,CA:FALSE

These work with Go Arc and stop the start here, because Blood's library refuses them [O, each with both]:

| Certificate | What to do |
|---|---|
| marked as a CA, which `openssl req -x509` does by default | make it with the line above |
| X.509 version 1 | the same |
| P-521, RSA below 2048 or, for the server's own, above 4096 bits, or RSA with the exponent 3 | another key |
| signed with SHA-1, also a root at the end of the file | have it signed with SHA-256, or leave the root out |
| the server's own with an extended key usage that is critical, names `anyExtendedKeyUsage` or does not name `serverAuth` | name `serverAuth` alone or with `clientAuth`, not critical, or leave the extension out |
| the server's own with a key usage that lacks `digitalSignature` or has `keyCertSign` | correct it, or leave the extension out |
| `CA:TRUE` that is not critical, a critical `subjectAltName` next to a subject, no issuer name, serial number 0 | correct it |
| the server's own with name constraints | leave them out |
| a critical extension that the library does not know | leave it out |
| a file with a certificate that did not sign the one before it | leave it out |

The certificate is read once: a new one needs a restart, as in Go Arc.

### TLS on a connection (`serve_tls`)

As in Go Arc:
- A client that speaks plain HTTP, sends something else or sends nothing gets no HTTP answer; the connection closes [O]. The handshake has `server.read_timeout`; after it the same time begins again for the first request, and a request that is late then gets 408 [O].
- No ALPN: a client that offers HTTP/2 gets HTTP/1.1 [O]. Every server name gets the one certificate [O]. Answers with the security headers also have `Strict-Transport-Security: max-age=31536000; includeSubDomains` [O].

The port's own rules:
- A connection above `server.max_connections` closes without the 503, which would need a handshake first.
- The loop does the handshakes, at most 8 steps in one turn, so that many new clients cannot keep it from the open connections.
- What the client sent is decrypted only when the plain side would read it. Whole records that wait cause no event of the poller, so the loop asks for them before it waits.
- An end in order sends `close_notify`. After half an answer it is left out, so that the client can tell; this matters most for HTTP/1.0, where the end of the connection ends the answer.
- A `close_notify` from the client counts as the end of its side: requests that arrived before it are answered, and a running one is cancelled. Go Arc lets that one go on, although it cancels for the same end over plain HTTP.
- After large bodies and answers a quiet connection keeps up to about 85 KB with TLS, most of it in the library, and about 20 KB without.
- The key for writing changes after 2^23 records (RFC 8446, 5.5).

## 10. Shutdown (`server_shutdown.go`, `internal/shutdown/shutdown.go`)

- Signals: INT, TERM, QUIT. Budget: `server.shutdown_timeout`, 30 s when not positive. Hooks run first, then components; each group by ascending priority; the first error makes the exit code 1.
- Ready flag off (5), Flight SQL (9), HTTP server (10), then buffers (30), WAL (35 purge only after a clean flush, 40 close), schedulers (45), cluster and tiering (50), auth (70), storage (80), database (90).
- HTTP: `force = budget/5`, clamped to 100 ms..2 s; `grace = budget - 2 x force`. Stop accepting; close idle connections; connections that never sent a request close when 5 s old or when grace ends. At the end of grace cancel running requests, wait `force`, close the connections, wait `force`, else log that requests were still running and what is lost, and end with exit code 1.
- A request that arrives whole after the cancel, or still waits for a worker then, gets 503 `{"error":"Server shutting down"}`. `/ready*` answers 503 from the signal on.
- A client that closes only its sending side counts as gone: its request is cancelled, as in Go, and the answer is still written. Pipelined requests that had arrived whole are all served; one that breaks off gets 400.
- In the port, the app then cancels and joins background tasks, and closes the metadata database last.
- **How long a stop of the port can take.** `server.shutdown_timeout` (T, 30 s by default) is not the limit for all of it. One step follows the other, and each ends at once when it has nothing to do:

  | Step | At most |
  |---|---|
  | requests end | T; after that the process ends with exit code 1 |
  | MQTT: the brokers end the connections ([mqtt.md](mqtt.md#3-stopping)) | 5 s, 2 s more after a late write |
  | a backup that runs | 5 s, and 1 s more before it is given up |
  | the last flush of the buffer, then compaction jobs | T/2 for both, and 5 s more for a job that is killed |
  | the state of the MQTT subscriptions, and when tokens were last used | 5 s each when another process holds `arc.db` |
  | audit entries that wait ([audit.md](audit.md)) | 5 s, and up to 5 s more for the database |
  | the Iceberg export, which users cannot turn on yet | 15 s when another process holds `arc.db`: 5 s for what a pass or a drop has begun, 10 s for the notes of missing files |
  | the last log lines | 2 s |

  So whoever ends Arc by force after a time should allow for 1.5 x T + 40 s, which is 85 s by default: `docker stop -t 85`, or `terminationGracePeriodSeconds: 85` in Kubernetes (their defaults are 10 and 30 s). With the Iceberg export it is 15 s more. Without MQTT and with small requests a stop usually takes less than a second. It can take longer than the sum when a disk, a store or a name server doesn't answer: a call to it that has begun is waited for, and a write in hand of an MQTT message up to `wal.ack_timeout_seconds` and 5 s. Ended by force, Arc loses what is in the buffer, unless the write-ahead log has it.

## 11. Slices

1. Loop, workers, routing, refusals, security headers, buffered responses, `authenticate`/`authorize` seams, `/health` and `/ready*`, shutdown. `app/` switches to it.
2. Streaming writer, trailers, abort, client-gone cancel. Done.
3. CORS, encoded bodies, unauthenticated limit, derived connection limit.
4. Request logging (done; core.md, section 4) and counters for metrics (done; section 5 there).
5. TLS 1.3 with `tls.awslc`. Done.
