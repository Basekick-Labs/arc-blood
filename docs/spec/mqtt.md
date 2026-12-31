# MQTT subscriptions (pkg/mqtt)

Reference: Go Arc `047188b2`, and arc#2175 for section 3. **[O]** = observed by running it with mosquitto 2. Sources: `internal/mqtt` and `internal/api/mqtt*.go`. Arc connects to brokers as a client, subscribes to topics, and writes what arrives as rows. This text states what the port does. Tables, stored passwords, routes and the JSON of requests and answers are Go Arc's, so each of the two servers can use the other's subscriptions.

## 1. The connection

- **Protocol:** MQTT 3.1.1; after a refusal with code 1 (protocol version) once more with 3.1. The port sends CONNECT, SUBSCRIBE, UNSUBSCRIBE, PUBACK, PUBREC, PUBCOMP, PINGREQ and DISCONNECT, and never publishes.
- **Broker URL:** `tcp://` and `mqtt://` are plain, `ssl://` and `mqtts://` use TLS 1.3 with the system's roots or those of `tls_ca_path`. Without a port: 1883 and 8883. The scheme alone decides, so `tls_enabled` with a plain scheme is refused when a subscription is created or changed; a stored one runs without encryption, logs a warning, and says so in its status: `"unencrypted": true` in `stats`.
- **Refused for now, with a reason:** `ws://`, `wss://`, `tls_insecure_skip_verify`, and `tls_cert_path` with `tls_key_path` (Blood's TLS client has neither an unchecked mode nor client certificates).
- **Sizes are checked before memory is taken.** The first packet must be CONNACK. Any packet but PUBLISH may have at most 64 KiB. A payload above `mqtt.max_message_bytes` is read and thrown away in pieces, acknowledged, counted as failed and logged. A malformed packet closes the connection, which is then opened again.
- **Answers** to CONNECT and SUBSCRIBE must come within `connect_timeout_seconds`, and the one to UNSUBSCRIBE within 5 s, or sooner if that setting is lower. Time in which the port doesn't read doesn't count, and neither does the time of messages that come before SUBACK. Other packets don't extend it.
- **Topics:** a stored subscription runs with 1 to 1000, each of 1 to 65535 bytes. The routes take at most 100 of up to 1024 bytes. `$share/<group>/` and `$queue/` in front are for the broker.
- **A payload must arrive** within 30 s plus 1 s for each 64 KiB, because the room that it takes is missing for others. If not, the connection ends.
- **Keep-alive:** PINGREQ when nothing was sent for `keep_alive_seconds`; no packet from the broker for 60 s after one ends the connection.
- **Reconnect:** after 1 s, then twice as long each time, up to `reconnect_max_seconds`, until it works or the subscription is stopped. Only a connection that lasted for 30 s brings the pause back to 1 s: two clients with one id push each other out for ever. Each try counts in `reconnects`.
- **Messages can arrive before SUBACK**, right after CONNACK, when the broker kept them for the session. They are stored like all others.
- A subscription is connected when the broker has accepted CONNECT and has answered every SUBSCRIBE or, before that, while a message is in hand or waits for room (section 4), because until then the answers are not read. A start that has seen this counts as done, also when every topic is refused afterwards. A topic that the broker refuses (0x80) is an error in the log and the others go on. One that gets a lower QoS than asked for is a warning: with QoS 0 nothing is acknowledged.

## 2. Acknowledgement

A message is acknowledged after its rows are as safe as those of an HTTP write in the same mode: in the write-ahead log with `durable`, in the buffer otherwise.

| Message | What happens |
|---|---|
| stored | acknowledged |
| can never be stored: neither MessagePack nor JSON, a bad measurement or database name, a value that its column cannot take, too large | acknowledged, counted in `messages_failed`, logged at most once in 10 minutes per topic and reason |
| cannot be stored now: buffer full, WAL volume low or not durable, license, database being deleted or restored, a write that the log did not take | **kept and tried again**, after 250 ms at first and then at growing distances up to a minute, until it is stored, the subscription stops, or there is no room for it any more (section 4). Meanwhile nothing more is read, so the broker keeps the rest. PINGREQ goes on, and its answer is not awaited. It is tried on when the connection ends meanwhile, and before and after the next one, because even a broker that says it has kept the session can have lost the message [O: mosquitto after `kill -9`]. When the broker does send it again on the next connection (same id, marked as a repetition, same topic and content), it is acknowledged and not stored a second time. One log line when it begins to wait and one when it is stored |
| the subscription or Arc stops while it waits | not acknowledged. The broker sends it again if it keeps a session (`clean_session=false`) and the message came to this one with QoS 1 or 2; otherwise it is lost |
| the subscription or Arc stops while it is being written | the write ends first, and then it is acknowledged |

- Of a message with rows for several measurements only the batches that are not stored yet are tried again. Rows without a time keep the time at which the message arrived.
- Every attempt that is refused counts in the metrics for refused writes, like the attempts of an HTTP client.
- **A message can arrive twice**: when the connection or Arc ends between the write and the acknowledgement, the broker sends it again and its rows are written again. With QoS 2 the port remembers the id and the SHA-256 of topic and content of each message that it stored and that is not finished, until the broker says that it has no session. They count only for a repetition with the same content, because a broker that lost its memory uses ids again; a new message with that id, not marked as a repetition, ends it as soon as its topic and id are read. So these can repeat a message: the end of the process or of the subscription; with QoS 1 an acknowledgement that got lost with its connection, or a second lost connection before the broker sent it again; and with MQTT 3.1, whose brokers don't say whether they have a session, every new connection.
- **A retained message is written again after every connection**, because the broker sends it for each SUBSCRIBE.
- Which failures are for now and which for ever is one exhaustive `match` over the errors of the write path, so a new kind of error does not build until someone decides.
- `stats` shows a waiting message as `"waiting": "<reason>"`, and `health` is then `degraded`.
- With QoS 0, and with `clean_session=true`, what is published while Arc is not connected is lost, unless the broker keeps it on its own account.

## 3. Stopping

- `stop`, `pause` and `delete` unsubscribe from the subscription's topics, so the broker collects nothing more for them. With `clean_session=false` the broker's session itself stays until the broker lets it expire. When there is no accepted connection at that moment, the broker isn't told and goes on collecting.
- **When Arc itself stops**, it only disconnects a subscription with `clean_session=false` and `auto_start=true`: the broker keeps its messages, and they arrive after the next start. Any other one is unsubscribed, because the broker would collect for it without end. So is one that somebody has just stopped while its last message was being written. One that is being restarted at that moment only disconnects, if it still has the same broker, client id and topics and has not been unsubscribed for the restart yet. Topics with `$share/` or `$queue/` are always unsubscribed: otherwise the broker goes on giving this client its part of the group's messages. A group without another member loses what is published meanwhile. Without an accepted connection at that moment the broker isn't told.
- At that moment all subscriptions stop beginning messages, also those that have arrived: one with QoS 0 or `clean_session=true` is lost then, the others stay with the broker. A write in hand ends and is acknowledged; a message whose write is refused then stays with the broker. Within one second for all together the broker answers UNSUBSCRIBE, or ends the connection after DISCONNECT. The port reads until then: a socket that is closed with unread bytes resets the connection, and the broker would forget acknowledgements that it has not read yet. A write that takes longer gets a quarter of a second more for its acknowledgement. So over a normal restart a subscription that only disconnects loses no message with QoS 1 and 2, as long as the broker has room for them (mosquitto keeps 1000 for a client by default), and stores none twice, unless its connection was lost just before (section 2).
- MQTT stops after the last request and before the buffer's last flush, so that every acknowledged row is stored.
- A message for a topic that the subscription does not have (the broker still holds it from an earlier session) is acknowledged, counted as failed and logged. Without an answer such messages would fill the number that the broker sends at once, and stop the others.

## 4. Tasks and memory

The client (`Session`) is a state machine without input or output: bytes from the broker and the time go in, bytes to send and at most one message come out, and it gives the next message only after the last one was settled. A driver connects it to a socket.

- **One task serves every broker** with non-blocking sockets and one poller, like the loop of `pkg/server`: connecting, TLS, pings, pauses and reconnecting. It never decodes or writes.
- **Eight helper tasks** do what can take time: one attempt to store one message, or the lookup of a host name (at most two at a time, first come, first served, so that a slow name server doesn't stop the writes; an IP address needs no lookup and doesn't wait). They hand the result back and wake the loop. Arc waits for them when it stops, so a name server that doesn't answer can delay the stop until the system gives the lookup up.
- All of them start with the server when `mqtt.enabled` is true. Measured [O]: with the machine's cores busy, a task that was already running woke at most 76 ms late, but a new one did not start within 1.5 s. So a subscription never starts a task, and their number is not limited by tasks.

So a subscription holds one message at a time, there is no queue, and one that waits does not hold up the others: it keeps its payload, and gives back the memory for decoding between two attempts.

- `mqtt.max_queued_bytes`: the payloads held by all subscriptions together. A subscription waits for room before it reads a payload, and the one that has waited longest gets it first; one that is larger than all the room there is waits until nothing else has any. A message that has to wait for its write leaves this account for a second one of the same size, so it never stops the others. When that is full too, the connection is closed instead without an acknowledgement, and opened again after the same growing pause: the message stays with the broker. It is lost with QoS 0, with `clean_session=true`, or when the broker says on the next connection that it has no session; then it counts as failed. A message whose connection has already ended, or of which a part is stored, is never given up: it goes to the second account even if that is full. So this one can grow above its size by at most one message for each subscription.
- The SHA-256 of a QoS 2 message is computed in the loop, so a payload of many megabytes holds the others up for that time.
- **Log lines about messages** name a topic by at most its first 256 bytes. After 1000 different topics and reasons in ten minutes, further ones are only counted.
- **The numbers in `stats`** begin at 0 with every start of the subscription.
- `mqtt.max_decode_bytes`: the estimated memory of decoding, all together. The estimate comes from counting containers and values before anything is decoded. It is a bound: with 23 kinds of 1 MB messages, and with 1 to 100 topic tags of up to 600 bytes, the process never took more than 4 % above it [O]. The larger estimate of the two formats counts, so with the defaults a message of 1 MB can be refused when it consists of very many tiny rows (about 100000). The tags from the topic and the columns are added once the number of rows is known; when they need more than was taken, everything is given back and the message is read again with the whole amount, so no message waits while it holds some. One message at a time waits for this memory, so small ones do not overtake a large one for ever. A message that needs more than the whole limit can never be stored.
- The values are checked at the start: 1 KiB to 256 MiB for `max_message_bytes`, at least 1 MiB for `max_decode_bytes`, and `max_queued_bytes` not below `max_message_bytes`.

## 5. Subscriptions

Table `mqtt_subscriptions` in `arc.db`, with Go's columns, so each of the two servers reads the other's rows. A table without `tls_insecure_skip_verify` and `clean_session` gets these columns. A subscription's status in the table is the one of its last change. Times are stored in whole seconds; the answer to a create or a change has nanoseconds [O]. A row that cannot be read (damaged JSON, a text in place of a number) is an error for the routes with an id, and the start of Arc skips it with a log line.

- **Passwords:** AES-256-GCM with the key in `ARC_ENCRYPTION_KEY` (32 bytes in base64); stored as base64 of the nonce (12 bytes), the encrypted bytes and the tag. A key that is set and cannot be read stops the start. Without a key a password is refused: 400. `has_password` is all that answers say.

- A name and password inside the broker URL are taken out when a subscription is created or changed, and stored in `username` and, encrypted, `password_encrypted`. 400 when the request has other values there, when an `@` follows the host (an unescaped `/`, `?` or `#` in a password puts it there), and for a query or a fragment. A stored URL with a password is used as it is until the subscription is changed; without a key a change leaves it there. Every answer and log line shows `REDACTED` for the password, nothing after the path, and `(unparsable broker URL)` for one that cannot be taken apart. A client that sends exactly such a masked URL back leaves the stored one as it is; another URL with `REDACTED` as the password is refused. A URL sent without its password leaves the one in the `password` field, which can be an older one.
- **Checks** have Go's order and texts [O]; those of section 1 for what this server cannot do come with the check of the URL and before the filters of the topics. With several mistakes in one JSON body the one that is named can be another than Go's. A change checks topics and the filters of topic rules only when it has some, because Go Arc has stored ones that it would refuse today. A `null` leaves a field alone. A create sets 60, 30 and 60 for a keep-alive, connect timeout or longest pause of 0 or none; a change stores the 0. Without a `client_id` it is `arc-` and eight random hex digits. The names of Iceberg's warehouse are not refused, because this server writes no Iceberg tables.
- **Every start has a number.** What an earlier start still reports changes nothing any more, and a subscription that stops can only end. So a stop is never undone by late news, and no subscription stays "starting" for ever.
- **At the start of Arc** every subscription with `auto_start` is started in the background. One whose broker is not reachable has the status `error` with the reason, and is tried again like a lost connection.

## 6. From message to rows

MessagePack first, then JSON; a map, or an array of maps (other items are skipped).

- **Database:** that of the topic rule, else of the subscription. **Measurement:** the rule's, else `m`, else `measurement`, else `mqtt`; an empty one counts as absent.
- **Time:** the first of `t`, `time`, `timestamp` that is above 0. Above 1e18 it is in ns, above 1e15 in us, above 1e12 in ms, else in s. None or 0: the server's time.
- **Tags:** the strings in `tags`; then those that the topic rule takes from the topic's levels, which replace a tag of the same name in any case.
- **Fields:** `fields` when it is a map; else every key except `m`, `measurement`, `t`, `time`, `timestamp`, `tags`, `fields`. `null` is no value.
- **Every number in JSON is a `DOUBLE`**, also `7` [O]; MessagePack keeps its integers. A time in JSON goes through the same 64-bit float, so nanoseconds lose their last digits. A time that is text counts as none; one below 0 is in seconds [O]. A number that 64 bits cannot hold counts as none.
- **A measurement is refused** when one of its fields holds a map or an array, or when its rows give one column text and numbers; the others of the message are stored [O]. The first number of a column in MessagePack decides whether it is an integer or a `DOUBLE`, and the later ones become that [O].
- **The whole message is refused** when it is unreadable: text after the JSON value, more than 10000 levels, or a number like `1e400`, also where it is not used [O]; when one measurement has a name that cannot be stored [O]; and when a stored column cannot take its values, as with an HTTP write. If other measurements of it were stored in an earlier attempt, only that one is left out.
- A tag or field whose name cannot be stored (NUL, `time` in another spelling, another spelling of a column that the measurement has or that came before it in byte order) is left out with a warning, and the rest is written [O]. A field named exactly `time` leaves out its row [O].
- **An empty message**, an empty list and one without maps store nothing and are fine [O]. An empty map is a row with only a time [O].
- A field with the name of a tag is stored as `<name>_value` [O].
- **A message of which nothing could be stored counts as failed**, whatever the reason. One of which a part is stored does not; what is missing is in the log, at most ten lines for one message.
- **Topic rules:** an exact topic first; then the filter with more literal levels, then more `+`, then without `#`, then by text. `+` and `#` at the front do not match a topic that starts with `$`.

## 7. The routes

All are below `/api/v1/mqtt`, have the ids 1100 to 1111 and are only for administrators, the reads too. An answer that is no error has `"success":true`, except health. While `mqtt.enabled` is off they answer 503 `MQTT subsystem disabled`, and health 200 `{"healthy":false,"status":"disabled"}`.

| Route | Answer |
|---|---|
| `GET subscriptions` | `count` and `subscriptions` by name, `null` without any |
| `POST subscriptions` | 201 and the subscription. With `auto_start` it is started before the answer; how that went is in `status` and `error_message`, not in the status code. While 4 others are being started the answer does not wait for it |
| `GET`, `PUT`, `DELETE subscriptions/:id` | 200, or 404 `Subscription not found` |
| `POST subscriptions/:id/start`, `stop`, `pause`, `restart` | 200 `Subscription started` and so on |
| `GET subscriptions/:id/stats`, `GET stats`, `GET health` | below |

- **Order of the checks.** Start and restart: 404, then 409 `subscription already running`. Stop and pause: 404, then 409 `subscription not running`. Change: 400 for a body that is no JSON, 404, then 409 `cannot update running subscription - stop it first`, then the checks of the values. A restart also starts one that does not run, and stops the old one also when the new one cannot be started.
- **Waiting.** A start answers when the broker has accepted the connection and the subscription: at the latest after `connect_timeout_seconds` (300 at most) and the time for the table; that one limit covers the lookup of the name, each address, TLS, CONNECT and SUBSCRIBE. In a restart it begins when the old connection has ended: after the write in hand and up to 5 s for the answer to UNSUBSCRIBE. A stop, a pause and a delete answer when the subscription stores no more messages, at the latest after 7 s and the time for the table, for which SQLite waits up to 5 s when another process has locked it. Orders use the table one after the other. At most 4 starts and 4 stops wait at the same time: one more start is answered 503 at once, and one more stop 200 before the end. Nobody waits for a client that has gone or for a server that stops; what was ordered goes on.
- **Overlap.** The last order counts. A start that waits while the subscription is stopped or deleted answers 409 or 404 and changes nothing in the table. A restart while a start waits answers 409.
- **Failures.** 502 `could not connect to the broker: ` with the reason, or `the broker refused the connection: ` with its reason. 400 for what this server cannot do yet (section 1). 500 with the name of the request only, for a stored subscription that cannot run and for a fault of the table; the reason is in the log and, for the subscription, in `error_message`. A stop and a pause end the subscription also when the table cannot be read or written, and answer 500 then.

**`status`** is what the last request left (`stopped`, `paused`, `error`), but `running` while the subscription runs. It stays `running` while a lost connection is tried again. One that starts with the server and has not reached its broker yet has `error` and the reason, is tried again until it is stopped, and can be started by a request in between: when its broker is not reached then, the server goes on trying; when the subscription cannot run any more, for example because its `tls_ca_path` is gone, it ends. To change it, stop it first. After the end of the server without a clean stop no row counts as running.

**Stats** have `messages_received` (with the failed ones), `messages_failed`, `bytes_received`, `last_message_at`, `connected_since` and `reconnects` since the last start; all 0 when it does not run. This server adds:

- `connected`, and `connection_error` with the reason, while it runs. `connected_since` is there only while it is connected.
- `waiting`: why messages stay with the broker (section 2).
- `unencrypted`, also in the subscription itself: `tls_enabled` is stored, but the scheme of the URL is one without TLS.

**Health** is always 200: `unhealthy` when there are subscriptions and none runs, else `degraded` when one has `error`, and in this server also when one that runs has no connection or holds a message it cannot store. `stopped` counts the paused ones too. 503 only when the table cannot be read. A row that is damaged counts here as one with an error; the list and the stats leave it out, and the log names it at the start of the server.

**Metrics:** `arc_mqtt_messages_received_total` and `arc_mqtt_messages_failed_total` count like `messages_received` and `messages_failed`, over all subscriptions and since the start of Arc; `arc_mqtt_connected` is 1 while at least one of them is connected.

**What is checked at every start**, because a row can come from Go Arc or from a person: the targets, what is not supported, the URL, the client id and the user name (no NUL), QoS, the topics, the password (it has to open with this server's key), and with TLS the name of the host and `tls_ca_path` (a regular file of at most 1 MiB with at least one certificate; its content is in no answer). Times of 0 or less count as the defaults, `keep_alive_seconds` above 65535 as 65535, `reconnect_max_seconds` above a day as a day. Keys of `topic_mapping` that are no valid filters are logged and match nothing.

## 8. Parts

1. The client's state machine: packets, sizes, acknowledgement, keep-alive.
2. The driver: the loop, its helpers, TLS, reconnect; tests with mosquitto in CI.
3. Subscriptions: the table, passwords and checks; the routes, and the manager that starts and stops clients.
4. Messages into the buffer. Nothing in the server uses these four yet.
5. The server: the settings, the start and the order at a stop. Only with this part does `arc_config` stop refusing `mqtt.enabled=true`.
