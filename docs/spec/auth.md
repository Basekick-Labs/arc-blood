# auth: authentication, tokens, RBAC, shared SQLite metadata

Reference: Go Arc `047188b2`. Paths are relative to that tree; `auth.go` means `internal/auth/auth.go`.
**[ran]** = observed on a running Go Arc (standalone, no license) or in a Blood 0.0.28 scratch project.
**[read]** = only read in the source. Untagged statements are [read].
All measurements: macOS arm64. Linux was not tested.

## 1. Scope
Covers API tokens, the token cache, the HTTP middleware and permission doors, bootstrap/recovery/platform
tokens, RBAC, and the shared SQLite handle. Cluster behaviour (Raft proposals, node-local tokens,
forwarded identity) is listed as seams in section 11; its schema columns are created from slice 1.

## 2. Config (`internal/config/config.go:2991-2998`, validation 3422-3529)

| Key | Default | Env |
|---|---|---|
| auth.enabled | true | ARC_AUTH_ENABLED |
| auth.db_path | ./data/arc.db | ARC_AUTH_DB_PATH |
| auth.cache_ttl (seconds) | 300 | ARC_AUTH_CACHE_TTL |
| auth.max_cache_size | 1000 | ARC_AUTH_MAX_CACHE_SIZE |
| auth.metrics_public | false | ARC_AUTH_METRICS_PUBLIC |
| auth.bootstrap_token | "" | ARC_AUTH_BOOTSTRAP_TOKEN |
| auth.force_bootstrap | false | ARC_AUTH_FORCE_BOOTSTRAP |
| auth.platform_token | "" | ARC_AUTH_PLATFORM_TOKEN; refused in the config file (2537) |

Also read here: `cluster.rbac.max_cascade_descendants` (50000), `server.max_unauthenticated_payload_size`.

Validation is skipped when auth is disabled. Tokens are trimmed (warning); all-whitespace is refused; under
32 bytes is refused; force without a bootstrap token warns; the platform token is refused with
`cluster.enabled` or when equal to the bootstrap token. A refusal ends the process before any file is
created [ran]:
`Failed to load config: auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) is 5 bytes after surrounding whitespace is removed; it must be at least 32. Set a longer token (for example `openssl rand -hex 32`), or unset the key to have Arc generate one`

With `auth.enabled=false` [ran]: no auth, membership or RBAC routes exist (404 `{"error":"Cannot GET /api/v1/auth/verify"}`),
everything else is open, `/metrics` is 200, and no auth tables are created. Other units still create
`arc.db` at the same path.

## 3. Database file (`auth.go:250-373`)

- Parent directory created 0700 (an existing one is left alone); file pre-created 0600; main, `-wal` and `-shm` chmodded 0600 with symlinks resolved
  (`auth.go:326-356`), so the database may be a link to another directory. A failed chmod stops the start.
  Observed 0700 / 0600 / 0600 / 0600 [ran]. `:memory:` and `file::memory:` paths skip file work.
- `journal_mode=WAL`, `busy_timeout=5000`, `foreign_keys=ON`; one connection, 1 h lifetime. `synchronous` is
  NORMAL on WAL (go-sqlite3 build flag).
- The file is shared. Retention, continuous queries, credential scrub and others keep tables in it;
  they borrow this handle through `GetDB` / `SharesDBPath` (`auth.go:2310`, `2327`; `cmd/arc/main.go` `sharedSQLiteHandle`).

### Schema, in creation order (`auth.go:376-545`)

```sql
api_tokens(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE, token_hash TEXT NOT NULL,
  description TEXT, permissions TEXT DEFAULT 'read,write', created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  last_used_at TIMESTAMP, expires_at TIMESTAMP, enabled INTEGER DEFAULT 1)
  -- index idx_api_tokens_enabled(enabled)
  -- ALTER ADD expires_at TIMESTAMP; ALTER ADD token_prefix TEXT; index idx_api_tokens_prefix(token_prefix)
  -- UPDATE token_prefix='__legacy__' WHERE NULL or ''
  -- ALTER ADD raft_materialised INTEGER NOT NULL DEFAULT 0, then the GLOB backfill (auth.go:581-601)
rbac_organizations(id, name UNIQUE, description, created_at, updated_at, enabled DEFAULT 1)
rbac_teams(id, organization_id -> organizations CASCADE, name, description, created_at, updated_at, enabled, UNIQUE(organization_id,name))
rbac_roles(id, team_id -> teams CASCADE, database_pattern, permissions, created_at)
rbac_measurement_permissions(id, role_id -> roles CASCADE, measurement_pattern, permissions, created_at)
rbac_token_memberships(id, token_id -> api_tokens CASCADE, team_id -> teams CASCADE, created_at, UNIQUE(token_id,team_id))
  -- all five: ALTER ADD raft_materialised INTEGER NOT NULL DEFAULT 0
cluster_auth_reconcile_state(id INTEGER PRIMARY KEY CHECK (id = 1), raft_term, applied_index)
  -- indexes: idx_rbac_teams_org, idx_rbac_roles_team, idx_rbac_measurement_perms_role,
  --          idx_rbac_token_memberships_token, idx_rbac_token_memberships_team
```
Use the exact `CREATE` text from the source. Failures of the `expires_at`/`token_prefix` ALTERs and of the
prefix and RBAC indexes are only logged; the other statements are fatal to auth start.

### Time text [ran]

| Column | Written as | Example |
|---|---|---|
| created_at, updated_at default | `CURRENT_TIMESTAMP`, UTC, no offset | `2026-12-31 04:31:45` |
| last_used_at | process **local** zone with offset | `2026-12-30 21:32:28.194523-07:00` |
| expires_at | UTC with offset | `2026-12-31 06:02:27.449383+00:00` |

Trailing zeros of the fraction are dropped. An offset in `created_at` means "written by a cluster apply" (the GLOB),
so standalone code must never write one there. Reading must accept go-sqlite3's list: `YYYY-MM-DD` with
space or `T`, `HH:MM`, `HH:MM:SS`, optional fraction, optional offset, or date only; a trailing `Z` is stripped;
no offset means UTC; integers are Unix seconds, or milliseconds beyond 1e12; unparsable text is the zero time.
JSON is RFC 3339 with the stored offset: `...Z` for created_at and expires_at, `-07:00` for last_used_at.

## 4. Hashing and tokens

- Generated token: 32 random bytes, padded URL-safe base64, 44 characters (`auth.go:865`).
- Stored hash: `$pbkdf2-sha256$600000$<salt>$<key>`; standard base64 without padding, 16-byte salt, 32-byte key (767).
- Verify (802): encoded length <= 128; exactly three parts after the prefix; iterations 1..10,000,000 (Go `Atoi`,
  so a leading `+` is accepted); exact salt and key lengths; constant-time compare.
- `token_prefix` = first 16 hex characters of sha256(token) (859). Cache key = full hex sha256(token) (850).
  Fingerprint = hex sha256(stored hash) (97).
- Legacy (`auth_hash_legacy.go:22`): a hash starting `$2` is bcrypt; anything else is compared as hex sha256(token).
  Rows with `token_prefix='__legacy__'` are checked on every uncached lookup, bcrypt and SHA-256 one at a time.
  The FIPS build accepts no legacy hash.

## 5. VerifyToken (`auth.go:1026-1253`)

1. Empty token: nil. 2. Cache hit: check the entry deadline, then the token's own expiry.
3. Miss: one shared lookup per `key#generation`; it looks in the cache again first.
4. `SELECT ... WHERE enabled = 1 AND (token_prefix = ? OR token_prefix = '__legacy__')`. All rows are read and the
   connection released **before** hashing.
5. First hash match wins. If it is expired: nil plus a Warn, and no further rows are tried.
6. Queue `last_used_at` (buffer 256, dropped when full, one writer, drained on close). Cache hits do not write it.
7. Cache with deadline `min(now + ttl, expires_at)`, unless the generation changed during the lookup. When the
   cache is full, evict the entry with the earliest deadline.
8. A request that joined another's lookup checks the token's expiry against its own clock before accepting the result.

Unusual rows, checked against Go's `VerifyToken` [ran]: NULL permissions mean none (not the column default); a NULL `created_at`, or an `expires_at`
that is empty, not a date or a REAL, rejects the token; permissions are split at commas without trimming, so `read, admin` is not admin.

Invalid tokens are never cached: each costs a prefix SELECT and, with legacy rows, a legacy hash per row.
Every write except create clears the cache and bumps the generation. Expired entries are swept every `max(ttl, 10 s)`.

`HasPermission` (1256): `admin` implies all; otherwise exact match. `write` does not imply `read`.

## 6. Middleware (`internal/auth/middleware.go`)

Order in `cmd/arc/main.go:3125-3202`: auth middleware, unauthenticated body limit, audit, logs, metrics, RBAC
manager, auth routes, membership routes, RBAC routes.

**Public paths.** `path.Clean(path)` first, then exact match on `/health`, `/ready`, `/ready/write`, `/ready/read`,
`/api/v1/auth/verify` and the cluster cache-invalidate path. With `auth.metrics_public`, prefixes `/metrics` and
`/api/v1/metrics` too, matched at a segment boundary (490). Case-sensitive: `/API/v1/auth/verify` is 401 [ran].
Only matching is cleaned, not routing: `//health` passes auth, then 404 `{"error":"Cannot GET //health"}` [ran].
A trailing slash works: `/health/` 200, `/api/v1/auth/verify/` as verify [ran].

**Token source, first non-empty** (234; same rules in `token_from_header.go:22`):
`Authorization: Bearer X`, `Authorization: Token X`, the raw `Authorization` value, `x-api-key`, `?p=`.
Schemes are case-sensitive, so `bearer X` is taken whole as the token: 401 [ran]. `Bearer  X` (two spaces) is 401 [ran].
`Authorization: Basic ...` hides a valid `x-api-key`: 401 [ran]. A `?p=` request logs one deprecation Warn per process.

| Case | Status | Body |
|---|---|---|
| No token | 401 | `{"error":"Authentication required","success":false}` [ran] |
| Unknown, expired, revoked | 401 | `{"error":"Invalid or expired token","success":false}` [ran] |
| `RequirePermission` | 403 | `{"error":"Permission denied: admin required","success":false}` [ran] |
| `RequiredPermission` in the middleware config | 403 | `{"error":"Insufficient permissions","success":false}` |
| `RequireAnyResourcePermission`, store error | 503 | `{"error":"Permission store unavailable; retry later","reason":"hub_unavailable","success":false}` |

Unknown path: 401 without a token, 404 `{"error":"Cannot GET /nope"}` with one. Wrong method: 405 `{"error":"Method Not Allowed"}` [ran].
Every response carries the server's security headers, 401s included [ran]. CORS preflight is 204 without a token [ran].

`RequireResourcePermission` (279) finds the database in: path `database`, path `:name`, header `x-arc-database`,
query `database`; the measurement in header, path, query. Without a measurement it asks whether
the token may reach anything in the database (`CanAccessAnythingIn`), and denies with `Permission denied: P required` (observed: a `read` role on
`prod_*` asking for database `other`) [ran]. With a measurement it asks `CheckPermission`, and the body carries RBAC's reason instead.
`RequireAnyResourcePermission` (369) admits a token that holds the permission on anything, for routes that name their tables in the body. The
handler must then check each table; a route whose handler does not must not use it.
Metrics: `arc_auth_requests_total`, `arc_auth_cache_{hits,misses,coalesced}_total` in Prometheus text;
JSON adds `auth_failures_total` [ran].

## 7. Token endpoints (`internal/api/auth_routes.go`)

`fiber.Map` bodies have **sorted** keys; structs keep field order. Go's HTML escaping applies: `<b>&` comes back as
`\u003cb\u003e\u0026`, U+2028 as `\u2028`, and `é` stays raw [ran]. All routes except verify need `admin`.

TokenInfo order: `id, name, description` (omitted if empty)`, permissions, created_at, last_used_at` (omitted if null)`,
enabled, expires_at` (always present, may be null)`, platform` (only when true, and only in list and get).

| Route | Success | Body |
|---|---|---|
| GET /api/v1/auth/verify | 200 | `{"permissions":[..],"token_info":{..},"valid":true}` |
| GET /api/v1/auth/tokens | 200 | `{"count":N,"success":true,"tokens":[..]}` |
| POST /api/v1/auth/tokens | 201 | `{"message":"Token created successfully. Store this token securely - it cannot be retrieved again.","success":true,"token":"..."}` |
| GET .../tokens/:id | 200 | `{"success":true,"token":{..}}` |
| PATCH .../tokens/:id | 200 | `{"message":"Token updated successfully","success":true}` |
| DELETE .../tokens/:id | 200 | `{"message":"Token deleted successfully","success":true}` |
| POST .../tokens/:id/rotate | 200 | `{"message":"Token rotated successfully. Store this new token securely - it cannot be retrieved again.","new_token":"...","success":true}` |
| POST .../tokens/:id/revoke | 200 | `{"message":"Token revoked successfully","success":true}` |
| GET /api/v1/auth/cache/stats | 200 | `{"stats":{cache_coalesced, cache_evictions, cache_hits, cache_misses, cache_size, cache_ttl_seconds, hit_rate_percent, max_cache_size, total_requests, utilization_percent},"success":true}` |
| POST /api/v1/auth/cache/invalidate | 200 | `{"message":"Cache invalidated successfully","success":true}` |

All [ran]. Verify failures have their own shape: 401 `{"error":"No token provided","valid":false}` and
`{"error":"Invalid or expired token","valid":false}` [ran].

Errors are `{"error":E,"success":false}` [ran unless tagged]:

| Status | E |
|---|---|
| 400 | `Invalid token ID` · `Token name is required` (create) · `Token name cannot be empty` (PATCH) |
| 400 | `Invalid permission: bad. Valid permissions are: read, write, delete, admin` |
| 400 | `Invalid expires_in format. Use duration like '24h' or '7d'` · `expires_in must be positive` |
| 400 | `expires_in is too long: at most 36500d (100 years); omit it for a token that does not expire` |
| 400 | `Invalid request body: ` + decoder text, see below |
| 404 | `Token not found` |
| 409 | `token with name 'ro' already exists` (create and rename) |
| 409 | `Token is revoked and cannot be rotated. Create a new token; a new token has a new ID, so re-attach governance policies and team memberships` |
| 500 | `Failed to {list tokens,get token,update token,delete token,rotate token,revoke token}: ` + error; create: the bare error [read] |

Decoder texts [ran]: `unexpected end of JSON input` (`{` or empty body), `invalid character 'x' after top-level value`,
`json: cannot unmarshal number into Go struct field CreateTokenRequest.name of type string`,
`json: cannot unmarshal string into Go struct field CreateTokenRequest.permissions of type []string`,
`Unprocessable Entity` (missing or `text/plain` content type).

Quirks to pin, all [ran]:
- Form bodies are parsed: `name=formtok` urlencoded gives 201; JSON sent with curl's default form type gives "Token name is required".
- JSON field names match case-insensitively (`NAME`); unknown fields are ignored; `["read","read"]` is stored and returned as is.
- `permissions` absent means `read,write`; `[]` means none, stored as `''` and returned as `[]`.
- `expires_in:""` on create means no expiry; on PATCH it is 400. `1.5h` is accepted; `5` and `d` are not.
- `:id` accepts `+1` and `01`. PATCH `{}` is 200. A second revoke is 200; a second delete is 404. No route re-enables a token.
- A create refused for a duplicate name still consumes an ID. `?node=` is ignored on a standalone node.
- `cache_size` is 1 right after an invalidate, because the stats request itself is cached first.

Write SQL: create is `INSERT ... ON CONFLICT DO NOTHING` (0 rows = duplicate); rename is
`UPDATE ... AND NOT EXISTS (SELECT 1 FROM api_tokens WHERE name = ? AND id <> ?)`; rotate requires `enabled = 1`.

## 8. Tokens created at start

- **First token** (`auth.go:1983`, 2090, 2193): only if no token exists (the platform row does not count):
  `INSERT OR IGNORE ... SELECT 'admin', ... WHERE NOT EXISTS (...)`, permissions `read,write,delete,admin`.
  Descriptions: `Initial admin token (auto-generated on first run)` / `Initial admin token (set via ARC_AUTH_BOOTSTRAP_TOKEN)`.
  A generated value is printed once in a stderr banner (`cmd/arc/bootstrap_banner.go`); a configured value never is.
- **Bootstrap token set but tokens exist:** not installed; a Warn says so and names the fix [ran]. Nothing is logged
  if the value is already an active token (2378-2480).
- **Recovery** (`force_bootstrap`, 2214): adds `arc-recovery`, description `Recovery admin token added via ARC_AUTH_FORCE_BOOTSTRAP`,
  existing tokens untouched [ran]. Next start: Warn `Recovery token already exists — no-op; use the API to revoke it after regaining access` [ran].
- A bootstrap failure is logged and does not stop the process.
- **Platform token** (`platform_token.go`): row `arc-platform`, all four permissions, description
  `Platform admin token (auth.platform_token): set at every start, cannot be changed through the API` [ran]. Every start creates,
  re-hashes, repairs or leaves it; disables other rows holding the same value; deletes its memberships; warns on
  look-alike names. No first token is generated. Failure to apply it is fatal (`main.go:1903`).
  While configured, API writes to the row are 403, checked before the body is parsed [ran]:
  `token 'arc-platform' is managed by the platform (auth.platform_token) and cannot be changed through the API`
  (also `deleted` [read], `revoked`, `rotated`, `added to a team`, `removed from a team`). Creating or renaming to the name, trimmed and
  case-insensitive, is 403 `the token name 'arc-platform' is reserved for the platform token (auth.platform_token)` [ran].
  Without the setting, `arc-platform` is an ordinary name: 201 [ran].

## 9. RBAC (`internal/auth/rbac_manager.go`, `rbac_models.go`, `internal/api/rbac_routes.go`)

**The license gates management only. Enforcement never looks at it**: rows seeded in the database restricted a token with no license [ran].

Decision (1500-1715, 2028): (1) token has coarse `admin`: allowed. (2) Token has memberships: RBAC alone decides, coarse
permissions are ignored. (3) No memberships: coarse permissions decide. A role with measurement grants gives access
only to those measurements, so `CheckPermission` for the whole database (`""` or `*`) is refused. The door in section 6 asks a weaker question
for a request without a measurement, and admits such a token.
Disabled teams grant nothing. A membership with `raft_materialised = 1` counts only if the token row has 1 too (`GetTokenTeams`, 1466).
Reasons: `no permission for read on database 'other'` [ran], `token does not have 'P' permission`, `permission data unavailable`.

- Names: `^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`. Patterns: `^[a-zA-Z0-9_-]+\*?$|^\*[a-zA-Z0-9_-]*$|^\*$`.
  Match order (2238): `*`, `x_*`, `*_x`, `x*`, `*x`, exact.
- Caches: permission results and token data, 30 s TTL, 10,000 entries, random eviction, swept each minute. Store errors are not cached.
- Consumers' denial texts [ran]: query 403 `access denied: no read permission for other.cpu` inside the query envelope;
  line protocol 403 `{"error":"access denied: no write permission for prod_a.cpu"}`, no `success` key (`internal/api/permissions.go:14`).
  `GET /api/v1/databases` lists only what the token may see [read].

**Membership routes** (`auth_routes.go:571-574`; all need admin):

| Route | Result |
|---|---|
| GET /api/v1/auth/tokens/:id/teams | `{"count":1,"success":true,"teams":[{"id":1,"organization_id":1,"name":"eng","description":"e","created_at":..,"updated_at":..,"enabled":true}]}`; none: `"count":0,"teams":null` [ran] |
| GET .../permissions | `{"permissions":[{"database":"prod_*","permissions":["read"],"source":"rbac"},{"database":"prod_*","measurement":"cpu*",...}],"rbac_enabled":false,"success":true}`; coarse: `database:"*"`, `source:"token"`; no permissions: `null` [ran] |
| POST .../teams `{"team_id":N}` | platform refusal, then **license 403**, then invalid ID 400; 201 `{"membership":{..},"success":true}`; missing team or already a member 400 [201/400 read] |
| DELETE .../teams/:team_id | **not license-gated**; `Token removed from team successfully`; 404 `Token is not a member of this team`; 400 `Invalid team ID` [ran] |

**/api/v1/rbac/\*** (`rbac_routes.go:86-115`): admin, then 403 `RBAC requires an enterprise license with the 'rbac' feature enabled` [ran].
Everything past that gate is [read]; no license was used.

| Routes | Success key |
|---|---|
| GET, POST /organizations; GET, PATCH, DELETE /organizations/:id | `organizations`+`count`, `organization` |
| GET, POST /organizations/:org_id/teams; GET, PATCH, DELETE /teams/:id | `teams`+`count`, `team` |
| GET, POST /teams/:team_id/roles; GET, PATCH, DELETE /roles/:id | `roles`+`count`, `role` |
| GET, POST /roles/:role_id/measurements; DELETE /measurement-permissions/:id | `measurement_permissions`+`count`, `measurement_permission` |

Create 201; others 200; PATCH/DELETE answer `{"message":"Organization updated successfully","success":true}` and so on.
Status rules (`rbac_routes.go:26-65`): invalid name, pattern or permission 400; name taken 409; cascade cap 409;
missing target 404 (`Organization not found`); **missing parent on create 400** (`organization not found`, lower case); GET store
errors 500 `Internal server error`; other 500s carry the error text.
Quirks: an empty PATCH is 200 even for an unknown ID; empty lists are `null`.

## 10. Interfaces

**Provided:** the functions and the `Tokens` service of section 13, "The start, in order"; planned:
doors `require_{read,write,delete,admin}`, `require_resource_*`, `require_any_resource`; `check_permission`, `check_permissions_batch`,
`can_access_anything_in`, `check_write_permissions`; `platform_token_id`.
`Access` for handlers: `may` and `may_in` say yes or no. `judge`, `judge_in` and `judge_anywhere` also say why not, so that rights which cannot be read become 503 and not a refusal. `may` is yes exactly when `judge` is `Allowed`. Until slice 8 the token's own permissions decide, so `DeniedByTeams` and `Unavailable` do not occur yet; a token without any permissions gets no.

**Needed:** HTTP: middleware before routing, raw path and raw headers, request-scoped values, security headers on 401s, and a JSON/form body
binder that reproduces Go's error texts. Encoding: a Go-compatible JSON encoder (sorted maps, HTML escaping, floats).
Config: section 2. License: `license.Gate.allows(.Rbac)`, asked per request. Metrics: the counters in section 6.
Audit: reads the token from the request. Shutdown: auth closes at priority 70, after HTTP, ingest and compaction, before storage.
When auth is off, the unit that needs the database opens it with the same directory, mode and pragma rules.

## 11. Clustering is not ported

`RaftProposer`, `ClusterTokenView`, `NodeLocalTokenView`, `Apply*`, `TokenForForward`, `authenticateForwarded`, `?node=` and the `TokenCode*`
errors (`token_node_local.go`: 409; `not_caught_up`, `node_id_unknown`, `not_materialised_here` 503 with `Retry-After: 5`; `invalid_node` 400).
Standalone code keeps `raft_materialised = 0` and never writes `cluster_auth_reconcile_state`.

## 12. Blood findings

| Question | Result [ran] |
|---|---|
| bsqlite reads a Go DB after a clean close | yes |
| ... from a copy of a running Go Arc's db + 886 KB wal + shm | yes, all rows |
| bsqlite reads and writes while Go Arc is running | one read and one write worked, and Go served the change. Contention was not tested |
| Go Arc starts on a DB bsqlite created, migrates it, and serves it | yes |
| A Blood-made hash authenticates in Go, and a Go-made hash verifies in Blood | yes, both |
| `PRAGMA integrity_check` by the C sqlite3 after bsqlite writes | `ok` (three databases) |
| Go's auth SQL verbatim: ON CONFLICT DO NOTHING, INSERT OR IGNORE SELECT, NOT EXISTS rename, GLOB, ALTER ADD, joins, cascades | expected row counts, both the acting and the no-op case for the first-token insert, rename and GLOB pattern; IDs are consumed as in Go |
| File modes with a 0600 pre-created file | main stays 0600 [ran]; wal and shm copy main's mode [read, bsqlite README] |
| PBKDF2, 600,000 iterations, release build | about 41 ms with `crypto.Unaudited`; Go `crypto/pbkdf2` about 58 ms (8 runs each) |

Differences to handle:
1. **bcrypt is missing** from the first-party packages (`blood pkg search bcrypt` and `blowfish` are empty). Only installs with tokens from
   before PBKDF2 are affected. `bcrypt.blood` checks them (never new bcrypt hashes).
2. A duplicate column is `Error.Sql { at }`, the same as a syntax error. Check `PRAGMA table_info` (works [ran]) before each ALTER; do not swallow the error.
3. `CURRENT_TIMESTAMP` is frozen unless `db.set_clock_wall_ns` is called before each statement. `sql.sqlite` does this itself (per its README).
4. `foreign_keys` is off by default; set it on every open. Pre-create the file 0600, since bsqlite makes it 0644.
5. Unique and foreign-key failures are typed (`last_constraint_kind`; `sql.Error.UniqueViolation`), so no message matching is needed.
6. `crypto` calls itself unaudited. `crypto.awslc` needs FFI and a native archive, and speed gives no reason to take it.
7. `std.sync.SingleFlight` covers the shared lookup. `std.sys.set_file_mode` covers chmod. [read]

## 13. Deliberate differences

1. **Temporary, until slice 8:** the server refuses to start while `rbac_token_memberships` has rows, and `Tokens.verify` refuses every token
   that has one, because another process can add rows later. So that this also reaches a cached token, no token stays cached for more than 30 s,
   whatever `auth.cache_ttl` says; Go caches team memberships for 30 s. Without enforcement, those tokens would
   be judged on coarse permissions that Go ignores, which could grant access Go denies.
2. A bcrypt hash with a cost above 16 is refused. Go Arc stored them with cost 10; Go accepts up to 31, which takes days to check.
3. **Routes are denied by default.** A route cannot be added without an access class. In Go the token check is global, but each route
   adds its own permission check.
4. While `auth.platform_token` is set, a start that is refused for team memberships (difference 1) has already applied the platform token.

5. **A migration that fails stops the start.** For some steps Go only logs the error and continues: the `ALTER TABLE` for `token_prefix`, the backfills of
   `token_prefix` and `raft_materialised` in `api_tokens`, and the indexes.
6. **In-memory databases are not supported** as `auth.db_path`: a file with that name would be created. Go passes `:memory:` through to SQLite.
7. An error of the database during a token check gives 401, as in Go, but the log text of the SQLite error differs.
8. A leftover `-journal` file next to the database is set to 0600 too. Go does this for `-wal` and `-shm` only.
9. `/api/v1/internal/cache/invalidate` is not public yet, so without a token it answers 401, where a standalone Go server answers 404. The route belongs to clustering, which is not ported.
10. When a handler ignores its cancel flag until the time for the stop is over, the server ends at once with status 1, and up to 256 queued
   `last_used_at` times are lost. Go still writes them.
11. `rfc3339` prints a year above 9999 or an offset of 24 hours. Go's JSON encoder fails on those.

12. `auth.enabled` has to be a clear yes or no. Any other text stops the start, instead of the usual conversion to `false`.
13. An empty `auth.db_path` stops the start.
14. When the last `last_used_at` times cannot be stored at the stop, because the database is locked, the first failure ends the attempts and
   the rest is dropped with a Warn. Go tries every one of them, up to 5 s each.
15. A change of a token clears the cache even when SQLite reports an error, because the change may be stored all the same. Go clears it only
   after a success.
16. A 500 of the token routes names the error in the words of the Blood SQLite package: `Error.Busy` for `database is locked`.
17. Stored text that is not UTF-8 comes back with the character U+FFFD. Go writes it as the escape `\ufffd`. A bcrypt hash with such text fits no token.
18. An `auth.cache_ttl` above 9,223,372,036 seconds is taken as it is. In Go the number wraps around.
19. XML and multipart bodies, and a few repeated JSON keys, are refused: see `gocompat.md`.
20. **Checks of `__legacy__` rows are limited.** Every unknown token is compared with each of those rows, at some tens of milliseconds for a row
   with bcrypt or PBKDF2. Go checks bcrypt and SHA-256 rows one after the other, without a limit on how many requests wait, and PBKDF2 rows
   all at once. Here only `TokensConfig.slow_checks` requests check such rows at a time, and three times as many wait, for up to 2 s.
   The next one gets 503 with `Retry-After: 1`. A token that was valid at its last such check is not counted, so this can refuse a valid token
   from before `token_prefix` only before its first check after a start, when many requests with it or with unknown tokens arrive at once.
   Rotating such a token gives it a prefix, and the start warns while there are any.
   Rows with the token's own prefix, and SHA-256 rows, are checked first and have no limit. So when one token fits two rows, the order in
   the table no longer decides.
21. An `auth.platform_token` in `arc.toml` is refused before its length and the bootstrap token are looked at; Go reports those first. One that
   is not UTF-8 stops the start. With `cluster.enabled` the refusal names clustering, which is not ported, and not the platform token.

A token with empty or NULL permissions never falls back to `read,write`. Its access comes from memberships alone, so it has none until slice 8.

### The start, in order

`validate` (settings; before any file is created), `prepare_db_file`, open `sql.sqlite.Open` with 4 readers, `prepare` (`migrate`, `apply_platform_token`, `check_supported`,
`ensure_first_token`; it returns the text for stderr), provide `Tokens.Database`, fork `run_background`, accept requests. A failure of `ensure_first_token` is logged and
the start continues; every other failure ends it. Stop in the reverse order: cancel and join `run_background`, then leave `Tokens.Database`, which writes the
queued `last_used_at` times, then close the database.

- With `auth.enabled = false` the unit's routes are left out, so they answer 404, and its tables are not created: both as in Go [ran]. `arc.db` is opened all the
  same, for the other units. `app/` sets `TokensConfig.off` then, and nothing else does: `Tokens.Database` knows no token and `Gate` lets every request do everything. Left out it is false.
- `sql.Db` is not a `shareable` service, so neither is `Tokens`: a layer of a shareable service, such as `http.WorkerHandler`, cannot need it. Tasks forked in
  the scope of the open database can use both.
- `Channel.recv_timeout` ends early when the scope's own token is cancelled, but not for the token of a `CancelSource` [ran]. `run_background` looks at its token
  every 0.5 s for that reason. It also ends when its scope is cancelled.
- `ensure_first_token` checks `auth.enabled` and the length again, because a token it stores stays valid after the setting is corrected.
- The configuration has to refuse a token variable that is not UTF-8. `std.sys.Env.var` answers `.None` for it, as if it were not set.
- `auth.cache_ttl` and `auth.max_cache_size` may be zero or negative, as in Go: a TTL below 1 caches nothing, and a size below 1 still keeps one token [ran].
- `same_db_file` tells whether another unit's `*_db_path` names the same file. It compares device and inode, so it also sees hard links, which Go does not.

## 14. Slices

1. (done) **DB open and schema**: directory and modes, pragmas, section 3 schema and migrations, time codec. Test: open a Go fixture DB, and Go opens ours.
2. (done) **Hash and tokens**: PBKDF2 encode/verify (with an iteration parameter for tests), SHA-256 legacy, prefix, generation. Vectors from Go.
3. (done) **verify_token**: lookup, cache, shared lookup, expiry, last_used writer.
4. (done) **Middleware, coarse doors, `/auth/verify`, first token**: a server requires a token.
5. (done) **Token CRUD and cache routes**: all of section 7.
6. (done) **Platform token**, recovery, the skipped-bootstrap logs and the banner.
7. (done) **bcrypt legacy**: verification only, as loose as Go's (`bcrypt.blood` lists what it does not look at). Expensive checks of
   `__legacy__` rows are limited, see difference 20.
8. **RBAC enforcement**: manager, caches, resource doors, membership GET and DELETE. See deliberate difference 1.
9. **RBAC management** behind the license gate, membership POST.
