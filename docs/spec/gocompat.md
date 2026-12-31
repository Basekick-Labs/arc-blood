# gocompat: Go's formats

`pkg/gocompat` writes the formats of Go Arc's answers, logs and files. It is a library: no routes, no services, no host access.

Expected values in `golden_tests.blood` come from Go Arc at 047188b2 (its own functions, and Go 1.26's standard library). `golden/golden_test.go` writes them, and `printable.blood`. To add a case, edit that file and run it as its first comment says.

## What to use

| Need | Function | Go |
|---|---|---|
| answer built from a struct | `encode(x)` | `json.Marshal(struct)` |
| answer built from a map | `encode_sorted(x)` | `c.JSON(fiber.Map{...})` |
| JSON file with indentation | `encode_indent(x)` | `json.MarshalIndent(x, "", "  ")` |
| large answers, or bytes from a client | `JsonWriter`, `json_str`, `push_json_str` | `json.Marshal` |
| float in a query result | `format_f64_plain(x)` | `strconv.AppendFloat(b, x, 'f', -1, 64)` |
| float in a message | `format_f64(x)`, `format_f32(x)` | `%v` |
| quoted text in a message | `quote(text)` | `%q` |
| client name in a message | `quote_name(name)`, `truncate_name(name)` | `colname.Quote`, `colname.Truncate` |
| byte count in a message | `format_bytes(n)` | `formatBytes` (internal/api/msgpack.go:707) |
| time, duration | `rfc3339`, `rfc3339_nano`, `duration` | `time.RFC3339`, `time.RFC3339Nano`, `Duration.String` |
| request body into fields, with Go's 400 text | `parse_body(content_type, body, go_type, fields)` | Fiber's `BodyParser` |
| a map or a list of structs inside a request body | field kinds `.Object`, `.Array`, then `Body.raw`, `json_parts`, `parse_object` | `UnmarshalJSON`, `DisallowUnknownFields` |
| a JSON value of any shape, member by member | `check_json_value`, then `next_json_part` and `json_text` | `json.Unmarshal` into an `interface{}` |
| query parameter | `query_value(raw_query, name)` | Fiber's `Query` |
| request field lookup | `json_field(node, name)`, `json_key_matches(key, name)` | `json.Unmarshal` into a struct |
| request body decompression | `gunzip`, `unzstd`, `is_gzip`, `is_zstd` | `decompressGzipPooled`, `decompressZstdPooled` (internal/api/tle.go:442, 510) |
| names on writes | `is_database_name`, `is_measurement_name` | internal/api/databases.go:1649, lineprotocol.go:63 |
| names on queries, deletes, retention | `validate_identifier`, `validate_header_database` | internal/api/query.go:1085, 1121 |

The two kinds of name check differ on purpose: writes require a letter first and refuse a database over 64 bytes; `validate_identifier` accepts a leading `_` and 128 bytes. Storage keys have a third rule, which belongs to the storage unit.

## Behaviour to know

- **JSON.** `<`, `>`, `&`, U+2028 and U+2029 are escaped. DEL is not. Each invalid UTF-8 byte becomes `\ufffd`. Whole floats have no fraction (`95`). Exponents start below 1e-6 and at 1e21 (`1e-7`, `1e+21`); with `%v` they start below 1e-4 and at 1e6 (`1e-05`, `1e+06`).
- **Map order.** Go sorts map keys and keeps struct order. `encode_sorted` sorts every object, so it does not suit a map that holds structs whose fields are not in alphabetical order: use `JsonWriter`.
- **Field lookup.** Keys match ignoring case, and the last matching key wins. In Go a later `null` leaves a number or string as it was; callers handle that.
- **Request bodies.** Any content type that ends in `json` is JSON. A form body is matched against the Go field names (`TeamID`, not `team_id`), because Arc's structs have no `form` tags; into an `optionalField` it is refused. A null leaves a plain field alone, except a list, clears a pointer field, and is kept apart in an `optionalField`. Go names the first field of a wrong type in body order. A `time.Time` is checked as Go checks it and not kept; Go stops at a wrong one, before it reports a wrong type.
- **gzip.** Any byte after the last member is an error, zero padding included.
- **zstd.** A frame may declare a window up to the output limit, and 32 MB at most. Over the limit, the answer depends on the first frame's window: 413 up to 32 MB, else 400.

## Differences from Go Arc

| Case | Go | Here |
|---|---|---|
| damaged deflate data | `flate: corrupt input before offset N`, or rarely another text | `flate: corrupt input` |
| damaged zstd blocks | several texts (`block too small`, `invalid input: ...`), or the window text for a block larger than its window | `corrupt input` or `unexpected EOF` |
| gzip data cut off inside a stored block that declares more bytes than the limit leaves | 400 | 413 |
| damaged zstd blocks in a body that is also over the limit | 400 or 413, by which it meets first | sometimes the other one |
| a zstd frame that declares its size as 2^64-1 | read as unknown | 400 or 413 |
| multipart and XML request bodies | decoded | 400 `Unprocessable Entity` |
| form value that is not UTF-8 | bytes kept | U+FFFD |
| several wrong form values | names any of them | names the first in field order |
| form key in several spellings (`name=a&Name=b`) | the value of any spelling | that of the spelling whose first use comes last; 400 `Unprocessable Entity` from 65 spellings of all fields |
| form keys for the parts of an `optionalField` (`name.value=a&name.set=1`) | sets the field | 400 `Unprocessable Entity` |
| repeated JSON list with a null in the later one (`{"t":["a"],"t":[null]}`) | `["a"]`, the earlier element, unless the field is an `optionalField` | `[""]` |
| the float32 values ±2^-12 | `0.00024414063` | `0.00024414062`, the same float32 |
| `encode` of NaN or infinity | an error, so a 500 | `null`; `JsonWriter.f64` fails with Go's text |

The conformance suite should compare the first two after cutting ` before offset N`, and only the prefix `failed to decompress zstd: ` for damaged blocks.

Both decompressors check in Go's order, member by member or frame by frame, because the order decides between 400 and 413.

## Later

`%v` and `%T` of decoded MessagePack values come with the msgpack unit's value type.
