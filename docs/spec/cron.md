# cron

`pkg/cron` parses cron expressions and finds the next fire time as Go Arc does. Go Arc uses `github.com/robfig/cron/v3` v3.0.1 with `NewParser(Minute | Hour | Dom | Month | Dow)` for compaction, retention and reconciliation. The tiering scheduler uses robfig's standard parser in UTC, which also takes descriptors (`@daily`); that parser is not ported.

## Rules that differ from other crons

- Five fields. No seconds, no descriptors, and Sunday is 0 only.
- When neither day field has `*` or `?`, a day matches if either field does. A step above 1 removes that mark, so `0 3 */2 * mon` runs on odd days **and** on Mondays.
- `N/step` runs from `N` to the end of the range. A step may be larger than the range: `*/90` is `0`.
- Empty list items are skipped, so `,` is accepted and never fires.
- `?` is the same as `*` in every field.
- `TZ=Zone ` or `CRON_TZ=Zone ` sets the zone. An empty name is UTC, and `Local` is the server's zone.
- The search stops after five years, so `0 0 30 2 *` parses and never fires.
- Error texts are robfig's, because startup errors and logs show them.

Around daylight-saving changes the search follows robfig step by step. A local time that does not exist is skipped that day; one that occurs twice can fire twice.

## API

- `load(expr, local)` parses, and reads a named zone from the system.
- `parse(expr, local) { name => ... }` is the same without file access.
- `Schedule.next(after, local) -> Option<Fire>`: `Fire` has the Unix seconds and the offset of the server's zone at that moment. `.None` means it never fires; Go returns the zero time.
- `local_zone()` is the server's zone: `TZ`, else `/etc/localtime`, else UTC.

## Differences from Go Arc

| Difference | Reason |
|---|---|
| `TZ=UTC` with nothing after it is refused. Go slices out of range and crashes. | A crash is not worth copying. |
| Zones are read from `/usr/share/zoneinfo` only. Go also tries `ZONEINFO`, three other system folders and its own installation. | Blood's `time` package reads that folder. Linux distributions and macOS use it. |
| Zone files with leap seconds (`right/...`) are refused. | Blood's `time` package does not read them. |
| `,` returns "never" at once. Go searches five years of minutes first. | Same result. |

## Tests

`pkg/cron/robfig_tests.blood` holds robfig's own results: 30 expressions, 8 zones and 9 start times, and 33 refused expressions. This program printed them (`zone|start|expression|result`); the test file has them grouped.

```go
// Prints robfig/cron v3.0.1 results: zone|after|expr|unix offset, "never", or an error.
package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

func main() {
	p := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	exprs := []string{"5 * * * *", "0 3 * * *", "*/15 2-4 * jan mon", "0 3 ? * *", "0 0 30 2 *", "0 3 */2 * mon", "0 3 13 * fri", "0 3 1 * *", "0 0 29 2 *", "*/90 * * * *", "30 2 * * *", "0 0 * * *", "59 23 31 12 *", "0 3 * * SUN,sat", "7/20 1,13 * * 1-5", ", * * * *", "* , * * *", "* * , , *", "+5 0 * * *", "TZ=UTC 0 3 * * *", "CRON_TZ=Asia/Tokyo 0 3 * * *", "TZ= 0 3 * * *", "TZ=Local 0 3 * * *", "30 1 * * *", "* * * * *", "0 0 1 */3 *", "0 12 ?/1 * 3", "0 12 */1 * 3", "*-3 * * * *", "15,45 2 8-14 3,11 0"}
	zones := []string{"UTC", "America/New_York", "America/Costa_Rica", "America/Sao_Paulo", "Australia/Lord_Howe", "Europe/Dublin", "Asia/Kathmandu", "Africa/Cairo"}
	afters := []string{"2026-12-31T04:33:52.5Z", "2027-03-14T06:59:59Z", "2027-11-07T05:30:00Z", "2018-11-03T23:00:00Z", "2027-04-03T14:29:59.999999999Z", "2045-03-12T06:00:00Z", "1969-12-31T23:59:59.25Z", "2096-02-29T00:00:00Z", "2027-04-29T21:59:00Z"}
	for _, z := range zones {
		loc, err := time.LoadLocation(z)
		if err != nil { panic(err) }
		time.Local = loc
		for _, a := range afters {
			t, _ := time.Parse(time.RFC3339Nano, a)
			for _, e := range exprs {
				s, err := p.Parse(e)
				if err != nil { panic(e + err.Error()) }
				n := s.Next(t.In(loc))
				if n.IsZero() { fmt.Printf("%s|%d|%s|never\n", z, t.UnixNano(), e); continue }
				_, off := n.Zone()
				fmt.Printf("%s|%d|%s|%d %d\n", z, t.UnixNano(), e, n.Unix(), off)
			}
		}
	}
	for _, e := range []string{"", " ", "bad", "@every 5m", "@daily", "TZ=UTC @daily", "0 3 * * 7", "5-60 * * * *", "a b c d e", "* * 0 * *", "* * * 13 *", "1-2-3 * * * *", "1/2/3 * * * *", "9-3 * * * *", "*/0 * * * *", "*/-5 * * * *", "-5 * * * *", "70/5 * * * *", "99999999999999999999 * * * *", "*/9223372036854775808 * * * *", "TZ=Nope/Zone 0 3 * * *", "TZ=../etc 0 3 * * *", "TZ=/etc/x 0 3 * * *", "0 3 * * * *", "\"q * * * *", "a\\b * * * *", "é * * * *", "* * * jan-foo *", "* * * * mon-", "1.5 * * * *", "*/ * * * *", "0\u00a03\u00a0*\u00a0*", "*/-0 * * * x"} {
		_, err := p.Parse(e)
		if err == nil { panic("no error: " + e) }
		fmt.Printf("ERR|%s|%s\n", e, strings.ReplaceAll(err.Error(), "\n", "\\n"))
	}
}
```
