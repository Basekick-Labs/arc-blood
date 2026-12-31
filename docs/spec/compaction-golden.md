# Compaction: how the expected candidates were made

`pkg/compaction/golden_data_tests.blood` was printed by Go Arc's own code at `047188b2`. To print it again, in a copy of that repository:

1. In `internal/compaction/hourly.go` and `daily.go`, replace `time.Now()` with `goldenNow` and `time.Since(x)` with `goldenNow.Sub(x)`.
2. Add `internal/compaction/golden_now.go` with `var goldenNow = time.Now()`.
3. Add the test below as `internal/compaction/golden_test.go`.
4. Run `SEED=42 COUNT=150 OUT=random.txt go test -tags=duckdb_arrow ./internal/compaction -run 'TestGolden$'` for `GO_CANDIDATES`, and `OUT=edges.txt go test ... -run 'TestGoldenEdges$'` for `GO_EDGES`. `TestGoldenNames` prints the names used in `golden_tests.blood`.

Beyond the committed cases, 180,000 random listings (seeds 1, 7 and 9) gave the same result in both.

```go
package compaction

import (
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// Prints what Go does with random listings: a header, then one line per candidate or batch.
func TestGolden(t *testing.T) {
	seed, _ := strconv.ParseInt(os.Getenv("SEED"), 10, 64)
	count, _ := strconv.Atoi(os.Getenv("COUNT"))
	r := rand.New(rand.NewSource(seed))
	pick := func(xs ...string) string { return xs[r.Intn(len(xs))] }
	out, _ := os.Create(os.Getenv("OUT"))
	defer out.Close()
	base := time.Date(2026, 3, 1, 12, 30, 0, 0, time.UTC)
	for i := 0; i < count; i++ {
		goldenNow = base.Add(time.Duration(r.Intn(48*3600)) * time.Second).Add(time.Duration(r.Intn(2) * r.Intn(1e9)))
		db := pick("db", "db", "spoke.1/tele")
		m := pick("cpu", "a_b", "x_daily")
		minAge, minFiles, skip, size := r.Intn(30)-2, r.Intn(6)-1, r.Intn(5), pick("0", "1", "2", "3", "4", "30", "501")
		sz, _ := strconv.Atoi(size)
		var keys []string
		days := 1 + r.Intn(3)
		for d := 0; d < days; d++ {
			day := goldenNow.Add(-time.Duration(r.Intn(240)) * time.Hour)
			for f, n := 0, r.Intn(9); f < n; f++ {
				at := day.Add(time.Duration(r.Intn(3*r.Intn(2)+1)) * time.Hour)
				made := at.Add(time.Duration(r.Intn(1+r.Intn(200))) * time.Hour)
				if r.Intn(4) == 0 { made = goldenNow.Add(-time.Duration(minAge)*time.Hour + time.Duration(r.Intn(3)-1)*time.Second) }
				stamp := made.Format("20060102_150405")
				if r.Intn(25) == 0 { stamp = pick("20260229_010101", "20261301_010101", "20260101_250000", "20260101_010101.5", "20260101_0101", "00010101_000000", "2026010é_010101", "20260101_01010é", "20240229_235959", "20260200_000000") }
				nanos := pick("5", "123456789", "b7", "x", "")
				tail := pick("_"+nanos, "_"+nanos, "_"+nanos, "_"+nanos+"_compacted", "_"+nanos+"_b1_compacted", "_compacted", "_"+nanos+"_b2_daily", "_"+nanos+"_b_daily", "_daily", "")
				name := pick(m, m, m, m, "", "z_z") + "_" + stamp + tail
				if r.Intn(15) == 0 { name = pick(m+"_"+made.Format("20060102")+"_daily", "_daily", "readme", "_"+stamp+"_5_b1_daily", "é") }
				if r.Intn(8) == 0 { name += "_rewrite_" + pick("1", "22", "", "1a") }
				if r.Intn(20) == 0 { name += "_rewrite_7" }
				name += pick(".parquet", ".parquet", ".parquet", ".parquet", ".parquet", ".parquet", ".tmp", "")
				dir := at.Format("2006/01/02/15")
				switch r.Intn(12) {
				case 0, 1, 2: dir = at.Format("2006/01/02")
				case 3: dir = at.Format("2006/1/2/") + pick("5", "+5", "24", "-1", "xx", "05/06")
				case 4: if r.Intn(4) == 0 { dir = pick("2025/13/40/01", "2025/0/0", "1969/12/31/23", "-5/01/01/01", "99999/01/01/01", "2025/02/31/00", "2025//01/01", "1970/01/01/00", "2025/12", "1/1/1/1") }
				}
				pre := db + "/" + m + "/"
				if r.Intn(30) == 0 { pre = pick("other/cpu/", db+"/"+m) }
				keys = append(keys, pre+dir+"/"+name)
			}
		}
		goldenCase(out, db, m, minAge, minFiles, skip, sz, keys)
	}
}

func goldenCase(out *os.File, db, m string, minAge, minFiles, skip, sz int, keys []string) {
		fmt.Fprintf(out, "CASE|%d|%s|%s|%d|%d|%d|%d|%s\n", goldenNow.UnixNano(), db, m, minAge, minFiles, skip, sz, strings.Join(keys, " "))
		h := NewHourlyTier(&HourlyTierConfig{MinAgeHours: minAge, MinFiles: minFiles, Enabled: true, Logger: zerolog.Nop()})
		dt := NewDailyTier(&DailyTierConfig{MinAgeHours: minAge, MinFiles: minFiles, SkipFileAgeCheckDays: skip, Enabled: true, Logger: zerolog.Nop()})
		for _, tier := range []Tier{h, dt} {
			cs := tier.FindCandidatesFromListing(db, m, keys)
			sort.Slice(cs, func(a, b int) bool { return cs[a].PartitionPath < cs[b].PartitionPath })
			for _, c := range cs {
				for _, b := range SplitCandidateIntoBatches(c, sz) {
					fmt.Fprintf(out, "%s|%s|%d|%t|%d/%d|%d|%t|%s\n", b.Tier, b.PartitionPath, b.PartitionTime.Unix(), b.Settled, b.BatchNumber, b.TotalBatches, minFilesFor(b, tier), singleFileJob(b, b.Files), strings.Join(b.Files, " "))
				}
			}
		}
}

// Times and names exactly on a limit.
func TestGoldenEdges(t *testing.T) {
	out, _ := os.Create(os.Getenv("OUT"))
	defer out.Close()
	now := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	for _, ns := range []int64{-1, 0, 1} {
		goldenNow = now.Add(time.Duration(ns))
		// The hour starts exactly at the cutoff.
		goldenCase(out, "db", "cpu", 2, 2, 3, 30, []string{"db/cpu/2026/03/09/22/cpu_20260309_120000_1.parquet", "db/cpu/2026/03/09/22/cpu_20260309_120000_2.parquet"})
		// The day is exactly skip days old and has a daily file.
		goldenCase(out, "db", "cpu", 2, 1, 3, 30, []string{"db/cpu/2026/03/07/05/cpu_20260307_120000_1.parquet", "db/cpu/2026/03/07/cpu_20260307_120000_2_daily.parquet"})
		// The newest file is exactly at the cutoff.
		goldenCase(out, "db", "cpu", 2, 2, 3, 30, []string{"db/cpu/2026/03/09/05/cpu_20260309_220000_1.parquet", "db/cpu/2026/03/09/05/cpu_20260309_120000_2.parquet"})
	}
	goldenNow = now
	k := "db/cpu/2026/03/01/05/cpu_20260301_060000_1"
	goldenCase(out, "db", "cpu", 1, 3, 3, 30, []string{k + "_compacted_rewrite_1_rewrite_2.parquet", k + ".parquet", k + "_x.parquet"})
	for _, name := range []string{"20260309_233000.5", "20260309_233000,25", "20260309_233000.", "20260309_233000.x", "20260309_233000;5"} {
		f := "db/cpu/2026/03/09/05/cpu_" + name + "_1"
		goldenCase(out, "db", "cpu", 1, 2, 3, 30, []string{f + ".parquet", f + "_rewrite_1.parquet"})
	}
	// Every setting at 0, so the defaults apply, around each default.
	many := func(dir, stamp string, n int) (keys []string) {
		for i := 0; i < n; i++ {
			keys = append(keys, fmt.Sprintf("db/cpu/%s/cpu_%s_%d.parquet", dir, stamp, i))
		}
		return keys
	}
	for _, n := range []int{9, 10, 11, 12, 13, 31, 32} {
		goldenCase(out, "db", "cpu", 0, 0, 0, 0, many("2026/03/08/05", "20260308_060000", n))
	}
	for _, stamp := range []string{"20260309_000000", "20260309_000001", "20260309_010000"} {
		goldenCase(out, "db", "cpu", 0, 0, 0, 0, many("2026/03/08/05", stamp, 12))
	}
	for _, ns := range []int64{0, 1} {
		goldenNow = now.Add(time.Duration(ns))
		goldenCase(out, "db", "cpu", 0, 0, 0, 0, append(many("2026/03/03/05", "20260303_060000", 12), "db/cpu/2026/03/03/cpu_20260304_060000_1_daily.parquet"))
	}
	// A path that ends like an hour of a far year.
	goldenCase(out, "db", "cpu", 1, 1, 3, 30, []string{"db/cpu/2026/02/01/99999/01/01/05/cpu_20260201_060000_1.parquet"})
}

func TestGoldenNames(t *testing.T) {
	for _, l := range []int{1, 60, 90} {
		p := "spoke.1/" + strings.Repeat("d", l) + "/" + strings.Repeat("m", l) + "/2026/03/01/05"
		id := fmt.Sprintf("%s_%s_%d_b%d", sanitizeDBForName("spoke.1/"+strings.Repeat("d", l)), strings.ReplaceAll(p, "/", "_"), int64(1798691754382226000), 3)
		fmt.Println(boundJobID(id))
	}
	fmt.Println(CompactionOutputName("a_b", "hourly", 1, time.Unix(0, 1798691754382226000)))
	fmt.Println(CompactionOutputName("a_b", "daily", 12, time.Unix(0, 1798691754382226001)))
}
```

## Manifests

The expected values in `manifest_tests.blood` come from this test in the same package, run with `-run 'TestGoldenManifest$' -v`.

```go
package compaction

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestGoldenManifest(t *testing.T) {
	m := Manifest{OutputPath: "db/cpu/2026/11/11/a&b_<1>.parquet", OutputSize: 667, InputFiles: []string{"db/cpu/2026/11/11/05/x.parquet", "db/cpu/2026/11/11/06/é\"\\.parquet"}, Database: "db", Measurement: "cpu", PartitionPath: "db/cpu/2026/11/11", PartitionTime: time.Unix(1794355200, 0).UTC(), Tier: "daily", Status: ManifestStatusPending, CreatedAt: time.Unix(1798691594, 840481000).UTC(), JobID: "j1"}
	b, _ := json.MarshalIndent(m, "", "  ")
	fmt.Printf("ENC\n%s\nEND\n", b)
	for _, body := range []string{
		``, ` `, `{`, `{}`, `null`, `[]`, `"x"`, `1`, `{} x`, `{}{}`, ` {"job_id":"a"} `,
		`{"output_path":1}`, `{"output_path":null}`, `{"OUTPUT_PATH":"a"}`, `{"output_path":"a","Output_Path":"b"}`,
		`{"output_size":1.0}`, `{"output_size":1e3}`, `{"output_size":-5}`, `{"output_size":"5"}`, `{"output_size":9223372036854775807}`, `{"output_size":9223372036854775808}`, `{"output_size":-0}`, `{"output_size":05}`,
		`{"input_files":null}`, `{"input_files":[]}`, `{"input_files":["a",null]}`, `{"input_files":["a",1]}`, `{"input_files":"a"}`, `{"input_files":{}}`,
		`{"status":1}`, `{"status":"other"}`, `{"extra":{"a":[1]}}`,
		`{"created_at":"2026-12-31T04:33:14.840481Z"}`, `{"created_at":"2026-12-31T04:33:14+02:00"}`, `{"created_at":"2026-12-31"}`, `{"created_at":""}`, `{"created_at":null}`, `{"created_at":5}`, `{"created_at":"2026-12-31 04:33:14Z"}`, `{"created_at":"2026-12-31t04:33:14z"}`, `{"partition_time":"x"}`, `{"partition_time":"0001-01-01T00:00:00Z"}`, `{"partition_time":"2026-12-31T04:33:14,5Z"}`,
		`{"output_path":"\ud800"}`, `{"output_path":"a\u0000b"}`, `{"job_id":"a","job_id":null}`, "{\"job_id\":\"a\tb\"}", "{\"job_id\":\"\xff\"}",
	} {
		var g Manifest
		err := json.Unmarshal([]byte(body), &g)
		res := "refused"
		if err == nil {
			res = fmt.Sprintf("%q %d %q %q", g.OutputPath, g.OutputSize, strings.Join(g.InputFiles, ","), g.JobID)
		}
		fmt.Printf("DEC %q => %s\n", body, res)
	}
	mm := &ManifestManager{}
	for _, id := range []string{"", "j1", strings.Repeat("a", 245), strings.Repeat("a", 246)} {
		p := mm.GenerateManifestPath("daily", "s/db", "", id)
		q, err := quarantinePathFor(p)
		fmt.Printf("KEY %d %s %s %v %q\n", len(id), p, q, err, manifestPathDatabase(p))
	}
}
```
