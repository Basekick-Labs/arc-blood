// Writes replay_golden_tests.blood: what Go Arc makes of entries of its write-ahead log.
// Copy to internal/ingest of Go Arc 047188b2 and run with REPLAY_GOLDEN=<file> go test -run TestReplayGolden .
package ingest

import (
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/wal"
	"github.com/rs/zerolog"
	"github.com/vmihailenco/msgpack/v5"
)

// The steps of writeColumnarDirectWithHashes up to the typed batch.
func goldenBatch(db, m string, cols map[string][]interface{}, tags []string) (string, error) {
	n := -1
	for _, c := range cols {
		if n == -1 {
			n = len(c)
		} else if len(c) != n {
			return "", fmt.Errorf("ragged")
		}
	}
	if n <= 0 {
		return "", fmt.Errorf("empty")
	}
	if _, ok := cols["time"]; !ok {
		t := make([]interface{}, n)
		for i := range t {
			t[i] = int64(4_000_000_000_000_000)
		}
		cols["time"] = t
	}
	if err := normalizeTimestampColumns(cols); err != nil {
		return "", err
	}
	sanitizeColumnarStrings(cols)
	dropped := dropUnstorableColumns(cols)
	b := &ArrowBuffer{logger: zerolog.Nop()}
	batch, _, _, err := b.convertColumnsToTypedReplay(m, cols)
	if err != nil {
		return "", err
	}
	isTag := map[string]bool{}
	for _, t := range tags {
		isTag[t] = true
	}
	var names []string
	for k := range batch.Data {
		names = append(names, k)
	}
	sort.Strings(names)
	var o strings.Builder
	fmt.Fprintf(&o, "%x %x %d d%d", db, m, n, len(dropped))
	for _, k := range names {
		fmt.Fprintf(&o, ";%x", k)
		if isTag[k] && k != "time" {
			o.WriteString("t")
		}
		v := batch.Validity[k]
		cell := func(i int, s string) {
			if v != nil && !v[i] {
				s = "-"
			}
			o.WriteString(" " + s)
		}
		switch a := batch.Data[k].(type) {
		case []int64:
			o.WriteString(" i")
			for i, x := range a {
				cell(i, fmt.Sprint(x))
			}
		case []float64:
			o.WriteString(" f")
			for i, x := range a {
				if x != x {
					cell(i, "nan")
				} else {
					cell(i, fmt.Sprintf("%x", math.Float64bits(x)))
				}
			}
		case []string:
			o.WriteString(" s")
			for i, x := range a {
				cell(i, "x"+hex.EncodeToString([]byte(x)))
			}
		case [][]byte:
			o.WriteString(" y")
			for i, x := range a {
				cell(i, "x"+hex.EncodeToString(x))
			}
		case []bool:
			o.WriteString(" b")
			for i, x := range a {
				cell(i, fmt.Sprint(x))
			}
		default:
			fmt.Fprintf(&o, " ?%T", a)
		}
	}
	return o.String(), nil
}

func goldenMissing(n int, stored [][2]int) (out [][2]int, err error) {
	next := 0
	for _, r := range stored {
		if r[1] > n {
			return nil, fmt.Errorf("beyond")
		}
		if next < r[0] {
			out = append(out, [2]int{next, r[0]})
		}
		next = r[1]
	}
	if next < n {
		out = append(out, [2]int{next, n})
	}
	return out, nil
}

func goldenReplay(p []byte, mode int) string {
	var stored [][2]int
	size := 0
	switch mode {
	case 1:
		size = 2
	case 2:
		stored = [][2]int{{0, 1}}
	case 3:
		size, stored = 1, [][2]int{{1, 2}}
	}
	e := wal.DecodeLogical(p)
	if e.DecodeErr != nil {
		return "skip"
	}
	var parts []string
	if c := e.ColumnarData; c != nil {
		if stored == nil {
			s, err := goldenBatch("", c.Measurement, c.Columns, c.TagColumns)
			if err != nil {
				return "skip"
			}
			return s
		}
		n, rect := len(c.Columns["time"]), true
		for _, col := range c.Columns {
			rect = rect && len(col) == n
		}
		if !rect {
			return "skip"
		}
		miss, err := goldenMissing(n, stored)
		if err != nil {
			return "stop"
		}
		for _, r := range miss {
			part := map[string][]interface{}{}
			for k, v := range c.Columns {
				part[k] = append([]interface{}(nil), v[r[0]:r[1]]...)
			}
			s, err := goldenBatch("", c.Measurement, part, c.TagColumns)
			if err != nil {
				return "skip"
			}
			parts = append(parts, s)
		}
		return strings.Join(parts, "|")
	}
	miss, err := goldenMissing(len(e.Records), stored)
	if err != nil {
		return "stop"
	}
	if len(miss) == 0 {
		return ""
	}
	if _, _, err := ValidateWALRows(e.Records); err != nil {
		return "stop"
	}
	for _, r := range miss {
		for a := r[0]; a < r[1]; {
			b := r[1]
			if size > 0 && size < b-a {
				b = a + size
			}
			db, m, cols, err := WALRowsToColumns(e.Records[a:b])
			if err != nil {
				return "stop"
			}
			s, err := goldenBatch(db, m, cols, nil)
			if err != nil {
				return "stop"
			}
			parts = append(parts, s)
			a = b
		}
	}
	return strings.Join(parts, "|")
}

type M = map[string]interface{}

func TestReplayGolden(t *testing.T) {
	path := os.Getenv("REPLAY_GOLDEN")
	if path == "" {
		t.Skip()
	}
	us := int64(1700000000000000)
	row := func(kv ...interface{}) M {
		r := M{"_database": "db", "_measurement": "cpu", "time": us}
		for i := 0; i < len(kv); i += 2 {
			if kv[i+1] == "DEL" {
				delete(r, kv[i].(string))
			} else {
				r[kv[i].(string)] = kv[i+1]
			}
		}
		return r
	}
	col := func(kv ...interface{}) M {
		c := M{"time": []interface{}{us, us + 1, us + 2}, "v": []interface{}{1, 2, 3}}
		r := M{"m": "cpu", "columns": c}
		for i := 0; i < len(kv); i += 2 {
			k := kv[i].(string)
			if strings.HasPrefix(k, ".") {
				r[k[1:]] = kv[i+1]
			} else if kv[i+1] == "DEL" {
				delete(c, k)
			} else {
				c[k] = kv[i+1]
			}
		}
		return r
	}
	l := func(v ...interface{}) []interface{} { return v }
	entries := []interface{}{
		l(row("v", 1), row("v", 2, "w", "x"), row("w", nil, "v", nil)),
		l(row("v", 1), row("v", 2.5), row("v", 3)),
		l(row("v", 1.5), row("v", 2), row("v", nil)),
		l(row("v", 1), row("v", "x")),
		l(row("v", 1), row("v", "x"), row("v", 2)),
		l(row("time", 5), row("time", us), row("time", 6)),
		l(row("time", us/1000), row("time", us/1000+1)),
		l(row("time", us*1000), row("time", us*1000+1999)),
		l(row("time", 5.9), row("time", 6)),
		l(row("time", "DEL", "v", 1), row("time", "DEL", "v", 2)),
		l(row("v", 1), row("time", "DEL", "v", 2)),
		l(row("time", "now")), l(row("time", nil)),
		l(row("Time", 1, "v", 2)), l(row("a\xff", 1, "v", 2)), l(row("n\x00l", 1)), l(row("V", 1, "v", 2)),
		l(row("s", "a\xffb", "b", []byte{0, 255}, "t", true, "", 1)),
		l(row("m", 1, "measurement", "x", "database", "y")),
		l(row("_measurement", "DEL", "measurement", "old", "m", "other", "database", "y")),
		l(row("_measurement", "DEL", "_database", "DEL", "m", "old", "database", "y", "v", 1)),
		l(row("_measurement", "", "measurement", "", "m", "old", "v", 1)),
		l(row("_measurement", 5, "v", 1)), l(row("_measurement", "DEL", "v", 1)),
		l(row("v", 1), row("_measurement", "mem")), l(row("v", 1), row("_database", "other")),
		l(row("_database", "DEL"), row("_database", "default")), l(row("_database", "DEL"), row("_database", "x")),
		l(row("time", "DEL")), l(row("v", l(1))), l(row("v", M{"a": 1})),
		l(row("v", uint64(1)<<63)), l(row("v", 1.5), row("v", uint64(1)<<63)),
		l(nil), l(row(), nil), l(1), l(row(), 1), l(), nil, 1, "x", M{},
		col(), col("v", l(1, nil, 2.5)), col("v", l(nil, nil, 1)), col("v", l(nil, nil, nil)), col("v", l(1, "x", 2)), col("v", l(1, 2, "x")),
		col("time", l(5, us, us+1)), col("time", l(us, "x", us)), col("time", "DEL"), col("time", l(us, us)), col("v", l(1)),
		col("w", 1), col("v", 1), col("time", 7), col("Time", l(1, 2, 3)), col("a\xff", l(1, 2, 3)), col("V", l("a", "b\xff", nil)),
		col(".tag_keys", l("v", 1, "zz")), col(".tag_keys", "v"), col(".tag_keys", l("time", "v")), col(".m", 7), col(".m", uint64(1)<<63), col(".m", 1.5), col(".m", nil),
		col(".columns", M{}), col(".columns", nil), col(".columns", l()), col(".columns", M{"v": l()}), col(".columns", M{"v": 1}),
		M{"m": "cpu"}, M{"columns": M{"v": l(1)}}, l(col()), M{"batch": l(col())},
	}
	var o strings.Builder
	o.WriteString("// Written by golden/replay_golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_msgpack\n\n")
	o.WriteString("/// An entry, and what becomes of it: whole, in batches of two rows, with row 0 stored, and with row 1\n/// stored in batches of one row.\n")
	o.WriteString("priv fn golden_replays() -> Vec<(Vec<u8>, [str; 4])> {\n    [\n")
	for _, e := range entries {
		var buf strings.Builder
		enc := msgpack.NewEncoder(&buf)
		enc.SetSortMapKeys(true)
		if err := enc.Encode(e); err != nil {
			t.Fatal(err)
		}
		o.WriteString("        (b\"")
		for _, c := range []byte(buf.String()) {
			fmt.Fprintf(&o, "\\x%02x", c)
		}
		o.WriteString("\".to_vec(), [")
		for mode := 0; mode < 4; mode++ {
			if mode > 0 {
				o.WriteString(", ")
			}
			fmt.Fprintf(&o, "%q", goldenReplay([]byte(buf.String()), mode))
		}
		o.WriteString("]),\n")
	}
	o.WriteString("    ]\n}\n")
	if err := os.WriteFile(path, []byte(o.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
