// Writes ../request_golden_tests.blood: whole requests through Go Arc's decoder, name filter and row conversion.
// Copy it next to golden_test.go's copy (see there), and run TestWriteRequestGolden the same way.
package ingest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/basekick-labs/arc/pkg/models"
	"github.com/rs/zerolog"
)

func batchText(measurement string, batch *TypedColumnBatch, rows int, tagNames []string, before int64) string {
	names := make([]string, 0, len(batch.Data))
	for n := range batch.Data {
		names = append(names, n)
	}
	sort.Strings(names)
	tags := map[string]bool{}
	for _, t := range tagNames {
		tags[t] = true
	}
	var w strings.Builder
	fmt.Fprintf(&w, "%q %d", measurement, rows)
	for _, n := range names {
		kind, vals := "", []string{}
		add := func(i int, s string) {
			if valid, has := batch.Validity[n]; has && !valid[i] {
				s = "null"
			}
			vals = append(vals, s)
		}
		switch arr := batch.Data[n].(type) {
		case []int64:
			kind = "int"
			for i, x := range arr {
				if n == "time" && x >= before && x < before+60_000_000 {
					add(i, "now")
				} else {
					add(i, fmt.Sprint(x))
				}
			}
		case []float64:
			kind = "float"
			for i, x := range arr {
				add(i, fmt.Sprint(x))
			}
		case []string:
			kind = "str"
			for i, x := range arr {
				clean, _ := SanitizeUTF8(x)
				add(i, fmt.Sprintf("%q", clean))
			}
		case []bool:
			kind = "bool"
			for i, x := range arr {
				add(i, fmt.Sprint(x))
			}
		case [][]byte:
			kind = "bin"
			for i, x := range arr {
				add(i, fmt.Sprintf("%q", x))
			}
		}
		if tags[n] && n != "time" {
			kind += " tag"
		}
		fmt.Fprintf(&w, "; %q %s [%s]", n, kind, strings.Join(vals, " "))
	}
	return w.String()
}

// requestText is what Go makes of a request, a line for each batch or drop, with or without its typed decoders.
func requestText(p []byte, known KnownColumns, typed bool) string {
	d := NewMessagePackDecoder(zerolog.Nop())
	d.SetTypedDecodeEnabled(typed)
	before := time.Now().UnixMicro()
	records, count, drops, err := d.DecodeWithDropsKnown(p, known)
	if errors.Is(err, ErrLPCellBudget) {
		return "sparse"
	}
	if err != nil {
		return "!" + err.Error()
	}
	var lines []string
	line := func(kind string, d LPDrop) {
		lines = append(lines, fmt.Sprintf("%s %d %q %q %q", kind, d.Points, d.Measurement, d.Column, d.Reason))
	}
	for _, d := range drops {
		line("drop", d)
		count -= d.Points
	}
	records, nameDrops, removed := FilterRecordNames(records, known)
	for _, d := range nameDrops {
		line("drop", d)
	}
	lines = append(lines, fmt.Sprintf("records %d", count-removed))
	b := &ArrowBuffer{}
	convert := func(r *models.ColumnarRecord) {
		batch, rows, err := b.convertColumnsToTyped(r.Measurement, r.Columns)
		if err != nil {
			lines = append(lines, "refused "+fmt.Errorf("%w: measurement %q: %v", ErrUnstorableColumnValue, r.Measurement, err).Error())
			return
		}
		lines = append(lines, batchText(r.Measurement, batch, rows, r.TagColumns, before))
	}
	rows := map[string][]*models.Record{}
	var all []*models.Record
	for _, r := range records.([]interface{}) {
		switch r := r.(type) {
		case *models.ColumnarRecord:
			convert(r)
		case *TypedColumnarRecord:
			tags := r.Batch.TagColumns
			lines = append(lines, batchText(r.Measurement, r.Batch, r.NumRecords, tags, before))
		case *models.Record:
			rows[r.Measurement] = append(rows[r.Measurement], r)
			all = append(all, r)
		}
	}
	if err := CheckDenseCells(all); errors.Is(err, ErrLPCellBudget) {
		return "sparse"
	}
	names := make([]string, 0, len(rows))
	for m := range rows {
		names = append(names, m)
	}
	sort.Strings(names)
	for _, m := range names {
		c, dropped := b.rowsToColumnar(m, rows[m])
		for _, d := range dropped {
			line("row", d)
		}
		if len(c.Columns["time"]) > 0 {
			convert(c)
		}
	}
	return strings.Join(lines, "\n")
}

func TestWriteRequestGolden(t *testing.T) {
	out := os.Getenv("GOLDEN_OUT")
	if out == "" {
		t.Skip("GOLDEN_OUT is not set")
	}
	time.Local = time.UTC // the port prints timestamps in UTC
	type M = map[string]interface{}
	type L = []interface{}
	const T = int64(1700000000000000)
	row := func(more M) M {
		r := M{"m": "cpu", "t": T, "h": "a", "fields": M{"v": 1}}
		for k, v := range more {
			if v == "-" {
				delete(r, k)
			} else {
				r[k] = v
			}
		}
		return r
	}
	columnar := M{"m": "cpu", "columns": M{"time": L{T, T}, "v": L{1, 2}}}
	long := strings.Repeat("é", 150)
	bad := M{"m": "cpu", "columns": M{}}
	requests := []interface{}{
		nil, 5, "x", true, L{}, M{}, row(nil), L{row(nil), row(M{"t": T + 1})}, M{"batch": L{}}, M{"batch": L{row(nil), columnar}}, M{"batch": 5}, M{"batch": 5, "m": "cpu", "fields": M{"v": 1}, "t": 1},
		L{1, nil, "a", L{}, row(nil)}, L{1, 2}, L{bad, bad, row(nil)}, L{M{"m": "x"}, M{"m": 5}, M{"m": 1.5}, M{}, M{"m": nil}}, L{M{"batch": L{row(nil), 5, M{"batch": L{bad, columnar}}}}, columnar},
		L{M{"m": "x", "columns": M{"v": L{1}, long: L{1, 2}}}}, L{M{"m": "x\xff", "columns": M{"time": L{"q"}}}},
		row(M{"t": nil}), row(M{"t": "-"}), row(M{"t": "x"}), row(M{"t": 0}), row(M{"t": -5}), row(M{"t": int64(-62135596800)}), row(M{"t": int64(-62135596801)}), row(M{"t": 1.9}), row(M{"t": float32(2.5)}), row(M{"t": uint64(math.MaxUint64)}), row(M{"t": int64(math.MaxInt64)}), row(M{"t": int64(math.MinInt64)}), row(M{"t": 9999999999}), row(M{"t": 10000000000}), row(M{"t": 9999999999999}), row(M{"t": 10000000000000}), row(M{"t": T * 1000}), row(M{"t": L{}}),
		row(M{"h": nil}), row(M{"h": "-"}), row(M{"h": ""}), row(M{"h": 5}), row(M{"h": -5}), row(M{"h": uint64(math.MaxUint64)}), row(M{"h": 1.5}), row(M{"h": L{}}), row(M{"h": "b\xff"}),
		row(M{"h": "-", "tags": M{"host": "own", "z": "1"}}), row(M{"h": "x", "tags": M{"host": "own"}}), row(M{"h": "", "tags": M{"host": "own"}}), row(M{"h": 1.5, "tags": M{"host": "own"}}), row(M{"h": "-", "tags": M{"host": ""}}), row(M{"h": "-", "tags": 5}), row(M{"h": "-", "tags": M{"a": "1", "z": "2"}}),
		row(M{"fields": "-"}), row(M{"fields": 5}), row(M{"fields": nil, "f": nil}), row(M{"fields": "-", "f": L{1, "a", nil, 1.5, true}}), row(M{"fields": "-", "f": L{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}}), row(M{"fields": "-", "f": 5}), row(M{"f": L{9}}), row(M{"fields": M{}}), row(M{"fields": M{"a": nil}}), row(M{"fields": M{"s": "a\xffb", "b": []byte("a\xff"), "n": nil, "f": float32(1.5), "t": false}}), row(M{"fields": M{"l": L{1}}}), row(M{"fields": M{"l": time.Unix(1, 0)}}), row(M{"columns": 5}), row(M{"columns": L{}}),
		row(M{"tags": M{"v": "x"}}), row(M{"tags": M{"v": "x", "v_value": "y"}}), row(M{"tags": M{"time": "x"}}), row(M{"fields": M{"time": 5}}), row(M{"tags": M{"Time": "x"}}), row(M{"fields": M{"TIME": 5}}), row(M{"fields": M{"A": 1, "a": 2}}), row(M{"fields": M{"HOST": 1}}), row(M{"fields": M{"a\x00": 1}}), row(M{"fields": M{"a\xff": 1}}), row(M{"fields": M{"": 1, "_x": 2}}), row(M{"fields": M{"H": 1}}), row(M{"m": "k", "fields": M{"H": 1}}), row(M{"m": "k", "h": "", "fields": M{"h": 1}}),
		L{row(M{"fields": M{"x": 1}}), row(M{"tags": M{"x": "1"}}), row(M{"fields": M{"x": 1, "x_value": 2}}), row(M{"fields": M{"x_value": 2}})},
		L{row(M{"fields": M{"x": 1}}), row(M{"fields": M{"x": "s"}})}, L{row(M{"fields": M{"x": 1.5}}), row(M{"fields": M{"x": 2}})}, L{row(M{"fields": M{"x": nil}}), row(M{"fields": M{"x": "s"}})}, L{row(M{"m": "b"}), row(M{"m": "a", "fields": M{"x": 1}}), row(M{"m": "a", "fields": M{"x": "s"}}), row(M{"m": "c", "fields": M{"time": 1}})},
		L{row(M{"fields": M{"a": 1}}), row(M{"fields": M{"A": 1}}), row(M{"m": "o", "fields": M{"A": 1}}), row(M{"fields": M{"A": 1}})}, L{columnar, row(M{"fields": M{"V": 1}}), M{"m": "cpu", "columns": M{"time": L{T, T}, "V": L{1, 2}}}},
		row(M{"m": 5}), row(M{"m": 1.5}), row(M{"m": "-"}), row(M{"m": "a\x00b"}),
	}
	for _, v := range []interface{}{5, -5, uint64(math.MaxUint64), 1.5, float32(0.1), 1e21, 1e20, 1e-5, math.NaN(), math.Inf(1), true, nil, []byte("a\xff"), []byte{}, L{}, L{1, "b", nil, L{2.5}}, M{}, M{"k": 1, "a": L{nil}}, map[int64]interface{}{3: 1, -1: "x", 2: 2}, map[float64]interface{}{1.5: 1, -2: 2}, map[bool]interface{}{true: 1, false: 2}, "a\xffb", L{"\xc3"}, M{"\xff": "\xfe"}, time.Unix(1700000000, 500000000), time.Unix(-1, 1), time.Unix(-62135596801, 0), time.Unix(-99999999999, 0), time.Unix(253402300800, 0), time.Unix(951782400, 0)} {
		requests = append(requests, row(M{"tags": M{"g": v}}))
	}
	r := rand.New(rand.NewSource(3))
	names := []string{"a", "b", "c", "A", "a_value", "b_value", "time", "host"}
	for i := 0; i < 250; i++ {
		var list L
		for k := 0; k < 1+r.Intn(5); k++ {
			fields, tags := M{}, M{}
			// At most one renamed column can clash, because Go names a random one.
			for j := 0; j < r.Intn(3); j++ {
				fields[names[r.Intn(len(names))]] = []interface{}{r.Intn(9), nil, r.Intn(9)}[r.Intn(3)]
			}
			if r.Intn(2) == 0 {
				tags[names[r.Intn(len(names))]] = "g"
			}
			list = append(list, row(M{"m": []string{"p", "q"}[r.Intn(2)], "t": T + int64(k), "fields": fields, "tags": tags}))
		}
		requests = append(requests, list)
	}
	for i := 0; i < 250; i++ {
		var list L
		for k := 0; k < 1+r.Intn(5); k++ {
			fields, tags := M{}, M{}
			for j := 0; j < r.Intn(4); j++ {
				fields[names[r.Intn(len(names))]] = []interface{}{r.Intn(9), nil, "s", 1.5, 2e19, true, uint64(math.MaxUint64)}[r.Intn(7)]
			}
			for j := 0; j < r.Intn(3); j++ {
				tags[names[r.Intn(len(names))]] = "g"
			}
			list = append(list, row(M{"m": []string{"k", "q"}[r.Intn(2)], "t": T + int64(k), "fields": fields, "tags": tags}))
		}
		if r.Intn(4) == 0 {
			requests = append(requests, M{"batch": list, "note": L{1, M{"a": 1.5}}})
		} else {
			requests = append(requests, list)
		}
	}
	deep := interface{}(1)
	for i := 0; i < 34; i++ {
		if i > 29 {
			requests = append(requests, L{row(M{"x": deep}), row(M{"fields": M{"v": "s"}})}, M{"x": deep, "batch": L{row(nil), row(M{"fields": M{"v": "s"}})}})
		}
		deep = L{deep}
	}
	misfit := func(more M) { requests = append(requests, L{row(more), row(M{"fields": M{"v": "s"}})}) }
	for _, more := range []M{{"x": map[int64]interface{}{1: 1}}, {"x": time.Unix(1, 0)}, {"x": []byte("b")}, {"x": float32(1)}, {"columns": L{}}, {"batch": 5}, {"f": nil}, {"t": 0}, {"t": nil}, {"t": uint64(math.MaxUint64)}, {"h": nil}, {"h": 1.5}, {"tags": nil}, {"tags": M{"g": 1}}, {"fields": M{"v": float32(1)}}, {"fields": M{"v": 1, "b": []byte("b")}}} {
		misfit(more)
	}
	wide := M{}
	for i := 0; i < 20; i++ {
		wide[fmt.Sprint("k", i)] = i
	}
	misfit(M{"fields": wide})
	var w bytes.Buffer
	w.WriteString("// Written by golden/request_golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_msgpack\n\n/// A request, what Go's generic decoder makes of it (empty where that depends on the order of a Go map), and\n/// what Go makes of it. A line for each drop and batch, or `!` and the error.\npriv fn golden_requests() -> Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> {\n    [\n")
	known := func(m string) map[string]string {
		if m == "k" {
			return map[string]string{"h": "h", "host": "HOST"}
		}
		return nil
	}
	write := func(p []byte) {
		settled := func(typed bool) string {
			want := requestText(p, known, typed)
			for i := 0; i < 20; i++ {
				if again := requestText(p, known, typed); again != want {
					return ""
				}
			}
			return want
		}
		fmt.Fprintf(&w, "        (%s, %s, %s),\n", goldenLit(p), goldenLit([]byte(settled(false))), goldenLit([]byte(settled(true))))
	}
	for _, it := range requests {
		var b bytes.Buffer
		e := msgpack.NewEncoder(&b)
		e.SetSortMapKeys(true)
		if err := e.Encode(it); err != nil {
			t.Fatal(err)
		}
		write(b.Bytes())
	}
	write([]byte("\x85\xa1m\xa1a\xa1t\x05\xa1h\xa1x\xa6fields\x82\xa1v\x01\xa1v\x02\xa4tags\x82\xa1g\x01\xa1g\xa1z"))
	write([]byte("\x84\xa1m\xa1a\xa1t\x05\xa6fields\x81\xa1v\x01\xa6fields\x05"))
	// Tag values that are timestamps at the ends of the range, and near year 0 of Go's calendar.
	for _, sec := range []uint64{1 << 63, 1<<63 + 1, 1<<63 + 86399, 1<<63 + 172800, 1<<63 - 1, math.MaxUint64, 0, 1<<63 + 292277022400, uint64(math.MaxInt64) - 62135596800, uint64(math.MaxInt64) - 62135596799} {
		var b bytes.Buffer
		b.WriteString("\x84\xa1m\xa1a\xa1t\x05\xa6fields\x81\xa1v\x01\xa4tags\x81\xa1g\xc7\x0c\xff\x3b\x9a\xc9\xff")
		_ = binary.Write(&b, binary.BigEndian, sec)
		write(b.Bytes())
	}
	// A string map with a nil key: not for the typed decoder. The second row does not fit.
	write([]byte("\x92\x85\xa1m\xa1a\xa1t\x05\xa1h\xa1x\xa6fields\x81\xa1v\x01\xc0\x01\x84\xa1m\xa1a\xa1t\x05\xa1h\xa1x\xa6fields\x81\xa1v\xa1s"))
	// The same rows with one byte after them, and without it.
	rows := "\x92\x84\xa1m\xa1a\xa1t\x05\xa1h\xa1x\xa6fields\x81\xa1v\x01\x84\xa1m\xa1a\xa1t\x05\xa1h\xa1x\xa6fields\x81\xa1v\xa1s"
	write([]byte(rows + "\x01"))
	write([]byte(rows))
	write([]byte("\x81\xa5batch" + rows))
	write([]byte("\x82\xa5batch" + rows + "\xa5batch" + rows))
	write([]byte("\x83\xa1m\xa1a\xa5batch\x91\x01\xa5batch\x05"))
	write([]byte("\x84\xa1m\xa1a\xa1t\x05\xa6fields\x81\xa1v\x01\xa4tags\x81\xa1g\x83\xa1k\x01\xa1k\x02\xa1b\x03"))
	w.WriteString("    ]\n}\n")
	if err := os.WriteFile(filepath.Join(out, "request_golden_tests.blood"), w.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
