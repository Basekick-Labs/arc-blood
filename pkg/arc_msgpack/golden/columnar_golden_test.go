// Writes ../columnar_golden_tests.blood: columnar items through Go Arc's generic decoder and column typing.
// Copy it next to golden_test.go's copy (see there), and run TestWriteColumnarGolden the same way.
package ingest

import (
	"bytes"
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

func columnarText(p []byte) string {
	var v interface{}
	if err := unmarshalGeneric(p, &v); err != nil {
		return ""
	}
	m, ok := v.(map[string]interface{})
	if !ok {
		return ""
	}
	if _, ok := m["columns"].(map[string]interface{}); !ok {
		return "not columnar"
	}
	d := NewMessagePackDecoder(zerolog.Nop())
	before := time.Now().UnixMicro()
	got, err := d.decodeMapPayload(m, nil, &itemDrops{})
	if err != nil {
		return "!" + err.Error()
	}
	rec, ok := got.(*models.ColumnarRecord)
	if !ok {
		return ""
	}
	b := &ArrowBuffer{}
	batch, rows, err := b.convertColumnsToTyped(rec.Measurement, rec.Columns)
	if err != nil {
		return "!" + fmt.Errorf("%w: measurement %q: %v", ErrUnstorableColumnValue, rec.Measurement, err).Error()
	}
	names := make([]string, 0, len(batch.Data))
	for n := range batch.Data {
		names = append(names, n)
	}
	sort.Strings(names)
	tags := map[string]bool{}
	for _, t := range rec.TagColumns {
		tags[t] = true
	}
	var w strings.Builder
	fmt.Fprintf(&w, "%q %d", rec.Measurement, rows)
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
				add(i, fmt.Sprintf("%q", x))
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

func TestWriteColumnarGolden(t *testing.T) {
	out := os.Getenv("GOLDEN_OUT")
	if out == "" {
		t.Skip("GOLDEN_OUT is not set")
	}
	type M = map[string]interface{}
	type L = []interface{}
	r := rand.New(rand.NewSource(2))
	const T = int64(1700000000000000)
	item := func(cols M) M {
		if _, ok := cols["time"]; !ok {
			n := 1
			for _, c := range cols {
				if l, ok := c.(L); ok {
					n = len(l)
				}
			}
			times := L{}
			for i := 0; i < n; i++ {
				times = append(times, T+int64(i))
			}
			cols["time"] = times
		}
		return M{"m": "cpu", "columns": cols}
	}
	items := []interface{}{
		item(M{"v": L{1}}), item(M{"v": L{1, nil, -3}}), item(M{"v": L{nil, nil}}), item(M{"v": L{nil, "a"}}), item(M{"v": L{"a", nil, "b\xff\xc3("}}), item(M{"v": L{[]byte{0, 255}, nil, []byte{}}}), item(M{"v": L{true, nil, false}}),
		item(M{"v": L{float32(1.5), 2, uint64(math.MaxUint64), nil, int8(-1), 1e300}}), item(M{"v": L{1, 2.9, -2.9, float32(3.5), nil}}), item(M{"v": L{uint64(math.MaxInt64)}}), item(M{"v": L{uint64(math.MaxInt64) + 1}}), item(M{"v": L{1, 9223372036854775807.0}}), item(M{"v": L{1, -9223372036854775808.0}}), item(M{"v": L{1, math.NaN()}}), item(M{"v": L{1, math.Inf(-1)}}), item(M{"v": L{1.5, math.NaN(), math.Inf(1)}}),
		item(M{"v": L{1, "a"}}), item(M{"v": L{1.5, "a"}}), item(M{"v": L{"a", 1}}), item(M{"v": L{"a", []byte("b")}}), item(M{"v": L{[]byte("a"), "b"}}), item(M{"v": L{true, 1}}), item(M{"v": L{1, true}}), item(M{"v": L{L{1}}}), item(M{"v": L{M{"a": 1}}}), item(M{"v": L{time.Unix(1, 0)}}), item(M{"v": L{1, L{}}}), item(M{"it's": L{1, "a"}}),
		item(M{"v": L{1}, "x": 5, "y": M{}}), item(M{"v": L{1}, "_h": L{2}, "": L{3}}), item(M{"v": L{1, 2}, "time": L{T}}), item(M{"v": L{}}), item(M{"v": L{}, "time": L{}}), item(M{"time": L{T, T}}),
		M{"m": "a", "columns": M{"v": L{1, 2}}}, M{"m": "a", "columns": M{"v": L{1, 2}, "time": 5}}, M{"m": "a", "columns": M{"v": L{1}, "time": L{}}}, M{"m": "a", "columns": M{"v": L{"x"}, "Time": L{1}}},
		M{"m": "a", "columns": M{}}, M{"m": "a", "columns": M{"v": 1}}, M{"columns": M{"v": L{1}}}, M{"m": nil, "columns": M{"v": L{1}}}, M{"m": 1.5, "columns": M{"v": L{1}}}, M{"m": L{}, "columns": M{"v": L{1}}}, M{"m": 7, "columns": M{"v": L{1}}}, M{"m": -7, "columns": M{"v": L{1}}}, M{"m": uint64(math.MaxUint64), "columns": M{"v": L{1}}}, M{"m": "\"q\"\xff", "columns": M{"v": L{1, "a"}}},
		M{"m": "a", "tag_keys": L{"h", 5, "zz", "time"}, "columns": M{"v": L{1}, "h": L{"x"}}}, M{"m": "a", "tag_keys": "h", "columns": M{"h": L{"x"}}},
	}
	for _, ts := range []L{{9999999999, 1}, {10000000000, T}, {9999999999999, 1}, {10000000000000, 1}, {9999999999999999, 1}, {10000000000000000, 1999, -1999}, {T * 1000, T}, {-5}, {0}, {1.9, -1.9}, {float32(1.5)}, {uint64(math.MaxUint64)}, {T, math.MaxInt64}, {1, math.MaxInt64}, {"now"}, {T, "x"}, {T, nil}, {nil, T}, {T, true}, {T, []byte("a")}, {M{}}} {
		vs := L{}
		for range ts {
			vs = append(vs, 1)
		}
		items = append(items, item(M{"time": ts, "v": vs}))
	}
	pick := []func() interface{}{
		func() interface{} { return r.Int63() >> uint(r.Intn(63)) }, func() interface{} { return -r.Intn(1000) }, func() interface{} { return math.Trunc(r.NormFloat64()*1e4) / 8 }, func() interface{} { return float32(r.Intn(99)) / 4 },
		func() interface{} { return string([]byte{byte(r.Intn(256)), 'z'}) }, func() interface{} { return r.Intn(2) == 0 }, func() interface{} { return []byte{byte(r.Intn(256))} }, func() interface{} { return nil },
	}
	for i := 0; i < 300; i++ {
		// One column at a time may be bad, so that the answer does not depend on Go's map order.
		n, bad, cols := 1+r.Intn(5), r.Intn(6), M{}
		for c := 0; c < 1+r.Intn(4); c++ {
			first, col := r.Intn(len(pick)), L{}
			for k := 0; k < n; k++ {
				f := first
				if r.Intn(5) == 0 {
					f = 7
				} else if c == bad && r.Intn(2) == 0 {
					f = r.Intn(len(pick))
				}
				col = append(col, pick[f]())
			}
			cols[string(rune('a'+c))] = col
		}
		items = append(items, item(cols))
	}
	var w bytes.Buffer
	w.WriteString("// Written by golden/columnar_golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_msgpack\n\n/// An item, and what Go makes of it: the measurement, rows and columns, or `!` and the error.\npriv fn golden_columnar() -> Vec<(Vec<u8>, Vec<u8>)> {\n    [\n")
	write := func(p []byte) {
		if s := columnarText(p); s != "" {
			fmt.Fprintf(&w, "        (%s, %s),\n", goldenLit(p), goldenLit([]byte(s)))
		}
	}
	for _, it := range items {
		var b bytes.Buffer
		e := msgpack.NewEncoder(&b)
		e.SetSortMapKeys(true)
		if err := e.Encode(it); err != nil {
			t.Fatal(err)
		}
		write(b.Bytes())
	}
	// Repeated keys: the last value counts.
	write([]byte("\x83\xa1m\xa1a\xa7columns\x81\xa1v\x91\x01\xa7columns\x81\xa1w\x91\x02"))
	write([]byte("\x82\xa1m\xa1a\xa7columns\x82\xa1v\x91\x01\xa1v\x91\x02"))
	write([]byte("\x82\xa1m\xa1a\xa7columns\x83\xa1v\x91\x01\xa1w\x91\x03\xa1v\x05"))
	write([]byte("\x83\xa1m\xa1a\xa7columns\x81\xa1v\x91\x01\xa7columns\x05"))
	w.WriteString("    ]\n}\n")
	if err := os.WriteFile(filepath.Join(out, "columnar_golden_tests.blood"), w.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
