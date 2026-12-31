// Writes ../golden_tests.blood from Go Arc's own decoder.
// Copy this file into internal/ingest of the reference checkout as zz_msgpack_golden_test.go, then run:
//
//	GOLDEN_OUT=<this package's folder> go test -tags=duckdb_arrow -run TestWriteMsgpackGolden ./internal/ingest/
package ingest

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Basekick-Labs/msgpack/v6"
)

func goldenLit(b []byte) string {
	var s strings.Builder
	s.WriteString(`b"`)
	for _, c := range b {
		if c >= 0x20 && c < 0x7f && c != '"' && c != '\\' {
			s.WriteByte(c)
		} else {
			fmt.Fprintf(&s, `\x%02x`, c)
		}
	}
	return s.String() + `"`
}

// goldenDump is v with every wire type spelled out.
func goldenDump(w *bytes.Buffer, v interface{}) {
	switch x := v.(type) {
	case map[string]interface{}:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		w.WriteByte('{')
		for _, k := range keys {
			fmt.Fprintf(w, "%q=", k)
			goldenDump(w, x[k])
			w.WriteByte(';')
		}
		w.WriteByte('}')
	case []interface{}:
		w.WriteByte('[')
		for _, e := range x {
			goldenDump(w, e)
			w.WriteByte(';')
		}
		w.WriteByte(']')
	case string:
		fmt.Fprintf(w, "%q", x)
	case []byte:
		fmt.Fprintf(w, "bin %q", string(x))
	case int8, int16, int32, int64, uint8, uint16, uint32, uint64, float32, float64, bool:
		fmt.Fprintf(w, "%T %v", x, x)
	case time.Time:
		fmt.Fprintf(w, "time %d %d", x.Unix(), x.Nanosecond())
	case nil:
		w.WriteString("<nil>")
	default:
		m := reflect.ValueOf(v)
		pairs := make([]string, 0, m.Len())
		for it := m.MapRange(); it.Next(); {
			var p bytes.Buffer
			goldenDump(&p, it.Key().Interface())
			p.WriteByte('=')
			goldenDump(&p, it.Value().Interface())
			pairs = append(pairs, p.String())
		}
		sort.Strings(pairs)
		fmt.Fprintf(w, "%T{%s}", x, strings.Join(pairs, ";"))
	}
}

// goldenValue writes a random value.
func goldenValue(r *rand.Rand, e *msgpack.Encoder, w *bytes.Buffer, depth int) {
	n := 14
	if depth > 3 {
		n = 10
	}
	switch r.Intn(n) {
	case 0:
		e.EncodeNil()
	case 1:
		e.EncodeBool(r.Intn(2) == 0)
	case 2:
		e.EncodeInt(r.Int63()>>uint(r.Intn(63)) - 40)
	case 3:
		e.EncodeInt(-(r.Int63() >> uint(r.Intn(63))))
	case 4:
		e.EncodeUint64(r.Uint64())
	case 5:
		e.EncodeInt16(int16(r.Uint32()))
	case 6:
		e.EncodeFloat32(r.Float32() * 100)
	case 7:
		e.EncodeFloat64(r.NormFloat64() * 1e6)
	case 8:
		b := make([]byte, r.Intn(40))
		r.Read(b)
		e.EncodeString(string(b))
	case 9:
		b := make([]byte, r.Intn(5))
		r.Read(b)
		e.EncodeBytes(b)
	case 10, 11:
		c := r.Intn(18)
		e.EncodeArrayLen(c)
		for i := 0; i < c; i++ {
			goldenValue(r, e, w, depth+1)
		}
	default:
		c := r.Intn(5)
		e.EncodeMapLen(c)
		for i := 0; i < c; i++ {
			e.EncodeString(string(rune('a' + r.Intn(5))))
			goldenValue(r, e, w, depth+1)
		}
	}
}

func decodeText(p []byte) string {
	if _, ok := msgpackValueEnd(p, 0); !ok {
		return "!truncated payload or a declared length past its end"
	}
	var v interface{}
	if err := unmarshalGeneric(p, &v); err != nil {
		return "!" + err.Error()
	}
	var d bytes.Buffer
	goldenDump(&d, v)
	return d.String()
}

// goldenKey writes a random map key, mostly not a string.
func goldenKey(r *rand.Rand, e *msgpack.Encoder, w *bytes.Buffer) {
	limits := []float64{math.Inf(1), math.NaN(), -1, 1 << 63, -(1 << 63), 1 << 64, 1 << 65, math.MaxFloat32, 1e39, 1.5}
	switch r.Intn(13) {
	case 0:
		e.EncodeBool(r.Intn(2) == 0)
	case 1:
		e.EncodeInt(int64(r.Intn(300) - 150))
	case 2:
		e.EncodeInt(r.Int63() >> uint(r.Intn(63)))
	case 3:
		e.EncodeUint8(uint8(r.Uint32()))
	case 4:
		e.EncodeUint64(r.Uint64())
	case 5:
		e.EncodeInt32(int32(r.Uint32()))
	case 6:
		e.EncodeFloat32(float32(r.Intn(100) + 1))
	case 7:
		e.EncodeFloat64(float64(r.Intn(5000) + 1))
	case 8:
		e.EncodeFloat64(limits[r.Intn(len(limits))])
	case 9:
		e.EncodeTime(time.Unix(r.Int63n(1<<35), r.Int63n(2)*r.Int63n(1e9)))
	case 10:
		w.Write([]byte{0xd5, byte(r.Uint32()), 0, 1})
	case 11:
		goldenValue(r, e, w, 4)
	default:
		w.Write([]byte{0xc7, byte(r.Intn(2)), 0x80, 0}[:3])
	}
}

func TestWriteMsgpackGolden(t *testing.T) {
	out := os.Getenv("GOLDEN_OUT")
	if out == "" {
		t.Skip("GOLDEN_OUT is not set")
	}
	r := rand.New(rand.NewSource(1))
	nest := func(n int, tail byte) []byte { return append(bytes.Repeat([]byte{0x91}, n), tail) }
	cases := [][]byte{{}, {0xc1}, {0x05, 0xff}, nest(63, 1), nest(64, 1), nest(65, 1), nest(64, 0x90), nest(64, 0x80),
		{0x81, 0xc4, 1, 'a', 1}, {0x81, 0x90, 1}, {0x81, 0x80, 1}, {0x81, 1, 2}, {0x82, 1, 2, 3, 4}, {0x81, 0xc3, 2}, {0x81, 0xca, 0, 0, 0, 0, 2}, {0x81, 0xcd, 0, 1, 2},
		{0x82, 0xa1, 'a', 1, 0xc4, 1, 'b', 2}, {0x82, 0xa1, 'a', 1, 0xc0, 2}, {0x82, 0xa1, 'a', 1, 5, 2}, {0x82, 0xa1, 'a', 1, 0xa1, 'a', 2}, {0x82, 0xa1, 'a', 1, 0x90, 2},
		{0x82, 1, 1, 0xa1, 'a', 1}, {0x82, 1, 1, 0xc0, 1}, {0x82, 1, 1, 0xca, 0x3f, 0xc0, 0, 0, 1}, {0x82, 0xcc, 1, 1, 0xca, 0x3f, 0xc0, 0, 0, 1}, {0x82, 1, 1, 0xca, 0x3f, 0x80, 0, 0, 1}, {0x82, 0xc3, 1, 1, 1}, {0x82, 0xca, 0, 0, 0, 0, 1, 0xa1, 'a', 1}, {0x82, 0xca, 0, 0, 0, 0, 1, 0xcb, 0x7f, 0xe0, 0, 0, 0, 0, 0, 0, 1}, {0x82, 0xcb, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xc2, 1}, {0x82, 0xcb, 0, 0, 0, 0, 0, 0, 0, 0, 1, 5, 1},
		{0x82, 0, 1, 0xc7, 0, 0x80, 2}, {0x82, 0, 1, 0xca, 0x7f, 0x80, 0, 0, 2}, {0x82, 0, 1, 0xca, 0x7f, 0x7f, 0xff, 0xff, 2}, {0x82, 0xcc, 0, 1, 0xca, 0xbf, 0x80, 0, 0, 2}, {0x82, 0xd6, 0xff, 0, 0, 0, 1, 1, 0xd6, 0xff, 0, 0, 0, 1, 2}, {0x82, 0xd6, 0xff, 0, 0, 0, 1, 1, 0xd6, 0xff, 0, 0, 0, 2, 2}, {0x82, 0xd6, 0xff, 0, 0, 0, 1, 1, 1, 2}, {0x82, 0xd6, 0xff, 0, 0, 0, 1, 1, 0xd4, 5, 0, 2}, {0x82, 5, 1, 0xcd, 1, 5, 2}, {0x82, 0xc2, 1, 0xc0, 2}, {0xd7, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, {0xc7, 0, 0x80}, {0xd8, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		{0xd4, 0x80, 0}, {0xd5, 0x80, 1, 2}, {0xd6, 0x80, 1, 2, 3, 4}, {0xd4, 5, 0}, {0xd4, 0xff, 0}, {0xd6, 0xff, 0, 0, 0, 1}, {0xd7, 0xff, 0, 0, 0, 0, 0, 0, 0, 1}, {0xc7, 12, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, {0xc7, 0, 0xff}, {0xc7, 0, 13}, {0xc7, 5, 0xff, 1, 2, 3, 4, 5}, {0xd8, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, {0x81, 0xa1, 'x', 0xd4, 0x80, 0},
		{0xc6, 0x7f, 0xff, 0xff, 0xff}, {0xdd, 0xff, 0xff, 0xff, 0xff}, {0xdf, 0xff, 0xff, 0xff, 0xff}, {0xdf, 0, 0, 0, 1, 1}, {0xc9, 0xff, 0xff, 0xff, 0xff, 1}, {0xdc, 0, 1, 0x05}, {0xdd, 0, 0, 0, 1, 0xe0}, {0xde, 0, 0}, {0xdf, 0, 0, 0, 1, 0xd9, 1, 'k', 0xd3, 0x80, 0, 0, 0, 0, 0, 0, 0},
		{0xd0, 0x80}, {0xd1, 0x80, 0}, {0xd2, 0x80, 0, 0, 0}, {0xcf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, {0xcb, 0x7f, 0xf8, 0, 0, 0, 0, 0, 1}, {0xcb, 0x7f, 0xf0, 0, 0, 0, 0, 0, 0}, {0xcc, 0xff}, {0xce, 0xff, 0xff, 0xff, 0xff}, {0xda, 0, 1, 'z'}, {0xdb, 0, 0, 0, 1, 'z'}, {0xc5, 0, 1, 'z'}, {0xc6, 0, 0, 0, 1, 'z'}}
	for i := 0; i < 500; i++ {
		var b bytes.Buffer
		goldenValue(r, msgpack.NewEncoder(&b), &b, 0)
		if b.Len() > 400 {
			continue
		}
		p := b.Bytes()
		cases = append(cases, p)
		m := append([]byte{}, p...)
		m[r.Intn(len(m))] = byte(r.Intn(256))
		cases = append(cases, m, p[:r.Intn(len(p)+1)])
	}
	for i := 0; i < 500; i++ {
		// Maps with other keys: often one type for all, so that they are accepted.
		var b bytes.Buffer
		e := msgpack.NewEncoder(&b)
		n := 2 + r.Intn(3)
		e.EncodeMapLen(n)
		seed, same := r.Int63(), r.Intn(2) == 0
		for k := 0; k < n; k++ {
			kr := r
			if same {
				kr = rand.New(rand.NewSource(seed))
			}
			goldenKey(kr, e, &b)
			goldenValue(r, e, &b, 4)
		}
		cases = append(cases, b.Bytes())
	}
	var w bytes.Buffer
	w.WriteString("// Written by golden/golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_msgpack\n\n")
	w.WriteString("/// Payload, end offset, containers, values, and the decoded value or `!` and the error.\npriv fn golden_values() -> Vec<(Vec<u8>, i64, u64, u64, Vec<u8>)> {\n    [\n")
	seen := map[string]bool{}
	for _, p := range cases {
		if seen[string(p)] {
			continue
		}
		seen[string(p)] = true
		if r := decodeText(p); strings.Contains(r, "malformed payload: ") {
			continue // the port has its own text after this prefix: see value_tests.blood
		}
		end, ok := msgpackValueEnd(p, 0)
		shape, _ := MsgpackShape(p)
		if !ok {
			end, shape = -1, PayloadShape{}
		}
		text := decodeText(p)
		fmt.Fprintf(&w, "        (%s, %d, %d, %d, %s),\n", goldenLit(p), end, shape.Containers, shape.Values, goldenLit([]byte(text)))
	}
	w.WriteString("    ]\n}\n")
	if err := os.WriteFile(filepath.Join(out, "golden_tests.blood"), w.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
