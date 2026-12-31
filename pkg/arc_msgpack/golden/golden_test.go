// Writes ../golden_tests.blood from Go Arc's own decoder.
// Copy this file into internal/ingest of the reference checkout as zz_msgpack_golden_test.go, then run:
//
//	GOLDEN_OUT=<this package's folder> go test -tags=duckdb_arrow -run TestWriteMsgpackGolden ./internal/ingest/
package ingest

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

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

// goldenDump is v with every wire type spelled out. Only the type of a map without string keys.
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
	default:
		fmt.Fprintf(w, "%T", x)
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
	var w bytes.Buffer
	w.WriteString("// Written by golden/golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_msgpack\n\n")
	w.WriteString("/// Payload, end offset, containers, values, and the decoded value or `!` and the error.\npriv fn golden_values() -> Vec<(Vec<u8>, i64, u64, u64, Vec<u8>)> {\n    [\n")
	seen := map[string]bool{}
	for _, p := range cases {
		if seen[string(p)] {
			continue
		}
		seen[string(p)] = true
		end, ok := msgpackValueEnd(p, 0)
		shape, _ := MsgpackShape(p)
		if !ok {
			end, shape = -1, PayloadShape{}
		}
		var d bytes.Buffer
		if !ok {
			d.WriteString("!truncated payload or a declared length past its end")
		} else {
			var v interface{}
			if err := unmarshalGeneric(p, &v); err != nil {
				fmt.Fprintf(&d, "!%v", err)
			} else {
				goldenDump(&d, v)
			}
		}
		fmt.Fprintf(&w, "        (%s, %d, %d, %d, %s),\n", goldenLit(p), end, shape.Containers, shape.Values, goldenLit(d.Bytes()))
	}
	w.WriteString("    ]\n}\n")
	if err := os.WriteFile(filepath.Join(out, "golden_tests.blood"), w.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
