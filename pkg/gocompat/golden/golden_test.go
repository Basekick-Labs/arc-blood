// Writes the expected values in ../golden_tests.blood and ../printable.blood from Go Arc itself.
// Copy this file into internal/api of the reference checkout as zz_golden_test.go, then run:
//
//	GOLDEN_OUT=<this package's folder> go test -tags=duckdb_arrow -run TestWriteGolden ./internal/api/
package api

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/basekick-labs/arc/internal/colname"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

// lit is b as a Blood byte literal.
func lit(b []byte) string {
	var s strings.Builder
	s.WriteString(`b"`)
	for _, c := range b {
		switch {
		case c == '"' || c == '\\':
			s.WriteByte('\\')
			s.WriteByte(c)
		case c >= 0x20 && c < 0x7f:
			s.WriteByte(c)
		default:
			fmt.Fprintf(&s, `\x%02x`, c)
		}
	}
	s.WriteString(`"`)
	return s.String()
}

func goldenJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func TestWriteGolden(t *testing.T) {
	out := os.Getenv("GOLDEN_OUT")
	if out == "" {
		t.Skip("GOLDEN_OUT is not set")
	}
	var w bytes.Buffer
	w.WriteString("// Written by golden/golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace gocompat\n")
	section := func(name, typ string, rows []string) {
		fmt.Fprintf(&w, "\npriv fn %s() -> Vec<%s> {\n    [\n", name, typ)
		for _, r := range rows {
			fmt.Fprintf(&w, "        %s,\n", r)
		}
		w.WriteString("    ]\n}\n")
	}

	r := rand.New(rand.NewSource(1))
	f64s := []float64{0, math.Copysign(0, -1), 1, -1, 95, 0.1, 1.5, 100, 123456, 1234567, 999999, 1e5, 1e6, 1e15, 1e16, 1e17, 1e20, 123456789012345680000, 1e21, 1.5e21, 1e22, 1e100, 1e-3, 1e-4, 1.5e-4, 1e-5, 1e-6, 1.5e-6, 9.99e-7, 1e-7, 1e-9, 1e-10, 1.5e-10, math.MaxFloat64, math.SmallestNonzeroFloat64, 2.2250738585072014e-308, math.Pi, 1 << 53, 1<<63 - 1, 0.30000000000000004}
	for i := 0; i < 120; i++ {
		f := math.Float64frombits(r.Uint64())
		if i%2 == 0 {
			f = (r.Float64() - 0.5) * math.Pow(10, float64(r.Intn(50)-25))
		}
		if !math.IsNaN(f) && !math.IsInf(f, 0) {
			f64s = append(f64s, f)
		}
	}
	var rows []string
	for _, f := range f64s {
		rows = append(rows, fmt.Sprintf("(0x%x, %s, %s, %s)", math.Float64bits(f), lit(goldenJSON(f)), lit([]byte(fmt.Sprintf("%v", f))), lit(strconv.AppendFloat(nil, f, 'f', -1, 64))))
	}
	section("golden_f64", "(u64, Vec<u8>, Vec<u8>, Vec<u8>)", rows)

	rows = nil
	f32s := []float32{0, float32(math.Copysign(0, -1)), 1, 0.1, 1.5, 16777216, 1e6, 1e20, 1e21, 1e-4, 1e-5, 1e-6, 1e-7, math.MaxFloat32, math.SmallestNonzeroFloat32, math.Pi}
	for i := 0; i < 60; i++ {
		f := math.Float32frombits(r.Uint32())
		if !math.IsNaN(float64(f)) && !math.IsInf(float64(f), 0) {
			f32s = append(f32s, f)
		}
	}
	for _, f := range f32s {
		rows = append(rows, fmt.Sprintf("(0x%x, %s, %s)", math.Float32bits(f), lit(goldenJSON(f)), lit([]byte(fmt.Sprintf("%v", f)))))
	}
	section("golden_f32", "(u32, Vec<u8>, Vec<u8>)", rows)

	long := strings.Repeat("a", 255) + "é" + "tail"
	texts := []string{"", "plain", "<a href='x'>&\"q\"\\", "\b\f\n\r\t\a\v\x00\x01\x1f\x7f", "\u2028\u2029", "é ñ 日本 😀", "a\xffb", "\xc3", "\xe2\x82", "\xed\xa0\x80", "\xf0\x9f\x98", "\ufffd", "\u0085\u00a0\u00ad\u200b\ufeff\ue000", "\U000e0001\U0010ffff", "`$x ${y}`", long, strings.Repeat("é", 200), strings.Repeat("\xff", 300), strings.Repeat("a", 256), strings.Repeat("a", 257)}
	for i := 0; i < 60; i++ {
		b := make([]byte, r.Intn(12))
		for j := range b {
			b[j] = byte(r.Intn(256))
		}
		texts = append(texts, string(b))
	}
	rows = nil
	for _, s := range texts {
		rows = append(rows, fmt.Sprintf("(%s, %s, %s, %s)", lit([]byte(s)), lit(goldenJSON(s)), lit([]byte(strconv.Quote(s))), lit([]byte(colname.Quote(s)))))
	}
	section("golden_text", "(Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>)", rows)

	rows = nil
	names := []string{"", "a", "A9_-", "9a", "_a", "-a", "a.b", "a/b", "a b", "é", "aé", "a\n", "a\x00", strings.Repeat("a", 64), strings.Repeat("a", 65), strings.Repeat("a", 128), strings.Repeat("a", 129), "a__STR_", "__IDENT_0", "x__FROM_MASK_1", "a__str_"}
	for _, n := range names {
		text := func(err error) string {
			if err == nil {
				return `b""`
			}
			return lit([]byte(err.Error()))
		}
		rows = append(rows, fmt.Sprintf("(%s, %t, %t, %s, %s)", lit([]byte(n)), isValidDatabaseName(n), isValidMeasurementName(n), text(validateIdentifier(n)), text(validateHeaderDatabase(n))))
	}
	section("golden_names", "(Vec<u8>, bool, bool, Vec<u8>, Vec<u8>)", rows)

	rows = nil
	for _, n := range []int64{-1, 0, 1, 1023, 1024, 1025, 1280, 1536, 1792, 1 << 20, 1<<20 + 1, 5 << 19, 1<<30 - 1, 1 << 30, 3 << 29, 1<<30 + 1, 100 << 30, math.MaxInt64} {
		rows = append(rows, fmt.Sprintf("(%d, %s)", n, lit([]byte(formatBytes(n)))))
	}
	section("golden_sizes", "(i64, Vec<u8>)", rows)

	rows = nil
	durations := []int64{0, 1, -1, 999, 1000, 1500, -1500, 999999, 1000000, 2000000, 1050000, 999999999, 1000000000, 1000000001, 59999999999, 60000000000, 61050000000, 3600000000000, 3723500000000, -3723500000000, math.MaxInt64, math.MinInt64, math.MinInt64 + 1}
	for i := 0; i < 40; i++ {
		durations = append(durations, (r.Int63()>>uint(r.Intn(62)))*int64(1-2*(i%2)))
	}
	for _, d := range durations {
		v := strconv.FormatInt(d, 10)
		if d == math.MinInt64 {
			v = "std.i64.MIN"
		}
		rows = append(rows, fmt.Sprintf("(%s, %s)", v, lit([]byte(time.Duration(d).String()))))
	}
	section("golden_durations", "(i64, Vec<u8>)", rows)

	rows = nil
	times := []int64{0, 1, -1, -1000000000, -1500000000, 1700000000123456789, 1700000000120000000, 1700000000000000000, 951782400000000000, -2208988800000000000, math.MaxInt64, math.MinInt64 + 1}
	for _, n := range times {
		u := time.Unix(0, n).UTC()
		rows = append(rows, fmt.Sprintf("(%d, %s, %s)", n, lit([]byte(u.Format(time.RFC3339))), lit([]byte(u.Format(time.RFC3339Nano)))))
	}
	section("golden_times", "(i64, Vec<u8>, Vec<u8>)", rows)

	// Which keys encoding/json accepts for a field named "sk_field".
	rows = nil
	for _, k := range []string{"sk_field", "SK_FIELD", "Sk_Field", "ſK_field", "s\u212a_field", "sk-field", "sk_fiel", "sk_fields", "", "ßk_field", "sk_f\u0131eld", "sk_f\u0130eld"} {
		var v struct {
			F int `json:"sk_field"`
		}
		if err := json.Unmarshal([]byte("{"+string(goldenJSON(k))+":1}"), &v); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, fmt.Sprintf("(%s, %t)", lit([]byte(k)), v.F == 1))
	}
	section("golden_keys", "(Vec<u8>, bool)", rows)

	rows = nil
	for _, s := range []string{`{}`, `[]`, `1`, `"a{[,:"`, `{"a":{},"b":[],"c":[1,"x,y",{"d":null}],"e\\":"\\\""}`, `[[],[[1]],{"a":[true,false]}]`} {
		var b bytes.Buffer
		if err := json.Indent(&b, []byte(s), "", "  "); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, fmt.Sprintf("(%s, %s)", lit([]byte(s)), lit(b.Bytes())))
	}
	section("golden_indent", "(Vec<u8>, Vec<u8>)", rows)

	const limit = 4096
	gz := func(parts ...string) []byte {
		var b bytes.Buffer
		for _, p := range parts {
			g := gzip.NewWriter(&b)
			g.Write([]byte(p))
			g.Close()
		}
		return b.Bytes()
	}
	cat := func(a []byte, b ...byte) []byte { return append(append([]byte{}, a...), b...) }
	set := func(a []byte, i int, v byte) []byte {
		b := cat(a)
		if i < 0 {
			i += len(b)
		}
		b[i] = v
		return b
	}
	text := strings.Repeat("arc gocompat ", 20)
	g := gz(text)
	named := func() []byte {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		w.Name, w.Comment, w.Extra = "name", "comment", []byte("xx")
		w.Write([]byte(text))
		w.Close()
		return b.Bytes()
	}()
	gzCases := [][]byte{g, gz("a", "", "bc"), gz(""), gz("", ""), named, gz(strings.Repeat("x", limit)), gz(strings.Repeat("x", limit+1)), gz(strings.Repeat("x", limit), "y"), gz(strings.Repeat("x", 100000)),
		g[:2], g[:9], g[:10], g[:len(g)-9], g[:len(g)-8], g[:len(g)-1], set(g, 2, 7), set(g, 3, 0xe0), set(g, 3, 2), set(g, 10, 7), set(g, -8, g[len(g)-8]+1), set(g, -1, 9), named[:14],
		cat(g, 0), cat(g, make([]byte, 9)...), cat(g, make([]byte, 10)...), cat(g, make([]byte, 600)...), cat(g, 'x'), cat(g, []byte("123456789")...), cat(g, []byte("1234567890")...), cat(g, 0x1f, 0x8b), cat(g, g[:10]...), cat(gz("a", "b"), 0), cat(gz("a", "b"), make([]byte, 10)...), cat(gz(""), 0, 0, 0, 0), cat(gz(""), make([]byte, 12)...), cat(gz(strings.Repeat("x", limit+2)), 'z'), set(g, 20, g[20]^0xff), set(g, 3, 1), set(g, 9, 255), set(set(g, 3, 1), -8, 0)}
	// Zeros between members, faults in a later member, long names, and faults just past the limit.
	gzNamed := func(n int) []byte {
		return cat(append(cat(set(g, 3, 8)[:10], bytes.Repeat([]byte{'n'}, n)...), 0), g[10:]...)
	}
	over := gz(strings.Repeat("x", limit+1))
	gzCases = append(gzCases, []byte{}, cat(gz("a"), append(make([]byte, 4), gz("abc")...)...), cat(gz(""), append(make([]byte, 4), gz("abc")...)...), cat(gz("a"), append(append(make([]byte, 4), gz("abc")...), 0, 0, 0)...),
		cat(gz("a"), set(g, 2, 7)...), cat(gz("a"), set(g, 3, 0xe0)...), cat(gz("a"), set(g, 3, 2)...), cat(gz("a"), g[:len(g)-1]...), []byte{0x1f, 0x8b, 8, 0x80, 0x10, 0},
		gzNamed(511), gzNamed(512), gzNamed(600), set(over, -8, over[len(over)-8]^1), set(over, -1, 9), over[:len(over)-1], cat(over, 'z'),
		cat(over, set(gz(""), -8, 1)...), cat(over, g...), cat(over, set(g, 2, 7)...), cat(over, g[:12]...), cat(gz(strings.Repeat("x", limit)), set(gz(""), -8, 1)...))
	rows = nil
	row := func(in, got []byte, err error) string {
		msg, large := "", false
		if err != nil {
			msg, large, got = err.Error(), isBodyTooLarge(err), nil
		}
		crc := fmt.Sprintf("0x%x", crc32.ChecksumIEEE(got))
		return fmt.Sprintf("(%s, %d, %s, %s, %t)", lit(in), len(got), crc, lit([]byte(msg)), large)
	}
	for _, c := range gzCases {
		got, err := decompressGzipPooled(c, limit)
		rows = append(rows, row(c, got, err))
	}
	section("golden_gzip", "(Vec<u8>, u64, u32, Vec<u8>, bool)", rows)

	zs := func(s string, opts ...zstd.EOption) []byte {
		e, err := zstd.NewWriter(nil, opts...)
		if err != nil {
			panic(err)
		}
		return e.EncodeAll([]byte(s), nil)
	}
	stream := func(s string, opts ...zstd.EOption) []byte {
		var b bytes.Buffer
		e, err := zstd.NewWriter(&b, opts...)
		if err != nil {
			panic(err)
		}
		for i := 0; i < len(s); i += 100 { // no declared size
			e.Write([]byte(s[i:min(i+100, len(s))]))
			e.Flush()
		}
		e.Close()
		return b.Bytes()
	}
	unhex := func(s string) []byte {
		b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
		if err != nil {
			panic(err)
		}
		return b
	}
	z := zs(text)
	small := zstd.WithWindowSize(1024)
	skip := unhex("502a4d18 03000000 010203")
	rawFrame := func(desc string) []byte { return unhex("28b52ffd 00 " + desc + " 010000") } // window byte, then an empty last raw block
	zCases := [][]byte{z, zs(""), cat(z, zs("second")...), cat(skip, z...), cat(z, skip...), stream(text, small), stream(strings.Repeat("ab", limit/2), small), stream(strings.Repeat("ab", limit/2+1), small),
		zs(strings.Repeat("x", limit)), zs(strings.Repeat("x", limit+1)), zs(strings.Repeat("x", 100000)), zs(strings.Repeat("x", 100000), zstd.WithSingleSegment(true)), stream(strings.Repeat("x", 100000)),
		cat(zs(strings.Repeat("x", limit)), zs("y")...), z[:4], z[:5], z[:len(z)-5], z[:len(z)-1], set(z, -1, z[len(z)-1]+1), cat(z, 'x'), cat(z, 0), cat(z, 0, 0, 0, 0), cat(z, 1, 2, 3, 4, 5, 6, 7, 8), cat(z, 0x28, 0xb5, 0x2f, 0xfd),
		rawFrame("00"), rawFrame("10"), rawFrame("18"), rawFrame("50"), rawFrame("78"), rawFrame("79"), rawFrame("80"), rawFrame("ff"), cat(z, rawFrame("50")...), cat(z, rawFrame("80")...), cat(rawFrame("50"), rawFrame("80")...),
		unhex("28b52ffd 08 00 010000"), unhex("28b52ffd 00 00 070000"), unhex("28b52ffd 01 00 05 010000"), unhex("28b52ffd 00 00 0500 00"), set(z, len(z)/2, z[len(z)/2]^0xff)}
	// A window and a declared size that are both over a limit.
	zCases = append(zCases, unhex("28b52ffd 80 50 a0860100 010000"), unhex("28b52ffd 80 80 00000005 010000"), unhex("28b52ffd 80 50 00000005 010000"), unhex("28b52ffd 80 00 a0860100 010000"), cat(skip, rawFrame("50")...))
	// The order of checks: an output over the limit before a bad later frame, cut-off and unknown-dictionary headers, a checksum fault before a later window.
	zCases = append(zCases, []byte{}, cat(stream(strings.Repeat("ab", limit), small), rawFrame("80")...), unhex("28b52ffd 45 0075 00a9"), unhex("28b52ffd 44 23"), unhex("28b52ffd 02 80 00"), cat(set(z, -1, z[len(z)-1]+1), rawFrame("80")...),
		cat(unhex("502a4d18 08000000 0808080808080808"), unhex("28b52ffd 00 00 070000")...), skip[:6], skip[:9], cat(z, skip[:9]...))
	zCases = append(zCases, zs(strings.Repeat("x", 40<<20), zstd.WithSingleSegment(true)), zs(strings.Repeat("x", 65<<20), zstd.WithSingleSegment(true)))
	for _, size := range []int{limit, 64 << 20} {
		rows = nil
		for _, c := range zCases {
			got, err := decompressZstdPooled(c, size)
			rows = append(rows, row(c, got, err))
		}
		section(fmt.Sprintf("golden_zstd_%d", size), "(Vec<u8>, u64, u32, Vec<u8>, bool)", rows)
	}

	if err := os.WriteFile(filepath.Join(out, "golden_tests.blood"), w.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	// Ranges of code points from U+0080 up that strconv.IsPrint accepts.
	var p bytes.Buffer
	n := 0
	var body bytes.Buffer
	for c, start := rune(0x80), rune(-1); c <= unicode.MaxRune+1; c++ {
		printable := c <= unicode.MaxRune && strconv.IsPrint(c)
		if printable && start < 0 {
			start = c
		}
		if !printable && start >= 0 {
			if n%4 == 0 {
				body.WriteString("\n   ")
			}
			fmt.Fprintf(&body, " 0x%x, 0x%x,", start, c)
			n++
			start = -1
		}
	}
	fmt.Fprintf(&p, "// Written by golden/golden_test.go from Go's strconv.IsPrint. Do not edit.\nnamespace gocompat\n\n/// Printable code points from U+0080 up: the start of a range, then the first code point after it.\npriv const PRINTABLE: [u32; %d] = [%s\n]\n", n*2, body.String())
	if err := os.WriteFile(filepath.Join(out, "printable.blood"), p.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
