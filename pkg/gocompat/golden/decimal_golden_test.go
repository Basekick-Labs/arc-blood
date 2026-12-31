// Writes the expected values in ../decimal_golden_tests.blood from Go Arc itself.
// Copy this file into internal/ingest of the reference checkout as zz_decimal_golden_test.go, then run:
//
//	GOLDEN_OUT=<this package's folder> go test -tags=duckdb_arrow -run TestWriteDecimalGolden ./internal/ingest/
//
// DECIMAL_ROWS sets how many random rows of each kind are written (60), DECIMAL_SEED the seed.
package ingest

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

func decimalAnswer(n decimal128.Num, err error, scale int32) string {
	switch {
	case isNonFiniteDecimal(err):
		return "no number|" + err.Error()
	case err != nil:
		return "refused|" + err.Error()
	}
	return fmt.Sprintf("%d %d|%s", n.HighBits(), n.LowBits(), n.ToString(scale))
}

func TestWriteDecimalGolden(t *testing.T) {
	out := os.Getenv("GOLDEN_OUT")
	if out == "" {
		t.Skip("GOLDEN_OUT is not set")
	}
	count := func(name string, def int) int {
		if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
			return v
		}
		return def
	}
	rows := count("DECIMAL_ROWS", 60)
	r := rand.New(rand.NewSource(int64(count("DECIMAL_SEED", 1))))
	var w bytes.Buffer
	line := func(kind, value string, p, s int32, answer string) {
		// The value as hexadecimal bytes, so that any text fits on a line.
		fmt.Fprintf(&w, "%s|%x|%d|%d|%s\n", kind, value, p, s, answer)
	}
	text := func(v string, p, s int32) {
		n, err := DecimalFromString(v, p, s)
		line("text", v, p, s, decimalAnswer(n, err, s))
	}
	float := func(f float64, p, s int32) {
		n, err := DecimalFromFloat(f, p, s)
		line("float", strconv.FormatUint(math.Float64bits(f), 10), p, s, decimalAnswer(n, err, s))
	}
	whole := func(v string, p, s int32) {
		n, err := decimal128.FromString(v, p, s)
		line("whole", v, p, s, decimalAnswer(n, err, s))
	}
	scale := func(n decimal128.Num, from, to int32) {
		// Go Arc checks first that a larger scale has room (decimalColumnToTyped).
		if to > from && !n.FitsInPrecision(38-(to-from)) {
			line("scale", fmt.Sprintf("%d %d", n.HighBits(), n.LowBits()), from, to, "none|")
			return
		}
		got, err := n.Rescale(from, to)
		a := "none|"
		if err == nil {
			a = decimalAnswer(got, nil, to)
		}
		line("scale", fmt.Sprintf("%d %d", n.HighBits(), n.LowBits()), from, to, a)
	}
	spec := func() (int32, int32) {
		p := int32(1 + r.Intn(38))
		return p, int32(r.Intn(int(p) + 1))
	}
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('0' + r.Intn(10))
		}
		return string(b)
	}

	for _, v := range []string{
		"0", "-0", "+0", "0.0", "0e9", "0e999", "1", "-1", "+1", "1.5", "-1.5", ".5", "5.", "-.5", "0.5", "0.05", "0.005", "0.015", "0.025",
		"0.125", "0.375", "1.005", "2.675", "1e2", "1E2", "1e+2", "1e-2", "1p3", "1P-3", "12.5p2", "00012.50", "9.995", "99.995", "99.994",
		"0.0049", "0.00499999999999999999999999999999999", "0.00500000000000000000000000000000001", "1e-30", "1e-300", "1e30", "1e38", "1e39",
		"9999999999999999", "99999999999999.99", "99999999999999.994", "99999999999999.995", "123456789012345678901234567890",
		"99999999999999999999999999999999999999", "-99999999999999999999999999999999999999", "170141183460469231731687303715884105727",
		"170141183460469231731687303715884105728", "0.3333333333333333333333333333333333333333333333",
		"", " ", "-", "+", ".", "-.", "e5", ".e5", "abc", "1a", "1 ", " 1", "1.2.3", "1,5", "1_000", "0x10", "0b1", "1e", "1e+", "1e5x", "1ee5", "1e5.5",
		"--1", "+-1", "1'", "1\"", "1\\", "1\n", "1\t2", "1\x00", "1é", "1€", "é", "$1", "1\u200b", "1😀",
		"NaN", "nan", "NAN", "+nan", "-NaN", "inf", "Inf", "INF", "+inf", "-inf", "+Inf", "-Inf", "infinity", "Infinity", "-Infinity", " inf", "inf ", " NaN\n", "info", "nano", "in", "n",
		"1e100", "1e200", "1e1000", "-1e1000", "1e-1000", "-1e-1000", "1e100000", "1e-100000", "1e999999", "1p200", "1p-200", "1p100000", "1p-100000",
		"1e2147483645", "1e2147483647", "1e-2147483647", "1e-2147483648", "1e-2147483649", "1e-2147483652", "123.456e-2147483648", "0.0001e2147483650", "0.0001e2147483652",
		"1e3000000000", "1e-3000000000", "-1e-3000000000", "1e1234567890123456789012345", "1e-1234567890123456789012345", "1e9223372036854775807", "1e-9223372036854775808",
		"1e9223372036854775808", "0e3000000000", "0e-3000000000", "0e1234567890123456789012345", "0p-99999999999999999999", "1p2147483646", "1p2147483647", "1p-2147483649",
		"1p-2147483650", "123456p-2147483660", "123456p-2147483666", "1p3000000000", "1e-00000000000000000000000001", "1e00000000000000000000000002", "1e3000000000x", "1e99999999999999999999x",
		"0." + strings.Repeat("0", 200) + "1e-2147483500", "1" + strings.Repeat("0", 200) + "e2147483400", "1" + strings.Repeat("0", 200) + "e2147483000",
	} {
		for _, s := range [][2]int32{{18, 2}, {38, 0}, {38, 10}, {38, 38}, {1, 1}, {3, 0}} {
			text(v, s[0], s[1])
		}
	}
	for i := 0; i < rows; i++ {
		p, s := spec()
		v := digits(1+r.Intn(int(p-s)+2)) + "." + digits(1+r.Intn(int(s)+4))
		switch i % 6 {
		case 1: // a tie, or next to one
			v = digits(1+r.Intn(int(p-s)+1)) + "." + digits(int(s)) + "5" + []string{"", "0", "0000000000001"}[r.Intn(3)]
		case 2: // more digits than fit
			v = digits(1+r.Intn(60)) + "." + digits(1+r.Intn(60))
		case 3:
			v = digits(1+r.Intn(12)) + "." + digits(1+r.Intn(12)) + "e" + strconv.Itoa(r.Intn(80)-40)
		case 4: // just below the next digit
			v = strings.Repeat("9", 1+r.Intn(int(p-s)+1)) + "." + strings.Repeat("9", int(s)) + digits(1+r.Intn(3))
		case 5:
			if r.Intn(4) == 0 {
				v = digits(1+r.Intn(20)) + "p" + strconv.Itoa(r.Intn(240)-120)
			} else if r.Intn(8) == 0 {
				v = digits(100+r.Intn(200)) + "." + digits(100+r.Intn(200)) + "e-" + strconv.Itoa(100+r.Intn(200))
			}
		}
		if r.Intn(3) == 0 {
			v = "-" + v
		}
		text(v, p, s)
	}

	for _, f := range []float64{0, math.Copysign(0, -1), 1, -1, 0.5, 1.5, 2.5, -2.5, 0.005, 0.015, 0.125, 2.675, 1e15, 1e17, 1e18, 1e22, 1e37, 1e38, -1e38, 1e39, 1e300, math.MaxFloat64, math.SmallestNonzeroFloat64, math.NaN(), math.Inf(1), math.Inf(-1), 1 << 53, 1 << 63, 1 << 64, 18446744073709549568} {
		for _, s := range [][2]int32{{18, 2}, {38, 0}, {38, 10}, {38, 38}, {1, 1}} {
			float(f, s[0], s[1])
		}
	}
	for i := 0; i < rows; i++ {
		p, s := spec()
		f := (r.Float64() - 0.5) * math.Pow(10, float64(p-s)+float64(r.Intn(5)-3))
		if i%4 == 0 {
			f = float64(r.Intn(2000001)-1000000) / 8
		}
		float(f, p, s)
	}

	for _, v := range []string{"0", "1", "-1", "9223372036854775807", "-9223372036854775808", "9223372036854775808", "18446744073709551615"} {
		for _, s := range [][2]int32{{18, 2}, {19, 0}, {20, 0}, {38, 0}, {38, 18}, {38, 19}, {38, 20}, {38, 38}, {1, 0}, {1, 1}} {
			whole(v, s[0], s[1])
		}
	}
	for i := 0; i < rows; i++ {
		p, s := spec()
		v := strconv.FormatInt(int64(r.Uint64())>>uint(r.Intn(64)), 10)
		if i%4 == 0 {
			v = strconv.FormatUint(r.Uint64(), 10)
		}
		whole(v, p, s)
	}

	for i := 0; i < rows; i++ {
		n := decimal128.New(int64(r.Uint64())>>uint(4+r.Intn(60)), r.Uint64())
		if i%3 == 0 {
			n = decimal128.FromI64(int64(r.Intn(2000)-1000) * int64(math.Pow10(r.Intn(12))))
		}
		scale(n, int32(r.Intn(38)), int32(r.Intn(38)))
	}

	var b strings.Builder
	b.WriteString("// Written by golden/decimal_golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace gocompat\n\n")
	b.WriteString("/// Kind, value in hexadecimal bytes, precision, scale, then the number's halves and its text, or the refusal.\n")
	b.WriteString("/// For `scale` the two sizes are the scale before and after.\npriv fn golden_decimals() -> Vec<str> {\n    [\n")
	for _, l := range strings.Split(strings.TrimSuffix(w.String(), "\n"), "\n") {
		q := strings.ReplaceAll(strings.ReplaceAll(l, `\`, `\\`), `"`, `\"`)
		b.WriteString("        \"" + strings.ReplaceAll(q, "$", `\$`) + "\",\n")
	}
	b.WriteString("    ]\n}\n")
	if err := os.WriteFile(filepath.Join(out, "decimal_golden_tests.blood"), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
