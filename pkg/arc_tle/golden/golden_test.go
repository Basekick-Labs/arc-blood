// Writes ../golden_tests.blood from Go Arc. Copy it to internal/ingest of that tree as
// zz_tle_golden_test.go and run: GOLDEN_OUT=<file> go test ./internal/ingest -run TestTLEGolden
package ingest

import (
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"
)

func fixTLE(l string) string {
	if len(l) < 69 {
		return l
	}
	b := []byte(l)
	sum := 0
	for _, c := range b[:68] {
		if c >= '0' && c <= '9' {
			sum += int(c - '0')
		} else if c == '-' {
			sum++
		}
	}
	b[68] = byte('0' + sum%10)
	return string(b)
}

func describeTLE(data []byte) string {
	recs, warnings := NewTLEParser().ParseTLEFile(data)
	var s strings.Builder
	for _, r := range recs {
		fmt.Fprintf(&s, "%d|%s|%s|%s|%s|%s|%v|%v|%v|%v|%v|%v|%v|%v|%v|%d|%v|%v|%v|%v\n", r.EpochTimestampUs, r.NoradID, r.ObjectName, r.Classification, r.InternationalDesignator, r.OrbitType,
			r.InclinationDeg, r.RAANDeg, r.Eccentricity, r.ArgPerigeeDeg, r.MeanAnomalyDeg, r.MeanMotionRevDay, r.BStar, r.MeanMotionDot, r.MeanMotionDDot, r.RevolutionNumber,
			r.SemiMajorAxisKm, r.PeriodMin, r.PerigeeKm, r.ApogeeKm)
	}
	for _, w := range warnings {
		s.WriteString("! " + w + "\n")
	}
	return s.String()
}

func TestTLEGolden(t *testing.T) {
	a := fixTLE("1 25544U 98067A   26048.50000000  .00016717  00000-0  10270-3 0  9006")
	b := fixTLE("2 25544  51.6416 247.4627 0006703 130.5360 325.0288 15.72125391563537")
	g1 := fixTLE("1 28884U 05041A   57001.00000000 -.00000098  12345+3 -11606-4 0  9990")
	g2 := fixTLE("2 28884   0.0171 262.5000 0002512 170.0000 189.0000  1.00271000 66199")
	full := func(l ...string) string { return strings.Join(l, "\n") }
	in := []string{
		"", "\n \r\n", full("ISS (ZARYA)", a, b), full(a, b), full("ISS", a, b, g1, g2, "X", a, b), full("ISS  \r", a+"\r", "", b+" \r", ""),
		full("ISS", a), full(a), full("only"), full("ISS", b, a), full("ISS", a[:40], b), full("ISS", a, b[:68]), full(a, a), full(b, a, b), full("ISS", a, fixTLE("2 25545"+b[7:])),
		full("ISS", strings.Replace(a, "26048", "26049", 1), b), full("ISS", a, strings.Replace(b, "51.6416", "51.6417", 1)), full("  padded name  ", a, b), full("\xff\xe9", a, b),
	}
	rng := rand.New(rand.NewSource(5))
	alpha := []byte("0123456789 .-+eExXUn_\xe9")
	mutate := func(l string, n int) string {
		c := []byte(l)
		for i := 0; i < n; i++ {
			c[1+rng.Intn(67)] = alpha[rng.Intn(len(alpha))]
		}
		return fixTLE(string(c))
	}
	for i := 0; i < 160; i++ {
		l1, l2 := a, b
		if i%3 == 0 {
			l1, l2 = g1, g2
		}
		if i%2 == 0 {
			l1 = mutate(l1, 1+rng.Intn(2))
		} else {
			l2 = mutate(l2, 1+rng.Intn(2))
		}
		in = append(in, full(fmt.Sprintf("SAT %d", i), l1, l2))
	}
	// Orbits of all kinds.
	for _, m := range []string{" 0.00000000", "-1.00000000", " 1.00271000", " 2.00000000", " 5.00000000", "12.00000000", "16.50000000", "18.00000000", " 0.10000000"} {
		for _, e := range []string{"0000001", "2400000", "7400000", "9999999"} {
			in = append(in, full(a, fixTLE("2 25544  51.6416 247.4627 "+e+" 130.5360 325.0288 "+m+"563537"[1:])))
		}
	}
	many := strings.Builder{}
	for i := 0; i < 103; i++ {
		many.WriteString("BAD\nx\ny\n")
	}
	in = append(in, many.String())
	var out strings.Builder
	out.WriteString("// Written by golden/golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_tle\n\n/// A file and what is read from it, both in hexadecimal.\npriv fn golden() -> Vec<(str, str)> {\n    [\n")
	for _, s := range in {
		fmt.Fprintf(&out, "        (\"%s\", \"%s\"),\n", hex.EncodeToString([]byte(s)), hex.EncodeToString([]byte(describeTLE([]byte(s)))))
	}
	out.WriteString("    ]\n}\n")
	if err := os.WriteFile(os.Getenv("GOLDEN_OUT"), []byte(out.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
