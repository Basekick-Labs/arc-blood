package ingest

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// Writes direct_golden_tests.blood: which bodies the typed columnar reader takes.
// Copy to internal/ingest of Go Arc 047188b2 and run with DIRECT_GOLDEN=<file>.
func TestDirectGolden(t *testing.T) {
	path := os.Getenv("DIRECT_GOLDEN")
	if path == "" {
		t.Skip("DIRECT_GOLDEN is not set")
	}
	const m, c, v, tm = "\xa1m\xa1a", "\xa7columns", "\xa1v\x91\x01", "\xa4time\x91\x01"
	item := "\x82" + m + c + "\x82" + tm + v
	nest := func(n int) string { return strings.Repeat("\x91", n) + "\x01" }
	tags := func(n int) string {
		return "\x83" + m + c + "\x82" + tm + v + "\xa8tag_keys\xdc" + string([]byte{byte(n >> 8), byte(n)}) + strings.Repeat("\xa1v", n)
	}
	bodies := []string{
		item, item + "\x01", "\x91" + item, "\x91" + item + "\x01", "\x90", "\x80", "\x01", "\xa1a",
		"\x81\xa5batch\x91" + item, "\x81\xa5batch\x91" + item + "\x01", "\x81\xa5batch\x90", "\x81\xa5batch\x01",
		"\x82\xa5batch\x91" + item + "\xa1x\x01", "\x82\xa1x\x01\xa5batch\x91" + item,
		"\x82\xa5batch\x91" + item + "\xa5batch\x91" + item,
		"\x82\xa1x\xd6\xff\x00\x00\x00\x01\xa5batch\x91" + item,
		"\x82\xa1x\x81\x01\x01\xa5batch\x91" + item,
		"\x91\x81\xa5batch\x91" + item,
		"\x82" + c + "\x82" + tm + "\xa1v\x91\xc4\x01a" + "\xa5batch\x91" + item,
		"\x82" + m + c + "\x83" + tm + "\xa4time\x01" + v, "\x82" + m + c + "\x83\xa4time\x01" + tm + v, "\x82" + m + c + "\x84" + tm + "\xa1w\x91\x01\xa1v\x01" + v,
		"\x82" + m + c + "\x84" + tm + v + "\xa1w\x01\xa1w\x91\x01", "\x82" + m + c + "\x85" + tm + "\xa1w\x01" + v + "\xa1w\x91\x01\xa1w\x01",
		"\x92" + item + "\x01", "\x92" + item + "\x82" + m + "\xa6fields\x81" + "\xa1v\x01",
		"\x83" + m + c + "\x82" + tm + v + "\xa5batch\x01",
		"\x82" + m + c + "\x81" + v, "\x82" + m + c + "\x80", "\x82" + m + c + "\x90", "\x81" + m, "\x81" + c + "\x81" + tm,
		"\x82\xa1m\x05" + c + "\x81" + tm, "\x82\xa1m\xcf\xff\xff\xff\xff\xff\xff\xff\xff" + c + "\x81" + tm,
		"\x82\xa1m\xc0" + c + "\x81" + tm, "\x82\xa1m\xcb\x3f\xf0\x00\x00\x00\x00\x00\x00" + c + "\x81" + tm, "\x82\xa1m\xc4\x01a" + c + "\x81" + tm,
		"\x83" + m + m + c + "\x81" + tm, "\x83" + m + c + "\x81" + tm + c + "\x81" + tm,
		"\x82" + m + c + "\x83" + tm + v + v, "\x82" + m + c + "\x83" + tm + "\xa1v\x01" + v, "\x82" + m + c + "\x83" + tm + v + "\xa1v\x01",
		"\x82" + m + c + "\x82" + tm + tm, "\x82" + m + c + "\x82" + tm + "\xa1v\x90", "\x82" + m + c + "\x82" + tm + "\xa1v\x92\x01\x02",
		"\x82" + m + c + "\x81\xa4time\x91\xc0", "\x82" + m + c + "\x81\xa4time\x91\xa11", "\x82" + m + c + "\x81\xa4time\x91\xc3",
		"\x82" + m + c + "\x81\xa4time\x91\xca\x3f\x80\x00\x00", "\x82" + m + c + "\x81\xa4time\x91\xcf\xff\xff\xff\xff\xff\xff\xff\xff",
		"\x82" + m + c + "\x81\xa4Time\x91\x01", "\x82" + m + c + "\x82" + tm + "\xa1v\x91\xc0",
		"\x82" + m + c + "\x82" + tm + "\xa1v\x91\xcf\xff\xff\xff\xff\xff\xff\xff\xff", "\x82" + m + c + "\x82" + tm + "\xa1v\x91\xc4\x01a",
		"\x82" + m + c + "\x82" + tm + "\xa1v\x91\x90", "\x82" + m + c + "\x82" + tm + "\xa1v\x91\xd6\xff\x00\x00\x00\x01",
		"\x82" + m + c + "\x82\xa4time\x92\x01\x02\xa1v\x92\x01\xcb\x3f\xf8\x00\x00\x00\x00\x00\x00", "\x82" + m + c + "\x82\xa4time\x92\x01\x02\xa1v\x92\x01\xcb\x7f\xf8\x00\x00\x00\x00\x00\x00",
		"\x82" + m + c + "\x82\xa4time\x92\x01\x02\xa1v\x92\xcb\x3f\xf8\x00\x00\x00\x00\x00\x00\xcf\xff\xff\xff\xff\xff\xff\xff\xff",
		"\x82" + m + c + "\x82\xa4time\x92\x01\x02\xa1v\x92\xc3\x01", "\x82" + m + c + "\x82\xa4time\x92\x01\x02\xa1v\x92\xa1a\xc4\x01a", "\x82" + m + c + "\x82\xa4time\x92\x01\x02\xa1v\x92\xa1a\x01",
		"\x83" + m + c + "\x81" + tm + "\xa1x" + nest(31), "\x83" + m + c + "\x81" + tm + "\xa1x" + nest(32),
		"\x83" + m + c + "\x81" + tm + "\xa1x\x81\x01\x01", "\x83" + m + c + "\x81" + tm + "\xa1x\xd6\xff\x00\x00\x00\x01", "\x83" + m + c + "\x81" + tm + "\xa1x\xc4\x01a",
		"\x82" + m + c + "\x82" + tm + "\xa1v\x81\xa1a\x01", "\x82" + m + c + "\x82" + tm + "\x01\x91\x01", "\x83" + m + c + "\x81" + tm + "\xc4\x01a\x01",
		tags(256), tags(257), "\x83" + m + c + "\x81" + tm + "\xa8tag_keys\x90", "\x83" + m + c + "\x81" + tm + "\xa8tag_keys\xc0", "\x83" + m + c + "\x81" + tm + "\xa8tag_keys\x91\x01",
		"\x84" + m + c + "\x81" + tm + "\xa8tag_keys\x90\xa8tag_keys\x90",
	}
	d := NewMessagePackDecoder(zerolog.Nop())
	var b strings.Builder
	b.WriteString("// Written by golden/direct_golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_msgpack\n\npriv fn golden_typed() -> Vec<(Vec<u8>, bool)> {\n    [\n")
	for _, body := range bodies {
		_, ok := d.tryDecodeTyped([]byte(body))
		b.WriteString("        (b\"")
		for i := 0; i < len(body); i++ {
			fmt.Fprintf(&b, "\\x%02x", body[i])
		}
		fmt.Fprintf(&b, "\", %v),\n", ok)
	}
	b.WriteString("    ]\n}\n")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
