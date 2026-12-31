// Writes the expected values in ../golden_tests.blood from Go Arc itself.
// Copy this file into internal/api of the reference checkout as zz_import_golden_test.go, then run:
//
//	python3 golden/cases.py 7 600 /tmp/cases.txt 700
//	GOLDEN_IN=/tmp/cases.txt GOLDEN_OUT=<this package's folder> go test -tags=duckdb_arrow -run TestWriteImportGolden ./internal/api/
//
// GOLDEN_OUT can also name a file ending in .txt: then it gets one result for each line, to compare many
// generated cases.
package api

import (
	"bufio"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// cutReader ends like a body that breaks off.
type cutReader struct{ r io.Reader }

func (c cutReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func fromHex(s string) string {
	if s == "-" {
		return ""
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func TestWriteImportGolden(t *testing.T) {
	if os.Getenv("GOLDEN_IN") == "" {
		t.Skip("GOLDEN_IN is not set")
	}
	in, err := os.Open(os.Getenv("GOLDEN_IN"))
	if err != nil {
		t.Fatal(err)
	}
	path := os.Getenv("GOLDEN_OUT")
	plain := strings.HasSuffix(path, ".txt")
	if !plain {
		path = filepath.Join(path, "golden_tests.blood")
	}
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriter(out)
	defer w.Flush()
	if !plain {
		fmt.Fprint(w, "// Written by golden/golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace arc_import\n\n/// A question, its values in hex, and Go's answer: see `answer_of`.\npriv fn golden() -> Vec<(str, str)> {\n    [\n")
		defer fmt.Fprint(w, "    ]\n}\n")
	}
	sc := bufio.NewScanner(in)
	sc.Buffer(nil, 1<<26)
	for sc.Scan() {
		f := strings.Split(sc.Text(), " ")
		a := make([]string, len(f)-1)
		for i := range a {
			a[i] = fromHex(f[i+1])
		}
		if plain {
			fmt.Fprintln(w, goldenAnswer(f[0], a))
		} else {
			fmt.Fprintf(w, "        (%q, %q),\n", sc.Text(), goldenAnswer(f[0], a))
		}
	}
}

func goldenAnswer(kind string, a []string) string {
	switch kind {
	case "M": // content type, body: the file in it
		mt, params, err := mime.ParseMediaType(a[0])
		if err != nil || mt != "multipart/form-data" || params["boundary"] == "" {
			return "none"
		}
		u := &importUpload{body: []byte(a[1]), boundary: params["boundary"]}
		r, err := u.open()
		if err != nil {
			return "none"
		}
		b, err := io.ReadAll(r)
		cut := ""
		if err != nil {
			cut = " cut"
		}
		return "file " + hex.EncodeToString(b) + cut
	case "C": // delimiter, file, whether it breaks off: its cells
		var r io.Reader = strings.NewReader(a[1])
		if a[2] == "1" {
			r = cutReader{r}
		}
		cr := csv.NewReader(r)
		cr.FieldsPerRecord = -1
		cr.LazyQuotes = true
		cr.Comma = []rune(a[0])[0]
		var sb strings.Builder
		for {
			rec, err := cr.Read()
			if err == io.EOF {
				return sb.String() + "end"
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return sb.String() + "cut"
			}
			if err != nil {
				return sb.String() + err.Error()
			}
			for _, c := range rec {
				sb.WriteString(hex.EncodeToString([]byte(c)) + ",")
			}
			sb.WriteString(";")
		}
	case "T": // time_format, value: microseconds, or the error in hex
		v, err := stringsToTimeMicrosFrom([]string{a[1]}, a[0], 0)
		if err != nil {
			return hex.EncodeToString([]byte(err.Error()))
		}
		return fmt.Sprint(v[0])
	case "H": // time_column, names: the index of the time column, or the error in hex
		i, ierr := validateImportHeader(a[1:], a[0], map[string]string{"host": "Host", "v": "v"})
		if ierr != nil {
			return hex.EncodeToString([]byte(ierr.Error()))
		}
		return fmt.Sprint(i)
	case "K": // cells: the type of their column, and which are not NULL
		k := newCSVColumnKind()
		for _, c := range a {
			k.observe(c)
		}
		v, valid := convertCSVColumn(a, k)
		return hex.EncodeToString([]byte(fmt.Sprintf("%T %v", v, valid)))
	}
	return "?"
}
