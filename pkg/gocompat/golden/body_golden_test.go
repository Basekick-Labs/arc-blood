// Writes the expected values in ../body_golden_tests.blood from Go Arc itself.
// Copy this file into internal/api of the reference checkout as zz_body_golden_test.go, then run:
//
//	GOLDEN_OUT=<this package's folder> go test -tags=duckdb_arrow -run TestWriteBodyGolden ./internal/api/
package api

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

// Mixed has a field of each kind that the port supports.
type Mixed struct {
	Name    string    `json:"name"`
	TeamID  int64     `json:"team_id"`
	Days    int       `json:"retention_days"`
	Confirm bool      `json:"confirm"`
	Tags    []string  `json:"tags"`
	PName   *string   `json:"p_name"`
	PBool   *bool     `json:"p_bool"`
	PTags   *[]string `json:"p_tags"`
	Skipped int       `json:"skipped"`
}

// bodyLit is b as a Blood byte literal.
func bodyLit(b string) string {
	var s strings.Builder
	s.WriteString(`b"`)
	for _, c := range []byte(b) {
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
	return s.String() + `"`
}

func bodyJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func bodyOpt[T any](o optionalField[T]) string {
	switch {
	case !o.Set:
		return "-"
	case o.Null:
		return "null"
	}
	return bodyJSON(o.Value)
}

func TestWriteBodyGolden(t *testing.T) {
	dir := os.Getenv("GOLDEN_OUT")
	if dir == "" {
		t.Skip("GOLDEN_OUT is not set")
	}
	var w strings.Builder
	w.WriteString("// Written by golden/body_golden_test.go from Go Arc 047188b2. Do not edit.\nnamespace gocompat\n\n" +
		"/// Struct, content type, body, error, fields.\n" +
		"priv fn golden_bodies() -> Vec<(str, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>)> {\n    [\n")
	app := fiber.New()
	run := func(ct, body, shape string) {
		c := app.AcquireCtx(&fasthttp.RequestCtx{})
		defer app.ReleaseCtx(c)
		if ct != "" {
			c.Request().Header.SetContentType(ct)
		}
		c.Request().SetBodyString(body)
		var v any
		switch shape {
		case "mixed":
			v = &Mixed{}
		case "policy":
			v = &RetentionPolicyRequest{}
		case "cq":
			v = &ContinuousQueryRequest{}
		}
		errText, fields := "", []string{}
		if err := c.BodyParser(v); err != nil {
			errText = err.Error()
		} else {
			switch x := v.(type) {
			case *Mixed:
				for _, f := range []any{x.Name, x.TeamID, x.Days, x.Confirm, x.Tags, x.PName, x.PBool, x.PTags, x.Skipped} {
					fields = append(fields, bodyJSON(f))
				}
			case *RetentionPolicyRequest:
				fields = []string{bodyOpt(x.Name), bodyOpt(x.Measurement), bodyOpt(x.RetentionDays), bodyOpt(x.BufferDays), bodyOpt(x.IsActive)}
			case *ContinuousQueryRequest:
				fields = []string{bodyOpt(x.TagColumns)}
			}
		}
		fmt.Fprintf(&w, "        (\"%s\", %s, %s, %s, %s),\n", shape, bodyLit(ct), bodyLit(body), bodyLit(errText), bodyLit(strings.Join(fields, " ")))
	}

	const jsonType, formType = "application/json", "application/x-www-form-urlencoded"
	for _, b := range []string{
		// Syntax.
		"", " ", "{", "{}", "null", "[]", "5", `"x"`, "true", "{bad", `{"a"`, `{"a":`, `{"a" 1}`, `{"a":1 2}`, `{"a":1,}`, `{"a":1,2}`,
		`[1 2]`, `{} x`, `{}{`, "{\"a\":\"\x01\"}", `{"a":"\x"}`, `{"a":"\u12g4"}`, `{"a":-}`, `{"a":01}`, `{"a":1.}`, `{"a":1e}`, `{"a":1e+x}`,
		`{"a":trux}`, `{"a":fals_}`, `{"a":nul'}`, `{"a":"b""}`, `{"a":é}`, "{\"a\":\x7f}", "{\"a\":\x00}", "{\"a\":\x80}", "{\"a\":\xad}", "\xef\xbb\xbf{}",
		`1.`, `-`, `tru`, `{"a":1.`, `{"a":1e`, `"\`, `{"a":"\u1`, `"abc`, `[]]`, `{"a":}`, `{,}`, `[,]`, `{"name":"a",}`, `{"team_id":00}`, `{"team_id":+1}`,
		strings.Repeat("[", 60), strings.Repeat("[", 60) + "]",
		// Fields, nulls and repeated keys.
		`{"name":"a","NAME":"b"}`, `{"name":"a","name":null}`, `{"p_name":"a","p_name":null}`, `{"name":null}`, `{"team_id":5,"team_id":null}`,
		`{"confirm":true,"confirm":null}`, `{"tags":["a"],"tags":null}`, `{"p_tags":["a"],"p_tags":null}`, `{"tags":["a","b"],"tags":["c"]}`,
		`{"a":[1,{"b":[]}],"name":"deep"}`, `{"a":"]}\"","name":"q"}`, ` { "name" : "sp" , "tags" : [ "a" , "b" ] , "team_id" : 7 } `,
		`{"unknown":{"name":5},"name":"k"}`, `{"nam\u0065":"esc"}`, `{"Na\u006De":"m"}`, `{"\u017fkipped":4}`, "{\"name\":\"x\"} \n",
		`{"tags":[]}`, `{"tags":null}`, `{"tags":["a",null,"b"]}`, `{"p_tags":[]}`,
		// Text.
		"{\"name\":\"a\xffb\"}", "{\"name\":\"\xe2\x82\"}", `{"name":"\ud800x"}`, `{"name":"\udc00\ud800\ud83d"}`, `{"name":"\ud800\ud83d\ude00"}`,
		`{"name":"\ud83d\ude00\/"}`, `{"name":"\b\f\n\r\t\\\""}`, `{"name":"\u00e9é"}`, `{"name":"\ud800\ue000"}`, `{"name":"\ud800\udfff"}`,
		// Wrong types.
		`{"name":5}`, `{"name":[1]}`, `{"name":{}}`, `{"name":true}`, `{"name":-1.50e3}`, `{"team_id":1.5}`, `{"team_id":1e2}`, `{"team_id":1E2}`, `{"team_id":1e-2}`, `{"team_id":"5"}`,
		`{"team_id":9223372036854775807}`, `{"team_id":9223372036854775808}`, `{"team_id":-9223372036854775808}`, `{"team_id":-0}`, `{"team_id":null}`,
		`{"retention_days":1.0}`, `{"confirm":1}`, `{"confirm":"true"}`, `{"tags":["a",5,"b"]}`, `{"tags":[true]}`, `{"tags":"a"}`, `{"tags":{}}`, `{"p_tags":5}`,
		`{"p_name":5}`, `{"p_bool":0}`, `{"name":5,"confirm":2}`, `{"confirm":2,"name":5}`, `{"name":5,"name":"ok"}`,
	} {
		run(jsonType, b, "mixed")
	}
	for _, b := range []string{
		`{"name":5}`, `{"name":null,"name":"b"}`, `{"name":"b","name":null}`, `{"retention_days":1.5}`, `{"retention_days":"7"}`, `{"is_active":1}`,
		`{"measurement":[]}`, `{"name":"a","retention_days":7,"buffer_days":null}`, `{"name":"","is_active":false}`, `{"name":[}`, `[]`, `5`,
	} {
		run(jsonType, b, "policy")
	}
	for _, b := range []string{`{"tag_columns":["a"]}`, `{"tag_columns":[1]}`, `{"tag_columns":"a"}`, `{"tag_columns":null}`, `{"tag_columns":["a","b"],"tag_columns":[null]}`} {
		run(jsonType, b, "cq")
	}
	for _, ct := range []string{
		"", "text/plain", "application/json; charset=utf-8", "APPLICATION/JSON", "application/vnd.api+json", "application/problem+json;x=y",
		"text/json", "json", " application/json", "application/json ", "application/json , text/plain",
	} {
		run(ct, `{"name":"n"}`, "mixed")
	}
	for _, b := range []string{
		"", "name=a", "Name=b", "NAME=c", "name=a&name=b", "team_id=5", "TeamID=5", "teamid=6", "teamid=x", "teamid=", "teamid=+7", "teamid=-7",
		"days=1.5", "retention_days=4", "confirm=true", "confirm=on", "confirm=1", "confirm=", "confirm=yes", "tags=a&tags=b", "tags=a,b", "tags[]=a", "tags[0]=a",
		"tags=", "tags=&tags=x", "ptags=", "pname=q", "pname=", "ptags=q", "pbool=false", "pbool=", "name=a%20b+c", "name=%zz", "name=%4", "name=%41%4a",
		"na%6de=k", "name=a=b", "&&name=a&", "name", "=x", "a[b]=c", "a[b=c", "a]b=c", "[=x", "tags[a=x", "name.x=1", "other=1", `{"name":"x"}`,
		"teamid=9223372036854775808", "teamid=x&teamid=5", "teamid=5&teamid=x", "teamid=x&TeamID=5", "TeamID=5&teamid=x",
		"confirm=FALSE", "confirm=T", "confirm=F", "confirm=TRUE", "confirm=tRUE", "name=a%+", "name=a%", "name=a%4+", "name=%+4+", "name=%4", "na%+=x", "name=%%41",
	} {
		run(formType, b, "mixed")
	}
	run(formType+"; charset=utf-8", "name=a", "mixed")
	run("Application/X-WWW-Form-Urlencoded", "name=a", "mixed")
	for _, ct := range []string{
		"application/vnd.x+x-www-form-urlencoded", "application/x-www-form-urlencoded+x-www-form-urlencoded", "application/x-www-form-urlencoded2",
		"application/x-www-form-urlencoded;a+b", "a+b/x-www-form-urlencoded", "x+x-www-form-urlencoded", "text/a+json", "+json",
	} {
		run(ct, "name=a", "mixed")
	}
	for _, b := range []string{"name=a", "retentiondays=5", "name.other=1", "unrelated=1", ""} {
		run(formType, b, "policy")
	}
	run(formType, "tagcolumns=a", "cq")

	w.WriteString("    ]\n}\n")
	if err := os.WriteFile(filepath.Join(dir, "body_golden_tests.blood"), []byte(w.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
