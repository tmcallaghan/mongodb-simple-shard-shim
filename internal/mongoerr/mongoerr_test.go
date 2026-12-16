package mongoerr

import (
	"strings"
	"testing"
)

func TestNewAndDocument(t *testing.T) {
	e := New(CodeBadValue, "bad %s", "thing")
	if e.Message != "bad thing" || e.CodeName() != "BadValue" {
		t.Fatalf("unexpected %+v", e)
	}
	if got := e.Error(); got != "BadValue (2): bad thing" {
		t.Fatalf("Error() = %q", got)
	}
	d := e.Document()
	if d.Lookup("ok").Double() != 0 || d.Lookup("code").Int32() != 2 ||
		d.Lookup("codeName").StringValue() != "BadValue" || d.Lookup("errmsg").StringValue() != "bad thing" {
		t.Fatalf("Document() = %v", d)
	}
}

func TestUnsupported(t *testing.T) {
	e := Unsupported(CodeCommandNotSupported, IssueCursors, "cursors (%s)", "getMore")
	want := "shardshim v1 does not support cursors (getMore) (see " + IssueURL + "2)"
	if e.Message != want {
		t.Fatalf("got %q, want %q", e.Message, want)
	}
	e = Unsupported(CodeNotImplemented, 0, "x")
	if strings.Contains(e.Message, "see ") {
		t.Fatalf("issue link without issue: %q", e.Message)
	}
}

func TestCodeNames(t *testing.T) {
	for code, name := range codeNames {
		if CodeName(code) != name {
			t.Errorf("CodeName(%d) = %q", code, CodeName(code))
		}
	}
	if CodeName(424242) != "UnknownError" {
		t.Error("unknown code name")
	}
}
