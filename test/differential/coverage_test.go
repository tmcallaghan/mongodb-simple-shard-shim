package differential

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// coveredCommands lists every command the shim handles, with the tests in
// this package that compare it with the reference.
//
// When the shim starts handling another command, or accepts a new option,
// operator or filter shape in an existing one, add differential tests for it
// and list them here. TestEveryHandledCommandIsCovered fails when the shim
// handles a command that is missing from this list.
var coveredCommands = map[string][]string{
	"find": {"TestFindShardKeyEquality", "TestFindOptions", "TestFindFirstBatchBoundaries", "TestFindUnsharded",
		"TestFindDriverAPI", "TestInsertValueFidelity", "TestDuplicatedFields"},
	"aggregate": {"TestAggregateShardKeyEquality", "TestAggregateOptions", "TestAggregateFirstBatchBoundaries",
		"TestAggregateUnsharded", "TestAggregateDriverAPI", "TestDuplicatedFields", "TestCollStats", "TestCollStatsUnsharded",
		"TestIndexStats"},
	"insert": {"TestInsertShardKeyTypes", "TestInsertValueFidelity", "TestInsertBatches", "TestInsertErrors",
		"TestInsertOptions", "TestInsertGeneratedIDs", "TestInsertLargeBatches", "TestInsertDriverAPI", "TestBulkWrite",
		"TestDuplicatedFields"},
	"update": {"TestUpdateOperators", "TestUpdateReplacement", "TestUpdateUpserts", "TestUpdateBatches",
		"TestUpdateOptions", "TestUpdateUnsharded", "TestUpdateDriverAPI", "TestBulkWrite", "TestDuplicatedFields"},
	"delete":        {"TestDeleteSharded", "TestDeleteUnsharded", "TestDeleteDriverAPI", "TestBulkWrite", "TestDuplicatedFields"},
	"dbStats":       {"TestDBStats", "TestDBStatsUnshardedDatabase"},
	"dbstats":       {"TestDBStats", "TestDBStatsUnshardedDatabase"},
	"collStats":     {"TestCollStats", "TestCollStatsUnsharded"},
	"collstats":     {"TestCollStats"},
	"listIndexes":   {"TestListIndexes", "TestListIndexesErrors", "TestListIndexesUnsharded"},
	"createIndexes": {"TestCreateIndexes"},
	"dropIndexes":   {"TestDropIndexes"},
	"hello":         {"TestHello"},
	"isMaster":      {"TestHello"},
	"ismaster":      {"TestHello"},
	"ping":          {"TestPing"},
	"buildInfo":     {"TestBuildInfo"},
	"buildinfo":     {"TestBuildInfo"},
	"whatsmyuri":    {"TestWhatsMyURI"},
	"endSessions":   {"TestEndSessions"},
}

// Codes with which the shim rejects commands it does not handle.
const (
	codeCommandNotFound     = 59
	codeCommandNotSupported = 115
)

// TestEveryHandledCommandIsCovered sends every command name the reference
// server knows (and every name in coveredCommands) to the shim, and checks
// that the set of commands the shim handles, rather than rejecting as
// unknown or unsupported, is exactly the set in coveredCommands.
func TestEveryHandledCommandIsCovered(t *testing.T) {
	h := newHarness(t)
	var list struct {
		Commands map[string]bson.Raw `bson:"commands"`
	}
	if err := h.ref.Client().Database("admin").RunCommand(bg, d{e("listCommands", 1)}).Decode(&list); err != nil {
		t.Skipf("the reference does not support listCommands, so the set of handled commands cannot be checked: %v", err)
	}
	names := map[string]bool{}
	for name := range list.Commands {
		names[name] = true
		names[strings.ToLower(name)] = true
	}
	for name := range coveredCommands {
		names[name] = true
	}
	if len(names) < 100 {
		t.Fatalf("listCommands returned only %d names", len(names))
	}
	admin := h.shim.Client().Database("admin")
	var handled []string
	for name := range names {
		// {name: 1} is never a valid supported write: the supported write
		// commands need a collection name string, so nothing is written.
		raw, err := admin.RunCommand(bg, d{e(name, 1)}).Raw()
		if len(raw) == 0 {
			raw = errorReply(err)
		}
		if len(raw) == 0 {
			t.Fatalf("%s: no reply from the shim: %v", name, err)
		}
		code, _ := raw.Lookup("code").AsInt64OK()
		if ok, _ := raw.Lookup("ok").AsFloat64OK(); ok == 1 || (code != codeCommandNotFound && code != codeCommandNotSupported) {
			handled = append(handled, name)
		}
	}
	slices.Sort(handled)
	for _, name := range handled {
		if _, ok := coveredCommands[name]; !ok {
			t.Errorf("the shim handles the %q command, but no differential test covers it: add tests to "+
				"test/differential and list them in coveredCommands", name)
		}
	}
	for name := range coveredCommands {
		if !slices.Contains(handled, name) {
			t.Errorf("coveredCommands lists %q, which the shim no longer handles", name)
		}
	}

	// Every test named in coveredCommands must exist.
	tests := testFunctions(t)
	for name, covering := range coveredCommands {
		if len(covering) == 0 {
			t.Errorf("coveredCommands[%q] names no tests", name)
		}
		for _, test := range covering {
			if !tests[test] {
				t.Errorf("coveredCommands[%q] names %s, which does not exist", name, test)
			}
		}
	}
}

// testFunctions returns the names of the Test functions in this package.
func testFunctions(t *testing.T) map[string]bool {
	files, err := filepath.Glob("*_test.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("listing test files: %v", err)
	}
	out := map[string]bool{}
	fset := token.NewFileSet()
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(fset, f, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") {
				out[fn.Name.Name] = true
			}
		}
	}
	return out
}
