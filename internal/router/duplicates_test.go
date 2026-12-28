package router

import (
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestDuplicatedFieldsAreRejected covers issue #15: a command routed to a
// shard must not contain a field twice, because the shim validates the
// first occurrence and Amazon DocumentDB uses the last.
func TestDuplicatedFieldsAreRejected(t *testing.T) {
	h := newHarness(t)
	k := bson.D{{Key: shardKey, Value: 1}}
	stmt := func(fields ...bson.E) bson.A { return bson.A{bson.D(fields)} }
	set := bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}
	cases := []struct {
		name string
		cmd  bson.D
		msg  string
	}{
		{"find filter", bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: k}, {Key: "filter", Value: bson.D{}}},
			"BSON field 'FindCommandRequest.filter' is a duplicate field"},
		{"find on unsharded", bson.D{{Key: "find", Value: "plain"}, {Key: "limit", Value: 1}, {Key: "limit", Value: 0}},
			"BSON field 'FindCommandRequest.limit' is a duplicate field"},
		{"find collection", bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: k}, {Key: "find", Value: "other"}},
			"BSON field 'FindCommandRequest.find' is a duplicate field"},
		{"aggregate pipeline", agg("users", bson.A{match(k)}, bson.E{Key: "pipeline", Value: bson.A{}}),
			"BSON field 'aggregate.pipeline' is a duplicate field"},
		{"insert documents", bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: bson.A{k}},
			{Key: "documents", Value: bson.A{bson.D{{Key: shardKey, Value: 2}}}}}, "BSON field 'insert.documents' is a duplicate field"},
		{"insert ordered", bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{}}},
			{Key: "ordered", Value: false}, {Key: "ordered", Value: true}}, "BSON field 'insert.ordered' is a duplicate field"},
		{"update updates", bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: stmt(bson.E{Key: "q", Value: k}, bson.E{Key: "u", Value: set})},
			{Key: "updates", Value: stmt(bson.E{Key: "q", Value: bson.D{}}, bson.E{Key: "u", Value: set}, bson.E{Key: "multi", Value: true})}},
			"BSON field 'update.updates' is a duplicate field"},
		{"delete deletes", bson.D{{Key: "delete", Value: "users"}, {Key: "deletes", Value: stmt(bson.E{Key: "q", Value: k}, bson.E{Key: "limit", Value: 0})},
			{Key: "deletes", Value: stmt(bson.E{Key: "q", Value: bson.D{}}, bson.E{Key: "limit", Value: 0})}},
			"BSON field 'delete.deletes' is a duplicate field"},
		{"writeConcern", bson.D{{Key: "delete", Value: "plain"}, {Key: "deletes", Value: stmt(bson.E{Key: "q", Value: bson.D{}}, bson.E{Key: "limit", Value: 0})},
			{Key: "writeConcern", Value: bson.D{}}, {Key: "writeConcern", Value: bson.D{{Key: "w", Value: 0}}}},
			"BSON field 'delete.writeConcern' is a duplicate field"},

		// Inside update and delete statements.
		{"update q", bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: stmt(bson.E{Key: "q", Value: k}, bson.E{Key: "q", Value: bson.D{}},
			bson.E{Key: "u", Value: bson.D{{Key: "$set", Value: k}}}, bson.E{Key: "multi", Value: true})}},
			"BSON field 'update.updates.q' is a duplicate field"},
		{"update u", bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: stmt(bson.E{Key: "q", Value: k}, bson.E{Key: "u", Value: set},
			bson.E{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: shardKey, Value: 2}}}}})}},
			"BSON field 'update.updates.u' is a duplicate field"},
		{"update multi on unsharded", bson.D{{Key: "update", Value: "plain"}, {Key: "updates", Value: stmt(bson.E{Key: "q", Value: bson.D{}},
			bson.E{Key: "u", Value: set}, bson.E{Key: "multi", Value: false}, bson.E{Key: "multi", Value: true})}},
			"BSON field 'update.updates.multi' is a duplicate field"},
		{"later statement", bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{
			bson.D{{Key: "q", Value: k}, {Key: "u", Value: set}},
			bson.D{{Key: "q", Value: k}, {Key: "u", Value: set}, {Key: "upsert", Value: false}, {Key: "upsert", Value: true}}}}},
			"BSON field 'update.updates.upsert' is a duplicate field"},
		{"delete q", bson.D{{Key: "delete", Value: "users"}, {Key: "deletes", Value: stmt(bson.E{Key: "q", Value: k}, bson.E{Key: "q", Value: bson.D{}},
			bson.E{Key: "limit", Value: 0})}}, "BSON field 'delete.deletes.q' is a duplicate field"},
		{"delete limit", bson.D{{Key: "delete", Value: "users"}, {Key: "deletes", Value: stmt(bson.E{Key: "q", Value: k}, bson.E{Key: "limit", Value: 1},
			bson.E{Key: "limit", Value: 0})}}, "BSON field 'delete.deletes.limit' is a duplicate field"},
	}
	for _, c := range cases {
		r := h.do(c.cmd)
		if errCode(r) != mongoerr.CodeIDLDuplicateField || errMsg(r) != c.msg {
			t.Errorf("%s: %v", c.name, r)
		}
		if v, _ := bsonutil.Lookup(r, "codeName"); v.StringValue() != "IDLDuplicateField" {
			t.Errorf("%s: codeName %v", c.name, r)
		}
	}
	if n := h.totalCalls(); n != 0 {
		t.Fatalf("commands with duplicated fields reached the shards (%d calls)", n)
	}

	// Commands the shim answers itself are not affected.
	if r := h.do(bson.D{{Key: "hello", Value: 1}, {Key: "helloOk", Value: true}, {Key: "helloOk", Value: true}}); !bsonutil.IsOK(r) {
		t.Errorf("hello: %v", r)
	}
}

// TestDuplicatedShardKeyInDocuments checks that documents stored in sharded
// collections must hold the shard key once: MongoDB keeps both fields and
// matches the first, DocumentDB keeps the last.
func TestDuplicatedShardKeyInDocuments(t *testing.T) {
	h := newHarness(t)
	twice := bson.D{{Key: shardKey, Value: 1}, {Key: "a", Value: 1}, {Key: shardKey, Value: 2}}
	for _, c := range []struct {
		name string
		cmd  bson.D
		msg  string
	}{
		{"insert", bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: bson.A{bson.D{{Key: shardKey, Value: 3}}, twice}},
			{Key: "ordered", Value: false}}, `documents[1]: document contains the shard key field "userId" 2 times`},
		{"insert _id key", bson.D{{Key: "insert", Value: "events"}, {Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: 1}, {Key: "_id", Value: 2}}}}}, `documents[0]: document contains the shard key field "_id" 2 times`},
		{"replacement", bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{
			bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: 1}}}, {Key: "u", Value: twice}}}}}, `updates[0]: document contains the shard key field "userId" 2 times`},
		{"upsert replacement", bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{
			bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: 1}}}, {Key: "u", Value: twice}, {Key: "upsert", Value: true}}}}},
			`updates[0]: document contains the shard key field "userId" 2 times`},
	} {
		r := h.do(c.cmd)
		if errCode(r) != mongoerr.CodeBadValue || !strings.HasPrefix(errMsg(r), c.msg) {
			t.Errorf("%s: %v", c.name, r)
		}
	}
	if n := h.totalCalls(); n != 0 {
		t.Fatalf("documents with a duplicated shard key reached the shards (%d calls)", n)
	}
	// Duplicated fields that are not the shard key, or in unsharded
	// collections, are data and reach the shard.
	for _, cmd := range []bson.D{
		{{Key: "insert", Value: "users"}, {Key: "documents", Value: bson.A{bson.D{{Key: shardKey, Value: 1}, {Key: "a", Value: 1}, {Key: "a", Value: 2}}}}},
		{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{twice}}},
		{{Key: "update", Value: "plain"}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: bson.D{}}, {Key: "u", Value: twice}}}}},
	} {
		if r := h.do(cmd); !bsonutil.IsOK(r) {
			t.Errorf("%v: %v", cmd, r)
		}
	}
	if n := h.totalCalls(); n != 3 {
		t.Fatalf("%d calls, want 3", n)
	}
}
