package router

import (
	"errors"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func userDocs(keys ...int64) bson.A {
	a := bson.A{}
	for _, k := range keys {
		a = append(a, bson.D{{Key: "_id", Value: k}, {Key: shardKey, Value: k}})
	}
	return a
}

// writeReply decodes a merged write reply.
type writeReply struct {
	N           int64 `bson:"n"`
	NModified   *int64
	OK          float64 `bson:"ok"`
	WriteErrors []struct {
		Index    int    `bson:"index"`
		Code     int32  `bson:"code"`
		CodeName string `bson:"codeName"`
		Errmsg   string `bson:"errmsg"`
		KeyValue bson.M `bson:"keyValue"`
	} `bson:"writeErrors"`
	Upserted []struct {
		Index int `bson:"index"`
		ID    any `bson:"_id"`
	} `bson:"upserted"`
	WriteConcernError *struct {
		Code     int32  `bson:"code"`
		CodeName string `bson:"codeName"`
		Errmsg   string `bson:"errmsg"`
	} `bson:"writeConcernError"`
}

func decode(t *testing.T, d bsoncore.Document) writeReply {
	t.Helper()
	var w writeReply
	if err := bson.Unmarshal(d, &w); err != nil {
		t.Fatal(err)
	}
	if v, ok := bsonutil.Lookup(d, "nModified"); ok {
		n, _ := bsonutil.AsInt64(v)
		w.NModified = &n
	}
	return w
}

// sentDocs returns the operations array of every write sent to shard s.
func (h *harness) sentOps(s int) [][]bsoncore.Value {
	var out [][]bsoncore.Value
	for _, c := range h.shards[s].calls() {
		for _, f := range []string{"documents", "updates", "deletes"} {
			if v, ok := bsonutil.Lookup(c.cmd, f); ok {
				out = append(out, bsonutil.Values(v.Array()))
			}
		}
	}
	return out
}

func TestInsertRoutesEachDocumentToItsShard(t *testing.T) {
	h := newHarness(t)
	var keys []int64
	for s := range numShards {
		keys = append(keys, keysOn(s, 3)...)
	}
	r := h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(keys...)}, {Key: "ordered", Value: false},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}, {Key: "bypassDocumentValidation", Value: true}})
	w := decode(t, r)
	if w.OK != 1 || w.N != int64(len(keys)) || len(w.WriteErrors) != 0 || w.NModified != nil {
		t.Fatalf("reply %v", r)
	}
	for s := range numShards {
		calls := h.shards[s].calls()
		if len(calls) != 1 {
			t.Fatalf("shard %d: %d calls", s, len(calls))
		}
		cmd := calls[0].cmd
		elems := bsonutil.Elements(cmd)
		if elems[0].Key() != "insert" || elems[0].Value().StringValue() != "users" || calls[0].db != testDB ||
			calls[0].rp.Mode() != readpref.PrimaryMode {
			t.Fatalf("shard %d command %v", s, cmd)
		}
		if cmd.Lookup("ordered").Boolean() || cmd.Lookup("writeConcern", "w").StringValue() != "majority" ||
			!cmd.Lookup("bypassDocumentValidation").Boolean() {
			t.Fatalf("shard %d options not forwarded: %v", s, cmd)
		}
		if _, ok := bsonutil.Lookup(cmd, "$db"); ok {
			t.Fatal("$db forwarded")
		}
		for _, d := range bsonutil.Values(cmd.Lookup("documents").Array()) {
			if got := shardFor(d.Document().Lookup(shardKey).Int64()); got != s {
				t.Fatalf("document %v sent to shard %d, belongs on %d", d, s, got)
			}
		}
	}
}

func TestInsertGeneratesIDForIDShardKey(t *testing.T) {
	h := newHarness(t)
	r := h.do(bson.D{{Key: "insert", Value: "events"}, {Key: "documents", Value: bson.A{bson.D{{Key: "a", Value: 1}}}}})
	if !bsonutil.IsOK(r) {
		t.Fatal(r)
	}
	found := 0
	for s := range numShards {
		for _, ops := range h.sentOps(s) {
			for _, d := range ops {
				id := d.Document().Lookup("_id")
				if id.Type != bsoncore.TypeObjectID || shardFor(bson.ObjectID(id.ObjectID())) != s {
					t.Fatalf("bad generated _id %v on shard %d", d, s)
				}
				found++
			}
		}
	}
	if found != 1 {
		t.Fatalf("found %d documents", found)
	}
}

func TestInsertSingleShardOrderedIsRelayedVerbatim(t *testing.T) {
	h := newHarness(t)
	keys := keysOn(1, 3)
	reply := mustDoc(bson.D{{Key: "n", Value: 2}, {Key: "writeErrors", Value: bson.A{bson.D{{Key: "index", Value: 2}, {Key: "code", Value: 11000}}}},
		{Key: "opTime", Value: 1}, {Key: "ok", Value: 1.0}, {Key: "$clusterTime", Value: bson.D{}}})
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return reply, nil }
	r := h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(keys...)}})
	want := mustDoc(bson.D{{Key: "n", Value: 2}, {Key: "writeErrors", Value: bson.A{bson.D{{Key: "index", Value: 2}, {Key: "code", Value: 11000}}}},
		{Key: "ok", Value: 1.0}})
	if string(r) != string(want) {
		t.Fatalf("reply %v, want %v", r, want)
	}
	if !h.shards[1].calls()[0].cmd.Lookup("ordered").Boolean() {
		t.Fatal("ordered not forwarded as true")
	}
}

func TestOrderedMultiShardRejected(t *testing.T) {
	h := newHarness(t)
	k0, k1 := keysOn(0, 1)[0], keysOn(1, 1)[0]
	cases := []struct {
		cmd   bson.D
		issue string
	}{
		{bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(k0, k1)}}, "issues/6"},
		{bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(k0, k1)}, {Key: "ordered", Value: 1}}, "issues/6"},
		{bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{
			bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k0}}}, {Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}}},
			bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k1}}}, {Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}}},
		}}}, "issues/7"},
		{bson.D{{Key: "delete", Value: "users"}, {Key: "deletes", Value: bson.A{
			bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k0}}}, {Key: "limit", Value: 0}},
			bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k1}}}, {Key: "limit", Value: 0}},
		}}}, "issues/7"},
	}
	for _, c := range cases {
		r := h.do(c.cmd)
		if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), "ordered") ||
			!strings.Contains(errMsg(r), "targets 2 shards") || !strings.Contains(errMsg(r), c.issue) {
			t.Errorf("%v: %v", c.cmd[0], r)
		}
	}
	for s := range numShards {
		if n := len(h.shards[s].calls()); n != 0 {
			t.Fatalf("shard %d received %d writes for rejected batches", s, n)
		}
	}
}

func TestWriteParseErrors(t *testing.T) {
	h := newHarness(t)
	big := make(bson.A, MaxWriteBatchSize+1)
	for i := range big {
		big[i] = bson.D{}
	}
	cases := []struct {
		cmd  bson.D
		code int32
		msg  string
	}{
		{bson.D{{Key: "insert", Value: 5}}, mongoerr.CodeFailedToParse, "collection name"},
		{bson.D{{Key: "insert", Value: "plain"}}, mongoerr.CodeFailedToParse, "requires a \"documents\" array"},
		{bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: 1}}, mongoerr.CodeFailedToParse, "array"},
		{bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{1}}}, mongoerr.CodeTypeMismatch, "documents[0] must be a document"},
		{bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{}}}, mongoerr.CodeInvalidOptions, "non-empty"},
		{bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: big}}, mongoerr.CodeInvalidOptions, "between 1 and 100000"},
		{bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{}}}, {Key: "ordered", Value: "yes"}}, mongoerr.CodeTypeMismatch, "ordered must be a boolean"},
		{bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: bson.A{bson.D{{Key: shardKey, Value: 1}}, bson.D{{Key: "x", Value: 1}}}}}, mongoerr.CodeShardKeyNotFound, "documents[1]: document does not contain the shard key"},
		{bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: bson.A{bson.D{{Key: shardKey, Value: bson.A{1}}}}}}, mongoerr.CodeBadValue, "documents[0]: shard key values of BSON type array"},
		{bson.D{{Key: "update", Value: "plain"}}, mongoerr.CodeFailedToParse, "\"updates\""},
		{bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{bson.D{{Key: "u", Value: bson.D{}}}}}}, mongoerr.CodeFailedToParse, "updates[0]: the 'q' filter is required"},
		{bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: 1}}}}}, mongoerr.CodeFailedToParse, "'q' filter"},
		{bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: 1}}}}}}}, mongoerr.CodeFailedToParse, "missing required field 'u'"},
		{bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "u", Value: bson.D{}}}}}}, mongoerr.CodeShardKeyNotFound, "ambiguous"},
		{bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: 1}}}, {Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: shardKey, Value: 2}}}}}}}}}, mongoerr.CodeImmutableField, "updates[0]: update operator $set"},
		{bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: 1}}}, {Key: "u", Value: bson.D{}}, {Key: "collation", Value: bson.D{}}}}}}, mongoerr.CodeNotImplemented, "collation"},
		{bson.D{{Key: "delete", Value: "plain"}}, mongoerr.CodeFailedToParse, "\"deletes\""},
		{bson.D{{Key: "delete", Value: "users"}, {Key: "deletes", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: 1}}}}, bson.D{{Key: "q", Value: bson.D{}}}}}}, mongoerr.CodeShardKeyNotFound, "deletes[1]:"},
	}
	for _, c := range cases {
		r := h.do(c.cmd)
		if errCode(r) != c.code || !strings.Contains(errMsg(r), c.msg) {
			t.Errorf("%v: %v", c.cmd, r)
		}
	}
	for s := range numShards {
		if n := len(h.shards[s].calls()); n != 0 {
			t.Fatalf("shard %d received %d commands", s, n)
		}
	}
}

func TestUnshardedWritesGoToFirstShard(t *testing.T) {
	h := newHarness(t)
	cmds := []bson.D{
		{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{{Key: "a", Value: 1}}, bson.D{{Key: "a", Value: 2}}}}},
		{{Key: "update", Value: "plain"}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: bson.D{}}, {Key: "u", Value: bson.A{}}, {Key: "multi", Value: true}}}}},
		{{Key: "delete", Value: "plain"}, {Key: "deletes", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$gt", Value: 0}}}}}, {Key: "limit", Value: 0}}}}},
	}
	for _, c := range cmds {
		if r := h.do(c); !bsonutil.IsOK(r) {
			t.Fatalf("%v: %v", c, r)
		}
	}
	if len(h.shards[0].calls()) != 3 || len(h.shards[1].calls()) != 0 || len(h.shards[2].calls()) != 0 {
		t.Fatal("unsharded writes not sent to shard 1")
	}
}

func TestUpdateAndDeleteRouting(t *testing.T) {
	h := newHarness(t)
	k0, k2 := keysOn(0, 1)[0], keysOn(2, 1)[0]
	r := h.do(bson.D{{Key: "update", Value: "users"}, {Key: "ordered", Value: false}, {Key: "updates", Value: bson.A{
		bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k0}}}, {Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}}},
		bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: bson.D{{Key: "$eq", Value: k2}}}}}, {Key: "u", Value: bson.D{{Key: shardKey, Value: k2}}}, {Key: "upsert", Value: true}},
	}}})
	w := decode(t, r)
	if w.N != 2 || w.NModified == nil || *w.NModified != 0 {
		t.Fatalf("update reply %v", r)
	}
	if len(h.shards[0].calls()) != 1 || len(h.shards[2].calls()) != 1 || len(h.shards[1].calls()) != 0 {
		t.Fatal("updates misrouted")
	}
	r = h.do(bson.D{{Key: "delete", Value: "users"}, {Key: "ordered", Value: false}, {Key: "deletes", Value: bson.A{
		bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k2}}}, {Key: "limit", Value: 1}},
		bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k0}}}, {Key: "limit", Value: 0}},
	}}})
	if w := decode(t, r); w.N != 2 || w.NModified != nil {
		t.Fatalf("delete reply %v", r)
	}
	if len(h.shards[0].calls()) != 2 || len(h.shards[2].calls()) != 2 {
		t.Fatal("deletes misrouted")
	}
}

func TestMergeRemapsIndexes(t *testing.T) {
	h := newHarness(t)
	k0 := keysOn(0, 2)
	k1 := keysOn(1, 2)
	// Client batch: [k0[0], k1[0], k0[1], k1[1]].
	// Shard 0 gets client indexes 0 and 2; shard 1 gets 1 and 3.
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "n", Value: 1}, {Key: "nModified", Value: 1}, {Key: "upserted", Value: bson.A{
			bson.D{{Key: "index", Value: 1}, {Key: "_id", Value: "u2"}},
		}}, {Key: "ok", Value: 1.0}}), nil
	}
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "n", Value: int64(1)}, {Key: "nModified", Value: 0.0}, {Key: "writeErrors", Value: bson.A{
			bson.D{{Key: "index", Value: 1}, {Key: "code", Value: 11000}, {Key: "codeName", Value: "DuplicateKey"}, {Key: "errmsg", Value: "dup"}, {Key: "keyValue", Value: bson.D{{Key: "_id", Value: 9}}}},
			bson.D{{Key: "index", Value: 0}, {Key: "code", Value: 2}, {Key: "errmsg", Value: "bad"}},
		}}, {Key: "upserted", Value: bson.A{bson.D{{Key: "index", Value: int64(0)}, {Key: "_id", Value: "u1"}}}}, {Key: "ok", Value: 1}}), nil
	}
	upd := func(k int64) bson.D {
		return bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k}}}, {Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "a", Value: 1}}}}}, {Key: "upsert", Value: true}}
	}
	r := h.do(bson.D{{Key: "update", Value: "users"}, {Key: "ordered", Value: false},
		{Key: "updates", Value: bson.A{upd(k0[0]), upd(k1[0]), upd(k0[1]), upd(k1[1])}}})
	w := decode(t, r)
	if w.N != 2 || *w.NModified != 1 {
		t.Fatalf("counts: %v", r)
	}
	if len(w.Upserted) != 2 || w.Upserted[0].Index != 1 || w.Upserted[0].ID != "u1" || w.Upserted[1].Index != 2 || w.Upserted[1].ID != "u2" {
		t.Fatalf("upserted: %+v", w.Upserted)
	}
	if len(w.WriteErrors) != 2 || w.WriteErrors[0].Index != 1 || w.WriteErrors[0].Code != 2 ||
		w.WriteErrors[1].Index != 3 || w.WriteErrors[1].Code != 11000 || w.WriteErrors[1].CodeName != "DuplicateKey" ||
		w.WriteErrors[1].KeyValue["_id"] != int32(9) {
		t.Fatalf("writeErrors: %+v", w.WriteErrors)
	}
}

func TestMergeShardFailures(t *testing.T) {
	h := newHarness(t)
	keys := append(keysOn(0, 1), append(keysOn(1, 2), keysOn(2, 2)...)...)
	// Shard 1 (index 1) replies {ok: 0}; shard 2 is unreachable.
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "not primary"}, {Key: "code", Value: 10107}, {Key: "codeName", Value: "NotWritablePrimary"}}), nil
	}
	h.shards[2].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return nil, mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: connection refused")
	}
	r := h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(keys...)}, {Key: "ordered", Value: false}})
	w := decode(t, r)
	if w.OK != 1 || w.N != 1 || len(w.WriteErrors) != 4 {
		t.Fatalf("reply %v", r)
	}
	for i, we := range w.WriteErrors {
		if we.Index != i+1 {
			t.Errorf("writeErrors[%d].index = %d", i, we.Index)
		}
		switch i {
		case 0, 1:
			if we.Code != 10107 || we.CodeName != "NotWritablePrimary" || we.Errmsg != "shard s2: not primary" {
				t.Errorf("writeErrors[%d] = %+v", i, we)
			}
		default:
			if we.Code != mongoerr.CodeHostUnreachable || we.CodeName != "HostUnreachable" || we.Errmsg != "shard s3: unavailable: connection refused" {
				t.Errorf("writeErrors[%d] = %+v", i, we)
			}
		}
	}
}

func TestFastPathTransportError(t *testing.T) {
	h := newHarness(t)
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("eof") }
	r := h.do(bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{}}}})
	if errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s1: eof" {
		t.Fatalf("reply %v", r)
	}
}

func TestFailureWithoutCodeFields(t *testing.T) {
	h := newHarness(t)
	k0, k1 := keysOn(0, 1)[0], keysOn(1, 1)[0]
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 0}, {Key: "errmsg", Value: "odd"}}), nil
	}
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: mongoerr.CodeBadValue}}), nil
	}
	r := h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(k0, k1)}, {Key: "ordered", Value: false}})
	w := decode(t, r)
	if len(w.WriteErrors) != 2 || w.WriteErrors[0].Code != mongoerr.CodeInternalError || w.WriteErrors[0].CodeName != "InternalError" ||
		w.WriteErrors[1].Code != mongoerr.CodeBadValue || w.WriteErrors[1].CodeName != "BadValue" || w.WriteErrors[1].Errmsg != "shard s2: " {
		t.Fatalf("reply %v", r)
	}
}

func TestMergeIgnoresMalformedEntries(t *testing.T) {
	h := newHarness(t)
	k0, k1 := keysOn(0, 1)[0], keysOn(1, 1)[0]
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "n", Value: "x"}, {Key: "writeErrors", Value: 1}, {Key: "ok", Value: 1}}), nil
	}
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "writeErrors", Value: bson.A{1, bson.D{{Key: "index", Value: 5}}, bson.D{{Key: "index", Value: -1}}, bson.D{}}}, {Key: "ok", Value: 1}}), nil
	}
	r := h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(k0, k1)}, {Key: "ordered", Value: false}})
	if w := decode(t, r); w.N != 0 || len(w.WriteErrors) != 0 || w.OK != 1 {
		t.Fatalf("reply %v", r)
	}
}

func TestWriteConcernErrors(t *testing.T) {
	h := newHarness(t)
	k0, k1, k2 := keysOn(0, 1)[0], keysOn(1, 1)[0], keysOn(2, 1)[0]
	wce := func(msg string) func(int, bsoncore.Document) (bsoncore.Document, error) {
		return func(int, bsoncore.Document) (bsoncore.Document, error) {
			return mustDoc(bson.D{{Key: "n", Value: 1}, {Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 64},
				{Key: "codeName", Value: "WriteConcernFailed"}, {Key: "errmsg", Value: msg}, {Key: "errInfo", Value: bson.D{{Key: "wtimeout", Value: true}}}}}, {Key: "ok", Value: 1}}), nil
		}
	}
	h.shards[0].run = wce("timeout A")
	r := h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(k0, k1)}, {Key: "ordered", Value: false}})
	w := decode(t, r)
	if w.N != 2 || w.WriteConcernError == nil || w.WriteConcernError.Errmsg != "timeout A" || w.WriteConcernError.Code != 64 {
		t.Fatalf("single wce: %v", r)
	}
	if _, ok := bsonutil.Lookup(r.Lookup("writeConcernError").Document(), "errInfo"); !ok {
		t.Fatal("single writeConcernError not relayed verbatim")
	}
	h.shards[2].run = wce("timeout C")
	r = h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: userDocs(k0, k1, k2)}, {Key: "ordered", Value: false}})
	w = decode(t, r)
	if w.N != 3 || w.WriteConcernError == nil || w.WriteConcernError.Code != 64 || w.WriteConcernError.CodeName != "WriteConcernFailed" ||
		w.WriteConcernError.Errmsg != "write concern errors on multiple shards: shard s1: timeout A; shard s3: timeout C" {
		t.Fatalf("merged wce: %v", r)
	}
}

func TestLargeCounts(t *testing.T) {
	h := newHarness(t)
	k0, k1 := keysOn(0, 1)[0], keysOn(1, 1)[0]
	big := func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "n", Value: int64(1) << 31}, {Key: "ok", Value: 1}}), nil
	}
	h.shards[0].run, h.shards[1].run = big, big
	r := h.do(bson.D{{Key: "delete", Value: "users"}, {Key: "ordered", Value: false}, {Key: "deletes", Value: bson.A{
		bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k0}}}, {Key: "limit", Value: 0}},
		bson.D{{Key: "q", Value: bson.D{{Key: shardKey, Value: k1}}}, {Key: "limit", Value: 0}},
	}}})
	if v := r.Lookup("n"); v.Type != bsoncore.TypeInt64 || v.Int64() != 1<<32 {
		t.Fatalf("n = %v", v)
	}
}

func TestChunking(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.MaxBatchBytes = 1000 })
	pad := strings.Repeat("x", 200)
	docs := bson.A{}
	for i := range 12 {
		docs = append(docs, bson.D{{Key: "i", Value: i}, {Key: "pad", Value: pad}})
	}
	r := h.do(bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: docs}, {Key: "comment", Value: "c"}})
	if w := decode(t, r); w.N != 12 || len(w.WriteErrors) != 0 {
		t.Fatalf("reply %v", r)
	}
	calls := h.shards[0].calls()
	if len(calls) < 3 {
		t.Fatalf("expected the batch to be split, got %d commands", len(calls))
	}
	next := int32(0)
	for _, c := range calls {
		if len(c.cmd) > 1000+200 {
			t.Errorf("chunk of %d bytes exceeds the limit", len(c.cmd))
		}
		if c.cmd.Lookup("comment").StringValue() != "c" || !c.cmd.Lookup("ordered").Boolean() {
			t.Errorf("options not forwarded: %v", c.cmd)
		}
		for _, d := range bsonutil.Values(c.cmd.Lookup("documents").Array()) {
			if got := d.Document().Lookup("i").Int32(); got != next {
				t.Fatalf("document order broken: got %d, want %d", got, next)
			}
			next++
		}
	}
}

func TestChunkingOversizedDocumentGetsOwnChunk(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.MaxBatchBytes = 100 })
	docs := bson.A{bson.D{{Key: "pad", Value: strings.Repeat("x", 500)}}, bson.D{{Key: "a", Value: 1}}}
	r := h.do(bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: docs}})
	if decode(t, r).N != 2 || len(h.shards[0].calls()) != 2 {
		t.Fatalf("reply %v, %d calls", r, len(h.shards[0].calls()))
	}
}

func TestChunkingOrderedStopsAtFirstError(t *testing.T) {
	pad := strings.Repeat("x", 200)
	docs := bson.A{}
	for i := range 12 {
		docs = append(docs, bson.D{{Key: "i", Value: i}, {Key: "pad", Value: pad}})
	}
	for _, mode := range []string{"writeError", "commandError"} {
		h := newHarness(t, func(o *Options) { o.MaxBatchBytes = 1000 })
		h.shards[0].run = func(i int, cmd bsoncore.Document) (bsoncore.Document, error) {
			n := opCount(cmd)
			if i == 1 {
				if mode == "writeError" {
					return mustDoc(bson.D{{Key: "n", Value: 1}, {Key: "writeErrors", Value: bson.A{
						bson.D{{Key: "index", Value: 1}, {Key: "code", Value: 11000}, {Key: "errmsg", Value: "dup"}}}}, {Key: "ok", Value: 1}}), nil
				}
				return mustDoc(bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 91}, {Key: "codeName", Value: "ShutdownInProgress"}, {Key: "errmsg", Value: "bye"}}), nil
			}
			return okN(n), nil
		}
		r := h.do(bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: docs}})
		calls := h.shards[0].calls()
		if len(calls) != 2 {
			t.Fatalf("%s: ordered batch continued after the failing chunk (%d commands)", mode, len(calls))
		}
		first := opCount(calls[0].cmd)
		w := decode(t, r)
		if len(w.WriteErrors) != 1 {
			t.Fatalf("%s: reply %v", mode, r)
		}
		if mode == "writeError" {
			if w.N != int64(first+1) || w.WriteErrors[0].Index != first+1 || w.WriteErrors[0].Code != 11000 {
				t.Fatalf("%s: reply %v", mode, r)
			}
		} else if w.N != int64(first) || w.WriteErrors[0].Index != first || w.WriteErrors[0].Code != 91 || w.WriteErrors[0].Errmsg != "shard s1: bye" {
			t.Fatalf("%s: reply %v", mode, r)
		}
	}
}

func TestChunkingUnorderedContinuesAfterErrors(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.MaxBatchBytes = 1000 })
	pad := strings.Repeat("x", 200)
	docs := bson.A{}
	for i := range 12 {
		docs = append(docs, bson.D{{Key: "i", Value: i}, {Key: "pad", Value: pad}})
	}
	h.shards[0].run = func(i int, cmd bsoncore.Document) (bsoncore.Document, error) {
		if i == 0 {
			return nil, errors.New("reset")
		}
		return okN(opCount(cmd)), nil
	}
	r := h.do(bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: docs}, {Key: "ordered", Value: false}})
	calls := h.shards[0].calls()
	first := opCount(calls[0].cmd)
	w := decode(t, r)
	if w.N != int64(12-first) || len(w.WriteErrors) != first {
		t.Fatalf("reply %v", r)
	}
	for i, we := range w.WriteErrors {
		if we.Index != i || we.Code != mongoerr.CodeInternalError || we.Errmsg != "shard s1: reset" {
			t.Fatalf("writeErrors[%d] = %+v", i, we)
		}
	}
}

func TestArrayIndex(t *testing.T) {
	for i, want := range map[int]string{0: "0", 9: "9", 10: "10", 99999: "99999"} {
		if got := arrayIndex(i); got != want {
			t.Errorf("arrayIndex(%d) = %q", i, got)
		}
	}
}

func BenchmarkRouteInsert(b *testing.B) {
	backends := []Backend{&fakeBackend{name: "a"}, &fakeBackend{name: "b"}, &fakeBackend{name: "c"}}
	r := New(backends, Options{ShardKeys: map[string]string{usersNS: shardKey}})
	docs := bson.A{}
	for i := range 100 {
		docs = append(docs, bson.D{{Key: shardKey, Value: int64(i)}, {Key: "payload", Value: strings.Repeat("x", 100)}})
	}
	cmd := mustDoc(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: docs}, {Key: "ordered", Value: false}, {Key: "$db", Value: testDB}})
	for b.Loop() {
		for _, be := range backends {
			be.(*fakeBackend).runs = nil
		}
		r.Handle(b.Context(), Request{Command: cmd})
	}
}

func BenchmarkRouteFind(b *testing.B) {
	r := New([]Backend{&fakeBackend{name: "a"}, &fakeBackend{name: "b"}}, Options{ShardKeys: map[string]string{usersNS: shardKey}})
	cmd := mustDoc(bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: bson.D{{Key: shardKey, Value: int64(42)}}}, {Key: "$db", Value: testDB}})
	for b.Loop() {
		for _, be := range r.shards {
			be.(*fakeBackend).runs = nil
		}
		r.Handle(b.Context(), Request{Command: cmd})
	}
}
