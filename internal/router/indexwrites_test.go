package router

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// createdReply is a shard's reply to a successful createIndexes.
var createdReply = mustDoc(bson.D{{Key: "numIndexesBefore", Value: int32(1)}, {Key: "numIndexesAfter", Value: int32(2)},
	{Key: "ok", Value: 1.0}, {Key: "operationTime", Value: bson.Timestamp{T: 1}}, {Key: "$clusterTime", Value: bson.D{}}})

// createdRelayed is createdReply as relayed to the client.
var createdRelayed = bson.D{{Key: "numIndexesBefore", Value: int32(1)}, {Key: "numIndexesAfter", Value: int32(2)},
	{Key: "ok", Value: 1.0}}

// errorReplyDoc is a shard's {ok: 0} reply.
func errorReplyDoc(code int32, codeName, msg string) bsoncore.Document {
	d := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: msg}, {Key: "code", Value: code}}
	if codeName != "" {
		d = append(d, bson.E{Key: "codeName", Value: codeName})
	}
	return mustDoc(append(d, bson.E{Key: "operationTime", Value: bson.Timestamp{T: 1}}))
}

// replyAll makes every shard of h reply with reply to every command.
func replyAll(h *harness, reply bsoncore.Document) {
	for _, s := range h.shards {
		s.run = func(int, bsoncore.Document) (bsoncore.Document, error) { return reply, nil }
	}
}

// replyWith makes shard i of h reply with reply to every command.
func replyWith(h *harness, i int, reply bsoncore.Document, err error) {
	h.shards[i].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return reply, err }
}

// requireReply fails the test unless reply equals want.
func requireReply(t *testing.T, what string, reply bsoncore.Document, want bson.D) {
	t.Helper()
	if got, w := bson.Raw(reply).String(), bson.Raw(mustDoc(want)).String(); got != w {
		t.Errorf("%s:\n  got  %s\n  want %s", what, got, w)
	}
}

func createCmd(coll string, specs ...bson.D) bson.D {
	a := bson.A{}
	for _, s := range specs {
		a = append(a, s)
	}
	return bson.D{{Key: "createIndexes", Value: coll}, {Key: "indexes", Value: a}}
}

func ixSpec(fields ...bson.E) bson.D { return fields }

func TestCreateIndexesUnsharded(t *testing.T) {
	h := newHarness(t)
	replyWith(h, 0, createdReply, nil)
	cmd := append(createCmd("plain", ixSpec(bson.E{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, bson.E{Key: "name", Value: "a_1"},
		bson.E{Key: "unique", Value: true}, bson.E{Key: "collation", Value: bson.D{{Key: "locale", Value: "fr"}}})),
		bson.E{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondary"}}})
	requireReply(t, "unsharded", h.do(cmd), createdRelayed)
	calls := h.shards[0].calls()
	if len(calls) != 1 || calls[0].db != testDB || calls[0].rp.Mode() != readpref.PrimaryMode {
		t.Fatalf("calls %+v", calls)
	}
	if _, ok := bsonutil.Lookup(calls[0].cmd, "$db"); ok {
		t.Errorf("$db forwarded: %v", calls[0].cmd)
	}
	if _, ok := bsonutil.Lookup(calls[0].cmd, "$readPreference"); ok {
		t.Errorf("$readPreference forwarded: %v", calls[0].cmd)
	}
	// A collection name that isn't a string is left for the first shard to
	// reject.
	replyWith(h, 0, errorReplyDoc(14, "TypeMismatch", "bad"), nil)
	r := h.do(bson.D{{Key: "createIndexes", Value: 1}, {Key: "indexes", Value: bson.A{}}})
	if errCode(r) != 14 || errMsg(r) != "bad" {
		t.Errorf("non-string name: %v", bson.Raw(r))
	}
	if n := len(h.shards[1].calls()) + len(h.shards[2].calls()); n != 0 {
		t.Errorf("other shards received %d commands", n)
	}
	// Transport errors name the shard.
	replyWith(h, 0, nil, mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: x"))
	r = h.do(createCmd("plain", ixSpec(bson.E{Key: "key", Value: bson.D{{Key: "a", Value: 1}}})))
	if errCode(r) != mongoerr.CodeHostUnreachable || errMsg(r) != "shard s1: unavailable: x" {
		t.Errorf("transport error: %v", bson.Raw(r))
	}
}

func TestCreateIndexesSharded(t *testing.T) {
	h := newHarness(t)
	replyAll(h, createdReply)
	cmd := append(createCmd("users", ixSpec(bson.E{Key: "key", Value: bson.D{{Key: "a", Value: 1}}})),
		bson.E{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}, bson.E{Key: "commitQuorum", Value: "majority"})
	requireReply(t, "sharded", h.do(cmd), bson.D{
		{Key: "raw", Value: bson.D{{Key: "s1", Value: createdRelayed}, {Key: "s2", Value: createdRelayed}, {Key: "s3", Value: createdRelayed}}},
		{Key: "ok", Value: 1.0}})
	want := forwardable(mustDoc(append(cmd, bson.E{Key: "$db", Value: testDB})))
	for i, s := range h.shards {
		calls := s.calls()
		if len(calls) != 1 || string(calls[0].cmd) != string(want) || calls[0].rp.Mode() != readpref.PrimaryMode {
			t.Errorf("shard %d received %+v", i+1, calls)
		}
	}
}

func TestIndexCommandsWriteConcernErrors(t *testing.T) {
	h := newHarness(t)
	replyAll(h, createdReply)
	wce := func(code int32, extra ...bson.E) bsoncore.Document {
		w := append(bson.D{{Key: "code", Value: code}, {Key: "errmsg", Value: "waiting"}}, extra...)
		return mustDoc(bson.D{{Key: "ok", Value: 1.0}, {Key: "writeConcernError", Value: w}})
	}
	// The first shard's writeConcernError is reported, naming the shard.
	replyWith(h, 1, wce(64, bson.E{Key: "errInfo", Value: bson.D{{Key: "x", Value: 1}}}), nil)
	replyWith(h, 2, wce(100), nil)
	r := h.do(createCmd("users", ixSpec(bson.E{Key: "key", Value: bson.D{{Key: "a", Value: 1}}})))
	got, _ := bsonutil.Lookup(r, "writeConcernError")
	requireReply(t, "write concern error", got.Document(), bson.D{{Key: "code", Value: int32(64)},
		{Key: "errInfo", Value: bson.D{{Key: "x", Value: 1}}}, {Key: "errmsg", Value: "shard s2: waiting"}})
	if !bsonutil.IsOK(r) {
		t.Errorf("not ok: %v", bson.Raw(r))
	}
	// A state-change code is neutralized.
	replyWith(h, 1, wce(189), nil)
	r = h.do(bson.D{{Key: "dropIndexes", Value: "users"}, {Key: "index", Value: "a_1"}})
	got, _ = bsonutil.Lookup(r, "writeConcernError")
	if c, _, msg := errorFields(got.Document()); c != codeWriteConcernFailed || msg != "shard s2: waiting ( 189)" {
		t.Errorf("state change: %v", bson.Raw(r))
	}
	// A writeConcernError that isn't a document is ignored: the next
	// shard's is reported.
	replyWith(h, 1, mustDoc(bson.D{{Key: "ok", Value: 1.0}, {Key: "writeConcernError", Value: 1}}), nil)
	r = h.do(bson.D{{Key: "dropIndexes", Value: "users"}, {Key: "index", Value: "a_1"}})
	got, _ = bsonutil.Lookup(r, "writeConcernError")
	if c, _, msg := errorFields(got.Document()); c != 100 || msg != "shard s3: waiting" || !bsonutil.IsOK(r) {
		t.Errorf("non-document: %v", bson.Raw(r))
	}
}

func TestCreateIndexesSpecChecks(t *testing.T) {
	h := newHarness(t)
	replyAll(h, createdReply)
	key := func(fields ...bson.E) bson.E { return bson.E{Key: "key", Value: bson.D(fields)} }
	a, userID := bson.E{Key: "a", Value: 1}, bson.E{Key: "userId", Value: 1}
	unique := func(v any) bson.E { return bson.E{Key: "unique", Value: v} }
	accepted := []bson.D{
		createCmd("users", ixSpec(key(a))),
		createCmd("users", ixSpec(key(a), unique(false))),
		createCmd("users", ixSpec(key(a), unique(int32(0)))),
		createCmd("users", ixSpec(key(a), unique(int64(0)))),
		createCmd("users", ixSpec(key(a), unique(0.0))),
		createCmd("users", ixSpec(key(a), unique(math.Copysign(0, -1)))),
		createCmd("users", ixSpec(key(a), unique(nil))),
		createCmd("users", ixSpec(key(a), unique(bson.NewDecimal128(0, 0)))),
		createCmd("users", ixSpec(key(userID), unique(true))),
		createCmd("users", ixSpec(key(a, userID), unique(true))),
		createCmd("users", ixSpec(key(userID, a), unique(int32(1)))),
		createCmd("events", ixSpec(key(bson.E{Key: "_id", Value: 1}, a), unique(true))),
		// Not arrays or documents: left for the shards to reject.
		{{Key: "createIndexes", Value: "users"}, {Key: "indexes", Value: bson.D{{Key: "key", Value: bson.D{a}}, {Key: "unique", Value: true}}}},
		{{Key: "createIndexes", Value: "users"}, {Key: "indexes", Value: bson.A{1, "x"}}},
		{{Key: "createIndexes", Value: "users"}},
	}
	for _, cmd := range accepted {
		if r := h.do(cmd); !bsonutil.IsOK(r) {
			t.Errorf("%v: %v", cmd, bson.Raw(r))
		}
	}
	calls := 0
	for _, s := range h.shards {
		calls += len(s.calls())
	}
	if calls != len(accepted)*numShards {
		t.Fatalf("%d calls for %d accepted commands", calls, len(accepted))
	}
	uniqueErr := func(k string) string {
		return "cannot create unique index " + k + " on sharded collection app.users (indexes.1): the index key must " +
			`include the shard key "userId", because each cluster can only enforce uniqueness among its own documents`
	}
	rejected := []struct {
		cmd  bson.D
		code int32
		msg  string
	}{
		{createCmd("users", ixSpec(key(a)), ixSpec(key(a), bson.E{Key: "name", Value: "x"}, bson.E{Key: "name", Value: "y"})),
			mongoerr.CodeIDLDuplicateField, "BSON field 'createIndexes.indexes.1.name' is a duplicate field"},
		{createCmd("users", ixSpec(key(a), unique(false), unique(true))),
			mongoerr.CodeIDLDuplicateField, "BSON field 'createIndexes.indexes.0.unique' is a duplicate field"},
		{createCmd("users", ixSpec(key(userID), key(a), unique(true))),
			mongoerr.CodeIDLDuplicateField, "BSON field 'createIndexes.indexes.0.key' is a duplicate field"},
		{createCmd("users", ixSpec(key(a)), ixSpec(key(a), bson.E{Key: "collation", Value: bson.D{{Key: "locale", Value: "simple"}}})),
			mongoerr.CodeNotImplemented, "shardshim v1 does not support an index collation on sharded collection app.users (indexes.1): " +
				"queries on sharded collections cannot specify a collation, so they could not use the index for strings, and a " +
				"unique index with a collation could not be enforced across clusters"},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(a), unique(true))), mongoerr.CodeCannotCreateIndex, uniqueErr(`{"a": {"$numberInt":"1"}}`)},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(a), unique(int32(1)))), mongoerr.CodeCannotCreateIndex, uniqueErr(`{"a": {"$numberInt":"1"}}`)},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(a), unique(int64(-1)))), mongoerr.CodeCannotCreateIndex, ""},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(a), unique(math.NaN()))), mongoerr.CodeCannotCreateIndex, ""},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(a), unique("yes"))), mongoerr.CodeCannotCreateIndex, ""},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(a), unique(bson.D{}))), mongoerr.CodeCannotCreateIndex, ""},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(a), unique(bson.NewDecimal128(0, 1)))), mongoerr.CodeCannotCreateIndex, ""},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(bson.E{Key: "userId.x", Value: 1}), unique(true))), mongoerr.CodeCannotCreateIndex, ""},
		{createCmd("users", ixSpec(key(userID)), ixSpec(key(bson.E{Key: "$**", Value: 1}), unique(true))), mongoerr.CodeCannotCreateIndex, ""},
		{createCmd("users", ixSpec(key(userID)), ixSpec(bson.E{Key: "key", Value: "userId"}, unique(true))), mongoerr.CodeCannotCreateIndex,
			uniqueErr(`"userId"`)},
		{createCmd("users", ixSpec(key(userID)), ixSpec(bson.E{Key: "name", Value: "n"}, unique(true))), mongoerr.CodeCannotCreateIndex,
			uniqueErr("(missing)")},
		{createCmd("events", ixSpec(key(a)), ixSpec(key(a), unique(true))), mongoerr.CodeCannotCreateIndex, `shard key "_id"`},
		// Duplicated top-level fields, as for every routed command.
		{append(createCmd("users", ixSpec(key(a))), bson.E{Key: "maxTimeMS", Value: 1}, bson.E{Key: "maxTimeMS", Value: 2}),
			mongoerr.CodeIDLDuplicateField, "BSON field 'createIndexes.maxTimeMS' is a duplicate field"},
		{append(createCmd("plain", ixSpec(key(a))), bson.E{Key: "indexes", Value: bson.A{}}),
			mongoerr.CodeIDLDuplicateField, "BSON field 'createIndexes.indexes' is a duplicate field"},
	}
	for _, c := range rejected {
		r := h.do(c.cmd)
		if errCode(r) != c.code || !strings.Contains(errMsg(r), c.msg) || bsonutil.IsOK(r) {
			t.Errorf("%v: %v", c.cmd, bson.Raw(r))
		}
		if c.code == mongoerr.CodeCannotCreateIndex && errMsg(r) == "" {
			t.Errorf("%v: no message", c.cmd)
		}
	}
	after := 0
	for _, s := range h.shards {
		after += len(s.calls())
	}
	if after != calls {
		t.Fatalf("rejected commands reached the shards (%d calls)", after-calls)
	}
}

func TestCreateIndexesFailures(t *testing.T) {
	conflict := errorReplyDoc(86, "IndexKeySpecsConflict", "conflict")
	conflictRelayed := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "conflict"}, {Key: "code", Value: int32(86)},
		{Key: "codeName", Value: "IndexKeySpecsConflict"}}
	unreachable := mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: x")
	cmd := createCmd("users", ixSpec(bson.E{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}))
	hint := "The indexes may now exist on some clusters only (listIndexes reports them in inconsistentIndexes). " +
		buildMayBeRunning

	// The same error everywhere: nothing changed, and the reply is the
	// first shard's, like one server's.
	h := newHarness(t)
	replyAll(h, conflict)
	requireReply(t, "same error everywhere", h.do(cmd), conflictRelayed)

	// The same error on the shards that failed, but others succeeded.
	h = newHarness(t)
	replyAll(h, createdReply)
	replyWith(h, 1, conflict, nil)
	replyWith(h, 2, conflict, nil)
	requireReply(t, "partial failure", h.do(cmd), bson.D{{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: "createIndexes on sharded collection app.users failed on 2 of 3 clusters: shard s2: conflict (code 86); " +
			"shard s3: conflict (code 86). " + hint},
		{Key: "code", Value: int32(86)}, {Key: "codeName", Value: "IndexKeySpecsConflict"},
		{Key: "raw", Value: bson.D{{Key: "s1", Value: createdRelayed}, {Key: "s2", Value: conflictRelayed}, {Key: "s3", Value: conflictRelayed}}}})

	// Different errors, a transport error, a state-change code, and replies
	// without a code or a code name; no shard succeeded.
	h = newHarness(t)
	replyWith(h, 0, errorReplyDoc(40333, "", "build in progress"), nil)
	replyWith(h, 1, nil, unreachable)
	replyWith(h, 2, errorReplyDoc(189, "PrimarySteppedDown", "stepped down"), nil)
	r := h.do(cmd)
	requireReply(t, "mixed failures", r, bson.D{{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: "createIndexes on sharded collection app.users failed on 3 of 3 clusters: shard s1: build in progress " +
			"(code 40333); shard s2: unavailable: x (code 6); shard s3 is not available: stepped down (PrimarySteppedDown 189) (code 6). " + hint},
		{Key: "code", Value: int32(40333)}, {Key: "codeName", Value: "UnknownError"},
		{Key: "raw", Value: bson.D{
			{Key: "s1", Value: bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "build in progress"}, {Key: "code", Value: int32(40333)}}},
			{Key: "s2", Value: bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s2: unavailable: x"}, {Key: "code", Value: int32(6)},
				{Key: "codeName", Value: "HostUnreachable"}}},
			{Key: "s3", Value: bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s3 is not available: stepped down (PrimarySteppedDown 189)"},
				{Key: "code", Value: int32(6)}, {Key: "codeName", Value: "HostUnreachable"}}}}}})

	// A transport error on the first failed shard sets the code; a reply
	// without a code is an InternalError.
	h = newHarness(t)
	replyWith(h, 0, nil, unreachable)
	replyWith(h, 1, mustDoc(bson.D{{Key: "ok", Value: 0.0}}), nil)
	replyWith(h, 2, createdReply, nil)
	r = h.do(cmd)
	if errCode(r) != mongoerr.CodeHostUnreachable || !strings.Contains(errMsg(r), "failed on 2 of 3 clusters: shard s1: "+
		"unavailable: x (code 6); shard s2:  (code 1). ") {
		t.Errorf("transport error first: %v", bson.Raw(r))
	}
	if v, _ := bsonutil.Lookup(r, "codeName"); v.StringValue() != "HostUnreachable" {
		t.Errorf("code name: %v", bson.Raw(r))
	}

	// The same transport error everywhere is not "nothing changed": the
	// shards may have received the command.
	h = newHarness(t)
	for i := range h.shards {
		replyWith(h, i, nil, unreachable)
	}
	if r := h.do(cmd); !strings.Contains(errMsg(r), "failed on 3 of 3 clusters") {
		t.Errorf("transport errors everywhere: %v", bson.Raw(r))
	}
}

func TestCreateIndexesTimeouts(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.IndexBuildTimeout = 20 * time.Millisecond; o.Timeout = time.Hour })
	h.r.shards[0] = &blockingBackend{fakeBackend: h.shards[0]}
	want := "shard s1: no reply within the index build timeout of 20ms. " + buildMayBeRunning
	key := bson.E{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}
	// Unsharded; maxTimeMS values that don't override the timeout.
	for _, mt := range []any{nil, int32(0), int32(-1), "x", 1.5, int64(math.MaxInt32) + 1} {
		cmd := createCmd("plain", ixSpec(key))
		if mt != nil {
			cmd = append(cmd, bson.E{Key: "maxTimeMS", Value: mt})
		}
		r := h.do(cmd)
		if errCode(r) != mongoerr.CodeNetworkTimeout || errMsg(r) != want {
			t.Errorf("maxTimeMS %v: %v", mt, bson.Raw(r))
		}
	}
	// Sharded.
	r := h.do(createCmd("users", ixSpec(key)))
	if errCode(r) != mongoerr.CodeNetworkTimeout || !strings.Contains(errMsg(r),
		"failed on 1 of 3 clusters: shard s1: no reply within the index build timeout of 20ms (code 89). The indexes may now") {
		t.Errorf("sharded: %v", bson.Raw(r))
	}
	// maxTimeMS overrides the timeout, plus a grace period.
	start := time.Now()
	r = h.do(append(createCmd("plain", ixSpec(key)), bson.E{Key: "maxTimeMS", Value: 5.0}))
	if errMsg(r) != "shard s1: no reply within the command's maxTimeMS of 5 ms (plus 1s). "+buildMayBeRunning {
		t.Errorf("maxTimeMS: %v", bson.Raw(r))
	}
	if d := time.Since(start); d < time.Second+5*time.Millisecond || d > 3*time.Second {
		t.Errorf("maxTimeMS of 5 ms timed out after %s", d)
	}
	// The backend timeout doesn't apply to createIndexes, and other
	// commands don't use the index build timeout.
	h = newHarness(t, func(o *Options) { o.IndexBuildTimeout = time.Hour; o.Timeout = 20 * time.Millisecond })
	h.r.shards[0] = &blockingBackend{fakeBackend: h.shards[0]}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bsoncore.Document, 1)
	go func() {
		cmd := mustDoc(append(createCmd("plain", ixSpec(key)), bson.E{Key: "$db", Value: testDB}))
		done <- h.r.Handle(ctx, Request{Command: cmd})
	}()
	select {
	case r := <-done:
		t.Fatalf("createIndexes ended after the backend timeout: %v", bson.Raw(r))
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	if r := <-done; errCode(r) != mongoerr.CodeHostUnreachable {
		t.Errorf("cancelled createIndexes: %v", bson.Raw(r))
	}
	r = h.do(bson.D{{Key: "dropIndexes", Value: "plain"}, {Key: "index", Value: "a_1"}})
	if errMsg(r) != "shard s1: no reply within the backend timeout of 20ms" {
		t.Errorf("dropIndexes: %v", bson.Raw(r))
	}
	if b := h.r.shards[0].(*blockingBackend); b.hadDeadline.Load() {
		t.Error("the backend context had a deadline")
	}
}

func TestDropIndexesUnsharded(t *testing.T) {
	h := newHarness(t)
	replyWith(h, 0, errorReplyDoc(27, "IndexNotFound", "index not found with name [x]"), nil)
	r := h.do(bson.D{{Key: "dropIndexes", Value: "plain"}, {Key: "index", Value: "x"}})
	requireReply(t, "unsharded", r, bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "index not found with name [x]"},
		{Key: "code", Value: int32(27)}, {Key: "codeName", Value: "IndexNotFound"}})
	r = h.do(bson.D{{Key: "dropIndexes", Value: bson.D{}}, {Key: "index", Value: "x"}})
	if errCode(r) != 27 {
		t.Errorf("non-string name: %v", bson.Raw(r))
	}
	if n := len(h.shards[1].calls()) + len(h.shards[2].calls()); n != 0 || len(h.shards[0].calls()) != 2 {
		t.Errorf("calls: %d on other shards", n)
	}
	r = h.do(bson.D{{Key: "dropIndexes", Value: "users"}, {Key: "index", Value: "x"}, {Key: "index", Value: "y"}})
	if errCode(r) != mongoerr.CodeIDLDuplicateField || errMsg(r) != "BSON field 'dropIndexes.index' is a duplicate field" {
		t.Errorf("duplicate: %v", bson.Raw(r))
	}
}

func TestDropIndexesSharded(t *testing.T) {
	dropped := mustDoc(bson.D{{Key: "nIndexesWas", Value: int32(2)}, {Key: "ok", Value: 1.0}})
	droppedRelayed := bson.D{{Key: "nIndexesWas", Value: int32(2)}, {Key: "ok", Value: 1.0}}
	notFound := errorReplyDoc(27, "IndexNotFound", "index not found with name [x]")
	notFoundRelayed := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "index not found with name [x]"},
		{Key: "code", Value: int32(27)}, {Key: "codeName", Value: "IndexNotFound"}}
	nsNotFound := errorReplyDoc(26, "NamespaceNotFound", "ns not found")
	nsNotFoundRelayed := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "ns not found"},
		{Key: "code", Value: int32(26)}, {Key: "codeName", Value: "NamespaceNotFound"}}
	drop := func(index any) bson.D {
		return bson.D{{Key: "dropIndexes", Value: "users"}, {Key: "index", Value: index}}
	}

	h := newHarness(t)
	replyAll(h, dropped)
	cmd := drop("x")
	requireReply(t, "dropped everywhere", h.do(cmd), bson.D{{Key: "raw", Value: bson.D{{Key: "s1", Value: droppedRelayed},
		{Key: "s2", Value: droppedRelayed}, {Key: "s3", Value: droppedRelayed}}}, {Key: "ok", Value: 1.0}})
	for i, s := range h.shards {
		if calls := s.calls(); len(calls) != 1 || calls[0].rp.Mode() != readpref.PrimaryMode || bsonutil.FirstKey(calls[0].cmd) != "dropIndexes" {
			t.Errorf("shard %d received %+v", i+1, calls)
		}
	}

	// Shards without the index or the collection count as done.
	for _, index := range []any{"x", bson.D{{Key: "x", Value: 1}}} {
		h = newHarness(t)
		replyWith(h, 0, nsNotFound, nil)
		replyWith(h, 1, dropped, nil)
		replyWith(h, 2, notFound, nil)
		requireReply(t, "some absent", h.do(drop(index)), bson.D{{Key: "raw", Value: bson.D{{Key: "s1", Value: nsNotFoundRelayed},
			{Key: "s2", Value: droppedRelayed}, {Key: "s3", Value: notFoundRelayed}}}, {Key: "ok", Value: 1.0}})
	}

	// Absent everywhere: the first IndexNotFound is relayed, or else the
	// first shard's NamespaceNotFound.
	h = newHarness(t)
	replyWith(h, 0, nsNotFound, nil)
	replyWith(h, 1, notFound, nil)
	replyWith(h, 2, notFound, nil)
	requireReply(t, "index absent everywhere", h.do(drop("x")), notFoundRelayed)
	h = newHarness(t)
	replyAll(h, nsNotFound)
	requireReply(t, "collection absent everywhere", h.do(drop("x")), nsNotFoundRelayed)

	// IndexNotFound for an index that isn't given by name or key pattern
	// is a failure (DocumentDB's reply to malformed commands).
	h = newHarness(t)
	replyWith(h, 0, dropped, nil)
	replyWith(h, 1, notFound, nil)
	replyWith(h, 2, notFound, nil)
	r := h.do(drop(int32(1)))
	if errCode(r) != 27 || !strings.Contains(errMsg(r), "dropIndexes on sharded collection app.users failed on 2 of 3 clusters: "+
		"shard s2: index not found with name [x] (code 27); shard s3: index not found with name [x] (code 27). The indexes may "+
		"already be dropped on some clusters (listIndexes reports them in inconsistentIndexes). dropIndexes is safe to rerun: "+
		"a cluster where an index no longer exists counts as done") {
		t.Errorf("non-name index: %v", bson.Raw(r))
	}
	// Absent shards and a uniform failure elsewhere: nothing was dropped.
	h = newHarness(t)
	replyWith(h, 0, nsNotFound, nil)
	replyWith(h, 1, errorReplyDoc(72, "InvalidOptions", "cannot drop _id index"), nil)
	replyWith(h, 2, errorReplyDoc(72, "InvalidOptions", "cannot drop _id index"), nil)
	requireReply(t, "uniform failure", h.do(drop("_id_")), bson.D{{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: "shard s2: cannot drop _id index"}, {Key: "code", Value: int32(72)}, {Key: "codeName", Value: "InvalidOptions"}})
	// Transport errors are failures.
	h = newHarness(t)
	replyWith(h, 0, nil, mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: x"))
	replyWith(h, 1, dropped, nil)
	replyWith(h, 2, dropped, nil)
	if r := h.do(drop("x")); errCode(r) != mongoerr.CodeHostUnreachable || !strings.Contains(errMsg(r), "failed on 1 of 3 clusters") {
		t.Errorf("transport error: %v", bson.Raw(r))
	}
}

func TestDropIndexesArrayOfNames(t *testing.T) {
	notFound := errorReplyDoc(27, "IndexNotFound", "index not found with name [b]")
	dropped := mustDoc(bson.D{{Key: "nIndexesWas", Value: int32(3)}, {Key: "ok", Value: 1.0}})
	list := func(names ...string) bsoncore.Document {
		batch := bson.A{}
		for _, n := range names {
			batch = append(batch, bson.D{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: n, Value: 1}}}, {Key: "name", Value: n}})
		}
		return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.users"},
			{Key: "firstBatch", Value: batch}}}, {Key: "ok", Value: 1.0}})
	}
	cmd := bson.D{{Key: "dropIndexes", Value: "users"}, {Key: "index", Value: bson.A{"a", "b"}}}
	// run sets shard 3's reply to dropIndexes and to the listIndexes that
	// follows it; shards 1 and 2 drop the indexes.
	run := func(listReply bsoncore.Document, listErr error, index any) (*harness, bsoncore.Document) {
		h := newHarness(t)
		replyWith(h, 0, dropped, nil)
		replyWith(h, 1, dropped, nil)
		h.shards[2].run = func(i int, c bsoncore.Document) (bsoncore.Document, error) {
			switch bsonutil.FirstKey(c) {
			case "dropIndexes":
				return notFound, nil
			case "listIndexes":
				return listReply, listErr
			}
			return okReply(), nil
		}
		c := cmd
		if index != nil {
			c = bson.D{{Key: "dropIndexes", Value: "users"}, {Key: "index", Value: index}}
		}
		return h, h.do(c)
	}
	succeeded := func(r bsoncore.Document) bool { return bsonutil.IsOK(r) }
	for _, c := range []struct {
		name    string
		list    bsoncore.Document
		listErr error
		index   any
		done    bool
	}{
		{"none of the names left", list("_id_", "c"), nil, nil, true},
		{"a name left", list("_id_", "b"), nil, nil, false},
		{"entries in the spec form", mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.users"},
			{Key: "firstBatch", Value: bson.A{bson.D{{Key: "spec", Value: bson.D{{Key: "name", Value: "a"}}}}, bson.D{{Key: "x", Value: 1}}}}}},
			{Key: "ok", Value: 1.0}}), nil, nil, false},
		{"collection gone", errorReplyDoc(26, "NamespaceNotFound", "ns not found"), nil, nil, true},
		{"empty list (DocumentDB, collection gone)", list(), nil, nil, true},
		{"listIndexes fails", errorReplyDoc(13, "Unauthorized", "no"), nil, nil, false},
		{"listIndexes unreachable", nil, mongoerr.New(mongoerr.CodeHostUnreachable, "x"), nil, false},
		{"invalid cursor", mustDoc(bson.D{{Key: "ok", Value: 1.0}}), nil, nil, false},
		{"a name that isn't a string", list(), nil, bson.A{"a", 1}, false},
	} {
		h, r := run(c.list, c.listErr, c.index)
		if succeeded(r) != c.done {
			t.Errorf("%s: %v", c.name, bson.Raw(r))
		}
		calls := h.shards[2].calls()
		wantCalls := 2
		if c.index != nil {
			wantCalls = 1
		}
		if len(calls) != wantCalls {
			t.Errorf("%s: shard 3 received %d commands", c.name, len(calls))
			continue
		}
		if wantCalls == 2 && (string(calls[1].cmd) != string(mustDoc(bson.D{{Key: "listIndexes", Value: "users"}})) ||
			calls[1].db != testDB || calls[1].rp.Mode() != readpref.PrimaryMode) {
			t.Errorf("%s: listIndexes call %+v", c.name, calls[1])
		}
	}
	// An open cursor is killed, and the shard counts as failed.
	open := mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(42)}, {Key: "ns", Value: "app.$cmd.listIndexes.users"},
		{Key: "firstBatch", Value: bson.A{}}}}, {Key: "ok", Value: 1.0}})
	h, r := run(open, nil, nil)
	if bsonutil.IsOK(r) {
		t.Errorf("open cursor: %v", bson.Raw(r))
	}
	if calls := h.shards[2].calls(); len(calls) != 3 || bsonutil.FirstKey(calls[2].cmd) != "killCursors" {
		t.Errorf("open cursor: calls %+v", calls)
	}
}

func TestTimeoutContext(t *testing.T) {
	ctx, cancel := timeoutContext(context.Background(), time.Millisecond, "test timeout")
	defer cancel()
	<-ctx.Done()
	if !timedOut(ctx) || context.Cause(ctx).Error() != "test timeout" {
		t.Errorf("cause %v", context.Cause(ctx))
	}
	ctx, cancel = timeoutContext(context.Background(), time.Hour, "test timeout")
	cancel()
	if timedOut(ctx) || ctx.Err() == nil {
		t.Errorf("cancelled: cause %v", context.Cause(ctx))
	}
}
