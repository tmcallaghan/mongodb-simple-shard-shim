package router

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func TestNewDefaults(t *testing.T) {
	r := New(nil, Options{})
	if r.opts.MaxBatchBytes != MaxBSONObjectSize || r.opts.Now == nil || r.opts.Logger == nil || r.opts.Timeout != time.Minute {
		t.Fatalf("defaults not applied: %+v", r.opts)
	}
}

func TestCommandEnvelopeErrors(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cases := []struct {
		cmd  bsoncore.Document
		db   string
		code int32
	}{
		{mustDoc(bson.D{}), "", mongoerr.CodeFailedToParse},
		{mustDoc(bson.D{{Key: "ping", Value: 1}}), "", mongoerr.CodeFailedToParse},
		{mustDoc(bson.D{{Key: "ping", Value: 1}, {Key: "$db", Value: 1}}), "", mongoerr.CodeTypeMismatch},
	}
	for _, c := range cases {
		reply := h.r.Handle(ctx, Request{Command: c.cmd, DB: c.db})
		if bsonutil.IsOK(reply) || errCode(reply) != c.code {
			t.Errorf("Handle(%v) = %v, want code %d", c.cmd, reply, c.code)
		}
	}
	// Legacy OP_QUERY commands carry the database outside the document.
	reply := h.r.Handle(ctx, Request{Command: mustDoc(bson.D{{Key: "ping", Value: 1}}), DB: "admin"})
	if !bsonutil.IsOK(reply) {
		t.Fatalf("ping with Request.DB failed: %v", reply)
	}
}

func TestSessionAndTransactionFieldsRejected(t *testing.T) {
	h := newHarness(t)
	lsid := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}
	cases := []struct {
		extra bson.E
		code  int32
		msg   string
	}{
		{bson.E{Key: "startTransaction", Value: true}, mongoerr.CodeCommandNotSupported, "two-phase commit"},
		{bson.E{Key: "autocommit", Value: false}, mongoerr.CodeCommandNotSupported, "transactions (autocommit)"},
		{bson.E{Key: "txnNumber", Value: int64(1)}, mongoerr.CodeInvalidOptions, "retryWrites=false"},
		{bson.E{Key: "lsid", Value: lsid}, mongoerr.CodeInvalidOptions, "logical sessions"},
	}
	for _, c := range cases {
		reply := h.do(bson.D{{Key: "find", Value: "plain"}, c.extra})
		if errCode(reply) != c.code || !strings.Contains(errMsg(reply), c.msg) {
			t.Errorf("%s: reply %v", c.extra.Key, reply)
		}
	}
	for _, name := range []string{"commitTransaction", "abortTransaction"} {
		reply := h.do(bson.D{{Key: name, Value: 1}})
		if errCode(reply) != mongoerr.CodeCommandNotSupported || !strings.Contains(errMsg(reply), "two-phase commit") {
			t.Errorf("%s: %v", name, reply)
		}
	}
	if n := len(h.shards[0].calls()); n != 0 {
		t.Fatalf("rejected commands reached a shard (%d calls)", n)
	}
}

func TestHello(t *testing.T) {
	now := time.UnixMilli(1700000000123)
	h := newHarness(t, func(o *Options) { o.Now = func() time.Time { return now } })
	for _, name := range []string{"hello", "isMaster", "ismaster"} {
		reply := h.do(bson.D{{Key: name, Value: 1}, {Key: "helloOk", Value: true}})
		var got struct {
			IsWritablePrimary   *bool         `bson:"isWritablePrimary"`
			IsMaster            *bool         `bson:"ismaster"`
			HelloOk             bool          `bson:"helloOk"`
			Msg                 string        `bson:"msg"`
			MaxBsonObjectSize   int32         `bson:"maxBsonObjectSize"`
			MaxMessageSizeBytes int32         `bson:"maxMessageSizeBytes"`
			MaxWriteBatchSize   int32         `bson:"maxWriteBatchSize"`
			LocalTime           bson.DateTime `bson:"localTime"`
			ConnectionID        int32         `bson:"connectionId"`
			MinWireVersion      int32         `bson:"minWireVersion"`
			MaxWireVersion      int32         `bson:"maxWireVersion"`
			ReadOnly            bool          `bson:"readOnly"`
			OK                  float64       `bson:"ok"`
			LogicalSessions     *int32        `bson:"logicalSessionTimeoutMinutes"`
		}
		if err := bson.Unmarshal(reply, &got); err != nil {
			t.Fatal(err)
		}
		if got.Msg != "isdbgrid" || got.OK != 1 || !got.HelloOk || got.MaxBsonObjectSize != 16*1024*1024 ||
			got.MaxMessageSizeBytes != 48000000 || got.MaxWriteBatchSize != 100000 || got.LocalTime != bson.DateTime(1700000000123) ||
			got.ConnectionID != 7 || got.MinWireVersion != 0 || got.MaxWireVersion != MaxWireVersion || got.ReadOnly {
			t.Errorf("%s: unexpected reply %+v", name, got)
		}
		if got.LogicalSessions != nil {
			t.Errorf("%s: logicalSessionTimeoutMinutes must not be advertised", name)
		}
		if name == "hello" {
			if got.IsWritablePrimary == nil || !*got.IsWritablePrimary || got.IsMaster != nil {
				t.Errorf("hello: primary fields %+v", got)
			}
		} else if got.IsMaster == nil || !*got.IsMaster || got.IsWritablePrimary != nil {
			t.Errorf("%s: primary fields %+v", name, got)
		}
	}
	if _, ok := bsonutil.Lookup(h.do(bson.D{{Key: "isMaster", Value: 1}}), "helloOk"); ok {
		t.Error("helloOk returned without being requested")
	}
	if _, ok := bsonutil.Lookup(h.do(bson.D{{Key: "isMaster", Value: 1}, {Key: "helloOk", Value: false}}), "helloOk"); ok {
		t.Error("helloOk returned for helloOk: false")
	}
}

func TestLocalCommands(t *testing.T) {
	h := newHarness(t)
	if r := h.do(bson.D{{Key: "ping", Value: 1}}); !bsonutil.IsOK(r) {
		t.Errorf("ping: %v", r)
	}
	if r := h.do(bson.D{{Key: "endSessions", Value: bson.A{}}}); !bsonutil.IsOK(r) {
		t.Errorf("endSessions: %v", r)
	}
	r := h.do(bson.D{{Key: "whatsmyuri", Value: 1}})
	if r.Lookup("you").StringValue() != "1.2.3.4:5" {
		t.Errorf("whatsmyuri: %v", r)
	}
	for _, name := range []string{"buildInfo", "buildinfo"} {
		r := h.do(bson.D{{Key: name, Value: 1}})
		if r.Lookup("version").StringValue() != CompatibleServerVersion || r.Lookup("shardshimVersion").StringValue() != "test" ||
			r.Lookup("versionArray", "0").Int32() != 7 || !bsonutil.IsOK(r) {
			t.Errorf("%s: %v", name, r)
		}
	}
}

func TestRejectedCommands(t *testing.T) {
	h := newHarness(t)
	cases := map[string]struct {
		code  int32
		issue int
		msg   string
	}{
		"createIndexes": {mongoerr.CodeCommandNotSupported, mongoerr.IssueIndexes, "indexes (createIndexes)"},
		"dropIndexes":   {mongoerr.CodeCommandNotSupported, mongoerr.IssueIndexes, "indexes (dropIndexes)"},
		"getMore":       {mongoerr.CodeCommandNotSupported, mongoerr.IssueCursors, "cursors (getMore)"},
		"killCursors":   {mongoerr.CodeCommandNotSupported, mongoerr.IssueCursors, "cursors (killCursors)"},
		"saslStart":     {mongoerr.CodeCommandNotSupported, mongoerr.IssueAuth, "authentication"},
		"saslContinue":  {mongoerr.CodeCommandNotSupported, mongoerr.IssueAuth, "authentication"},
		"authenticate":  {mongoerr.CodeCommandNotSupported, mongoerr.IssueAuth, "authentication"},
		"logout":        {mongoerr.CodeCommandNotSupported, mongoerr.IssueAuth, "authentication"},
		"count":         {mongoerr.CodeCommandNotFound, 0, "no such command: 'count'"},
		"findAndModify": {mongoerr.CodeCommandNotFound, 0, "supports: find, aggregate, insert"},
	}
	for name, c := range cases {
		r := h.do(bson.D{{Key: name, Value: "users"}})
		msg := errMsg(r)
		if bsonutil.IsOK(r) || errCode(r) != c.code || !strings.Contains(msg, c.msg) {
			t.Errorf("%s: %v", name, r)
		}
		if c.issue != 0 && !strings.Contains(msg, mongoerr.IssueURL) {
			t.Errorf("%s: no issue link in %q", name, msg)
		}
	}
}

func TestReservedAndCaseVariantDatabases(t *testing.T) {
	h := newHarness(t)
	for _, db := range []string{ReservedDatabase, "ShardShim_Meta"} {
		for _, name := range []string{"find", "aggregate", "insert", "update", "delete"} {
			cmd := mustDoc(bson.D{{Key: name, Value: "topology"}, {Key: "$db", Value: db}})
			r := h.r.Handle(context.Background(), Request{Command: cmd})
			if errCode(r) != mongoerr.CodeInvalidNamespace || !strings.Contains(errMsg(r), "reserved") {
				t.Errorf("%s on %s: %v", name, db, r)
			}
		}
	}
	for _, name := range []string{"find", "aggregate"} {
		r := h.r.Handle(context.Background(), Request{Command: mustDoc(bson.D{{Key: name, Value: "users"}, {Key: "$db", Value: "App"}})})
		if errCode(r) != mongoerr.CodeInvalidNamespace || !strings.Contains(errMsg(r), `"App" differs only in case from "app"`) {
			t.Errorf("%s on a case variant: %v", name, r)
		}
	}
	if n := len(h.shards[0].calls()) + len(h.shards[1].calls()) + len(h.shards[2].calls()); n != 0 {
		t.Fatalf("rejected commands reached the shards (%d calls)", n)
	}
	r := h.r.Handle(context.Background(), Request{Command: mustDoc(bson.D{{Key: "find", Value: "users"}, {Key: "$db", Value: "other"}})})
	if !bsonutil.IsOK(r) {
		t.Errorf("unrelated database: %v", r)
	}
}

func TestStateChangeErrorsAreNeutralized(t *testing.T) {
	h := newHarness(t)
	stepDown := mustDoc(bson.D{{Key: "ok", Value: 0}, {Key: "errmsg", Value: "not primary"}, {Key: "code", Value: 10107},
		{Key: "codeName", Value: "NotWritablePrimary"}, {Key: "topologyVersion", Value: bson.D{}}})
	h.shards[0].find = func(bsoncore.Document) (bsoncore.Document, error) { return stepDown, nil }
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return stepDown, nil }
	for _, cmd := range []bson.D{
		{{Key: "find", Value: "plain"}},
		{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{}}}},
	} {
		r := h.do(cmd)
		if errCode(r) != mongoerr.CodeHostUnreachable || errMsg(r) != "shard s1 is not available: not primary (NotWritablePrimary 10107)" {
			t.Errorf("%s: %v", cmd[0].Key, r)
		}
	}
	// Other errors are relayed unchanged (minus shard-specific fields).
	h.shards[0].find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}, {Key: "topologyVersion", Value: bson.D{}}}), nil
	}
	r := h.do(bson.D{{Key: "find", Value: "plain"}})
	if errCode(r) != 2 {
		t.Errorf("relayed: %v", r)
	}
	if _, ok := bsonutil.Lookup(r, "topologyVersion"); ok {
		t.Error("topologyVersion relayed")
	}
}

func TestStateChangeWriteConcernErrorsAreNeutralized(t *testing.T) {
	h := newHarness(t)
	wce := func(code int32) func(int, bsoncore.Document) (bsoncore.Document, error) {
		return func(int, bsoncore.Document) (bsoncore.Document, error) {
			return mustDoc(bson.D{{Key: "n", Value: 1}, {Key: "writeConcernError", Value: bson.D{{Key: "code", Value: code},
				{Key: "codeName", Value: "X"}, {Key: "errmsg", Value: "m"}}}, {Key: "ok", Value: 1}}), nil
		}
	}
	h.shards[0].run = wce(91)
	r := h.do(bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{}}}})
	w := decode(t, r)
	if w.N != 1 || w.WriteConcernError == nil || w.WriteConcernError.Code != 64 || w.WriteConcernError.Errmsg != "shard s1: m (X 91)" {
		t.Fatalf("fast path: %v", r)
	}
	h.shards[0].run = wce(100)
	r = h.do(bson.D{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{}}}})
	if decode(t, r).WriteConcernError.Code != 100 {
		t.Fatalf("other code changed: %v", r)
	}
	// Merged replies.
	h.shards[0].run, h.shards[1].run = wce(189), wce(189)
	k0, k1 := keysOn(0, 1)[0], keysOn(1, 1)[0]
	r = h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: bson.A{
		bson.D{{Key: shardKey, Value: k0}}, bson.D{{Key: shardKey, Value: k1}}}}, {Key: "ordered", Value: false}})
	if w := decode(t, r); w.WriteConcernError == nil || w.WriteConcernError.Code != 64 {
		t.Fatalf("merged: %v", r)
	}
	h.shards[1].run = nil
	r = h.do(bson.D{{Key: "insert", Value: "users"}, {Key: "documents", Value: bson.A{
		bson.D{{Key: shardKey, Value: k0}}, bson.D{{Key: shardKey, Value: k1}}}}, {Key: "ordered", Value: false}})
	if w := decode(t, r); w.WriteConcernError == nil || w.WriteConcernError.Code != 64 || w.WriteConcernError.Errmsg != "shard s1: m (X 189)" {
		t.Fatalf("merged single: %v", r)
	}
}

func TestFindRouting(t *testing.T) {
	h := newHarness(t)
	for _, key := range []any{int32(1), int64(2), "abc", 3.0, bson.D{{Key: "$eq", Value: "x"}}} {
		want := 0
		if d, ok := key.(bson.D); ok {
			want = shardFor(d[0].Value)
		} else {
			want = shardFor(key)
		}
		before := len(h.shards[want].calls())
		r := h.do(bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: bson.D{{Key: shardKey, Value: key}}},
			{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondaryPreferred"}}}, {Key: "$clusterTime", Value: bson.D{}}})
		if !bsonutil.IsOK(r) {
			t.Fatalf("find %v: %v", key, r)
		}
		calls := h.shards[want].calls()
		if len(calls) != before+1 {
			t.Fatalf("find %v did not reach shard %d", key, want)
		}
		c := calls[len(calls)-1]
		if c.db != testDB || c.ns != usersNS || c.rp.Mode() != readpref.SecondaryPreferredMode {
			t.Errorf("call %+v", c)
		}
		for _, f := range []string{"$db", "$readPreference", "$clusterTime"} {
			if _, ok := bsonutil.Lookup(c.cmd, f); ok {
				t.Errorf("%s forwarded to shard", f)
			}
		}
		if bsonutil.FirstKey(c.cmd) != "find" {
			t.Errorf("forwarded command starts with %q", bsonutil.FirstKey(c.cmd))
		}
	}
}

func TestFindUnshardedGoesToFirstShard(t *testing.T) {
	h := newHarness(t)
	r := h.do(bson.D{{Key: "find", Value: "plain"}, {Key: "filter", Value: bson.D{{Key: "x", Value: bson.D{{Key: "$gt", Value: 1}}}}},
		{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}}}})
	if !bsonutil.IsOK(r) || len(h.shards[0].calls()) != 1 || h.shards[0].calls()[0].rp.Mode() != readpref.PrimaryMode {
		t.Fatalf("reply %v, calls %v", r, h.shards[0].calls())
	}
}

func TestFindErrors(t *testing.T) {
	h := newHarness(t)
	cases := []struct {
		cmd  bson.D
		code int32
		msg  string
	}{
		{bson.D{{Key: "find", Value: 1}}, mongoerr.CodeFailedToParse, "collection name"},
		{bson.D{{Key: "find", Value: ""}}, mongoerr.CodeFailedToParse, "collection name"},
		{bson.D{{Key: "find", Value: "users"}}, mongoerr.CodeShardKeyNotFound, "exact equality"},
		{bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: 1}}, mongoerr.CodeTypeMismatch, "filter must be a document"},
		{bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: bson.D{{Key: shardKey, Value: 1}, {Key: "a", Value: 1}}}}, mongoerr.CodeNotImplemented, "issues/4"},
		{bson.D{{Key: "find", Value: "users"}, {Key: "filter", Value: bson.D{{Key: shardKey, Value: 1}}}, {Key: "collation", Value: bson.D{}}}, mongoerr.CodeNotImplemented, "collation"},
		{bson.D{{Key: "find", Value: "users"}, {Key: "$readPreference", Value: 1}}, mongoerr.CodeFailedToParse, "must be a document"},
	}
	for _, c := range cases {
		r := h.do(c.cmd)
		if errCode(r) != c.code || !strings.Contains(errMsg(r), c.msg) {
			t.Errorf("%v: %v", c.cmd, r)
		}
	}
}

func TestReadPreference(t *testing.T) {
	good := []struct {
		rp   bson.D
		mode readpref.Mode
		tags int
	}{
		{bson.D{{Key: "mode", Value: "primary"}}, readpref.PrimaryMode, 0},
		{bson.D{{Key: "mode", Value: "primary"}, {Key: "tags", Value: bson.A{bson.D{}}}}, readpref.PrimaryMode, 0},
		{bson.D{{Key: "mode", Value: "nearest"}, {Key: "tags", Value: bson.A{bson.D{{Key: "dc", Value: "a"}}, bson.D{}}}}, readpref.NearestMode, 2},
		{bson.D{{Key: "mode", Value: "secondary"}, {Key: "maxStalenessSeconds", Value: 120}}, readpref.SecondaryMode, 0},
		{bson.D{{Key: "mode", Value: "secondary"}, {Key: "maxStalenessSeconds", Value: -1}}, readpref.SecondaryMode, 0},
	}
	for _, g := range good {
		rp, err := readPreference(mustDoc(bson.D{{Key: "find", Value: "c"}, {Key: "$readPreference", Value: g.rp}}))
		if err != nil || rp.Mode() != g.mode || len(rp.TagSets()) != g.tags {
			t.Errorf("%v: %v %v", g.rp, rp, err)
		}
	}
	rp, _ := readPreference(mustDoc(bson.D{{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondary"}, {Key: "maxStalenessSeconds", Value: 120}}}}))
	if d, ok := rp.MaxStaleness(); !ok || d != 120*time.Second {
		t.Errorf("maxStaleness = %v %v", d, ok)
	}
	bad := []bson.D{
		{},
		{{Key: "mode", Value: 1}},
		{{Key: "mode", Value: "fastest"}},
		{{Key: "mode", Value: "nearest"}, {Key: "tags", Value: 1}},
		{{Key: "mode", Value: "nearest"}, {Key: "tags", Value: bson.A{1}}},
		{{Key: "mode", Value: "nearest"}, {Key: "tags", Value: bson.A{bson.D{{Key: "dc", Value: 1}}}}},
		{{Key: "mode", Value: "nearest"}, {Key: "maxStalenessSeconds", Value: "x"}},
		{{Key: "mode", Value: "primary"}, {Key: "tags", Value: bson.A{bson.D{{Key: "dc", Value: "a"}}}}},
	}
	for _, b := range bad {
		if _, err := readPreference(mustDoc(bson.D{{Key: "$readPreference", Value: b}})); err == nil || err.Code != mongoerr.CodeFailedToParse {
			t.Errorf("%v: %v", b, err)
		}
	}
}

func TestFindBackendResults(t *testing.T) {
	h := newHarness(t)
	s := h.shards[0]
	s.find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "cursor", Value: bson.D{}}, {Key: "ok", Value: 1.0}, {Key: "operationTime", Value: bson.Timestamp{T: 1}},
			{Key: "$clusterTime", Value: bson.D{}}, {Key: "electionId", Value: 1}}), nil
	}
	r := h.do(bson.D{{Key: "find", Value: "plain"}})
	for _, f := range []string{"operationTime", "$clusterTime", "electionId"} {
		if _, ok := bsonutil.Lookup(r, f); ok {
			t.Errorf("%s relayed to client: %v", f, r)
		}
	}
	if _, ok := bsonutil.Lookup(r, "cursor"); !ok {
		t.Errorf("cursor missing: %v", r)
	}

	s.find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, ErrCursorNotExhausted }
	r = h.do(bson.D{{Key: "find", Value: "plain"}})
	if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), "batchSize") || !strings.Contains(errMsg(r), "issues/2") {
		t.Errorf("cursor not exhausted: %v", r)
	}

	s.find = func(bsoncore.Document) (bsoncore.Document, error) {
		return nil, mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: x")
	}
	r = h.do(bson.D{{Key: "find", Value: "plain"}})
	if errCode(r) != mongoerr.CodeHostUnreachable || errMsg(r) != "shard s1: unavailable: x" {
		t.Errorf("transport: %v", r)
	}

	s.find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("weird") }
	r = h.do(bson.D{{Key: "find", Value: "plain"}})
	if errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s1: weird" {
		t.Errorf("other error: %v", r)
	}
}

func TestBackendTimeout(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Timeout = 20 * time.Millisecond })
	blocking := &blockingBackend{fakeBackend: h.shards[0]}
	h.r.shards[0] = blocking
	for _, cmd := range []bson.D{
		{{Key: "find", Value: "plain"}},
		{{Key: "insert", Value: "plain"}, {Key: "documents", Value: bson.A{bson.D{}}}},
	} {
		r := h.do(cmd)
		if errCode(r) != mongoerr.CodeNetworkTimeout || errMsg(r) != "shard s1: no reply within the backend timeout of 20ms" {
			t.Errorf("%v: %v", cmd[0].Key, r)
		}
	}
	if blocking.hadDeadline.Load() {
		t.Fatal("backend context has a deadline; the shard driver would add a duplicate maxTimeMS")
	}
}

// blockingBackend blocks until its context is cancelled.
type blockingBackend struct {
	*fakeBackend
	hadDeadline atomic.Bool
}

func (b *blockingBackend) wait(ctx context.Context) error {
	if _, ok := ctx.Deadline(); ok {
		b.hadDeadline.Store(true)
	}
	<-ctx.Done()
	return mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: %v", ctx.Err())
}

func (b *blockingBackend) Find(ctx context.Context, _, _ string, _ bsoncore.Document, _ *readpref.ReadPref) (bsoncore.Document, error) {
	return nil, b.wait(ctx)
}

func (b *blockingBackend) RunCommand(ctx context.Context, _ string, _ bsoncore.Document, _ *readpref.ReadPref) (bsoncore.Document, error) {
	return nil, b.wait(ctx)
}

func TestStripReplyKeepsEmptyKey(t *testing.T) {
	d := stripReply(mustDoc(bson.D{{Key: "", Value: 1}, {Key: "ok", Value: 1}}))
	if _, ok := bsonutil.Lookup(d, ""); !ok {
		t.Fatal("empty key dropped")
	}
}
