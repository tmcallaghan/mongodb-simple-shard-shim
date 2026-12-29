package router

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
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

// mustArray returns a as a raw array.
func mustArray(a bson.A) bsoncore.Array {
	v, _ := bsonutil.Lookup(mustDoc(bson.D{{Key: "a", Value: a}}), "a")
	return v.Array()
}

func dec(s string) bson.Decimal128 {
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		panic(err)
	}
	return d
}

// spec is a MongoDB index specification.
func spec(name string, key bson.D, options ...bson.E) bson.D {
	return append(bson.D{{Key: "v", Value: int32(2)}, {Key: "key", Value: key}, {Key: "name", Value: name}}, options...)
}

func key(field string, v any) bson.D { return bson.D{{Key: field, Value: v}} }

// mongoList is MongoDB's listIndexes reply.
func mongoList(entries ...bson.D) bson.D {
	batch := bson.A{}
	for _, e := range entries {
		batch = append(batch, e)
	}
	return bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.users"},
		{Key: "firstBatch", Value: batch}}}, {Key: "ok", Value: 1.0}, {Key: "$clusterTime", Value: clusterTime},
		{Key: "operationTime", Value: bson.Timestamp{T: 1}}}
}

// docdbList is Amazon DocumentDB's listIndexes reply.
func docdbList(entries ...bson.D) bson.D {
	batch := bson.A{}
	for _, e := range entries {
		batch = append(batch, e)
	}
	return bson.D{{Key: "waitedMS", Value: int64(0)}, {Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: batch},
		{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.$cmd.listIndexes.users"}}}, {Key: "ok", Value: 1.0}}
}

var namespaceNotFound = bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "ns does not exist: app.users"},
	{Key: "code", Value: int32(26)}, {Key: "codeName", Value: "NamespaceNotFound"}, {Key: "$clusterTime", Value: clusterTime}}

// The MongoDB index kinds of issue #18.
var (
	idIndex      = spec("_id_", key("_id", int32(1)))
	userIDIndex  = spec("userId_1", key("userId", int32(1)))
	compound     = spec("user_ts", bson.D{{Key: "userId", Value: int32(1)}, {Key: "ts", Value: int32(-1)}})
	uniqueSparse = spec("email_1", key("email", int32(1)), bson.E{Key: "unique", Value: true}, bson.E{Key: "sparse", Value: true})
	partial      = spec("status_1", key("status", int32(1)), bson.E{Key: "partialFilterExpression",
		Value: key("status", key("$exists", true))})
	ttl       = spec("ts_1", key("ts", int32(1)), bson.E{Key: "expireAfterSeconds", Value: int32(3600)})
	textIndex = spec("bio_text", bson.D{{Key: "_fts", Value: "text"}, {Key: "_ftsx", Value: int32(1)}},
		bson.E{Key: "weights", Value: key("bio", int32(1))}, bson.E{Key: "default_language", Value: "english"},
		bson.E{Key: "language_override", Value: "language"}, bson.E{Key: "textIndexVersion", Value: int32(3)})
	hidden   = spec("h_1", key("h", int32(1)), bson.E{Key: "hidden", Value: true})
	onlyHere = spec("onlyHere_1", key("onlyHere", int32(1)))
)

func arrayOf(entries ...bson.D) bson.A {
	out := bson.A{}
	for _, e := range entries {
		out = append(out, e)
	}
	return out
}

func strArray(s ...string) bson.A {
	out := bson.A{}
	for _, x := range s {
		out = append(out, x)
	}
	return out
}

func listIndexes(coll any, fields ...bson.E) bson.D {
	return append(bson.D{{Key: "listIndexes", Value: coll}}, fields...)
}

// The setup of issue #18 on MongoDB: every index kind on every shard, an
// extra index on shard 1, and here also an index that only shard 2 has
// and an index whose options differ on shard 3.
func TestListIndexesMongoDB(t *testing.T) {
	h := newHarness(t)
	all := []bson.D{idIndex, userIDIndex, compound, uniqueSparse, partial, ttl, textIndex, hidden}
	s1 := append(append([]bson.D(nil), all...), onlyHere)
	s2 := append([]bson.D{spec("s2_1", key("s2", int32(1)))}, all...)
	s3 := append([]bson.D(nil), all...)
	s3[3] = spec("email_1", key("email", int32(1)), bson.E{Key: "unique", Value: true})
	replies(h, mongoList(s1...), mongoList(s2...), mongoList(s3...))
	r := h.do(listIndexes("users", bson.E{Key: "comment", Value: "c"}))
	wantDoc(t, "listIndexes", r, bson.D{
		{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.users"},
			{Key: "firstBatch", Value: arrayOf(append(append([]bson.D(nil), s1...), s2[0])...)}}},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: arrayOf(s1...)}, {Key: "s2", Value: arrayOf(s2...)},
			{Key: "s3", Value: arrayOf(s3...)}}},
		{Key: "inconsistentIndexes", Value: strArray("email_1", "onlyHere_1", "s2_1")},
		{Key: "ok", Value: 1.0}})
	for i := range numShards {
		cmds := sentCommands(h, i)
		if len(cmds) != 1 || !bytes.Equal(cmds[0], mustDoc(listIndexes("users", bson.E{Key: "comment", Value: "c"}))) {
			t.Errorf("shard %d received %v", i, cmds)
		}
		if c := h.shards[i].calls()[0]; c.db != testDB || c.rp.Mode() != readpref.PrimaryMode {
			t.Errorf("shard %d: %+v", i, c)
		}
	}

	// Consistent indexes; the read preference goes to every shard.
	replies(h, mongoList(all...), mongoList(all...), mongoList(all...))
	r = h.do(listIndexes("users", bson.E{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondaryPreferred"}}}))
	if v := bson.Raw(r).Lookup("inconsistentIndexes"); len(v.Array()) != 5 { // an empty array
		t.Errorf("consistent: %v", bson.Raw(r))
	}
	for i := range numShards {
		if c := h.shards[i].calls()[1]; c.rp.Mode() != readpref.SecondaryPreferredMode {
			t.Errorf("shard %d: %+v", i, c)
		}
	}
	if r := h.do(listIndexes("users", bson.E{Key: "$readPreference", Value: 1})); errCode(r) != mongoerr.CodeFailedToParse {
		t.Errorf("bad read preference: %v", bson.Raw(r))
	}
}

// DocumentDB: the cursor has DocumentDB's ns and field order, waitedMS
// has no roll-up rule, the specs keep their ns field and double weights,
// and a shard without the collection returns an empty list, so every index
// is inconsistent.
func TestListIndexesDocumentDB(t *testing.T) {
	h := newHarness(t)
	ns := bson.E{Key: "ns", Value: "app.users"}
	id := bson.D{{Key: "v", Value: int32(4)}, {Key: "key", Value: key("_id", int32(1))}, {Key: "name", Value: "_id_"}, ns}
	email := bson.D{{Key: "v", Value: int32(4)}, {Key: "unique", Value: true}, {Key: "key", Value: key("email", int32(1))},
		{Key: "name", Value: "email_1"}, ns, {Key: "sparse", Value: true}}
	text := bson.D{{Key: "v", Value: int32(2)}, {Key: "key", Value: bson.D{{Key: "_fts", Value: "text"}, {Key: "_ftsx", Value: int32(1)}}},
		{Key: "name", Value: "bio_text"}, ns, {Key: "default_language", Value: "english"}, {Key: "weights", Value: key("bio", 1.0)},
		{Key: "textIndexVersion", Value: int32(2)}}
	replies(h, docdbList(id, email, text), docdbList(), docdbList(id, email, text))
	wantDoc(t, "listIndexes", h.do(listIndexes("users")), bson.D{
		{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: arrayOf(id, email, text)}, {Key: "id", Value: int64(0)},
			{Key: "ns", Value: "app.$cmd.listIndexes.users"}}},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: arrayOf(id, email, text)}, {Key: "s2", Value: bson.A{}},
			{Key: "s3", Value: arrayOf(id, email, text)}}},
		{Key: "inconsistentIndexes", Value: strArray("_id_", "email_1", "bio_text")},
		{Key: "ok", Value: 1.0}})

	// Missing on the first shard: the cursor and ok come from the second.
	replies(h, docdbList(), set(docdbList(id), "ok", int32(1)), docdbList(id))
	r := bson.Raw(h.do(listIndexes("users")))
	if r.Lookup("cursor", "ns").StringValue() != "app.$cmd.listIndexes.users" || r.Lookup("ok").Type != bson.TypeInt32 ||
		len(r.Lookup("shards", "s1").Array()) != 5 {
		t.Errorf("missing on s1: %v", r)
	}
	// Nowhere: the first shard's reply, as DocumentDB replies.
	replies(h, docdbList(), docdbList(), docdbList())
	wantDoc(t, "nowhere", h.do(listIndexes("users")), docdbList())
}

func TestListIndexesMissingOnMongoDB(t *testing.T) {
	h := newHarness(t)
	replies(h, namespaceNotFound, mongoList(idIndex, userIDIndex), set(mongoList(idIndex), "ok", int32(1)))
	wantDoc(t, "missing on s1", h.do(listIndexes("users")), bson.D{
		{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.users"},
			{Key: "firstBatch", Value: arrayOf(idIndex, userIDIndex)}}},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: bson.A{}}, {Key: "s2", Value: arrayOf(idIndex, userIDIndex)},
			{Key: "s3", Value: arrayOf(idIndex)}}},
		{Key: "inconsistentIndexes", Value: strArray("_id_", "userId_1")},
		{Key: "ok", Value: 1.0}})
	replies(h, namespaceNotFound, namespaceNotFound, namespaceNotFound)
	wantDoc(t, "nowhere", h.do(listIndexes("users")), without(namespaceNotFound, "$clusterTime"))
}

// With includeIndexBuildInfo, MongoDB's entries are {spec: {...}}, and an
// index being built has more fields.
func TestListIndexesBuildInfo(t *testing.T) {
	h := newHarness(t)
	info := func(s bson.D, more ...bson.E) bson.D { return append(bson.D{{Key: "spec", Value: s}}, more...) }
	building := info(userIDIndex, bson.E{Key: "indexBuildInfo", Value: bson.D{{Key: "buildUUID", Value: "x"}}})
	replies(h, mongoList(info(idIndex), info(userIDIndex)), mongoList(info(idIndex), building), mongoList(info(idIndex), info(userIDIndex)))
	r := h.do(listIndexes("users", bson.E{Key: "includeIndexBuildInfo", Value: true}))
	b := bson.Raw(r)
	if got := b.Lookup("cursor", "firstBatch"); !bytes.Equal(got.Value, mustArray(arrayOf(info(idIndex), info(userIDIndex)))) {
		t.Errorf("firstBatch: %v", got)
	}
	if got := b.Lookup("inconsistentIndexes"); !bytes.Equal(got.Value, mustArray(strArray("userId_1"))) {
		t.Errorf("inconsistentIndexes: %v", got)
	}
	for i := range numShards {
		if v, _ := bsonutil.Lookup(sentCommands(h, i)[0], "includeIndexBuildInfo"); !v.Boolean() {
			t.Errorf("shard %d: %v", i, sentCommands(h, i))
		}
	}
	// An entry without a name.
	replies(h, mongoList(info(idIndex)), mongoList(bson.D{{Key: "spec", Value: bson.D{{Key: "v", Value: int32(2)}}}}), mongoList(idIndex))
	if r := h.do(listIndexes("users")); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s2 returned a listIndexes entry without an index name for app.users" {
		t.Errorf("no name: %v", bson.Raw(r))
	}
}

func TestClassifyBatchSize(t *testing.T) {
	for _, c := range []struct {
		v    any
		want batchSizeKind
	}{
		{int32(0), batchSizeAccepted}, {int32(2), batchSizeAccepted}, {int32(math.MaxInt32), batchSizeAccepted},
		{int32(-1), batchSizeRejected},
		{int64(0), batchSizeAccepted}, {int64(math.MaxInt32), batchSizeAccepted}, {int64(-1), batchSizeRejected},
		{int64(math.MaxInt32) + 1, batchSizeDiffers}, {int64(math.MaxInt64), batchSizeDiffers},
		{2.5, batchSizeAccepted}, {-0.99, batchSizeAccepted}, {math.NaN(), batchSizeAccepted}, {math.Inf(1), batchSizeAccepted},
		{1e20, batchSizeAccepted}, {-1.0, batchSizeRejected}, {-1.5, batchSizeRejected}, {math.Inf(-1), batchSizeRejected},
		{dec("2"), batchSizeAccepted}, {dec("2.5"), batchSizeAccepted}, {dec("-0.5"), batchSizeAccepted},
		{dec("0"), batchSizeAccepted}, {dec("1E-3"), batchSizeAccepted}, {dec("2147483647"), batchSizeAccepted},
		{dec("2147483647.5"), batchSizeDiffers}, {dec("2147483648"), batchSizeDiffers}, {dec("1E10"), batchSizeDiffers},
		{dec("-1"), batchSizeRejected}, {dec("-1E+3"), batchSizeRejected}, {dec("-1.5"), batchSizeRejected},
		{dec("NaN"), batchSizeDiffers}, {dec("Infinity"), batchSizeDiffers}, {dec("-Infinity"), batchSizeRejected},
		{bson.Null{}, batchSizeDiffers}, {"2", batchSizeRejected}, {true, batchSizeRejected}, {bson.D{}, batchSizeRejected},
	} {
		typ, data, err := bson.MarshalValue(c.v)
		if err != nil {
			t.Fatal(err)
		}
		if got := classifyBatchSize(bsoncore.Value{Type: bsoncore.Type(typ), Data: data}); got != c.want {
			t.Errorf("%T %v: %d, want %d", c.v, c.v, got, c.want)
		}
	}
}

// On sharded collections, a batchSize that both servers accept is removed,
// so that every index is in the first batch; one that both reject is
// forwarded for the shards to reject, and one that they treat differently
// is rejected.
func TestListIndexesBatchSize(t *testing.T) {
	h := newHarness(t)
	ok := mongoList(idIndex)
	for _, c := range []struct {
		cursor any
		sent   any // the cursor the shards receive; nil: none (rejected)
	}{
		{bson.D{{Key: "batchSize", Value: int32(1)}}, bson.D{}},
		{bson.D{{Key: "batchSize", Value: 0.5}, {Key: "other", Value: 1}}, bson.D{{Key: "other", Value: 1}}},
		{bson.D{{Key: "other", Value: 1}, {Key: "batchSize", Value: dec("3")}}, bson.D{{Key: "other", Value: 1}}},
		{bson.D{{Key: "batchSize", Value: int32(-1)}}, bson.D{{Key: "batchSize", Value: int32(-1)}}},
		{bson.D{{Key: "batchSize", Value: "x"}}, bson.D{{Key: "batchSize", Value: "x"}}},
		{bson.D{}, bson.D{}},
		{5, 5},
		{bson.D{{Key: "batchSize", Value: nil}}, nil},
		{bson.D{{Key: "batchSize", Value: int64(1) << 40}}, nil},
	} {
		replies(h, ok, ok, ok)
		before := h.totalCalls()
		r := h.do(listIndexes("users", bson.E{Key: "cursor", Value: c.cursor}, bson.E{Key: "comment", Value: 1}))
		if c.sent == nil {
			if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), "does not support a cursor.batchSize of ") ||
				!strings.Contains(errMsg(r), " in listIndexes on sharded collection app.users: MongoDB and Amazon DocumentDB treat") ||
				h.totalCalls() != before {
				t.Errorf("%v: %v", c.cursor, bson.Raw(r))
			}
			continue
		}
		want := mustDoc(listIndexes("users", bson.E{Key: "cursor", Value: c.sent}, bson.E{Key: "comment", Value: 1}))
		for i := range numShards {
			if cmds := sentCommands(h, i); !bytes.Equal(cmds[len(cmds)-1], want) {
				t.Errorf("%v: shard %d received %v", c.cursor, i, bson.Raw(cmds[len(cmds)-1]))
			}
		}
		if !bsonutil.IsOK(r) {
			t.Errorf("%v: %v", c.cursor, bson.Raw(r))
		}
	}
	r := h.do(listIndexes("users", bson.E{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: 1}, {Key: "batchSize", Value: 2}}}))
	if errCode(r) != mongoerr.CodeIDLDuplicateField || errMsg(r) != "BSON field 'listIndexes.cursor.batchSize' is a duplicate field" {
		t.Errorf("duplicate batchSize: %v", bson.Raw(r))
	}
	r = h.do(listIndexes("users", bson.E{Key: "cursor", Value: bson.D{}}, bson.E{Key: "cursor", Value: bson.D{}}))
	if errCode(r) != mongoerr.CodeIDLDuplicateField || errMsg(r) != "BSON field 'listIndexes.cursor' is a duplicate field" {
		t.Errorf("duplicate cursor: %v", bson.Raw(r))
	}
	// Unsharded: forwarded as it is.
	before := len(h.shards[0].calls())
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return mustDoc(ok), nil }
	cmd := listIndexes("plain", bson.E{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: nil}}})
	if r := h.do(cmd); !bsonutil.IsOK(r) || !bytes.Equal(sentCommands(h, 0)[before], mustDoc(cmd)) {
		t.Errorf("unsharded: %v %v", bson.Raw(r), bson.Raw(sentCommands(h, 0)[before]))
	}
}

func TestListIndexesUnsharded(t *testing.T) {
	h := newHarness(t)
	// Relayed unchanged, but for the fields that describe the server.
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(set(docdbList(idIndex), "cursor.ns", "app.$cmd.listIndexes.plain")), nil
	}
	cmd := listIndexes("plain", bson.E{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(5)}}},
		bson.E{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondary"}}})
	wantDoc(t, "unsharded", h.do(cmd), set(docdbList(idIndex), "cursor.ns", "app.$cmd.listIndexes.plain"))
	if h.totalCalls() != 1 || !bytes.Equal(sentCommands(h, 0)[0], mustDoc(cmd[:2])) ||
		h.shards[0].calls()[0].rp.Mode() != readpref.SecondaryMode {
		t.Errorf("calls: %+v", h.shards[0].calls())
	}
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return mustDoc(mongoList(idIndex)), nil }
	wantDoc(t, "MongoDB", h.do(listIndexes("plain")), without(mongoList(idIndex), "$clusterTime", "operationTime"))
	// Errors are relayed; a collection name that isn't a string goes to
	// the first shard.
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return mustDoc(namespaceNotFound), nil }
	wantDoc(t, "missing", h.do(listIndexes(1)), without(namespaceNotFound, "$clusterTime"))
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("boom") }
	if r := h.do(listIndexes("plain")); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s1: boom" {
		t.Errorf("transport: %v", bson.Raw(r))
	}
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "cursor", Value: 1}, {Key: "ok", Value: 1.0}}), nil
	}
	if r := h.do(listIndexes("plain")); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s1 returned a listIndexes reply without a valid cursor" {
		t.Errorf("malformed: %v", bson.Raw(r))
	}
	if r := h.do(listIndexes("users", bson.E{Key: "x", Value: 1}, bson.E{Key: "x", Value: 1})); errCode(r) != mongoerr.CodeIDLDuplicateField {
		t.Errorf("duplicate: %v", bson.Raw(r))
	}
	if r := h.do(bson.D{{Key: "listIndexes", Value: "x"}, {Key: "$db", Value: "shardshim_meta"}}); errCode(r) != mongoerr.CodeInvalidNamespace {
		t.Errorf("reserved: %v", bson.Raw(r))
	}
	if r := h.do(listIndexes("plain", bson.E{Key: "$readPreference", Value: "x"})); errCode(r) != mongoerr.CodeFailedToParse {
		t.Errorf("read preference: %v", bson.Raw(r))
	}
}

// A result that doesn't fit in the first batch: the shim kills the
// cursor on the shard, in the cursor's namespace, and fails the command.
func TestListIndexesOpenCursor(t *testing.T) {
	var logs bytes.Buffer
	h := newHarness(t, func(o *Options) { o.Logger = slog.New(slog.NewTextHandler(&logs, nil)) })
	open := set(set(docdbList(idIndex), "cursor.id", int64(77)), "cursor.ns", "app.$cmd.listIndexes.plain")
	killed := 0
	h.shards[0].run = func(i int, cmd bsoncore.Document) (bsoncore.Document, error) {
		if bsonutil.FirstKey(cmd) == "killCursors" {
			killed++
			if killed == 2 {
				return nil, errors.New("gone")
			}
			return mustDoc(bson.D{{Key: "ok", Value: 1.0}}), nil
		}
		return mustDoc(open), nil
	}
	rp := bson.E{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "nearest"}}}
	for range 2 {
		r := h.do(listIndexes("plain", bson.E{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(1)}}}, rp))
		if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), "the listIndexes on app.plain returned more "+
			"documents than the first batch holds") || !strings.Contains(errMsg(r), "set cursor.batchSize large enough") {
			t.Errorf("open cursor: %v", bson.Raw(r))
		}
	}
	calls := h.shards[0].calls()
	want := mustDoc(bson.D{{Key: "killCursors", Value: "$cmd.listIndexes.plain"}, {Key: "cursors", Value: bson.A{int64(77)}}})
	if len(calls) != 4 || !bytes.Equal(calls[1].cmd, want) || calls[1].db != testDB || calls[1].rp.Mode() != readpref.NearestMode {
		t.Errorf("calls: %+v", calls)
	}
	if !strings.Contains(logs.String(), "killing a cursor failed") || !strings.Contains(logs.String(), "gone") {
		t.Errorf("log: %s", logs.String())
	}
	// With a collection name that isn't a string, the message names the
	// cursor's namespace.
	if r := h.do(listIndexes(int32(1))); !strings.Contains(errMsg(r), "the listIndexes on app.$cmd.listIndexes.plain returned") {
		t.Errorf("not a string: %v", bson.Raw(r))
	}
	// On a sharded collection, the shim never asks for small batches.
	replies(h, mongoList(idIndex), set(mongoList(idIndex), "cursor.id", int64(5)), set(mongoList(idIndex), "cursor.id", int64(6)))
	r := h.do(listIndexes("users"))
	if errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s2 returned an open cursor for listIndexes on app.users, which the shim closed" {
		t.Errorf("sharded: %v", bson.Raw(r))
	}
	for i, id := range []int64{5, 6} {
		want = mustDoc(bson.D{{Key: "killCursors", Value: "users"}, {Key: "cursors", Value: bson.A{id}}})
		if cmds := sentCommands(h, i+1); len(cmds) != 2 || !bytes.Equal(cmds[1], want) {
			t.Errorf("sharded kill on s%d: %v", i+2, cmds)
		}
	}
	// A shard's error comes first.
	replies(h, mongoList(idIndex), set(mongoList(idIndex), "cursor.id", int64(5)), namespaceNotFound)
	h.shards[2].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("boom") }
	if r := h.do(listIndexes("users")); errMsg(r) != "shard s3: boom" {
		t.Errorf("open cursor and error: %v", bson.Raw(r))
	}
}

// TestListIndexesByUUID checks that a collection UUID, which MongoDB
// accepts in place of a name, is rejected: the shim cannot tell which
// collection it names, and forwarding it to the first shard could list
// only that shard's indexes of a sharded collection.
func TestListIndexesByUUID(t *testing.T) {
	h := newHarness(t)
	uuid := bson.Binary{Subtype: 4, Data: make([]byte, 16)}
	r := h.do(bson.D{{Key: "listIndexes", Value: uuid}})
	if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), "listIndexes by collection UUID") {
		t.Fatalf("UUID: %v", bson.Raw(r))
	}
	if n := h.totalCalls(); n != 0 {
		t.Fatalf("a listIndexes by UUID reached the shards (%d calls)", n)
	}
	// Other binary values are not collection UUIDs: the first shard rejects them.
	replies(h, mongoList(idIndex), mongoList(idIndex), mongoList(idIndex))
	h.do(bson.D{{Key: "listIndexes", Value: bson.Binary{Subtype: 0, Data: []byte("x")}}})
	if n := len(h.shards[0].calls()); n != 1 {
		t.Fatalf("a non-UUID binary did not reach the first shard (%d calls)", n)
	}
}

func TestListIndexesErrors(t *testing.T) {
	h := newHarness(t)
	ok := mongoList(idIndex)
	bad := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "Invalid value"}, {Key: "code", Value: int32(2)},
		{Key: "codeName", Value: "BadValue"}}
	replies(h, bad, ok, ok)
	wantDoc(t, "first shard's error", h.do(listIndexes("users")), bad)
	replies(h, namespaceNotFound, ok, bad)
	if r := h.do(listIndexes("users")); errCode(r) != 2 || errMsg(r) != "shard s3: Invalid value" {
		t.Errorf("third shard: %v", bson.Raw(r))
	}
	replies(h, ok, ok, ok)
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("boom") }
	if r := h.do(listIndexes("users")); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s2: boom" {
		t.Errorf("transport: %v", bson.Raw(r))
	}
	for _, reply := range []bson.D{
		{{Key: "ok", Value: 1.0}},
		set(ok, "cursor", "x"),
		set(ok, "cursor.id", int32(0)),
		set(ok, "cursor.ns", 1),
		set(ok, "cursor.firstBatch", bson.D{}),
		set(ok, "cursor.firstBatch", bson.A{1}),
	} {
		replies(h, ok, reply, ok)
		if r := h.do(listIndexes("users")); errCode(r) != mongoerr.CodeInternalError ||
			errMsg(r) != "shard s2 returned a listIndexes reply without a valid cursor" {
			t.Errorf("%v: %v", reply, bson.Raw(r))
		}
	}
	h = newHarness(t, func(o *Options) { o.Timeout = 20 * time.Millisecond })
	replies(h, ok, ok, ok)
	h.r.shards[2] = &blockingBackend{fakeBackend: h.shards[2]}
	if r := h.do(listIndexes("users")); errCode(r) != mongoerr.CodeNetworkTimeout ||
		errMsg(r) != "shard s3: no reply within the backend timeout of 20ms" {
		t.Errorf("timeout: %v", bson.Raw(r))
	}
}

// mongoStat is MongoDB's $indexStats document.
func mongoStat(s bson.D, host string, ops int64, since int64) bson.D {
	var name string
	var k any
	for _, e := range s {
		switch e.Key {
		case "name":
			name = e.Value.(string)
		case "key":
			k = e.Value
		}
	}
	return bson.D{{Key: "name", Value: name}, {Key: "key", Value: k}, {Key: "host", Value: host},
		{Key: "accesses", Value: bson.D{{Key: "ops", Value: ops}, {Key: "since", Value: bson.DateTime(since)}}}, {Key: "spec", Value: s}}
}

// docdbStat is DocumentDB's $indexStats document; text indexes have no
// unusedStorageSize (unused < 0).
func docdbStat(name string, k bson.D, size, ops, docsRead, since, reads, hits int64, ratio, unused, percent float64) bson.D {
	d := bson.D{{Key: "name", Value: name}, {Key: "key", Value: k}, {Key: "host", Value: "docdb:27017"}, {Key: "size", Value: size},
		{Key: "accesses", Value: bson.D{{Key: "ops", Value: ops}, {Key: "docsRead", Value: docsRead}, {Key: "since", Value: bson.DateTime(since)}}},
		{Key: "cacheStats", Value: bson.D{{Key: "blksRead", Value: reads}, {Key: "blksHit", Value: hits}, {Key: "hitRatio", Value: ratio}}}}
	if unused >= 0 {
		d = append(d, bson.E{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizeBytes", Value: unused},
			{Key: "unusedSizePercent", Value: percent}}})
	}
	return d
}

func indexStats(coll string, fields ...bson.E) bson.D {
	return agg(coll, bson.A{stage("$indexStats", bson.D{})}, fields...)
}

// statsBatch returns the firstBatch of the reply of an $indexStats
// aggregation, which must be complete.
func statsBatch(t *testing.T, r bsoncore.Document) []bson.Raw {
	t.Helper()
	b := bson.Raw(r)
	if !bsonutil.IsOK(r) || b.Lookup("cursor", "id").Int64() != 0 || b.Lookup("cursor", "ns").StringValue() != "app.users" {
		t.Fatalf("reply: %v", b)
	}
	vals, _ := b.Lookup("cursor", "firstBatch").Array().Values()
	var out []bson.Raw
	for _, v := range vals {
		out = append(out, v.Document())
	}
	return out
}

func wantRaw(t *testing.T, what string, got bson.Raw, want bson.D) {
	t.Helper()
	if !bytes.Equal(got, mustDoc(want)) {
		t.Errorf("%s:\n got  %v\n want %v", what, got, bson.Raw(mustDoc(want)))
	}
}

func TestIndexStatsMongoDB(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Host = "shim:27017" })
	email3 := spec("email_1", key("email", int32(1)), bson.E{Key: "unique", Value: true})
	s1 := []bson.D{mongoStat(userIDIndex, "h1", 3, 1000), mongoStat(idIndex, "h1", 0, 900), mongoStat(onlyHere, "h1", 1, 5000),
		mongoStat(uniqueSparse, "h1", 0, 800)}
	s2 := []bson.D{mongoStat(idIndex, "h2", 2, 950), mongoStat(userIDIndex, "h2", 4, 1100), mongoStat(textIndex, "h2", 0, 10),
		mongoStat(uniqueSparse, "h2", 0, 700)}
	s3 := []bson.D{mongoStat(email3, "h3", 7, 750), mongoStat(userIDIndex, "h3", 5, 990), mongoStat(idIndex, "h3", 0, 1200)}
	batches(h, [][]bson.D{s1, s2, s3})
	docs := statsBatch(t, h.do(indexStats("users", bson.E{Key: "comment", Value: "x"})))
	shards := func(entries ...bson.E) bson.E { return bson.E{Key: "shards", Value: bson.D(entries)} }
	want := []bson.D{
		{{Key: "name", Value: "userId_1"}, {Key: "key", Value: key("userId", int32(1))}, {Key: "host", Value: "shim:27017"},
			{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(12)}, {Key: "since", Value: bson.DateTime(990)}}},
			{Key: "spec", Value: userIDIndex}, shards(bson.E{Key: "s1", Value: s1[0]}, bson.E{Key: "s2", Value: s2[1]}, bson.E{Key: "s3", Value: s3[1]})},
		{{Key: "name", Value: "_id_"}, {Key: "key", Value: key("_id", int32(1))}, {Key: "host", Value: "shim:27017"},
			{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(2)}, {Key: "since", Value: bson.DateTime(900)}}},
			{Key: "spec", Value: idIndex}, shards(bson.E{Key: "s1", Value: s1[1]}, bson.E{Key: "s2", Value: s2[0]}, bson.E{Key: "s3", Value: s3[2]})},
		{{Key: "name", Value: "onlyHere_1"}, {Key: "key", Value: key("onlyHere", int32(1))}, {Key: "host", Value: "shim:27017"},
			{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(1)}, {Key: "since", Value: bson.DateTime(5000)}}},
			{Key: "spec", Value: onlyHere}, shards(bson.E{Key: "s1", Value: s1[2]})},
		{{Key: "name", Value: "email_1"}, {Key: "key", Value: key("email", int32(1))}, {Key: "host", Value: "shim:27017"},
			{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(7)}, {Key: "since", Value: bson.DateTime(700)}}},
			{Key: "spec", Value: uniqueSparse}, shards(bson.E{Key: "s1", Value: s1[3]}, bson.E{Key: "s2", Value: s2[3]}, bson.E{Key: "s3", Value: s3[0]})},
		{{Key: "name", Value: "bio_text"}, {Key: "key", Value: textIndex[1].Value}, {Key: "host", Value: "shim:27017"},
			{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(0)}, {Key: "since", Value: bson.DateTime(10)}}},
			{Key: "spec", Value: textIndex}, shards(bson.E{Key: "s2", Value: s2[2]})},
	}
	if len(docs) != len(want) {
		t.Fatalf("got %d documents: %v", len(docs), docs)
	}
	for i := range want {
		wantRaw(t, fmt.Sprint(i), docs[i], want[i])
	}
	want0 := mustDoc(indexStats("users", bson.E{Key: "comment", Value: "x"}))
	for i := range numShards {
		c := h.shards[i].calls()
		if len(c) != 1 || !bytes.Equal(c[0].cmd, want0) || c[0].ns != usersNS || c[0].db != testDB {
			t.Errorf("shard %d: %+v", i, c)
		}
	}
}

func TestIndexStatsDocumentDB(t *testing.T) {
	h := newHarness(t)
	id := key("_id", 1.0)
	text := bson.D{{Key: "_fts", Value: "text"}, {Key: "_ftsx", Value: int32(1)}}
	s1 := []bson.D{docdbStat("_id_", id, 16384, 1, 45000, 2000, 1, 52, 98.1132, 0, 0),
		docdbStat("bio_text", text, 8192, 0, 0, 2100, 0, 0, 0, -1, 0)}
	s2 := []bson.D{docdbStat("_id_", id, 1589248, 2, 10, 1900, 1, 101141, 99.9991, 7069696, 444.8),
		docdbStat("bio_text", text, 16384, 0, 0, 2050, 0, 0, 0, -1, 0)}
	s3 := []bson.D{docdbStat("_id_", id, 8192, 0, 0, 1950, 0, 0, 0, 0, 0)}
	batches(h, [][]bson.D{s1, s2, s3})
	docs := statsBatch(t, h.do(indexStats("users")))
	if len(docs) != 2 {
		t.Fatalf("documents: %v", docs)
	}
	size := int64(16384 + 1589248 + 8192)
	wantRaw(t, "_id_", docs[0], bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: id}, {Key: "host", Value: "shardshim"},
		{Key: "size", Value: size},
		{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(3)}, {Key: "docsRead", Value: int64(45010)}, {Key: "since", Value: bson.DateTime(1900)}}},
		{Key: "cacheStats", Value: bson.D{{Key: "blksRead", Value: int64(2)}, {Key: "blksHit", Value: int64(101193)},
			{Key: "hitRatio", Value: 100 * 101193.0 / 101195.0}}},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizeBytes", Value: 7069696.0},
			{Key: "unusedSizePercent", Value: 100 * 7069696.0 / float64(size)}}},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: s1[0]}, {Key: "s2", Value: s2[0]}, {Key: "s3", Value: s3[0]}}}})
	// A section that every shard omits is omitted; no blocks: a ratio of 0.
	wantRaw(t, "bio_text", docs[1], bson.D{{Key: "name", Value: "bio_text"}, {Key: "key", Value: text}, {Key: "host", Value: "shardshim"},
		{Key: "size", Value: int64(8192 + 16384)},
		{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(0)}, {Key: "docsRead", Value: int64(0)}, {Key: "since", Value: bson.DateTime(2050)}}},
		{Key: "cacheStats", Value: bson.D{{Key: "blksRead", Value: int64(0)}, {Key: "blksHit", Value: int64(0)}, {Key: "hitRatio", Value: 0.0}}},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: s1[1]}, {Key: "s2", Value: s2[1]}}}})

	// A section that only some shards report is rolled up from those; a
	// ratio needs both of its counters. Fields without a rule, and
	// sub-documents that aren't documents, are only in the entries.
	odd1 := bson.D{{Key: "name", Value: "x"}, {Key: "building", Value: true}, {Key: "cacheStats", Value: bson.D{{Key: "blksHit", Value: int64(1)},
		{Key: "hitRatio", Value: 100.0}}}, {Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizePercent", Value: 1.0}}}}
	odd2 := bson.D{{Key: "name", Value: "x"}, {Key: "accesses", Value: "none"}, {Key: "unusedStorageSize", Value: bson.D{
		{Key: "unusedSizeBytes", Value: 5.0}, {Key: "unusedSizePercent", Value: 1.0}}}}
	batches(h, [][]bson.D{{odd1}, {odd2}, {}})
	docs = statsBatch(t, h.do(indexStats("users")))
	wantRaw(t, "odd", docs[0], bson.D{{Key: "name", Value: "x"}, {Key: "cacheStats", Value: bson.D{{Key: "blksHit", Value: int64(1)}}},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizeBytes", Value: 5.0}}},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: odd1}, {Key: "s2", Value: odd2}}}})
}

func TestIndexStatsMissingAndErrors(t *testing.T) {
	h := newHarness(t)
	ok := []bson.D{mongoStat(idIndex, "h", 1, 1)}
	// Nowhere: the first shard's (empty) result.
	batches(h, [][]bson.D{{}, {}, {}})
	r := h.do(indexStats("users"))
	if docs := statsBatch(t, r); len(docs) != 0 {
		t.Errorf("nowhere: %v", docs)
	}
	// Only on the third shard.
	batches(h, [][]bson.D{{}, {}, ok})
	if docs := statsBatch(t, h.do(indexStats("users"))); len(docs) != 1 ||
		!bytes.Equal(docs[0].Lookup("shards").Value, mustDoc(bson.D{{Key: "s3", Value: ok[0]}})) {
		t.Errorf("third only: %v", docs)
	}
	bad := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "The $indexStats stage specification must be an empty object"},
		{Key: "code", Value: int32(28803)}, {Key: "codeName", Value: "Location28803"}}
	batches(h, [][]bson.D{ok, ok, ok}, bad)
	wantDoc(t, "first shard's error", h.do(indexStats("users")), bad)
	batches(h, [][]bson.D{ok, ok, ok}, nil, nil, bad)
	if r := h.do(indexStats("users")); errCode(r) != 28803 || errMsg(r) != "shard s3: The $indexStats stage specification must be an empty object" {
		t.Errorf("third shard: %v", bson.Raw(r))
	}
	batches(h, [][]bson.D{ok, ok, ok})
	h.shards[1].find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("boom") }
	if r := h.do(indexStats("users")); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s2: boom" {
		t.Errorf("transport: %v", bson.Raw(r))
	}
	h.shards[1].find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, ErrCursorNotExhausted }
	if r := h.do(indexStats("users")); errCode(r) != mongoerr.CodeNotImplemented ||
		!strings.Contains(errMsg(r), "the $indexStats aggregation on app.users returned more documents than the first batch holds") {
		t.Errorf("not exhausted: %v", bson.Raw(r))
	}
	h.shards[1].find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "cursor", Value: bson.D{}}, {Key: "ok", Value: 1.0}}), nil
	}
	if r := h.do(indexStats("users")); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s2 returned a $indexStats reply without a valid cursor" {
		t.Errorf("malformed: %v", bson.Raw(r))
	}
	for _, c := range []struct {
		doc bson.D
		msg string
	}{
		{without(ok[0], "name"), "shard s2 returned an $indexStats document without an index name for app.users"},
		{set(ok[0], "name", 1), "shard s2 returned an $indexStats document without an index name for app.users"},
		{set(ok[0], "accesses.ops", "x"), `shard s2 returned $indexStats field "accesses.ops" of type string, which is not a number`},
		{set(ok[0], "accesses.since", int64(1)), `shard s2 returned $indexStats field "accesses.since" of type 64-bit integer, which is not a date`},
	} {
		batches(h, [][]bson.D{ok, {c.doc}, ok})
		if r := h.do(indexStats("users")); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != c.msg {
			t.Errorf("%v: %v", c.doc, bson.Raw(r))
		}
	}
	// A since that is the earliest of a later shard.
	batches(h, [][]bson.D{ok, {set(ok[0], "accesses.since", bson.DateTime(0))}, {without(ok[0], "accesses")}})
	if docs := statsBatch(t, h.do(indexStats("users"))); docs[0].Lookup("accesses", "since").Time().UnixMilli() != 0 {
		t.Errorf("earliest: %v", docs)
	}
	// A shard without since.
	batches(h, [][]bson.D{{set(ok[0], "accesses", bson.D{{Key: "ops", Value: int64(1)}})}, ok, ok})
	if docs := statsBatch(t, h.do(indexStats("users"))); docs[0].Lookup("accesses", "since").Time().UnixMilli() != 1 ||
		docs[0].Lookup("accesses", "ops").Int64() != 3 {
		t.Errorf("no since: %v", docs)
	}
	h = newHarness(t, func(o *Options) { o.Timeout = 20 * time.Millisecond })
	h.r.shards[2] = &blockingBackend{fakeBackend: h.shards[2]}
	if r := h.do(indexStats("users")); errCode(r) != mongoerr.CodeNetworkTimeout ||
		errMsg(r) != "shard s3: no reply within the backend timeout of 20ms" {
		t.Errorf("timeout: %v", bson.Raw(r))
	}
}

func TestIndexStatsBatchSize(t *testing.T) {
	h := newHarness(t)
	ok := []bson.D{mongoStat(idIndex, "h", 1, 1)}
	batches(h, [][]bson.D{ok, ok, ok})
	cmd := bson.D{{Key: "aggregate", Value: "users"}, {Key: "pipeline", Value: bson.A{stage("$indexStats", bson.D{})}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(1)}}}, {Key: "maxTimeMS", Value: 5}}
	r := h.do(set(cmd, "cursor", bson.D{{Key: "batchSize", Value: int32(0)}}))
	if len(statsBatch(t, r)) != 1 {
		t.Errorf("batchSize 0: %v", bson.Raw(r))
	}
	r = h.do(cmd)
	want := mustDoc(set(cmd, "cursor", bson.D{}))
	for i := range numShards {
		c := h.shards[i].calls()
		if !bsonutil.IsOK(r) || !bytes.Equal(c[len(c)-1].cmd, want) {
			t.Errorf("shard %d received %v", i, bson.Raw(c[len(c)-1].cmd))
		}
	}
	r = h.do(set(cmd, "cursor", bson.D{{Key: "batchSize", Value: nil}}))
	if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), "a cursor.batchSize of null in $indexStats on sharded collection app.users") {
		t.Errorf("null: %v", bson.Raw(r))
	}
	r = h.do(set(cmd, "cursor", bson.D{{Key: "batchSize", Value: 1}, {Key: "batchSize", Value: 1}}))
	if errCode(r) != mongoerr.CodeIDLDuplicateField || errMsg(r) != "BSON field 'cursor.batchSize' is a duplicate field" {
		t.Errorf("duplicate: %v", bson.Raw(r))
	}
}

// $indexStats on a sharded collection must be the only stage.
func TestIndexStatsStagePosition(t *testing.T) {
	h := newHarness(t)
	is := stage("$indexStats", bson.D{})
	k := match(bson.D{{Key: shardKey, Value: 1}})
	for _, c := range []struct {
		pipeline bson.A
		msg      string
	}{
		{bson.A{is, stage("$project", bson.D{{Key: "name", Value: 1}})}, "shardshim v1 does not support stages after " +
			"$indexStats on sharded collection app.users (pipeline[1] is $project): the shim combines the clusters' " +
			"statistics into one document per index and would have to run the other stages itself; run $indexStats alone"},
		{bson.A{is, 1}, "(pipeline[1] is not a document)"},
		{bson.A{k, is}, "the $indexStats stage (pipeline[1]) in aggregations on sharded collections, except as the only " +
			"stage of the pipeline: the shim combines the clusters' statistics into one document per index"},
		{bson.A{bson.D{{Key: "$indexStats", Value: bson.D{}}, {Key: "$limit", Value: 1}}}, "the $indexStats stage (pipeline[0])"},
		{bson.A{k, stage("$facet", bson.D{{Key: "a", Value: bson.A{is}}})}, "the $indexStats stage (pipeline[1].$facet.a[0])"},
	} {
		r := h.do(agg("users", c.pipeline))
		if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), c.msg) {
			t.Errorf("%v: %v", c.pipeline, bson.Raw(r))
		}
	}
	if n := h.totalCalls(); n != 0 {
		t.Errorf("the shards received %d commands", n)
	}
	if indexStatsFirst(nil) || indexStatsFirst(bsonutil.Values(mustArray(bson.A{1}))) {
		t.Error("indexStatsFirst")
	}
}

// views answers listCollections on the first shard from a map of view name
// to source collection, and aggregates with an empty batch.
func views(h *harness, defs map[string]string) {
	h.shards[0].find = func(cmd bsoncore.Document) (bsoncore.Document, error) {
		if bsonutil.FirstKey(cmd) != "listCollections" {
			return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A{}}, {Key: "id", Value: int64(0)},
				{Key: "ns", Value: "app.x"}}}, {Key: "ok", Value: 1.0}}), nil
		}
		f, _ := bsonutil.Lookup(cmd, "filter")
		n, _ := bsonutil.Lookup(f.Document(), "name")
		batch := bson.A{}
		if source, ok := defs[n.StringValue()]; ok {
			batch = append(batch, bson.D{{Key: "name", Value: n.StringValue()}, {Key: "type", Value: "view"},
				{Key: "options", Value: bson.D{{Key: "viewOn", Value: source}, {Key: "pipeline", Value: bson.A{}}}}})
		} else if n.StringValue() != "nosuch" {
			batch = append(batch, bson.D{{Key: "name", Value: n.StringValue()}, {Key: "type", Value: "collection"},
				{Key: "options", Value: bson.D{}}})
		}
		return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: batch}, {Key: "id", Value: int64(0)},
			{Key: "ns", Value: "app.$cmd.listCollections"}}}, {Key: "ok", Value: 1.0}}), nil
	}
}

func TestIndexStatsViews(t *testing.T) {
	h := newHarness(t)
	defs := map[string]string{"v": "users", "vv": "v", "vplain": "plain", "vnosuch": "nosuch", "loop": "loop"}
	views(h, defs)
	rp := bson.E{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondary"}}}
	for _, c := range []struct {
		coll    string
		lookups int
		source  string // the sharded source in the error, if rejected
	}{
		{"plain", 1, ""}, {"nosuch", 1, ""}, {"vplain", 2, ""}, {"vnosuch", 2, ""}, {"loop", maxViewDepth, ""},
		{"v", 1, "users"}, {"vv", 2, "users"},
	} {
		before := len(h.shards[0].calls())
		r := h.do(indexStats(c.coll, rp))
		calls := h.shards[0].calls()[before:]
		lookups := len(calls)
		if c.source == "" {
			lookups-- // the aggregation
			if !bsonutil.IsOK(r) || bsonutil.FirstKey(calls[len(calls)-1].cmd) != "aggregate" {
				t.Errorf("%s: %v %v", c.coll, bson.Raw(r), calls)
			}
		} else if errCode(r) != mongoerr.CodeNotImplemented || errMsg(r) != "shardshim v1 does not support $indexStats on view app."+
			c.coll+", whose source collection app."+c.source+" is sharded: views live on cluster 1, which holds only part of "+
			"the collection, so the statistics would describe that part only; run $indexStats on "+c.source+" itself" {
			t.Errorf("%s: %v", c.coll, bson.Raw(r))
		}
		if lookups != c.lookups {
			t.Errorf("%s: %d lookups, want %d", c.coll, lookups, c.lookups)
		}
		for _, call := range calls[:c.lookups] {
			want := mustDoc(bson.D{{Key: "listCollections", Value: int32(1)}, {Key: "filter", Value: bson.D{{Key: "name", Value: call.cmd.Lookup("filter", "name").StringValue()}}}})
			if call.ns != "app.$cmd.listCollections" || call.db != testDB || call.rp.Mode() != readpref.SecondaryMode || !bytes.Equal(call.cmd, want) {
				t.Errorf("%s: lookup %+v", c.coll, call)
			}
		}
	}
	if n := h.totalCalls() - len(h.shards[0].calls()); n != 0 {
		t.Errorf("other shards received %d commands", n)
	}
	// Other stages first: no lookup.
	before := h.totalCalls()
	if r := h.do(agg("v", bson.A{match(bson.D{}), stage("$indexStats", bson.D{})})); !bsonutil.IsOK(r) || h.totalCalls() != before+1 {
		t.Errorf("not first: %v", bson.Raw(r))
	}
	// In a database without sharded collections, views can't be over a
	// sharded collection: no lookup.
	before = h.totalCalls()
	cmd := append(indexStats("v"), bson.E{Key: "$db", Value: "other"})
	if r := h.r.Handle(t.Context(), Request{Command: mustDoc(cmd)}); !bsonutil.IsOK(r) || h.totalCalls() != before+1 {
		t.Errorf("other database: %v", bson.Raw(r))
	}

	// listCollections fails.
	denied := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "not authorized"}, {Key: "code", Value: int32(13)},
		{Key: "codeName", Value: "Unauthorized"}}
	h.shards[0].find = func(bsoncore.Document) (bsoncore.Document, error) { return mustDoc(denied), nil }
	wantDoc(t, "denied", h.do(indexStats("v")), denied)
	h.shards[0].find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("boom") }
	if r := h.do(indexStats("v")); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s1: boom" {
		t.Errorf("transport: %v", bson.Raw(r))
	}
	h.shards[0].find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 1.0}}), nil
	}
	if r := h.do(indexStats("v")); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s1 returned a listCollections reply without a valid cursor" {
		t.Errorf("malformed: %v", bson.Raw(r))
	}
	// A view whose viewOn isn't a string is not followed.
	h.shards[0].find = func(cmd bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A{bson.D{{Key: "name", Value: "v"},
			{Key: "type", Value: "view"}, {Key: "options", Value: bson.D{{Key: "viewOn", Value: 1}}}}}}, {Key: "id", Value: int64(0)},
			{Key: "ns", Value: "app.$cmd.listCollections"}}}, {Key: "ok", Value: 1.0}}), nil
	}
	if r := h.do(indexStats("v")); !bsonutil.IsOK(r) {
		t.Errorf("odd view: %v", bson.Raw(r))
	}
}

func TestIndexStatsRules(t *testing.T) {
	for path, want := range map[string]statsRule{
		"name": commonValue, "key": firstValue, "host": shimHost, "size": summed, "spec": firstValue,
		"accesses": subDocument, "accesses.ops": summed, "accesses.docsRead": summed, "accesses.since": earliest,
		"cacheStats": subDocument, "cacheStats.blksRead": summed, "cacheStats.blksHit": summed, "cacheStats.hitRatio": blocksHitRatio,
		"unusedStorageSize": subDocument, "unusedStorageSize.unusedSizeBytes": summed,
		"unusedStorageSize.unusedSizePercent": unusedSizeRatio, "building": breakdownOnly, "shard": breakdownOnly,
		"spec.name": breakdownOnly,
	} {
		if got := indexStatsRule(path); got != want {
			t.Errorf("%s: %d, want %d", path, got, want)
		}
	}
	if _, ok := first([]source{{doc: mustDoc(bson.D{})}}, "x"); ok {
		t.Error("first found a missing field")
	}
}
