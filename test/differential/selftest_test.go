package differential

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// These tests check the harness itself: each one creates a divergence
// between the shim's clusters and the reference behind the harness's back,
// and asserts that the harness reports it. Without them, a harness bug
// (for example a comparison that always succeeds) would make every
// differential test pass vacuously.

// recorder captures the failures the harness reports instead of failing
// the test. Fatal errors still fail the test.
type recorder struct {
	*testing.T
	errs []string
}

func (r *recorder) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}
func (r *recorder) Error(args ...any) { r.errs = append(r.errs, fmt.Sprint(args...)) }

// mustCatch runs fn with the harness's failures captured, and fails unless
// one of them contains want.
func mustCatch(t *testing.T, h *harness, want string, fn func()) {
	t.Helper()
	rec := &recorder{T: t}
	h.t = rec
	fn()
	h.t = t
	for _, e := range rec.errs {
		if strings.Contains(e, want) {
			return
		}
	}
	t.Errorf("the harness did not report %q; it reported %q", want, rec.errs)
}

func insertDirect(t *testing.T, db *mongo.Database, coll string, doc bson.D) {
	t.Helper()
	if _, err := db.Collection(coll).InsertOne(bg, doc); err != nil {
		t.Fatal(err)
	}
}

func TestHarnessDetectsMissingDocuments(t *testing.T) {
	h := newHarness(t)
	insertDirect(t, h.ref, plainColl, d{e("_id", 1)})
	mustCatch(t, h, "contents of plain differ", func() { h.compareState("check", stepOpts{}) })
}

func TestHarnessDetectsDifferentDocuments(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 1, 1, 1)[0]
	insertDirect(t, h.ref, usersColl, d{e("_id", 1), e("userId", k), e("v", int32(1))})
	insertDirect(t, h.shards[1], usersColl, d{e("_id", 1), e("userId", k), e("v", int64(1))}) // same value, other type
	mustCatch(t, h, "contents of users differ", func() { h.compareState("check", stepOpts{}) })
}

func TestHarnessDetectsFieldOrder(t *testing.T) {
	h := newHarness(t)
	insertDirect(t, h.ref, plainColl, d{e("_id", 1), e("a", 1), e("b", 2)})
	insertDirect(t, h.shards[0], plainColl, d{e("_id", 1), e("b", 2), e("a", 1)})
	mustCatch(t, h, "contents of plain differ", func() { h.compareState("check", stepOpts{}) })
}

func TestHarnessDetectsMisplacedDocuments(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 2, 1, 1)[0]
	doc := d{e("_id", 1), e("userId", k)}
	insertDirect(t, h.ref, usersColl, doc)
	insertDirect(t, h.shards[0], usersColl, doc)
	mustCatch(t, h, "document on cluster 1 belongs on cluster 3", func() { h.compareState("check", stepOpts{}) })

	h2 := newHarness(t)
	insertDirect(t, h2.ref, plainColl, d{e("_id", 1)})
	insertDirect(t, h2.shards[2], plainColl, d{e("_id", 1)})
	mustCatch(t, h2, "document on cluster 3 belongs on cluster 1", func() { h2.compareState("check", stepOpts{}) })
}

func TestHarnessDetectsDifferentFindResults(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 0, 1, 1)[0]
	h.insert(usersColl, d{e("_id", 1), e("userId", k), e("i", 1)}, d{e("_id", 2), e("userId", k), e("i", 2)})
	// An extra matching document on the reference only.
	insertDirect(t, h.ref, usersColl, d{e("_id", 3), e("userId", k), e("i", 3)})
	mustCatch(t, h, "results differ", func() {
		h.command("find", find(usersColl, d{e("userId", k)}))
	})
	// Sorted results are compared in order, unsorted ones as multisets.
	shim, ref := []string{`{"a":1}`, `{"a":2}`}, []string{`{"a":2}`, `{"a":1}`}
	mustCatch(t, h, "differ", func() { h.compareDocs("x", shim, ref, true) })
	rec := &recorder{T: t}
	h.t = rec
	h.compareDocs("x", shim, ref, false)
	h.t = t
	if len(rec.errs) != 0 {
		t.Errorf("unordered comparison reported %q", rec.errs)
	}
}

func TestHarnessDetectsDifferentReplies(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 1, 1, 1)[0]
	h.insert(usersColl, d{e("_id", 1), e("userId", k)})
	insertDirect(t, h.ref, usersColl, d{e("_id", 2), e("userId", k)})
	// The update matches 2 documents on the reference and 1 on the shim.
	mustCatch(t, h, "replies differ", func() {
		h.command("update", updateCmd(usersColl, true, upd(d{e("userId", k)}, d{e("$set", d{e("x", 1)})}, e("multi", true))))
	})
}

func TestHarnessDetectsUnexpectedOutcomes(t *testing.T) {
	h := newHarness(t)
	mustCatch(t, h, "shim failed", func() {
		h.command("bad", d{e("insert", plainColl), e("documents", bson.A{d{e("_id", 1)}}), e("bogus", 1)})
	})
	mustCatch(t, h, "want error code 40415", func() {
		h.command("good", d{e("insert", plainColl), e("documents", bson.A{d{e("_id", 2)}})}, wantError(40415))
	})
	mustCatch(t, h, "want 1 write errors", func() {
		h.command("good", d{e("insert", plainColl), e("documents", bson.A{d{e("_id", 3)}})}, wantWriteErrors(1))
	})
	mustCatch(t, h, "want 0 write errors", func() {
		h.command("dup", d{e("insert", plainColl), e("documents", bson.A{d{e("_id", 3)}})})
	})
	mustCatch(t, h, "use wantDocs(0)", func() { h.command("empty", find(plainColl, d{e("_id", 99)})) })
	mustCatch(t, h, "the test expects 5", func() { h.command("count", find(plainColl, d{}), wantDocs(5)) })
	mustCatch(t, h, "want error code 2", func() { h.command("find ok", find(plainColl, d{}), wantError(2)) })
	mustCatch(t, h, "find failed", func() { h.command("find bad", find(plainColl, d{e("_id", d{e("$nosuch", 1)})})) })
	mustCatch(t, h, "reference failed", func() {
		h.driver("driver error", func(db *mongo.Database) (any, error) {
			return db.Collection(plainColl).InsertOne(bg, d{e("_id", 2)}) // a duplicate
		})
	})
	mustCatch(t, h, "want 2 write errors", func() {
		h.driver("driver error", func(db *mongo.Database) (any, error) {
			return db.Collection(plainColl).InsertOne(bg, d{e("_id", 2)}) // a duplicate
		}, wantWriteErrors(2))
	})
}

func TestHarnessDetectsDifferentDriverResults(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 2, 1, 1)[0]
	h.insert(usersColl, d{e("_id", 1), e("userId", k)})
	insertDirect(t, h.ref, usersColl, d{e("_id", 2), e("userId", k)})
	mustCatch(t, h, "results differ", func() {
		h.driver("DeleteMany", func(db *mongo.Database) (any, error) {
			return db.Collection(usersColl).DeleteMany(bg, d{e("userId", k)})
		})
	})
}

func TestHarnessUnacknowledgedTimeout(t *testing.T) {
	old := convergeTimeout
	convergeTimeout = 200 * time.Millisecond
	t.Cleanup(func() { convergeTimeout = old })
	h := newHarness(t)
	insertDirect(t, h.ref, plainColl, d{e("_id", 1)})
	start := time.Now()
	mustCatch(t, h, "contents of plain differ", func() { h.compareState("w0", stepOpts{unacknowledged: true}) })
	if time.Since(start) < convergeTimeout {
		t.Error("an unacknowledged step did not wait for convergence")
	}
}

func TestNormalizeReply(t *testing.T) {
	h := newHarness(t)
	raw := func(doc bson.D) bson.Raw {
		b, err := bson.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// Top-level field order and server-specific fields do not matter.
	a := raw(d{e("n", 1), e("nModified", 1), e("ok", 1.0), e("operationTime", bson.Timestamp{T: 1}),
		e("writeErrors", bson.A{d{e("index", 0), e("code", 11000), e("errmsg", "x")}})})
	b := raw(d{e("ok", 1.0), e("writeErrors", bson.A{d{e("code", 11000), e("index", 0), e("errmsg", "x")}}),
		e("nModified", 1), e("n", 1), e("$clusterTime", d{})})
	if h.normalizeReply(a) != h.normalizeReply(b) {
		t.Errorf("equivalent replies differ:\n%s\n%s", h.normalizeReply(a), h.normalizeReply(b))
	}
	// Types and values do.
	for _, other := range []bson.D{
		{e("n", int64(1)), e("ok", 1.0)},
		{e("n", 2), e("ok", 1.0)},
		{e("n", 1), e("ok", 1.0), e("extra", true)},
	} {
		if h.normalizeReply(raw(d{e("n", 1), e("ok", 1.0)})) == h.normalizeReply(raw(other)) {
			t.Errorf("different replies compare equal: %v", other)
		}
	}
	// Generated upserted ids are masked only when a step generated ids.
	up := func(id any) bson.Raw {
		return raw(d{e("ok", 1.0), e("upserted", bson.A{d{e("index", 0), e("_id", id)}})})
	}
	if h.normalizeReply(up(bson.NewObjectID())) == h.normalizeReply(up(bson.NewObjectID())) {
		t.Error("different upserted ids compare equal without generatesIDs")
	}
	h.generated[usersColl] = true
	if h.normalizeReply(up(bson.NewObjectID())) != h.normalizeReply(up(bson.NewObjectID())) {
		t.Error("generated upserted ids are not masked")
	}
	if h.normalizeReply(up(1)) == h.normalizeReply(up(2)) {
		t.Error("explicit upserted ids are masked")
	}
	if h.normalizeReply(nil) != "<no reply>" {
		t.Error("missing reply")
	}
}

func TestDescribe(t *testing.T) {
	for _, c := range []struct {
		v    any
		err  error
		want string
	}{
		{nil, nil, "<nil> / error: <nil>"},
		{(*mongo.UpdateResult)(nil), nil, "<nil result>"},
		{&mongo.DeleteResult{DeletedCount: 2, Acknowledged: true}, nil, "{DeletedCount:2 Acknowledged:true}"},
		{[]bson.Raw{}, nil, "[]"},
		{nil, mongo.CommandError{Code: 2, Name: "BadValue", Message: "m"}, `CommandError{2 BadValue "m"}`},
		{nil, mongo.WriteException{WriteErrors: mongo.WriteErrors{{Index: 1, Code: 11000, Message: "dup"}}},
			`WriteException[{index:1 code:11000 "dup"}]`},
		{nil, mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{{WriteError: mongo.WriteError{Index: 3, Code: 14}}}},
			`BulkWriteException[{index:3 code:14 ""}]`},
		{nil, fmt.Errorf("plain"), "error: plain"},
	} {
		if got := describe(c.v, c.err); !strings.Contains(got, c.want) {
			t.Errorf("describe(%v, %v) = %q, want it to contain %q", c.v, c.err, got, c.want)
		}
	}
}

func TestHarnessComparesAggregatesWithTheOwningCluster(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 1, 1, 1)[0]
	for _, c := range []struct {
		cmd  bson.D
		want int
	}{
		{aggregate(usersColl, bson.A{matchKey(k)}), 1},
		{aggregate(usersColl, bson.A{matchKey(d{e("$eq", int32(k))}), st("$count", "n")}), 1},
		{aggregate(byIDColl, bson.A{st("$match", d{e("_id", "alice")})}), shardOf(t, "alice")},
		{aggregate(plainColl, bson.A{matchKey(k)}), 0},
		{aggregate(plainColl, bson.A{}), 0},
	} {
		if got := h.aggregateOwner(c.cmd); got != c.want {
			t.Errorf("aggregateOwner(%v) = %d, want %d", c.cmd, got, c.want)
		}
	}
	h.insert(usersColl, d{e("_id", 1), e("userId", k)})
	// With the harness reading the wrong cluster as the owner, the shim's
	// result no longer matches the "owner's", which must be reported.
	h.shards[0], h.shards[1] = h.shards[1], h.shards[0]
	mustCatch(t, h, "results on the owning cluster 2 differ: shim has 1 documents, cluster 2 0", func() {
		h.command("aggregate", aggregate(usersColl, bson.A{matchKey(k)}))
	})
	h.shards[0], h.shards[1] = h.shards[1], h.shards[0]
	// An error on the owning cluster alone is reported too: the hinted index
	// exists on the reference and the real owner, but not on the cluster the
	// harness is made to read.
	for _, db := range []*mongo.Database{h.ref, h.shards[1]} {
		if _, err := db.Collection(usersColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: d{e("x", 1)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.shards[0].CreateCollection(bg, usersColl); err != nil {
		t.Fatal(err) // without a collection, a hint is not checked
	}
	h.shards[0], h.shards[1] = h.shards[1], h.shards[0]
	mustCatch(t, h, "aggregate failed on cluster 2", func() {
		h.command("hint", aggregate(usersColl, bson.A{matchKey(k)}, e("hint", "x_1")), wantDocs(1))
	})
	h.shards[0], h.shards[1] = h.shards[1], h.shards[0]
}
