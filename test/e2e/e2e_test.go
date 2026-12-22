package e2e

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

var bg = context.Background()

// requireCode asserts that err is a server error with code whose message
// contains every substring in want.
func requireCode(t *testing.T, err error, code int32, want ...string) {
	t.Helper()
	var se mongo.ServerError
	if !errors.As(err, &se) || !se.HasErrorCode(int(code)) {
		t.Fatalf("expected error code %d, got %v", code, err)
	}
	for _, w := range want {
		if !strings.Contains(err.Error(), w) {
			t.Fatalf("error %q does not contain %q", err, w)
		}
	}
}

func issue(n int) string { return fmt.Sprintf("%s%d", mongoerr.IssueURL, n) }

func TestHandshakeLooksLikeMongos(t *testing.T) {
	e := newEnv(t)
	for _, name := range []string{"hello", "isMaster"} {
		var r bson.M
		if err := e.client.Database("admin").RunCommand(bg, bson.D{{Key: name, Value: 1}}).Decode(&r); err != nil {
			t.Fatal(err)
		}
		if r["msg"] != "isdbgrid" || r["ok"] != 1.0 {
			t.Fatalf("%s: %v", name, r)
		}
		if _, ok := r["setName"]; ok {
			t.Fatalf("%s advertises a replica set: %v", name, r)
		}
	}
	var bi bson.M
	if err := e.client.Database("admin").RunCommand(bg, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&bi); err != nil || bi["version"] != router.CompatibleServerVersion {
		t.Fatalf("buildInfo %v %v", bi, err)
	}
	if err := e.client.Ping(bg, readpref.Primary()); err != nil {
		t.Fatal(err)
	}
}

// TestLegacyOpQueryHandshake speaks the raw wire protocol like an old driver.
func TestLegacyOpQueryHandshake(t *testing.T) {
	e := newEnv(t)
	c, err := net.Dial("tcp", e.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r := bufio.NewReader(c)
	c.Write(wire.BuildQuery(1, "admin.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("isMaster", 1).AppendBoolean("helloOk", true).Build()))
	m, err := wire.ReadMessage(r)
	if err != nil {
		t.Fatal(err)
	}
	_, doc, err := wire.ParseReply(m)
	if err != nil || !doc.Lookup("ismaster").Boolean() || doc.Lookup("msg").StringValue() != "isdbgrid" || !doc.Lookup("helloOk").Boolean() {
		t.Fatalf("reply %v %v", doc, err)
	}
	// Legacy drivers (for example the Java driver 3.x used by YCSB 0.17.0)
	// also send buildinfo as OP_QUERY while connecting.
	c.Write(wire.BuildQuery(2, "admin.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("buildinfo", 1).Build()))
	if m, err = wire.ReadMessage(r); err != nil {
		t.Fatal(err)
	}
	flags, doc, err := wire.ParseReply(m)
	if err != nil || flags != 0 || m.Header.ResponseTo != 2 || doc.Lookup("version").StringValue() != router.CompatibleServerVersion ||
		doc.Lookup("ok").Double() != 1 {
		t.Fatalf("buildinfo reply %d %v %v", flags, doc, err)
	}
	// Other commands are rejected over OP_QUERY.
	c.Write(wire.BuildQuery(3, "admin.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("ping", 1).Build()))
	if m, err = wire.ReadMessage(r); err != nil {
		t.Fatal(err)
	}
	if flags, doc, err = wire.ParseReply(m); err != nil || flags&wire.ReplyFlagQueryFailure == 0 || doc.Lookup("code").Int32() != 352 {
		t.Fatalf("ping over OP_QUERY: %d %v %v", flags, doc, err)
	}
	// Transactions sent over OP_MSG are rejected before reaching any shard.
	txn := bsoncore.NewDocumentBuilder().AppendString("insert", plainColl).
		AppendArray("documents", bsoncore.NewArrayBuilder().AppendDocument(bsoncore.NewDocumentBuilder().AppendInt32("a", 1).Build()).Build()).
		AppendDocument("lsid", bsoncore.NewDocumentBuilder().AppendBinary("id", 4, make([]byte, 16)).Build()).
		AppendInt64("txnNumber", 1).AppendBoolean("startTransaction", true).AppendBoolean("autocommit", false).
		AppendString("$db", e.db).Build()
	c.Write(wire.BuildMsg(4, 0, 0, txn))
	m, err = wire.ReadMessage(r)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := wire.ParseMsg(m)
	if err != nil || msg.Body.Lookup("code").Int32() != mongoerr.CodeCommandNotSupported ||
		!strings.Contains(msg.Body.Lookup("errmsg").StringValue(), "two-phase commit") {
		t.Fatalf("transaction reply %v %v", msg.Body, err)
	}
	if n := e.countOn(0, plainColl, bson.D{}); n != 0 {
		t.Fatalf("transactional insert was applied (%d docs)", n)
	}
}

func TestInsertAndFindAcrossKeyTypes(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	keys := []any{
		int32(1), int64(2), 3.5, "alice", "bob", bson.NewObjectID(), true, false,
		bson.DateTime(1700000000000), bson.Timestamp{T: 5, I: 1}, bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")},
	}
	for i, k := range keys {
		if _, err := users.InsertOne(bg, bson.D{{Key: "userId", Value: k}, {Key: "i", Value: i}}); err != nil {
			t.Fatalf("insert %v: %v", k, err)
		}
	}
	for i, k := range keys {
		want := shardOf(t, k)
		for s := range numShards {
			n := e.countOn(s, usersColl, bson.D{{Key: "i", Value: i}})
			if (s == want) != (n == 1) {
				t.Fatalf("key %v (%T): %d copies on shard %d, expected it only on shard %d", k, k, n, s, want)
			}
		}
		var got bson.M
		if err := users.FindOne(bg, bson.D{{Key: "userId", Value: k}}).Decode(&got); err != nil || got["i"] != int32(i) {
			t.Fatalf("find %v: %v %v", k, got, err)
		}
	}
}

func TestNumericShardKeyEquivalence(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	if _, err := users.InsertOne(bg, bson.D{{Key: "userId", Value: int32(7)}}); err != nil {
		t.Fatal(err)
	}
	for _, f := range []bson.D{
		{{Key: "userId", Value: int64(7)}},
		{{Key: "userId", Value: 7.0}},
		{{Key: "userId", Value: bson.D{{Key: "$eq", Value: 7.0}}}},
	} {
		if err := users.FindOne(bg, f).Err(); err != nil {
			t.Errorf("find %v: %v", f, err)
		}
	}
}

func userDocs(keys []int64) []any {
	docs := make([]any, len(keys))
	for i, k := range keys {
		docs[i] = bson.D{{Key: "userId", Value: k}, {Key: "n", Value: i}}
	}
	return docs
}

func TestInsertManyUnorderedSplitsByShard(t *testing.T) {
	e := newEnv(t)
	const n = 3000
	keys := make([]int64, n)
	want := make([]int64, numShards)
	for i := range keys {
		keys[i] = int64(i)
		want[shardOf(t, keys[i])]++
	}
	res, err := e.coll(usersColl).InsertMany(bg, userDocs(keys), options.InsertMany().SetOrdered(false))
	if err != nil || len(res.InsertedIDs) != n {
		t.Fatalf("InsertMany: %v", err)
	}
	for s := range numShards {
		if got := e.countOn(s, usersColl, bson.D{}); got != want[s] || got == 0 {
			t.Errorf("shard %d holds %d documents, want %d", s, got, want[s])
		}
	}
}

func TestInsertManyOrderedAcrossShardsIsRejected(t *testing.T) {
	e := newEnv(t)
	keys := []int64{keysOn(t, 0, 1)[0], keysOn(t, 1, 1)[0]}
	_, err := e.coll(usersColl).InsertMany(bg, userDocs(keys))
	requireCode(t, err, mongoerr.CodeNotImplemented, "ordered insert batches that span more than one shard", issue(mongoerr.IssueOrderedInserts))
	for s := range numShards {
		if n := e.countOn(s, usersColl, bson.D{}); n != 0 {
			t.Fatalf("shard %d holds %d documents after a rejected batch", s, n)
		}
	}
	// Ordered batches that stay on one shard are fine.
	if _, err := e.coll(usersColl).InsertMany(bg, userDocs(keysOn(t, 2, 5))); err != nil {
		t.Fatal(err)
	}
	if n := e.countOn(2, usersColl, bson.D{}); n != 5 {
		t.Fatalf("shard 3 holds %d documents", n)
	}
}

func TestWriteErrorsFromSeveralShardsAreCombined(t *testing.T) {
	e := newEnv(t)
	ids := e.coll(byIDColl)
	a, b := keysOn(t, 0, 1)[0], keysOn(t, 2, 1)[0]
	if _, err := ids.InsertMany(bg, []any{bson.D{{Key: "_id", Value: a}}, bson.D{{Key: "_id", Value: b}}}, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	batch := []any{
		bson.D{{Key: "_id", Value: keysOn(t, 1, 1)[0]}},
		bson.D{{Key: "_id", Value: a}}, // duplicate on shard 1
		bson.D{{Key: "_id", Value: keysOn(t, 2, 2)[1]}},
		bson.D{{Key: "_id", Value: b}}, // duplicate on shard 3
		bson.D{{Key: "_id", Value: keysOn(t, 0, 2)[1]}},
	}
	_, err := ids.InsertMany(bg, batch, options.InsertMany().SetOrdered(false))
	var bwe mongo.BulkWriteException
	if !errors.As(err, &bwe) {
		t.Fatalf("expected BulkWriteException, got %v", err)
	}
	if len(bwe.WriteErrors) != 2 || bwe.WriteErrors[0].Index != 1 || bwe.WriteErrors[1].Index != 3 ||
		bwe.WriteErrors[0].Code != 11000 || bwe.WriteErrors[1].Code != 11000 {
		t.Fatalf("write errors %+v", bwe.WriteErrors)
	}
	var total int64
	for s := range numShards {
		total += e.countOn(s, byIDColl, bson.D{})
	}
	if total != 5 {
		t.Fatalf("%d documents stored, want 5", total)
	}
}

func TestGeneratedIDIsRoutedByID(t *testing.T) {
	e := newEnv(t)
	docs := bson.A{}
	for i := range 30 {
		docs = append(docs, bson.D{{Key: "i", Value: i}})
	}
	var r bson.M
	if err := e.client.Database(e.db).RunCommand(bg, bson.D{{Key: "insert", Value: byIDColl}, {Key: "documents", Value: docs},
		{Key: "ordered", Value: false}}).Decode(&r); err != nil || r["n"] != int32(30) {
		t.Fatalf("insert %v %v", r, err)
	}
	for s := range numShards {
		cur, err := e.directColl(s, byIDColl).Find(bg, bson.D{})
		if err != nil {
			t.Fatal(err)
		}
		var got []bson.M
		if err := cur.All(bg, &got); err != nil {
			t.Fatal(err)
		}
		for _, d := range got {
			oid, ok := d["_id"].(bson.ObjectID)
			if !ok || shardOf(t, oid) != s {
				t.Fatalf("document %v on shard %d", d, s)
			}
		}
	}
}

func TestInsertWithoutShardKeyIsRejected(t *testing.T) {
	e := newEnv(t)
	_, err := e.coll(usersColl).InsertOne(bg, bson.D{{Key: "name", Value: "x"}})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound, `does not contain the shard key field "userId"`)
	_, err = e.coll(usersColl).InsertOne(bg, bson.D{{Key: "userId", Value: bson.A{1, 2}}})
	requireCode(t, err, mongoerr.CodeBadValue, "array")
}

func TestUpdates(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	k := keysOn(t, 1, 1)[0]
	if _, err := users.InsertMany(bg, []any{bson.D{{Key: "userId", Value: k}, {Key: "v", Value: 1}}, bson.D{{Key: "userId", Value: k}, {Key: "v", Value: 2}}}); err != nil {
		t.Fatal(err)
	}
	res, err := users.UpdateOne(bg, bson.D{{Key: "userId", Value: k}, {Key: "v", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}}})
	requireCode(t, err, mongoerr.CodeNotImplemented, "additional predicates on [v]")
	res, err = users.UpdateMany(bg, bson.D{{Key: "userId", Value: k}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: 10}}}})
	if err != nil || res.MatchedCount != 2 || res.ModifiedCount != 2 {
		t.Fatalf("UpdateMany %+v %v", res, err)
	}
	if n := e.countOn(1, usersColl, bson.D{{Key: "v", Value: bson.D{{Key: "$gt", Value: 10}}}}); n != 2 {
		t.Fatalf("update not applied on shard 2 (%d)", n)
	}
	// Setting the shard key to its current value is allowed.
	if _, err := users.UpdateOne(bg, bson.D{{Key: "userId", Value: k}}, bson.D{{Key: "$set", Value: bson.D{{Key: "userId", Value: float64(k)}, {Key: "y", Value: 1}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := users.ReplaceOne(bg, bson.D{{Key: "userId", Value: k}}, bson.D{{Key: "userId", Value: k}, {Key: "replaced", Value: true}}); err != nil {
		t.Fatal(err)
	}

	// Upserts create the document on the shard that owns the key.
	up := keysOn(t, 2, 1)[0]
	res, err = users.UpdateOne(bg, bson.D{{Key: "userId", Value: bson.D{{Key: "$eq", Value: up}}}}, bson.D{{Key: "$set", Value: bson.D{{Key: "new", Value: true}}}}, options.UpdateOne().SetUpsert(true))
	if err != nil || res.UpsertedCount != 1 {
		t.Fatalf("upsert %+v %v", res, err)
	}
	if n := e.countOn(2, usersColl, bson.D{{Key: "userId", Value: up}, {Key: "new", Value: true}}); n != 1 {
		t.Fatal("upserted document not on its shard")
	}
}

func TestShardKeyChangesAreRejected(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	k := keysOn(t, 0, 1)[0]
	if _, err := users.InsertOne(bg, bson.D{{Key: "userId", Value: k}}); err != nil {
		t.Fatal(err)
	}
	f := bson.D{{Key: "userId", Value: k}}
	for _, u := range []bson.D{
		{{Key: "$set", Value: bson.D{{Key: "userId", Value: k + 1}}}},
		{{Key: "$unset", Value: bson.D{{Key: "userId", Value: ""}}}},
		{{Key: "$inc", Value: bson.D{{Key: "userId", Value: 1}}}},
		{{Key: "$rename", Value: bson.D{{Key: "userId", Value: "uid"}}}},
	} {
		_, err := users.UpdateOne(bg, f, u)
		requireCode(t, err, mongoerr.CodeImmutableField, "would modify the shard key")
	}
	_, err := users.ReplaceOne(bg, f, bson.D{{Key: "userId", Value: k + 1}})
	requireCode(t, err, mongoerr.CodeImmutableField, "changes the value of the shard key")
	_, err = users.ReplaceOne(bg, f, bson.D{{Key: "other", Value: 1}})
	requireCode(t, err, mongoerr.CodeImmutableField, "must contain the shard key")
	_, err = users.UpdateOne(bg, f, mongo.Pipeline{{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}})
	requireCode(t, err, mongoerr.CodeNotImplemented, "pipeline-style updates")
	if n := e.countOn(0, usersColl, f); n != 1 {
		t.Fatal("document changed by a rejected update")
	}
}

func TestUpdatesAndDeletesWithoutShardKeyAreRejected(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	_, err := users.UpdateMany(bg, bson.D{{Key: "x", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "y", Value: 1}}}})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound, "ambiguous")
	_, err = users.UpdateOne(bg, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "y", Value: 1}}}}, options.UpdateOne().SetUpsert(true))
	requireCode(t, err, mongoerr.CodeShardKeyNotFound)
	_, err = users.DeleteMany(bg, bson.D{})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound)
	_, err = users.DeleteOne(bg, bson.D{{Key: "userId", Value: bson.D{{Key: "$in", Value: bson.A{1, 2}}}}})
	requireCode(t, err, mongoerr.CodeNotImplemented, "$in")
	_, err = users.DeleteOne(bg, bson.D{{Key: "userId", Value: 1}}, options.DeleteOne().SetCollation(&options.Collation{Locale: "en", Strength: 2}))
	requireCode(t, err, mongoerr.CodeNotImplemented, "collation")
}

func TestBulkWriteAcrossShards(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	existing := []int64{keysOn(t, 0, 1)[0], keysOn(t, 1, 1)[0], keysOn(t, 2, 1)[0]}
	if _, err := users.InsertMany(bg, userDocs(existing), options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	fresh := []int64{keysOn(t, 2, 2)[1], keysOn(t, 0, 2)[1]}
	models := []mongo.WriteModel{
		mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "userId", Value: existing[0]}}).SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}),
		mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "userId", Value: fresh[0]}}).SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}).SetUpsert(true),
		mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "userId", Value: existing[1]}}).SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}),
		mongo.NewReplaceOneModel().SetFilter(bson.D{{Key: "userId", Value: fresh[1]}}).SetReplacement(bson.D{{Key: "userId", Value: fresh[1]}}).SetUpsert(true),
		mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "userId", Value: existing[2]}}).SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}),
	}
	res, err := users.BulkWrite(bg, models, options.BulkWrite().SetOrdered(false))
	if err != nil {
		t.Fatal(err)
	}
	if res.MatchedCount != 3 || res.ModifiedCount != 3 || res.UpsertedCount != 2 || len(res.UpsertedIDs) != 2 {
		t.Fatalf("result %+v", res)
	}
	if _, ok := res.UpsertedIDs[1]; !ok {
		t.Fatalf("upserted index 1 missing: %v", res.UpsertedIDs)
	}
	if _, ok := res.UpsertedIDs[3]; !ok {
		t.Fatalf("upserted index 3 missing: %v", res.UpsertedIDs)
	}
	for _, k := range fresh {
		if n := e.countOn(shardOf(t, k), usersColl, bson.D{{Key: "userId", Value: k}}); n != 1 {
			t.Fatalf("upsert of %d not on its shard", k)
		}
	}

	// The driver sends consecutive models of the same kind as one command;
	// an ordered one spanning shards is rejected before anything is written.
	dels := []mongo.WriteModel{
		mongo.NewDeleteOneModel().SetFilter(bson.D{{Key: "userId", Value: existing[0]}}),
		mongo.NewDeleteOneModel().SetFilter(bson.D{{Key: "userId", Value: existing[1]}}),
		mongo.NewDeleteOneModel().SetFilter(bson.D{{Key: "userId", Value: existing[2]}}),
	}
	_, err = users.BulkWrite(bg, dels)
	requireCode(t, err, mongoerr.CodeNotImplemented, issue(mongoerr.IssueOrderedUpdates))
	for _, k := range existing {
		if n := e.countOn(shardOf(t, k), usersColl, bson.D{{Key: "userId", Value: k}}); n != 1 {
			t.Fatalf("rejected ordered batch deleted %d", k)
		}
	}
	dres, err := users.BulkWrite(bg, dels, options.BulkWrite().SetOrdered(false))
	if err != nil || dres.DeletedCount != 3 {
		t.Fatalf("deletes %+v %v", dres, err)
	}
}

func TestDeletes(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	k := keysOn(t, 2, 1)[0]
	if _, err := users.InsertMany(bg, userDocs([]int64{k, k, k})); err != nil {
		t.Fatal(err)
	}
	if res, err := users.DeleteOne(bg, bson.D{{Key: "userId", Value: k}}); err != nil || res.DeletedCount != 1 {
		t.Fatalf("DeleteOne %+v %v", res, err)
	}
	if res, err := users.DeleteMany(bg, bson.D{{Key: "userId", Value: bson.D{{Key: "$eq", Value: k}}}}); err != nil || res.DeletedCount != 2 {
		t.Fatalf("DeleteMany %+v %v", res, err)
	}
}

func TestFindRestrictions(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	k := keysOn(t, 0, 1)[0]
	docs := make([]any, 150)
	for i := range docs {
		docs[i] = bson.D{{Key: "userId", Value: k}, {Key: "i", Value: i}}
	}
	if _, err := users.InsertMany(bg, docs); err != nil {
		t.Fatal(err)
	}
	_, err := users.Find(bg, bson.D{})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound)
	_, err = users.Find(bg, bson.D{{Key: "userId", Value: k}, {Key: "i", Value: 3}})
	requireCode(t, err, mongoerr.CodeNotImplemented, issue(mongoerr.IssueFindAnd))
	_, err = users.Find(bg, bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: "userId", Value: k}}}}})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound)
	_, err = users.Find(bg, bson.D{{Key: "userId", Value: bson.D{{Key: "$gte", Value: k}}}})
	requireCode(t, err, mongoerr.CodeNotImplemented, "$gte")
	_, err = users.Find(bg, bson.D{{Key: "userId", Value: k}}, options.Find().SetCollation(&options.Collation{Locale: "en"}))
	requireCode(t, err, mongoerr.CodeNotImplemented, "collation")

	// More results than the default first batch: descriptive error.
	_, err = users.Find(bg, bson.D{{Key: "userId", Value: k}})
	requireCode(t, err, mongoerr.CodeNotImplemented, "single batch", issue(mongoerr.IssueCursors))
	// Asking for everything in the first batch works, including sort,
	// projection, skip and limit.
	cur, err := users.Find(bg, bson.D{{Key: "userId", Value: k}}, options.Find().SetBatchSize(1000).
		SetSort(bson.D{{Key: "i", Value: -1}}).SetProjection(bson.D{{Key: "i", Value: 1}, {Key: "_id", Value: 0}}).SetSkip(10).SetLimit(120))
	if err != nil {
		t.Fatal(err)
	}
	var got []bson.M
	if err := cur.All(bg, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 120 || got[0]["i"] != int32(139) || len(got[0]) != 1 {
		t.Fatalf("got %d docs, first %v", len(got), got[0])
	}
	var one bson.M
	if err := users.FindOne(bg, bson.D{{Key: "userId", Value: k}}, options.FindOne().SetSort(bson.D{{Key: "i", Value: 1}})).Decode(&one); err != nil || one["i"] != int32(0) {
		t.Fatalf("FindOne %v %v", one, err)
	}
	if err := users.FindOne(bg, bson.D{{Key: "userId", Value: k + 1000003}}).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
		t.Fatalf("missing key: %v", err)
	}
}

func TestUnshardedCollectionsLiveOnClusterOne(t *testing.T) {
	e := newEnv(t)
	plain := e.coll(plainColl)
	docs := make([]any, 50)
	for i := range docs {
		docs[i] = bson.D{{Key: "i", Value: i}}
	}
	if _, err := plain.InsertMany(bg, docs); err != nil {
		t.Fatal(err)
	}
	if n := e.countOn(0, plainColl, bson.D{}); n != 50 {
		t.Fatalf("cluster 1 holds %d documents", n)
	}
	for s := 1; s < numShards; s++ {
		if n := e.countOn(s, plainColl, bson.D{}); n != 0 {
			t.Fatalf("shard %d holds %d unsharded documents", s+1, n)
		}
	}
	cur, err := plain.Find(bg, bson.D{{Key: "i", Value: bson.D{{Key: "$gte", Value: 40}}}})
	if err != nil {
		t.Fatal(err)
	}
	var got []bson.M
	if err := cur.All(bg, &got); err != nil || len(got) != 10 {
		t.Fatalf("find %d %v", len(got), err)
	}
	if res, err := plain.UpdateMany(bg, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}}}); err != nil || res.ModifiedCount != 50 {
		t.Fatalf("update %+v %v", res, err)
	}
	if res, err := plain.DeleteMany(bg, bson.D{{Key: "i", Value: bson.D{{Key: "$lt", Value: 25}}}}); err != nil || res.DeletedCount != 25 {
		t.Fatalf("delete %+v %v", res, err)
	}
}

func TestUnsupportedOperations(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	_, err := users.Aggregate(bg, mongo.Pipeline{{{Key: "$match", Value: bson.D{{Key: "userId", Value: 1}}}}})
	requireCode(t, err, mongoerr.CodeCommandNotSupported, "aggregate", issue(mongoerr.IssueAggregateMatch))
	_, err = users.CountDocuments(bg, bson.D{{Key: "userId", Value: 1}})
	requireCode(t, err, mongoerr.CodeCommandNotSupported, "aggregate")
	_, err = users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}})
	requireCode(t, err, mongoerr.CodeCommandNotSupported, "indexes (createIndexes)", issue(mongoerr.IssueIndexes))
	err = users.Indexes().DropOne(bg, "a_1")
	requireCode(t, err, mongoerr.CodeCommandNotSupported, "indexes (dropIndexes)", issue(mongoerr.IssueIndexes))
	err = users.FindOneAndUpdate(bg, bson.D{{Key: "userId", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}).Err()
	requireCode(t, err, mongoerr.CodeCommandNotFound, "findAndModify")
	_, err = users.Distinct(bg, "a", bson.D{{Key: "userId", Value: 1}}).Raw()
	requireCode(t, err, mongoerr.CodeCommandNotFound, "distinct")
	_, err = e.client.Database(router.ReservedDatabase).Collection("topology").DeleteMany(bg, bson.D{})
	requireCode(t, err, mongoerr.CodeInvalidNamespace)
}

func TestTransactionsAreRejected(t *testing.T) {
	e := newEnv(t)
	sess, err := e.client.StartSession()
	if err != nil {
		t.Logf("StartSession rejected by the driver: %v", err)
		return
	}
	defer sess.EndSession(bg)
	_, err = sess.WithTransaction(bg, func(ctx context.Context) (any, error) {
		return e.coll(plainColl).InsertOne(ctx, bson.D{{Key: "a", Value: 1}})
	})
	if err == nil {
		t.Fatal("transaction succeeded")
	}
	t.Logf("transaction error: %v", err)
	if n := e.countOn(0, plainColl, bson.D{}); n != 0 {
		t.Fatalf("transactional insert was applied (%d docs)", n)
	}
}

func TestUnacknowledgedWrites(t *testing.T) {
	e := newEnv(t)
	coll := e.client.Database(e.db).Collection(usersColl, options.Collection().SetWriteConcern(writeconcern.Unacknowledged()))
	k := keysOn(t, 1, 1)[0]
	res, err := coll.InsertOne(bg, bson.D{{Key: "userId", Value: k}})
	if err != nil || res.Acknowledged {
		t.Fatalf("insert %+v %v", res, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for e.countOn(1, usersColl, bson.D{{Key: "userId", Value: k}}) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("unacknowledged insert never applied")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestLargeBatchesAreSplit(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	pad := strings.Repeat("x", 1<<20)
	const n = 60 // ~60 MiB: larger than one message and than one shard command.
	keys := make([]int64, n)
	for i := range keys {
		keys[i] = int64(i)
	}
	docs := make([]any, n)
	for i, k := range keys {
		docs[i] = bson.D{{Key: "userId", Value: k}, {Key: "pad", Value: pad}}
	}
	if _, err := users.InsertMany(bg, docs, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	// An ordered single-shard batch larger than 16 MiB is sent in chunks.
	same := make([]any, 40)
	k := keysOn(t, 0, 1)[0] + 1_000_000
	for shardOf(t, k) != 0 {
		k++
	}
	for i := range same {
		same[i] = bson.D{{Key: "userId", Value: k}, {Key: "i", Value: i}, {Key: "pad", Value: pad}}
	}
	if _, err := users.InsertMany(bg, same); err != nil {
		t.Fatal(err)
	}
	var total int64
	for s := range numShards {
		total += e.countOn(s, usersColl, bson.D{})
	}
	if total != n+40 {
		t.Fatalf("%d documents stored, want %d", total, n+40)
	}
}

func TestConcurrentClients(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	const workers, perWorker = 16, 100
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWorker {
				k := int64(w*perWorker + i)
				if _, err := users.InsertOne(bg, bson.D{{Key: "userId", Value: k}}); err != nil {
					errs <- err
					return
				}
				if err := users.FindOne(bg, bson.D{{Key: "userId", Value: k}}).Err(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var total int64
	for s := range numShards {
		total += e.countOn(s, usersColl, bson.D{})
	}
	if total != workers*perWorker {
		t.Fatalf("%d documents, want %d", total, workers*perWorker)
	}
}

func TestSecondaryPreferredReads(t *testing.T) {
	e := newEnv(t)
	k := keysOn(t, 2, 1)[0]
	if _, err := e.coll(usersColl).InsertOne(bg, bson.D{{Key: "userId", Value: k}}); err != nil {
		t.Fatal(err)
	}
	coll := e.client.Database(e.db).Collection(usersColl, options.Collection().SetReadPreference(readpref.SecondaryPreferred()))
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := coll.FindOne(bg, bson.D{{Key: "userId", Value: k}}).Err()
		if err == nil {
			return
		}
		if !errors.Is(err, mongo.ErrNoDocuments) || time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond) // replica lag on multi-node shards
	}
}

// TestClientDeadlinesAndMaxTimeMS is a regression test: drivers turn context
// deadlines into maxTimeMS, which must reach the shard exactly once.
func TestClientDeadlinesAndMaxTimeMS(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithTimeout(bg, 30*time.Second)
	defer cancel()
	users := e.coll(usersColl)
	k := keysOn(t, 1, 1)[0]
	if _, err := users.InsertOne(ctx, bson.D{{Key: "userId", Value: k}}); err != nil {
		t.Fatal(err)
	}
	if err := users.FindOne(ctx, bson.D{{Key: "userId", Value: k}}).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := users.UpdateOne(ctx, bson.D{{Key: "userId", Value: k}}, bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := users.DeleteOne(ctx, bson.D{{Key: "userId", Value: k}}); err != nil {
		t.Fatal(err)
	}
	if cluster.External {
		return // $where is not available on every MongoDB-compatible database.
	}
	if _, err := e.coll(plainColl).InsertOne(bg, bson.D{{Key: "a", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	err := e.client.Database(e.db).RunCommand(bg, bson.D{{Key: "find", Value: plainColl},
		{Key: "filter", Value: bson.D{{Key: "$where", Value: "sleep(1000) || true"}}}, {Key: "maxTimeMS", Value: 50}}).Err()
	requireCode(t, err, 50) // MaxTimeMSExpired, enforced by the shard
}
