package differential

import (
	"math"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// keyValues are shard key values of every supported BSON type.
func keyValues() []any {
	return []any{
		int32(1), int64(2), 3.5, -0.25, "alice", "", "日本語", bson.ObjectID{1, 2, 3}, true, false,
		bson.DateTime(1700000000000), bson.DateTime(-5), bson.Timestamp{T: 5, I: 1},
		bson.Binary{Subtype: 0, Data: []byte("raw")}, bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")},
	}
}

func insertCmd(coll string, ordered bool, docs ...any) bson.D {
	return d{e("insert", coll), e("documents", bson.A(docs)), e("ordered", ordered)}
}

func TestInsertShardKeyTypes(t *testing.T) {
	h := newHarness(t)
	for i, k := range keyValues() {
		h.command("insert one", insertCmd(usersColl, true, d{e("_id", i), e("userId", k), e("i", i)}))
	}
	// Numerically equal keys of different types route identically.
	h.command("numeric", insertCmd(usersColl, false, d{e("_id", 100), e("userId", int32(7))},
		d{e("_id", 101), e("userId", int64(7))}, d{e("_id", 102), e("userId", 7.0)}, d{e("_id", 103), e("userId", math.Copysign(0, -1))},
		d{e("_id", 104), e("userId", int64(0))}))
	// Every key type in one unordered batch spanning all clusters, on the
	// _id-sharded collection.
	var docs []any
	for i, k := range keyValues() {
		docs = append(docs, d{e("_id", k), e("i", i)})
	}
	h.command("all types by _id", insertCmd(byIDColl, false, docs...))
}

// TestInsertValueFidelity checks that every BSON type, nesting and unusual
// field names survive the trip through the shim unchanged.
func TestInsertValueFidelity(t *testing.T) {
	h := newHarness(t)
	values := d{
		e("double", 1.5), e("nan", math.NaN()), e("inf", math.Inf(-1)), e("negZero", math.Copysign(0, -1)), e("string", "s"), e("doc", d{e("a", d{e("b", bson.A{1, d{}})})}),
		e("array", bson.A{1, "two", bson.A{3}, d{e("four", 4)}}), e("emptyDoc", d{}), e("emptyArray", bson.A{}),
		e("binary", bson.Binary{Subtype: 0x80, Data: []byte{0, 1}}), e("undefined", bson.Undefined{}),
		e("oid", bson.ObjectID{9}), e("bool", false), e("date", bson.DateTime(0)), e("null", nil),
		e("regex", bson.Regex{Pattern: "^a.*", Options: "i"}),
		e("int32", int32(-1)), e("timestamp", bson.Timestamp{T: 1, I: 2}), e("int64", int64(1)<<40),
		e("decimal", bson.NewDecimal128(1, 2)), e("minKey", bson.MinKey{}), e("maxKey", bson.MaxKey{}),
		e("", "empty field name"), e("dotted.name", 1), e("$dollar", 1), e("unicode ✓", "é"),
		e("long", strings.Repeat("x", 10000)),
	}
	// Deprecated types that DocumentDB does not store: there, check that
	// the shim and the reference reject each of them the same way.
	deprecated := d{e("js", bson.JavaScript("function() {}")), e("symbol", bson.Symbol("sym")),
		e("jsScope", bson.CodeWithScope{Code: "x", Scope: d{e("x", 1)}}),
		e("dbPointer", bson.DBPointer{DB: "x.y", Pointer: bson.ObjectID{7}})}
	if documentDB {
		for _, v := range deprecated {
			h.command("unsupported "+v.Key, insertCmd(plainColl, true, d{e("_id", 0), v}), wantError(303))
		}
	} else {
		values = append(values, deprecated...)
	}
	k := keysOn(t, 2, 1, 1)[0]
	h.command("users", insertCmd(usersColl, true, append(d{e("_id", 1), e("userId", k)}, values...)))
	h.command("byid", insertCmd(byIDColl, true, append(d{e("_id", "x")}, values...)))
	h.command("plain", insertCmd(plainColl, true, append(d{e("_id", 1)}, values...)))
	h.command("read back users", d{e("find", usersColl), e("filter", d{e("userId", k)})}, wantDocs(1))
	h.command("read back byid", d{e("find", byIDColl), e("filter", d{e("_id", "x")})}, wantDocs(1))
	h.command("read back plain", d{e("find", plainColl), e("filter", d{})}, wantDocs(1))
}

func TestInsertBatches(t *testing.T) {
	h := newHarness(t)
	// An unordered batch is split across the clusters.
	var docs []any
	for i := range 300 {
		docs = append(docs, d{e("_id", i), e("userId", int64(i)), e("n", i)})
	}
	h.command("unordered across clusters", insertCmd(usersColl, false, docs...))
	// An ordered batch that targets one cluster is forwarded as is.
	docs = nil
	for i, k := range keysOn(t, 1, 50, 1000) {
		docs = append(docs, d{e("_id", 1000+i), e("userId", k)})
	}
	h.command("ordered on one cluster", insertCmd(usersColl, true, docs...))
	h.command("ordered default", d{e("insert", usersColl), e("documents", bson.A{d{e("_id", 5000), e("userId", 1)}})})
	// Unsharded collections accept ordered batches of any size.
	docs = nil
	for i := range 200 {
		docs = append(docs, d{e("_id", i), e("v", i%7)})
	}
	h.command("unsharded ordered", insertCmd(plainColl, true, docs...))
}

func TestInsertErrors(t *testing.T) {
	h := newHarness(t)
	a, b, c := keysOn(t, 0, 2, 1), keysOn(t, 1, 2, 1), keysOn(t, 2, 2, 1)
	h.insert(byIDColl, d{e("_id", a[0])}, d{e("_id", c[0])})
	// Duplicates on two clusters in one unordered batch: the write errors
	// carry the indexes of the client's batch.
	h.command("duplicates on several clusters", insertCmd(byIDColl, false,
		d{e("_id", b[0])}, d{e("_id", a[0])}, d{e("_id", c[1])}, d{e("_id", c[0])}, d{e("_id", a[1])}),
		wantWriteErrors(2))
	// An ordered single-cluster batch stops at its first error.
	h.command("ordered stops at the first error", insertCmd(byIDColl, true,
		d{e("_id", b[1])}, d{e("_id", b[0])}, d{e("_id", keysOn(t, 1, 3, 1)[2])}), wantWriteErrors(1))
	// Duplicates within one batch.
	k := keysOn(t, 2, 3, 1)[2]
	h.command("duplicate within a batch", insertCmd(byIDColl, false, d{e("_id", k)}, d{e("_id", k)}), wantWriteErrors(1))
	// Unsharded collection: ordered batches stop at the first error.
	h.insert(plainColl, d{e("_id", 1)})
	h.command("unsharded ordered", insertCmd(plainColl, true, d{e("_id", 0)}, d{e("_id", 1)}, d{e("_id", 2)}),
		wantWriteErrors(1))
	h.command("unsharded unordered", insertCmd(plainColl, false, d{e("_id", 3)}, d{e("_id", 1)}, d{e("_id", 4)}),
		wantWriteErrors(1))
	// Errors raised by the server for the whole command.
	h.command("unknown field", d{e("insert", plainColl), e("documents", bson.A{d{e("_id", 9)}}), e("bogus", 1)},
		wantError(40415), onDocumentDB(wantError(9)))
	// (Write concern tag modes are not compared: they only exist on replica
	// sets, so a standalone reference rejects them up front.)
	h.command("bad write concern", d{e("insert", usersColl), e("documents", bson.A{d{e("_id", 9), e("userId", 1)}}),
		e("writeConcern", d{e("w", 1), e("bogus", 1)})}, wantError(40415), onDocumentDB(wantError(9)))
}

func TestInsertOptions(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 1, 3, 1)
	for i, wc := range []bson.D{{e("w", 1)}, {e("w", "majority")}, {e("w", 1), e("j", true)}, {e("w", 1), e("wtimeout", 1000)}} {
		h.command("writeConcern", d{e("insert", usersColl), e("documents", bson.A{d{e("_id", i), e("userId", k[0])}}),
			e("writeConcern", wc)})
	}
	h.command("comment", d{e("insert", usersColl), e("documents", bson.A{d{e("_id", 10), e("userId", k[1])}}),
		e("comment", d{e("why", "test")})})
	h.command("maxTimeMS", d{e("insert", usersColl), e("documents", bson.A{d{e("_id", 11), e("userId", k[2])}}),
		e("maxTimeMS", 30000)})

	// Document validation on a sharded collection created with a validator
	// on every cluster.
	h.createCollection(validatedColl, options.CreateCollection().SetValidator(intValidator))
	h.command("validation fails", insertCmd(validatedColl, true, d{e("_id", 1), e("userId", k[0]), e("n", "x")}),
		wantWriteErrors(1))
	h.command("validation fails across clusters", insertCmd(validatedColl, false,
		d{e("_id", 2), e("userId", keysOn(t, 0, 1, 1)[0]), e("n", "x")}, d{e("_id", 3), e("userId", k[1]), e("n", int32(1))},
		d{e("_id", 4), e("userId", keysOn(t, 2, 1, 1)[0]), e("n", 1.5)}), wantWriteErrors(2))
	h.command("bypassDocumentValidation", d{e("insert", validatedColl),
		e("documents", bson.A{d{e("_id", 5), e("userId", k[2]), e("n", "x")}}), e("bypassDocumentValidation", true)})
}

// intValidator requires field n to be an int32. DocumentDB only supports
// $jsonSchema validators.
var intValidator = d{e("$jsonSchema", d{e("properties", d{e("n", d{e("bsonType", "int")})})})}

func TestInsertGeneratedIDs(t *testing.T) {
	h := newHarness(t)
	// Without _id, the shim generates the ObjectId of _id-sharded documents
	// to route them, as a server would.
	var docs []any
	for i := range 30 {
		docs = append(docs, d{e("i", i)})
	}
	h.command("byid without _id", insertCmd(byIDColl, false, docs...), generatesIDs())
	h.command("users without _id", insertCmd(usersColl, false, d{e("userId", 1)}, d{e("userId", "b")}), generatesIDs())
	h.command("plain without _id", insertCmd(plainColl, true, d{e("a", 1)}, d{e("a", 2)}), generatesIDs())
}

func TestInsertLargeBatches(t *testing.T) {
	h := newHarness(t)
	pad := strings.Repeat("x", 1<<20)
	// About 60 MiB: more than one message and more than one command per
	// cluster, so the driver and the shim both split the batch.
	var docs []any
	for i := range 60 {
		docs = append(docs, d{e("_id", i), e("userId", int64(i)), e("pad", pad)})
	}
	h.driver("unordered 60 MiB", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).InsertMany(bg, docs, options.InsertMany().SetOrdered(false))
	})
	// An ordered single-cluster batch over 16 MiB is sent in chunks, and
	// stops at a duplicate in a later chunk.
	keys := keysOn(t, 0, 1, 10_000)
	docs = nil
	for i := range 40 {
		docs = append(docs, d{e("_id", 100+i), e("userId", keys[0]), e("pad", pad)})
	}
	docs[30] = d{e("_id", 100), e("userId", keys[0])}
	h.driver("ordered 40 MiB with a duplicate", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).InsertMany(bg, docs)
	}, wantWriteErrors(1))
}

func TestInsertDriverAPI(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 2, 2, 1)
	h.driver("InsertOne", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).InsertOne(bg, d{e("_id", 1), e("userId", k[0])})
	})
	h.driver("InsertMany unordered", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).InsertMany(bg, []any{d{e("_id", 2), e("userId", 1)}, d{e("_id", 3), e("userId", 2)},
			d{e("_id", 4), e("userId", 3)}}, options.InsertMany().SetOrdered(false))
	})
	h.driver("InsertMany duplicate", func(db *mongo.Database) (any, error) {
		return db.Collection(byIDColl).InsertMany(bg, []any{d{e("_id", 1)}, d{e("_id", 2)}, d{e("_id", 1)}},
			options.InsertMany().SetOrdered(false))
	}, wantWriteErrors(1))
	h.driver("InsertOne duplicate", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).InsertOne(bg, d{e("_id", 1), e("userId", k[0])})
	}, wantWriteErrors(1))
	h.driver("InsertOne unsharded", func(db *mongo.Database) (any, error) {
		return db.Collection(plainColl).InsertOne(bg, d{e("_id", "p"), e("x", 1)})
	})
	// w:0: no reply; the contents must converge.
	h.driver("InsertOne unacknowledged", func(db *mongo.Database) (any, error) {
		coll := db.Collection(usersColl, options.Collection().SetWriteConcern(writeconcern.Unacknowledged()))
		res, err := coll.InsertOne(bg, d{e("_id", 50), e("userId", k[1])})
		return res.Acknowledged, err
	}, unacknowledged())
	h.driver("InsertMany unacknowledged", func(db *mongo.Database) (any, error) {
		coll := db.Collection(byIDColl, options.Collection().SetWriteConcern(writeconcern.Unacknowledged()))
		res, err := coll.InsertMany(bg, []any{d{e("_id", 50)}, d{e("_id", 51)}, d{e("_id", 52)}}, options.InsertMany().SetOrdered(false))
		return res.Acknowledged, err
	}, unacknowledged())
}
