package differential

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

func updateCmd(coll string, ordered bool, stmts ...bson.D) bson.D {
	a := bson.A{}
	for _, s := range stmts {
		a = append(a, s)
	}
	return d{e("update", coll), e("updates", a), e("ordered", ordered)}
}

func upd(q, u any, more ...bson.E) bson.D { return append(d{e("q", q), e("u", u)}, more...) }

// seedUpdate inserts n documents for each key into users and one document
// per key into byid.
func seedUpdate(h *harness, keys []int64, n int) {
	var users, byID []any
	id := 0
	for _, k := range keys {
		for i := range n {
			users = append(users, d{e("_id", id), e("userId", k), e("i", i), e("n", int32(10)), e("s", "str"),
				e("arr", bson.A{int32(3), int32(1), int32(2)}), e("objs", bson.A{d{e("v", 1)}, d{e("v", 5)}}),
				e("sub", d{e("a", 1)})})
			id++
		}
		byID = append(byID, d{e("_id", k), e("n", int32(1))})
	}
	h.insert(usersColl, users...)
	h.insert(byIDColl, byID...)
}

func TestUpdateOperators(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 1, 1, 1)[0]
	seedUpdate(h, []int64{k}, 3)
	q := d{e("userId", k)}
	multi := e("multi", true)
	for _, c := range []struct {
		name string
		u    bson.D
	}{
		{"$set", d{e("$set", d{e("x", 1), e("sub.b", "new")})}},
		{"$set same shard key", d{e("$set", d{e("userId", k), e("y", 2)})}},
		{"$set shard key to an equal double", d{e("$set", d{e("userId", float64(k))})}},
		{"$unset", d{e("$unset", d{e("s", "")})}},
		{"$inc", d{e("$inc", d{e("n", 5), e("new", int64(1))})}},
		{"$mul", d{e("$mul", d{e("n", 1.5)})}},
		{"$min", d{e("$min", d{e("n", -3)})}},
		{"$max", d{e("$max", d{e("n", 100)})}},
		{"$rename", d{e("$rename", d{e("sub", "renamed")})}},
		{"$push $each $sort $slice", d{e("$push", d{e("arr", d{e("$each", bson.A{9, 0}), e("$sort", 1), e("$slice", 4)})})}},
		{"$push $position", d{e("$push", d{e("arr", d{e("$each", bson.A{"first"}), e("$position", 0)})})}},
		{"$addToSet $each", d{e("$addToSet", d{e("arr", d{e("$each", bson.A{1, 7, 7})})})}},
		{"$pull", d{e("$pull", d{e("arr", 7)})}},
		{"$pull condition", d{e("$pull", d{e("objs", d{e("v", d{e("$gt", 3)})})})}},
		{"$pullAll", d{e("$pullAll", d{e("arr", bson.A{"first", 9})})}},
		{"$pop", d{e("$pop", d{e("arr", -1)})}},
		{"$bit", d{e("$bit", d{e("n", d{e("and", int32(6))})})}},
		{"positional all $[]", d{e("$inc", d{e("objs.$[].v", 1)})}},
		{"$setOnInsert without upsert", d{e("$setOnInsert", d{e("never", true)})}},
	} {
		h.command(c.name, updateCmd(usersColl, true, upd(q, c.u, multi)))
	}
	h.command("arrayFilters", updateCmd(usersColl, true, upd(q, d{e("$set", d{e("objs.$[o].hit", true)})}, multi,
		e("arrayFilters", bson.A{d{e("o.v", d{e("$gte", 3)})}}))))
	h.command("single document", updateCmd(usersColl, true, upd(d{e("userId", d{e("$eq", k)})}, d{e("$inc", d{e("one", 1)})})))
	h.command("no match", updateCmd(usersColl, true, upd(d{e("userId", k+1)}, d{e("$set", d{e("x", 1)})}, multi)))
	h.command("no-op", updateCmd(usersColl, true, upd(q, d{e("$set", d{e("userId", k)})}, multi)))
}

func TestUpdateReplacement(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 0, 1, 1)[0]
	seedUpdate(h, []int64{k}, 2)
	q := d{e("userId", k)}
	h.command("replace", updateCmd(usersColl, true, upd(q, d{e("userId", k), e("replaced", 1)})))
	h.command("replace with equal key type", updateCmd(usersColl, true, upd(q, d{e("replaced", 2), e("userId", float64(k))})))
	h.command("replace keeping _id", updateCmd(usersColl, true, upd(q, d{e("_id", 0), e("userId", k), e("replaced", 3)})))
	h.command("replace on byid without _id", updateCmd(byIDColl, true, upd(d{e("_id", k)}, d{e("whole", "new")})))
	h.command("replace on byid with _id", updateCmd(byIDColl, true, upd(d{e("_id", k)}, d{e("_id", k), e("whole", "again")})))
	h.command("replace changing _id", updateCmd(usersColl, true, upd(q, d{e("_id", "other"), e("userId", k)})), wantWriteErrors(1))
}

func TestUpdateUpserts(t *testing.T) {
	h := newHarness(t)
	keys := []int64{keysOn(t, 0, 1, 1)[0], keysOn(t, 1, 1, 1)[0], keysOn(t, 2, 1, 1)[0]}
	seedUpdate(h, keys[:1], 1)
	// On byid the upserted _id comes from the filter, so it is the same on
	// both deployments.
	for i, k := range keys {
		h.command("upsert by _id", updateCmd(byIDColl, true, upd(d{e("_id", k+100)},
			d{e("$set", d{e("i", i)}), e("$setOnInsert", d{e("created", true)})}, e("upsert", true))))
	}
	h.command("upsert replacement by _id", updateCmd(byIDColl, true, upd(d{e("_id", "r")}, d{e("v", 1)}, e("upsert", true))))
	h.command("upsert $eq by _id", updateCmd(byIDColl, true, upd(d{e("_id", d{e("$eq", "eq")})}, d{e("$set", d{e("v", 1)})},
		e("upsert", true))))
	h.command("upsert matching existing", updateCmd(byIDColl, true, upd(d{e("_id", keys[0]+100)}, d{e("$inc", d{e("i", 1)})},
		e("upsert", true))))
	// Upserts on users get a generated ObjectId _id.
	for _, k := range keys[1:] {
		h.command("upsert by shard key", updateCmd(usersColl, true, upd(d{e("userId", k)},
			d{e("$set", d{e("v", 1)}), e("$setOnInsert", d{e("userId", k)})}, e("upsert", true))), generatesIDs())
	}
	h.command("upsert $eq by shard key", updateCmd(usersColl, true, upd(d{e("userId", d{e("$eq", "s")})},
		d{e("$set", d{e("v", 1)})}, e("upsert", true))), generatesIDs())
	h.command("upsert replacement by shard key", updateCmd(usersColl, true, upd(d{e("userId", "r")},
		d{e("userId", "r"), e("v", 2)}, e("upsert", true))), generatesIDs())
	h.command("upsert with explicit _id", updateCmd(usersColl, true, upd(d{e("userId", "x")},
		d{e("$set", d{e("v", 1)}), e("$setOnInsert", d{e("_id", "chosen")})}, e("upsert", true))))
}

func TestUpdateBatches(t *testing.T) {
	h := newHarness(t)
	keys := [][]int64{keysOn(t, 0, 3, 1), keysOn(t, 1, 3, 1), keysOn(t, 2, 3, 1)}
	seedUpdate(h, append(append(keys[0][:2:2], keys[1][:2]...), keys[2][:2]...), 2)
	inc := d{e("$inc", d{e("n", 1)})}
	// Unordered across clusters, with upserts whose indexes must be
	// remapped to the client's batch.
	h.command("unordered across clusters", updateCmd(byIDColl, false,
		upd(d{e("_id", keys[2][0])}, inc),
		upd(d{e("_id", keys[0][2])}, inc, e("upsert", true)),
		upd(d{e("_id", keys[1][0])}, inc),
		upd(d{e("_id", keys[2][2])}, inc, e("upsert", true)),
		upd(d{e("_id", keys[1][2])}, inc, e("upsert", true)),
		upd(d{e("_id", keys[0][0])}, inc)))
	h.command("unordered users multi", updateCmd(usersColl, false,
		upd(d{e("userId", keys[0][0])}, inc, e("multi", true)),
		upd(d{e("userId", keys[1][1])}, inc, e("multi", true)),
		upd(d{e("userId", keys[2][0])}, inc)))
	// Write errors on several clusters keep the client's indexes.
	bad := d{e("$inc", d{e("s", 1)})} // s is a string
	h.command("errors on several clusters", updateCmd(usersColl, false,
		upd(d{e("userId", keys[0][0])}, inc),
		upd(d{e("userId", keys[1][0])}, bad),
		upd(d{e("userId", keys[2][0])}, inc),
		upd(d{e("userId", keys[2][1])}, bad),
		upd(d{e("userId", keys[0][1])}, inc)), wantWriteErrors(2))
	// An ordered single-cluster batch stops at its first error.
	h.command("ordered stops at the first error", updateCmd(usersColl, true,
		upd(d{e("userId", keys[1][0])}, inc),
		upd(d{e("userId", keys[1][1])}, bad),
		upd(d{e("userId", keys[1][0])}, inc)), wantWriteErrors(1))
	h.command("unknown operator", updateCmd(usersColl, true, upd(d{e("userId", keys[1][0])}, d{e("$nosuch", d{e("a", 1)})})),
		wantWriteErrors(1))
	h.command("empty update document on users", updateCmd(byIDColl, true, upd(d{e("_id", keys[1][0])}, d{})))
}

func TestUpdateOptions(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 2, 1, 1)[0]
	seedUpdate(h, []int64{k}, 3)
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("userId", 1), e("i", 1)}, Options: options.Index().SetName("key_i")})
	q := d{e("userId", k)}
	set := d{e("$inc", d{e("n", 1)})}
	h.command("hint", updateCmd(usersColl, true, upd(q, set, e("hint", "key_i"))))
	h.command("unknown hint", updateCmd(usersColl, true, upd(q, set, e("hint", "nosuch"))), wantWriteErrors(1))
	for _, wc := range []bson.D{{e("w", 1)}, {e("w", "majority"), e("j", true)}} {
		h.command("writeConcern", append(updateCmd(usersColl, true, upd(q, set)), e("writeConcern", wc)))
	}
	h.command("comment", append(updateCmd(usersColl, true, upd(q, set)), e("comment", "x")))
	h.command("let", append(updateCmd(usersColl, true, upd(q, d{e("$set", d{e("fromLet", "$$v")})})), e("let", d{e("v", 1)})),
		onDocumentDB(wantError(303)))
	h.command("maxTimeMS", append(updateCmd(usersColl, true, upd(q, set)), e("maxTimeMS", 30000)))
	h.command("unknown field", append(updateCmd(usersColl, true, upd(q, set)), e("bogus", 1)), wantError(40415),
		onDocumentDB(wantError(303)))

	h.createCollection(validatedColl, options.CreateCollection().SetValidator(intValidator))
	h.insert(validatedColl, d{e("_id", 1), e("userId", k), e("n", int32(1))})
	h.command("validation fails", updateCmd(validatedColl, true, upd(q, d{e("$set", d{e("n", "x")})})), wantWriteErrors(1))
	h.command("bypassDocumentValidation", append(updateCmd(validatedColl, true, upd(q, d{e("$set", d{e("n", "x")})})),
		e("bypassDocumentValidation", true)))
}

func TestUpdateUnsharded(t *testing.T) {
	h := newHarness(t)
	var docs []any
	for i := range 40 {
		docs = append(docs, d{e("_id", i), e("v", i%4), e("name", []string{"Ann", "ann", "Bob"}[i%3])})
	}
	h.insert(plainColl, docs...)
	h.command("multi by filter", updateCmd(plainColl, true, upd(d{e("v", d{e("$gte", 2)})}, d{e("$inc", d{e("v", 10)})},
		e("multi", true))))
	h.command("first match", updateCmd(plainColl, true, upd(d{}, d{e("$set", d{e("first", true)})})))
	h.command("collation", updateCmd(plainColl, true, upd(d{e("name", "ANN")}, d{e("$set", d{e("ci", true)})},
		e("multi", true), e("collation", d{e("locale", "en"), e("strength", 2)}))), onDocumentDB(wantWriteErrors(1)))
	h.command("pipeline", updateCmd(plainColl, true, upd(d{e("v", 1)},
		bson.A{d{e("$set", d{e("sum", d{e("$add", bson.A{"$v", "$_id"})})})}}, e("multi", true))),
		onDocumentDB(wantWriteErrors(1))) // DocumentDB does not support pipeline updates
	h.command("let with $expr", append(updateCmd(plainColl, true, upd(d{e("$expr", d{e("$eq", bson.A{"$v", "$$t"})})},
		d{e("$set", d{e("matched", true)})}, e("multi", true))), e("let", d{e("t", 3)})), onDocumentDB(wantError(303)))
	h.command("ordered batch", updateCmd(plainColl, true,
		upd(d{e("_id", 1)}, d{e("$set", d{e("a", 1)})}),
		upd(d{e("_id", 2)}, d{e("$inc", d{e("name", 1)})}),
		upd(d{e("_id", 3)}, d{e("$set", d{e("a", 1)})})), wantWriteErrors(1))
	h.command("replace", updateCmd(plainColl, true, upd(d{e("_id", 5)}, d{e("replaced", true)})))
	h.command("upsert generated _id", updateCmd(plainColl, true, upd(d{e("v", 99)}, d{e("$set", d{e("new", true)})},
		e("upsert", true))), generatesIDs())
	h.command("upsert explicit _id", updateCmd(plainColl, true, upd(d{e("_id", 100)}, d{e("$set", d{e("new", true)})},
		e("upsert", true))))
}

func TestUpdateDriverAPI(t *testing.T) {
	h := newHarness(t)
	keys := []int64{keysOn(t, 0, 1, 1)[0], keysOn(t, 1, 1, 1)[0], keysOn(t, 2, 1, 1)[0]}
	seedUpdate(h, keys, 3)
	users := func(db *mongo.Database) *mongo.Collection { return db.Collection(usersColl) }
	h.driver("UpdateOne", func(db *mongo.Database) (any, error) {
		return users(db).UpdateOne(bg, d{e("userId", keys[0])}, d{e("$set", d{e("a", 1)})})
	})
	h.driver("UpdateMany", func(db *mongo.Database) (any, error) {
		return users(db).UpdateMany(bg, d{e("userId", keys[1])}, d{e("$inc", d{e("n", 2)})})
	})
	h.driver("ReplaceOne", func(db *mongo.Database) (any, error) {
		return users(db).ReplaceOne(bg, d{e("userId", keys[2])}, d{e("userId", keys[2]), e("r", 1)})
	})
	h.driver("UpdateByID", func(db *mongo.Database) (any, error) {
		return db.Collection(byIDColl).UpdateByID(bg, keys[1], d{e("$set", d{e("b", 1)})})
	})
	h.driver("UpdateByID upsert", func(db *mongo.Database) (any, error) {
		return db.Collection(byIDColl).UpdateByID(bg, "new", d{e("$set", d{e("b", 1)})}, options.UpdateOne().SetUpsert(true))
	})
	h.driver("UpdateOne error", func(db *mongo.Database) (any, error) {
		return users(db).UpdateOne(bg, d{e("userId", keys[0])}, d{e("$inc", d{e("s", 1)})})
	}, wantWriteErrors(1))
	h.driver("UpdateOne unsharded upsert", func(db *mongo.Database) (any, error) {
		return db.Collection(plainColl).UpdateOne(bg, d{e("_id", 7)}, d{e("$set", d{e("a", 1)})}, options.UpdateOne().SetUpsert(true))
	})
	h.driver("UpdateMany unacknowledged", func(db *mongo.Database) (any, error) {
		coll := db.Collection(usersColl, options.Collection().SetWriteConcern(writeconcern.Unacknowledged()))
		res, err := coll.UpdateMany(bg, d{e("userId", keys[2])}, d{e("$set", d{e("w0", true)})})
		return res.Acknowledged, err
	}, unacknowledged())
}
