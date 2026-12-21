package differential

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

func deleteCmd(coll string, ordered bool, stmts ...bson.D) bson.D {
	a := bson.A{}
	for _, s := range stmts {
		a = append(a, s)
	}
	return d{e("delete", coll), e("deletes", a), e("ordered", ordered)}
}

func del(q bson.D, limit int, more ...bson.E) bson.D {
	return append(d{e("q", q), e("limit", limit)}, more...)
}

func TestDeleteSharded(t *testing.T) {
	h := newHarness(t)
	keys := [][]int64{keysOn(t, 0, 3, 1), keysOn(t, 1, 3, 1), keysOn(t, 2, 3, 1)}
	var all []int64
	for _, ks := range keys {
		all = append(all, ks...)
	}
	seedUpdate(h, all, 4)
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("userId", 1), e("i", 1)}, Options: options.Index().SetName("key_i")})
	h.command("limit 1", deleteCmd(usersColl, true, del(d{e("userId", keys[0][0])}, 1)))
	h.command("limit 0", deleteCmd(usersColl, true, del(d{e("userId", keys[0][0])}, 0)))
	h.command("$eq", deleteCmd(usersColl, true, del(d{e("userId", d{e("$eq", keys[1][0])})}, 0)))
	h.command("equal double", deleteCmd(usersColl, true, del(d{e("userId", float64(keys[2][0]))}, 1)))
	h.command("no match", deleteCmd(usersColl, true, del(d{e("userId", int64(-1))}, 0)))
	h.command("by _id", deleteCmd(byIDColl, true, del(d{e("_id", keys[1][1])}, 1)))
	h.command("hint", deleteCmd(usersColl, true, del(d{e("userId", keys[1][1])}, 1, e("hint", "key_i"))),
		onDocumentDB(wantWriteErrors(1))) // DocumentDB does not support hint on deletes
	h.command("unknown hint", deleteCmd(usersColl, true, del(d{e("userId", keys[1][1])}, 1, e("hint", "nosuch"))),
		wantWriteErrors(1))
	h.command("unordered across clusters", deleteCmd(usersColl, false,
		del(d{e("userId", keys[2][1])}, 0), del(d{e("userId", keys[0][1])}, 1), del(d{e("userId", keys[1][2])}, 0),
		del(d{e("userId", int64(-1))}, 0), del(d{e("userId", keys[2][2])}, 1)))
	h.command("byid unordered across clusters", deleteCmd(byIDColl, false,
		del(d{e("_id", keys[0][0])}, 1), del(d{e("_id", keys[1][0])}, 1), del(d{e("_id", keys[2][0])}, 1)))
	h.command("ordered on one cluster", deleteCmd(usersColl, true,
		del(d{e("userId", keys[0][2])}, 1), del(d{e("userId", keys[0][2])}, 0)))
	h.command("writeConcern", append(deleteCmd(usersColl, true, del(d{e("userId", keys[0][1])}, 0)),
		e("writeConcern", d{e("w", "majority")})))
	h.command("comment and let", append(deleteCmd(usersColl, true, del(d{e("userId", keys[1][1])}, 0)),
		e("comment", "x"), e("let", d{e("v", 1)})), onDocumentDB(wantError(303)))
	h.command("invalid limit", deleteCmd(usersColl, true, del(d{e("userId", keys[1][1])}, 2)), wantError(9),
		onDocumentDB(wantWriteErrors(1)))
	h.command("unknown field", append(deleteCmd(usersColl, true, del(d{e("userId", keys[1][1])}, 0)), e("bogus", 1)),
		wantError(40415), onDocumentDB(wantError(9)))
}

func TestDeleteUnsharded(t *testing.T) {
	h := newHarness(t)
	var docs []any
	for i := range 40 {
		docs = append(docs, d{e("_id", i), e("v", i%4), e("name", []string{"Ann", "ann", "Bob"}[i%3])})
	}
	h.insert(plainColl, docs...)
	h.command("limit 1 by filter", deleteCmd(plainColl, true, del(d{e("v", 1)}, 1)))
	h.command("limit 0 by filter", deleteCmd(plainColl, true, del(d{e("v", d{e("$gte", 2)})}, 0)))
	h.command("collation", deleteCmd(plainColl, true, del(d{e("name", "ANN")}, 0,
		e("collation", d{e("locale", "en"), e("strength", 2)}))), onDocumentDB(wantWriteErrors(1)))
	h.command("$expr with let", append(deleteCmd(plainColl, true, del(d{e("$expr", d{e("$eq", bson.A{"$_id", "$$x"})})}, 0)),
		e("let", d{e("x", 1)})), onDocumentDB(wantError(303)))
	h.command("ordered batch", deleteCmd(plainColl, true, del(d{e("_id", 4)}, 1), del(d{e("v", 0)}, 0)))
	h.command("everything", deleteCmd(plainColl, true, del(d{}, 0)))
}

func TestDeleteDriverAPI(t *testing.T) {
	h := newHarness(t)
	keys := []int64{keysOn(t, 0, 1, 1)[0], keysOn(t, 1, 1, 1)[0], keysOn(t, 2, 1, 1)[0]}
	seedUpdate(h, keys, 3)
	users := func(db *mongo.Database) *mongo.Collection { return db.Collection(usersColl) }
	h.driver("DeleteOne", func(db *mongo.Database) (any, error) {
		return users(db).DeleteOne(bg, d{e("userId", keys[0])})
	})
	h.driver("DeleteMany", func(db *mongo.Database) (any, error) {
		return users(db).DeleteMany(bg, d{e("userId", keys[1])})
	})
	h.driver("DeleteOne by _id", func(db *mongo.Database) (any, error) {
		return db.Collection(byIDColl).DeleteOne(bg, d{e("_id", keys[2])})
	})
	h.driver("DeleteMany no match", func(db *mongo.Database) (any, error) {
		return users(db).DeleteMany(bg, d{e("userId", "none")})
	})
	h.driver("DeleteMany unacknowledged", func(db *mongo.Database) (any, error) {
		coll := db.Collection(usersColl, options.Collection().SetWriteConcern(writeconcern.Unacknowledged()))
		res, err := coll.DeleteMany(bg, d{e("userId", keys[2])})
		return res.Acknowledged, err
	}, unacknowledged())
}

func TestBulkWrite(t *testing.T) {
	h := newHarness(t)
	keys := [][]int64{keysOn(t, 0, 4, 1), keysOn(t, 1, 4, 1), keysOn(t, 2, 4, 1)}
	seedUpdate(h, []int64{keys[0][0], keys[1][0], keys[2][0]}, 2)
	set := d{e("$set", d{e("bulk", true)})}
	// The driver sends consecutive models of one kind as one command.
	models := []mongo.WriteModel{
		mongo.NewInsertOneModel().SetDocument(d{e("_id", 1000), e("userId", keys[1][1])}),
		mongo.NewInsertOneModel().SetDocument(d{e("_id", 1001), e("userId", keys[2][1])}),
		mongo.NewUpdateOneModel().SetFilter(d{e("userId", keys[0][0])}).SetUpdate(set),
		mongo.NewUpdateManyModel().SetFilter(d{e("userId", keys[1][0])}).SetUpdate(set),
		mongo.NewReplaceOneModel().SetFilter(d{e("userId", keys[2][0])}).SetReplacement(d{e("userId", keys[2][0]), e("r", 1)}),
		mongo.NewDeleteOneModel().SetFilter(d{e("userId", keys[1][1])}),
		mongo.NewDeleteManyModel().SetFilter(d{e("userId", keys[0][0])}),
		mongo.NewInsertOneModel().SetDocument(d{e("_id", 1002), e("userId", keys[0][2])}),
	}
	h.driver("mixed unordered", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).BulkWrite(bg, models, options.BulkWrite().SetOrdered(false))
	})
	upserts := []mongo.WriteModel{
		mongo.NewUpdateOneModel().SetFilter(d{e("_id", keys[0][3])}).SetUpdate(set).SetUpsert(true),
		mongo.NewUpdateOneModel().SetFilter(d{e("_id", keys[1][0])}).SetUpdate(set).SetUpsert(true),
		mongo.NewReplaceOneModel().SetFilter(d{e("_id", keys[2][3])}).SetReplacement(d{e("r", 1)}).SetUpsert(true),
		mongo.NewUpdateOneModel().SetFilter(d{e("_id", keys[1][3])}).SetUpdate(set).SetUpsert(true),
	}
	h.driver("upserts across clusters", func(db *mongo.Database) (any, error) {
		return db.Collection(byIDColl).BulkWrite(bg, upserts, options.BulkWrite().SetOrdered(false))
	})
	errs := []mongo.WriteModel{
		mongo.NewInsertOneModel().SetDocument(d{e("_id", keys[1][2])}),
		mongo.NewInsertOneModel().SetDocument(d{e("_id", keys[0][3])}), // duplicate
		mongo.NewInsertOneModel().SetDocument(d{e("_id", keys[2][2])}),
		mongo.NewInsertOneModel().SetDocument(d{e("_id", keys[2][3])}), // duplicate
	}
	h.driver("errors across clusters", func(db *mongo.Database) (any, error) {
		return db.Collection(byIDColl).BulkWrite(bg, errs, options.BulkWrite().SetOrdered(false))
	}, wantWriteErrors(2))
	single := []mongo.WriteModel{
		mongo.NewInsertOneModel().SetDocument(d{e("_id", 2000), e("userId", keys[2][3])}),
		mongo.NewUpdateOneModel().SetFilter(d{e("userId", keys[2][3])}).SetUpdate(d{e("$inc", d{e("c", 1)})}),
		mongo.NewDeleteOneModel().SetFilter(d{e("userId", keys[2][3])}),
	}
	h.driver("ordered on one cluster", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).BulkWrite(bg, single)
	})
}
