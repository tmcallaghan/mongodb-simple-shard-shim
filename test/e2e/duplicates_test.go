package e2e

import (
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestDuplicatedFieldsAreRejected sends the commands of issue #15 through
// the shim. Amazon DocumentDB executes them with the last copy of a
// duplicated field (or both operation arrays), which the shim's checks of
// the first copy would never have seen. The shim must reject them before
// anything reaches a cluster.
func TestDuplicatedFieldsAreRejected(t *testing.T) {
	e := newEnv(t)
	db := e.client.Database(e.db)
	k := keysOn(t, 1, 1)[0]
	other := keysOn(t, 1, 2)[1] // another key on the same cluster
	if _, err := e.coll(usersColl).InsertMany(bg, []any{bson.D{{Key: "_id", Value: 1}, {Key: "userId", Value: k}},
		bson.D{{Key: "_id", Value: 2}, {Key: "userId", Value: other}}}); err != nil {
		t.Fatal(err)
	}
	key := bson.D{{Key: "userId", Value: k}}
	for _, c := range []struct {
		name string
		cmd  bson.D
		msg  string
	}{
		{"find with a second filter", bson.D{{Key: "find", Value: usersColl}, {Key: "filter", Value: key}, {Key: "filter", Value: bson.D{}}},
			"BSON field 'FindCommandRequest.filter' is a duplicate field"},
		{"a second updates array", bson.D{{Key: "update", Value: usersColl},
			{Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: key}, {Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}}}}}}},
			{Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: bson.D{}}, {Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "userId", Value: k}}}}},
				{Key: "multi", Value: true}}}}}, "BSON field 'update.updates' is a duplicate field"},
		{"a second q", bson.D{{Key: "update", Value: usersColl}, {Key: "updates", Value: bson.A{bson.D{{Key: "q", Value: key}, {Key: "q", Value: bson.D{}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: key}}}, {Key: "multi", Value: true}}}}}, "BSON field 'update.updates.q' is a duplicate field"},
		{"a second deletes array", bson.D{{Key: "delete", Value: usersColl}, {Key: "deletes", Value: bson.A{bson.D{{Key: "q", Value: key}, {Key: "limit", Value: 1}}}},
			{Key: "deletes", Value: bson.A{bson.D{{Key: "q", Value: bson.D{}}, {Key: "limit", Value: 0}}}}}, "BSON field 'delete.deletes' is a duplicate field"},
		{"a second documents array", bson.D{{Key: "insert", Value: usersColl}, {Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: 3}, {Key: "userId", Value: k}}}},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: 4}, {Key: "userId", Value: keysOn(t, 0, 1)[0]}}}}},
			"BSON field 'insert.documents' is a duplicate field"},
		{"a second pipeline", bson.D{{Key: "aggregate", Value: usersColl}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: key}}}},
			{Key: "pipeline", Value: bson.A{}}, {Key: "cursor", Value: bson.D{}}}, "BSON field 'aggregate.pipeline' is a duplicate field"},
		// MongoDB too uses the last copy in createIndexes and dropIndexes.
		{"a second indexes array", bson.D{{Key: "createIndexes", Value: plainColl},
			{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"}}}},
			{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "b", Value: 1}}}, {Key: "name", Value: "b_1"}}}}},
			"BSON field 'createIndexes.indexes' is a duplicate field"},
		{"a second unique in an index", bson.D{{Key: "createIndexes", Value: usersColl},
			{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"},
				{Key: "unique", Value: false}, {Key: "unique", Value: true}}}}},
			"BSON field 'createIndexes.indexes.0.unique' is a duplicate field"},
		{"a second index", bson.D{{Key: "dropIndexes", Value: usersColl}, {Key: "index", Value: "nope"}, {Key: "index", Value: "_id_"}},
			"BSON field 'dropIndexes.index' is a duplicate field"},
	} {
		err := db.RunCommand(bg, c.cmd).Err()
		requireCode(t, err, mongoerr.CodeIDLDuplicateField, c.msg)
	}

	// Documents whose shard key appears twice: DocumentDB would store the
	// second value on the cluster that owns the first.
	k0 := keysOn(t, 0, 1)[0]
	twice := bson.D{{Key: "_id", Value: 5}, {Key: "userId", Value: k}, {Key: "userId", Value: k0}}
	_, err := e.coll(usersColl).InsertOne(bg, twice)
	requireCode(t, err, mongoerr.CodeBadValue, `shard key field "userId" 2 times`)
	_, err = e.coll(usersColl).ReplaceOne(bg, key, bson.D{{Key: "userId", Value: k}, {Key: "userId", Value: k0}})
	requireCode(t, err, mongoerr.CodeBadValue, `shard key field "userId" 2 times`)

	// Nothing changed on any cluster.
	e.requireIndexes("duplicates", plainColl, nil, nil, nil)
	for s := range numShards {
		if got := e.indexesOn(s, usersColl); len(got) > 1 {
			t.Fatalf("cluster %d has indexes %v", s+1, got)
		}
		want := int64(0)
		if s == 1 {
			want = 2
		}
		if n := e.countOn(s, usersColl, bson.D{}); n != want {
			t.Fatalf("cluster %d holds %d documents, want %d", s+1, n, want)
		}
	}
	var doc bson.M
	if err := e.directColl(1, usersColl).FindOne(bg, bson.D{{Key: "_id", Value: 2}}).Decode(&doc); err != nil ||
		doc["userId"] != other || len(doc) != 2 {
		t.Fatalf("document 2 changed: %v %v", doc, err)
	}
	if err := e.directColl(1, usersColl).FindOne(bg, bson.D{{Key: "_id", Value: 1}}).Decode(&doc); err != nil ||
		doc["userId"] != k || len(doc) != 2 {
		t.Fatalf("document 1 changed: %v %v", doc, err)
	}
}
