package e2e

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// indexesOn returns the names of the indexes of coll on cluster shard,
// read directly, sorted; nil if the collection doesn't exist there.
func (e *env) indexesOn(shard int, coll string) []string {
	e.t.Helper()
	cur, err := e.directColl(shard, coll).Indexes().List(bg)
	var se mongo.ServerError
	if errors.As(err, &se) && se.HasErrorCode(26) {
		return nil
	}
	if err != nil {
		e.t.Fatal(err)
	}
	var specs []struct {
		Name string `bson:"name"`
	}
	if err := cur.All(bg, &specs); err != nil {
		e.t.Fatal(err)
	}
	var names []string
	for _, s := range specs {
		names = append(names, s.Name)
	}
	slices.Sort(names)
	return names
}

// requireIndexes fails unless every cluster has exactly the indexes in
// want (nil for clusters that don't have the collection).
func (e *env) requireIndexes(what, coll string, want ...[]string) {
	e.t.Helper()
	for i := range numShards {
		got := e.indexesOn(i, coll)
		w := slices.Clone(want[i])
		slices.Sort(w)
		if !slices.Equal(got, w) && !(len(got) == 0 && len(w) == 0) {
			e.t.Errorf("%s: cluster %d has indexes %v, want %v", what, i+1, got, w)
		}
	}
}

func each(names ...string) [][]string { return [][]string{names, names, names} }

func TestCreateAndDropIndexesOnEveryCluster(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	// The collection doesn't exist yet: createIndexes creates it on every
	// cluster.
	name, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}})
	if err != nil || name != "a_1" {
		t.Fatalf("CreateOne: %q %v", name, err)
	}
	e.requireIndexes("CreateOne", usersColl, each("_id_", "a_1")...)
	names, err := users.Indexes().CreateMany(bg, []mongo.IndexModel{
		{Keys: bson.D{{Key: "b", Value: 1}, {Key: "c", Value: -1}}},
		{Keys: bson.D{{Key: "userId", Value: 1}, {Key: "d", Value: 1}}, Options: options.Index().SetUnique(true).SetName("uniq")},
		{Keys: bson.D{{Key: "e", Value: 1}}, Options: options.Index().SetSparse(true)},
	})
	if err != nil || !slices.Equal(names, []string{"b_1_c_-1", "uniq", "e_1"}) {
		t.Fatalf("CreateMany: %v %v", names, err)
	}
	all := []string{"_id_", "a_1", "b_1_c_-1", "uniq", "e_1"}
	e.requireIndexes("CreateMany", usersColl, each(all...)...)

	// The reply holds every cluster's, mongos style.
	reply := raw(t, e.client.Database(e.db), bson.D{{Key: "createIndexes", Value: usersColl},
		{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"}}}}})
	for _, s := range e.names() {
		if n, ok := reply.Lookup("raw", s, "numIndexesAfter").AsInt64OK(); !ok || n != int64(len(all)) {
			t.Errorf("raw reply of %s: %v", s, reply)
		}
	}

	// The unique index that includes the shard key is enforced: documents
	// with the same userId and d are on the same cluster.
	if _, err := users.InsertOne(bg, bson.D{{Key: "userId", Value: 1}, {Key: "d", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	_, err = users.InsertOne(bg, bson.D{{Key: "userId", Value: 1}, {Key: "d", Value: 1}})
	var we mongo.WriteException
	if !errors.As(err, &we) || !we.HasErrorCode(11000) {
		t.Fatalf("duplicate key: %v", err)
	}

	// Drop one by name and one by key pattern, then all.
	if err := users.Indexes().DropOne(bg, "a_1"); err != nil {
		t.Fatal(err)
	}
	if err := users.Indexes().DropWithKey(bg, bson.D{{Key: "b", Value: 1}, {Key: "c", Value: -1}}); err != nil {
		t.Fatal(err)
	}
	e.requireIndexes("DropOne", usersColl, each("_id_", "uniq", "e_1")...)
	if err := users.Indexes().DropAll(bg); err != nil {
		t.Fatal(err)
	}
	e.requireIndexes("DropAll", usersColl, each("_id_")...)

	// An index that exists nowhere, a collection that exists nowhere: the
	// error is the one a single server returns.
	err = users.Indexes().DropOne(bg, "nope")
	requireCode(t, err, 27)
	if strings.Contains(err.Error(), "sharded collection") {
		t.Errorf("not like one server's error: %v", err)
	}
	err = e.coll(byIDColl).Indexes().DropOne(bg, "nope")
	requireCode(t, err, 26)
}

func TestIndexesOfUnshardedCollectionsAreOnClusterOne(t *testing.T) {
	e := newEnv(t)
	plain := e.coll(plainColl)
	if _, err := plain.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}},
		Options: options.Index().SetUnique(true)}); err != nil {
		t.Fatal(err)
	}
	e.requireIndexes("unsharded", plainColl, []string{"_id_", "a_1"}, nil, nil)
	reply := raw(t, e.client.Database(e.db), bson.D{{Key: "createIndexes", Value: plainColl},
		{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"},
			{Key: "unique", Value: true}}}}})
	if _, err := reply.LookupErr("raw"); err == nil || reply.Lookup("numIndexesAfter").AsInt64() != 2 {
		t.Errorf("not the cluster's reply: %v", reply)
	}
	if err := plain.Indexes().DropOne(bg, "a_1"); err != nil {
		t.Fatal(err)
	}
	e.requireIndexes("dropped", plainColl, []string{"_id_"}, nil, nil)
}

// TestIndexCommandsAreSafeToRerun makes createIndexes and dropIndexes fail
// on some clusters only, and checks that rerunning them completes them.
func TestIndexCommandsAreSafeToRerun(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	if _, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}}); err != nil {
		t.Fatal(err)
	}
	// Cluster 2 has another index named x_1, so creating x_1 fails there.
	if _, err := e.directColl(1, usersColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "other", Value: 1}},
		Options: options.Index().SetName("x_1")}); err != nil {
		t.Fatal(err)
	}
	_, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}})
	var ce mongo.CommandError
	if !errors.As(err, &ce) || !strings.Contains(ce.Message, "createIndexes on sharded collection "+e.db+".users failed on 1 of 3 "+
		"clusters: shard cluster2: ") || !strings.Contains(ce.Message, "createIndexes is safe to rerun") {
		t.Fatalf("partial failure: %v", err)
	}
	for _, s := range e.names() {
		if _, err := ce.Raw.LookupErr("raw", s, "ok"); err != nil {
			t.Errorf("raw has no reply of %s: %v", s, ce.Raw)
		}
	}
	e.requireIndexes("partial failure", usersColl, []string{"_id_", "a_1", "x_1"}, []string{"_id_", "a_1", "x_1"},
		[]string{"_id_", "a_1", "x_1"})
	// listIndexes reports the difference.
	list := raw(t, e.client.Database(e.db), bson.D{{Key: "listIndexes", Value: usersColl}})
	if got := entryNamesOf(list.Lookup("inconsistentIndexes")); !slices.Equal(got, []string{"x_1"}) {
		t.Errorf("inconsistentIndexes %v", got)
	}
	// Fix cluster 2 and rerun.
	if err := e.directColl(1, usersColl).Indexes().DropOne(bg, "x_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}}); err != nil {
		t.Fatalf("rerun: %v", err)
	}
	e.requireIndexes("rerun", usersColl, each("_id_", "a_1", "x_1")...)

	// An index already dropped on some clusters, as after a dropIndexes
	// that failed on the others: the rerun drops it where it's left.
	if err := e.directColl(0, usersColl).Indexes().DropOne(bg, "x_1"); err != nil {
		t.Fatal(err)
	}
	if err := e.directColl(2, usersColl).Indexes().DropOne(bg, "x_1"); err != nil {
		t.Fatal(err)
	}
	if err := users.Indexes().DropOne(bg, "x_1"); err != nil {
		t.Fatalf("drop on one cluster: %v", err)
	}
	e.requireIndexes("dropped", usersColl, each("_id_", "a_1")...)
	if err := users.Indexes().DropOne(bg, "x_1"); err == nil {
		t.Fatal("dropping an index that exists nowhere succeeded")
	}

	// With an array of names, a cluster that has only some of them drops
	// none (MongoDB; Amazon DocumentDB doesn't support arrays): it doesn't
	// count as done, and a rerun can't complete the command.
	if !strings.Contains(cluster.URIs[0], ".docdb.") {
		for _, n := range []string{"p", "q"} {
			if _, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: n, Value: 1}}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := e.directColl(1, usersColl).Indexes().DropOne(bg, "q_1"); err != nil {
			t.Fatal(err)
		}
		dropBoth := bson.D{{Key: "dropIndexes", Value: usersColl}, {Key: "index", Value: bson.A{"p_1", "q_1"}}}
		err := e.client.Database(e.db).RunCommand(bg, dropBoth).Err()
		requireCode(t, err, 27, "dropIndexes on sharded collection "+e.db+".users failed on 1 of 3 clusters: shard cluster2: ")
		e.requireIndexes("array", usersColl, []string{"_id_", "a_1"}, []string{"_id_", "a_1", "p_1"}, []string{"_id_", "a_1"})
		// Once p_1 is dropped by hand on cluster 2, neither index exists
		// anywhere: IndexNotFound, as from one server. An array of indexes
		// that all exist is dropped everywhere.
		if err := e.directColl(1, usersColl).Indexes().DropOne(bg, "p_1"); err != nil {
			t.Fatal(err)
		}
		if err := e.client.Database(e.db).RunCommand(bg, dropBoth).Err(); err == nil {
			t.Fatal("dropping indexes that exist nowhere succeeded")
		}
		if _, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "p", Value: 1}}}); err != nil {
			t.Fatal(err)
		}
		if err := e.client.Database(e.db).RunCommand(bg, bson.D{{Key: "dropIndexes", Value: usersColl},
			{Key: "index", Value: bson.A{"p_1"}}}).Err(); err != nil {
			t.Fatal(err)
		}
		e.requireIndexes("array dropped", usersColl, each("_id_", "a_1")...)
	}
}

// TestIndexesOfACollectionOnSomeClusters drops and creates indexes of a
// sharded collection whose documents, and so the collection itself, are on
// one cluster only.
func TestIndexesOfACollectionOnSomeClusters(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	k := keysOn(t, 2, 1)[0]
	if _, err := users.InsertOne(bg, bson.D{{Key: "userId", Value: k}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.directColl(2, usersColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}}); err != nil {
		t.Fatal(err)
	}
	e.requireIndexes("setup", usersColl, nil, nil, []string{"_id_", "a_1"})
	// The clusters without the collection have nothing to drop.
	if err := users.Indexes().DropOne(bg, "a_1"); err != nil {
		t.Fatalf("DropOne: %v", err)
	}
	if err := users.Indexes().DropAll(bg); err != nil {
		t.Fatalf("DropAll: %v", err)
	}
	e.requireIndexes("dropped", usersColl, nil, nil, []string{"_id_"})
	// createIndexes creates the collection where it doesn't exist.
	if _, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "b", Value: 1}}}); err != nil {
		t.Fatal(err)
	}
	e.requireIndexes("created", usersColl, each("_id_", "b_1")...)
}

func TestIndexCreationRejections(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	if _, err := users.InsertOne(bg, bson.D{{Key: "userId", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	_, err := users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "email", Value: 1}},
		Options: options.Index().SetUnique(true)})
	requireCode(t, err, mongoerr.CodeCannotCreateIndex, `the index key must include the shard key "userId"`)
	_, err = e.coll(byIDColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "email", Value: 1}},
		Options: options.Index().SetUnique(true)})
	requireCode(t, err, mongoerr.CodeCannotCreateIndex, `shard key "_id"`)
	_, err = users.Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "name", Value: 1}},
		Options: options.Index().SetCollation(&options.Collation{Locale: "fr"})})
	requireCode(t, err, mongoerr.CodeNotImplemented, "an index collation on sharded collection")
	db := e.client.Database(e.db)
	err = db.RunCommand(bg, bson.D{{Key: "createIndexes", Value: usersColl}, {Key: "indexes", Value: bson.A{
		bson.D{{Key: "key", Value: bson.D{{Key: "userId", Value: 1}}}, {Key: "name", Value: "u"}, {Key: "unique", Value: true},
			{Key: "key", Value: bson.D{{Key: "email", Value: 1}}}}}}}).Err()
	requireCode(t, err, mongoerr.CodeIDLDuplicateField, "BSON field 'createIndexes.indexes.0.key' is a duplicate field")
	err = db.RunCommand(bg, bson.D{{Key: "createIndexes", Value: usersColl}, {Key: "indexes", Value: bson.A{}},
		{Key: "indexes", Value: bson.A{}}}).Err()
	requireCode(t, err, mongoerr.CodeIDLDuplicateField, "BSON field 'createIndexes.indexes' is a duplicate field")
	for i := range numShards {
		if got := e.indexesOn(i, usersColl); len(got) > 1 {
			t.Errorf("cluster %d has indexes %v", i+1, got)
		}
	}
}
