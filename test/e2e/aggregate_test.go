package e2e

import (
	"bytes"
	"slices"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func stg(name string, v any) bson.D { return bson.D{{Key: name, Value: v}} }

func matchUser(k any) bson.D { return stg("$match", bson.D{{Key: "userId", Value: k}}) }

// collect returns a function that returns every document of an
// aggregation: collect(t)(coll.Aggregate(...)).
func collect(t *testing.T) func(*mongo.Cursor, error) []bson.Raw {
	return func(cur *mongo.Cursor, err error) []bson.Raw {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		defer cur.Close(bg)
		var out []bson.Raw
		for cur.Next(bg) {
			out = append(out, slices.Clone(cur.Current))
		}
		if err := cur.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
}

// sameDocs reports whether two results hold the same documents, byte for
// byte, in order if ordered and as multisets otherwise.
func sameDocs(a, b []bson.Raw, ordered bool) bool {
	if !ordered {
		a, b = slices.Clone(a), slices.Clone(b)
		cmp := func(x, y bson.Raw) int { return bytes.Compare(x, y) }
		slices.SortFunc(a, cmp)
		slices.SortFunc(b, cmp)
	}
	return slices.EqualFunc(a, b, func(x, y bson.Raw) bool { return bytes.Equal(x, y) })
}

// TestAggregateRunsOnTheOwningCluster checks the acceptance criterion of
// aggregation support: the shim returns exactly what the pipeline returns
// when it runs directly on the cluster that owns the shard key. Decoy
// documents with the same shard key are planted directly on the other
// clusters: if the shim read any cluster but the owner, it would see them.
func TestAggregateRunsOnTheOwningCluster(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	var keys []int64
	var docs []any
	for s := range numShards {
		k := keysOn(t, s, 1)[0]
		keys = append(keys, k)
		for i := range 40 {
			docs = append(docs, bson.D{{Key: "userId", Value: k}, {Key: "i", Value: i}, {Key: "g", Value: i % 4},
				{Key: "tags", Value: bson.A{"a", "b"}[:1+i%2]}})
		}
	}
	if _, err := users.InsertMany(bg, docs, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	for s, k := range keys {
		for other := range numShards {
			if other != s {
				decoy := bson.D{{Key: "userId", Value: k}, {Key: "i", Value: -1}, {Key: "g", Value: 0}, {Key: "decoy", Value: true}}
				if _, err := e.directColl(other, usersColl).InsertOne(bg, decoy); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for s, k := range keys {
		for _, c := range []struct {
			name    string
			stages  mongo.Pipeline
			n       int
			ordered bool
		}{
			{"match", nil, 40, false},
			{"sort limit", mongo.Pipeline{stg("$sort", bson.D{{Key: "i", Value: -1}}), stg("$limit", 5)}, 5, true},
			{"group", mongo.Pipeline{stg("$group", bson.D{{Key: "_id", Value: "$g"}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}},
				{Key: "sum", Value: bson.D{{Key: "$sum", Value: "$i"}}}}), stg("$sort", bson.D{{Key: "_id", Value: 1}})}, 4, true},
			{"unwind", mongo.Pipeline{stg("$unwind", "$tags"), stg("$project", bson.D{{Key: "_id", Value: 0}, {Key: "tags", Value: 1}, {Key: "i", Value: 1}})}, 60, false},
			{"count", mongo.Pipeline{stg("$match", bson.D{{Key: "g", Value: 0}}), stg("$count", "n")}, 1, false},
			{"facet", mongo.Pipeline{stg("$facet", bson.D{{Key: "low", Value: bson.A{stg("$match", bson.D{{Key: "i", Value: bson.D{{Key: "$lt", Value: 3}}}}),
				stg("$sort", bson.D{{Key: "i", Value: 1}})}}, {Key: "total", Value: bson.A{stg("$count", "n")}}})}, 1, false},
		} {
			for _, m := range []bson.D{matchUser(k), matchUser(bson.D{{Key: "$eq", Value: int32(k)}}), matchUser(float64(k))} {
				pipeline := append(mongo.Pipeline{m}, c.stages...)
				got := collect(t)(users.Aggregate(bg, pipeline))
				want := collect(t)(e.directColl(s, usersColl).Aggregate(bg, pipeline))
				if len(got) != c.n || !sameDocs(got, want, c.ordered) {
					t.Fatalf("%s on key %d: the shim returned %d documents %v, the owning cluster %d %v", c.name, k, len(got), got, len(want), want)
				}
				for _, d := range got {
					if _, ok := d.Lookup("decoy").BooleanOK(); ok {
						t.Fatalf("%s on key %d: the shim read a decoy from another cluster: %v", c.name, k, d)
					}
				}
			}
		}
		n, err := users.CountDocuments(bg, bson.D{{Key: "userId", Value: k}})
		if err != nil || n != 40 {
			t.Fatalf("CountDocuments on key %d = %d, %v", k, n, err)
		}
		n, err = users.CountDocuments(bg, bson.D{{Key: "userId", Value: k}}, options.Count().SetSkip(35))
		if err != nil || n != 5 {
			t.Fatalf("CountDocuments with skip on key %d = %d, %v", k, n, err)
		}
	}

	// Unsharded collections: any pipeline, on cluster 1 only.
	plain := e.coll(plainColl)
	docs = docs[:0]
	for i := range 30 {
		docs = append(docs, bson.D{{Key: "i", Value: i}, {Key: "g", Value: i % 3}})
	}
	if _, err := plain.InsertMany(bg, docs); err != nil {
		t.Fatal(err)
	}
	if _, err := e.directColl(1, plainColl).InsertOne(bg, bson.D{{Key: "i", Value: 100}, {Key: "g", Value: 0}}); err != nil {
		t.Fatal(err)
	}
	pipeline := mongo.Pipeline{stg("$group", bson.D{{Key: "_id", Value: "$g"}, {Key: "max", Value: bson.D{{Key: "$max", Value: "$i"}}}}),
		stg("$sort", bson.D{{Key: "_id", Value: 1}})}
	got := collect(t)(plain.Aggregate(bg, pipeline))
	want := collect(t)(e.directColl(0, plainColl).Aggregate(bg, pipeline))
	if len(got) != 3 || !sameDocs(got, want, true) || got[0].Lookup("max").Int32() != 27 {
		t.Fatalf("unsharded: the shim returned %v, cluster 1 %v", got, want)
	}
	if n, err := plain.CountDocuments(bg, bson.D{{Key: "i", Value: bson.D{{Key: "$gte", Value: 10}}}}); err != nil || n != 20 {
		t.Fatalf("CountDocuments unsharded = %d, %v", n, err)
	}
}

func TestAggregateRestrictions(t *testing.T) {
	e := newEnv(t)
	users := e.coll(usersColl)
	plain := e.coll(plainColl)
	k := keysOn(t, 2, 1)[0]
	docs := make([]any, 150)
	for i := range docs {
		docs[i] = bson.D{{Key: "userId", Value: k}, {Key: "i", Value: i}}
	}
	if _, err := users.InsertMany(bg, docs); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.InsertOne(bg, bson.D{{Key: "i", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	m := matchUser(k)
	lookup := stg("$lookup", bson.D{{Key: "from", Value: plainColl}, {Key: "localField", Value: "i"},
		{Key: "foreignField", Value: "i"}, {Key: "as", Value: "j"}})

	// The leading $match.
	_, err := users.Aggregate(bg, mongo.Pipeline{})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound, "must start with a $match stage", "the pipeline is empty")
	_, err = users.Aggregate(bg, mongo.Pipeline{stg("$group", bson.D{{Key: "_id", Value: nil}})})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound, "the first stage is $group")
	_, err = users.Aggregate(bg, mongo.Pipeline{stg("$sort", bson.D{{Key: "i", Value: 1}}), m})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound, "the first stage is $sort")
	_, err = users.Aggregate(bg, mongo.Pipeline{stg("$match", bson.D{{Key: "i", Value: 1}})})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound, "leading $match stages")
	_, err = users.Aggregate(bg, mongo.Pipeline{stg("$match", bson.D{{Key: "userId", Value: k}, {Key: "i", Value: 1}})})
	requireCode(t, err, mongoerr.CodeNotImplemented, "additional predicates on [i]", issue(mongoerr.IssueAggregateAnd))
	_, err = users.Aggregate(bg, mongo.Pipeline{stg("$match", bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: "userId", Value: k}}}}})})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound)
	_, err = users.Aggregate(bg, mongo.Pipeline{matchUser(bson.D{{Key: "$in", Value: bson.A{k}}})})
	requireCode(t, err, mongoerr.CodeNotImplemented, "$in")
	_, err = users.CountDocuments(bg, bson.D{})
	requireCode(t, err, mongoerr.CodeShardKeyNotFound)
	_, err = users.Aggregate(bg, mongo.Pipeline{m}, options.Aggregate().SetCollation(&options.Collation{Locale: "en"}))
	requireCode(t, err, mongoerr.CodeNotImplemented, "collation")

	// Stages that read or write other namespaces, on any collection.
	for _, c := range []struct {
		coll   *mongo.Collection
		stages mongo.Pipeline
		want   string
	}{
		{users, mongo.Pipeline{m, stg("$out", "copy")}, "the $out stage (pipeline[1])"},
		{plain, mongo.Pipeline{stg("$out", "copy")}, "the $out stage (pipeline[0])"},
		{users, mongo.Pipeline{m, stg("$merge", bson.D{{Key: "into", Value: "copy"}})}, "the $merge stage (pipeline[1])"},
		{users, mongo.Pipeline{m, lookup}, "the $lookup stage (pipeline[1])"},
		{plain, mongo.Pipeline{lookup}, "the $lookup stage (pipeline[0])"},
		{users, mongo.Pipeline{m, stg("$graphLookup", bson.D{{Key: "from", Value: plainColl}, {Key: "startWith", Value: "$i"},
			{Key: "connectFromField", Value: "i"}, {Key: "connectToField", Value: "i"}, {Key: "as", Value: "g"}})}, "the $graphLookup stage (pipeline[1])"},
		{users, mongo.Pipeline{m, stg("$unionWith", plainColl)}, "the $unionWith stage (pipeline[1])"},
		{users, mongo.Pipeline{m, stg("$facet", bson.D{{Key: "joined", Value: bson.A{lookup}}})}, "the $lookup stage (pipeline[1].$facet.joined[0])"},
		{users, mongo.Pipeline{m, stg("$collStats", bson.D{})}, "the $collStats stage (pipeline[1]) in aggregations on sharded collections"},
	} {
		_, err := c.coll.Aggregate(bg, c.stages)
		requireCode(t, err, mongoerr.CodeNotImplemented, c.want)
	}
	for s := range numShards {
		names, err := e.direct[s].Database(e.db).ListCollectionNames(bg, bson.D{{Key: "name", Value: "copy"}})
		if err != nil || len(names) != 0 {
			t.Fatalf("a rejected $out or $merge created %v on cluster %d (%v)", names, s+1, err)
		}
	}
	_, err = users.Watch(bg, mongo.Pipeline{})
	requireCode(t, err, mongoerr.CodeNotImplemented, "the $changeStream stage", issue(mongoerr.IssueCursors))

	// explain, and database-level aggregations.
	err = e.client.Database(e.db).RunCommand(bg, bson.D{{Key: "aggregate", Value: usersColl}, {Key: "pipeline", Value: bson.A{m}},
		{Key: "explain", Value: true}}).Err()
	requireCode(t, err, mongoerr.CodeNotImplemented, "explain for aggregations")
	_, err = e.client.Database("admin").Aggregate(bg, mongo.Pipeline{stg("$currentOp", bson.D{})})
	requireCode(t, err, mongoerr.CodeNotImplemented, "database-level aggregations")

	// More results than the default first batch: descriptive error. With a
	// large enough batch size, or a pipeline that reduces the result, the
	// aggregation works.
	_, err = users.Aggregate(bg, mongo.Pipeline{m})
	requireCode(t, err, mongoerr.CodeNotImplemented, "single batch", "cursor.batchSize", issue(mongoerr.IssueCursors))
	got := collect(t)(users.Aggregate(bg, mongo.Pipeline{m, stg("$sort", bson.D{{Key: "i", Value: -1}})}, options.Aggregate().SetBatchSize(1000)))
	if len(got) != 150 || got[0].Lookup("i").Int32() != 149 {
		t.Fatalf("batchSize 1000: %d documents", len(got))
	}
	got = collect(t)(users.Aggregate(bg, mongo.Pipeline{m, stg("$count", "n")}))
	if len(got) != 1 || got[0].Lookup("n").Int32() != 150 {
		t.Fatalf("$count: %v", got)
	}
}
