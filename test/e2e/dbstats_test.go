package e2e

import (
	"bytes"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// dbStatsCountFields are the dbStats fields that are counts; every other
// numeric field except avgObjSize and scaleFactor is a size.
var dbStatsCountFields = map[string]bool{"collections": true, "views": true, "objects": true, "indexes": true}

// clusterStats runs cmd on database db directly on every cluster.
func (e *env) clusterStats(db string, cmd bson.D) []bson.Raw {
	e.t.Helper()
	var out []bson.Raw
	for i, c := range e.direct {
		raw, err := c.Database(db).RunCommand(bg, cmd).Raw()
		if err != nil {
			e.t.Fatalf("dbStats on cluster %d: %v", i+1, err)
		}
		out = append(out, raw)
	}
	return out
}

// shardedCopies counts the clusters' copies of the sharded collections
// names in database db, read directly. Views of these names don't count.
func (e *env) shardedCopies(db string, names []string) int {
	e.t.Helper()
	n := 0
	if len(names) == 0 {
		return 0
	}
	for _, c := range e.direct {
		specs, err := c.Database(db).ListCollectionSpecifications(bg, bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: names}}}},
			options.ListCollections().SetNameOnly(true))
		if err != nil {
			e.t.Fatal(err)
		}
		for _, s := range specs {
			if s.Type == "collection" {
				n++
			}
		}
	}
	return n
}

// expectedDBStats computes the shim's dbStats reply from the clusters' own
// unscaled replies: cluster 1's fields in its order with
// shardedCollections after collections, counts summed in cluster 1's type,
// sizes summed and divided by scale, avgObjSize recomputed, and the
// collections of every cluster minus the copies of sharded collections
// plus the configured sharded collections. fsUsedSize, which changes with
// any write to the disk, is returned separately.
func expectedDBStats(t *testing.T, clusters []bson.Raw, scale int64, copies, sharded int) (bson.D, float64) {
	t.Helper()
	sum := func(k string) float64 {
		s := 0.0
		for _, c := range clusters {
			v := c.Lookup(k)
			if f, ok := v.AsFloat64OK(); ok {
				s += f
			} else if n, ok := v.AsInt64OK(); ok {
				s += float64(n)
			}
		}
		return s
	}
	typed := func(like bson.RawValue, n float64) any {
		switch like.Type {
		case bson.TypeInt32:
			return int32(n)
		case bson.TypeInt64:
			return int64(n)
		}
		return n
	}
	elems, err := clusters[0].Elements()
	if err != nil {
		t.Fatal(err)
	}
	var want bson.D
	fsUsed := math.NaN()
	for _, f := range elems {
		k, v := f.Key(), f.Value()
		switch {
		case k == "$clusterTime" || k == "operationTime":
		case k == "db" || k == "ok":
			want = append(want, bson.E{Key: k, Value: v})
		case k == "collections":
			want = append(want, bson.E{Key: k, Value: typed(v, sum(k)-float64(copies)+float64(sharded))},
				bson.E{Key: "shardedCollections", Value: typed(v, float64(sharded))})
		case dbStatsCountFields[k]:
			want = append(want, bson.E{Key: k, Value: typed(v, sum(k))})
		case k == "avgObjSize":
			avg := 0.0
			if sum("objects") > 0 {
				avg = sum("dataSize") / sum("objects")
			}
			want = append(want, bson.E{Key: k, Value: avg})
		case k == "scaleFactor":
			want = append(want, bson.E{Key: k, Value: scale})
		case k == "fsUsedSize":
			fsUsed = sum(k) / float64(scale)
			want = append(want, bson.E{Key: k, Value: "<fsUsedSize>"})
		default:
			want = append(want, bson.E{Key: k, Value: sum(k) / float64(scale)})
		}
	}
	return want, fsUsed
}

// checkDBStats runs cmd (whose scale is scale) through the shim on
// database db and compares the reply with the one computed from the
// clusters' replies. The clusters are read before and after the shim until
// their sizes don't change in between.
func (e *env) checkDBStats(name, db string, cmd bson.D, scale int64, sharded []string) bson.Raw {
	e.t.Helper()
	unscaled := slices.DeleteFunc(slices.Clone(cmd), func(f bson.E) bool { return f.Key == "scale" })
	stable := func(a, b []bson.Raw) bool {
		x, _ := expectedDBStats(e.t, a, 1, 0, 0)
		y, _ := expectedDBStats(e.t, b, 1, 0, 0)
		return bytes.Equal(mustMarshal(e.t, x), mustMarshal(e.t, y))
	}
	for attempt := 1; ; attempt++ {
		copies := e.shardedCopies(db, sharded)
		before := e.clusterStats(db, unscaled)
		got, err := e.client.Database(db).RunCommand(bg, cmd).Raw()
		if err != nil {
			e.t.Fatalf("%s: %v", name, err)
		}
		after := e.clusterStats(db, unscaled)
		if !stable(before, after) && attempt < 10 {
			continue
		}
		want, fsUsed := expectedDBStats(e.t, after, scale, copies, len(sharded))
		var masked bson.D
		if err := bson.Unmarshal(got, &masked); err != nil {
			e.t.Fatal(err)
		}
		for i, f := range masked {
			if f.Key == "fsUsedSize" {
				if v, ok := f.Value.(float64); !ok || math.Abs(v-fsUsed) > 1e-3*fsUsed {
					e.t.Errorf("%s: fsUsedSize %v, want about %v", name, f.Value, fsUsed)
				}
				masked[i].Value = "<fsUsedSize>"
			}
		}
		if !bytes.Equal(mustMarshal(e.t, masked), mustMarshal(e.t, want)) {
			e.t.Errorf("%s:\n  shim: %s\n  want: %s", name, got, bson.Raw(mustMarshal(e.t, want)))
		}
		return got
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestDBStatsRollsUpEveryCluster checks the shim's dbStats against every
// cluster's own dbStats, read directly: sharded collections with data and
// an index on every cluster, unsharded collections and a view on cluster
// 1, and a configured sharded collection that doesn't exist.
func TestDBStatsRollsUpEveryCluster(t *testing.T) {
	// A third sharded collection, which is never created.
	e := newEnv(t, func(o *router.Options) {
		for ns := range o.ShardKeys {
			db, _, _ := strings.Cut(ns, ".")
			o.ShardKeys[db+".notyet"] = "k"
			break
		}
	})
	sharded := []string{byIDColl, "notyet", usersColl}
	documentDB := strings.Contains(cluster.URIs[0], ".docdb.")
	stats := bson.D{{Key: "dbStats", Value: 1}}
	with := func(f ...bson.E) bson.D { return append(slices.Clone(stats), f...) }

	// Nothing exists yet.
	r := e.checkDBStats("empty", e.db, stats, 1, sharded)
	if n, _ := r.Lookup("collections").AsInt64OK(); n != 3 {
		t.Errorf("collections of an empty database: %v", r)
	}

	var users []any
	for s := range numShards {
		for i, k := range keysOn(t, s, 20) {
			users = append(users, bson.D{{Key: "userId", Value: k}, {Key: "pad", Value: strings.Repeat("p", 10*i)}})
		}
	}
	if _, err := e.coll(usersColl).InsertMany(bg, users, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.coll(byIDColl).InsertMany(bg, []any{bson.D{{Key: "_id", Value: "a"}}, bson.D{{Key: "_id", Value: "b"}}}, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.coll(plainColl).InsertMany(bg, []any{bson.D{{Key: "x", Value: 1}}, bson.D{{Key: "x", Value: 2}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.Database(e.db).Collection("plain2").InsertOne(bg, bson.D{{Key: "y", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	for s := range numShards {
		if _, err := e.directColl(s, usersColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "userId", Value: 1}}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.direct[0].Database(e.db).CreateView(bg, "plainview", plainColl, mongo.Pipeline{}); err != nil {
		t.Fatal(err)
	}

	r = e.checkDBStats("data", e.db, stats, 1, sharded)
	if v, _ := r.Lookup("views").AsInt64OK(); v != 1 {
		t.Errorf("views: %v", r)
	}
	if n, _ := r.Lookup("shardedCollections").AsInt64OK(); n != 3 {
		t.Errorf("shardedCollections: %v", r)
	}
	// users, byid and notyet once each, plain and plain2, and MongoDB's
	// system.views.
	want := int64(5)
	if !documentDB {
		want++
	}
	if n, _ := r.Lookup("collections").AsInt64OK(); n != want {
		t.Errorf("collections: want %d, got %v", want, r)
	}
	e.checkDBStats("dbstats", e.db, bson.D{{Key: "dbstats", Value: 1}}, 1, sharded)
	e.checkDBStats("scale", e.db, with(bson.E{Key: "scale", Value: 1024}), 1024, sharded)
	e.checkDBStats("scale 3", e.db, with(bson.E{Key: "scale", Value: int64(3)}), 3, sharded)
	e.checkDBStats("fractional scale", e.db, with(bson.E{Key: "scale", Value: 2.5}), 2, sharded)
	e.checkDBStats("decimal scale", e.db, with(bson.E{Key: "scale", Value: decimal128(t, "1000")}), 1000, sharded)
	e.checkDBStats("freeStorage", e.db, with(bson.E{Key: "freeStorage", Value: 1}), 1, sharded)
	r = e.checkDBStats("freeStorage and scale", e.db, with(bson.E{Key: "freeStorage", Value: true}, bson.E{Key: "scale", Value: 1024}), 1024, sharded)
	_, free := r.Lookup("freeStorageSize").DoubleOK()
	if free == documentDB {
		t.Errorf("freeStorageSize (DocumentDB: %v): %v", documentDB, r)
	}

	// A view named like a sharded collection is a view, not a copy of the
	// collection.
	if err := e.direct[0].Database(e.db).CreateView(bg, "notyet", plainColl, mongo.Pipeline{}); err != nil {
		t.Fatal(err)
	}
	r = e.checkDBStats("view named like a sharded collection", e.db, stats, 1, sharded)
	if v, _ := r.Lookup("views").AsInt64OK(); v != 2 {
		t.Errorf("views: %v", r)
	}
	if n, _ := r.Lookup("collections").AsInt64OK(); n != want {
		t.Errorf("collections: want %d, got %v", want, r)
	}

	// A database without sharded collections, on cluster 1.
	other := e.db + "_u"
	t.Cleanup(func() {
		for _, c := range e.direct {
			c.Database(other).Drop(bg)
		}
	})
	if _, err := e.client.Database(other).Collection("c").InsertOne(bg, bson.D{{Key: "x", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	r = e.checkDBStats("unsharded database", other, stats, 1, nil)
	if n, _ := r.Lookup("shardedCollections").AsInt64OK(); n != 0 {
		t.Errorf("shardedCollections: %v", r)
	}
	e.checkDBStats("nonexistent database", e.db+"_none", with(bson.E{Key: "scale", Value: 1024}), 1024, nil)
}

func decimal128(t *testing.T, s string) bson.Decimal128 {
	t.Helper()
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// TestDBStatsRejections checks the commands the shim rejects before
// anything reaches a cluster, and errors relayed from the clusters.
func TestDBStatsRejections(t *testing.T) {
	e := newEnv(t)
	documentDB := strings.Contains(cluster.URIs[0], ".docdb.")
	run := func(db string, cmd bson.D) error { return e.client.Database(db).RunCommand(bg, cmd).Err() }
	requireCode(t, run(router.ReservedDatabase, bson.D{{Key: "dbStats", Value: 1}}), mongoerr.CodeInvalidNamespace, "reserved")
	requireCode(t, run(strings.ToUpper(e.db), bson.D{{Key: "dbStats", Value: 1}}), mongoerr.CodeInvalidNamespace, "differs only in case")
	// DocumentDB would use the last scale.
	requireCode(t, run(e.db, bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 1}, {Key: "scale", Value: 1024}}),
		mongoerr.CodeIDLDuplicateField, "BSON field 'dbStats.scale' is a duplicate field")
	requireCode(t, run(e.db, bson.D{{Key: "dbstats", Value: 1}, {Key: "freeStorage", Value: 1}, {Key: "freeStorage", Value: 0}}),
		mongoerr.CodeIDLDuplicateField, "BSON field 'dbStats.freeStorage' is a duplicate field")
	// MongoDB rounds fractional decimals, DocumentDB truncates them.
	requireCode(t, run(e.db, bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: decimal128(t, "1024.5")}}),
		mongoerr.CodeNotImplemented, "a scale of 1024.5 in dbStats")
	// Beyond int64, MongoDB's conversion depends on the processor.
	requireCode(t, run(e.db, bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 1e300}}),
		mongoerr.CodeNotImplemented, "a scale of 1e+300 in dbStats")
	// Option errors come from cluster 1, unchanged.
	err := run(e.db, bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 0}})
	msg := "Scale factor must be greater than zero"
	if documentDB {
		msg = "scale has to be >= 1"
	}
	requireCode(t, err, mongoerr.CodeBadValue, msg)
	if strings.Contains(err.Error(), "shard") {
		t.Errorf("cluster 1's error is not relayed unchanged: %v", err)
	}
}
