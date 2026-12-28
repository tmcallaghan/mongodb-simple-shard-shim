package e2e

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil/statscheck"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// indexKinds are the indexes of issue #18, created directly on every
// cluster: a single-field index on the shard key, a compound, a
// unique+sparse, a partial, a TTL, a text and a hidden index.
var indexKinds = []mongo.IndexModel{
	{Keys: bson.D{{Key: "userId", Value: 1}}},
	{Keys: bson.D{{Key: "userId", Value: 1}, {Key: "ts", Value: -1}}, Options: options.Index().SetName("user_ts")},
	{Keys: bson.D{{Key: "email", Value: 1}}, Options: options.Index().SetUnique(true).SetSparse(true)},
	{Keys: bson.D{{Key: "status", Value: 1}}, Options: options.Index().SetPartialFilterExpression(
		bson.D{{Key: "status", Value: bson.D{{Key: "$exists", Value: true}}}})},
	{Keys: bson.D{{Key: "ts", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(3600)},
	{Keys: bson.D{{Key: "bio", Value: "text"}}},
	{Keys: bson.D{{Key: "h", Value: 1}}, Options: options.Index().SetHidden(true)},
}

var kindNames = []string{"_id_", "userId_1", "user_ts", "email_1", "status_1", "ts_1", "bio_text", "h_1"}

// setupIndexes creates users on every cluster with every index kind, an
// index with another option and one with another key on cluster 3, and an
// extra index on cluster 1;
// byid on cluster 2 only; and plain, an
// unsharded collection with an index, on cluster 1. It returns the shard
// key values on each cluster.
func setupIndexes(t *testing.T, e *env) [][]int64 {
	t.Helper()
	var keys [][]int64
	var users []any
	for s := range numShards {
		keys = append(keys, keysOn(t, s, 4))
		for i, k := range keys[s] {
			users = append(users, bson.D{{Key: "userId", Value: k}, {Key: "email", Value: fmt.Sprintf("u%d@x", k)},
				{Key: "status", Value: "a"}, {Key: "ts", Value: time.Now()}, {Key: "bio", Value: fmt.Sprintf("user %d", i)}, {Key: "h", Value: i}})
		}
	}
	if _, err := e.coll(usersColl).InsertMany(bg, users, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	// Cluster 3 first, so that cluster 1's indexes aren't the oldest. One
	// at a time: DocumentDB can't create a text index together with
	// others.
	for s := numShards - 1; s >= 0; s-- {
		for _, m := range indexKinds {
			if _, err := e.directColl(s, usersColl).Indexes().CreateOne(bg, m); err != nil {
				t.Fatal(err)
			}
		}
	}
	// opt_1 is sparse on cluster 3 only, and same has another key there.
	for s := range numShards {
		m := mongo.IndexModel{Keys: bson.D{{Key: "opt", Value: 1}}}
		same := mongo.IndexModel{Keys: bson.D{{Key: "sa", Value: 1}}, Options: options.Index().SetName("same")}
		if s == 2 {
			m.Options = options.Index().SetSparse(true)
			same.Keys = bson.D{{Key: "sb", Value: -1}}
		}
		if _, err := e.directColl(s, usersColl).Indexes().CreateMany(bg, []mongo.IndexModel{m, same}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.directColl(0, usersColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "onlyHere", Value: 1}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.coll(byIDColl).InsertOne(bg, bson.D{{Key: "_id", Value: keysOn(t, 1, 1)[0]}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.coll(plainColl).InsertOne(bg, bson.D{{Key: "x", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.directColl(0, plainColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}}); err != nil {
		t.Fatal(err)
	}
	return keys
}

func withNotYet(o *router.Options) {
	for ns := range o.ShardKeys {
		db, _, _ := strings.Cut(ns, ".")
		o.ShardKeys[db+".notyet"] = "k"
		break
	}
}

func (e *env) names() []string {
	var out []string
	for _, s := range e.shards {
		out = append(out, s.Name())
	}
	return out
}

func fields(d bson.Raw) []string {
	elems, _ := d.Elements()
	var out []string
	for _, f := range elems {
		out = append(out, f.Key())
	}
	return out
}

func entryNames(arr bson.RawArray) []string {
	vals, _ := arr.Values()
	var out []string
	for _, v := range vals {
		n, ok := v.Document().Lookup("name").StringValueOK()
		if !ok {
			n = v.Document().Lookup("spec", "name").StringValue()
		}
		out = append(out, n)
	}
	return out
}

// checkListIndexes runs cmd, a listIndexes command on a sharded
// collection, through the shim and directly on every cluster, and checks
// the shim's reply: the breakdown must hold every cluster's own entries,
// the cursor must look like the clusters' (with their ns), and the rest
// must follow the roll-up rules (see statscheck.CheckListIndexes). It
// returns the reply.
func (e *env) checkListIndexes(name string, cmd bson.D) bson.Raw {
	e.t.Helper()
	reply := raw(e.t, e.client.Database(e.db), cmd)
	for _, p := range statscheck.CheckListIndexes(reply, e.names()) {
		e.t.Errorf("%s: %s", name, p)
	}
	// Read directly without batchSize, so that the clusters return every
	// index in the first batch.
	var all bson.D
	for _, f := range cmd {
		if f.Key != "cursor" {
			all = append(all, f)
		}
	}
	layout := -1
	for i, c := range e.direct {
		direct := raw(e.t, c.Database(e.db), all)
		got := reply.Lookup("shards", e.shards[i].Name())
		want, err := direct.LookupErr("cursor", "firstBatch")
		if err != nil { // MongoDB: the collection doesn't exist on the cluster
			if code, _ := direct.Lookup("code").AsInt64OK(); code != 26 {
				e.t.Errorf("%s: %s: %v", name, e.shards[i].Name(), direct)
			}
			want = bson.RawValue{Type: bson.TypeArray, Value: []byte{5, 0, 0, 0, 0}}
		} else if len(want.Array()) > 5 && layout < 0 {
			layout = i
			if g, w := fields(reply.Lookup("cursor").Document()), fields(direct.Lookup("cursor").Document()); !slices.Equal(g, w) {
				e.t.Errorf("%s: the cursor has the fields %v, the cluster's %v", name, g, w)
			}
			if g, w := reply.Lookup("cursor", "ns"), direct.Lookup("cursor", "ns"); !g.Equal(w) {
				e.t.Errorf("%s: cursor.ns %v, the cluster's %v", name, g, w)
			}
		}
		if !bytes.Equal(got.Value, want.Value) || got.Type != bson.TypeArray {
			e.t.Errorf("%s: shards.%s:\n  got  %v\n  want %v", name, e.shards[i].Name(), got, want)
		}
	}
	if layout < 0 {
		e.t.Errorf("%s: no cluster has the collection", name)
	}
	return reply
}

// TestListIndexesEveryCluster compares the shim's listIndexes with every
// cluster's own: every index kind, an index on one cluster only, a
// collection on one cluster only, one that exists nowhere, and an
// unsharded collection.
func TestListIndexesEveryCluster(t *testing.T) {
	e := newEnv(t, withNotYet)
	documentDB := strings.Contains(cluster.URIs[0], ".docdb.")
	setupIndexes(t, e)
	db := e.client.Database(e.db)

	reply := e.checkListIndexes("users", bson.D{{Key: "listIndexes", Value: usersColl}})
	batch := reply.Lookup("cursor", "firstBatch").Array()
	if got := entryNames(batch); !slices.Equal(got, append(slices.Clone(kindNames), "opt_1", "same", "onlyHere_1")) {
		t.Errorf("index names %v", got)
	}
	if got := reply.Lookup("inconsistentIndexes"); !slices.Equal(entryNamesOf(got), []string{"opt_1", "same", "onlyHere_1"}) {
		t.Errorf("inconsistentIndexes %v", got)
	}
	// The entries are cluster 1's, which has every index, unchanged: no
	// field the servers don't return.
	c1 := raw(t, e.direct[0].Database(e.db), bson.D{{Key: "listIndexes", Value: usersColl}})
	if !bytes.Equal(batch, c1.Lookup("cursor", "firstBatch").Array()) {
		t.Errorf("firstBatch %v, cluster 1's %v", batch, c1.Lookup("cursor", "firstBatch"))
	}
	// DocumentDB's specs have ns, MongoDB's don't.
	for _, v := range mustValues(batch) {
		if _, err := v.Document().LookupErr("ns"); (err == nil) != documentDB {
			t.Errorf("ns in %v", v)
		}
	}

	// Every index in the first batch, whatever the batch size; options are
	// forwarded.
	for _, bs := range []any{int32(0), int32(2), 2.5, int64(3), decimal128(t, "1")} {
		r := e.checkListIndexes(fmt.Sprint("batchSize ", bs), bson.D{{Key: "listIndexes", Value: usersColl},
			{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: bs}}}, {Key: "comment", Value: "c"}, {Key: "maxTimeMS", Value: 10000}})
		if !bytes.Equal(r, reply) {
			t.Errorf("batchSize %v: %v", bs, r)
		}
	}
	r := e.checkListIndexes("includeIndexBuildInfo", bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "includeIndexBuildInfo", Value: true}})
	if _, err := r.LookupErr("cursor", "firstBatch", "0", "spec"); (err == nil) == documentDB {
		t.Errorf("includeIndexBuildInfo (DocumentDB ignores it): %v", r)
	}
	e.checkListIndexes("includeBuildUUIDs", bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "includeBuildUUIDs", Value: true}})

	// The driver's helpers.
	cur, err := e.coll(usersColl).Indexes().List(bg)
	if err != nil {
		t.Fatal(err)
	}
	var listed []bson.Raw
	for cur.Next(bg) {
		listed = append(listed, slices.Clone(cur.Current))
	}
	if cur.Err() != nil || len(listed) != len(mustValues(batch)) {
		t.Fatalf("Indexes().List(): %v %v", listed, cur.Err())
	}
	for i, v := range mustValues(batch) {
		if !bytes.Equal(listed[i], v.Document()) {
			t.Errorf("Indexes().List()[%d] = %v, want %v", i, listed[i], v)
		}
	}
	specs, err := e.coll(usersColl).Indexes().ListSpecifications(bg)
	if err != nil || len(specs) != len(listed) || specs[3].Name != "email_1" || specs[3].Unique == nil || !*specs[3].Unique {
		t.Errorf("ListSpecifications: %v %v", specs, err)
	}

	// byid exists on cluster 2 only, so _id_ is missing on the others.
	r = e.checkListIndexes("byid", bson.D{{Key: "listIndexes", Value: byIDColl}})
	if got := entryNamesOf(r.Lookup("inconsistentIndexes")); !slices.Equal(got, []string{"_id_"}) {
		t.Errorf("byid: inconsistentIndexes %v", got)
	}
	// notyet exists nowhere: cluster 1's reply.
	got := raw(t, db, bson.D{{Key: "listIndexes", Value: "notyet"}})
	want := raw(t, e.direct[0].Database(e.db), bson.D{{Key: "listIndexes", Value: "notyet"}})
	if documentDB {
		if !bytes.Equal(got.Lookup("cursor").Value, want.Lookup("cursor").Value) || got.Lookup("cursor", "ns").StringValue() != e.db+".$cmd.listIndexes.notyet" {
			t.Errorf("notyet: %v, cluster 1's %v", got, want)
		}
	} else if g, w := got.Lookup("errmsg").String()+got.Lookup("code").String(), want.Lookup("errmsg").String()+want.Lookup("code").String(); g != w ||
		!strings.Contains(g, "26") {
		t.Errorf("notyet: %v, cluster 1's %v", got, want)
	}

	// A restore re-creates the indexes from the specifications, as they
	// are: here directly on cluster 1. DocumentDB rejects the v field that
	// it returns, which mongorestore leaves out unless --keepIndexVersion,
	// and can't create a text index from the key that it returns for one
	// ({_fts: "text", _ftsx: 1}), whatever returned the specification.
	restored := e.directColl(0, "restored")
	var expected []bson.Raw
	for _, v := range mustValues(batch) {
		s := v.Document()
		if n := s.Lookup("name").StringValue(); n == "bio_text" && documentDB {
			continue
		}
		expected = append(expected, s)
		if s.Lookup("name").StringValue() == "_id_" {
			continue
		}
		if documentDB {
			s = without(s, "v")
		}
		if err := e.direct[0].Database(e.db).RunCommand(bg, bson.D{{Key: "createIndexes", Value: "restored"},
			{Key: "indexes", Value: bson.A{s}}}).Err(); err != nil {
			t.Fatalf("re-creating %v: %v", s, err)
		}
	}
	rcur, err := restored.Indexes().List(bg)
	if err != nil {
		t.Fatal(err)
	}
	var again []bson.Raw
	for rcur.Next(bg) {
		again = append(again, slices.Clone(rcur.Current))
	}
	if len(again) != len(expected) {
		t.Fatalf("restored %v", again)
	}
	for i := range again {
		if g, w := without(again[i], "ns"), without(expected[i], "ns"); !bytes.Equal(g, w) {
			t.Errorf("restored index %d: %v, want %v", i, g, w)
		}
	}

	// Unsharded: cluster 1's reply.
	for _, cmd := range []bson.D{{{Key: "listIndexes", Value: plainColl}}, {{Key: "listIndexes", Value: "nosuch"}},
		{{Key: "listIndexes", Value: plainColl}, {Key: "cursor", Value: bson.D{{Key: "batchSize", Value: 2}}}}} {
		got, want := raw(t, db, cmd), raw(t, e.direct[0].Database(e.db), cmd)
		if g, w := withoutServerFields(got), withoutServerFields(want); !bytes.Equal(g, w) {
			t.Errorf("%v: %v, cluster 1's %v", cmd, g, w)
		}
	}
	// A result that doesn't fit in the first batch: the shim kills the
	// cluster's cursor.
	err = db.RunCommand(bg, bson.D{{Key: "listIndexes", Value: plainColl}, {Key: "cursor", Value: bson.D{{Key: "batchSize", Value: 1}}}}).Err()
	requireCode(t, err, mongoerr.CodeNotImplemented, "the listIndexes on "+e.db+".plain returned more documents than the first batch holds")
	if !documentDB { // DocumentDB's $currentOp doesn't list idle cursors
		if n := e.idleCursors(0, e.db+"."+plainColl); n != 0 {
			t.Errorf("%d cursors left open", n)
		}
		// The check would see one.
		if err := e.direct[0].Database(e.db).RunCommand(bg, bson.D{{Key: "listIndexes", Value: plainColl},
			{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: 1}}}}).Err(); err != nil {
			t.Fatal(err)
		}
		if n := e.idleCursors(0, e.db+"."+plainColl); n != 1 {
			t.Errorf("the idle cursor check sees %d cursors", n)
		}
	}
}

// idleCursors returns the number of idle cursors on cluster shard in the
// namespace ns.
func (e *env) idleCursors(shard int, ns string) int {
	e.t.Helper()
	cur, err := e.direct[shard].Database("admin").Aggregate(bg, mongo.Pipeline{
		{{Key: "$currentOp", Value: bson.D{{Key: "idleCursors", Value: true}}}},
		{{Key: "$match", Value: bson.D{{Key: "type", Value: "idleCursor"}, {Key: "ns", Value: ns}}}}})
	if err != nil {
		e.t.Fatal(err)
	}
	var docs []bson.Raw
	if err := cur.All(bg, &docs); err != nil {
		e.t.Fatal(err)
	}
	return len(docs)
}

func mustValues(a bson.RawArray) []bson.RawValue {
	vals, _ := a.Values()
	return vals
}

func entryNamesOf(v bson.RawValue) []string {
	var out []string
	for _, x := range mustValues(v.Array()) {
		out = append(out, x.StringValue())
	}
	return out
}

// without returns d without the named top-level fields.
func without(d bson.Raw, keys ...string) bson.Raw {
	elems, _ := d.Elements()
	var out bson.D
	for _, f := range elems {
		if !slices.Contains(keys, f.Key()) {
			out = append(out, bson.E{Key: f.Key(), Value: f.Value()})
		}
	}
	return rawDoc(out)
}

// withoutServerFields removes the reply fields that describe a server.
func withoutServerFields(d bson.Raw) bson.Raw {
	return without(d, "$clusterTime", "operationTime")
}

func TestListIndexesRejections(t *testing.T) {
	e := newEnv(t)
	documentDB := strings.Contains(cluster.URIs[0], ".docdb.")
	db := e.client.Database(e.db)
	if _, err := e.coll(usersColl).InsertOne(bg, bson.D{{Key: "userId", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	run := func(cmd bson.D) error { return db.RunCommand(bg, cmd).Err() }
	requireCode(t, run(bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "cursor", Value: bson.D{}}, {Key: "cursor", Value: bson.D{}}}),
		mongoerr.CodeIDLDuplicateField, "BSON field 'listIndexes.cursor' is a duplicate field")
	requireCode(t, run(bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "cursor", Value: bson.D{{Key: "batchSize", Value: 1},
		{Key: "batchSize", Value: 2}}}}), mongoerr.CodeIDLDuplicateField, "BSON field 'listIndexes.cursor.batchSize' is a duplicate field")
	for _, bs := range []any{nil, int64(1) << 31, decimal128(t, "NaN"), decimal128(t, "1E10")} {
		requireCode(t, run(bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "cursor", Value: bson.D{{Key: "batchSize", Value: bs}}}}),
			mongoerr.CodeNotImplemented, "in listIndexes on sharded collection "+e.db+".users: MongoDB and Amazon DocumentDB treat")
	}
	requireCode(t, e.client.Database(router.ReservedDatabase).RunCommand(bg, bson.D{{Key: "listIndexes", Value: "topology"}}).Err(),
		mongoerr.CodeInvalidNamespace, "reserved")
	// A collection UUID, which MongoDB accepts instead of a name, is rejected:
	// cluster 1 would list only its own indexes of the sharded collection.
	// DocumentDB doesn't report UUIDs, so a made-up one stands in there.
	uuid := bson.Binary{Subtype: 4, Data: make([]byte, 16)}
	if !documentDB {
		var info struct {
			Info struct {
				UUID bson.Binary `bson:"uuid"`
			} `bson:"info"`
		}
		cur, err := e.direct[0].Database(e.db).ListCollections(bg, bson.D{{Key: "name", Value: usersColl}})
		if err != nil || !cur.Next(bg) || cur.Decode(&info) != nil || info.Info.UUID.Subtype != 4 {
			t.Fatalf("cluster 1's UUID of %s: %v", usersColl, err)
		}
		cur.Close(bg)
		uuid = info.Info.UUID
		if err := e.direct[0].Database(e.db).RunCommand(bg, bson.D{{Key: "listIndexes", Value: uuid}}).Err(); err != nil {
			t.Fatalf("cluster 1 rejects listIndexes by UUID, so this check proves nothing: %v", err)
		}
	}
	requireCode(t, run(bson.D{{Key: "listIndexes", Value: uuid}}), mongoerr.CodeNotImplemented, "listIndexes by collection UUID")
	// Errors that both servers report come from cluster 1, unchanged.
	err := run(bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "cursor", Value: bson.D{{Key: "batchSize", Value: -1}}}})
	requireCode(t, err, mongoerr.CodeBadValue)
	if strings.Contains(err.Error(), "shard") {
		t.Errorf("not cluster 1's error: %v", err)
	}
	for _, bs := range []any{-1.0, decimal128(t, "-1")} {
		requireCode(t, run(bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "cursor", Value: bson.D{{Key: "batchSize", Value: bs}}}}),
			mongoerr.CodeBadValue)
		requireCode(t, run(bson.D{{Key: "aggregate", Value: usersColl}, {Key: "pipeline", Value: bson.A{stg("$indexStats", bson.D{})}},
			{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: bs}}}}), mongoerr.CodeBadValue)
	}
	requireCode(t, run(bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "cursor", Value: 5}}), mongoerr.CodeTypeMismatch)
	if !documentDB { // DocumentDB accepts the lower-case name and unknown fields
		requireCode(t, run(bson.D{{Key: "listindexes", Value: usersColl}}), mongoerr.CodeCommandNotFound)
		requireCode(t, run(bson.D{{Key: "listIndexes", Value: usersColl}, {Key: "bogus", Value: 1}}), 40415,
			"BSON field 'listIndexes.bogus' is an unknown field")
	}
	// A view, on cluster 1.
	if err := e.direct[0].Database(e.db).CreateView(bg, "aview", usersColl, mongo.Pipeline{}); err != nil {
		t.Fatal(err)
	}
	requireCode(t, run(bson.D{{Key: "listIndexes", Value: "aview"}}), 166, "is a view, not a collection")
	// An unreachable cluster.
	if err := e.shards[1].Close(bg); err != nil {
		t.Fatal(err)
	}
	if err := run(bson.D{{Key: "listIndexes", Value: usersColl}}); err == nil || !strings.Contains(err.Error(), "shard "+e.shards[1].Name()+": ") {
		t.Errorf("unreachable cluster: %v", err)
	}
	if err := run(bson.D{{Key: "aggregate", Value: usersColl}, {Key: "pipeline", Value: bson.A{stg("$indexStats", bson.D{})}},
		{Key: "cursor", Value: bson.D{}}}); err == nil || !strings.Contains(err.Error(), "shard "+e.shards[1].Name()+": ") {
		t.Errorf("unreachable cluster: %v", err)
	}
}

// indexStatsOf runs $indexStats on coll through db and returns the
// documents by name, and the names in order.
func indexStatsOf(t *testing.T, db *mongo.Database, coll string) (map[string]bson.Raw, []string, []bson.Raw) {
	t.Helper()
	cur, err := db.Collection(coll).Aggregate(bg, mongo.Pipeline{{{Key: "$indexStats", Value: bson.D{}}}})
	if err != nil {
		t.Fatal(err)
	}
	var docs []bson.Raw
	if err := cur.All(bg, &docs); err != nil {
		t.Fatal(err)
	}
	by := map[string]bson.Raw{}
	var names []string
	for _, d := range docs {
		n := d.Lookup("name").StringValue()
		by[n] = d
		names = append(names, n)
	}
	return by, names, docs
}

// checkIndexStats runs $indexStats on the sharded collection coll through
// the shim, and directly on every cluster before and after. Every cluster's
// document under shards must lie between the cluster's own readings (see
// within), the clusters under shards must be those that have the index,
// the documents must be in the order of the clusters' (cluster 1's, then
// indexes that only later clusters have), and the rest must follow the
// roll-up rules (see statscheck.CheckIndexStats). It returns the shim's
// documents.
func (e *env) checkIndexStats(coll string) []bson.Raw {
	e.t.Helper()
	var problems []string
	for attempt := 1; attempt <= 10; attempt++ {
		problems = nil
		var before, after []map[string]bson.Raw
		var order []string
		for _, c := range e.direct {
			by, names, _ := indexStatsOf(e.t, c.Database(e.db), coll)
			before = append(before, by)
			for _, n := range names {
				if !slices.Contains(order, n) {
					order = append(order, n)
				}
			}
		}
		_, names, docs := indexStatsOf(e.t, e.client.Database(e.db), coll)
		for _, c := range e.direct {
			by, _, _ := indexStatsOf(e.t, c.Database(e.db), coll)
			after = append(after, by)
		}
		// MongoDB returns the indexes in an arbitrary order, which
		// changes between calls; DocumentDB's order doesn't change.
		if !slices.Equal(names, order) && strings.Contains(cluster.URIs[0], ".docdb.") {
			problems = append(problems, fmt.Sprintf("the indexes are %v, want %v", names, order))
		}
		if slices.Sort(names); !slices.Equal(names, slices.Sorted(slices.Values(order))) {
			problems = append(problems, fmt.Sprintf("the indexes are %v, want %v", names, order))
		}
		problems = append(problems, statscheck.CheckIndexStats(docs, e.names(), "shardshim")...)
		for _, d := range docs {
			name := d.Lookup("name").StringValue()
			for i, s := range e.shards {
				got, err := d.LookupErr("shards", s.Name())
				b, inBefore := before[i][name]
				a, inAfter := after[i][name]
				switch {
				case inBefore != inAfter:
					problems = append(problems, fmt.Sprintf("%s changed on %s", name, s.Name()))
				case (err == nil) != inAfter:
					problems = append(problems, fmt.Sprintf("%s: under shards.%s: %v, on the cluster: %v", name, s.Name(), err == nil, inAfter))
				case inAfter:
					problems = append(problems, within(name+"."+s.Name(), got.Document(), b, a)...)
				}
			}
		}
		if len(problems) == 0 {
			return docs
		}
	}
	e.t.Errorf("$indexStats on %s:\n  %s", coll, strings.Join(problems, "\n  "))
	return nil
}

// TestIndexStatsEveryCluster compares the shim's $indexStats with every
// cluster's own.
func TestIndexStatsEveryCluster(t *testing.T) {
	e := newEnv(t, withNotYet)
	documentDB := strings.Contains(cluster.URIs[0], ".docdb.")
	keys := setupIndexes(t, e)
	// Point lookups on the shard key: 1, 2 and 3 on the three clusters.
	for s, ks := range keys {
		for i := range s + 1 {
			if err := e.coll(usersColl).FindOne(bg, bson.D{{Key: "userId", Value: ks[i]}}).Err(); err != nil {
				t.Fatal(err)
			}
		}
	}
	docs := e.checkIndexStats(usersColl)
	var names []string
	for _, d := range docs {
		names = append(names, d.Lookup("name").StringValue())
		if d.Lookup("host").StringValue() != "shardshim" {
			t.Errorf("host %v", d.Lookup("host"))
		}
		// key keeps the clusters' types: DocumentDB's doubles.
		if k := d.Lookup("key"); !k.Equal(d.Lookup("shards", e.shards[0].Name(), "key")) {
			t.Errorf("%v: key %v", names, k)
		}
	}
	if len(docs) != len(kindNames)+3 {
		t.Errorf("indexes %v", names)
	}
	for _, d := range docs {
		n := d.Lookup("name").StringValue()
		_, onTwo := d.Lookup("shards").Document().LookupErr(e.shards[1].Name())
		if (n == "onlyHere_1") != (onTwo != nil) {
			t.Errorf("%s: shards %v", n, d.Lookup("shards"))
		}
		if _, hasSpec := d.LookupErr("spec"); (hasSpec == nil) == documentDB {
			t.Errorf("%s: spec (DocumentDB has none): %v", n, d)
		}
		if _, unused := d.LookupErr("unusedStorageSize"); documentDB && (unused == nil) == (n == "bio_text") {
			t.Errorf("%s: unusedStorageSize (DocumentDB has none for text indexes): %v", n, d)
		}
	}
	e.checkIndexStats(byIDColl)
	if _, names, _ := indexStatsOf(t, e.client.Database(e.db), "notyet"); len(names) != 0 {
		t.Errorf("notyet: %v", names)
	}
	// Every index in the first batch, whatever the batch size.
	r := raw(t, e.client.Database(e.db), bson.D{{Key: "aggregate", Value: usersColl}, {Key: "pipeline", Value: bson.A{stg("$indexStats", bson.D{})}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: 1}}}})
	if n := len(mustValues(r.Lookup("cursor", "firstBatch").Array())); n != len(docs) || r.Lookup("cursor", "id").Int64() != 0 {
		t.Errorf("batchSize 1: %v", r)
	}

	// Unsharded: cluster 1's documents.
	var problems []string
	for attempt := 1; attempt <= 10; attempt++ {
		problems = nil
		b, _, _ := indexStatsOf(t, e.direct[0].Database(e.db), plainColl)
		got, _, _ := indexStatsOf(t, e.client.Database(e.db), plainColl)
		a, _, _ := indexStatsOf(t, e.direct[0].Database(e.db), plainColl)
		if len(got) != 2 || len(b) != len(a) || len(got) != len(a) {
			problems = append(problems, fmt.Sprintf("%v, cluster 1's %v", got, a))
			continue
		}
		for name, g := range got {
			problems = append(problems, within("plain."+name, g, b[name], a[name])...)
		}
		if len(problems) == 0 {
			break
		}
	}
	if len(problems) != 0 {
		t.Errorf("unsharded: %s", strings.Join(problems, "\n  "))
	}
}

func TestIndexStatsRejections(t *testing.T) {
	e := newEnv(t)
	db := e.client.Database(e.db)
	if _, err := e.coll(usersColl).InsertOne(bg, bson.D{{Key: "userId", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.coll(plainColl).InsertOne(bg, bson.D{{Key: "x", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	agg := func(coll string, stages ...bson.D) bson.D {
		return bson.D{{Key: "aggregate", Value: coll}, {Key: "pipeline", Value: bson.A(toAny(stages))}, {Key: "cursor", Value: bson.D{}}}
	}
	run := func(cmd bson.D) error { return db.RunCommand(bg, cmd).Err() }
	is := stg("$indexStats", bson.D{})
	requireCode(t, run(agg(usersColl, is, stg("$project", bson.D{{Key: "name", Value: 1}}))), mongoerr.CodeNotImplemented,
		"stages after $indexStats on sharded collection", "(pipeline[1] is $project)")
	requireCode(t, run(agg(usersColl, matchUser(1), is)), mongoerr.CodeNotImplemented,
		"the $indexStats stage (pipeline[1]) in aggregations on sharded collections, except as the only stage")
	requireCode(t, run(bson.D{{Key: "aggregate", Value: usersColl}, {Key: "pipeline", Value: bson.A{is}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: nil}}}}), mongoerr.CodeNotImplemented, "a cursor.batchSize of null in $indexStats")
	// The stage's own errors come from cluster 1, unchanged.
	err := run(agg(usersColl, stg("$indexStats", bson.D{{Key: "x", Value: 1}})))
	if err == nil || strings.Contains(err.Error(), "shard") {
		t.Errorf("bad spec: %v", err)
	}

	// Views live on cluster 1. One whose source is sharded is rejected,
	// also through another view.
	for _, v := range [][2]string{{"vusers", usersColl}, {"vvusers", "vusers"}, {"vplain", plainColl}} {
		if err := e.direct[0].Database(e.db).CreateView(bg, v[0], v[1], mongo.Pipeline{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range []string{"vusers", "vvusers"} {
		requireCode(t, run(agg(v, is)), mongoerr.CodeNotImplemented, "$indexStats on view "+e.db+"."+v+", whose source collection "+
			e.db+".users is sharded")
	}
	// The view of an unsharded collection returns its source's statistics.
	_, got, _ := indexStatsOf(t, db, "vplain")
	_, want, _ := indexStatsOf(t, e.direct[0].Database(e.db), plainColl)
	if !slices.Equal(got, want) || len(got) == 0 {
		t.Errorf("vplain: %v, cluster 1's plain %v", got, want)
	}
}
