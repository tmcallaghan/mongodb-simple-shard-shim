package differential

import (
	"math"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// dbStats replies can't be compared whole: storage sizes depend on how the
// data is spread over files and servers, and the shim sums them over the 3
// clusters. dbStatsStep compares
//
//   - the fields that describe the data, which must equal the reference's:
//     db (its own name on each side), collections, views, objects,
//     dataSize, avgObjSize, scaleFactor and ok;
//   - shardedCollections, which must be the number of sharded collections
//     configured in the database, of the type of collections;
//   - every other field, which must equal the sum of the clusters' own
//     dbStats replies, read directly, divided by the scale for sizes;
//   - the fields, their order and their types, which must be the
//     reference's, with shardedCollections right after collections.
//
// collections counts each sharded collection once, also when it doesn't
// exist yet, so the shim reports one more collection for every configured
// sharded collection that the reference doesn't hold.

// fsUsedTolerance is the relative tolerance for fsUsedSize, which changes
// whenever any process writes to the disk.
const fsUsedTolerance = 1e-3

// dbStatsCounts are the dbStats fields that aren't sizes, so they aren't
// scaled.
var dbStatsCounts = map[string]bool{"collections": true, "views": true, "objects": true, "indexes": true}

// dbStatsEqual are the fields that must equal the reference's.
var dbStatsEqual = map[string]bool{"views": true, "objects": true, "dataSize": true, "avgObjSize": true,
	"scaleFactor": true, "ok": true}

// dbStatsStep runs dbStats with cmd on database db through the shim (and on
// the reference's database ref) and checks the result (see above). scale is
// the scale the command asks for. sharded is the number of sharded
// collections configured in db.
func (h *harness) dbStatsStep(name string, db, ref *mongo.Database, cmd bson.D, scale int64, sharded int, opts ...stepOpt) {
	h.t.Helper()
	o := parseOpts(opts)
	if o.code != 0 {
		shim, r := replyOf(db.RunCommand(bg, cmd)), replyOf(ref.RunCommand(bg, cmd))
		h.checkOutcome(name, "shim", shim, o)
		h.checkOutcome(name, "reference", r, o)
		if s, r := h.normalizeReply(shim.doc), h.normalizeReply(r.doc); s != r {
			h.t.Errorf("%s: replies differ\n  shim:      %s\n  reference: %s", name, s, r)
		}
		return
	}
	// The clusters are read before and after the shim, until the sizes
	// don't change in between.
	unscaled := slices.DeleteFunc(slices.Clone(cmd), func(f bson.E) bool { return f.Key == "scale" })
	for attempt := 1; ; attempt++ {
		before := h.clusterStats(db.Name(), unscaled)
		shim, r := replyOf(db.RunCommand(bg, cmd)), replyOf(ref.RunCommand(bg, cmd))
		after := h.clusterStats(db.Name(), unscaled)
		h.checkOutcome(name, "shim", shim, o)
		h.checkOutcome(name, "reference", r, o)
		if shim.err != nil || r.err != nil {
			return
		}
		if stableStats(before, after) || attempt == 10 {
			h.checkDBStats(name, dbStatsSides{shim: shim.doc, ref: r.doc, clusters: after, shimDB: db.Name(),
				refDB: ref.Name(), scale: scale, sharded: sharded, missing: h.missingSharded(ref, sharded)})
			h.compareState(name, o)
			return
		}
	}
}

// clusterStats runs cmd on database db on every cluster directly.
func (h *harness) clusterStats(db string, cmd bson.D) []bson.Raw {
	h.t.Helper()
	var out []bson.Raw
	for i, s := range h.shards {
		raw, err := s.Client().Database(db).RunCommand(bg, cmd).Raw()
		if err != nil {
			h.t.Fatalf("dbStats on cluster %d: %v", i+1, err)
		}
		out = append(out, raw)
	}
	return out
}

// stableStats reports whether two readings of the clusters' dbStats agree,
// apart from server times and fsUsedSize.
func stableStats(a, b []bson.Raw) bool {
	key := func(docs []bson.Raw) string {
		var parts []string
		for _, doc := range docs {
			elems, _ := doc.Elements()
			for _, e := range elems {
				if !serverFields[e.Key()] && e.Key() != "fsUsedSize" {
					parts = append(parts, e.String())
				}
			}
		}
		return strings.Join(parts, ",")
	}
	return key(a) == key(b)
}

// missingSharded returns how many of the harness's sharded collections
// don't exist in the reference database ref, or 0 if the database has no
// sharded collections.
func (h *harness) missingSharded(ref *mongo.Database, sharded int) int {
	h.t.Helper()
	if sharded == 0 {
		return 0
	}
	var names bson.A
	for coll := range shardKeys {
		names = append(names, coll)
	}
	existing, err := ref.ListCollectionNames(bg, d{e("name", d{e("$in", names)}), e("type", "collection")})
	if documentDB && err != nil { // DocumentDB doesn't filter on type; views of these names aren't used
		existing, err = ref.ListCollectionNames(bg, d{e("name", d{e("$in", names)})})
	}
	if err != nil {
		h.t.Fatal(err)
	}
	return len(shardKeys) - len(existing)
}

// dbStatsSides holds what checkDBStats compares.
type dbStatsSides struct {
	shim, ref     bson.Raw
	clusters      []bson.Raw // each cluster's own unscaled dbStats
	shimDB, refDB string     // the database names
	scale         int64
	sharded       int // sharded collections configured in the database
	missing       int // of those, how many the reference doesn't hold
}

func (h *harness) checkDBStats(name string, s dbStatsSides) {
	h.t.Helper()
	fail := func(format string, args ...any) { h.t.Errorf(name+": dbStats: "+format, args...) }
	refElems, err := s.ref.Elements()
	if err != nil {
		h.t.Fatal(err)
	}
	var want []string // the reference's fields, with shardedCollections
	for _, f := range refElems {
		if serverFields[f.Key()] {
			continue
		}
		want = append(want, f.Key())
		if f.Key() == "collections" {
			want = append(want, "shardedCollections")
		}
	}
	shimElems, err := s.shim.Elements()
	if err != nil {
		h.t.Fatal(err)
	}
	var got []string
	for _, f := range shimElems {
		got = append(got, f.Key())
	}
	if !slices.Equal(got, want) {
		fail("the shim returned the fields %v, want the reference's with shardedCollections: %v\n  shim:      %s\n  reference: %s",
			got, want, ext(s.shim), ext(s.ref))
	}

	for _, f := range refElems {
		k, rv := f.Key(), f.Value()
		sv, ok := s.shim.Lookup(k), slices.Contains(got, k)
		if serverFields[k] || !ok {
			continue
		}
		if sv.Type != rv.Type {
			fail("%s has type %s through the shim and %s on the reference", k, sv.Type, rv.Type)
			continue
		}
		switch {
		case k == "db":
			if sv.StringValue() != s.shimDB || rv.StringValue() != s.refDB {
				fail("db is %q through the shim and %q on the reference", sv.StringValue(), rv.StringValue())
			}
		case k == "collections":
			if n, r := numberOf(sv), numberOf(rv); n != r+float64(s.missing) {
				fail("collections is %v through the shim and %v on the reference, which lacks %d sharded collections",
					n, r, s.missing)
			}
			sc := s.shim.Lookup("shardedCollections")
			if sc.Type != sv.Type || numberOf(sc) != float64(s.sharded) {
				fail("shardedCollections is %s, want %d of the type of collections (%s)", sc, s.sharded, sv.Type)
			}
		case dbStatsEqual[k]:
			if !sv.Equal(rv) {
				fail("%s is %s through the shim and %s on the reference", k, sv, rv)
			}
		default:
			sum := 0.0
			for _, c := range s.clusters {
				sum += numberOf(c.Lookup(k))
			}
			if !dbStatsCounts[k] {
				sum /= float64(s.scale)
			}
			n := numberOf(sv)
			if k == "fsUsedSize" && math.Abs(n-sum) <= fsUsedTolerance*sum {
				continue
			}
			if n != sum {
				fail("%s is %v through the shim, want the sum over the clusters %v", k, n, sum)
			}
		}
	}
}

// numberOf returns a numeric value as a float64.
func numberOf(v bson.RawValue) float64 {
	if f, ok := v.AsFloat64OK(); ok {
		return f
	}
	n, _ := v.AsInt64OK()
	return float64(n)
}

func TestDBStats(t *testing.T) {
	h := newHarness(t)
	sharded := len(shardKeys)
	step := func(name string, cmd bson.D, scale int64, opts ...stepOpt) {
		t.Helper()
		h.dbStatsStep(name, h.shim, h.ref, cmd, scale, sharded, opts...)
	}
	stats := d{e("dbStats", 1)}
	with := func(fields ...bson.E) bson.D { return append(slices.Clone(stats), fields...) }

	// No collection exists yet: every value is 0, but the configured
	// sharded collections count.
	step("empty database", stats, 1)
	step("empty database, scaled", with(e("scale", 1024), e("freeStorage", 1)), 1024)

	// Sharded collections with documents on every cluster, an index on
	// every cluster, unsharded collections and a view on cluster 1.
	var users, byID bson.A
	for c := range numShards {
		for i, k := range keysOn(t, c, 30, 1) {
			users = append(users, d{e("_id", k), e("userId", k), e("pad", strings.Repeat("x", i*7))})
		}
	}
	for i := range 50 {
		byID = append(byID, d{e("_id", i), e("v", i)})
	}
	h.insert(usersColl, users...)
	h.insert(byIDColl, byID...)
	h.insert(plainColl, d{e("_id", 1), e("v", "a")}, d{e("_id", 2), e("v", "bb")})
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("userId", 1)}})
	for _, db := range []*mongo.Database{h.ref, h.shards[0]} {
		if err := db.CreateView(bg, "plainview", plainColl, mongo.Pipeline{}); err != nil {
			t.Fatal(err)
		}
	}
	step("data", stats, 1)
	// The validated collection is configured as sharded but doesn't exist.
	if h.missingSharded(h.ref, sharded) != 1 {
		t.Fatal("the reference should lack exactly the validated collection")
	}

	for _, c := range []struct {
		name  string
		cmd   bson.D
		scale int64
		opts  []stepOpt
	}{
		{"dbstats", d{e("dbstats", 1)}, 1, nil},
		{"dbStats: 0", d{e("dbStats", 0)}, 1, nil},
		{"scale 1", with(e("scale", 1)), 1, nil},
		{"scale 1024", with(e("scale", 1024)), 1024, nil},
		{"scale int64", with(e("scale", int64(1000))), 1000, nil},
		{"scale double", with(e("scale", 1024.0)), 1024, nil},
		{"scale 3", with(e("scale", 3)), 3, nil},
		{"fractional scale", with(e("scale", 7.9)), 7, nil},
		{"huge scale", with(e("scale", int64(1)<<40)), 1 << 40, nil},
		{"scale beyond int64", with(e("scale", 1e300)), math.MaxInt64, nil},
		{"decimal scale", with(e("scale", decimal(t, "1024"))), 1024, nil},
		{"freeStorage", with(e("freeStorage", 1)), 1, nil},
		{"freeStorage true and scale", with(e("freeStorage", true), e("scale", 1024)), 1024, nil},
		{"freeStorage 0", with(e("freeStorage", 0)), 1, nil},
		{"comment", with(e("comment", "stats")), 1, nil},
		{"maxTimeMS", with(e("maxTimeMS", 60000)), 1, nil},
		{"null scale", with(e("scale", nil)), 1, []stepOpt{onDocumentDB(wantError(2))}},

		{"scale 0", with(e("scale", 0)), 0, []stepOpt{wantError(2)}},
		{"negative scale", with(e("scale", -1024)), 0, []stepOpt{wantError(2)}},
		{"scale below 1", with(e("scale", 0.5)), 0, []stepOpt{wantError(2)}},
		{"NaN scale", with(e("scale", math.NaN())), 0, []stepOpt{wantError(2)}},
		{"negative decimal scale", with(e("scale", decimal(t, "-5"))), 0, []stepOpt{wantError(2)}},
		{"string scale", with(e("scale", "1024")), 0, []stepOpt{wantError(14), onDocumentDB(wantError(2))}},
		// DocumentDB ignores unknown fields and doesn't check freeStorage.
		{"unknown field", with(e("bogus", 1)), 1, []stepOpt{wantError(40415), onDocumentDB()}},
		{"string freeStorage", with(e("freeStorage", "yes")), 1, []stepOpt{wantError(14), onDocumentDB()}},
	} {
		step(c.name, c.cmd, c.scale, c.opts...)
	}
	// DocumentDB accepts duplicated fields and uses the last one; test/e2e
	// checks that the shim rejects them in front of DocumentDB too.
	if !documentDB {
		dup := wantError(codeIDLDuplicateField)
		step("duplicate scale", with(e("scale", 1), e("scale", 1024)), 0, dup)
		step("duplicate freeStorage", d{e("dbstats", 1), e("freeStorage", 1), e("freeStorage", 0)}, 0, dup)
	}

	// Once the configured collection exists on the reference and on some
	// clusters, collections are equal.
	h.createCollection(validatedColl, nil)
	k := keysOn(t, 2, 1, 1)[0]
	h.insert(validatedColl, d{e("_id", 1), e("userId", k)})
	if h.missingSharded(h.ref, sharded) != 0 {
		t.Fatal("the reference should hold every sharded collection")
	}
	step("every sharded collection exists", stats, 1)
	step("every sharded collection exists, scaled", with(e("scale", 1024), e("freeStorage", 1)), 1024)

	// Removing documents and collections.
	h.command("delete", d{e("delete", byIDColl), e("deletes", bson.A{d{e("q", d{e("_id", 7)}), e("limit", 1)}})})
	h.command("delete unsharded", d{e("delete", plainColl), e("deletes", bson.A{d{e("q", d{}), e("limit", 0)}})})
	step("after deletes", stats, 1)
	for _, db := range append([]*mongo.Database{h.ref}, h.shards...) {
		if err := db.Collection(byIDColl).Drop(bg); err != nil {
			t.Fatal(err)
		}
	}
	step("after a drop", stats, 1)
}

// TestDBStatsUnshardedDatabase compares dbStats in a database without
// sharded collections, which lives on cluster 1: collections is equal.
func TestDBStatsUnshardedDatabase(t *testing.T) {
	h := newHarness(t)
	db := h.shim.Client().Database(h.db + "_u")
	ref := h.ref.Client().Database(h.ref.Name() + "_u")
	t.Cleanup(func() {
		ref.Drop(bg)
		for _, s := range h.shards {
			s.Client().Database(db.Name()).Drop(bg)
		}
	})
	h.dbStatsStep("nonexistent", db, ref, d{e("dbStats", 1)}, 1, 0)
	for _, side := range []*mongo.Database{db, ref} {
		if _, err := side.Collection("a").InsertMany(bg, []any{d{e("_id", 1)}, d{e("_id", 2), e("s", "x")}}); err != nil {
			t.Fatal(err)
		}
		if _, err := side.Collection("b").InsertOne(bg, d{e("_id", 1)}); err != nil {
			t.Fatal(err)
		}
	}
	h.dbStatsStep("unsharded", db, ref, d{e("dbStats", 1)}, 1, 0)
	h.dbStatsStep("unsharded, scaled", db, ref, d{e("dbStats", 1), e("scale", 1024), e("freeStorage", 1)}, 1024, 0)
	if err := ref.CreateView(bg, "v", "a", mongo.Pipeline{}); err != nil {
		t.Fatal(err)
	}
	if err := h.shards[0].Client().Database(db.Name()).CreateView(bg, "v", "a", mongo.Pipeline{},
		options.CreateView()); err != nil {
		t.Fatal(err)
	}
	h.dbStatsStep("with a view", db, ref, d{e("dbstats", 1)}, 1, 0)
}

func decimal(t *testing.T, s string) bson.Decimal128 {
	t.Helper()
	v, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// TestHarnessDetectsDBStatsDifferences feeds checkDBStats replies that
// differ from consistent ones in each way it must report.
func TestHarnessDetectsDBStatsDifferences(t *testing.T) {
	h := newHarness(t)
	raw := func(doc bson.D) bson.Raw {
		b, err := bson.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	cluster := func(colls int64, storage float64) bson.Raw {
		return raw(d{e("db", h.db), e("collections", colls), e("objects", int64(2)), e("dataSize", 64.0),
			e("storageSize", storage), e("indexes", int64(1)), e("fsUsedSize", 1e6), e("ok", 1.0),
			e("operationTime", bson.Timestamp{T: 1})})
	}
	reference := d{e("db", "ref"), e("collections", int64(2)), e("objects", int64(6)), e("dataSize", 192.0),
		e("storageSize", 8192.0), e("indexes", int64(1)), e("fsUsedSize", 9.0), e("ok", 1.0), e("$clusterTime", d{})}
	// 1 unsharded collection and a sharded one on 2 clusters, of 3
	// configured; the reference lacks 2 of them.
	shim := d{e("db", h.db), e("collections", int64(1+3)), e("shardedCollections", int64(3)), e("objects", int64(6)),
		e("dataSize", 192.0), e("storageSize", 1.5), e("indexes", int64(3)), e("fsUsedSize", 3e6/1024+1), e("ok", 1.0)}
	sides := func(shim, ref bson.D) dbStatsSides {
		return dbStatsSides{shim: raw(shim), ref: raw(ref), clusters: []bson.Raw{cluster(2, 512), cluster(1, 512), cluster(0, 512)},
			shimDB: h.db, refDB: "ref", scale: 1024, sharded: 3, missing: 2}
	}
	set := func(doc bson.D, k string, v any) bson.D {
		doc = slices.Clone(doc)
		for i := range doc {
			if doc[i].Key == k {
				doc[i].Value = v
			}
		}
		return doc
	}

	rec := &recorder{T: t}
	h.t = rec
	h.checkDBStats("consistent", sides(shim, reference))
	h.t = t
	if len(rec.errs) != 0 {
		t.Fatalf("consistent replies reported %q", rec.errs)
	}
	for _, c := range []struct {
		want      string
		shim, ref bson.D
	}{
		{"objects is", set(shim, "objects", int64(5)), reference},
		{"dataSize is", shim, set(reference, "dataSize", 191.0)},
		{"has type 32-bit integer through the shim and 64-bit integer", set(shim, "objects", int32(6)), reference},
		{"collections is 4 through the shim and 3", shim, set(reference, "collections", int64(3))},
		{"shardedCollections is", set(shim, "shardedCollections", int64(2)), reference},
		{"of the type of collections", set(shim, "shardedCollections", int32(3)), reference},
		{"storageSize is 2 through the shim, want the sum over the clusters 1.5", set(shim, "storageSize", 2.0), reference},
		{"indexes is 1 through the shim, want the sum over the clusters 3", set(shim, "indexes", int64(1)), reference},
		{"fsUsedSize is", set(shim, "fsUsedSize", 3e6/1024*1.01), reference},
		{`db is "x"`, set(shim, "db", "x"), reference},
		{"the shim returned the fields", append(slices.Clone(shim), e("extra", 1)), reference},
		{"the shim returned the fields", append(slices.Clone(shim[:2]), shim[3:]...), reference},       // no shardedCollections
		{"the shim returned the fields", append(d{shim[0], shim[2], shim[1]}, shim[3:]...), reference}, // order
		{"the shim returned the fields", append(slices.Clone(shim[:1]), shim[3:]...), reference},       // no collections
	} {
		mustCatch(t, h, c.want, func() { h.checkDBStats("check", sides(c.shim, c.ref)) })
	}
}
