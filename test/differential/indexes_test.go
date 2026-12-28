package differential

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil/statscheck"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// When the same indexes exist on every cluster, the rolled-up listIndexes
// of a sharded collection must be the reference's listIndexes, apart from
// the fields the shim adds (shards and inconsistentIndexes) and
// DocumentDB's waitedMS, which has no roll-up rule; the database name in
// namespaces is masked. $indexStats counters are per server, so only the
// fields that describe the index must equal the reference's (name, key,
// spec, and the field names and types); the rest must be rolled up from the
// clusters' documents in the reply (see statscheck.CheckIndexStats).

// differentialIndexes are the index kinds of issue #18.
var differentialIndexes = []mongo.IndexModel{
	{Keys: d{e("userId", 1)}},
	{Keys: d{e("userId", 1), e("ts", -1)}, Options: options.Index().SetName("user_ts")},
	{Keys: d{e("email", 1)}, Options: options.Index().SetUnique(true).SetSparse(true)},
	{Keys: d{e("status", 1)}, Options: options.Index().SetPartialFilterExpression(d{e("status", d{e("$exists", true)})})},
	{Keys: d{e("ts", 1)}, Options: options.Index().SetExpireAfterSeconds(3600)},
	{Keys: d{e("bio", "text")}},
	{Keys: d{e("h", 1)}, Options: options.Index().SetHidden(true)},
}

// ttlSafeDate (2100-01-01) is the base of the seeded ts values. ts has a
// TTL index, and every server's TTL monitor deletes expired documents in
// its own background pass, so documents dated in the past would vanish at
// different times on the clusters and the reference. A fixed date keeps the
// documents identical on both and the results deterministic.
const ttlSafeDate = 4102444800000

// seedIndexes inserts users on every cluster and creates every index kind
// on the reference and every cluster.
func (h *harness) seedIndexes(t *testing.T) {
	var users bson.A
	for c := range numShards {
		for i, k := range keysOn(t, c, 3, 1) {
			users = append(users, d{e("_id", k), e("userId", k), e("email", fmt.Sprintf("u%d", k)), e("status", "a"),
				e("ts", bson.DateTime(ttlSafeDate+k)), e("bio", fmt.Sprintf("bio %d", i)), e("h", i)})
		}
	}
	h.insert(usersColl, users...)
	for _, m := range differentialIndexes {
		h.createIndex(usersColl, m)
	}
}

// masked renders v as canonical extended JSON with both databases' names
// replaced, so that namespaces compare equal when the reference uses
// another database name.
func (h *harness) masked(v any) string {
	return strings.ReplaceAll(strings.ReplaceAll(ext(v), h.ref.Name()+".", "<db>."), h.db+".", "<db>.")
}

// listIndexesStep runs cmd on both deployments and compares the shim's
// reply, without shards and inconsistentIndexes, with the reference's,
// whose first batch must be complete; the clusters must have the same
// indexes, so the shim's breakdown must show none inconsistent.
func (h *harness) listIndexesStep(name string, cmd bson.D) {
	h.t.Helper()
	shim := replyOf(h.shim.RunCommand(bg, cmd))
	ref := replyOf(h.ref.RunCommand(bg, cmd))
	h.checkOutcome(name, "shim", shim, stepOpts{})
	h.checkOutcome(name, "reference", ref, stepOpts{})
	if shim.err != nil || ref.err != nil {
		return
	}
	if id := ref.doc.Lookup("cursor", "id").Int64(); id != 0 {
		h.t.Fatalf("%s: the reference returned an open cursor", name)
	}
	var names []string
	for i := range h.shards {
		names = append(names, fmt.Sprintf("cluster%d", i+1))
	}
	for _, p := range statscheck.CheckListIndexes(shim.doc, names) {
		h.t.Errorf("%s: %s", name, p)
	}
	if v := shim.doc.Lookup("inconsistentIndexes"); len(v.Array()) != 5 {
		h.t.Errorf("%s: inconsistentIndexes %v", name, v)
	}
	h.compareListIndexes(name, shim.doc, ref.doc)
}

// compareListIndexes compares the shim's listIndexes reply with the
// reference's (see listIndexesStep).
func (h *harness) compareListIndexes(name string, shim, ref bson.Raw) {
	h.t.Helper()
	strip := func(doc bson.Raw, drop ...string) bson.D {
		elems, _ := doc.Elements()
		var out bson.D
		for _, f := range elems {
			if !serverFields[f.Key()] && !slices.Contains(drop, f.Key()) {
				out = append(out, bson.E{Key: f.Key(), Value: f.Value()})
			}
		}
		slices.SortFunc(out, func(a, b bson.E) int { return cmp.Compare(a.Key, b.Key) })
		return out
	}
	if s, r := h.masked(strip(shim, "shards", "inconsistentIndexes")), h.masked(strip(ref, "waitedMS")); s != r {
		h.t.Errorf("%s: replies differ\n  shim:      %s\n  reference: %s", name, s, r)
	}
}

func TestListIndexes(t *testing.T) {
	h := newHarness(t)
	h.seedIndexes(t)
	list := d{e("listIndexes", usersColl)}
	h.listIndexesStep("listIndexes", list)
	h.listIndexesStep("options", d{e("listIndexes", usersColl), e("comment", "c"), e("maxTimeMS", 10000), e("cursor", d{})})
	h.listIndexesStep("includeIndexBuildInfo", d{e("listIndexes", usersColl), e("includeIndexBuildInfo", true)})
	h.listIndexesStep("includeBuildUUIDs", d{e("listIndexes", usersColl), e("includeBuildUUIDs", true)})

	// Any batch size: the shim returns every index in the first batch,
	// which equals the reference's complete first batch. (Iterating the
	// reference's cursor wouldn't do: MongoDB returns the specifications
	// with their fields in another order after the first batch.)
	full := replyOf(h.ref.RunCommand(bg, list))
	refVals, _ := full.doc.Lookup("cursor", "firstBatch").Array().Values()
	var refDocs []string
	for _, v := range refVals {
		refDocs = append(refDocs, h.masked(v.Document()))
	}
	for _, bs := range []any{int32(0), int32(2), 2.5, int64(3), decimal(t, "1"), int32(2147483647), 1e20} {
		cmd := d{e("listIndexes", usersColl), e("cursor", d{e("batchSize", bs)})}
		name := fmt.Sprintf("batchSize %v", bs)
		shim := replyOf(h.shim.RunCommand(bg, cmd))
		h.checkOutcome(name, "shim", shim, stepOpts{})
		if shim.err != nil {
			continue
		}
		var shimDocs []string
		vals, _ := shim.doc.Lookup("cursor", "firstBatch").Array().Values()
		for _, v := range vals {
			shimDocs = append(shimDocs, h.masked(v.Document()))
		}
		h.compareWith(name, "reference", shimDocs, refDocs, true)
		if id := shim.doc.Lookup("cursor", "id").Int64(); id != 0 {
			t.Errorf("%s: id %d", name, id)
		}
	}

	// The driver's helpers.
	shimSpecs, sErr := h.shim.Collection(usersColl).Indexes().ListSpecifications(bg)
	refSpecs, rErr := h.ref.Collection(usersColl).Indexes().ListSpecifications(bg)
	if sErr != nil || rErr != nil {
		t.Fatalf("ListSpecifications: %v %v", sErr, rErr)
	}
	if s, r := describeSpecs(shimSpecs), describeSpecs(refSpecs); len(shimSpecs) != 8 || s != r {
		t.Errorf("ListSpecifications:\n  shim:      %s\n  reference: %s", s, r)
	}
	h.driver("Indexes().List()", func(db *mongo.Database) (any, error) {
		cur, err := db.Collection(usersColl).Indexes().List(bg)
		if err != nil {
			return nil, err
		}
		var docs []bson.Raw
		err = cur.All(bg, &docs)
		var masked []string
		for _, doc := range docs {
			masked = append(masked, h.masked(doc))
		}
		return masked, err
	})
	h.compareState("listIndexes", stepOpts{})
}

func TestListIndexesErrors(t *testing.T) {
	h := newHarness(t)
	h.seedIndexes(t)
	h.insert(plainColl, d{e("_id", 1)})
	// Errors that both servers report: cluster 1's error.
	h.collStatsError("negative batchSize", d{e("listIndexes", usersColl), e("cursor", d{e("batchSize", -1)})}, 2)
	h.collStatsError("string batchSize", d{e("listIndexes", usersColl), e("cursor", d{e("batchSize", "x")})}, 14)
	h.collStatsError("cursor not a document", d{e("listIndexes", usersColl), e("cursor", 5)}, 14)
	if !documentDB { // DocumentDB accepts unknown and duplicated fields
		h.collStatsError("unknown field", d{e("listIndexes", usersColl), e("bogus", 1)}, 40415)
		h.collStatsError("unknown cursor field", d{e("listIndexes", usersColl), e("cursor", d{e("bogus", 1)})}, 40415)
		h.collStatsError("duplicate cursor", d{e("listIndexes", usersColl), e("cursor", d{}), e("cursor", d{})}, codeIDLDuplicateField)
		h.collStatsError("duplicate batchSize", d{e("listIndexes", usersColl), e("cursor", d{e("batchSize", 1), e("batchSize", 1)})},
			codeIDLDuplicateField)
		h.collStatsError("includeIndexBuildInfo string", d{e("listIndexes", usersColl), e("includeIndexBuildInfo", "x")}, 14)
		// A sharded collection that exists nowhere: what one server returns.
		h.collStatsError("missing", d{e("listIndexes", validatedColl)}, 26)
	} else {
		h.sameReply("missing", d{e("listIndexes", validatedColl)}, 0)
	}
	for _, db := range []*mongo.Database{h.ref, h.shards[0]} {
		if err := db.CreateView(bg, "aview", usersColl, mongo.Pipeline{}); err != nil {
			t.Fatal(err)
		}
	}
	h.collStatsError("view", d{e("listIndexes", "aview")}, 166)
}

// TestListIndexesUnsharded compares listIndexes on unsharded collections,
// which run on cluster 1, with the reference.
func TestListIndexesUnsharded(t *testing.T) {
	h := newHarness(t)
	h.insert(plainColl, d{e("_id", 1), e("v", "a")})
	h.createIndex(plainColl, mongo.IndexModel{Keys: d{e("v", 1)}, Options: options.Index().SetUnique(true)})
	for _, cmd := range []bson.D{
		{e("listIndexes", plainColl)},
		{e("listIndexes", plainColl), e("cursor", d{e("batchSize", 2)})},
		{e("listIndexes", plainColl), e("includeIndexBuildInfo", true)},
	} {
		h.sameReply(fmt.Sprint(cmd), cmd, 0)
	}
	h.sameReply("missing", d{e("listIndexes", "nosuch")}, onDocumentDBCode(26, 0))
	h.sameReply("not a string", d{e("listIndexes", 1)}, onDocumentDBCode(14, 0))
}

// onDocumentDBCode returns code, or onDocDB when the deployments are
// DocumentDB (0: no error).
func onDocumentDBCode(code, onDocDB int32) int32 {
	if documentDB {
		return onDocDB
	}
	return code
}

// indexStatsDocs runs $indexStats on coll through db and returns the
// documents, in order.
func indexStatsDocs(t *testing.T, db *mongo.Database, coll string) []bson.Raw {
	t.Helper()
	docs, err := allOf(db, d{e("aggregate", coll), e("pipeline", bson.A{d{e("$indexStats", d{})}}), e("cursor", d{})})
	if err != nil {
		t.Fatal(err)
	}
	return docs
}

// compareIndexStats compares the shim's $indexStats documents with the
// reference's: the same index names (in any order: neither server returns
// them in a defined order), and for each index the same name, key and
// spec, and the same field names and types, apart from shards.
func (h *harness) compareIndexStats(name string, shim, ref []bson.Raw) {
	h.t.Helper()
	names := func(docs []bson.Raw) []string {
		var out []string
		for _, d := range docs {
			out = append(out, d.Lookup("name").StringValue())
		}
		slices.Sort(out)
		return out
	}
	if s, r := names(shim), names(ref); !slices.Equal(s, r) {
		h.t.Errorf("%s: indexes %v through the shim, %v on the reference", name, s, r)
		return
	}
	byName := map[string]bson.Raw{}
	for _, d := range ref {
		byName[d.Lookup("name").StringValue()] = d
	}
	for _, s := range shim {
		n := s.Lookup("name").StringValue()
		r := byName[n]
		for _, k := range []string{"key", "spec"} {
			if sv, rv := s.Lookup(k), r.Lookup(k); h.masked(sv) != h.masked(rv) {
				h.t.Errorf("%s: %s: %s is %v through the shim and %v on the reference", name, n, k, sv, rv)
			}
		}
		elems, _ := s.Elements()
		var rolled bson.D
		for _, f := range elems {
			if f.Key() != "shards" {
				rolled = append(rolled, bson.E{Key: f.Key(), Value: f.Value()})
			}
		}
		if sh, rh := shape(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: rawOf(rolled)}),
			shape(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: r}); sh != rh {
			h.t.Errorf("%s: %s has the fields %s through the shim and %s on the reference", name, n, sh, rh)
		}
	}
}

func rawOf(doc bson.D) bson.Raw {
	b, err := bson.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return b
}

func TestIndexStats(t *testing.T) {
	h := newHarness(t)
	h.seedIndexes(t)
	// Point lookups move the counters.
	for c := range numShards {
		h.command(fmt.Sprintf("lookup on cluster %d", c+1), d{e("find", usersColl), e("filter", d{e("userId", keysOn(t, c, 1, 1)[0])})})
	}
	var names []string
	for i := range h.shards {
		names = append(names, fmt.Sprintf("cluster%d", i+1))
	}
	for _, bs := range []any{nil, int32(1), 0.5} {
		cmd := d{e("aggregate", usersColl), e("pipeline", bson.A{d{e("$indexStats", d{})}}), e("cursor", d{})}
		if bs != nil {
			cmd[2] = e("cursor", d{e("batchSize", bs)})
		}
		r := replyOf(h.shim.RunCommand(bg, cmd))
		h.checkOutcome(fmt.Sprint("$indexStats, batchSize ", bs), "shim", r, stepOpts{})
		if r.err != nil {
			continue
		}
		if id := r.doc.Lookup("cursor", "id").Int64(); id != 0 {
			t.Errorf("batchSize %v: open cursor", bs)
		}
		vals, _ := r.doc.Lookup("cursor", "firstBatch").Array().Values()
		var docs []bson.Raw
		for _, v := range vals {
			docs = append(docs, v.Document())
		}
		h.compareIndexStats(fmt.Sprint("$indexStats, batchSize ", bs), docs, indexStatsDocs(t, h.ref, usersColl))
		for _, p := range statscheck.CheckIndexStats(docs, names, "shardshim") {
			t.Errorf("batchSize %v: %s", bs, p)
		}
	}
	// Unsharded and missing collections: as on the reference.
	h.insert(plainColl, d{e("_id", 1)})
	h.createIndex(plainColl, mongo.IndexModel{Keys: d{e("x", 1)}})
	h.compareIndexStats("plain", indexStatsDocs(t, h.shim, plainColl), indexStatsDocs(t, h.ref, plainColl))
	h.command("$indexStats on nosuch", d{e("aggregate", "nosuch"), e("pipeline", bson.A{d{e("$indexStats", d{})}}), e("cursor", d{})},
		wantDocs(0))
	// A sharded collection that exists nowhere.
	if s, r := indexStatsDocs(t, h.shim, validatedColl), indexStatsDocs(t, h.ref, validatedColl); len(s) != 0 || len(r) != 0 {
		t.Errorf("$indexStats on a missing collection: %v, the reference %v", s, r)
	}
	// Errors from cluster 1.
	h.sameReply("$indexStats spec", d{e("aggregate", usersColl), e("pipeline", bson.A{d{e("$indexStats", d{e("x", 1)})}}),
		e("cursor", d{})}, onDocumentDBCode(28803, 37))
	h.sameReply("negative batchSize", d{e("aggregate", usersColl), e("pipeline", bson.A{d{e("$indexStats", d{})}}),
		e("cursor", d{e("batchSize", -1)})}, 2)
	// A view of an unsharded collection, on cluster 1: its source's
	// statistics.
	for _, db := range []*mongo.Database{h.ref, h.shards[0]} {
		if err := db.CreateView(bg, "pview", plainColl, mongo.Pipeline{}); err != nil {
			t.Fatal(err)
		}
	}
	h.compareIndexStats("view", indexStatsDocs(t, h.shim, "pview"), indexStatsDocs(t, h.ref, "pview"))
}

// describeSpecs renders the driver's index specifications, but for the
// namespace, which the driver sets to the client's database.
func describeSpecs(specs []mongo.IndexSpecification) string {
	opt := func(v any) string {
		switch x := v.(type) {
		case *int32:
			if x != nil {
				return fmt.Sprint(*x)
			}
		case *bool:
			if x != nil {
				return fmt.Sprint(*x)
			}
		}
		return "-"
	}
	var parts []string
	for _, s := range specs {
		parts = append(parts, fmt.Sprintf("{%s %s v%d ttl=%s sparse=%s unique=%s clustered=%s}", s.Name, ext(s.KeysDocument),
			s.Version, opt(s.ExpireAfterSeconds), opt(s.Sparse), opt(s.Unique), opt(s.Clustered)))
	}
	return strings.Join(parts, " ")
}

// sameReply runs cmd on both deployments, which must reply alike, apart
// from the database names; code is the expected error, or 0.
func (h *harness) sameReply(name string, cmd bson.D, code int32) {
	h.t.Helper()
	h.collStatsError(name, cmd, code)
}

// TestHarnessDetectsIndexDifferences feeds compareIndexStats and
// compareListIndexes results that differ from the reference's.
func TestHarnessDetectsIndexDifferences(t *testing.T) {
	h := newHarness(t)
	doc := func(fields ...bson.E) bson.Raw { return rawOf(bson.D(fields)) }
	key := e("key", d{e("a", int32(1))})
	ref := []bson.Raw{doc(e("name", "a"), key, e("host", "r"), e("accesses", d{e("ops", int64(1))})),
		doc(e("name", "_id_"), e("key", d{e("_id", int32(1))}), e("host", "r"))}
	shim := []bson.Raw{doc(e("name", "a"), key, e("host", "s"), e("accesses", d{e("ops", int64(4))}), e("shards", d{})),
		doc(e("name", "_id_"), e("key", d{e("_id", int32(1))}), e("host", "s"), e("shards", d{}))}
	rec := &recorder{T: t}
	h.t = rec
	h.compareIndexStats("consistent", shim, ref)
	h.compareIndexStats("consistent, other order", []bson.Raw{shim[1], shim[0]}, ref)
	h.t = t
	if len(rec.errs) != 0 {
		t.Fatalf("consistent statistics reported %q", rec.errs)
	}
	for _, c := range []struct {
		want string
		shim []bson.Raw
	}{
		{"indexes [a] through the shim", shim[:1]},
		{"key is", []bson.Raw{doc(e("name", "a"), e("key", d{e("a", 1.0)}), e("host", "s"), e("accesses", d{e("ops", int64(4))})), shim[1]}},
		{"has the fields", []bson.Raw{doc(e("name", "a"), key, e("host", "s"), e("accesses", d{e("ops", int32(4))})), shim[1]}},
		{"has the fields", []bson.Raw{doc(e("name", "a"), key, e("host", "s")), shim[1]}},
		{"has the fields", []bson.Raw{doc(e("name", "a"), key, e("host", "s"), e("accesses", d{e("ops", int64(4))}), e("x", 1)), shim[1]}},
		{"spec is", []bson.Raw{doc(e("name", "a"), key, e("host", "s"), e("accesses", d{e("ops", int64(4))}), e("spec", d{})), shim[1]}},
	} {
		mustCatch(t, h, c.want, func() { h.compareIndexStats("check", c.shim, ref) })
	}
	list := func(ns string, specs ...bson.D) bson.Raw {
		batch := bson.A{}
		for _, s := range specs {
			batch = append(batch, s)
		}
		return rawOf(d{e("cursor", d{e("id", int64(0)), e("ns", ns), e("firstBatch", batch)}), e("ok", 1.0)})
	}
	spec := d{e("v", int32(2)), e("key", d{e("a", int32(1))}), e("name", "a_1")}
	refList := list(h.ref.Name()+".users", spec)
	shimList := func(specs ...bson.D) bson.Raw {
		r := list(h.db+".users", specs...)
		var x bson.D
		bson.Unmarshal(r, &x)
		x = append(x[:1], e("shards", d{}), e("inconsistentIndexes", bson.A{}), x[1])
		return rawOf(x)
	}
	rec = &recorder{T: t}
	h.t = rec
	h.compareListIndexes("consistent", shimList(spec), refList)
	h.t = t
	if len(rec.errs) != 0 {
		t.Fatalf("consistent lists reported %q", rec.errs)
	}
	mustCatch(t, h, "replies differ", func() { h.compareListIndexes("check", shimList(spec, spec), refList) })
	mustCatch(t, h, "replies differ", func() {
		h.compareListIndexes("check", shimList(d{e("v", int32(2)), e("name", "a_1"), e("key", d{e("a", int32(1))})}), refList)
	})
	mustCatch(t, h, "replies differ", func() {
		var x bson.D
		bson.Unmarshal(shimList(spec), &x)
		h.compareListIndexes("check", rawOf(append(x, e("waitedMS", int64(0)))), refList)
	})
}
