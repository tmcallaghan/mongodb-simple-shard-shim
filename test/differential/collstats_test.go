package differential

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil/statscheck"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Collection statistics can't be compared whole either: storage sizes
// depend on how the data is spread over files and servers, and the shim
// adds every cluster's own statistics under shards. collStatsStep compares
//
//   - the fields that describe the data, which must equal the reference's,
//     with the same type: count, size, avgObjSize, numOrphanDocs, nindexes,
//     capped, scaleFactor, the names of the indexes in indexSizes, and ns
//     (its own database on each side);
//   - the fields, which must be the reference's, in its order, without the
//     ones that are only in the clusters' entries (see onlyInEntries);
//   - every other value, which must be the roll-up of the clusters' entries
//     (see statscheck.Check).
//
// For $collStats, the same applies to storageStats; count must be equal,
// and latencyStats and queryExecStats must have the reference's fields
// (but lastReset).

// collStatsEqual are the collStats fields that must equal the reference's.
var collStatsEqual = []string{"count", "size", "avgObjSize", "numOrphanDocs", "nindexes", "capped", "scaleFactor"}

// onlyInEntries are the collStats fields that the shim leaves out of the
// roll-up: engine internals, and DocumentDB's lastReset, which differs
// between clusters.
var onlyInEntries = map[string]bool{"wiredTiger": true, "indexDetails": true, "indexBuilds": true, "lastReset": true}

// statsCmd is a collStats command (stage false) or a $collStats
// aggregation for a scale (nil for none).
type statsCmd struct {
	stage bool
	cmd   func(scale any) bson.D
}

func collStatsOf(coll string) statsCmd {
	return statsCmd{cmd: func(scale any) bson.D {
		if scale == nil {
			return d{e("collStats", coll)}
		}
		return d{e("collStats", coll), e("scale", scale)}
	}}
}

func collStatsStageOf(coll string, spec bson.D) statsCmd {
	return statsCmd{stage: true, cmd: func(scale any) bson.D {
		s := slices.Clone(spec)
		for i := range s {
			if s[i].Key == "storageStats" && scale != nil {
				s[i].Value = d{e("scale", scale)}
			}
		}
		return d{e("aggregate", coll), e("pipeline", bson.A{d{e("$collStats", s)}}), e("cursor", d{})}
	}}
}

// statsOf returns the statistics document of a reply.
func (s statsCmd) statsOf(reply bson.Raw) bson.Raw {
	if !s.stage {
		return reply
	}
	arr, _ := reply.Lookup("cursor", "firstBatch").ArrayOK()
	first, _ := arr.IndexErr(0)
	doc, _ := first.DocumentOK()
	return doc
}

// collStatsStep runs s with the scale (whose value is scaled) on both
// deployments and compares the results (see above).
func (h *harness) collStatsStep(name, coll string, s statsCmd, scale any, scaled int64) {
	h.t.Helper()
	var names []string
	for i := range h.shards {
		names = append(names, fmt.Sprintf("cluster%d", i+1))
	}
	var problems []string
	for attempt := 1; attempt <= 10; attempt++ {
		before := replyOf(h.shim.RunCommand(bg, s.cmd(nil)))
		shim := replyOf(h.shim.RunCommand(bg, s.cmd(scale)))
		ref := replyOf(h.ref.RunCommand(bg, s.cmd(scale)))
		after := replyOf(h.shim.RunCommand(bg, s.cmd(nil)))
		for side, r := range map[string]result{"shim": shim, "reference": ref, "shim unscaled": before} {
			h.checkOutcome(name, side, r, stepOpts{})
		}
		if shim.err != nil || ref.err != nil {
			return
		}
		h.compareCollStats(name, coll, s.stage, s.statsOf(shim.doc), s.statsOf(ref.doc))
		var unscaled []bson.Raw
		if scaled != 1 {
			unscaled = []bson.Raw{s.statsOf(before.doc), s.statsOf(after.doc)}
		} else {
			unscaled = []bson.Raw{nil}
		}
		for _, u := range unscaled {
			if problems = statscheck.Check(s.statsOf(shim.doc), u, names, scaled, s.stage, "shardshim"); len(problems) == 0 {
				return
			}
		}
	}
	h.t.Errorf("%s: the roll-up is not the clusters' entries combined:\n  %s", name, strings.Join(problems, "\n  "))
}

// compareCollStats compares the shim's statistics document with the
// reference's (see above).
func (h *harness) compareCollStats(name, coll string, stage bool, shim, ref bson.Raw) {
	h.t.Helper()
	fail := func(format string, args ...any) { h.t.Errorf(name+": collStats: "+format, args...) }
	if want, got := h.ref.Name()+"."+coll, ref.Lookup("ns").StringValue(); want != got {
		fail("ns is %q on the reference, want %q", got, want)
	}
	if want, got := h.db+"."+coll, shim.Lookup("ns").StringValue(); want != got {
		fail("ns is %q through the shim, want %q", got, want)
	}
	if !stage {
		h.compareStorage(fail, shim, ref)
		return
	}
	for _, k := range []string{"storageStats", "count", "latencyStats", "queryExecStats"} {
		sv, sErr := shim.LookupErr(k)
		rv, rErr := ref.LookupErr(k)
		switch {
		case (sErr == nil) != (rErr == nil):
			fail("%s: through the shim %v, on the reference %v", k, sv, rv)
		case sErr != nil:
		case k == "storageStats":
			h.compareStorage(func(format string, args ...any) { fail("storageStats: "+format, args...) }, sv.Document(), rv.Document())
		case k == "count":
			if !sv.Equal(rv) {
				fail("count is %v through the shim and %v on the reference", sv, rv)
			}
		default:
			if s, r := shape(sv), shape(rv); s != r {
				fail("%s has the fields %s through the shim and %s on the reference", k, s, r)
			}
		}
	}
}

// shape returns the field names and types of a document, recursively,
// without those that are only in the clusters' entries (DocumentDB's
// queryExecStats.lastReset).
func shape(v bson.RawValue) string {
	doc, ok := v.DocumentOK()
	if !ok {
		return v.Type.String()
	}
	elems, _ := doc.Elements()
	var parts []string
	for _, f := range elems {
		if !onlyInEntries[f.Key()] {
			parts = append(parts, f.Key()+":"+shape(f.Value()))
		}
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// compareStorage compares the fields of collStats, or of $collStats
// storageStats.
func (h *harness) compareStorage(fail func(string, ...any), shim, ref bson.Raw) {
	h.t.Helper()
	names := func(doc bson.Raw, skip func(string) bool) []string {
		elems, _ := doc.Elements()
		var out []string
		for _, f := range elems {
			if !skip(f.Key()) {
				out = append(out, f.Key())
			}
		}
		return out
	}
	got := names(shim, func(k string) bool { return k == "sharded" || k == "shards" || k == "ok" })
	want := names(ref, func(k string) bool { return serverFields[k] || k == "ok" })
	missing := slices.DeleteFunc(slices.Clone(want), func(k string) bool { return slices.Contains(got, k) })
	ordered := slices.DeleteFunc(slices.Clone(want), func(k string) bool { return !slices.Contains(got, k) })
	if !slices.Equal(got, ordered) || slices.ContainsFunc(missing, func(k string) bool { return !onlyInEntries[k] }) {
		fail("the shim returned the fields %v, want the reference's %v, of which only %v may be missing", got, want,
			[]string{"wiredTiger", "indexDetails", "indexBuilds", "lastReset"})
	}
	for _, k := range collStatsEqual {
		sv, rv := shim.Lookup(k), ref.Lookup(k)
		if !sv.Equal(rv) {
			fail("%s is %v through the shim and %v on the reference", k, sv, rv)
		}
	}
	si, _ := shim.Lookup("indexSizes").DocumentOK()
	ri, _ := ref.Lookup("indexSizes").DocumentOK()
	if s, r := names(si, func(string) bool { return false }), names(ri, func(string) bool { return false }); !slices.Equal(s, r) {
		fail("indexSizes holds %v through the shim and %v on the reference", s, r)
	}
}

// collStatsError runs cmd on both deployments, which must both fail with
// code and the same message, apart from the database names.
func (h *harness) collStatsError(name string, cmd bson.D, code int32) {
	h.t.Helper()
	shim := replyOf(h.shim.RunCommand(bg, cmd))
	ref := replyOf(h.ref.RunCommand(bg, cmd))
	o := stepOpts{code: code}
	h.checkOutcome(name, "shim", shim, o)
	h.checkOutcome(name, "reference", ref, o)
	s := strings.ReplaceAll(h.normalizeReply(shim.doc), h.db, "<db>")
	r := strings.ReplaceAll(h.normalizeReply(ref.doc), h.ref.Name(), "<db>")
	if s != r {
		h.t.Errorf("%s: replies differ\n  shim:      %s\n  reference: %s", name, s, r)
	}
}

func TestCollStats(t *testing.T) {
	h := newHarness(t)
	var users bson.A
	for c := range numShards {
		for i, k := range keysOn(t, c, 20+10*c, 1) {
			users = append(users, d{e("_id", k), e("userId", k), e("pad", strings.Repeat("x", i*7))})
		}
	}
	h.insert(usersColl, users...)
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("userId", 1)}})
	// byid exists on clusters 2 and 3 only.
	var byID bson.A
	for c := 1; c < numShards; c++ {
		for _, k := range keysOn(t, c, 5, 1) {
			byID = append(byID, d{e("_id", k), e("v", "y")})
		}
	}
	h.insert(byIDColl, byID...)

	scales := []struct {
		scale  any
		scaled int64
	}{{nil, 1}, {1024, 1024}, {int64(3), 3}, {2.9, 2}, {decimal(t, "1000"), 1000}, {int32(2147483647), 2147483647}}
	for _, coll := range []string{usersColl, byIDColl} {
		for _, c := range scales {
			h.collStatsStep(fmt.Sprintf("collStats %s, scale %v", coll, c.scale), coll, collStatsOf(coll), c.scale, c.scaled)
		}
		specs := []bson.D{{}, {e("count", d{})}, {e("storageStats", d{})}, {e("queryExecStats", d{})},
			{e("storageStats", d{}), e("count", d{}), e("queryExecStats", d{})}}
		if !documentDB {
			specs = append(specs, d{e("latencyStats", d{})}, d{e("latencyStats", d{e("histograms", true)}), e("storageStats", d{})})
		}
		for _, spec := range specs {
			s := collStatsStageOf(coll, spec)
			h.collStatsStep(fmt.Sprintf("$collStats %v on %s", spec, coll), coll, s, nil, 1)
			if slices.ContainsFunc(spec, func(f bson.E) bool { return f.Key == "storageStats" }) {
				for _, c := range scales[1:4] {
					h.collStatsStep(fmt.Sprintf("$collStats %v on %s, scale %v", spec, coll, c.scale), coll, s, c.scale, c.scaled)
				}
			}
		}
	}
	if !documentDB { // DocumentDB doesn't know the lower-case name
		lower := statsCmd{cmd: func(any) bson.D { return d{e("collstats", usersColl)} }}
		h.collStatsStep("collstats", usersColl, lower, nil, 1)
	}

	// A sharded collection that exists nowhere: what one server returns.
	if documentDB {
		h.collStatsError("collStats on a missing collection", d{e("collStats", validatedColl)}, 10)
	} else {
		h.collStatsStep("collStats on a missing collection", validatedColl, collStatsOf(validatedColl), 1024, 1024)
		h.collStatsError("$collStats count on a missing collection",
			collStatsStageOf(validatedColl, d{e("count", d{})}).cmd(nil), 26)
	}

	// Errors.
	h.collStatsError("scale 0", d{e("collStats", usersColl), e("scale", 0)}, 2)
	h.collStatsError("$collStats scale 0", collStatsStageOf(usersColl, d{e("storageStats", d{})}).cmd(0), 2)
	str := int32(14)
	if documentDB {
		str = 2
	}
	h.collStatsError("string scale", d{e("collStats", usersColl), e("scale", "x")}, str)
	h.collStatsError("$collStats unknown option", collStatsStageOf(usersColl, d{e("bogus", d{})}).cmd(nil), 40415)
	h.collStatsError("$collStats count: 1", collStatsStageOf(usersColl, d{e("count", 1)}).cmd(nil), 14)
	if documentDB {
		h.collStatsError("$collStats latencyStats", collStatsStageOf(usersColl, d{e("latencyStats", d{})}).cmd(nil), 51079)
		// DocumentDB ignores unknown fields.
		unknown := statsCmd{cmd: func(any) bson.D { return d{e("collStats", usersColl), e("bogus", 1)} }}
		h.collStatsStep("unknown field", usersColl, unknown, nil, 1)
	} else {
		h.collStatsError("unknown field", d{e("collStats", usersColl), e("bogus", 1)}, 40415)
		h.collStatsError("duplicate scale", d{e("collStats", usersColl), e("scale", 1), e("scale", 2)}, codeIDLDuplicateField)
		h.collStatsError("$collStats duplicate option", collStatsStageOf(usersColl, d{e("count", d{}), e("count", d{})}).cmd(nil),
			codeIDLDuplicateField)
	}
	for _, db := range append([]*mongo.Database{h.ref}, h.shards...) {
		if err := db.CreateView(bg, "aview", usersColl, mongo.Pipeline{}); err != nil {
			t.Fatal(err)
		}
	}
	view := int32(166)
	if documentDB {
		view = 167
	}
	h.collStatsError("view", d{e("collStats", "aview")}, view)
	h.compareState("collStats", stepOpts{})
}

// TestCollStatsUnsharded compares collStats and $collStats on an unsharded
// collection, which runs on cluster 1.
func TestCollStatsUnsharded(t *testing.T) {
	h := newHarness(t)
	h.insert(plainColl, d{e("_id", 1), e("v", "a")}, d{e("_id", 2), e("v", strings.Repeat("b", 100))})
	h.createIndex(plainColl, mongo.IndexModel{Keys: d{e("v", 1)}})
	for _, c := range []struct {
		name  string
		s     statsCmd
		scale any
	}{
		{"collStats", collStatsOf(plainColl), nil},
		{"collStats, scale", collStatsOf(plainColl), 1024},
		{"$collStats", collStatsStageOf(plainColl, d{e("storageStats", d{}), e("count", d{})}), 1024},
	} {
		shim := replyOf(h.shim.RunCommand(bg, c.s.cmd(c.scale)))
		ref := replyOf(h.ref.RunCommand(bg, c.s.cmd(c.scale)))
		h.checkOutcome(c.name, "shim", shim, stepOpts{})
		h.checkOutcome(c.name, "reference", ref, stepOpts{})
		if shim.err != nil || ref.err != nil {
			continue
		}
		shimStats := c.s.statsOf(shim.doc)
		h.compareCollStats(c.name, plainColl, c.s.stage, shimStats, c.s.statsOf(ref.doc))
		if v, err := shimStats.LookupErr("sharded"); !c.s.stage && (err != nil || v.Boolean()) {
			t.Errorf("%s: sharded is %v", c.name, v)
		}
	}
	if documentDB {
		h.collStatsError("missing", d{e("collStats", "nosuch")}, 10)
	}
}

// TestHarnessDetectsCollStatsDifferences feeds compareCollStats statistics
// that differ from the reference's in each way it must report.
func TestHarnessDetectsCollStatsDifferences(t *testing.T) {
	h := newHarness(t)
	raw := func(doc bson.D) bson.Raw {
		b, err := bson.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	ref := d{e("ns", h.ref.Name()+".users"), e("size", int32(100)), e("count", int32(4)), e("avgObjSize", int32(25)),
		e("storageSize", int32(4096)), e("capped", false), e("wiredTiger", d{}), e("nindexes", int32(2)),
		e("indexSizes", d{e("_id_", int32(4096)), e("userId_1", int32(4096))}), e("scaleFactor", int32(1)), e("ok", 1.0),
		e("$clusterTime", d{})}
	shim := d{e("ns", h.db+".users"), e("size", int32(100)), e("count", int32(4)), e("avgObjSize", int32(25)),
		e("storageSize", int32(12288)), e("capped", false), e("nindexes", int32(2)),
		e("indexSizes", d{e("_id_", int32(12288)), e("userId_1", int32(12288))}), e("scaleFactor", int32(1)),
		e("sharded", true), e("shards", d{}), e("ok", 1.0)}
	set := func(doc bson.D, k string, v any) bson.D {
		doc = slices.Clone(doc)
		for i := range doc {
			if doc[i].Key == k {
				doc[i].Value = v
			}
		}
		return doc
	}
	stageOf := func(doc bson.D, ns string, sections ...bson.E) bson.D {
		return append(d{e("ns", ns), e("host", "x"), e("localTime", bson.DateTime(1)),
			e("storageStats", doc[1:len(doc)-1])}, sections...)
	}
	rec := &recorder{T: t}
	h.t = rec
	h.compareCollStats("consistent", "users", false, raw(shim), raw(ref))
	h.compareCollStats("consistent stage", "users", true, raw(stageOf(shim, h.db+".users", e("count", int32(4)))),
		raw(stageOf(ref, h.ref.Name()+".users", e("count", int32(4)))))
	h.t = t
	if len(rec.errs) != 0 {
		t.Fatalf("consistent statistics reported %q", rec.errs)
	}
	for _, c := range []struct {
		want      string
		stage     bool
		shim, ref bson.D
	}{
		{"count is", false, set(shim, "count", int32(5)), ref},
		{"size is", false, set(shim, "size", int64(100)), ref},
		{"nindexes is", false, set(shim, "nindexes", int32(3)), ref},
		{"capped is", false, set(shim, "capped", true), ref},
		{"avgObjSize is", false, set(shim, "avgObjSize", 25.0), ref},
		{"indexSizes holds", false, set(shim, "indexSizes", d{e("_id_", int32(1))}), ref},
		{"ns is", false, set(shim, "ns", "x.users"), ref},
		{"ns is", false, shim, set(ref, "ns", "x.users")},
		{"the shim returned the fields", false, append(slices.Clone(shim[:4]), shim[5:]...), ref}, // no storageSize
		{"the shim returned the fields", false, append(d{shim[1], shim[0]}, shim[2:]...), ref},    // order
		{"the shim returned the fields", false, append(d{e("extra", 1)}, shim...), ref},
		{"storageStats: count is", true, stageOf(set(shim, "count", int32(9)), h.db+".users"), stageOf(ref, h.ref.Name()+".users")},
		{"count is", true, stageOf(shim, h.db+".users", e("count", int32(9))), stageOf(ref, h.ref.Name()+".users", e("count", int32(4)))},
		{"count: through the shim", true, stageOf(shim, h.db+".users"), stageOf(ref, h.ref.Name()+".users", e("count", int32(4)))},
		{"latencyStats has the fields", true, stageOf(shim, h.db+".users", e("latencyStats", d{e("reads", d{})})),
			stageOf(ref, h.ref.Name()+".users", e("latencyStats", d{e("reads", d{}), e("writes", d{})}))},
	} {
		mustCatch(t, h, c.want, func() { h.compareCollStats("check", "users", c.stage, raw(c.shim), raw(c.ref)) })
	}
}
