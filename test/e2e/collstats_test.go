package e2e

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil/statscheck"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Collection statistics change between any two readings: every command
// moves counters such as DocumentDB's cacheStats and MongoDB's latencyStats
// and wiredTiger statistics. The shim's per-cluster entries are therefore
// compared with each cluster's own statistics read just before and just
// after (see within), and the rolled-up values with the entries in the
// same reply (see statscheck.Check). Every check is retried a few times,
// in case something changed a size in between.

// within compares got, a cluster's statistics as the shim reports them,
// with the cluster's own statistics read before and after: they must have
// the same fields, in the same order and of the same types; values that
// didn't change in between must be equal; changed numbers and dates must
// lie between the two readings.
func within(path string, got, before, after bson.Raw) []string {
	names := func(d bson.Raw) []string {
		elems, _ := d.Elements()
		var out []string
		for _, e := range elems {
			out = append(out, e.Key())
		}
		return out
	}
	if g, b, a := names(got), names(before), names(after); !slices.Equal(g, a) || !slices.Equal(b, a) {
		return []string{fmt.Sprintf("%s: fields %v, the cluster's %v and %v", path, g, b, a)}
	}
	var problems []string
	ge, _ := got.Elements()
	be, _ := before.Elements()
	ae, _ := after.Elements()
	for i := range ge {
		p := path + "." + ge[i].Key()
		g, b, a := ge[i].Value(), be[i].Value(), ae[i].Value()
		if g.Type != a.Type || b.Type != a.Type {
			problems = append(problems, fmt.Sprintf("%s has type %s, the cluster's %s and %s", p, g.Type, b.Type, a.Type))
			continue
		}
		if b.Equal(a) {
			if !g.Equal(a) {
				problems = append(problems, fmt.Sprintf("%s is %v, the cluster's %v", p, g, a))
			}
			continue
		}
		switch a.Type {
		case bson.TypeEmbeddedDocument:
			problems = append(problems, within(p, g.Document(), b.Document(), a.Document())...)
		case bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeDateTime:
			n := func(v bson.RawValue) float64 {
				if v.Type == bson.TypeDateTime {
					return float64(v.DateTime())
				}
				f, ok := v.AsFloat64OK()
				if !ok {
					i, _ := v.AsInt64OK()
					f = float64(i)
				}
				return f
			}
			if lo, hi := min(n(b), n(a)), max(n(b), n(a)); n(g) < lo || n(g) > hi {
				problems = append(problems, fmt.Sprintf("%s is %v, the cluster's %v before and %v after", p, g, b, a))
			}
		}
	}
	return problems
}

// asEntry returns a cluster's collStats reply as it appears under shards:
// without ok and the fields that describe the server, or empty if the
// collection doesn't exist there (DocumentDB's error 10).
func asEntry(reply bson.Raw) bson.Raw {
	if code, _ := reply.Lookup("code").AsInt64OK(); code == 10 {
		return bson.Raw(rawDoc(bson.D{}))
	}
	elems, _ := reply.Elements()
	var d bson.D
	for _, e := range elems {
		if k := e.Key(); k != "ok" && k != "operationTime" && !strings.HasPrefix(k, "$") {
			d = append(d, bson.E{Key: k, Value: e.Value()})
		}
	}
	return rawDoc(d)
}

// stageEntry returns a cluster's $collStats document from its reply, or
// an empty document if the collection doesn't exist there (MongoDB's
// NamespaceNotFound, or DocumentDB's empty result).
func stageEntry(reply bson.Raw) bson.Raw {
	if v, err := reply.LookupErr("cursor", "firstBatch", "0"); err == nil {
		return v.Document()
	}
	return rawDoc(bson.D{})
}

// statsRun is one way to obtain statistics: a command, and how to find
// the statistics document in its reply and the cluster's entry in a
// cluster's own reply.
type statsRun struct {
	stage bool
	cmd   func(scale any) bson.D // the command, with a scale or (nil) without
}

func (s statsRun) stats(reply bson.Raw) bson.Raw {
	if s.stage {
		return reply.Lookup("cursor", "firstBatch").Array().Index(0).Document()
	}
	return reply
}

func (s statsRun) entry(reply bson.Raw) bson.Raw {
	if s.stage {
		return stageEntry(reply)
	}
	return asEntry(reply)
}

func collStatsCmd(coll string, fields ...bson.E) statsRun {
	return statsRun{cmd: func(scale any) bson.D {
		cmd := append(bson.D{{Key: "collStats", Value: coll}}, fields...)
		if scale != nil {
			cmd = append(cmd, bson.E{Key: "scale", Value: scale})
		}
		return cmd
	}}
}

func collStatsStage(coll string, spec bson.D) statsRun {
	return statsRun{stage: true, cmd: func(scale any) bson.D {
		s := slices.Clone(spec)
		if scale != nil {
			for i := range s {
				if s[i].Key == "storageStats" {
					s[i].Value = bson.D{{Key: "scale", Value: scale}}
				}
			}
		}
		return bson.D{{Key: "aggregate", Value: coll}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$collStats", Value: s}}}},
			{Key: "cursor", Value: bson.D{}}}
	}}
}

// raw runs cmd on db through the client and returns the reply, also for
// errors.
func raw(t *testing.T, db *mongo.Database, cmd bson.D) bson.Raw {
	t.Helper()
	r, err := db.RunCommand(bg, cmd).Raw()
	if len(r) == 0 {
		t.Fatalf("%v: no reply: %v", cmd, err)
	}
	return r
}

// checkSharded runs s with the given scale through the shim (scaled is
// the scale's value) and checks the reply: its entries against every
// cluster's own statistics for that scale, and the roll-up against the
// entries and the shim's unscaled reply. It returns the statistics.
func (e *env) checkSharded(name string, s statsRun, scale any, scaled int64) bson.Raw {
	e.t.Helper()
	db := e.client.Database(e.db)
	var problems []string
	for attempt := 1; attempt <= 10; attempt++ {
		problems = nil
		unscaled := raw(e.t, db, s.cmd(nil))
		var before, after []bson.Raw
		for _, c := range e.direct {
			before = append(before, s.entry(raw(e.t, c.Database(e.db), s.cmd(scale))))
		}
		reply := raw(e.t, db, s.cmd(scale))
		for _, c := range e.direct {
			after = append(after, s.entry(raw(e.t, c.Database(e.db), s.cmd(scale))))
		}
		if ok, _ := reply.Lookup("ok").AsFloat64OK(); ok != 1 {
			e.t.Fatalf("%s: %v", name, reply)
		}
		stats := s.stats(reply)
		var names []string
		for i, sh := range e.shards {
			names = append(names, sh.Name())
			got, err := stats.LookupErr("shards", sh.Name())
			if err != nil {
				problems = append(problems, fmt.Sprintf("no entry for %s", sh.Name()))
				continue
			}
			problems = append(problems, within(sh.Name(), got.Document(), before[i], after[i])...)
		}
		var base bson.Raw
		if scaled != 1 {
			base = s.stats(unscaled)
		}
		problems = append(problems, statscheck.Check(stats, base, names, scaled, s.stage, "shardshim")...)
		if len(problems) == 0 {
			return stats
		}
	}
	e.t.Errorf("%s: %s", name, strings.Join(problems, "\n  "))
	return nil
}

// checkUnsharded checks that s on an unsharded collection returns what
// cluster 1 returns, plus sharded: false before ok for collStats.
func (e *env) checkUnsharded(name string, s statsRun) {
	e.t.Helper()
	var problems []string
	for attempt := 1; attempt <= 10; attempt++ {
		before := raw(e.t, e.direct[0].Database(e.db), s.cmd(nil))
		reply := raw(e.t, e.client.Database(e.db), s.cmd(nil))
		after := raw(e.t, e.direct[0].Database(e.db), s.cmd(nil))
		strip := func(r bson.Raw, sharded bool) bson.Raw {
			elems, _ := r.Elements()
			var d bson.D
			for _, f := range elems {
				k := f.Key()
				if k == "ok" && sharded && !s.stage {
					d = append(d, bson.E{Key: "sharded", Value: false})
				}
				if k != "operationTime" && k != "waitedMS" && !strings.HasPrefix(k, "$") {
					d = append(d, bson.E{Key: k, Value: f.Value()})
				}
			}
			return rawDoc(d)
		}
		problems = within("reply", reply, strip(before, true), strip(after, true))
		if len(problems) == 0 {
			return
		}
	}
	e.t.Errorf("%s: %s", name, strings.Join(problems, "\n  "))
}

// TestCollStatsRollsUpEveryCluster compares the shim's collStats and
// $collStats with every cluster's own, read directly: a sharded collection
// on every cluster with an extra index, one that doesn't exist on cluster
// 1, one that exists nowhere, and an unsharded collection.
func TestCollStatsRollsUpEveryCluster(t *testing.T) {
	e := newEnv(t, func(o *router.Options) {
		for ns := range o.ShardKeys {
			db, _, _ := strings.Cut(ns, ".")
			o.ShardKeys[db+".notyet"] = "k"
			break
		}
	})
	documentDB := strings.Contains(cluster.URIs[0], ".docdb.")
	var users []any
	for s := range numShards {
		for i, k := range keysOn(t, s, 20+10*s) {
			users = append(users, bson.D{{Key: "userId", Value: k}, {Key: "pad", Value: strings.Repeat("p", 7*i)}})
		}
	}
	if _, err := e.coll(usersColl).InsertMany(bg, users, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	for s := range numShards {
		if _, err := e.directColl(s, usersColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "userId", Value: 1}}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.directColl(2, usersColl).Indexes().CreateOne(bg, mongo.IndexModel{Keys: bson.D{{Key: "pad", Value: 1}}}); err != nil {
		t.Fatal(err)
	}
	// byid exists on clusters 2 and 3 only.
	var byID []any
	for s := 1; s < numShards; s++ {
		for _, k := range keysOn(t, s, 3) {
			byID = append(byID, bson.D{{Key: "_id", Value: k}})
		}
	}
	if _, err := e.coll(byIDColl).InsertMany(bg, byID, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.coll(plainColl).InsertMany(bg, []any{bson.D{{Key: "x", Value: 1}}, bson.D{{Key: "x", Value: "two"}}}); err != nil {
		t.Fatal(err)
	}
	// Updates and deletes leave dead document fragments and unused storage
	// on DocumentDB, so that its ratios aren't all 0.
	deleted := 0
	for s := range numShards {
		for _, k := range keysOn(t, s, 5) {
			if _, err := e.coll(usersColl).DeleteOne(bg, bson.D{{Key: "userId", Value: k}}); err != nil {
				t.Fatal(err)
			}
			deleted++
		}
		if _, err := e.directColl(s, usersColl).UpdateMany(bg, bson.D{},
			bson.D{{Key: "$set", Value: bson.D{{Key: "more", Value: strings.Repeat("m", 300)}}}}); err != nil {
			t.Fatal(err)
		}
	}

	// collStats
	for _, c := range []struct {
		scale  any
		scaled int64
	}{{nil, 1}, {1024, 1024}, {int64(3), 3}, {2.5, 2}, {decimal128(t, "1000"), 1000}, {int32(2147483647), 2147483647}} {
		name := fmt.Sprintf("collStats, scale %v", c.scale)
		r := e.checkSharded(name, collStatsCmd(usersColl), c.scale, c.scaled)
		if n, _ := r.Lookup("count").AsInt64OK(); n != int64(len(users)-deleted) {
			t.Errorf("%s: count %v", name, r.Lookup("count"))
		}
		if n, _ := r.Lookup("nindexes").AsInt64OK(); n != 3 {
			t.Errorf("%s: nindexes %v", name, r.Lookup("nindexes"))
		}
		e.checkSharded(name+" on byid", collStatsCmd(byIDColl), c.scale, c.scaled)
	}
	e.checkSharded("comment", collStatsCmd(usersColl, bson.E{Key: "comment", Value: "c"}), 7, 7)
	if !documentDB { // DocumentDB doesn't know the lower-case name
		lower := statsRun{cmd: func(scale any) bson.D {
			cmd := bson.D{{Key: "collstats", Value: usersColl}}
			if scale != nil {
				cmd = append(cmd, bson.E{Key: "scale", Value: scale})
			}
			return cmd
		}}
		e.checkSharded("collstats", lower, 1000, 1000)
	}
	r := e.checkSharded("collStats on byid", collStatsCmd(byIDColl), nil, 1)
	if n, _ := r.Lookup("count").AsInt64OK(); n != int64(len(byID)) {
		t.Errorf("byid: count %v", r)
	}
	if entry, _ := r.LookupErr("shards", e.shards[0].Name()); documentDB != (len(entry.Document()) == 5) {
		t.Errorf("byid: the entry of cluster 1 (DocumentDB: %v): %v", documentDB, entry)
	}

	// The collection exists nowhere: one server's reply.
	if documentDB {
		err := e.client.Database(e.db).RunCommand(bg, bson.D{{Key: "collStats", Value: "notyet"}}).Err()
		requireCode(t, err, 10, "Collection not found")
	} else {
		e.checkSharded("collStats on notyet", collStatsCmd("notyet"), 1024, 1024)
	}

	// $collStats
	all := bson.D{{Key: "storageStats", Value: bson.D{}}, {Key: "count", Value: bson.D{}}, {Key: "queryExecStats", Value: bson.D{}}}
	specs := []bson.D{{}, {{Key: "count", Value: bson.D{}}}, {{Key: "storageStats", Value: bson.D{}}}, {{Key: "queryExecStats", Value: bson.D{}}}, all}
	if !documentDB {
		specs = append(specs, bson.D{{Key: "latencyStats", Value: bson.D{}}},
			bson.D{{Key: "latencyStats", Value: bson.D{{Key: "histograms", Value: true}}}},
			append(bson.D{{Key: "latencyStats", Value: bson.D{{Key: "histograms", Value: true}}}}, all...))
	}
	for _, spec := range specs {
		for _, coll := range []string{usersColl, byIDColl} {
			name := fmt.Sprintf("$collStats %v on %s", spec, coll)
			r := e.checkSharded(name, collStatsStage(coll, spec), nil, 1)
			if r.Lookup("host").StringValue() != "shardshim" {
				t.Errorf("%s: host %v", name, r.Lookup("host"))
			}
			if slices.ContainsFunc(spec, func(f bson.E) bool { return f.Key == "storageStats" }) {
				for _, c := range []struct {
					scale  any
					scaled int64
				}{{1024, 1024}, {int64(3), 3}, {2.5, 2}, {7, 7}, {12345, 12345}} {
					e.checkSharded(fmt.Sprintf("%s, scale %v", name, c.scale), collStatsStage(coll, spec), c.scale, c.scaled)
				}
			}
		}
	}
	// DocumentDB doesn't support latencyStats: cluster 1's error.
	if documentDB {
		err := e.client.Database(e.db).RunCommand(bg, collStatsStage(usersColl, bson.D{{Key: "latencyStats", Value: bson.D{}}}).cmd(nil)).Err()
		requireCode(t, err, 51079, "Latency Stats are not supported")
		if strings.Contains(err.Error(), "shard") {
			t.Errorf("not cluster 1's error: %v", err)
		}
	}
	// Nowhere: one server's result.
	count := collStatsStage("notyet", bson.D{{Key: "count", Value: bson.D{}}})
	got := raw(t, e.client.Database(e.db), count.cmd(nil))
	want := raw(t, e.direct[0].Database(e.db), count.cmd(nil))
	if code, _ := want.Lookup("code").AsInt64OK(); (code == 26) == documentDB {
		t.Errorf("notyet on cluster 1: %v", want)
	}
	if g, w := got.Lookup("code").String()+got.Lookup("errmsg").String()+got.Lookup("cursor", "firstBatch").String(),
		want.Lookup("code").String()+want.Lookup("errmsg").String()+want.Lookup("cursor", "firstBatch").String(); g != w {
		t.Errorf("$collStats on notyet: %v, cluster 1: %v", got, want)
	}
	e.checkSharded("$collStats {} on notyet", collStatsStage("notyet", bson.D{}), nil, 1)

	// Unsharded collections: cluster 1's reply.
	e.checkUnsharded("collStats on plain", collStatsCmd(plainColl))
	for _, spec := range specs {
		e.checkUnsharded(fmt.Sprintf("$collStats %v on plain", spec), collStatsStage(plainColl, spec))
	}
	shimReply := raw(t, e.client.Database(e.db), collStatsCmd(plainColl).cmd(nil))
	if v, err := shimReply.LookupErr("sharded"); err != nil || v.Boolean() {
		t.Errorf("unsharded: %v", shimReply)
	}
	if documentDB {
		err := e.client.Database(e.db).RunCommand(bg, collStatsCmd("plainmissing").cmd(nil)).Err()
		requireCode(t, err, 10, "Collection not found")
	}
}

// TestCollStatsRejections checks what the shim rejects before anything
// reaches a cluster, errors relayed from the clusters, and errors that
// name the cluster.
func TestCollStatsRejections(t *testing.T) {
	e := newEnv(t, func(o *router.Options) {
		for ns := range o.ShardKeys {
			db, _, _ := strings.Cut(ns, ".")
			o.ShardKeys[db+".aview"] = "k"
			break
		}
	})
	documentDB := strings.Contains(cluster.URIs[0], ".docdb.")
	db := e.client.Database(e.db)
	run := func(cmd bson.D) error { return db.RunCommand(bg, cmd).Err() }
	agg := func(coll string, stages ...bson.D) bson.D {
		return bson.D{{Key: "aggregate", Value: coll}, {Key: "pipeline", Value: bson.A(toAny(stages))}, {Key: "cursor", Value: bson.D{}}}
	}
	cs := func(spec bson.D) bson.D { return stg("$collStats", spec) }
	if _, err := e.coll(usersColl).InsertOne(bg, bson.D{{Key: "userId", Value: 1}}); err != nil {
		t.Fatal(err)
	}

	requireCode(t, run(agg(usersColl, cs(bson.D{}), stg("$project", bson.D{{Key: "ns", Value: 1}}))), mongoerr.CodeNotImplemented,
		"stages after $collStats on sharded collection", "(pipeline[1] is $project)")
	requireCode(t, run(agg(usersColl, matchUser(1), cs(bson.D{}))), mongoerr.CodeNotImplemented,
		"the $collStats stage (pipeline[1]) in aggregations on sharded collections, except as the only stage")
	requireCode(t, run(agg(usersColl, cs(bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: decimal128(t, "2")}}}}))),
		mongoerr.CodeNotImplemented, "a scale of 2 in $collStats")
	requireCode(t, run(agg(usersColl, cs(bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: int64(1) << 31}}}}))),
		mongoerr.CodeNotImplemented, "a scale of 2147483648 in $collStats")
	requireCode(t, run(bson.D{{Key: "collStats", Value: usersColl}, {Key: "scale", Value: 1e300}}),
		mongoerr.CodeNotImplemented, "a scale of 1e+300 in collStats")
	requireCode(t, run(bson.D{{Key: "collStats", Value: usersColl}, {Key: "scale", Value: int64(1) << 31}}),
		mongoerr.CodeNotImplemented, "a scale of 2147483648 in collStats")
	requireCode(t, run(bson.D{{Key: "collStats", Value: usersColl}, {Key: "scale", Value: decimal128(t, "1.5")}}),
		mongoerr.CodeNotImplemented, "a scale of 1.5 in collStats")
	// Fields given twice, which DocumentDB would accept.
	requireCode(t, run(bson.D{{Key: "collStats", Value: usersColl}, {Key: "scale", Value: 1}, {Key: "scale", Value: 1024}}),
		mongoerr.CodeIDLDuplicateField, "BSON field 'collStats.scale' is a duplicate field")
	requireCode(t, run(bson.D{{Key: "collstats", Value: plainColl}, {Key: "scale", Value: 1}, {Key: "scale", Value: 1024}}),
		mongoerr.CodeIDLDuplicateField, "BSON field 'collStats.scale' is a duplicate field")
	requireCode(t, run(agg(usersColl, cs(bson.D{{Key: "storageStats", Value: bson.D{}}, {Key: "storageStats", Value: bson.D{{Key: "scale", Value: 2}}}}))),
		mongoerr.CodeIDLDuplicateField, "BSON field '$collStats.storageStats' is a duplicate field")
	requireCode(t, run(agg(usersColl, cs(bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: 1}, {Key: "scale", Value: 2}}}}))),
		mongoerr.CodeIDLDuplicateField, "BSON field '$collStats.storageStats.scale' is a duplicate field")
	requireCode(t, e.client.Database(router.ReservedDatabase).RunCommand(bg, bson.D{{Key: "collStats", Value: "topology"}}).Err(),
		mongoerr.CodeInvalidNamespace, "reserved")
	requireCode(t, e.client.Database(strings.ToUpper(e.db)).RunCommand(bg, bson.D{{Key: "collStats", Value: usersColl}}).Err(),
		mongoerr.CodeInvalidNamespace, "differs only in case")

	// Option errors come from cluster 1, unchanged.
	err := run(bson.D{{Key: "collStats", Value: usersColl}, {Key: "scale", Value: 0}})
	msg := "BSON field 'scale' value must be >= 1, actual value '0'"
	if documentDB {
		msg = "scale has to be >= 1"
	}
	requireCode(t, err, mongoerr.CodeBadValue, msg)
	err = run(agg(usersColl, cs(bson.D{{Key: "bogus", Value: bson.D{}}})))
	requireCode(t, err, 40415, "BSON field '$collStats.bogus' is an unknown field")
	if strings.Contains(err.Error(), "shard") {
		t.Errorf("cluster 1's error is not relayed unchanged: %v", err)
	}

	// A view named like a sharded collection, on every cluster.
	for _, c := range e.direct {
		if err := c.Database(e.db).CreateView(bg, "aview", usersColl, mongo.Pipeline{}); err != nil {
			t.Fatal(err)
		}
	}
	code := int32(166)
	if documentDB {
		code = 167
	}
	requireCode(t, run(bson.D{{Key: "collStats", Value: "aview"}}), code)
	requireCode(t, run(agg("aview", cs(bson.D{{Key: "count", Value: bson.D{}}}))), 166)
	// A view on cluster 3 only names cluster 3.
	for i, c := range e.direct[:2] {
		if err := c.Database(e.db).Collection("aview").Drop(bg); err != nil {
			t.Fatal(err)
		}
		if _, err := e.directColl(i, "aview").InsertOne(bg, bson.D{{Key: "k", Value: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	requireCode(t, run(bson.D{{Key: "collStats", Value: "aview"}}), code, "shard "+e.shards[2].Name()+": ")

	// An unreachable cluster.
	if err := e.shards[1].Close(bg); err != nil {
		t.Fatal(err)
	}
	err = run(bson.D{{Key: "collStats", Value: usersColl}})
	if err == nil || !strings.Contains(err.Error(), "shard "+e.shards[1].Name()+": ") {
		t.Errorf("unreachable cluster: %v", err)
	}
	err = run(agg(usersColl, cs(bson.D{})))
	if err == nil || !strings.Contains(err.Error(), "shard "+e.shards[1].Name()+": ") {
		t.Errorf("unreachable cluster: %v", err)
	}
}

func toAny(stages []bson.D) []any {
	var out []any
	for _, s := range stages {
		out = append(out, s)
	}
	return out
}

func rawDoc(d bson.D) bson.Raw {
	b, err := bson.Marshal(d)
	if err != nil {
		panic(err)
	}
	return b
}
