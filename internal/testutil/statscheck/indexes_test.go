package statscheck

import (
	"context"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// through runs cmd through a router over shards and returns the reply.
func through(t *testing.T, shards []*fake, cmd bson.D) bson.Raw {
	t.Helper()
	var backends []router.Backend
	for _, s := range shards {
		backends = append(backends, s)
	}
	r := router.New(backends, router.Options{ShardKeys: map[string]string{"app.users": "userId"}})
	reply := bson.Raw(r.Handle(context.Background(), router.Request{Command: mustDoc(append(cmd, bson.E{Key: "$db", Value: "app"}))}))
	if ok, _ := reply.Lookup("ok").AsInt64OK(); ok != 1 {
		t.Fatalf("%v: %v", cmd, reply)
	}
	return reply
}

func ixSpec(name string, extra ...bson.E) bson.D {
	return append(bson.D{{Key: "v", Value: int32(2)}, {Key: "key", Value: bson.D{{Key: name, Value: int32(1)}}}, {Key: "name", Value: name}}, extra...)
}

func ixList(specs ...bson.D) bson.D {
	batch := bson.A{}
	for _, s := range specs {
		batch = append(batch, s)
	}
	return bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.users"},
		{Key: "firstBatch", Value: batch}}}, {Key: "ok", Value: 1.0}}
}

var notExists = bson.D{{Key: "ok", Value: 0.0}, {Key: "code", Value: int32(26)}, {Key: "errmsg", Value: "ns does not exist"}}

func listCases() map[string][]*fake {
	unique := bson.E{Key: "unique", Value: true}
	return map[string][]*fake{
		"consistent":   commandShards(ixList(ixSpec("_id"), ixSpec("a")), ixList(ixSpec("_id"), ixSpec("a")), ixList(ixSpec("_id"), ixSpec("a"))),
		"inconsistent": commandShards(ixList(ixSpec("_id"), ixSpec("a")), ixList(ixSpec("b"), ixSpec("_id")), ixList(ixSpec("_id"), ixSpec("a", unique))),
		"missing":      commandShards(notExists, ixList(ixSpec("_id"), ixSpec("a")), ixList(ixSpec("_id"))),
		"build info": commandShards(ixList(bson.D{{Key: "spec", Value: ixSpec("_id")}}), ixList(bson.D{{Key: "spec", Value: ixSpec("_id")}}),
			ixList(bson.D{{Key: "spec", Value: ixSpec("_id")}, {Key: "indexBuildInfo", Value: bson.D{}}})),
	}
}

func TestCheckListIndexesAcceptsTheShim(t *testing.T) {
	for name, shards := range listCases() {
		r := through(t, shards, bson.D{{Key: "listIndexes", Value: "users"}})
		if p := CheckListIndexes(r, names); len(p) != 0 {
			t.Errorf("%s: %q", name, p)
		}
	}
}

func TestCheckListIndexesDetectsDifferences(t *testing.T) {
	cs := listCases()
	consistent := through(t, cs["consistent"], bson.D{{Key: "listIndexes", Value: "users"}})
	inconsistent := through(t, cs["inconsistent"], bson.D{{Key: "listIndexes", Value: "users"}})
	for _, m := range []struct {
		doc  bson.Raw
		path string
		f    func(any) any
		want string
	}{
		{consistent, "ok", to(0.0), "ok is"},
		{consistent, "inconsistentIndexes", to(remove), "the reply has the fields"},
		{consistent, "inconsistentIndexes", to(bson.A{"a"}), "inconsistentIndexes is"},
		{inconsistent, "inconsistentIndexes", to(bson.A{"b", "a"}), "inconsistentIndexes is"},
		{inconsistent, "inconsistentIndexes", to(bson.A{"a"}), "inconsistentIndexes is"},
		{inconsistent, "inconsistentIndexes", to(bson.A{"b", "_id"}), "inconsistentIndexes is"},
		{consistent, "cursor.id", to(int32(0)), "cursor.id is"},
		{consistent, "cursor.id", to(int64(3)), "cursor.id is"},
		{consistent, "cursor.firstBatch", to(bson.A{ixSpec("_id")}), "cursor.firstBatch"},
		{inconsistent, "cursor.firstBatch", to(bson.A{ixSpec("_id"), ixSpec("a", bson.E{Key: "unique", Value: true}), ixSpec("b")}), "cursor.firstBatch"},
		{inconsistent, "cursor.firstBatch", to(bson.A{ixSpec("_id"), ixSpec("b"), ixSpec("a")}), "cursor.firstBatch"},
		{consistent, "cursor.firstBatch", to(bson.D{}), "cursor.firstBatch"},
		{consistent, "shards.c2", to(remove), "shards holds"},
		{consistent, "shards.c2", to(bson.D{}), "not an array"},
		{consistent, "shards.c2", to(bson.A{ixSpec("_id")}), "inconsistentIndexes is"},
	} {
		got := CheckListIndexes(edit(t, m.doc, m.path, m.f), names)
		if !strings.Contains(strings.Join(got, "\n"), m.want) {
			t.Errorf("%s: %q, want %q", m.path, got, m.want)
		}
	}
	if p := CheckListIndexes(edit(t, consistent, "shards", to(bson.D{{Key: "c1", Value: bson.A{}}, {Key: "c2", Value: bson.A{}},
		{Key: "c3", Value: bson.A{}}})), names); !strings.Contains(strings.Join(p, "\n"), "cursor.firstBatch") {
		t.Errorf("empty: %q", p)
	}
}

func mongoIndexStat(name string, ops, since int64) bson.D {
	return bson.D{{Key: "name", Value: name}, {Key: "key", Value: bson.D{{Key: name, Value: int32(1)}}}, {Key: "host", Value: "h:1"},
		{Key: "accesses", Value: bson.D{{Key: "ops", Value: ops}, {Key: "since", Value: bson.DateTime(since)}}}, {Key: "spec", Value: ixSpec(name)}}
}

func docdbIndexStat(name string, size, reads, hits int64, unused float64, text bool) bson.D {
	d := bson.D{{Key: "name", Value: name}, {Key: "key", Value: bson.D{{Key: name, Value: 1.0}}}, {Key: "host", Value: "d:27017"},
		{Key: "size", Value: size}, {Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(1)}, {Key: "docsRead", Value: int64(2)},
			{Key: "since", Value: bson.DateTime(size)}}},
		{Key: "cacheStats", Value: bson.D{{Key: "blksRead", Value: reads}, {Key: "blksHit", Value: hits}, {Key: "hitRatio", Value: 1.5}}}}
	if !text {
		d = append(d, bson.E{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizeBytes", Value: unused}, {Key: "unusedSizePercent", Value: 2.5}}})
	}
	return d
}

// set2 returns d with the fields k1 and k2 set to v1 and v2.
func set2(d bson.D, k1 string, v1 any, k2 string, v2 any) bson.D {
	out := append(bson.D(nil), d...)
	for i := range out {
		switch out[i].Key {
		case k1:
			out[i].Value = v1
		case k2:
			out[i].Value = v2
		}
	}
	return out
}

func statsCases() map[string][]*fake {
	return map[string][]*fake{
		"mongo": stageShards([]bson.D{mongoIndexStat("_id", 1, 10), mongoIndexStat("a", 0, 5)}, []bson.D{mongoIndexStat("a", 3, 4)},
			[]bson.D{mongoIndexStat("b", 2, 1), mongoIndexStat("_id", 0, 9)}),
		"docdb": stageShards([]bson.D{docdbIndexStat("_id", 16384, 1, 52, 0, false), docdbIndexStat("t", 8192, 0, 0, 0, true)},
			[]bson.D{docdbIndexStat("_id", 1589248, 3, 101141, 1417216, false)}, []bson.D{docdbIndexStat("t", 16384, 0, 0, 0, true)}),
		"inconsistent": stageShards([]bson.D{mongoIndexStat("a", 1, 3)},
			[]bson.D{set2(mongoIndexStat("a", 1, 2), "key", bson.D{{Key: "a", Value: -1.0}}, "spec", ixSpec("a", bson.E{Key: "unique", Value: true}))},
			[]bson.D{set2(mongoIndexStat("a", 1, 2), "key", bson.D{{Key: "b", Value: int32(1)}}, "spec", ixSpec("b"))}),
		"odd": stageShards([]bson.D{{{Key: "name", Value: "x"}, {Key: "building", Value: true}, {Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(1)}}}}},
			[]bson.D{{{Key: "name", Value: "x"}, {Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizeBytes", Value: 1.0}}}}}, nil),
	}
}

func indexStatsDocs(t *testing.T, shards []*fake) []bson.Raw {
	t.Helper()
	r := through(t, shards, bson.D{{Key: "aggregate", Value: "users"}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$indexStats", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}}})
	vals, _ := r.Lookup("cursor", "firstBatch").Array().Values()
	var out []bson.Raw
	for _, v := range vals {
		out = append(out, v.Document())
	}
	return out
}

func TestCheckIndexStatsAcceptsTheShim(t *testing.T) {
	for name, shards := range statsCases() {
		if p := CheckIndexStats(indexStatsDocs(t, shards), names, "shardshim"); len(p) != 0 {
			t.Errorf("%s: %q", name, p)
		}
	}
}

func TestCheckIndexStatsDetectsDifferences(t *testing.T) {
	cs := statsCases()
	mongo, docdb, incons := indexStatsDocs(t, cs["mongo"]), indexStatsDocs(t, cs["docdb"]), indexStatsDocs(t, cs["inconsistent"])
	for _, m := range []struct {
		docs []bson.Raw
		i    int
		path string
		f    func(any) any
		want string
	}{
		{incons, 0, "key", to(bson.D{{Key: "b", Value: int32(1)}}), "a: rolled up"},
		{incons, 0, "spec", to(ixSpec("a", bson.E{Key: "unique", Value: true})), "a: rolled up"},
		{mongo, 0, "accesses.ops", to(int64(2)), "_id: rolled up"},
		{mongo, 0, "accesses.ops", to(int32(1)), "_id: rolled up"},
		{mongo, 0, "accesses.since", to(bson.DateTime(10)), "_id: rolled up"},
		{mongo, 1, "key", to(bson.D{{Key: "a", Value: 1.0}}), "a: rolled up"},
		{mongo, 1, "spec", to(remove), "a: rolled up"},
		{mongo, 1, "host", to("h:1"), "a: rolled up"},
		{mongo, 1, "extra", to(1), "a: rolled up"},
		{mongo, 0, "shards", to(remove), "want them to end with shards"},
		{mongo, 0, "shards", to(bson.D{}), "shards is empty"},
		{mongo, 0, "shards.c3.name", to("zz"), "the entry of c3 is for"},
		{docdb, 0, "size", to(int64(1)), "_id: rolled up"},
		{docdb, 0, "accesses.docsRead", to(int64(1)), "_id: rolled up"},
		{docdb, 0, "cacheStats.blksHit", to(int64(1)), "_id: rolled up"},
		{docdb, 0, "cacheStats.hitRatio", to(99.9961), "_id: rolled up"},
		{docdb, 0, "unusedStorageSize.unusedSizeBytes", to(1.0), "_id: rolled up"},
		{docdb, 0, "unusedStorageSize.unusedSizePercent", to(87.78), "_id: rolled up"},
		{docdb, 1, "cacheStats.hitRatio", to(remove), "t: rolled up"},
	} {
		docs := append([]bson.Raw(nil), m.docs...)
		docs[m.i] = edit(t, docs[m.i], m.path, m.f)
		if m.path == "extra" {
			var d bson.D
			bson.Unmarshal(docs[m.i], &d)
			docs[m.i] = bson.Raw(mustDoc(append(bson.D{{Key: "extra", Value: 1}}, d...)))
		}
		got := CheckIndexStats(docs, names, "shardshim")
		if !strings.Contains(strings.Join(got, "\n"), m.want) {
			t.Errorf("%d %s: %q, want %q", m.i, m.path, got, m.want)
		}
	}
	reorder := func(d bson.Raw) bson.Raw {
		var x bson.D
		bson.Unmarshal(d, &x)
		for i := range x {
			if x[i].Key == "shards" {
				s := x[i].Value.(bson.D)
				s[0], s[1] = s[1], s[0]
			}
		}
		return bson.Raw(mustDoc(x))
	}
	if got := CheckIndexStats([]bson.Raw{reorder(mongo[0])}, names, "shardshim"); !strings.Contains(strings.Join(got, "\n"), "in order") {
		t.Errorf("order: %q", got)
	}
	if got := CheckIndexStats([]bson.Raw{mongo[0], mongo[0]}, names, "shardshim"); !strings.Contains(strings.Join(got, "\n"), "more than one") {
		t.Errorf("twice: %q", got)
	}
	if got := CheckIndexStats([]bson.Raw{bson.Raw(mustDoc(bson.D{}))}, names, "shardshim"); !strings.Contains(strings.Join(got, "\n"), "end with shards") {
		t.Errorf("empty: %q", got)
	}
}

// indexDoc leaves out what it can't compute.
func TestIndexDocEdgeCases(t *testing.T) {
	doc := bson.Raw(mustDoc(bson.D{{Key: "name", Value: "x"}, {Key: "accesses", Value: bson.D{{Key: "since", Value: "never"}}},
		{Key: "cacheStats", Value: bson.D{{Key: "blksHit", Value: int64(1)}, {Key: "hitRatio", Value: 100.0}}},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizeBytes", Value: 1.0}, {Key: "unusedSizePercent", Value: 1.0}}}}))
	other := bson.Raw(mustDoc(bson.D{{Key: "name", Value: "x"}, {Key: "accesses", Value: 1}, {Key: "cacheStats", Value: 1},
		{Key: "unusedStorageSize", Value: 1}}))
	got := marshal(indexDoc("", []bson.Raw{other, doc}, nil, "h"))
	want := marshal(bson.D{{Key: "name", Value: "x"}, {Key: "accesses", Value: bson.D{}},
		{Key: "cacheStats", Value: bson.D{{Key: "blksHit", Value: int64(1)}}},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedSizeBytes", Value: 1.0}}}})
	if string(got) != string(want) {
		t.Errorf("got %v\nwant %v", got, want)
	}
	if got := indexDoc("", []bson.Raw{other}, nil, "h"); len(got) != 1 {
		t.Errorf("no sections: %v", got)
	}
}
