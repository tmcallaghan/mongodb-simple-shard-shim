package statscheck

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// fake is a shard that replies to collStats with reply and to $collStats
// with a cursor over docs.
type fake struct {
	name  string
	reply bson.D
	docs  []bson.D
}

func (f *fake) Name() string { return f.name }

func (f *fake) RunCommand(_ context.Context, _ string, cmd bsoncore.Document, _ *readpref.ReadPref) (bsoncore.Document, error) {
	return f.scaled(cmd, f.reply, "scale"), nil
}

func (f *fake) Find(_ context.Context, _, ns string, cmd bsoncore.Document, _ *readpref.ReadPref) (bsoncore.Document, error) {
	batch := bson.A{}
	for _, d := range f.docs {
		batch = append(batch, d)
	}
	return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: batch}, {Key: "id", Value: int64(0)},
		{Key: "ns", Value: ns}}}, {Key: "ok", Value: 1.0}}), nil
}

// scaled fails the test run if the shim asks for anything but unscaled
// values.
func (f *fake) scaled(cmd bsoncore.Document, reply bson.D, field string) bsoncore.Document {
	if v, err := cmd.LookupErr(field); err == nil && (v.Type != bsoncore.TypeInt32 || v.Int32() != 1) {
		panic("scale " + v.String())
	}
	return mustDoc(reply)
}

func mustDoc(v any) bsoncore.Document {
	b, err := bson.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

var names = []string{"c1", "c2", "c3"}

// shim runs cmd through a router over shards with the given replies.
func shim(t *testing.T, shards []*fake, cmd bson.D) bson.Raw {
	t.Helper()
	var backends []router.Backend
	for _, s := range shards {
		backends = append(backends, s)
	}
	r := router.New(backends, router.Options{ShardKeys: map[string]string{"app.users": "userId"}})
	reply := r.Handle(context.Background(), router.Request{Command: mustDoc(append(cmd, bson.E{Key: "$db", Value: "app"}))})
	if ok, _ := bson.Raw(reply).Lookup("ok").AsInt64OK(); ok != 1 {
		t.Fatalf("%v: %v", cmd, bson.Raw(reply))
	}
	if cmd[0].Key == "aggregate" {
		return bson.Raw(reply).Lookup("cursor", "firstBatch").Array().Index(0).Document()
	}
	return bson.Raw(reply)
}

func commandShards(replies ...bson.D) []*fake {
	var out []*fake
	for i, r := range replies {
		out = append(out, &fake{name: names[i], reply: r})
	}
	return out
}

func stageShards(docs ...[]bson.D) []*fake {
	var out []*fake
	for i, d := range docs {
		out = append(out, &fake{name: names[i], docs: d})
	}
	return out
}

func mongoStats(size, count, storage any, indexes bson.D, scaleType any) bson.D {
	return bson.D{{Key: "ns", Value: "app.users"}, {Key: "size", Value: size}, {Key: "count", Value: count},
		{Key: "avgObjSize", Value: int32(7)}, {Key: "numOrphanDocs", Value: int32(0)}, {Key: "storageSize", Value: storage},
		{Key: "freeStorageSize", Value: int32(4096)}, {Key: "capped", Value: false},
		{Key: "wiredTiger", Value: bson.D{{Key: "uri", Value: "x"}}}, {Key: "nindexes", Value: int32(len(indexes))},
		{Key: "indexDetails", Value: bson.D{}}, {Key: "indexBuilds", Value: bson.A{}}, {Key: "totalIndexSize", Value: int32(8192)},
		{Key: "indexSizes", Value: indexes}, {Key: "totalSize", Value: int64(3_000_000_000)}, {Key: "maxSize", Value: int32(1000)},
		{Key: "scaleFactor", Value: scaleType}, {Key: "ok", Value: 1.0}}
}

var zeros = bson.D{{Key: "ns", Value: "app.users"}, {Key: "size", Value: int32(0)}, {Key: "count", Value: int32(0)},
	{Key: "numOrphanDocs", Value: int32(0)}, {Key: "storageSize", Value: int32(0)}, {Key: "totalSize", Value: int32(0)},
	{Key: "nindexes", Value: int32(0)}, {Key: "totalIndexSize", Value: int32(0)}, {Key: "indexDetails", Value: bson.D{}},
	{Key: "indexSizes", Value: bson.D{}}, {Key: "scaleFactor", Value: int32(1)}, {Key: "ok", Value: 1.0}}

func docdbStats(count int32, size float64, frag bson.D, lastReset string, hits float64) bson.D {
	return bson.D{{Key: "ns", Value: "app.users"},
		{Key: "MVCCIdStats", Value: bson.D{{Key: "MVCCIdScale", Value: 0.01}}},
		{Key: "gcRuntimeStats", Value: bson.D{{Key: "numRuns", Value: int32(1)}}},
		{Key: "documentFragmentStats", Value: bson.D{{Key: "combinedStatsAvailability", Value: "N/A"}, {Key: "storageSegmentBase", Value: frag}}},
		{Key: "collScans", Value: 2.0}, {Key: "count", Value: count}, {Key: "size", Value: size}, {Key: "avgObjSize", Value: 1.0},
		{Key: "storageSize", Value: 49152.0}, {Key: "storageSizeStats", Value: bson.D{{Key: "storageSegmentBase", Value: 49152.0}}},
		{Key: "capped", Value: false}, {Key: "nindexes", Value: int32(1)}, {Key: "totalIndexSize", Value: 16384.0},
		{Key: "indexSizes", Value: bson.D{{Key: "_id_", Value: 16384.0}}},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedBytes", Value: 8192.0}, {Key: "unusedPercent", Value: 16.67}}},
		{Key: "compression", Value: bson.D{{Key: "enable", Value: true}, {Key: "algorithm", Value: "zstd"}, {Key: "compressor_stats",
			Value: bson.D{{Key: "input_bytes", Value: int64(300)}, {Key: "output_bytes", Value: int64(100)}, {Key: "compression_ratio", Value: 3.0}}}}},
		{Key: "cacheStats", Value: bson.D{{Key: "collBlksHit", Value: hits}, {Key: "collBlksRead", Value: 1.0}, {Key: "collHitRatio", Value: 9.0},
			{Key: "idxBlksHit", Value: 0.0}, {Key: "idxBlksRead", Value: 0.0}, {Key: "idxHitRatio", Value: 0.0}}},
		{Key: "idxScans", Value: 1.0}, {Key: "opCounter", Value: bson.D{{Key: "numDocsIns", Value: 3.0}}},
		{Key: "lastReset", Value: lastReset}, {Key: "ok", Value: int32(1)}}
}

var notFound = bson.D{{Key: "ok", Value: 0.0}, {Key: "code", Value: int32(10)}, {Key: "errmsg", Value: "Collection not found"}}

func frag(total, dead int32) bson.D {
	return bson.D{{Key: "totalDocFragmentsCount", Value: total}, {Key: "deadDocFragmentsCount", Value: dead},
		{Key: "deadDocFragmentsPercent", Value: 1.0}, {Key: "deadDocFragmentBytes", Value: int32(9)}}
}

func latency(ops int64, hist ...int64) bson.D {
	h := bson.A{}
	for i := 0; i < len(hist); i += 2 {
		h = append(h, bson.D{{Key: "micros", Value: hist[i]}, {Key: "count", Value: hist[i+1]}})
	}
	return bson.D{{Key: "histogram", Value: h}, {Key: "latency", Value: ops * 3}, {Key: "ops", Value: ops},
		{Key: "queryableEncryptionLatencyMicros", Value: int64(0)}}
}

func stageDoc(host string, sections ...bson.E) bson.D {
	return append(bson.D{{Key: "ns", Value: "app.users"}, {Key: "host", Value: host}, {Key: "localTime", Value: bson.DateTime(9)}},
		sections...)
}

// cases are replies of the shim over shards of both kinds, with the
// command and scale.
type testCase struct {
	name   string
	shards []*fake
	cmd    func(scale any) bson.D
	stage  bool
}

func collStats(scale any) bson.D {
	if scale == nil {
		return bson.D{{Key: "collStats", Value: "users"}}
	}
	return bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: scale}}
}

func collStatsStage(spec bson.D) func(any) bson.D {
	return func(scale any) bson.D {
		s := spec
		if scale != nil {
			s = append(bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: scale}}}}, spec...)
		}
		return bson.D{{Key: "aggregate", Value: "users"}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$collStats", Value: s}}}},
			{Key: "cursor", Value: bson.D{}}}
	}
}

func cases() []testCase {
	idx := bson.D{{Key: "_id_", Value: int32(4096)}, {Key: "userId_1", Value: int32(4096)}}
	idx2 := bson.D{{Key: "_id_", Value: int32(4096)}, {Key: "a_1", Value: int32(4096)}}
	storage := func(d bson.D) bson.D {
		var out bson.D
		for _, e := range d {
			if e.Key != "ns" && e.Key != "ok" {
				out = append(out, e)
			}
		}
		return out
	}
	m1 := mongoStats(int64(5_000_000_000), int32(10), int32(8192), idx, int32(1))
	m2 := mongoStats(int32(70), int32(9), int64(4_000_000_000), idx2, int32(1))
	d1 := docdbStats(100, 27200, frag(200, 2), "a", 5)
	d2 := docdbStats(3, 270, bson.D{{Key: "statsAvailability", Value: "N/A"}}, "b", 7)
	zero := docdbStats(0, 0, frag(0, 0), "a", 0)
	zero = editD(zero, []string{"compression"}, to(bson.D{{Key: "compressor_stats", Value: bson.D{
		{Key: "input_bytes", Value: int64(0)}, {Key: "output_bytes", Value: int64(0)}, {Key: "compression_ratio", Value: 1.0}}}}))
	return []testCase{
		{name: "MongoDB", shards: commandShards(m1, zeros, m2), cmd: collStats},
		{name: "DocumentDB", shards: commandShards(d1, notFound, d2), cmd: collStats},
		{name: "MongoDB, missing on cluster 1", shards: commandShards(zeros, m1, m2), cmd: collStats},
		{name: "DocumentDB zeros", shards: commandShards(zero, zero, notFound), cmd: collStats},
		{name: "MongoDB stage", shards: stageShards(
			[]bson.D{stageDoc("h1", bson.E{Key: "ns", Value: "app.users"}, bson.E{Key: "latencyStats", Value: bson.D{
				{Key: "reads", Value: latency(3, 8, 1, 16, 2)}, {Key: "writes", Value: latency(1, 4, 1)}}},
				bson.E{Key: "storageStats", Value: storage(m1)}, bson.E{Key: "count", Value: int32(10)},
				bson.E{Key: "queryExecStats", Value: bson.D{{Key: "collectionScans", Value: bson.D{{Key: "total", Value: int64(1)}}}}})},
			nil,
			[]bson.D{stageDoc("h3", bson.E{Key: "ns", Value: "app.users"}, bson.E{Key: "latencyStats", Value: bson.D{
				{Key: "reads", Value: latency(1, 4, 1, 16, 5)}, {Key: "writes", Value: latency(0)}}},
				bson.E{Key: "storageStats", Value: storage(m2)}, bson.E{Key: "count", Value: int32(9)},
				bson.E{Key: "queryExecStats", Value: bson.D{{Key: "collectionScans", Value: bson.D{{Key: "total", Value: int64(2)}}}}})}),
			cmd: collStatsStage(bson.D{{Key: "latencyStats", Value: bson.D{{Key: "histograms", Value: true}}}}), stage: true},
		{name: "DocumentDB stage", shards: stageShards(
			[]bson.D{stageDoc("h1", bson.E{Key: "storageStats", Value: append(storage(d1), bson.E{Key: "totalSize", Value: 65536.0},
				bson.E{Key: "scaleFactor", Value: int32(1)})},
				bson.E{Key: "queryExecStats", Value: bson.D{{Key: "idxScans", Value: 1.0}, {Key: "opCounter", Value: bson.D{{Key: "numDocsIns", Value: 1.0}}},
					{Key: "lastReset", Value: "x"}, {Key: "collectionScans", Value: bson.D{{Key: "total", Value: 2.0}}}}})},
			[]bson.D{stageDoc("h2", bson.E{Key: "storageStats", Value: append(storage(d2), bson.E{Key: "totalSize", Value: 65536.0},
				bson.E{Key: "scaleFactor", Value: int32(1)})},
				bson.E{Key: "queryExecStats", Value: bson.D{{Key: "idxScans", Value: 2.0}, {Key: "opCounter", Value: bson.D{{Key: "numDocsIns", Value: 1.0}}},
					{Key: "lastReset", Value: "x"}, {Key: "collectionScans", Value: bson.D{{Key: "total", Value: 2.0}}}}})},
			nil),
			cmd: collStatsStage(bson.D{{Key: "queryExecStats", Value: bson.D{}}}), stage: true},
	}
}

// TestCheckAcceptsTheShim checks that the shim's replies pass, for several
// scales.
func TestCheckAcceptsTheShim(t *testing.T) {
	for _, c := range cases() {
		unscaled := shim(t, c.shards, c.cmd(nil))
		if p := Check(unscaled, nil, names, 1, c.stage, "shardshim"); len(p) != 0 {
			t.Errorf("%s: %q", c.name, p)
		}
		for _, scale := range []int64{3, 1000} {
			scaled := shim(t, c.shards, c.cmd(scale))
			if p := Check(scaled, unscaled, names, scale, c.stage, "shardshim"); len(p) != 0 {
				t.Errorf("%s, scale %d: %q", c.name, scale, p)
			}
		}
	}
}

// edit returns doc with the value at path (dot-separated) replaced by f's
// result, or removed if f returns remove.
func edit(t *testing.T, doc bson.Raw, path string, f func(any) any) bson.Raw {
	t.Helper()
	var d bson.D
	if err := bson.Unmarshal(doc, &d); err != nil {
		t.Fatal(err)
	}
	b, err := bson.Marshal(editD(d, strings.Split(path, "."), f))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type removed struct{}

var remove = removed{}

func editD(d bson.D, path []string, f func(any) any) bson.D {
	var out bson.D
	for _, e := range d {
		if e.Key == path[0] {
			if len(path) > 1 {
				e.Value = editD(e.Value.(bson.D), path[1:], f)
			} else if e.Value = f(e.Value); e.Value == remove {
				continue
			}
		}
		out = append(out, e)
	}
	return out
}

func to(v any) func(any) any { return func(any) any { return v } }

// TestCheckDetectsDifferences changes the shim's replies in each way Check
// must report.
func TestCheckDetectsDifferences(t *testing.T) {
	cs := cases()
	mongo, docdb, zeros, mstage, dstage := cs[0], cs[1], cs[3], cs[4], cs[5]
	run := func(c testCase, scale int64) (bson.Raw, bson.Raw) {
		var s any
		if scale != 1 {
			s = scale
		}
		return shim(t, c.shards, c.cmd(s)), shim(t, c.shards, c.cmd(nil))
	}
	for _, m := range []struct {
		c       testCase
		scale   int64
		path    string
		f       func(any) any
		want    string
		inUnsc  bool // edit the unscaled reply
		raw     func(bson.Raw) bson.Raw
		host    string
		altName []string
	}{
		{c: mongo, scale: 1, path: "size", f: to(int64(1)), want: "rolled up"},
		{c: mongo, scale: 1000, path: "size", f: to(int32(4_999_999)), want: "rolled up"},
		{c: mongo, scale: 1, path: "count", f: to(int64(19)), want: "rolled up"},
		{c: mongo, scale: 1, path: "avgObjSize", f: to(int32(1)), want: "rolled up"},
		{c: mongo, scale: 1, path: "nindexes", f: to(int32(2)), want: "rolled up"},
		{c: mongo, scale: 1, path: "capped", f: to(true), want: "rolled up"},
		{c: mongo, scale: 3, path: "scaleFactor", f: to(int32(1)), want: "rolled up"},
		{c: mongo, scale: 1, path: "indexSizes.a_1", f: to(remove), want: "rolled up"},
		{c: mongo, scale: 1, path: "wiredTiger", f: to(remove), want: "rolled up", raw: func(r bson.Raw) bson.Raw {
			var d bson.D
			bson.Unmarshal(r, &d)
			return bson.Raw(mustDoc(append(bson.D{{Key: "wiredTiger", Value: bson.D{}}}, d...)))
		}},
		{c: mongo, scale: 1, path: "ns", f: to(remove), want: "rolled up"},
		{c: mongo, scale: 1, path: "sharded", f: to(false), want: "sharded is false"},
		{c: mongo, scale: 1, path: "ok", f: to(remove), want: "want them to end with [sharded shards ok]"},
		{c: mongo, scale: 1, path: "shards.c2", f: to(remove), want: "shards holds [c1 c3]"},
		{c: mongo, scale: 1000, path: "shards.c1.size", f: to(int64(5_000_000)), want: "shards.c1: size is"},
		{c: mongo, scale: 1000, path: "shards.c1.maxSize", f: to(int32(1000)), want: "shards.c1: maxSize is"},
		{c: mongo, scale: 1000, path: "shards.c3.scaleFactor", f: to(int64(1000)), want: "shards.c3: scaleFactor is"},
		{c: mongo, scale: 1000, path: "shards.c3.totalSize", f: to(int32(3_000_001)), want: "shards.c3: totalSize is"},
		{c: mongo, scale: 1000, path: "shards.c3.capped", f: to(remove), want: `"" has the fields`},
		{c: mongo, scale: 1000, path: "shards.c3.indexSizes.a_1", f: to(int32(0)), want: "shards.c3: indexSizes.a_1 is"},
		{c: mongo, scale: 1000, path: "shards.c3.size", f: to("x"), want: "rolled up", inUnsc: true},
		{c: docdb, scale: 1, path: "cacheStats.collHitRatio", f: to(9.0), want: "rolled up"},
		{c: docdb, scale: 1, path: "compression.compressor_stats.compression_ratio", f: to(2.0), want: "rolled up"},
		{c: docdb, scale: 1, path: "unusedStorageSize.unusedPercent", f: to(16.67), want: "rolled up"},
		{c: docdb, scale: 1, path: "documentFragmentStats.storageSegmentBase.deadDocFragmentsPercent", f: to(5.0), want: "rolled up"},
		{c: docdb, scale: 1, path: "lastReset", f: to("a"), want: "rolled up", raw: func(r bson.Raw) bson.Raw { return r }},
		{c: docdb, scale: 1, path: "compression.algorithm", f: to(remove), want: "rolled up"},
		{c: docdb, scale: 1, path: "MVCCIdStats.MVCCIdScale", f: to(0.02), want: "rolled up"},
		{c: docdb, scale: 7, path: "storageSizeStats.storageSegmentBase", f: to(1.0), want: "rolled up"},
		{c: docdb, scale: 7, path: "shards.c1.size", f: to(27200.0), want: "shards.c1: size is"},
		{c: docdb, scale: 1, path: "avgObjSize", f: to(1.0), want: "rolled up"},
		{c: docdb, scale: 1, path: "opCounter.numDocsIns", f: to(3.0), want: "rolled up"},
		{c: zeros, scale: 1, path: "avgObjSize", f: to(1.0), want: "rolled up"},
		{c: zeros, scale: 1, path: "compression.compressor_stats.compression_ratio", f: to(0.0), want: "rolled up"},
		{c: zeros, scale: 1, path: "cacheStats.idxHitRatio", f: to(1.0), want: "rolled up"},
		{c: mstage, scale: 1, path: "latencyStats.reads.histogram", f: to(bson.A{}), want: "rolled up"},
		{c: mstage, scale: 1, path: "latencyStats.reads.ops", f: to(int64(3)), want: "rolled up"},
		{c: mstage, scale: 1, path: "host", f: to("h1"), want: "rolled up"},
		{c: mstage, scale: 1, path: "localTime", f: to(1), want: "localTime is"},
		{c: mstage, scale: 1, path: "count", f: to(int32(10)), want: "rolled up"},
		{c: mstage, scale: 1, path: "shards", f: to(remove), want: "want them to end with [shards]"},
		{c: mstage, scale: 1000, path: "storageStats.size", f: to(int32(0)), want: "rolled up"},
		{c: mstage, scale: 1, path: "queryExecStats.collectionScans.total", f: to(int64(1)), want: "rolled up"},
		{c: mstage, scale: 1, path: "ns", f: to("x"), want: "rolled up", host: "other"},
		{c: dstage, scale: 7, path: "storageStats.totalSize", f: to(1.0), want: "rolled up"},
		{c: dstage, scale: 7, path: "shards.c2.storageStats.totalSize", f: to(2.0), want: "shards.c2: storageStats.totalSize is"},
		{c: dstage, scale: 1, path: "queryExecStats.idxScans", f: to(1.0), want: "rolled up"},
		{c: dstage, scale: 1, path: "queryExecStats.lastReset", f: to(remove), want: "rolled up"},
		{c: dstage, scale: 1, path: "storageStats.documentFragmentStats.storageSegmentBase.statsAvailability", f: to("N/A"),
			want: "rolled up", raw: func(r bson.Raw) bson.Raw { return r }},
		{c: dstage, scale: 1, path: "ns", f: to("x"), want: "shards holds [c1 c2 c3]", altName: []string{"x"}},
		{c: dstage, scale: 1, path: "ns", f: to("x"), want: "too few bytes", raw: func(bson.Raw) bson.Raw { return bson.Raw{1, 2} }},
	} {
		scaled, unscaled := run(m.c, m.scale)
		if m.scale == 1 {
			unscaled = nil
		}
		target := &scaled
		if m.inUnsc {
			target = &unscaled
		}
		if m.raw != nil {
			*target = m.raw(*target)
			if m.path == "lastReset" || strings.HasSuffix(m.path, "statsAvailability") {
				// The shim leaves out values that differ; add one.
				var d bson.D
				bson.Unmarshal(*target, &d)
				if m.c.stage {
					d = editD(d, []string{"storageStats"}, func(v any) any {
						sd := v.(bson.D)
						sb := editD(sd, []string{"documentFragmentStats"}, func(v any) any {
							return append(v.(bson.D), bson.E{Key: "storageSegmentBase", Value: bson.D{{Key: "statsAvailability", Value: "N/A"}}})
						})
						return sb
					})
				} else {
					d = append(bson.D{{Key: "lastReset", Value: "a"}}, d...)
				}
				*target = bson.Raw(mustDoc(d))
			}
		} else {
			*target = edit(t, *target, m.path, m.f)
		}
		host := "shardshim"
		if m.host != "" {
			host = m.host
		}
		n := names
		if m.altName != nil {
			n = m.altName
		}
		p := Check(scaled, unscaled, n, m.scale, m.c.stage, host)
		if !strings.Contains(strings.Join(p, "\n"), m.want) {
			t.Errorf("%s %s (scale %d): want %q, got %q", m.c.name, m.path, m.scale, m.want, p)
		}
	}
}

func TestNum(t *testing.T) {
	v := func(x any) bson.RawValue {
		typ, data, _ := bson.MarshalValue(x)
		return bson.RawValue{Type: typ, Value: data}
	}
	for _, c := range []struct {
		terms []any
		want  any
	}{
		{[]any{int32(math.MaxInt32), int32(1)}, int64(math.MaxInt32) + 1},
		{[]any{int32(math.MinInt32), int32(-1)}, int64(math.MinInt32) - 1},
		{[]any{int64(math.MaxInt64), int32(1)}, float64(math.MaxInt64) + 1},
		{[]any{int64(math.MinInt64), int64(-1)}, float64(math.MinInt64) - 1},
		{[]any{1.5, int64(2), int32(1)}, 4.5},
		{[]any{int32(1), int64(2)}, int64(3)},
		{[]any{int32(0), int64(0)}, int64(0)},
	} {
		var n num
		for _, x := range c.terms {
			if !n.add(v(x)) {
				t.Fatalf("%v", x)
			}
		}
		if got := n.value(); fmt.Sprintf("%T %v", got, got) != fmt.Sprintf("%T %v", c.want, c.want) {
			t.Errorf("%v: %T %v, want %T %v", c.terms, got, got, c.want, c.want)
		}
	}
	if (&num{}).add(v("x")) {
		t.Error("a string is a number")
	}
	if got := (num{t: bson.TypeInt64, i: 3_000_000_000}).scaled(1).value(); got != int64(3_000_000_000) {
		t.Errorf("scaled: %T %v", got, got)
	}
	if typeFor(math.MinInt32-1) != bson.TypeInt64 || typeFor(math.MinInt32) != bson.TypeInt32 {
		t.Error("typeFor")
	}
}

// TestCheckAcceptsEdgeCases runs the shim over replies with missing and
// odd fields, which both must treat alike.
func TestCheckAcceptsEdgeCases(t *testing.T) {
	partial := bson.D{{Key: "count", Value: int32(0)}, {Key: "avgObjSize", Value: int32(0)}, {Key: "nindexes", Value: int32(1)},
		{Key: "indexSizes", Value: "none"}, {Key: "bogus", Value: 1}, {Key: "maxSize", Value: "x"},
		{Key: "cacheStats", Value: bson.D{{Key: "collHitRatio", Value: 5.0}, {Key: "idxBlksHit", Value: 1.0}, {Key: "idxHitRatio", Value: 5.0}}},
		{Key: "compression", Value: bson.D{{Key: "compressor_stats", Value: bson.D{{Key: "compression_ratio", Value: 2.0}}}}},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedPercent", Value: 1.0}}},
		{Key: "documentFragmentStats", Value: bson.D{{Key: "storageSegmentBase", Value: bson.D{{Key: "deadDocFragmentsPercent", Value: 1.0}}}}},
		{Key: "ok", Value: 1.0}}
	doubleSize := bson.D{{Key: "size", Value: 10.0}, {Key: "count", Value: int32(3)}, {Key: "avgObjSize", Value: int32(3)}, {Key: "ok", Value: 1.0}}
	for _, c := range []testCase{
		{name: "partial", shards: commandShards(partial, partial, partial), cmd: collStats},
		{name: "double size", shards: commandShards(doubleSize, doubleSize, doubleSize), cmd: collStats},
		{name: "stage fields", shards: stageShards([]bson.D{stageDoc("h", bson.E{Key: "shard", Value: "x"},
			bson.E{Key: "storageStats", Value: partial[:len(partial)-1]})}, nil, nil), cmd: collStatsStage(bson.D{}), stage: true},
	} {
		unscaled := shim(t, c.shards, c.cmd(nil))
		if p := Check(unscaled, nil, names, 1, c.stage, "shardshim"); len(p) != 0 {
			t.Errorf("%s: %q", c.name, p)
		}
		scaled := shim(t, c.shards, c.cmd(int64(2)))
		if p := Check(scaled, unscaled, names, 2, c.stage, "shardshim"); len(p) != 0 {
			t.Errorf("%s, scaled: %q", c.name, p)
		}
	}
}
