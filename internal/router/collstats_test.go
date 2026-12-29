package router

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// replies makes every shard reply to RunCommand with its reply in r, and
// returns nothing.
func replies(h *harness, r ...bson.D) {
	for i, s := range h.shards {
		s.run = func(int, bsoncore.Document) (bsoncore.Document, error) { return mustDoc(r[i]), nil }
	}
}

// batches makes every shard reply to Find with a cursor holding its
// documents in docs, or with its reply in errs if that is set.
func batches(h *harness, docs [][]bson.D, errs ...bson.D) {
	for i, s := range h.shards {
		s.find = func(bsoncore.Document) (bsoncore.Document, error) {
			if i < len(errs) && errs[i] != nil {
				return mustDoc(errs[i]), nil
			}
			batch := bson.A{}
			for _, d := range docs[i] {
				batch = append(batch, d)
			}
			return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: batch}, {Key: "id", Value: int64(0)},
				{Key: "ns", Value: "app.users"}}}, {Key: "ok", Value: 1.0}}), nil
		}
	}
}

var (
	wiredTiger   = bson.D{{Key: "uri", Value: "statistics:table:collection-1"}, {Key: "cache", Value: bson.D{{Key: "bytes", Value: int32(5)}}}}
	indexDetails = bson.D{{Key: "_id_", Value: bson.D{{Key: "uri", Value: "statistics:table:index-2"}}}}
	clusterTime  = bson.D{{Key: "clusterTime", Value: bson.Timestamp{T: 1}}}
)

// mongoCollStats is a MongoDB 8.0 collStats reply (or $collStats
// storageStats document, without ns and ok) with the given sizes.
func mongoCollStats(size, count, storage, free any, indexes bson.D, total any, scale int32) bson.D {
	totalIndex := int64(0)
	for _, e := range indexes {
		n, _ := bsonutil.AsInt64(bsoncore.Value{Type: bsoncore.Type(typeOf(e.Value)), Data: dataOf(e.Value)})
		totalIndex += n
	}
	avg := int64(0)
	s, _ := bsonutil.AsInt64(bsoncore.Value{Type: bsoncore.Type(typeOf(size)), Data: dataOf(size)})
	c, _ := bsonutil.AsInt64(bsoncore.Value{Type: bsoncore.Type(typeOf(count)), Data: dataOf(count)})
	if c > 0 {
		avg = s / c
	}
	return bson.D{{Key: "ns", Value: "app.users"}, {Key: "size", Value: size}, {Key: "count", Value: count},
		{Key: "avgObjSize", Value: int32(avg)}, {Key: "numOrphanDocs", Value: int32(0)}, {Key: "storageSize", Value: storage},
		{Key: "freeStorageSize", Value: free}, {Key: "capped", Value: false}, {Key: "wiredTiger", Value: wiredTiger},
		{Key: "nindexes", Value: int32(len(indexes))}, {Key: "indexDetails", Value: indexDetails},
		{Key: "indexBuilds", Value: bson.A{}}, {Key: "totalIndexSize", Value: int32(totalIndex)},
		{Key: "indexSizes", Value: indexes}, {Key: "totalSize", Value: total}, {Key: "scaleFactor", Value: scale},
		{Key: "ok", Value: 1.0}, {Key: "$clusterTime", Value: clusterTime}, {Key: "operationTime", Value: bson.Timestamp{T: 1}}}
}

func typeOf(v any) byte {
	t, _, _ := bson.MarshalValue(v)
	return byte(t)
}

func dataOf(v any) []byte {
	_, d, _ := bson.MarshalValue(v)
	return d
}

// without returns d without the named fields.
func without(d bson.D, keys ...string) bson.D {
	var out bson.D
	for _, e := range d {
		drop := false
		for _, k := range keys {
			drop = drop || e.Key == k
		}
		if !drop {
			out = append(out, e)
		}
	}
	return out
}

// set returns d with field k (a path) set to v.
func set(d bson.D, path string, v any) bson.D {
	k, rest, nested := strings.Cut(path, ".")
	out := append(bson.D(nil), d...)
	for i := range out {
		if out[i].Key == k {
			if nested {
				out[i].Value = set(out[i].Value.(bson.D), rest, v)
			} else {
				out[i].Value = v
			}
		}
	}
	return out
}

// sentCommands returns the commands shard i received.
func sentCommands(h *harness, i int) []bsoncore.Document {
	var out []bsoncore.Document
	for _, c := range h.shards[i].calls() {
		out = append(out, c.cmd)
	}
	return out
}

func idx(kv ...any) bson.D {
	var d bson.D
	for i := 0; i < len(kv); i += 2 {
		d = append(d, bson.E{Key: kv[i].(string), Value: kv[i+1]})
	}
	return d
}

// The collection is on every shard, the third holds more than 2^31 bytes.
func mongoShards() []bson.D {
	return []bson.D{
		mongoCollStats(int32(2860), int32(20), int32(4096), int32(0), idx("_id_", int32(4096), "userId_1", int32(20480)), int32(28672), 1),
		mongoCollStats(int32(5790), int32(30), int32(4096), int32(8192), idx("_id_", int32(4096), "userId_1", int32(20480)), int32(28672), 1),
		mongoCollStats(int64(3_000_000_000), int32(40), int64(2_200_000_000), int32(0),
			idx("_id_", int32(4096), "extra_1", int32(8192), "userId_1", int32(20480)), int64(2_200_032_768), 1),
	}
}

// breakdownEntry is a reply as it appears under shards: without ok and the
// fields that describe the server.
func breakdownEntry(d bson.D) bson.D {
	return without(d, "ok", "$clusterTime", "operationTime")
}

func TestCollStatsMongoDB(t *testing.T) {
	h := newHarness(t)
	shards := mongoShards()
	replies(h, shards...)
	r := h.do(bson.D{{Key: "collStats", Value: "users"}})
	size := int64(2860 + 5790 + 3_000_000_000)
	wantDoc(t, "collStats", r, bson.D{{Key: "ns", Value: "app.users"}, {Key: "size", Value: size},
		{Key: "count", Value: int32(90)}, {Key: "avgObjSize", Value: int32(size / 90)}, {Key: "numOrphanDocs", Value: int32(0)},
		{Key: "storageSize", Value: int64(4096 + 4096 + 2_200_000_000)}, {Key: "freeStorageSize", Value: int32(8192)},
		{Key: "capped", Value: false}, {Key: "nindexes", Value: int32(3)},
		{Key: "totalIndexSize", Value: int32(3*24576 + 8192)},
		{Key: "indexSizes", Value: idx("_id_", int32(3*4096), "extra_1", int32(8192), "userId_1", int32(3*20480))},
		{Key: "totalSize", Value: int64(2*28672 + 2_200_032_768)}, {Key: "scaleFactor", Value: int32(1)},
		{Key: "sharded", Value: true}, {Key: "shards", Value: bson.D{{Key: "s1", Value: breakdownEntry(shards[0])},
			{Key: "s2", Value: breakdownEntry(shards[1])}, {Key: "s3", Value: breakdownEntry(shards[2])}}},
		{Key: "ok", Value: 1.0}})
	for i := range h.shards {
		wantDoc(t, "sent", sentCommands(h, i)[0], bson.D{{Key: "collStats", Value: "users"}})
	}

	// With a scale, the sums are scaled once, and every entry is what the
	// shard returns for that scale: integers are truncated, and take the
	// smallest type that holds them.
	r = h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 1000}, {Key: "comment", Value: "c"}})
	scaled := func(d bson.D, size, storage, free, total any, indexes bson.D) bson.D {
		d = breakdownEntry(d)
		d = set(set(set(set(d, "size", size), "storageSize", storage), "freeStorageSize", free), "totalSize", total)
		return set(set(d, "indexSizes", indexes), "scaleFactor", int32(1000))
	}
	e1 := set(scaled(shards[0], int32(2), int32(4), int32(0), int32(28), idx("_id_", int32(4), "userId_1", int32(20))), "totalIndexSize", int32(24))
	e2 := set(scaled(shards[1], int32(5), int32(4), int32(8), int32(28), idx("_id_", int32(4), "userId_1", int32(20))), "totalIndexSize", int32(24))
	e3 := set(scaled(shards[2], int32(3_000_000), int32(2_200_000), int32(0), int32(2_200_032),
		idx("_id_", int32(4), "extra_1", int32(8), "userId_1", int32(20))), "totalIndexSize", int32(32))
	wantDoc(t, "scaled", r, bson.D{{Key: "ns", Value: "app.users"}, {Key: "size", Value: int32(size / 1000)},
		{Key: "count", Value: int32(90)}, {Key: "avgObjSize", Value: int32(size / 90)}, {Key: "numOrphanDocs", Value: int32(0)},
		{Key: "storageSize", Value: int32((4096 + 4096 + 2_200_000_000) / 1000)}, {Key: "freeStorageSize", Value: int32(8)},
		{Key: "capped", Value: false}, {Key: "nindexes", Value: int32(3)},
		{Key: "totalIndexSize", Value: int32((3*24576 + 8192) / 1000)},
		{Key: "indexSizes", Value: idx("_id_", int32(12), "extra_1", int32(8), "userId_1", int32(61))},
		{Key: "totalSize", Value: int32((2*28672 + 2_200_032_768) / 1000)}, {Key: "scaleFactor", Value: int32(1000)},
		{Key: "sharded", Value: true}, {Key: "shards", Value: bson.D{{Key: "s1", Value: e1}, {Key: "s2", Value: e2}, {Key: "s3", Value: e3}}},
		{Key: "ok", Value: 1.0}})
	for i := range h.shards {
		wantDoc(t, "sent scaled", sentCommands(h, i)[1], bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: int32(1)},
			{Key: "comment", Value: "c"}})
	}
}

// docdbCollStats is an Amazon DocumentDB 8.0 collStats reply.
func docdbCollStats(count int32, size, storage float64, indexes bson.D, unused float64, frags bson.D,
	in, out, ops int64, hit, read, ihit, iread float64, lastReset string) bson.D {
	totalIndex := 0.0
	for _, e := range indexes {
		totalIndex += e.Value.(float64)
	}
	return bson.D{{Key: "ns", Value: "app.users"},
		{Key: "MVCCIdStats", Value: bson.D{{Key: "MVCCIdScale", Value: 0.01}, {Key: "storageSegmentBase", Value: bson.D{{Key: "MVCCIdScale", Value: 0.01}}}}},
		{Key: "gcRuntimeStats", Value: bson.D{{Key: "numRuns", Value: int32(1)}}},
		{Key: "documentFragmentStats", Value: bson.D{{Key: "combinedStatsAvailability", Value: "N/A"}, {Key: "storageSegmentBase", Value: frags}}},
		{Key: "collScans", Value: 2.0}, {Key: "count", Value: count}, {Key: "size", Value: size},
		{Key: "avgObjSize", Value: size / float64(max(count, 1))}, {Key: "storageSize", Value: storage},
		{Key: "storageSizeStats", Value: bson.D{{Key: "storageSegmentBase", Value: storage}}}, {Key: "capped", Value: false},
		{Key: "nindexes", Value: int32(len(indexes))}, {Key: "totalIndexSize", Value: totalIndex}, {Key: "indexSizes", Value: indexes},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedBytes", Value: unused}, {Key: "unusedPercent", Value: math.Round(10000*unused/storage) / 100},
			{Key: "storageSegmentBase", Value: bson.D{{Key: "unusedBytes", Value: unused}, {Key: "unusedPercent", Value: math.Floor(100 * unused / storage)}}}}},
		{Key: "compression", Value: bson.D{{Key: "enable", Value: true}, {Key: "threshold", Value: int32(128)}, {Key: "algorithm", Value: "zstd"},
			{Key: "usingDictionary", Value: false}, {Key: "compressor_stats", Value: bson.D{{Key: "input_bytes", Value: in},
				{Key: "output_bytes", Value: out}, {Key: "compression_operations", Value: ops}, {Key: "compression_ratio", Value: 3.081}}}}},
		{Key: "cacheStats", Value: bson.D{{Key: "collBlksHit", Value: hit}, {Key: "collBlksRead", Value: read}, {Key: "collHitRatio", Value: 99.0},
			{Key: "idxBlksHit", Value: ihit}, {Key: "idxBlksRead", Value: iread}, {Key: "idxHitRatio", Value: 97.1699}}},
		{Key: "idxScans", Value: 1.0},
		{Key: "opCounter", Value: bson.D{{Key: "numDocsIns", Value: float64(count)}, {Key: "numDocsUpd", Value: 0.0}, {Key: "numDocsDel", Value: 1.0}}},
		{Key: "lastReset", Value: lastReset}, {Key: "ok", Value: int32(1)}, {Key: "operationTime", Value: bson.Timestamp{T: 1}}}
}

func frags(total, dead int32, bytes int32) bson.D {
	return bson.D{{Key: "totalDocFragmentsCount", Value: total}, {Key: "deadDocFragmentsCount", Value: dead},
		{Key: "deadDocFragmentsPercent", Value: 100 * float64(dead) / float64(total)}, {Key: "deadDocFragmentBytes", Value: bytes}}
}

var collectionNotFound = bson.D{{Key: "ok", Value: 0.0}, {Key: "operationTime", Value: bson.Timestamp{T: 1}},
	{Key: "code", Value: int32(10)}, {Key: "errmsg", Value: "Collection not found"}}

func TestCollStatsDocumentDB(t *testing.T) {
	h := newHarness(t)
	s1 := docdbCollStats(100, 27200, 49152, idx("_id_", 16384.0, "userId_1", 16384.0), 0, frags(200, 0, 0),
		26800, 8699, 100, 205, 0, 103, 3, "2026-12-28 16:28:09.78752+00")
	s2 := docdbCollStats(150, 40800, 57344, idx("_id_", 16384.0, "userId_1", 24576.0), 8192, frags(300, 100, 4000),
		40200, 13040, 150, 309, 1, 153, 3, "2026-12-28 16:28:09.822691+00")
	replies(h, s1, s2, collectionNotFound)
	r := h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 7}})
	storage := 49152.0 + 57344
	wantDoc(t, "collStats", r, bson.D{{Key: "ns", Value: "app.users"},
		{Key: "MVCCIdStats", Value: bson.D{{Key: "MVCCIdScale", Value: 0.01}, {Key: "storageSegmentBase", Value: bson.D{{Key: "MVCCIdScale", Value: 0.01}}}}},
		{Key: "gcRuntimeStats", Value: bson.D{{Key: "numRuns", Value: int32(2)}}},
		{Key: "documentFragmentStats", Value: bson.D{{Key: "combinedStatsAvailability", Value: "N/A"},
			{Key: "storageSegmentBase", Value: bson.D{{Key: "totalDocFragmentsCount", Value: int32(500)}, {Key: "deadDocFragmentsCount", Value: int32(100)},
				{Key: "deadDocFragmentsPercent", Value: 20.0}, {Key: "deadDocFragmentBytes", Value: int32(4000)}}}}},
		{Key: "collScans", Value: 4.0}, {Key: "count", Value: int32(250)}, {Key: "size", Value: (27200.0 + 40800) / 7},
		{Key: "avgObjSize", Value: (27200.0 + 40800) / 250}, {Key: "storageSize", Value: storage / 7},
		{Key: "storageSizeStats", Value: bson.D{{Key: "storageSegmentBase", Value: storage / 7}}}, {Key: "capped", Value: false},
		{Key: "nindexes", Value: int32(2)}, {Key: "totalIndexSize", Value: (32768.0 + 40960) / 7},
		{Key: "indexSizes", Value: idx("_id_", 32768.0/7, "userId_1", 40960.0/7)},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedBytes", Value: 8192.0}, {Key: "unusedPercent", Value: 100 * 8192 / storage},
			{Key: "storageSegmentBase", Value: bson.D{{Key: "unusedBytes", Value: 8192.0}}}}},
		{Key: "compression", Value: bson.D{{Key: "enable", Value: true}, {Key: "threshold", Value: int32(128)}, {Key: "algorithm", Value: "zstd"},
			{Key: "usingDictionary", Value: false}, {Key: "compressor_stats", Value: bson.D{{Key: "input_bytes", Value: int64(67000)},
				{Key: "output_bytes", Value: int64(21739)}, {Key: "compression_operations", Value: int64(250)},
				{Key: "compression_ratio", Value: 67000.0 / 21739}}}}},
		{Key: "cacheStats", Value: bson.D{{Key: "collBlksHit", Value: 514.0}, {Key: "collBlksRead", Value: 1.0},
			{Key: "collHitRatio", Value: 100 * 514.0 / 515}, {Key: "idxBlksHit", Value: 256.0}, {Key: "idxBlksRead", Value: 6.0},
			{Key: "idxHitRatio", Value: 100 * 256.0 / 262}}},
		{Key: "idxScans", Value: 2.0},
		{Key: "opCounter", Value: bson.D{{Key: "numDocsIns", Value: 250.0}, {Key: "numDocsUpd", Value: 0.0}, {Key: "numDocsDel", Value: 2.0}}},
		// lastReset differs, so it is in the entries only.
		{Key: "sharded", Value: true},
		{Key: "shards", Value: bson.D{
			{Key: "s1", Value: set(set(set(set(set(set(set(breakdownEntry(s1), "size", 27200.0/7), "storageSize", 49152.0/7),
				"storageSizeStats.storageSegmentBase", 49152.0/7), "totalIndexSize", 32768.0/7), "indexSizes._id_", 16384.0/7),
				"indexSizes.userId_1", 16384.0/7), "unusedStorageSize.unusedBytes", 0.0)},
			{Key: "s2", Value: set(set(set(set(set(set(breakdownEntry(s2), "size", 40800.0/7), "storageSize", 57344.0/7),
				"storageSizeStats.storageSegmentBase", 57344.0/7), "totalIndexSize", 40960.0/7), "indexSizes._id_", 16384.0/7),
				"indexSizes.userId_1", 24576.0/7)},
			{Key: "s3", Value: bson.D{}}}},
		{Key: "ok", Value: int32(1)}})

	// The common values: a shard that disagrees, or lacks the field, leaves
	// them out.
	s2 = set(set(s2, "compression.algorithm", "lz4"), "lastReset", s1[19].Value)
	replies(h, s1, without(s2, "MVCCIdStats"), s1)
	r = h.do(bson.D{{Key: "collStats", Value: "users"}})
	compression, _ := bson.Raw(r).Lookup("compression").Document().Elements()
	// The fields of a sub-document are combined over the shards that
	// return it.
	if v := bson.Raw(r).Lookup("lastReset"); len(compression) != 4 || v.StringValue() != s1[19].Value ||
		!bson.Raw(r).Lookup("MVCCIdStats").Equal(bson.Raw(mustDoc(s1)).Lookup("MVCCIdStats")) {
		t.Errorf("common values: %v", bson.Raw(r))
	}

	// Without fragment statistics on a shard, only the others are summed,
	// and the availability is common.
	na := bson.D{{Key: "statsAvailability", Value: "N/A"}}
	replies(h, set(s1, "documentFragmentStats.storageSegmentBase", na), set(s1, "documentFragmentStats.storageSegmentBase", na), s2)
	r = h.do(bson.D{{Key: "collStats", Value: "users"}})
	got, _ := bson.Raw(r).LookupErr("documentFragmentStats", "storageSegmentBase")
	wantDoc(t, "fragments", bsoncore.Document(got.Document()), bson.D{{Key: "totalDocFragmentsCount", Value: int32(300)},
		{Key: "deadDocFragmentsCount", Value: int32(100)}, {Key: "deadDocFragmentsPercent", Value: 100.0 / 3}, {Key: "deadDocFragmentBytes", Value: int32(4000)}})
	replies(h, set(s1, "documentFragmentStats.storageSegmentBase", na), set(s1, "documentFragmentStats.storageSegmentBase", na), collectionNotFound)
	r = h.do(bson.D{{Key: "collStats", Value: "users"}})
	got, _ = bson.Raw(r).LookupErr("documentFragmentStats", "storageSegmentBase")
	wantDoc(t, "no fragments", bsoncore.Document(got.Document()), na)
}

// Ratios of zero are 0, and a compression ratio without output is 1, as
// DocumentDB reports them. A ratio whose components are missing is left out.
func TestCollStatsRatios(t *testing.T) {
	h := newHarness(t)
	empty := docdbCollStats(0, 0, 0, idx("_id_", 0.0), 0, frags(0, 0, 0), 0, 0, 0, 0, 0, 0, 0, "x")
	empty = set(set(set(set(empty, "documentFragmentStats.storageSegmentBase.deadDocFragmentsPercent", 0.0),
		"unusedStorageSize.unusedPercent", 0.0), "unusedStorageSize.storageSegmentBase.unusedPercent", 0.0), "avgObjSize", 0.0)
	replies(h, empty, empty, empty)
	r := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}}))
	for path, want := range map[string]float64{"avgObjSize": 0, "unusedStorageSize.unusedPercent": 0,
		"documentFragmentStats.storageSegmentBase.deadDocFragmentsPercent": 0, "compression.compressor_stats.compression_ratio": 1,
		"cacheStats.collHitRatio": 0, "cacheStats.idxHitRatio": 0} {
		if v, err := r.LookupErr(strings.Split(path, ".")...); err != nil || v.Type != bson.TypeDouble || v.Double() != want {
			t.Errorf("%s: %v, want %v", path, v, want)
		}
	}
	partial := bson.D{{Key: "count", Value: int32(1)}, {Key: "cacheStats", Value: bson.D{{Key: "collHitRatio", Value: 5.0},
		{Key: "idxBlksHit", Value: 1.0}, {Key: "idxHitRatio", Value: 5.0}}},
		{Key: "compression", Value: bson.D{{Key: "compressor_stats", Value: bson.D{{Key: "compression_ratio", Value: 2.0}}}}},
		{Key: "unusedStorageSize", Value: bson.D{{Key: "unusedPercent", Value: 1.0}}},
		{Key: "documentFragmentStats", Value: bson.D{{Key: "storageSegmentBase", Value: bson.D{{Key: "deadDocFragmentsPercent", Value: 1.0}}}}},
		{Key: "ok", Value: int32(1)}}
	replies(h, partial, partial, partial)
	wantDoc(t, "partial", h.do(bson.D{{Key: "collStats", Value: "users"}}), bson.D{{Key: "count", Value: int32(3)},
		{Key: "cacheStats", Value: bson.D{{Key: "idxBlksHit", Value: 3.0}}},
		{Key: "compression", Value: bson.D{{Key: "compressor_stats", Value: bson.D{}}}},
		{Key: "unusedStorageSize", Value: bson.D{}},
		{Key: "documentFragmentStats", Value: bson.D{{Key: "storageSegmentBase", Value: bson.D{}}}},
		{Key: "sharded", Value: true}, {Key: "shards", Value: bson.D{{Key: "s1", Value: without(partial, "ok")},
			{Key: "s2", Value: without(partial, "ok")}, {Key: "s3", Value: without(partial, "ok")}}}, {Key: "ok", Value: int32(1)}})
}

// The fields are those of every shard's reply, in the order of the
// reply with the most fields, with the fields only other shards return
// after the fields they follow there. MongoDB's reply for a missing
// collection lacks avgObjSize, capped and other fields, and has totalSize
// in another place.
func TestCollStatsFieldOrder(t *testing.T) {
	h := newHarness(t)
	missing := bson.D{{Key: "ns", Value: "app.users"}, {Key: "size", Value: int32(0)}, {Key: "count", Value: int32(0)},
		{Key: "numOrphanDocs", Value: int32(0)}, {Key: "storageSize", Value: int32(0)}, {Key: "totalSize", Value: int32(0)},
		{Key: "nindexes", Value: int32(0)}, {Key: "totalIndexSize", Value: int32(0)}, {Key: "indexDetails", Value: bson.D{}},
		{Key: "indexSizes", Value: bson.D{}}, {Key: "scaleFactor", Value: int32(1)}, {Key: "ok", Value: 1.0}}
	present := mongoCollStats(int32(100), int32(4), int32(4096), int32(0), idx("_id_", int32(4096)), int32(8192), 1)
	replies(h, missing, present, missing)
	wantDoc(t, "order", h.do(bson.D{{Key: "collStats", Value: "users"}}), bson.D{{Key: "ns", Value: "app.users"},
		{Key: "size", Value: int32(100)}, {Key: "count", Value: int32(4)}, {Key: "avgObjSize", Value: int32(25)},
		{Key: "numOrphanDocs", Value: int32(0)}, {Key: "storageSize", Value: int32(4096)}, {Key: "freeStorageSize", Value: int32(0)},
		{Key: "capped", Value: false}, {Key: "nindexes", Value: int32(1)},
		{Key: "totalIndexSize", Value: int32(4096)}, {Key: "indexSizes", Value: idx("_id_", int32(4096))},
		{Key: "totalSize", Value: int32(8192)}, {Key: "scaleFactor", Value: int32(1)}, {Key: "sharded", Value: true},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: without(missing, "ok")}, {Key: "s2", Value: breakdownEntry(present)},
			{Key: "s3", Value: without(missing, "ok")}}}, {Key: "ok", Value: 1.0}})

	// Nowhere: zeros, without avgObjSize.
	replies(h, missing, missing, missing)
	r := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}}))
	if _, err := r.LookupErr("avgObjSize"); err == nil || r.Lookup("nindexes").Int32() != 0 || r.Lookup("sharded").Boolean() != true {
		t.Errorf("missing everywhere: %v", r)
	}

	// The third document has the most fields (ns counts twice): its
	// order first, ns once. Then the first: a follows nothing, b follows
	// a. Then the second: d follows c, b and a.
	if got := unionKeys([]source{{doc: mustDoc(bson.D{{Key: "a", Value: 1}, {Key: "b", Value: 1}})},
		{doc: mustDoc(bson.D{{Key: "c", Value: 1}, {Key: "b", Value: 1}, {Key: "a", Value: 1}, {Key: "d", Value: 1}})},
		{doc: mustDoc(bson.D{{Key: "ns", Value: 1}, {Key: "c", Value: 1}, {Key: "e", Value: 1}, {Key: "ns", Value: 1},
			{Key: "f", Value: 1}})}}); strings.Join(got, ",") != "a,b,ns,c,d,e,f" {
		t.Errorf("unionKeys: %v", got)
	}
}

func TestCollStatsTypes(t *testing.T) {
	h := newHarness(t)
	a := bson.D{{Key: "size", Value: int32(math.MaxInt32)}, {Key: "count", Value: int32(math.MaxInt32)},
		{Key: "avgObjSize", Value: int32(1)}, {Key: "storageSize", Value: 3.5}, {Key: "nindexes", Value: int64(1)},
		{Key: "totalSize", Value: int64(10)}, {Key: "scaleFactor", Value: int64(1)}, {Key: "ok", Value: 1.0}}
	b := bson.D{{Key: "size", Value: int32(1)}, {Key: "count", Value: int64(math.MaxInt64)}, {Key: "storageSize", Value: int32(1)},
		{Key: "totalSize", Value: int32(5)}, {Key: "ok", Value: 1.0}}
	replies(h, a, b, b)
	wantDoc(t, "types", h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 2}}), bson.D{
		{Key: "size", Value: int32((math.MaxInt32 + 2) / 2)},            // the int64 sum fits an int32 once scaled
		{Key: "count", Value: float64(math.MaxInt32) + 2*math.MaxInt64}, // an int64 sum that overflows becomes a double
		{Key: "avgObjSize", Value: int32(0)},                            // size / count, truncated
		{Key: "storageSize", Value: (3.5 + 2) / 2},                      // a sum with a double is a double
		{Key: "totalSize", Value: int32(20 / 2)},                        // MongoDB's integer totalSize is scaled once
		{Key: "scaleFactor", Value: int64(2)},                           // in the shards' type
		{Key: "sharded", Value: true},
		{Key: "shards", Value: bson.D{
			{Key: "s1", Value: bson.D{{Key: "size", Value: int32(math.MaxInt32 / 2)}, {Key: "count", Value: int32(math.MaxInt32)},
				{Key: "avgObjSize", Value: int32(1)}, {Key: "storageSize", Value: 3.5 / 2}, {Key: "nindexes", Value: int64(1)},
				{Key: "totalSize", Value: int32(5)}, {Key: "scaleFactor", Value: int64(2)}}},
			{Key: "s2", Value: bson.D{{Key: "size", Value: int32(0)}, {Key: "count", Value: int64(math.MaxInt64)},
				{Key: "storageSize", Value: int32(0)}, {Key: "totalSize", Value: int32(2)}}},
			{Key: "s3", Value: bson.D{{Key: "size", Value: int32(0)}, {Key: "count", Value: int64(math.MaxInt64)},
				{Key: "storageSize", Value: int32(0)}, {Key: "totalSize", Value: int32(2)}}}}},
		{Key: "ok", Value: 1.0}})

	// int32 sums that overflow become int64; avgObjSize is a double on
	// DocumentDB, and 0 without documents; nindexes needs indexSizes.
	c := bson.D{{Key: "count", Value: int32(math.MaxInt32)}, {Key: "avgObjSize", Value: 0.0}, {Key: "nindexes", Value: int32(1)}, {Key: "ok", Value: 1.0}}
	replies(h, c, c, set(c, "count", int32(-math.MaxInt32)))
	r := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}}))
	if v := r.Lookup("count"); v.Type != bson.TypeInt64 || v.Int64() != math.MaxInt32 {
		t.Errorf("count: %v", v)
	}
	if v := r.Lookup("avgObjSize"); v.Type != bson.TypeDouble || v.Double() != 0 {
		t.Errorf("avgObjSize: %v", v)
	}
	if _, err := r.LookupErr("nindexes"); err == nil {
		t.Errorf("nindexes without indexSizes: %v", r)
	}
	// avgObjSize with a double size and an integer count, and with
	// integer size and count.
	d := bson.D{{Key: "size", Value: 10.0}, {Key: "count", Value: int32(3)}, {Key: "avgObjSize", Value: int32(3)}, {Key: "ok", Value: 1.0}}
	replies(h, d, d, d)
	if v := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}})).Lookup("avgObjSize"); v.Type != bson.TypeInt32 || v.Int32() != 3 {
		t.Errorf("avgObjSize of a double size: %v", v)
	}
	d = bson.D{{Key: "count", Value: int32(3)}, {Key: "avgObjSize", Value: int32(3)}, {Key: "ok", Value: 1.0}}
	replies(h, d, d, d)
	if v := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}})).Lookup("avgObjSize"); v.Type != bson.TypeInt32 || v.Int32() != 0 {
		t.Errorf("avgObjSize without size: %v", v)
	}
	// Integer avgObjSize is size / count, truncated, as one server
	// computes it: (7 + 0 + 0) / (1 + 1 + 0) is 3.
	e := bson.D{{Key: "size", Value: int64(7)}, {Key: "count", Value: int64(1)}, {Key: "avgObjSize", Value: int32(7)}, {Key: "ok", Value: 1.0}}
	f := bson.D{{Key: "size", Value: int64(0)}, {Key: "count", Value: int64(1)}, {Key: "avgObjSize", Value: int32(0)}, {Key: "ok", Value: 1.0}}
	replies(h, e, f, bson.D{{Key: "ok", Value: 1.0}})
	if v := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}})).Lookup("avgObjSize"); v.Type != bson.TypeInt32 || v.Int32() != 3 {
		t.Errorf("avgObjSize: %v", v)
	}
}

// capped is true only if every shard that reports it says true.
func TestCollStatsCapped(t *testing.T) {
	h := newHarness(t)
	capped := func(v any) bson.D {
		return bson.D{{Key: "capped", Value: v}, {Key: "max", Value: int32(0)}, {Key: "maxSize", Value: int32(100000)}, {Key: "ok", Value: 1.0}}
	}
	for _, c := range []struct {
		shards []bson.D
		want   bool
	}{
		{[]bson.D{capped(true), capped(true), capped(true)}, true},
		{[]bson.D{capped(true), capped(false), capped(true)}, false},
		{[]bson.D{capped(true), {{Key: "ok", Value: 1.0}}, capped(true)}, true},
		{[]bson.D{capped(true), capped(1), capped(true)}, false},
	} {
		replies(h, c.shards...)
		r := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 3}}))
		if v := r.Lookup("capped"); v.Type != bson.TypeBoolean || v.Boolean() != c.want {
			t.Errorf("%v: capped %v", c.shards, v)
		}
		// max and maxSize are in the entries only, maxSize scaled.
		if _, err := r.LookupErr("maxSize"); err == nil {
			t.Errorf("maxSize rolled up: %v", r)
		}
		if v, _ := r.LookupErr("shards", "s1", "maxSize"); v.Int32() != 33333 {
			t.Errorf("entry maxSize: %v", r)
		}
	}
}

func TestCollStatsUnsharded(t *testing.T) {
	h := newHarness(t)
	shards := mongoShards()
	replies(h, shards...)
	for _, name := range []any{"plain", "", int32(1)} {
		r := h.do(bson.D{{Key: "collStats", Value: name}, {Key: "scale", Value: 4.5}, {Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "nearest"}}}})
		want := append(without(shards[0], "ok", "$clusterTime", "operationTime"), bson.E{Key: "sharded", Value: false}, bson.E{Key: "ok", Value: 1.0})
		wantDoc(t, "unsharded", r, want)
	}
	calls := h.shards[0].calls()
	if len(calls) != 3 || len(h.shards[1].calls()) != 0 || len(h.shards[2].calls()) != 0 {
		t.Fatalf("calls: %+v", calls)
	}
	wantDoc(t, "sent", calls[0].cmd, bson.D{{Key: "collStats", Value: "plain"}, {Key: "scale", Value: 4.5}})
	if calls[0].rp.Mode() != readpref.NearestMode || calls[0].db != "app" {
		t.Errorf("sent: %+v", calls[0])
	}

	// Errors are relayed unchanged.
	notFound := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "Collection not found"}, {Key: "code", Value: int32(10)}}
	replies(h, append(notFound, bson.E{Key: "operationTime", Value: bson.Timestamp{T: 1}}), notFound, notFound)
	wantDoc(t, "error", h.do(bson.D{{Key: "collStats", Value: "plain"}}), notFound)
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("down") }
	if r := h.do(bson.D{{Key: "collStats", Value: "plain"}}); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s1: down" {
		t.Errorf("transport: %v", bson.Raw(r))
	}
}

func TestCollStatsMissingAndErrors(t *testing.T) {
	h := newHarness(t)
	ok := docdbCollStats(1, 10, 100, idx("_id_", 10.0), 0, frags(2, 0, 0), 0, 0, 0, 0, 0, 0, 0, "x")
	// Nowhere: the first shard's reply, as one server would reply.
	replies(h, collectionNotFound, collectionNotFound, collectionNotFound)
	wantDoc(t, "nowhere", h.do(bson.D{{Key: "collStats", Value: "users"}}), without(collectionNotFound, "operationTime"))
	// ok is the first reply's.
	replies(h, set(ok, "ok", 1.0), ok, set(ok, "ok", int64(1)))
	if v := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}})).Lookup("ok"); v.Type != bson.TypeDouble {
		t.Errorf("ok: %v", v)
	}
	// On the second shard only: ok from there.
	replies(h, collectionNotFound, ok, collectionNotFound)
	r := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}}))
	if v := r.Lookup("ok"); v.Type != bson.TypeInt32 || r.Lookup("count").Int32() != 1 || len(r.Lookup("shards", "s1").Document()) != 5 {
		t.Errorf("second shard only: %v", r)
	}

	view := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "Namespace app.users is a view, not a collection"},
		{Key: "code", Value: int32(166)}, {Key: "codeName", Value: "CommandNotSupportedOnView"}}
	replies(h, view, ok, ok)
	wantDoc(t, "first shard's error", h.do(bson.D{{Key: "collStats", Value: "users"}}), view)
	replies(h, collectionNotFound, ok, view)
	if r := h.do(bson.D{{Key: "collStats", Value: "users"}}); errCode(r) != 166 || errMsg(r) != "shard s3: Namespace app.users is a view, not a collection" {
		t.Errorf("third shard's error: %v", bson.Raw(r))
	}
	replies(h, ok, ok, ok)
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("boom") }
	if r := h.do(bson.D{{Key: "collStats", Value: "users"}}); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s2: boom" {
		t.Errorf("transport: %v", bson.Raw(r))
	}
	replies(h, ok, set(ok, "count", "many"), ok)
	if r := h.do(bson.D{{Key: "collStats", Value: "users"}}); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != `shard s2 returned collStats field "count" of type string, which is not a number` {
		t.Errorf("not a number: %v", bson.Raw(r))
	}
	replies(h, ok, set(ok, "cacheStats.idxBlksHit", "many"), ok)
	if r := h.do(bson.D{{Key: "collStats", Value: "users"}}); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != `shard s2 returned collStats field "cacheStats.idxBlksHit" of type string, which is not a number` {
		t.Errorf("nested not a number: %v", bson.Raw(r))
	}
	// A reply that isn't a document where sub-documents are expected
	// leaves them out of the roll-up, and its entry unchanged.
	odd := bson.D{{Key: "indexSizes", Value: "none"}, {Key: "size", Value: "big"}, {Key: "totalSize", Value: 1.0},
		{Key: "scaleFactor", Value: "x"}, {Key: "ok", Value: 1.0}}
	replies(h, odd, odd, odd)
	if r := h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 2}}); errCode(r) != mongoerr.CodeInternalError {
		t.Errorf("odd: %v", bson.Raw(r))
	}
	odd = without(odd, "size")
	replies(h, odd, odd, odd)
	wantDoc(t, "odd", h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 2}}), bson.D{
		{Key: "totalSize", Value: 1.5}, {Key: "scaleFactor", Value: 2.0}, {Key: "sharded", Value: true},
		{Key: "shards", Value: bson.D{{Key: "s1", Value: set(without(odd, "ok"), "totalSize", 0.5)},
			{Key: "s2", Value: set(without(odd, "ok"), "totalSize", 0.5)}, {Key: "s3", Value: set(without(odd, "ok"), "totalSize", 0.5)}}},
		{Key: "ok", Value: 1.0}})
}

func TestCollStatsTimeout(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Timeout = 20 * time.Millisecond })
	replies(h, mongoShards()...)
	h.r.shards[2] = &blockingBackend{fakeBackend: h.shards[2]}
	r := h.do(bson.D{{Key: "collStats", Value: "users"}})
	if errCode(r) != mongoerr.CodeNetworkTimeout || errMsg(r) != "shard s3: no reply within the backend timeout of 20ms" {
		t.Errorf("timeout: %v", bson.Raw(r))
	}
}

// DocumentDB computes a scaled totalSize as the sum of the scaled
// storageSize and totalIndexSize, which can differ from the scaled sum in
// the last bit.
func TestCollStatsDocumentDBTotalSize(t *testing.T) {
	h := newHarness(t)
	stats := bson.D{{Key: "storageSize", Value: 598016.0}, {Key: "totalIndexSize", Value: 409600.0}, {Key: "totalSize", Value: 1007616.0}}
	batches(h, [][]bson.D{{{{Key: "ns", Value: "app.users"}, {Key: "storageStats", Value: stats}}}, nil, nil})
	r := bson.Raw(h.do(agg("users", bson.A{stage("$collStats", bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: 4097}}}})})))
	storage, index, scale := 598016.0, 409600.0, 4097.0 // variables: constants would be exact
	want := storage/scale + index/scale
	if want == (storage+index)/scale {
		t.Fatal("the example does not show the difference")
	}
	doc := r.Lookup("cursor", "firstBatch").Array().Index(0).Document()
	for _, path := range [][]string{{"storageStats", "totalSize"}, {"shards", "s1", "storageStats", "totalSize"}} {
		if v := doc.Lookup(path...); v.Double() != want {
			t.Errorf("%v: %v, want %v", path, v, want)
		}
	}
	// Without its components, it is scaled like the other sizes.
	only := bson.D{{Key: "totalSize", Value: 7.0}}
	batches(h, [][]bson.D{{{{Key: "storageStats", Value: only}}}, nil, nil})
	doc = bson.Raw(h.do(agg("users", bson.A{stage("$collStats", bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: 2}}}})}))).
		Lookup("cursor", "firstBatch").Array().Index(0).Document()
	if v := doc.Lookup("shards", "s1", "storageStats", "totalSize"); v.Double() != 3.5 {
		t.Errorf("without components: %v", doc)
	}
}

func TestCollStatsScale(t *testing.T) {
	h := newHarness(t)
	dec := func(s string) bson.Decimal128 {
		d, err := bson.ParseDecimal128(s)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	replies(h, mongoShards()...)
	// MongoDB caps collStats scales at 2^31-1, DocumentDB doesn't; both
	// accept integral decimals.
	for _, c := range []struct {
		scale any
		want  string // the error message, or "" for success
	}{
		{int32(math.MaxInt32), ""}, {int64(math.MaxInt32), ""}, {float64(math.MaxInt32) + 0.5, ""}, {dec("2147483647"), ""},
		{dec("1E+3"), ""}, {2.5, ""},
		{int64(math.MaxInt32) + 1, "a scale of 2147483648 in collStats: MongoDB and Amazon DocumentDB convert fractional " +
			"decimal scales and scales above 2147483647 differently; use an integer from 1 to 2147483647"},
		{float64(math.MaxInt32) + 1, "a scale of 2.147483648e+09 in collStats"},
		{math.Inf(1), "a scale of +Inf in collStats"},
		{dec("2147483648"), "a scale of 2147483648 in collStats"},
		{dec("1.5"), "a scale of 1.5 in collStats"},
	} {
		r := h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: c.scale}})
		if c.want == "" {
			if !bsonutil.IsOK(r) {
				t.Errorf("scale %v: %v", c.scale, bson.Raw(r))
			}
			continue
		}
		if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), c.want) {
			t.Errorf("scale %v: %v", c.scale, bson.Raw(r))
		}
	}

	// Scales that the shards reject are forwarded unchanged; null, which
	// MongoDB ignores, too.
	bad := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "BSON field 'scale' value must be >= 1, actual value '0'"},
		{Key: "code", Value: int32(2)}, {Key: "codeName", Value: "BadValue"}}
	replies(h, bad, bad, bad)
	wantDoc(t, "scale 0", h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 0}}), bad)
	wantDoc(t, "sent", sentCommands(h, 2)[len(sentCommands(h, 2))-1], bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 0}})
	shards := mongoShards()
	replies(h, shards...)
	r := bson.Raw(h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: nil}}))
	if r.Lookup("scaleFactor").Int32() != 1 || r.Lookup("size").Int64() != 2860+5790+3_000_000_000 {
		t.Errorf("null scale: %v", r)
	}
	replies(h, shards[0], set(shards[1], "scaleFactor", int32(7)), shards[2])
	if r := h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: nil}}); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s2 applied a scale factor of 7 that shardshim did not expect" {
		t.Errorf("unexpected scale factor: %v", bson.Raw(r))
	}
	// DocumentDB's collStats has no scaleFactor (and rejects null).
	ok := docdbCollStats(1, 10, 100, idx("_id_", 10.0), 0, frags(2, 0, 0), 0, 0, 0, 0, 0, 0, 0, "x")
	replies(h, ok, collectionNotFound, ok)
	if r := h.do(bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: "x"}}); !bsonutil.IsOK(r) {
		t.Errorf("forwarded scale without scaleFactor: %v", bson.Raw(r))
	}
}

func TestCollStatsRejections(t *testing.T) {
	h := newHarness(t)
	for _, c := range []struct {
		db   string
		cmd  bson.D
		code int32
		msg  string
	}{
		{ReservedDatabase, bson.D{{Key: "collStats", Value: "topology"}}, mongoerr.CodeInvalidNamespace, "reserved"},
		{"APP", bson.D{{Key: "collstats", Value: "users"}}, mongoerr.CodeInvalidNamespace, `"APP" differs only in case from "app"`},
		{"app", bson.D{{Key: "collStats", Value: "users"}, {Key: "scale", Value: 1}, {Key: "scale", Value: 1024}}, mongoerr.CodeIDLDuplicateField,
			"BSON field 'collStats.scale' is a duplicate field"},
		{"app", bson.D{{Key: "collstats", Value: "plain"}, {Key: "scale", Value: 1}, {Key: "scale", Value: 2}},
			mongoerr.CodeIDLDuplicateField, "BSON field 'collStats.scale' is a duplicate field"},
		{"app", bson.D{{Key: "collStats", Value: "users"}, {Key: "$readPreference", Value: 1}}, mongoerr.CodeFailedToParse, "invalid $readPreference"},
		{"app", bson.D{{Key: "COLLSTATS", Value: "users"}}, mongoerr.CodeCommandNotFound, "supports: find, aggregate, insert, update, delete, dbStats, collStats,"},
	} {
		r := h.dbStatsOn(c.db, c.cmd)
		if errCode(r) != c.code || !strings.Contains(errMsg(r), c.msg) {
			t.Errorf("%s %v: %v", c.db, c.cmd, bson.Raw(r))
		}
	}
	if n := h.totalCalls(); n != 0 {
		t.Errorf("the shards received %d commands", n)
	}
}

// mongoStage is a MongoDB $collStats document with the given sections.
func mongoStage(host string, sections ...bson.E) bson.D {
	return append(bson.D{{Key: "ns", Value: "app.users"}, {Key: "host", Value: host},
		{Key: "localTime", Value: bson.DateTime(1000)}}, sections...)
}

func latency(ops int64, hist ...int64) bson.D {
	h := bson.A{}
	for i := 0; i < len(hist); i += 2 {
		h = append(h, bson.D{{Key: "micros", Value: hist[i]}, {Key: "count", Value: hist[i+1]}})
	}
	return bson.D{{Key: "histogram", Value: h}, {Key: "latency", Value: 10 * ops}, {Key: "ops", Value: ops},
		{Key: "queryableEncryptionLatencyMicros", Value: int64(0)}}
}

func TestCollStatsStageMongoDB(t *testing.T) {
	h := newHarness(t, func(o *Options) {
		o.Host = "shim.example:27017"
		o.Now = func() time.Time { return time.UnixMilli(5000) }
	})
	storage := mongoShards()
	docs := make([][]bson.D, 3)
	for i := range docs {
		// MongoDB repeats ns before latencyStats.
		docs[i] = []bson.D{mongoStage("h"+string(rune('1'+i)), bson.E{Key: "ns", Value: "app.users"},
			bson.E{Key: "latencyStats", Value: bson.D{{Key: "commands", Value: latency(int64(i), 512, 1)},
				{Key: "reads", Value: latency(3, 8, int64(i+1), 16, 2)}, {Key: "writes", Value: latency(0)}}},
			bson.E{Key: "storageStats", Value: without(storage[i], "ns", "ok", "$clusterTime", "operationTime")},
			bson.E{Key: "count", Value: storage[i][2].Value},
			bson.E{Key: "queryExecStats", Value: bson.D{{Key: "collectionScans", Value: bson.D{{Key: "total", Value: int64(i)}, {Key: "nonTailable", Value: int64(1)}}}}})}
	}
	docs[2][0] = set(docs[2][0], "latencyStats.reads", latency(1, 4, 1, 16, 5, 32, 1))
	batches(h, docs)
	spec := bson.D{{Key: "latencyStats", Value: bson.D{{Key: "histograms", Value: true}}}, {Key: "storageStats", Value: bson.D{{Key: "scale", Value: 1000}}},
		{Key: "count", Value: bson.D{}}, {Key: "queryExecStats", Value: bson.D{}}}
	r := h.do(agg("users", bson.A{stage("$collStats", spec)}, bson.E{Key: "maxTimeMS", Value: 500},
		bson.E{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondary"}}}))
	if !bsonutil.IsOK(r) {
		t.Fatalf("$collStats: %v", bson.Raw(r))
	}
	cursor := bson.Raw(r).Lookup("cursor").Document()
	if cursor.Lookup("id").Int64() != 0 || cursor.Lookup("ns").StringValue() != "app.users" {
		t.Errorf("cursor: %v", cursor)
	}
	batch, _ := cursor.Lookup("firstBatch").Array().Values()
	if len(batch) != 1 {
		t.Fatalf("batch: %v", cursor)
	}
	doc := batch[0].Document()
	size := int64(2860 + 5790 + 3_000_000_000)
	wantStorage := bson.D{{Key: "size", Value: int32(size / 1000)},
		{Key: "count", Value: int32(90)}, {Key: "avgObjSize", Value: int32(size / 90)}, {Key: "numOrphanDocs", Value: int32(0)},
		{Key: "storageSize", Value: int32((4096 + 4096 + 2_200_000_000) / 1000)}, {Key: "freeStorageSize", Value: int32(8)},
		{Key: "capped", Value: false}, {Key: "nindexes", Value: int32(3)},
		{Key: "totalIndexSize", Value: int32((3*24576 + 8192) / 1000)},
		{Key: "indexSizes", Value: idx("_id_", int32(12), "extra_1", int32(8), "userId_1", int32(61))},
		{Key: "totalSize", Value: int32((2*28672 + 2_200_032_768) / 1000)}, {Key: "scaleFactor", Value: int32(1000)}}
	hist := func(kv ...int64) bson.A {
		a := bson.A{}
		for i := 0; i < len(kv); i += 2 {
			a = append(a, bson.D{{Key: "micros", Value: kv[i]}, {Key: "count", Value: kv[i+1]}})
		}
		return a
	}
	want := bson.D{{Key: "ns", Value: "app.users"}, {Key: "host", Value: "shim.example:27017"}, {Key: "localTime", Value: bson.DateTime(5000)},
		{Key: "latencyStats", Value: bson.D{
			{Key: "commands", Value: bson.D{{Key: "histogram", Value: hist(512, 3)}, {Key: "latency", Value: int64(30)}, {Key: "ops", Value: int64(3)},
				{Key: "queryableEncryptionLatencyMicros", Value: int64(0)}}},
			{Key: "reads", Value: bson.D{{Key: "histogram", Value: hist(4, 1, 8, 3, 16, 9, 32, 1)}, {Key: "latency", Value: int64(70)},
				{Key: "ops", Value: int64(7)}, {Key: "queryableEncryptionLatencyMicros", Value: int64(0)}}},
			{Key: "writes", Value: bson.D{{Key: "histogram", Value: bson.A{}}, {Key: "latency", Value: int64(0)}, {Key: "ops", Value: int64(0)},
				{Key: "queryableEncryptionLatencyMicros", Value: int64(0)}}}}},
		{Key: "storageStats", Value: wantStorage}, {Key: "count", Value: int32(90)},
		{Key: "queryExecStats", Value: bson.D{{Key: "collectionScans", Value: bson.D{{Key: "total", Value: int64(3)}, {Key: "nonTailable", Value: int64(3)}}}}}}
	got := bsoncore.Document(doc)
	shards, _ := got.LookupErr("shards")
	rolled := bsonutil.Filter(got, func(k string) bool { return k != "shards" })
	wantDoc(t, "rolled up", rolled, want)
	// Every entry is the shard's own document, ns repeated, sizes scaled.
	for i, e := range bsonutil.Elements(shards.Document()) {
		entry := docs[i][0]
		st := entry[5].Value.(bson.D)
		for _, k := range []string{"size", "storageSize", "freeStorageSize", "totalIndexSize", "totalSize"} {
			v := st[slicesIndex(st, k)].Value
			n, _ := bsonutil.AsInt64(bsoncore.Value{Type: bsoncore.Type(typeOf(v)), Data: dataOf(v)})
			st = set(st, k, int32(n/1000))
		}
		var scaledIdx bson.D
		for _, ie := range st[slicesIndex(st, "indexSizes")].Value.(bson.D) {
			scaledIdx = append(scaledIdx, bson.E{Key: ie.Key, Value: ie.Value.(int32) / 1000})
		}
		st = set(set(st, "indexSizes", scaledIdx), "scaleFactor", int32(1000))
		if e.Key() != h.shards[i].name {
			t.Errorf("entry %d is %s", i, e.Key())
		}
		wantDoc(t, "entry "+e.Key(), e.Value().Document(), set(entry, "storageStats", st))
	}
	// The shards receive the client's command with the stage's scale
	// replaced.
	for i := range h.shards {
		c := h.shards[i].calls()[0]
		wantDoc(t, "sent", c.cmd, agg("users", bson.A{stage("$collStats", set(spec, "storageStats", bson.D{{Key: "scale", Value: int32(1)}}))},
			bson.E{Key: "maxTimeMS", Value: 500}))
		if c.ns != "app.users" || c.db != "app" || c.rp.Mode() != readpref.SecondaryMode {
			t.Errorf("sent: %+v", c)
		}
	}
}

func slicesIndex(d bson.D, k string) int {
	for i, e := range d {
		if e.Key == k {
			return i
		}
	}
	return -1
}

func TestCollStatsStageMissing(t *testing.T) {
	h := newHarness(t)
	notFound := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "Unable to retrieve count in $collStats stage :: caused by :: " +
		"Collection [app.users] not found."}, {Key: "code", Value: int32(26)}, {Key: "codeName", Value: "NamespaceNotFound"}}
	count := func(n int32) []bson.D { return []bson.D{mongoStage("h", bson.E{Key: "count", Value: n})} }
	spec := bson.A{stage("$collStats", bson.D{{Key: "count", Value: bson.D{}}})}
	// MongoDB: NamespaceNotFound; DocumentDB: no document.
	batches(h, [][]bson.D{nil, count(2), count(3)}, notFound)
	r := bson.Raw(h.do(agg("users", spec)))
	doc := r.Lookup("cursor", "firstBatch").Array().Index(0).Document()
	if doc.Lookup("count").Int32() != 5 || len(doc.Lookup("shards", "s1").Document()) != 5 || doc.Lookup("host").StringValue() != "shardshim" ||
		doc.Lookup("ns").StringValue() != "app.users" {
		t.Errorf("missing on one shard: %v", r)
	}
	batches(h, [][]bson.D{count(2), nil, nil})
	doc = bson.Raw(h.do(agg("users", spec))).Lookup("cursor", "firstBatch").Array().Index(0).Document()
	if doc.Lookup("count").Int32() != 2 || len(doc.Lookup("shards", "s3").Document()) != 5 || doc.Lookup("ns").StringValue() != "app.users" {
		t.Errorf("DocumentDB missing: %v", doc)
	}
	// Nowhere: the first shard's reply.
	batches(h, [][]bson.D{nil, nil, nil}, notFound, notFound, notFound)
	wantDoc(t, "nowhere", h.do(agg("users", spec)), notFound)
	batches(h, [][]bson.D{nil, nil, nil})
	wantDoc(t, "nowhere on DocumentDB", h.do(agg("users", spec)), bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A{}},
		{Key: "id", Value: int64(0)}, {Key: "ns", Value: "app.users"}}}, {Key: "ok", Value: 1.0}})
}

func TestCollStatsStageErrors(t *testing.T) {
	h := newHarness(t)
	latencyErr := bson.D{{Key: "ok", Value: 0.0}, {Key: "code", Value: int32(51079)}, {Key: "errmsg", Value: "Latency Stats are not supported"}}
	spec := bson.A{stage("$collStats", bson.D{{Key: "latencyStats", Value: bson.D{}}})}
	batches(h, [][]bson.D{nil, nil, nil}, latencyErr, latencyErr, latencyErr)
	wantDoc(t, "DocumentDB latencyStats", h.do(agg("users", spec)), latencyErr)
	one := []bson.D{mongoStage("h")}
	batches(h, [][]bson.D{one, one, nil}, nil, nil, latencyErr)
	if r := h.do(agg("users", spec)); errCode(r) != 51079 || errMsg(r) != "shard s3: Latency Stats are not supported" {
		t.Errorf("third shard: %v", bson.Raw(r))
	}
	batches(h, [][]bson.D{one, {mongoStage("a"), mongoStage("b")}, one})
	if r := h.do(agg("users", spec)); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s2 returned 2 $collStats documents for app.users, want one" {
		t.Errorf("two documents: %v", bson.Raw(r))
	}
	batches(h, [][]bson.D{one, one, one})
	h.shards[0].find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("down") }
	if r := h.do(agg("users", spec)); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s1: down" {
		t.Errorf("transport: %v", bson.Raw(r))
	}
	h.shards[0].find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, ErrCursorNotExhausted }
	if r := h.do(bson.D{{Key: "aggregate", Value: "users"}, {Key: "pipeline", Value: spec},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: 0}}}}); errCode(r) != mongoerr.CodeNotImplemented ||
		!strings.Contains(errMsg(r), "the $collStats aggregation on app.users returned more documents than the first batch holds") {
		t.Errorf("batchSize 0: %v", bson.Raw(r))
	}

	// Histograms that aren't arrays of {micros, count}.
	for _, bad := range []any{"x", bson.A{1}, bson.A{bson.D{{Key: "micros", Value: 1.5}, {Key: "count", Value: int64(1)}}},
		bson.A{bson.D{{Key: "micros", Value: int64(1)}, {Key: "count", Value: "x"}}}} {
		withHist := func(v any) []bson.D {
			return []bson.D{mongoStage("h", bson.E{Key: "latencyStats", Value: bson.D{{Key: "reads", Value: bson.D{{Key: "histogram", Value: v}}}}})}
		}
		batches(h, [][]bson.D{withHist(bson.A{}), withHist(bad), {mongoStage("h", bson.E{Key: "latencyStats", Value: bson.D{{Key: "reads", Value: bson.D{}}}})}})
		if r := h.do(agg("users", spec)); errCode(r) != mongoerr.CodeInternalError ||
			errMsg(r) != `shard s2 returned a $collStats field "latencyStats.reads.histogram" that is not an array of {micros, count} documents` {
			t.Errorf("histogram %v: %v", bad, bson.Raw(r))
		}
	}
	// A shard without a histogram contributes none.
	withHist := func(v ...any) []bson.D {
		reads := bson.D{{Key: "ops", Value: int64(1)}}
		if len(v) > 0 {
			reads = append(reads, bson.E{Key: "histogram", Value: v[0]})
		}
		return []bson.D{mongoStage("h", bson.E{Key: "latencyStats", Value: bson.D{{Key: "reads", Value: reads}}})}
	}
	batches(h, [][]bson.D{withHist(bson.A{bson.D{{Key: "micros", Value: int64(8)}, {Key: "count", Value: int64(1)}}}), withHist(),
		withHist(bson.A{bson.D{{Key: "micros", Value: int64(8)}, {Key: "count", Value: int64(2)}}})})
	doc := bson.Raw(h.do(agg("users", spec))).Lookup("cursor", "firstBatch").Array().Index(0).Document()
	if v := doc.Lookup("latencyStats", "reads"); v.String() != `{"ops": {"$numberLong":"3"},"histogram": [{"micros": {"$numberLong":"8"},"count": {"$numberLong":"3"}}]}` {
		t.Errorf("histogram on some shards: %v", v)
	}
	notNumber := []bson.D{mongoStage("h", bson.E{Key: "count", Value: "x"})}
	batches(h, [][]bson.D{one, notNumber, one})
	if r := h.do(agg("users", spec)); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != `shard s2 returned $collStats field "count" of type string, which is not a number` {
		t.Errorf("not a number: %v", bson.Raw(r))
	}
}

func TestCollStatsStageSpec(t *testing.T) {
	h := newHarness(t)
	one := []bson.D{mongoStage("h", bson.E{Key: "storageStats", Value: bson.D{{Key: "size", Value: int32(10)}, {Key: "scaleFactor", Value: int32(1)}}})}
	batches(h, [][]bson.D{one, one, one})
	run := func(spec any) bsoncore.Document {
		return h.do(agg("users", bson.A{stage("$collStats", spec)}))
	}
	dec := func(s string) bson.Decimal128 {
		d, _ := bson.ParseDecimal128(s)
		return d
	}
	sent := func() bsoncore.Document {
		calls := h.shards[1].calls()
		c := calls[len(calls)-1].cmd
		p, _ := bsonutil.Lookup(c, "pipeline")
		return bsonutil.Values(p.Array())[0].Document()
	}
	for _, c := range []struct {
		spec any
		size int32 // the rolled-up size, or 0 if the stage is rejected
		sent bson.D
		code int32
		msg  string
	}{
		{bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: 2.9}, {Key: "verbose", Value: true}}}}, 15,
			bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: int32(1)}, {Key: "verbose", Value: true}}}}, 0, ""},
		{bson.D{{Key: "storageStats", Value: bson.D{}}, {Key: "count", Value: bson.D{}}}, 30,
			bson.D{{Key: "storageStats", Value: bson.D{}}, {Key: "count", Value: bson.D{}}}, 0, ""},
		{bson.D{{Key: "storageStats", Value: nil}}, 30, bson.D{{Key: "storageStats", Value: nil}}, 0, ""},
		// Null is forwarded; both servers ignore it.
		{bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: nil}}}}, 30,
			bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: nil}}}}, 0, ""},
		// Not a document: forwarded unchanged, for the shards to reject.
		{int32(1), 30, nil, 0, ""},
		{bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: dec("2")}}}}, 0, nil, mongoerr.CodeNotImplemented,
			"shardshim v1 does not support a scale of 2 in $collStats: MongoDB and Amazon DocumentDB treat decimal scales and " +
				"scales above 2147483647 differently; use an integer from 1 to 2147483647"},
		{bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: int64(1) << 31}}}}, 0, nil, mongoerr.CodeNotImplemented,
			"a scale of 2147483648 in $collStats"},
		{bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: 1}, {Key: "scale", Value: 2}}}}, 0, nil,
			mongoerr.CodeIDLDuplicateField, "BSON field '$collStats.storageStats.scale' is a duplicate field"},
		{bson.D{{Key: "storageStats", Value: bson.D{}}, {Key: "storageStats", Value: bson.D{{Key: "scale", Value: 2}}}}, 0, nil,
			mongoerr.CodeIDLDuplicateField, "BSON field '$collStats.storageStats' is a duplicate field"},
		{bson.D{{Key: "latencyStats", Value: bson.D{{Key: "histograms", Value: true}, {Key: "histograms", Value: false}}}}, 0, nil,
			mongoerr.CodeIDLDuplicateField, "BSON field '$collStats.latencyStats.histograms' is a duplicate field"},
	} {
		before := h.totalCalls()
		r := run(c.spec)
		if c.code != 0 {
			if errCode(r) != c.code || !strings.Contains(errMsg(r), c.msg) || h.totalCalls() != before {
				t.Errorf("%v: %v", c.spec, bson.Raw(r))
			}
			continue
		}
		doc := bson.Raw(r).Lookup("cursor", "firstBatch").Array().Index(0).Document()
		if v := doc.Lookup("storageStats", "size"); v.Int32() != c.size {
			t.Errorf("%v: %v", c.spec, bson.Raw(r))
		}
		if c.sent != nil {
			wantDoc(t, "sent", sent(), bson.D{{Key: "$collStats", Value: c.sent}})
		} else {
			wantDoc(t, "sent", sent(), bson.D{{Key: "$collStats", Value: c.spec}})
		}
	}
	// A forwarded scale must not have been applied.
	odd := []bson.D{mongoStage("h", bson.E{Key: "storageStats", Value: bson.D{{Key: "scaleFactor", Value: int32(3)}}})}
	batches(h, [][]bson.D{one, odd, nil})
	if r := run(bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: "x"}}}}); errCode(r) != mongoerr.CodeInternalError ||
		errMsg(r) != "shard s2 applied a scale factor of 3 that shardshim did not expect" {
		t.Errorf("forwarded scale: %v", bson.Raw(r))
	}
	batches(h, [][]bson.D{one, {mongoStage("h")}, nil})
	if r := run(bson.D{{Key: "storageStats", Value: bson.D{{Key: "scale", Value: "x"}}}}); !bsonutil.IsOK(r) {
		t.Errorf("forwarded scale without storageStats: %v", bson.Raw(r))
	}
}

// $collStats on a sharded collection must be the only stage; elsewhere it
// is rejected as before. On unsharded collections every pipeline is
// forwarded.
func TestCollStatsStagePosition(t *testing.T) {
	h := newHarness(t)
	cs := stage("$collStats", bson.D{})
	k := match(bson.D{{Key: shardKey, Value: 1}})
	for _, c := range []struct {
		pipeline bson.A
		msg      string
	}{
		{bson.A{cs, stage("$project", bson.D{{Key: "ns", Value: 1}})}, "shardshim v1 does not support stages after $collStats on sharded " +
			"collection app.users (pipeline[1] is $project): the shim combines the clusters' statistics into one document and would " +
			"have to run the other stages itself; run $collStats alone"},
		{bson.A{cs, 1}, "(pipeline[1] is not a document)"},
		{bson.A{k, cs}, "the $collStats stage (pipeline[1]) in aggregations on sharded collections, except as the only stage"},
		{bson.A{bson.D{{Key: "$collStats", Value: bson.D{}}, {Key: "$limit", Value: 1}}}, "the $collStats stage (pipeline[0])"},
		{bson.A{k, stage("$facet", bson.D{{Key: "a", Value: bson.A{cs}}})}, "the $collStats stage (pipeline[1].$facet.a[0])"},
		{bson.A{k, stage("$planCacheStats", bson.D{})}, "the $planCacheStats stage (pipeline[1]) in aggregations on sharded collections: it describes"},
	} {
		r := h.do(agg("users", c.pipeline))
		if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), c.msg) {
			t.Errorf("%v: %v", c.pipeline, bson.Raw(r))
		}
	}
	if n := h.totalCalls(); n != 0 {
		t.Errorf("the shards received %d commands", n)
	}
	for _, p := range []bson.A{{cs}, {cs, stage("$project", bson.D{{Key: "ns", Value: 1}})}} {
		if r := h.do(agg("plain", p)); !bsonutil.IsOK(r) || len(h.shards[0].calls()) == 0 || h.totalCalls() != len(h.shards[0].calls()) {
			t.Errorf("unsharded %v: %v", p, bson.Raw(r))
		}
	}
	if collStatsFirst(nil) {
		t.Error("an empty pipeline starts with $collStats")
	}
}

func TestCollStatsRules(t *testing.T) {
	for path, want := range map[string]statsRule{
		"size": sizeSummed, "indexSizes.a_1": sizeSummed, "storageSizeStats.x": sizeSummed, "opCounter.numDocsIns": summed,
		"MVCCIdStats.storageSegmentBase": commonValue, "wiredTiger": breakdownOnly, "indexDetails": breakdownOnly,
		"indexBuilds": breakdownOnly, "max": breakdownOnly, "maxSize": scaledOnly, "unusedStorageSize.storageSegmentBase.unusedPercent": breakdownOnly,
		"unknown": breakdownOnly,
	} {
		if got := storageRule(path); got != want {
			t.Errorf("storageRule(%s) = %d, want %d", path, got, want)
		}
	}
	for path, want := range map[string]statsRule{
		"storageStats.size": sizeSummed, "storageStats": subDocument, "host": shimHost, "latencyStats.reads": subDocument,
		"latencyStats.reads.ops": summed, "latencyStats.reads.histogram": mergedHistogram, "latencyStats.reads.other": breakdownOnly,
		"latencyStats.a.b.c": breakdownOnly, "queryExecStats.collectionScans.total": summed, "queryExecStats.opCounter.numDocsDel": summed,
		"queryExecStats.other.x": breakdownOnly, "queryExecStats.idxScans": summed, "other": breakdownOnly, "ns": commonValue,
	} {
		if got := stageRule(path); got != want {
			t.Errorf("stageRule(%s) = %d, want %d", path, got, want)
		}
	}
}

func TestCollStatsScaleRules(t *testing.T) {
	dec := func(s string) bsoncore.Value {
		d, err := bson.ParseDecimal128(s)
		if err != nil {
			t.Fatal(err)
		}
		h, l := d.GetBytes()
		return bsoncore.Value{Type: bsoncore.TypeDecimal128, Data: bsoncore.AppendDecimal128(nil, h, l)}
	}
	i64 := func(n int64) bsoncore.Value {
		return bsoncore.Value{Type: bsoncore.TypeInt64, Data: bsoncore.AppendInt64(nil, n)}
	}
	f := func(x float64) bsoncore.Value {
		return bsoncore.Value{Type: bsoncore.TypeDouble, Data: bsoncore.AppendDouble(nil, x)}
	}
	for _, c := range []struct {
		v                   bsoncore.Value
		dbStats, cmd, stage int64 // -1: rejected
	}{
		{i64(math.MaxInt32), math.MaxInt32, math.MaxInt32, math.MaxInt32},
		{i64(math.MaxInt32 + 1), math.MaxInt32 + 1, -1, -1},
		{f(2147483647.9), 2147483647, 2147483647, 2147483647},
		{f(2147483648), 2147483648, -1, -1},
		{dec("1024"), 1024, 1024, -1},
		{dec("-5"), 0, 0, 0},
		{dec("NaN"), 0, 0, 0},
		{dec("0.5"), -1, -1, -1},
		{dec("2147483648"), 2147483648, -1, -1},
		{f(0.5), 0, 0, 0},
	} {
		for _, r := range []struct {
			rule scaleRule
			want int64
		}{{dbStatsScaleRule, c.dbStats}, {collStatsScaleRule, c.cmd}, {collStatsStageScaleRule, c.stage}} {
			got, err := scaleOf(c.v, r.rule)
			switch {
			case r.want < 0 && (err == nil || err.Code != mongoerr.CodeNotImplemented || !strings.Contains(err.Message, " in "+r.rule.what+": ")):
				t.Errorf("%s scale %v: %d, %v; want an error", r.rule.what, c.v, got, err)
			case r.want >= 0 && (err != nil || got != r.want):
				t.Errorf("%s scale %v: %d, %v; want %d", r.rule.what, c.v, got, err, r.want)
			}
		}
	}
}

func TestDefaultHost(t *testing.T) {
	if h := newHarness(t); h.r.opts.Host != "shardshim" {
		t.Errorf("host %q", h.r.opts.Host)
	}
	r := New(nil, Options{Host: "x:1"})
	if r.opts.Host != "x:1" {
		t.Errorf("host %q", r.opts.Host)
	}
}
