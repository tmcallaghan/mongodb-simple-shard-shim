package router

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// dbStatsOn runs a dbStats command (cmd with $db appended) on database db.
func (h *harness) dbStatsOn(db string, cmd bson.D) bsoncore.Document {
	h.t.Helper()
	cmd = append(cmd, bson.E{Key: "$db", Value: db})
	reply := h.r.Handle(context.Background(), Request{Command: mustDoc(cmd)})
	if err := reply.Validate(); err != nil {
		h.t.Fatalf("invalid reply: %v", err)
	}
	return reply
}

// statsShards makes every shard reply to dbStats with the reply in stats
// and to listCollections with the collections in lists (name or
// name:type), and returns the dbStats commands the shards receive.
func statsShards(h *harness, stats []bson.D, lists [][]string) {
	for i, s := range h.shards {
		s.run = func(int, bsoncore.Document) (bsoncore.Document, error) { return mustDoc(stats[i]), nil }
		s.find = func(bsoncore.Document) (bsoncore.Document, error) {
			batch := bson.A{}
			if lists != nil {
				for _, c := range lists[i] {
					name, typ, typed := strings.Cut(c, ":")
					entry := bson.D{{Key: "name", Value: name}}
					if typed {
						entry = append(entry, bson.E{Key: "type", Value: typ})
					}
					batch = append(batch, entry)
				}
			}
			return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: batch}, {Key: "id", Value: int64(0)},
				{Key: "ns", Value: "x"}}}, {Key: "ok", Value: 1.0}}), nil
		}
	}
}

// mongoStats is a MongoDB 8.0 dbStats reply.
func mongoStats(colls, views, objects int64, dataSize, storage float64, indexes int64, indexSize, fsUsed, fsTotal float64) bson.D {
	return bson.D{{Key: "db", Value: "app"}, {Key: "collections", Value: colls}, {Key: "views", Value: views},
		{Key: "objects", Value: objects}, {Key: "avgObjSize", Value: 0.0}, {Key: "dataSize", Value: dataSize},
		{Key: "storageSize", Value: storage}, {Key: "indexes", Value: indexes}, {Key: "indexSize", Value: indexSize},
		{Key: "totalSize", Value: storage + indexSize}, {Key: "scaleFactor", Value: int64(1)}, {Key: "fsUsedSize", Value: fsUsed},
		{Key: "fsTotalSize", Value: fsTotal}, {Key: "ok", Value: 1.0},
		{Key: "$clusterTime", Value: bson.D{{Key: "clusterTime", Value: bson.Timestamp{T: 1}}}},
		{Key: "operationTime", Value: bson.Timestamp{T: 1}}}
}

// docdbStats is an Amazon DocumentDB 8.0 dbStats reply.
func docdbStats(colls, views, objects int32, storage float64, indexes int32, indexSize float64) bson.D {
	return bson.D{{Key: "db", Value: "app"}, {Key: "collections", Value: colls}, {Key: "views", Value: views},
		{Key: "objects", Value: objects}, {Key: "storageSize", Value: storage}, {Key: "indexes", Value: indexes},
		{Key: "indexSize", Value: indexSize}, {Key: "fileSize", Value: storage + indexSize}, {Key: "ok", Value: int32(1)},
		{Key: "operationTime", Value: bson.Timestamp{T: 1}}}
}

// sentStats returns the dbStats command a shard received. It runs
// concurrently with listCollections, so the order of the calls varies.
func sentStats(t *testing.T, s *fakeBackend) bsoncore.Document {
	t.Helper()
	for _, c := range s.calls() {
		if strings.EqualFold(bsonutil.FirstKey(c.cmd), "dbStats") {
			return c.cmd
		}
	}
	t.Fatalf("shard %s received no dbStats", s.name)
	return nil
}

func wantDoc(t *testing.T, what string, got bsoncore.Document, want bson.D) {
	t.Helper()
	if !bytes.Equal(got, mustDoc(want)) {
		t.Errorf("%s:\n got  %v\n want %v", what, bson.Raw(got), bson.Raw(mustDoc(want)))
	}
}

// The setup of issue #19: users (sharded) on every shard, two unsharded
// collections, system.views and a view on shard 1; events (sharded) exists
// nowhere.
func TestDBStatsMongoDB(t *testing.T) {
	h := newHarness(t)
	statsShards(h, []bson.D{
		mongoStats(4, 1, 112, 26929, 16384, 5, 36864, 644771840, 66319933440),
		mongoStats(1, 0, 100, 24400, 4096, 2, 24576, 644771840, 66319933440),
		mongoStats(1, 0, 100, 24400, 4096, 2, 24576, 644771840, 66319933440),
	}, [][]string{{"users:collection"}, {"users:collection"}, {"users:collection"}})
	r := h.do(bson.D{{Key: "dbStats", Value: 1}})
	wantDoc(t, "dbStats", r, bson.D{{Key: "db", Value: "app"},
		{Key: "collections", Value: int64(4 + 1 + 1 - 3 + 2)}, {Key: "shardedCollections", Value: int64(2)},
		{Key: "views", Value: int64(1)}, {Key: "objects", Value: int64(312)},
		{Key: "avgObjSize", Value: (26929.0 + 2*24400) / 312}, {Key: "dataSize", Value: 26929.0 + 2*24400},
		{Key: "storageSize", Value: 16384.0 + 2*4096}, {Key: "indexes", Value: int64(9)},
		{Key: "indexSize", Value: 36864.0 + 2*24576}, {Key: "totalSize", Value: 16384.0 + 36864 + 2*(4096+24576)},
		{Key: "scaleFactor", Value: int64(1)}, {Key: "fsUsedSize", Value: 3 * 644771840.0},
		{Key: "fsTotalSize", Value: 3 * 66319933440.0}, {Key: "ok", Value: 1.0}})

	// The shards receive the client's command, and listCollections for the
	// database's sharded collections.
	for i, s := range h.shards {
		calls := s.calls()
		if len(calls) != 2 {
			t.Fatalf("shard %d received %d commands", i, len(calls))
		}
		for _, c := range calls {
			if c.db != "app" || c.rp.Mode() != readpref.PrimaryMode {
				t.Errorf("shard %d: %+v", i, c)
			}
			switch bsonutil.FirstKey(c.cmd) {
			case "dbStats":
				wantDoc(t, "dbStats sent", c.cmd, bson.D{{Key: "dbStats", Value: 1}})
			case "listCollections":
				if c.ns != "app.$cmd.listCollections" {
					t.Errorf("ns %q", c.ns)
				}
				wantDoc(t, "listCollections sent", c.cmd, bson.D{{Key: "listCollections", Value: int32(1)},
					{Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: bson.A{"events", "users"}}}}}},
					{Key: "nameOnly", Value: true}, {Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int64(3)}}}})
			default:
				t.Errorf("shard %d received %v", i, bson.Raw(c.cmd))
			}
		}
	}
}

func TestDBStatsDocumentDB(t *testing.T) {
	h := newHarness(t)
	statsShards(h, []bson.D{
		docdbStats(3, 1, 111, 81920, 4, 65536),
		docdbStats(2, 0, 100, 49152, 3, 32768),
		docdbStats(0, 0, 0, 0, 0, 0),
	}, [][]string{{"users:collection", "events:collection"}, {"users:collection"}, nil})
	r := h.do(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 1024}, {Key: "freeStorage", Value: 1}})
	wantDoc(t, "dbStats", r, bson.D{{Key: "db", Value: "app"},
		{Key: "collections", Value: int32(5 - 3 + 2)}, {Key: "shardedCollections", Value: int32(2)},
		{Key: "views", Value: int32(1)}, {Key: "objects", Value: int32(211)},
		{Key: "storageSize", Value: (81920.0 + 49152) / 1024}, {Key: "indexes", Value: int32(7)},
		{Key: "indexSize", Value: (65536.0 + 32768) / 1024}, {Key: "fileSize", Value: (81920.0 + 65536 + 49152 + 32768) / 1024},
		{Key: "ok", Value: int32(1)}})
	wantDoc(t, "sent", sentStats(t, h.shards[2]), bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: int32(1)},
		{Key: "freeStorage", Value: 1}})
}

func TestDBStatsFreeStorageAndScale(t *testing.T) {
	h := newHarness(t)
	reply := func(free float64) bson.D {
		return bson.D{{Key: "db", Value: "app"}, {Key: "collections", Value: int64(1)}, {Key: "views", Value: int64(0)},
			{Key: "objects", Value: int64(3)}, {Key: "avgObjSize", Value: 9.0}, {Key: "dataSize", Value: 27.0},
			{Key: "storageSize", Value: 4096.0}, {Key: "freeStorageSize", Value: free}, {Key: "indexes", Value: int64(1)},
			{Key: "indexSize", Value: 4096.0}, {Key: "indexFreeStorageSize", Value: free}, {Key: "totalSize", Value: 8192.0},
			{Key: "totalFreeStorageSize", Value: 2 * free}, {Key: "scaleFactor", Value: int64(1)},
			{Key: "fsUsedSize", Value: 1e9}, {Key: "fsTotalSize", Value: 3e9}, {Key: "ok", Value: 1.0}}
	}
	statsShards(h, []bson.D{reply(0), reply(1), reply(2)}, [][]string{{"users"}, {"users"}, {}})
	r := h.do(bson.D{{Key: "dbStats", Value: 1}, {Key: "freeStorage", Value: true}, {Key: "scale", Value: int64(3)},
		{Key: "comment", Value: "c"}, {Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondary"}}}})
	wantDoc(t, "dbStats", r, bson.D{{Key: "db", Value: "app"},
		{Key: "collections", Value: int64(3 - 2 + 2)}, {Key: "shardedCollections", Value: int64(2)},
		{Key: "views", Value: int64(0)}, {Key: "objects", Value: int64(9)}, {Key: "avgObjSize", Value: 9.0},
		{Key: "dataSize", Value: 81.0 / 3}, {Key: "storageSize", Value: 3 * 4096.0 / 3}, {Key: "freeStorageSize", Value: 1.0},
		{Key: "indexes", Value: int64(3)}, {Key: "indexSize", Value: 4096.0}, {Key: "indexFreeStorageSize", Value: 1.0},
		{Key: "totalSize", Value: 8192.0}, {Key: "totalFreeStorageSize", Value: 2.0}, {Key: "scaleFactor", Value: int64(3)},
		{Key: "fsUsedSize", Value: 1e9}, {Key: "fsTotalSize", Value: 3e9}, {Key: "ok", Value: 1.0}})
	for i, s := range h.shards {
		for _, c := range s.calls() {
			if c.rp.Mode() != readpref.SecondaryMode {
				t.Errorf("shard %d: read preference %v", i, c.rp)
			}
			if bsonutil.FirstKey(c.cmd) == "dbStats" {
				wantDoc(t, "sent", c.cmd, bson.D{{Key: "dbStats", Value: 1}, {Key: "freeStorage", Value: true},
					{Key: "scale", Value: int32(1)}, {Key: "comment", Value: "c"}})
			}
		}
	}
}

// The sizes are summed unscaled and divided once, exactly, as one server
// divides its own totals: 0.1 + 0.2 + 0.3 is not 0.6 in floating point.
func TestDBStatsScalesTheSum(t *testing.T) {
	h := newHarness(t)
	size := func(n float64) bson.D {
		return bson.D{{Key: "collections", Value: int64(1)}, {Key: "dataSize", Value: n}, {Key: "ok", Value: 1.0}}
	}
	statsShards(h, []bson.D{size(1), size(2), size(3)}, nil)
	r := h.dbStatsOn("other", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 10}})
	wantDoc(t, "dbStats", r, bson.D{{Key: "collections", Value: int64(3)}, {Key: "shardedCollections", Value: int64(0)},
		{Key: "dataSize", Value: 0.6}, {Key: "ok", Value: 1.0}})
	if tenth, fifth, third := 0.1, 0.2, 0.3; tenth+fifth+third == 0.6 {
		t.Fatal("the example does not show the rounding difference")
	}
}

func TestDBStatsScaleValues(t *testing.T) {
	dec := func(s string) bson.Decimal128 {
		d, err := bson.ParseDecimal128(s)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for _, c := range []struct {
		scale any
		want  int64 // 0: forwarded unchanged
	}{
		{int32(1), 1}, {int32(1024), 1024}, {int64(1) << 40, 1 << 40}, {1024.0, 1024}, {1.5, 1}, {3.99, 3},
		{9223372036854774784.0, 9223372036854774784}, // the largest double below 2^63
		{dec("1024"), 1024}, {dec("1024.000"), 1024}, {dec("1E+3"), 1000}, {dec("9223372036854775807"), math.MaxInt64},
		{int32(0), 0}, {int64(-1), 0}, {0.99, 0}, {-1.5, 0}, {math.NaN(), 0}, {math.Inf(-1), 0}, {math.Copysign(0, -1), 0},
		{dec("0"), 0}, {dec("-0"), 0}, {dec("-1024"), 0}, {dec("-1.5"), 0}, {dec("NaN"), 0}, {dec("-Infinity"), 0},
		{nil, 0}, {"1024", 0}, {true, 0}, {bson.MinKey{}, 0},
	} {
		cmd := mustDoc(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: c.scale}, {Key: "$db", Value: "x"}})
		scale, fwd, err := dbStatsScale(cmd)
		if err != nil {
			t.Errorf("scale %v: %v", c.scale, err)
			continue
		}
		sent, _ := bsonutil.Lookup(fwd, "scale")
		if _, hasDB := bsonutil.Lookup(fwd, "$db"); hasDB || scale != c.want {
			t.Errorf("scale %v: got %d, sent %v, want %d", c.scale, scale, bson.Raw(fwd), c.want)
		}
		if c.want != 0 && (sent.Type != bsoncore.TypeInt32 || sent.Int32() != 1) {
			t.Errorf("scale %v: sent %v, want int32 1", c.scale, sent)
		}
		if orig, _ := bsonutil.Lookup(cmd, "scale"); c.want == 0 && !orig.Equal(sent) {
			t.Errorf("scale %v: sent %v, want it unchanged", c.scale, sent)
		}
	}
	for _, s := range []string{"1.5", "0.999", "1E-6000", "1E+19", "9223372036854775808", "1E+20", "1E+6000", "Infinity"} {
		cmd := mustDoc(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: dec(s)}})
		if _, _, err := dbStatsScale(cmd); err == nil || err.Code != mongoerr.CodeNotImplemented ||
			!strings.Contains(err.Message, "a scale of "+dec(s).String()+" in dbStats") {
			t.Errorf("decimal scale %s: %v", s, err)
		}
	}
	for _, f := range []float64{9223372036854775808.0, 1e300, math.Inf(1)} {
		cmd := mustDoc(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: f}})
		want := "shardshim v1 does not support a scale of " + strconv.FormatFloat(f, 'g', -1, 64) + " in dbStats: MongoDB and " +
			"Amazon DocumentDB convert fractional decimal scales and scales beyond the int64 range differently; use an " +
			"integer from 1 to 9223372036854775807"
		if _, _, err := dbStatsScale(cmd); err == nil || err.Code != mongoerr.CodeNotImplemented || err.Message != want {
			t.Errorf("double scale %v: %v", f, err)
		}
	}
	h := newHarness(t)
	r := h.do(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: dec("2.5")}})
	if errCode(r) != mongoerr.CodeNotImplemented || len(h.shards[0].calls()) != 0 {
		t.Errorf("decimal 2.5: %v", bson.Raw(r))
	}
}

// A scale the shim forwards unchanged is normally rejected by every shard;
// the first shard's error is relayed as it is. MongoDB ignores a null
// scale.
func TestDBStatsForwardedScale(t *testing.T) {
	h := newHarness(t)
	bad := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "Scale factor must be greater than zero"},
		{Key: "code", Value: int32(2)}, {Key: "codeName", Value: "BadValue"}}
	statsShards(h, []bson.D{append(bad, bson.E{Key: "operationTime", Value: bson.Timestamp{T: 1}}), bad, bad}, nil)
	wantDoc(t, "scale 0", h.do(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 0}}), bad)
	wantDoc(t, "sent", sentStats(t, h.shards[1]), bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 0}})

	ok := func(f int64) bson.D {
		return bson.D{{Key: "collections", Value: int64(1)}, {Key: "dataSize", Value: 2.0}, {Key: "scaleFactor", Value: f}, {Key: "ok", Value: 1.0}}
	}
	statsShards(h, []bson.D{ok(1), ok(1), ok(1)}, nil)
	wantDoc(t, "scale null", h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: nil}}),
		bson.D{{Key: "collections", Value: int64(3)}, {Key: "shardedCollections", Value: int64(0)}, {Key: "dataSize", Value: 6.0},
			{Key: "scaleFactor", Value: int64(1)}, {Key: "ok", Value: 1.0}})
	statsShards(h, []bson.D{ok(1), ok(1), ok(7)}, nil)
	r := h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: nil}})
	if errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s3 applied a scale factor of 7 that shardshim did not expect" {
		t.Errorf("unexpected scale factor: %v", bson.Raw(r))
	}
	odd := ok(1)
	odd[2].Value = 1.5
	statsShards(h, []bson.D{ok(1), odd, ok(1)}, nil)
	r = h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: "x"}})
	if errCode(r) != mongoerr.CodeInternalError || errMsg(r) != `shard s2 applied a scale factor of {"$numberDouble":"1.5"} that shardshim did not expect` {
		t.Errorf("non-integral scale factor: %v", bson.Raw(r))
	}
}

func TestDBStatsCollectionsCount(t *testing.T) {
	stats := func(n int32) bson.D { return bson.D{{Key: "collections", Value: n}, {Key: "ok", Value: int32(1)}} }
	for _, c := range []struct {
		name  string
		lists [][]string
		colls []int32
		want  int32
	}{
		{"no sharded collection exists", [][]string{nil, nil, nil}, []int32{2, 0, 0}, 2 + 2},
		{"one on every shard", [][]string{{"users"}, {"users"}, {"users"}}, []int32{3, 1, 1}, 5 - 3 + 2},
		{"both on some shards", [][]string{{"users", "events"}, {"events:collection"}, {}}, []int32{2, 1, 0}, 3 - 3 + 2},
		{"views and unknown names are not sharded collections", [][]string{{"users:view", "other", "events:timeseries"}, {}, {}},
			[]int32{1, 0, 0}, 1 + 2},
	} {
		h := newHarness(t)
		statsShards(h, []bson.D{stats(c.colls[0]), stats(c.colls[1]), stats(c.colls[2])}, c.lists)
		wantDoc(t, c.name, h.do(bson.D{{Key: "dbStats", Value: 1}}), bson.D{{Key: "collections", Value: c.want},
			{Key: "shardedCollections", Value: int32(2)}, {Key: "ok", Value: int32(1)}})
	}

	// A database without sharded collections needs no listCollections.
	h := newHarness(t)
	statsShards(h, []bson.D{stats(2), stats(0), stats(0)}, nil)
	wantDoc(t, "unsharded database", h.dbStatsOn("plain", bson.D{{Key: "dbstats", Value: 1}}),
		bson.D{{Key: "collections", Value: int32(2)}, {Key: "shardedCollections", Value: int32(0)}, {Key: "ok", Value: int32(1)}})
	for i, s := range h.shards {
		if calls := s.calls(); len(calls) != 1 || bsonutil.FirstKey(calls[0].cmd) != "dbstats" || calls[0].db != "plain" {
			t.Errorf("shard %d received %+v", i, calls)
		}
	}
}

func TestDBStatsNonexistentDatabase(t *testing.T) {
	h := newHarness(t)
	empty := mongoStats(0, 0, 0, 0, 0, 0, 0, 0, 0)
	statsShards(h, []bson.D{empty, empty, empty}, nil)
	want := func(sharded int64) bson.D {
		return bson.D{{Key: "db", Value: "app"}, {Key: "collections", Value: sharded}, {Key: "shardedCollections", Value: sharded},
			{Key: "views", Value: int64(0)}, {Key: "objects", Value: int64(0)}, {Key: "avgObjSize", Value: 0.0},
			{Key: "dataSize", Value: 0.0}, {Key: "storageSize", Value: 0.0}, {Key: "indexes", Value: int64(0)},
			{Key: "indexSize", Value: 0.0}, {Key: "totalSize", Value: 0.0}, {Key: "scaleFactor", Value: int64(1024)},
			{Key: "fsUsedSize", Value: 0.0}, {Key: "fsTotalSize", Value: 0.0}, {Key: "ok", Value: 1.0}}
	}
	// The configured sharded collections count, although none exists.
	wantDoc(t, "app", h.do(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 1024}}), want(2))
	wantDoc(t, "other", h.dbStatsOn("nosuchdb", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 1024}}), want(0))
}

func TestDBStatsTypes(t *testing.T) {
	h := newHarness(t)
	statsShards(h, []bson.D{
		{{Key: "collections", Value: int32(math.MaxInt32)}, {Key: "views", Value: int32(1)}, {Key: "objects", Value: int64(math.MaxInt64)},
			{Key: "indexes", Value: int32(1)}, {Key: "dataSize", Value: int64(10)}, {Key: "storageSize", Value: int32(10)},
			{Key: "avgObjSize", Value: int32(0)}, {Key: "scaleFactor", Value: int32(1)}, {Key: "ok", Value: 1.0}},
		{{Key: "collections", Value: int32(math.MaxInt32)}, {Key: "views", Value: int64(1)}, {Key: "objects", Value: int64(1)},
			{Key: "indexes", Value: 1.0}, {Key: "dataSize", Value: int64(9)}, {Key: "storageSize", Value: int32(10)}, {Key: "ok", Value: 1.0}},
		{{Key: "collections", Value: int32(0)}, {Key: "views", Value: int32(1)}, {Key: "objects", Value: int64(1)},
			{Key: "indexes", Value: int32(1)}, {Key: "ok", Value: 1.0}},
	}, [][]string{{"users"}, {"users"}, {}})
	r := h.do(bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 4}})
	wantDoc(t, "types", r, bson.D{
		{Key: "collections", Value: int64(2*math.MaxInt32 - 2 + 2)}, // an int32 sum that overflows becomes int64
		{Key: "shardedCollections", Value: int64(2)},                // the type of collections
		{Key: "views", Value: int64(3)},                             // int32 + int64 is int64
		{Key: "objects", Value: float64(math.MaxInt64) + 2},         // an int64 sum that overflows becomes a double
		{Key: "indexes", Value: 3.0},
		{Key: "dataSize", Value: int64(19 / 4)},    // integer sizes are divided like integers
		{Key: "storageSize", Value: int32(20 / 4)}, // and keep their type
		{Key: "avgObjSize", Value: int32(0)},       // 19 / (MaxInt64+2) truncated
		{Key: "scaleFactor", Value: int32(4)},
		{Key: "ok", Value: 1.0}})

	statsShards(h, []bson.D{
		{{Key: "collections", Value: 1.0}, {Key: "objects", Value: int32(3)}, {Key: "dataSize", Value: int32(10)},
			{Key: "avgObjSize", Value: int64(0)}, {Key: "scaleFactor", Value: 1.0}, {Key: "ok", Value: 1.0}},
		{{Key: "collections", Value: int64(1)}, {Key: "objects", Value: int32(-4)}, {Key: "ok", Value: 1.0}},
		{{Key: "collections", Value: int32(-5)}, {Key: "objects", Value: int32(math.MinInt32)}, {Key: "ok", Value: 1.0}},
	}, nil)
	r = h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: int64(1) << 40}})
	wantDoc(t, "double counts", r, bson.D{{Key: "collections", Value: -3.0}, {Key: "shardedCollections", Value: 0.0},
		{Key: "objects", Value: int64(math.MinInt32) - 1}, {Key: "dataSize", Value: int32(0)},
		{Key: "avgObjSize", Value: int64(0)}, {Key: "scaleFactor", Value: float64(int64(1) << 40)}, {Key: "ok", Value: 1.0}})

	// int64 sums that overflow below zero become doubles too.
	n := number{}
	for _, v := range []int64{math.MinInt64, -1} {
		n.add(bsoncore.Value{Type: bsoncore.TypeInt64, Data: bsoncore.AppendInt64(nil, v)})
	}
	if n.t != bsoncore.TypeDouble || n.f != float64(math.MinInt64)-1 {
		t.Errorf("negative overflow: %+v", n)
	}
}

func TestDBStatsAverageObjectSize(t *testing.T) {
	h := newHarness(t)
	// avgObjSize is never scaled, and is recomputed from the sums.
	stats := func(objects int64, data float64) bson.D {
		return bson.D{{Key: "collections", Value: int64(1)}, {Key: "objects", Value: objects}, {Key: "avgObjSize", Value: 1.0},
			{Key: "dataSize", Value: data}, {Key: "ok", Value: 1.0}}
	}
	statsShards(h, []bson.D{stats(3, 30), stats(1, 70), stats(0, 0)}, nil)
	wantDoc(t, "avg", h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 10}}),
		bson.D{{Key: "collections", Value: int64(3)}, {Key: "shardedCollections", Value: int64(0)}, {Key: "objects", Value: int64(4)},
			{Key: "avgObjSize", Value: 25.0}, {Key: "dataSize", Value: 10.0}, {Key: "ok", Value: 1.0}})
	// Without dataSize and objects, it is 0.
	only := bson.D{{Key: "avgObjSize", Value: 5.0}, {Key: "ok", Value: 1.0}}
	statsShards(h, []bson.D{only, only, only}, nil)
	wantDoc(t, "no sums", h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}}),
		bson.D{{Key: "avgObjSize", Value: 0.0}, {Key: "ok", Value: 1.0}})
}

// Fields without a roll-up rule are left out; fields only other shards
// return are ignored; fields missing on other shards are summed over the
// shards that return them.
func TestDBStatsFields(t *testing.T) {
	h := newHarness(t)
	statsShards(h, []bson.D{
		{{Key: "ok", Value: 1.0}, {Key: "views", Value: int64(1)}, {Key: "raw", Value: bson.D{}}, {Key: "db", Value: "x"},
			{Key: "collections", Value: int64(2)}, {Key: "$gleStats", Value: 1}},
		{{Key: "collections", Value: int64(1)}, {Key: "fileSize", Value: 9.0}, {Key: "ok", Value: 1.0}},
		{{Key: "collections", Value: int64(1)}, {Key: "views", Value: int64(2)}, {Key: "ok", Value: 1.0}},
	}, nil)
	wantDoc(t, "fields", h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}}), bson.D{{Key: "ok", Value: 1.0},
		{Key: "views", Value: int64(3)}, {Key: "db", Value: "x"}, {Key: "collections", Value: int64(4)},
		{Key: "shardedCollections", Value: int64(0)}})

	statsShards(h, []bson.D{
		{{Key: "collections", Value: int64(1)}, {Key: "ok", Value: 1.0}},
		{{Key: "collections", Value: int64(1)}, {Key: "ok", Value: 1.0}},
		{{Key: "collections", Value: int64(1)}, {Key: "storageSize", Value: "big"}, {Key: "ok", Value: 1.0}},
	}, nil)
	r := h.dbStatsOn("x", bson.D{{Key: "dbStats", Value: 1}})
	if errCode(r) != mongoerr.CodeInternalError || errMsg(r) != `shard s3 returned dbStats field "storageSize" of type string, which is not a number` {
		t.Errorf("non-numeric field: %v", bson.Raw(r))
	}
}

func TestDBStatsErrors(t *testing.T) {
	h := newHarness(t)
	ok := mongoStats(1, 0, 1, 1, 1, 1, 1, 1, 1)
	unknown := bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "BSON field 'dbStats.foo' is an unknown field."},
		{Key: "code", Value: int32(40415)}, {Key: "codeName", Value: "IDLUnknownField"}}
	statsShards(h, []bson.D{unknown, unknown, unknown}, nil)
	wantDoc(t, "relayed", h.do(bson.D{{Key: "dbStats", Value: 1}, {Key: "foo", Value: 1}}), unknown)

	statsShards(h, []bson.D{ok, ok, unknown}, nil)
	r := h.do(bson.D{{Key: "dbStats", Value: 1}})
	if errCode(r) != 40415 || errMsg(r) != "shard s3: BSON field 'dbStats.foo' is an unknown field." {
		t.Errorf("shard 3: %v", bson.Raw(r))
	}

	statsShards(h, []bson.D{ok, ok, ok}, nil)
	h.shards[1].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("boom") }
	r = h.do(bson.D{{Key: "dbStats", Value: 1}})
	if errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard s2: boom" {
		t.Errorf("transport: %v", bson.Raw(r))
	}

	statsShards(h, []bson.D{ok, ok, ok}, nil)
	h.shards[2].find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "denied"}, {Key: "code", Value: int32(13)},
			{Key: "codeName", Value: "Unauthorized"}}), nil
	}
	r = h.do(bson.D{{Key: "dbStats", Value: 1}})
	if errCode(r) != 13 || errMsg(r) != "shard s3: denied" {
		t.Errorf("listCollections: %v", bson.Raw(r))
	}

	// A dbStats error wins over a listCollections error.
	h.shards[0].run = func(int, bsoncore.Document) (bsoncore.Document, error) { return mustDoc(unknown), nil }
	wantDoc(t, "dbStats first", h.do(bson.D{{Key: "dbStats", Value: 1}}), unknown)
}

func TestDBStatsTimeout(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Timeout = 20 * time.Millisecond })
	ok := mongoStats(1, 0, 1, 1, 1, 1, 1, 1, 1)
	statsShards(h, []bson.D{ok, ok, ok}, nil)
	blocking := &blockingBackend{fakeBackend: h.shards[1]}
	h.r.shards[1] = blocking
	r := h.do(bson.D{{Key: "dbStats", Value: 1}})
	if errCode(r) != mongoerr.CodeNetworkTimeout || errMsg(r) != "shard s2: no reply within the backend timeout of 20ms" {
		t.Errorf("timeout: %v", bson.Raw(r))
	}
	if blocking.hadDeadline.Load() {
		t.Error("backend context has a deadline")
	}
}

func TestDBStatsRejections(t *testing.T) {
	h := newHarness(t)
	for _, c := range []struct {
		db   string
		cmd  bson.D
		code int32
		msg  string
	}{
		{ReservedDatabase, bson.D{{Key: "dbStats", Value: 1}}, mongoerr.CodeInvalidNamespace, "reserved"},
		{"APP", bson.D{{Key: "dbstats", Value: 1}}, mongoerr.CodeInvalidNamespace, `"APP" differs only in case from "app"`},
		{"app", bson.D{{Key: "dbStats", Value: 1}, {Key: "scale", Value: 1}, {Key: "scale", Value: 1024}}, mongoerr.CodeIDLDuplicateField,
			"BSON field 'dbStats.scale' is a duplicate field"},
		{"app", bson.D{{Key: "dbstats", Value: 1}, {Key: "freeStorage", Value: 1}, {Key: "freeStorage", Value: 0}},
			mongoerr.CodeIDLDuplicateField, "BSON field 'dbStats.freeStorage' is a duplicate field"},
		{"app", bson.D{{Key: "dbStats", Value: 1}, {Key: "$readPreference", Value: 1}}, mongoerr.CodeFailedToParse, "invalid $readPreference"},
		{"app", bson.D{{Key: "DBSTATS", Value: 1}}, mongoerr.CodeCommandNotFound, "no such command: 'DBSTATS'"},
	} {
		r := h.dbStatsOn(c.db, c.cmd)
		if errCode(r) != c.code || !strings.Contains(errMsg(r), c.msg) {
			t.Errorf("%s %v: %v", c.db, c.cmd, bson.Raw(r))
		}
	}
	for i, s := range h.shards {
		if n := len(s.calls()); n != 0 {
			t.Errorf("shard %d received %d commands", i, n)
		}
	}
}
