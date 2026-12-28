package router

import (
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// dbStatsCounts are the dbStats fields that count something; they are
// summed over the shards and never scaled. collections is adjusted for
// sharded collections (see dbStats).
var dbStatsCounts = map[string]bool{"collections": true, "views": true, "objects": true, "indexes": true}

// dbStatsSizes are the dbStats fields that hold a number of bytes; they
// are summed over the shards and then divided by the client's scale.
// Every shard has its own file system, so the fs* fields are summed too.
var dbStatsSizes = map[string]bool{
	"dataSize": true, "storageSize": true, "freeStorageSize": true, "indexSize": true,
	"indexFreeStorageSize": true, "totalSize": true, "totalFreeStorageSize": true,
	"fsUsedSize": true, "fsTotalSize": true, "fileSize": true, // fileSize: Amazon DocumentDB
}

// dbStats runs dbStats on every shard and combines the replies into one,
// with the fields of the first shard's reply, in its order, plus
// shardedCollections, the number of sharded collections configured in the
// database, right after collections. Counts and sizes are summed, sizes are
// scaled once after summing, and avgObjSize is recomputed from the sums.
// collections counts each sharded collection once, whether it exists on
// several shards or on none: it is the sum of the shards' collections,
// minus every shard's copy of a sharded collection (found with
// listCollections), plus shardedCollections. Fields with no roll-up rule
// are left out, as mongos does.
func (r *Router) dbStats(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	rp, err := readPreference(cmd)
	if err != nil {
		return nil, err
	}
	scale, fwd, err := dbStatsScale(cmd)
	if err != nil {
		return nil, err
	}
	sharded := r.shardedIn(db)

	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	var lists []shardReply
	var wg sync.WaitGroup
	if len(sharded) > 0 {
		lc := listShardedCommand(sharded)
		wg.Add(1)
		go func() {
			defer wg.Done()
			lists = r.fanout(ctx, "listCollections", func(ctx context.Context, b Backend) (bsoncore.Document, error) {
				return b.Find(ctx, db, db+".$cmd.listCollections", lc, rp)
			})
		}()
	}
	stats := r.runOnAll(ctx, db, fwd, rp)
	wg.Wait()
	if reply := failureOf(stats); reply != nil {
		return reply, nil
	}
	if reply := failureOf(lists); reply != nil {
		return reply, nil
	}
	if scale == 0 {
		// The client's scale was forwarded as is (see dbStatsScale) and
		// every shard accepted it, so it must have meant no scaling.
		for _, s := range stats {
			if err := checkScaleFactor(s, s.reply); err != nil {
				return nil, err
			}
		}
		scale = 1
	}
	copies := int64(0) // shard copies of sharded collections
	for _, l := range lists {
		copies += countCollections(l.reply, sharded)
	}
	return rollUpDBStats(stats, scale, copies, int64(len(sharded)))
}

// shardedIn returns the names of the sharded collections configured in db,
// sorted.
func (r *Router) shardedIn(db string) []string {
	var out []string
	for ns := range r.opts.ShardKeys {
		if d, coll, _ := strings.Cut(ns, "."); d == db {
			out = append(out, coll)
		}
	}
	slices.Sort(out)
	return out
}

// listShardedCommand returns a listCollections command that lists the
// named collections that exist on a shard.
func listShardedCommand(names []string) bsoncore.Document {
	in := bsoncore.NewArrayBuilder()
	for _, n := range names {
		in.AppendString(n)
	}
	return bsoncore.NewDocumentBuilder().
		AppendInt32("listCollections", 1).
		StartDocument("filter").StartDocument("name").AppendArray("$in", in.Build()).FinishDocument().FinishDocument().
		AppendBoolean("nameOnly", true).
		StartDocument("cursor").AppendInt64("batchSize", int64(len(names))+1).FinishDocument().
		Build()
}

// countCollections returns the number of collections (not views) among
// names in a listCollections reply.
func countCollections(reply bsoncore.Document, names []string) int64 {
	cur, _ := bsonutil.Lookup(reply, "cursor")
	doc, _ := cur.DocumentOK()
	batch, _ := bsonutil.Lookup(doc, "firstBatch")
	arr, _ := batch.ArrayOK()
	n := int64(0)
	for _, v := range bsonutil.Values(arr) {
		entry, _ := v.DocumentOK()
		name, _ := bsonutil.Lookup(entry, "name")
		typ, hasType := bsonutil.Lookup(entry, "type")
		if s, ok := name.StringValueOK(); ok && slices.Contains(names, s) &&
			(!hasType || typ.Type == bsoncore.TypeString && typ.StringValue() == "collection") {
			n++
		}
	}
	return n
}

// dbStatsScale returns the client's scale and the dbStats command to send
// to the shards (see commandScale).
func dbStatsScale(cmd bsoncore.Document) (int64, bsoncore.Document, *mongoerr.Error) {
	return commandScale(cmd, dbStatsScaleRule)
}

// rollUpDBStats combines the successful dbStats replies of every shard (see
// dbStats). copies is the number of shard copies of sharded collections,
// and sharded the number of sharded collections configured in the database.
func rollUpDBStats(stats []shardReply, scale, copies, sharded int64) (bsoncore.Document, *mongoerr.Error) {
	sums := map[string]*number{}
	for _, s := range stats {
		for _, e := range bsonutil.Elements(s.reply) {
			k := e.Key()
			if !dbStatsCounts[k] && !dbStatsSizes[k] {
				continue
			}
			if sums[k] == nil {
				sums[k] = &number{}
			}
			if !sums[k].add(e.Value()) {
				return nil, mongoerr.New(mongoerr.CodeInternalError,
					"shard %s returned dbStats field %q of type %s, which is not a number", s.b.Name(), k, e.Value().Type)
			}
		}
	}

	b := bsoncore.NewDocumentBuilder()
	for _, e := range bsonutil.Elements(stats[0].reply) {
		k, v := e.Key(), e.Value()
		switch {
		case k == "collections":
			c := *sums[k]
			c.addInt(sharded - copies)
			c.append(b, k)
			c.setInt(sharded)
			c.append(b, "shardedCollections")
		case dbStatsCounts[k]:
			sums[k].append(b, k)
		case dbStatsSizes[k]:
			sums[k].scaled(scale).append(b, k)
		case k == "avgObjSize":
			avg := number{t: bsoncore.TypeDouble}
			if v.Type == bsoncore.TypeInt32 || v.Type == bsoncore.TypeInt64 {
				avg.t = v.Type
			}
			data, objects := sums["dataSize"].float(), sums["objects"].float()
			if objects != 0 {
				avg.f = data / objects
				avg.i = int64(avg.f)
			}
			avg.append(b, k)
		case k == "scaleFactor":
			f := number{t: bsoncore.TypeInt64}
			if v.Type == bsoncore.TypeInt32 || v.Type == bsoncore.TypeDouble {
				f.t = v.Type
			}
			f.setInt(scale)
			f.append(b, k)
		case k == "db" || k == "ok":
			b.AppendValue(k, v)
		}
	}
	return b.Build(), nil
}

// number is a sum of BSON numbers that keeps the widest type of its
// terms: int32, int64 (when an int32 sum overflows too) or double (when an
// int64 sum overflows too).
type number struct {
	t bsoncore.Type // 0 until the first term is added
	i int64         // the value when t is an integer type
	f float64       // the value when t is TypeDouble
}

// add adds a numeric BSON value. It reports false for other types.
func (n *number) add(v bsoncore.Value) bool {
	switch v.Type {
	case bsoncore.TypeInt32:
		n.addInt(int64(v.Int32()))
	case bsoncore.TypeInt64:
		if n.t != bsoncore.TypeDouble {
			n.t = bsoncore.TypeInt64
		}
		n.addInt(v.Int64())
	case bsoncore.TypeDouble:
		n.toDouble()
		n.f += v.Double()
	default:
		return false
	}
	return true
}

// addInt adds x, widening the type if the sum overflows it.
func (n *number) addInt(x int64) {
	switch n.t {
	case bsoncore.TypeDouble:
		n.f += float64(x)
		return
	case 0:
		n.t = bsoncore.TypeInt32
	}
	sum := n.i + x
	if (x > 0 && sum < n.i) || (x < 0 && sum > n.i) {
		n.toDouble()
		n.f += float64(x)
		return
	}
	n.i = sum
	if n.t == bsoncore.TypeInt32 && sum != int64(int32(sum)) {
		n.t = bsoncore.TypeInt64
	}
}

// setInt replaces the value with x, keeping the type unless x does not fit
// in an int32.
func (n *number) setInt(x int64) {
	n.i, n.f = 0, float64(x)
	if n.t != bsoncore.TypeDouble {
		n.addInt(x)
	}
}

func (n *number) toDouble() {
	if n.t != bsoncore.TypeDouble {
		n.t, n.f = bsoncore.TypeDouble, float64(n.i)
	}
}

func (n *number) float() float64 {
	if n == nil {
		return 0
	}
	if n.t == bsoncore.TypeDouble {
		return n.f
	}
	return float64(n.i)
}

// scaled returns the value divided by scale: exactly for doubles, as both
// servers scale doubles, and with integer division for integers.
func (n *number) scaled(scale int64) number {
	out := *n
	if out.t == bsoncore.TypeDouble {
		out.f /= float64(scale)
	} else {
		out.i /= scale
	}
	return out
}

func (n number) append(b *bsoncore.DocumentBuilder, key string) {
	switch n.t {
	case bsoncore.TypeInt32:
		b.AppendInt32(key, int32(n.i))
	case bsoncore.TypeInt64:
		b.AppendInt64(key, n.i)
	default:
		b.AppendDouble(key, n.f)
	}
}
