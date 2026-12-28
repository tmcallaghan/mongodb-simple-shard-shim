package router

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Collection statistics of a sharded collection (collStats and $collStats)
// are gathered from every shard and combined: the reply holds the rolled-up
// statistics of the whole collection and, under shards, every shard's own
// statistics. The shards are asked for unscaled values; the totals and
// every shard's entry are then scaled the way the shards scale their own
// values, so that an entry equals the shard's own reply for the client's
// scale. Fields without a roll-up rule appear in the shards' entries only.

// statsRule says how a statistics field is combined over the shards.
type statsRule uint8

const (
	breakdownOnly    statsRule = iota // not rolled up
	subDocument                       // a document whose fields have their own rules
	summed                            // the sum over the shards that report it
	sizeSummed                        // a number of bytes: summed, then scaled
	scaledOnly                        // a number of bytes that is not rolled up, but scaled in the entries
	commonValue                       // the value every shard reports, if they all report the same
	allTrue                           // true only if every shard that reports it reports true
	averageSize                       // size / count of the sums
	distinctIndexes                   // the number of distinct index names in indexSizes
	scaleFactorOf                     // the client's scale
	totalSizeOf                       // a size; see totalSize
	hitRatio                          // 100 * hits / (hits + reads) of the summed block counters
	compressionRatio                  // input_bytes / output_bytes of the sums
	unusedPercent                     // 100 * unusedBytes / storageSize of the sums
	deadPercent                       // 100 * deadDocFragmentsCount / totalDocFragmentsCount of the sums
	mergedHistogram                   // the latency histograms, with counts summed per bucket
	shimHost                          // $collStats and $indexStats host: the shim's
	shimTime                          // $collStats localTime: the shim's
	firstValue                        // the value of the first shard that reports it
	earliest                          // the earliest of the dates
	blocksHitRatio                    // 100 * blksHit / (blksHit + blksRead) of the sums
	unusedSizeRatio                   // 100 * unusedSizeBytes / size of the sums
)

// storageRules are the rules for the fields of the collStats command and
// of $collStats storageStats, by path. MongoDB returns ns, size, count,
// avgObjSize, numOrphanDocs, storageSize, freeStorageSize, capped (and,
// for capped collections, max and maxSize), wiredTiger, nindexes,
// indexDetails, indexBuilds, totalIndexSize, indexSizes, totalSize and
// scaleFactor; Amazon DocumentDB its own set. See storageRule for the
// fields under indexSizes, storageSizeStats, opCounter and MVCCIdStats.
var storageRules = map[string]statsRule{
	"ns": commonValue, "size": sizeSummed, "count": summed, "avgObjSize": averageSize, "numOrphanDocs": summed,
	"storageSize": sizeSummed, "freeStorageSize": sizeSummed, "capped": allTrue, "maxSize": scaledOnly,
	"nindexes": distinctIndexes, "totalIndexSize": sizeSummed, "indexSizes": subDocument, "totalSize": totalSizeOf,
	"scaleFactor": scaleFactorOf,
	// Amazon DocumentDB
	"storageSizeStats": subDocument, "collScans": summed, "idxScans": summed, "opCounter": subDocument,
	"lastReset": commonValue, "MVCCIdStats": subDocument,
	"unusedStorageSize": subDocument, "unusedStorageSize.unusedBytes": summed,
	"unusedStorageSize.unusedPercent": unusedPercent, "unusedStorageSize.storageSegmentBase": subDocument,
	"unusedStorageSize.storageSegmentBase.unusedBytes": summed,
	"compression": subDocument, "compression.enable": commonValue, "compression.threshold": commonValue,
	"compression.algorithm": commonValue, "compression.usingDictionary": commonValue,
	"compression.compressor_stats":                        subDocument,
	"compression.compressor_stats.input_bytes":            summed,
	"compression.compressor_stats.output_bytes":           summed,
	"compression.compressor_stats.compression_operations": summed,
	"compression.compressor_stats.compression_ratio":      compressionRatio,
	"cacheStats": subDocument, "cacheStats.collBlksHit": summed, "cacheStats.collBlksRead": summed,
	"cacheStats.collHitRatio": hitRatio, "cacheStats.idxBlksHit": summed, "cacheStats.idxBlksRead": summed,
	"cacheStats.idxHitRatio": hitRatio,
	"gcRuntimeStats":         subDocument, "gcRuntimeStats.numRuns": summed,
	"documentFragmentStats":                                            subDocument,
	"documentFragmentStats.combinedStatsAvailability":                  commonValue,
	"documentFragmentStats.storageSegmentBase":                         subDocument,
	"documentFragmentStats.storageSegmentBase.statsAvailability":       commonValue,
	"documentFragmentStats.storageSegmentBase.totalDocFragmentsCount":  summed,
	"documentFragmentStats.storageSegmentBase.deadDocFragmentsCount":   summed,
	"documentFragmentStats.storageSegmentBase.deadDocFragmentsPercent": deadPercent,
	"documentFragmentStats.storageSegmentBase.deadDocFragmentBytes":    summed,
}

// stageRules are the rules for the fields of a $collStats document, other
// than those under storageStats (see stageRule).
var stageRules = map[string]statsRule{
	"ns": commonValue, "host": shimHost, "localTime": shimTime, "storageStats": subDocument, "count": summed,
	"latencyStats": subDocument, "queryExecStats": subDocument, "queryExecStats.collectionScans": subDocument,
	"queryExecStats.idxScans": summed, "queryExecStats.opCounter": subDocument, "queryExecStats.lastReset": commonValue,
}

// latencyRules are the rules for the fields of each latencyStats category
// (commands, reads, writes, transactions).
var latencyRules = map[string]statsRule{
	"latency": summed, "ops": summed, "queryableEncryptionLatencyMicros": summed, "histogram": mergedHistogram,
}

// storageRule returns the rule for the collStats field at path.
func storageRule(path string) statsRule {
	if r, ok := storageRules[path]; ok {
		return r
	}
	switch first, _, _ := strings.Cut(path, "."); first {
	case "indexSizes", "storageSizeStats":
		return sizeSummed
	case "opCounter":
		return summed
	case "MVCCIdStats":
		return commonValue
	}
	return breakdownOnly
}

// stageRule returns the rule for the $collStats field at path.
func stageRule(path string) statsRule {
	if rest, ok := strings.CutPrefix(path, "storageStats."); ok {
		return storageRule(rest)
	}
	if r, ok := stageRules[path]; ok {
		return r
	}
	parts := strings.Split(path, ".")
	switch {
	case parts[0] == "latencyStats" && len(parts) == 2:
		return subDocument
	case parts[0] == "latencyStats" && len(parts) == 3:
		return latencyRules[parts[2]]
	case len(parts) == 3 && parts[0] == "queryExecStats" && (parts[1] == "collectionScans" || parts[1] == "opCounter"):
		return summed
	}
	return breakdownOnly
}

// collStatsMissingCodes are the error codes with which a shard reports
// that the collection doesn't exist there: Amazon DocumentDB's collStats
// replies "Collection not found" (10), and MongoDB's $collStats fails with
// NamespaceNotFound (26) when it is asked for storageStats, count or
// queryExecStats. MongoDB's collStats reports zeros instead, and
// DocumentDB's $collStats returns no document.
var collStatsMissingCodes = map[int32]bool{10: true, 26: true}

// shardStats is one shard's statistics document, or nil if the collection
// doesn't exist on the shard.
type shardStats struct {
	b   Backend
	doc bsoncore.Document
}

// collStats runs the collStats command. On an unsharded collection, or
// when the command names no collection, it is forwarded to the first shard
// and its reply is relayed with sharded: false. On a sharded collection it
// runs on every shard, and the reply holds the rolled-up statistics,
// sharded: true, and every shard's own reply (without ok and the fields
// that describe the shard's server) under shards.
func (r *Router) collStats(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	rp, err := readPreference(cmd)
	if err != nil {
		return nil, err
	}
	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	name := bsonutil.Elements(cmd)[0].Value()
	if coll, ok := name.StringValueOK(); !ok || r.opts.ShardKeys[db+"."+coll] == "" {
		b := r.shards[0]
		reply, rerr := b.RunCommand(ctx, db, forwardable(cmd), rp)
		if rerr != nil {
			return nil, r.transportError(ctx, b, rerr)
		}
		return withSharded(relay(b, reply)), nil
	}
	scale, fwd, err := commandScale(cmd, collStatsScaleRule)
	if err != nil {
		return nil, err
	}
	results := r.runOnAll(ctx, db, fwd, rp)
	all, missing, reply := collect(results, func(s shardReply) (bsoncore.Document, bool) {
		if bsonutil.IsOK(s.reply) {
			return s.reply, true
		}
		return nil, false
	})
	if reply != nil {
		return reply, nil
	}
	if missing == len(all) {
		// The collection exists nowhere: reply as one server would.
		return relay(results[0].b, results[0].reply), nil
	}
	var ok bsoncore.Value // the first reply's
	for i := range all {
		if all[i].doc == nil {
			continue
		}
		if ok.Type == 0 {
			ok, _ = bsonutil.Lookup(all[i].doc, "ok")
		}
		all[i].doc = bsonutil.Filter(stripReply(all[i].doc), func(k string) bool { return k != "ok" })
	}
	if scale == 0 {
		if scale, err = forwardedScale(all, false); err != nil {
			return nil, err
		}
	}
	c := combiner{scale: scale, rule: storageRule, what: "collStats"}
	b, err := c.rollUp(all)
	if err != nil {
		return nil, err
	}
	b.AppendBoolean("sharded", true)
	b.AppendDocument("shards", c.breakdown(all))
	return b.AppendValue("ok", ok).Build(), nil
}

// withSharded adds sharded: false before ok to a successful reply, as
// mongos does for unsharded collections.
func withSharded(reply bsoncore.Document) bsoncore.Document {
	if !bsonutil.IsOK(reply) {
		return reply
	}
	b := bsoncore.NewDocumentBuilder()
	for _, e := range bsonutil.Elements(reply) {
		if e.Key() == "ok" {
			b.AppendBoolean("sharded", false)
		}
		b.AppendValue(e.Key(), e.Value())
	}
	return b.Build()
}

// collect classifies every shard's result with entry, which returns the
// shard's statistics document from a successful reply, or false if the
// reply says that the collection doesn't exist on the shard. It returns
// every shard's statistics (doc is nil where the collection is missing),
// the number of shards where it is missing, and, if a shard failed
// otherwise, the client reply for the failure (see failureOf).
func collect(results []shardReply, entry func(shardReply) (bsoncore.Document, bool)) ([]shardStats, int, bsoncore.Document) {
	all := make([]shardStats, len(results))
	var failed []shardReply
	missing := 0
	for i, s := range results {
		all[i].b = s.b
		if s.err != nil {
			failed = append(failed, s)
			continue
		}
		if code, _, _ := errorFields(s.reply); !bsonutil.IsOK(s.reply) && collStatsMissingCodes[code] {
			missing++
			continue
		}
		doc, ok := entry(s)
		switch {
		case ok:
			all[i].doc = doc
		case bsonutil.IsOK(s.reply):
			missing++
		default:
			failed = append(failed, s)
		}
	}
	return all, missing, failureOf(failed)
}

// forwardedScale returns the scale when the client's scale was forwarded
// unchanged (see rewriteScale) and every shard accepted it: it must have
// meant no scaling, as every scaleFactor must show. stage selects the
// scaleFactor of $collStats storageStats.
func forwardedScale(all []shardStats, stage bool) (int64, *mongoerr.Error) {
	for _, s := range all {
		doc := s.doc
		if stage && doc != nil {
			v, _ := bsonutil.Lookup(doc, "storageStats")
			doc, _ = v.DocumentOK()
		}
		if err := checkScaleFactor(shardReply{b: s.b}, doc); err != nil {
			return 0, err
		}
	}
	return 1, nil
}

// collStatsFirst reports whether the pipeline starts with a $collStats
// stage, alone in its stage document.
func collStatsFirst(pipeline []bsoncore.Value) bool {
	if len(pipeline) == 0 {
		return false
	}
	stage, ok := pipeline[0].DocumentOK()
	return ok && len(bsonutil.Elements(stage)) == 1 && bsonutil.FirstKey(stage) == "$collStats"
}

// collStatsStage runs an aggregation that starts with $collStats on the
// sharded collection ns. It must be the only stage: the shim returns a
// single document with the rolled-up statistics and, under shards, every
// shard's own $collStats document, and would have to run any other stage
// itself.
func (r *Router) collStatsStage(ctx context.Context, db, ns string, cmd bsoncore.Document, pipeline []bsoncore.Value,
	rp *readpref.ReadPref) (bsoncore.Document, *mongoerr.Error) {
	if len(pipeline) > 1 {
		return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
			"stages after $collStats on sharded collection %s (pipeline[1] is %s): the shim combines the clusters' "+
				"statistics into one document and would have to run the other stages itself; run $collStats alone",
			ns, stageName(pipeline[1]))
	}
	spec := bsonutil.Elements(pipeline[0].Document())[0].Value()
	scale, fwd := int64(1), pipeline[0].Document()
	if d, ok := spec.DocumentOK(); ok {
		var err *mongoerr.Error
		if scale, d, err = stageSpec(d); err != nil {
			return nil, err
		}
		fwd = bsoncore.NewDocumentBuilder().AppendDocument("$collStats", d).Build()
	}
	out := make([]byte, 0, len(cmd)+len(fwd))
	idx, out := bsoncore.AppendDocumentStart(out)
	for _, e := range bsonutil.Elements(forwardable(cmd)) {
		if e.Key() == "pipeline" {
			out = bsoncore.AppendArrayElement(out, "pipeline", bsoncore.NewArrayBuilder().AppendDocument(fwd).Build())
		} else {
			out = append(out, e...)
		}
	}
	agg := bsoncore.Document(bsonutil.EndDocument(out, idx))

	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	results := r.fanout(ctx, "aggregate", func(ctx context.Context, b Backend) (bsoncore.Document, error) {
		return b.Find(ctx, db, ns, agg, rp)
	})
	for _, s := range results {
		if errors.Is(s.cause, ErrCursorNotExhausted) {
			return nil, cursorNotExhausted("$collStats aggregation", ns, "set cursor.batchSize")
		}
	}
	var unexpected *mongoerr.Error
	all, missing, reply := collect(results, func(s shardReply) (bsoncore.Document, bool) {
		cur, _ := bsonutil.Lookup(s.reply, "cursor")
		d, _ := cur.DocumentOK()
		batch, _ := bsonutil.Lookup(d, "firstBatch")
		arr, _ := batch.ArrayOK()
		docs := bsonutil.Values(arr)
		switch {
		case len(docs) == 0:
			return nil, false
		case len(docs) > 1 && unexpected == nil:
			unexpected = mongoerr.New(mongoerr.CodeInternalError,
				"shard %s returned %d $collStats documents for %s, want one", s.b.Name(), len(docs), ns)
		}
		doc, _ := docs[0].DocumentOK()
		return doc, true
	})
	if reply != nil {
		return reply, nil
	}
	if unexpected != nil {
		return nil, unexpected
	}
	if missing == len(all) {
		// The collection exists nowhere: reply as one server would.
		return relay(results[0].b, results[0].reply), nil
	}
	if scale == 0 {
		var err *mongoerr.Error
		if scale, err = forwardedScale(all, true); err != nil {
			return nil, err
		}
	}
	c := combiner{scale: scale, rule: stageRule, what: "$collStats", host: r.opts.Host, now: r.opts.Now().UnixMilli()}
	b, err := c.rollUp(all)
	if err != nil {
		return nil, err
	}
	doc := b.AppendDocument("shards", c.breakdown(all)).Build()
	return bsoncore.NewDocumentBuilder().
		StartDocument("cursor").
		AppendArray("firstBatch", bsoncore.NewArrayBuilder().AppendDocument(doc).Build()).
		AppendInt64("id", 0).
		AppendString("ns", ns).
		FinishDocument().
		AppendDouble("ok", 1).
		Build(), nil
}

// stageName returns the name of a pipeline stage, for error messages.
func stageName(v bsoncore.Value) string {
	d, ok := v.DocumentOK()
	if !ok {
		return "not a document"
	}
	return bsonutil.FirstKey(d)
}

// stageSpec validates a $collStats specification for a sharded collection
// and returns the storageStats scale (0 if it is forwarded unchanged, see
// rewriteScale) and the specification to send to the shards, with that
// scale replaced with 1. A field given twice is rejected, as MongoDB does:
// DocumentDB accepts it, and uses one of them.
func stageSpec(spec bsoncore.Document) (int64, bsoncore.Document, *mongoerr.Error) {
	if key, dup := bsonutil.Duplicate(spec); dup {
		return 0, nil, duplicateError("$collStats." + key)
	}
	scale := int64(1)
	b := bsoncore.NewDocumentBuilder()
	for _, e := range bsonutil.Elements(spec) {
		v := e.Value()
		d, ok := v.DocumentOK()
		if !ok {
			b.AppendValue(e.Key(), v)
			continue
		}
		if key, dup := bsonutil.Duplicate(d); dup {
			return 0, nil, duplicateError("$collStats." + e.Key() + "." + key)
		}
		if e.Key() == "storageStats" {
			var err *mongoerr.Error
			if scale, d, err = rewriteScale(d, collStatsStageScaleRule); err != nil {
				return 0, nil, err
			}
		}
		b.AppendDocument(e.Key(), d)
	}
	return scale, b.Build(), nil
}

// combiner rolls up statistics documents and scales them.
type combiner struct {
	scale int64
	rule  func(path string) statsRule
	what  string // the command or stage, in error messages
	host  string // $collStats host
	now   int64  // $collStats localTime, in milliseconds since the epoch
}

// source is one shard's document at some path of its statistics.
type source struct {
	b   Backend
	doc bsoncore.Document
}

// rollUp combines the statistics of the shards where the collection
// exists, and returns a builder holding the rolled-up fields.
func (c *combiner) rollUp(all []shardStats) (*bsoncore.DocumentBuilder, *mongoerr.Error) {
	var docs []source
	for _, s := range all {
		if s.doc != nil {
			docs = append(docs, source{b: s.b, doc: s.doc})
		}
	}
	return c.level("", docs, nil)
}

// breakdown returns every shard's statistics, scaled, by shard name. A
// shard where the collection doesn't exist has an empty document.
func (c *combiner) breakdown(all []shardStats) bsoncore.Document {
	b := bsoncore.NewDocumentBuilder()
	for _, s := range all {
		doc := s.doc
		switch {
		case doc == nil:
			doc = emptyDocument
		case c.scale != 1:
			doc = c.rescale("", doc)
		}
		b.AppendDocument(s.b.Name(), doc)
	}
	return b.Build()
}

// unionKeys returns the field names of docs, at least one: those of the document with
// the most fields (the first of them) in its order, then, in shard order,
// those that only other documents have, each after the fields that precede
// it in its document. The fullest document comes first because MongoDB's
// reply for a collection that doesn't exist on a shard lacks some fields,
// and would otherwise reorder the others. A name that a document repeats
// (such as ns in MongoDB's $collStats document with latencyStats) appears
// once.
func unionKeys(docs []source) []string {
	fullest := 0
	for i, d := range docs {
		if len(bsonutil.Elements(d.doc)) > len(bsonutil.Elements(docs[fullest].doc)) {
			fullest = i
		}
	}
	var keys []string
	for _, d := range append([]source{docs[fullest]}, docs...) {
		prev := -1 // the position in keys of the previous field of d
		for _, e := range bsonutil.Elements(d.doc) {
			if i := slices.Index(keys, e.Key()); i >= 0 {
				prev = max(prev, i)
				continue
			}
			prev++
			keys = slices.Insert(keys, prev, e.Key())
		}
	}
	return keys
}

func join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// level rolls up the documents at path. parent holds the sums of the
// enclosing document.
func (c *combiner) level(path string, docs []source, parent map[string]*number) (*bsoncore.DocumentBuilder, *mongoerr.Error) {
	keys := unionKeys(docs)
	sums := map[string]*number{}
	for _, k := range keys {
		switch c.rule(join(path, k)) {
		case summed, sizeSummed, totalSizeOf:
			n, err := c.sum(join(path, k), k, docs)
			if err != nil {
				return nil, err
			}
			sums[k] = n
		}
	}
	b := bsoncore.NewDocumentBuilder()
	for _, k := range keys {
		p := join(path, k)
		switch c.rule(p) {
		case subDocument:
			var sub []source
			for _, d := range docs {
				if v, ok := bsonutil.Lookup(d.doc, k); ok && v.Type == bsoncore.TypeEmbeddedDocument {
					sub = append(sub, source{b: d.b, doc: v.Document()})
				}
			}
			if len(sub) == 0 {
				continue
			}
			sb, err := c.level(p, sub, sums)
			if err != nil {
				return nil, err
			}
			b.AppendDocument(k, sb.Build())
		case summed:
			sums[k].append(b, k)
		case sizeSummed:
			sums[k].scaledFit(c.scale).append(b, k)
		case totalSizeOf:
			totalSize(sums[k], sums["storageSize"], sums["totalIndexSize"], c.scale).append(b, k)
		case commonValue:
			if v, ok := common(docs, k); ok {
				b.AppendValue(k, v)
			}
		case allTrue:
			b.AppendBoolean(k, everyTrue(docs, k))
		case averageSize:
			average(docs, k, sums["size"], sums["count"]).append(b, k)
		case distinctIndexes:
			if n, ok := indexCount(docs, k); ok {
				n.append(b, k)
			}
		case scaleFactorOf:
			n := number{t: firstType(docs, k)}
			n.setInt(c.scale)
			n.append(b, k)
		case hitRatio:
			prefix := strings.TrimSuffix(k, "HitRatio")
			if hits, reads := sums[prefix+"BlksHit"], sums[prefix+"BlksRead"]; hits != nil && reads != nil {
				b.AppendDouble(k, percent(hits.float(), hits.float()+reads.float()))
			}
		case compressionRatio:
			if in, out := sums["input_bytes"], sums["output_bytes"]; in != nil && out != nil {
				ratio := 1.0
				if out.float() != 0 {
					ratio = in.float() / out.float()
				}
				b.AppendDouble(k, ratio)
			}
		case unusedPercent:
			if unused, storage := sums["unusedBytes"], parent["storageSize"]; unused != nil && storage != nil {
				b.AppendDouble(k, percent(unused.float(), storage.float()))
			}
		case deadPercent:
			if dead, total := sums["deadDocFragmentsCount"], sums["totalDocFragmentsCount"]; dead != nil && total != nil {
				b.AppendDouble(k, percent(dead.float(), total.float()))
			}
		case mergedHistogram:
			h, err := c.histogram(p, docs, k)
			if err != nil {
				return nil, err
			}
			b.AppendArray(k, h)
		case shimHost:
			b.AppendString(k, c.host)
		case shimTime:
			b.AppendDateTime(k, c.now)
		case firstValue:
			v, _ := first(docs, k)
			b.AppendValue(k, v)
		case earliest:
			t, err := c.earliest(p, docs, k)
			if err != nil {
				return nil, err
			}
			b.AppendDateTime(k, t)
		case blocksHitRatio:
			if hits, reads := sums["blksHit"], sums["blksRead"]; hits != nil && reads != nil {
				b.AppendDouble(k, percent(hits.float(), hits.float()+reads.float()))
			}
		case unusedSizeRatio:
			if unused, size := sums["unusedSizeBytes"], parent["size"]; unused != nil && size != nil {
				b.AppendDouble(k, percent(unused.float(), size.float()))
			}
		}
	}
	return b, nil
}

// percent returns 100 * part / whole, or 0 if whole is 0.
func percent(part, whole float64) float64 {
	if whole == 0 {
		return 0
	}
	return 100 * part / whole
}

// sum adds field k of docs, the field at path.
func (c *combiner) sum(path, k string, docs []source) (*number, *mongoerr.Error) {
	n := &number{}
	for _, d := range docs {
		if v, ok := bsonutil.Lookup(d.doc, k); ok && !n.add(v) {
			return nil, c.notNumber(d.b, path, v)
		}
	}
	return n, nil
}

func (c *combiner) notNumber(b Backend, path string, v bsoncore.Value) *mongoerr.Error {
	return mongoerr.New(mongoerr.CodeInternalError, "shard %s returned %s field %q of type %s, which is not a number",
		b.Name(), c.what, path, v.Type)
}

// common returns field k if every document has it, with the same type and
// value.
func common(docs []source, k string) (bsoncore.Value, bool) {
	first, ok := bsonutil.Lookup(docs[0].doc, k)
	for _, d := range docs[1:] {
		v, has := bsonutil.Lookup(d.doc, k)
		ok = ok && has && v.Equal(first)
	}
	return first, ok
}

// everyTrue reports whether field k is true in every document that has it.
func everyTrue(docs []source, k string) bool {
	for _, d := range docs {
		if v, ok := bsonutil.Lookup(d.doc, k); ok && (v.Type != bsoncore.TypeBoolean || !v.Boolean()) {
			return false
		}
	}
	return true
}

// firstType returns the type of the first field k of docs.
func firstType(docs []source, k string) bsoncore.Type {
	var t bsoncore.Type
	for _, d := range slices.Backward(docs) {
		if v, ok := bsonutil.Lookup(d.doc, k); ok {
			t = v.Type
		}
	}
	return t
}

// average returns avgObjSize, size / count of the sums, in the type of the
// first shard's avgObjSize: MongoDB's integer, truncated, or DocumentDB's
// double. It is never scaled, and 0 without documents.
func average(docs []source, k string, size, count *number) number {
	avg := number{t: firstType(docs, k)}
	if size == nil {
		size = &number{t: bsoncore.TypeInt32}
	}
	switch {
	case count.float() == 0:
		avg.setInt(0)
	case avg.t == bsoncore.TypeDouble:
		avg.f = size.float() / count.float()
	case size.t != bsoncore.TypeDouble && count.t != bsoncore.TypeDouble:
		avg.setInt(size.i / count.i)
	default:
		avg.setInt(int64(size.float() / count.float()))
	}
	return avg
}

// indexCount returns the number of distinct index names in the indexSizes
// of docs, in the type of the first shard's nindexes, or false if no shard
// reports indexSizes.
func indexCount(docs []source, k string) (number, bool) {
	var names []source
	for _, d := range docs {
		if v, ok := bsonutil.Lookup(d.doc, "indexSizes"); ok && v.Type == bsoncore.TypeEmbeddedDocument {
			names = append(names, source{doc: v.Document()})
		}
	}
	if len(names) == 0 {
		return number{}, false
	}
	n := number{t: firstType(docs, k)}
	n.setInt(int64(len(unionKeys(names))))
	return n, true
}

// totalSize returns the scaled totalSize: the sum divided by the scale
// for MongoDB's integers, and for DocumentDB's doubles the sum of the
// scaled storageSize and totalIndexSize, as DocumentDB computes it.
func totalSize(total, storage, index *number, scale int64) number {
	if total.t == bsoncore.TypeDouble && scale != 1 && storage != nil && index != nil {
		return number{t: bsoncore.TypeDouble, f: storage.float()/float64(scale) + index.float()/float64(scale)}
	}
	return total.scaledFit(scale)
}

// histogram merges the latency histograms (arrays of {micros, count}) at
// path: the counts are summed per micros, and the buckets are sorted by
// micros, as MongoDB sorts them.
func (c *combiner) histogram(path string, docs []source, k string) (bsoncore.Array, *mongoerr.Error) {
	type bucket struct {
		micros bsoncore.Value
		at     int64
		count  *number
	}
	var buckets []*bucket
	for _, d := range docs {
		v, has := bsonutil.Lookup(d.doc, k)
		if !has {
			continue
		}
		arr, ok := v.ArrayOK()
		if !ok {
			return nil, c.badHistogram(d.b, path)
		}
		for _, bv := range bsonutil.Values(arr) {
			bd, _ := bv.DocumentOK()
			micros, _ := bsonutil.Lookup(bd, "micros")
			count, _ := bsonutil.Lookup(bd, "count")
			at, integral := bsonutil.AsInt64(micros)
			if !integral {
				return nil, c.badHistogram(d.b, path)
			}
			i := slices.IndexFunc(buckets, func(b *bucket) bool { return b.at == at })
			if i < 0 {
				buckets = append(buckets, &bucket{micros: micros, at: at, count: &number{}})
				i = len(buckets) - 1
			}
			if !buckets[i].count.add(count) {
				return nil, c.badHistogram(d.b, path)
			}
		}
	}
	slices.SortFunc(buckets, func(a, b *bucket) int { return cmp.Compare(a.at, b.at) })
	ab := bsoncore.NewArrayBuilder()
	for _, bk := range buckets {
		db := bsoncore.NewDocumentBuilder().AppendValue("micros", bk.micros)
		bk.count.append(db, "count")
		ab.AppendDocument(db.Build())
	}
	return ab.Build(), nil
}

func (c *combiner) badHistogram(b Backend, path string) *mongoerr.Error {
	return mongoerr.New(mongoerr.CodeInternalError,
		"shard %s returned a %s field %q that is not an array of {micros, count} documents", b.Name(), c.what, path)
}

// rescale returns a shard's document at path with its sizes divided by the
// scale and its scaleFactor set to the scale, as the shard computes them
// for that scale. Every other field is kept as it is, including repeated
// field names.
func (c *combiner) rescale(path string, doc bsoncore.Document) bsoncore.Document {
	out := make([]byte, 0, len(doc))
	idx, out := bsoncore.AppendDocumentStart(out)
	for _, e := range bsonutil.Elements(doc) {
		k, v := e.Key(), e.Value()
		var n number
		switch c.rule(join(path, k)) {
		case subDocument:
			if d, ok := v.DocumentOK(); ok {
				out = bsoncore.AppendDocumentElement(out, k, c.rescale(join(path, k), d))
				continue
			}
		case sizeSummed, scaledOnly:
			if n.add(v) {
				out = n.scaledFit(c.scale).appendElement(out, k)
				continue
			}
		case totalSizeOf:
			if n.add(v) {
				out = totalSize(&n, numberField(doc, "storageSize"), numberField(doc, "totalIndexSize"), c.scale).
					appendElement(out, k)
				continue
			}
		case scaleFactorOf:
			if n.add(v) {
				f := number{t: n.t}
				f.setInt(c.scale)
				out = f.appendElement(out, k)
				continue
			}
		}
		out = append(out, e...)
	}
	return bsonutil.EndDocument(out, idx)
}

// numberField returns the numeric field k of doc, or nil.
func numberField(doc bsoncore.Document, k string) *number {
	n := &number{}
	if v, _ := bsonutil.Lookup(doc, k); !n.add(v) {
		return nil
	}
	return n
}

// scaledFit returns the value divided by scale (see scaled). Integers then
// take the smallest type that holds them, as MongoDB reports its sizes:
// int32, or int64 for larger values.
func (n *number) scaledFit(scale int64) number {
	out := n.scaled(scale)
	if out.t == bsoncore.TypeInt64 && out.i == int64(int32(out.i)) {
		out.t = bsoncore.TypeInt32
	}
	return out
}

// appendElement appends the value as an element named key to dst.
func (n number) appendElement(dst []byte, key string) []byte {
	b := bsoncore.NewDocumentBuilder()
	n.append(b, key)
	return append(dst, bsonutil.Elements(b.Build())[0]...)
}
