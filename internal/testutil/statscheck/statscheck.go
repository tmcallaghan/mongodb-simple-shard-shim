// Package statscheck checks the collection statistics that the shim returns
// for sharded collections (collStats and $collStats) against the
// per-cluster statistics in the same reply. It implements the roll-up rules
// documented in the README independently of internal/router, so that the
// end-to-end and differential tests don't trust the code they test.
package statscheck

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Check checks a sharded collStats reply (stage false) or the document
// that $collStats returns for a sharded collection (stage true), doc, for
// the given scale. unscaled is the same command's reply for scale 1, read
// shortly before or after, whose sizes must be the same; it may be nil if
// scale is 1. names are the clusters, in order, and host is the shim's
// host, reported in $collStats documents. Check returns the problems found:
//
//   - doc must end with shards (for collStats: sharded: true, shards and
//     ok), and shards must hold an entry for every cluster;
//   - each entry must have the fields of the entry in unscaled, with the
//     sizes scaled as the cluster scales them and scaleFactor set to scale;
//   - every other field of doc must be the roll-up of the entries, in order
//     and with its type, the sizes being rolled up from unscaled.
func Check(doc, unscaled bson.Raw, names []string, scale int64, stage bool, host string) []string {
	var problems []string
	fail := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	if unscaled == nil {
		unscaled = doc
	}
	elems, err := doc.Elements()
	if err != nil {
		return []string{err.Error()}
	}
	var rolled bson.D
	var keys []string
	for _, e := range elems {
		keys = append(keys, e.Key())
		if e.Key() != "shards" && (stage || e.Key() != "sharded" && e.Key() != "ok") {
			rolled = append(rolled, bson.E{Key: e.Key(), Value: e.Value()})
		}
	}
	tail := []string{"shards"}
	if !stage {
		tail = []string{"sharded", "shards", "ok"}
		if v, ok := doc.Lookup("sharded").BooleanOK(); !ok || !v {
			fail("sharded is %v, want true", doc.Lookup("sharded"))
		}
	}
	if len(keys) < len(tail) || !slices.Equal(keys[len(keys)-len(tail):], tail) {
		fail("the fields are %v, want them to end with %v", keys, tail)
	}
	entries, got := shardEntries(doc)
	uentries, ugot := shardEntries(unscaled)
	if !slices.Equal(got, names) || !slices.Equal(ugot, names) {
		return append(problems, fmt.Sprintf("shards holds %v (%v unscaled), want %v", got, ugot, names))
	}
	r := roller{scale: scale, stage: stage, host: host}
	for i, name := range names {
		for _, p := range r.entry("", entries[i], uentries[i]) {
			fail("shards.%s: %s", name, p)
		}
	}
	if stage {
		t, ok := doc.Lookup("localTime").DateTimeOK()
		if !ok {
			fail("localTime is %v, want a date", doc.Lookup("localTime"))
		}
		r.now = bson.DateTime(t)
	}
	if g, w := marshal(rolled), marshal(r.rollUp(entries, uentries)); !bytes.Equal(g, w) {
		fail("rolled up:\n  got  %s\n  want %s", g, w)
	}
	return problems
}

// shardEntries returns the documents under shards, and their names.
func shardEntries(doc bson.Raw) ([]bson.Raw, []string) {
	shards, _ := doc.Lookup("shards").DocumentOK()
	elems, _ := shards.Elements()
	var docs []bson.Raw
	var names []string
	for _, e := range elems {
		d, _ := e.Value().DocumentOK()
		docs = append(docs, d)
		names = append(names, e.Key())
	}
	return docs, names
}

// marshal encodes d, which holds only values that bson can encode.
func marshal(d bson.D) bson.Raw {
	b, _ := bson.Marshal(d)
	return b
}

type roller struct {
	scale int64
	stage bool
	host  string
	now   bson.DateTime
}

// rollUp returns the roll-up of the entries of the clusters where the
// collection exists, whose entries aren't empty.
func (r roller) rollUp(entries, unscaled []bson.Raw) bson.D {
	var docs, udocs []bson.Raw
	for i, e := range entries {
		if len(e) > 5 {
			docs, udocs = append(docs, e), append(udocs, unscaled[i])
		}
	}
	return r.doc("", docs, udocs, nil)
}

// entry checks that a cluster's entry at path is its unscaled entry,
// scaled.
func (r roller) entry(path string, doc, unscaled bson.Raw) []string {
	if ks, uks := fieldNames(doc), fieldNames(unscaled); !slices.Equal(ks, uks) {
		return []string{fmt.Sprintf("%q has the fields %v, and %v unscaled", path, ks, uks)}
	}
	var problems []string
	elems, _ := doc.Elements()
	uelems, _ := unscaled.Elements()
	for i, e := range elems {
		p := join(path, e.Key())
		v, u := e.Value(), uelems[i].Value()
		var want any
		var n, storage, index num
		switch rule := r.rule(p); rule {
		case "doc":
			if d, ok := v.DocumentOK(); ok {
				ud, _ := u.DocumentOK()
				problems = append(problems, r.entry(p, d, ud)...)
			}
			continue
		case "size", "scaledOnly", "totalSize":
			if !n.add(u) {
				continue
			}
			want = n.scaled(r.scale).value()
			if rule == "totalSize" && n.t == bson.TypeDouble && r.scale != 1 && storage.add(unscaled.Lookup("storageSize")) &&
				index.add(unscaled.Lookup("totalIndexSize")) {
				want = storage.float()/float64(r.scale) + index.float()/float64(r.scale)
			}
		case "scaleFactor":
			want = typed(u.Type, r.scale)
		default:
			continue
		}
		if g, w := marshal(bson.D{{Key: "v", Value: v}}), marshal(bson.D{{Key: "v", Value: want}}); !bytes.Equal(g, w) {
			problems = append(problems, fmt.Sprintf("%s is %v, want %v (%v unscaled)", p, v, w.Lookup("v"), u))
		}
	}
	return problems
}

func fieldNames(d bson.Raw) []string {
	elems, _ := d.Elements()
	var out []string
	for _, e := range elems {
		out = append(out, e.Key())
	}
	return out
}

func join(path, k string) string {
	if path == "" {
		return k
	}
	return path + "." + k
}

// rule names the roll-up rule of the field at path.
func (r roller) rule(path string) string {
	if !r.stage {
		return storageRule(path)
	}
	if rest, ok := strings.CutPrefix(path, "storageStats."); ok {
		return storageRule(rest)
	}
	switch path {
	case "ns", "queryExecStats.lastReset":
		return "common"
	case "host":
		return "host"
	case "localTime":
		return "now"
	case "count", "queryExecStats.idxScans":
		return "sum"
	case "storageStats", "latencyStats", "queryExecStats", "queryExecStats.collectionScans", "queryExecStats.opCounter":
		return "doc"
	}
	p := strings.Split(path, ".")
	switch {
	case p[0] == "latencyStats" && len(p) == 2:
		return "doc"
	case p[0] == "latencyStats" && len(p) == 3 && p[2] == "histogram":
		return "histogram"
	case p[0] == "latencyStats" && len(p) == 3 && (p[2] == "latency" || p[2] == "ops" || p[2] == "queryableEncryptionLatencyMicros"):
		return "sum"
	case p[0] == "queryExecStats" && len(p) == 3 && (p[1] == "collectionScans" || p[1] == "opCounter"):
		return "sum"
	}
	return ""
}

// storageRule names the roll-up rule of the collStats field at path.
func storageRule(path string) string {
	p := strings.Split(path, ".")
	switch {
	case len(p) == 2 && (p[0] == "indexSizes" || p[0] == "storageSizeStats"):
		return "size"
	case len(p) == 2 && p[0] == "opCounter":
		return "sum"
	case len(p) >= 2 && p[0] == "MVCCIdStats":
		return "common"
	}
	switch path {
	case "size", "storageSize", "freeStorageSize", "totalIndexSize":
		return "size"
	case "totalSize":
		return "totalSize"
	case "maxSize":
		return "scaledOnly"
	case "count", "numOrphanDocs", "collScans", "idxScans", "gcRuntimeStats.numRuns", "unusedStorageSize.unusedBytes",
		"unusedStorageSize.storageSegmentBase.unusedBytes", "compression.compressor_stats.input_bytes",
		"compression.compressor_stats.output_bytes", "compression.compressor_stats.compression_operations",
		"cacheStats.collBlksHit", "cacheStats.collBlksRead", "cacheStats.idxBlksHit", "cacheStats.idxBlksRead",
		"documentFragmentStats.storageSegmentBase.totalDocFragmentsCount",
		"documentFragmentStats.storageSegmentBase.deadDocFragmentsCount",
		"documentFragmentStats.storageSegmentBase.deadDocFragmentBytes":
		return "sum"
	case "ns", "lastReset", "compression.enable", "compression.threshold", "compression.algorithm",
		"compression.usingDictionary", "documentFragmentStats.combinedStatsAvailability",
		"documentFragmentStats.storageSegmentBase.statsAvailability":
		return "common"
	case "indexSizes", "storageSizeStats", "opCounter", "MVCCIdStats", "gcRuntimeStats", "unusedStorageSize",
		"unusedStorageSize.storageSegmentBase", "compression", "compression.compressor_stats", "cacheStats",
		"documentFragmentStats", "documentFragmentStats.storageSegmentBase":
		return "doc"
	case "avgObjSize", "capped", "nindexes", "scaleFactor":
		return path
	case "cacheStats.collHitRatio", "cacheStats.idxHitRatio":
		return "hitRatio"
	case "compression.compressor_stats.compression_ratio":
		return "compressionRatio"
	case "unusedStorageSize.unusedPercent":
		return "unusedPercent"
	case "documentFragmentStats.storageSegmentBase.deadDocFragmentsPercent":
		return "deadPercent"
	}
	return ""
}

// keys returns the union of the field names of docs, starting with those
// of the document with the most fields: a field that only another document
// has comes after every field that precedes it there.
func keys(docs []bson.Raw) []string {
	count := func(d bson.Raw) int {
		elems, _ := d.Elements()
		return len(elems)
	}
	fullest := 0
	for i, d := range docs {
		if count(d) > count(docs[fullest]) {
			fullest = i
		}
	}
	var out []string
	for _, d := range append([]bson.Raw{docs[fullest]}, docs...) {
		elems, _ := d.Elements()
		for i, e := range elems {
			if slices.Contains(out, e.Key()) {
				continue
			}
			at := 0
			for _, before := range elems[:i] {
				at = max(at, slices.Index(out, before.Key())+1)
			}
			out = slices.Insert(out, at, e.Key())
		}
	}
	return out
}

// num is a sum that keeps the widest type of its terms: int32, int64 when
// an int32 sum overflows, double when an int64 sum overflows.
type num struct {
	t bson.Type // 0 while empty
	i int64
	f float64
}

func (n *num) add(v bson.RawValue) bool {
	var x int64
	switch v.Type {
	case bson.TypeDouble:
		if n.t != bson.TypeDouble {
			n.t, n.f = bson.TypeDouble, float64(n.i)
		}
		n.f += v.Double()
		return true
	case bson.TypeInt32:
		x = int64(v.Int32())
		if n.t == 0 {
			n.t = bson.TypeInt32
		}
	case bson.TypeInt64:
		x = v.Int64()
		if n.t != bson.TypeDouble {
			n.t = bson.TypeInt64
		}
	default:
		return false
	}
	if n.t == bson.TypeDouble {
		n.f += float64(x)
		return true
	}
	if sum := n.i + x; (x > 0 && sum < n.i) || (x < 0 && sum > n.i) {
		n.t, n.f = bson.TypeDouble, float64(n.i)+float64(x)
		return true
	}
	n.i += x
	if n.t == bson.TypeInt32 && (n.i > math.MaxInt32 || n.i < math.MinInt32) {
		n.t = bson.TypeInt64
	}
	return true
}

func (n num) float() float64 {
	if n.t == bson.TypeDouble {
		return n.f
	}
	return float64(n.i)
}

// scaled divides by the scale: doubles exactly, integers truncated, into
// the smallest integer type that holds them.
func (n num) scaled(scale int64) num {
	if n.t == bson.TypeDouble {
		return num{t: n.t, f: n.f / float64(scale)}
	}
	q := n.i / scale
	return num{t: typeFor(q), i: q}
}

func typeFor(x int64) bson.Type {
	if x >= math.MinInt32 && x <= math.MaxInt32 {
		return bson.TypeInt32
	}
	return bson.TypeInt64
}

// value returns the number as a Go value of its BSON type.
func (n num) value() any {
	switch n.t {
	case bson.TypeInt32:
		return int32(n.i)
	case bson.TypeInt64:
		return n.i
	}
	return n.f
}

// typed returns x as a value of type t: int32, int64 or double.
func typed(t bson.Type, x int64) any {
	return num{t: t, i: x, f: float64(x)}.value()
}

// doc rolls up the documents docs at path. udocs are the same documents
// for scale 1, from which the sizes are rolled up. parent holds the sums of
// the enclosing document.
func (r roller) doc(path string, docs, udocs []bson.Raw, parent map[string]num) bson.D {
	values := func(docs []bson.Raw, k string) []bson.RawValue {
		var out []bson.RawValue
		for _, d := range docs {
			if v, err := d.LookupErr(k); err == nil {
				out = append(out, v)
			}
		}
		return out
	}
	sums := map[string]num{}
	for _, k := range keys(docs) {
		from := docs
		if rule := r.rule(join(path, k)); rule == "size" || rule == "totalSize" {
			from = udocs
		}
		var n num
		for _, v := range values(from, k) {
			n.add(v)
		}
		sums[k] = n
	}
	has := func(k string) bool { return len(values(docs, k)) > 0 }
	out := bson.D{} // an empty document, not null
	for _, k := range keys(docs) {
		vals := values(docs, k)
		var v any
		switch r.rule(join(path, k)) {
		case "sum":
			v = sums[k].value()
		case "size":
			v = sums[k].scaled(r.scale).value()
		case "totalSize":
			v = sums[k].scaled(r.scale).value()
			if sums[k].t == bson.TypeDouble && r.scale != 1 && has("storageSize") && has("totalIndexSize") {
				v = sums["storageSize"].float()/float64(r.scale) + sums["totalIndexSize"].float()/float64(r.scale)
			}
		case "doc":
			var sub, usub []bson.Raw
			for i, d := range docs {
				if x, ok := d.Lookup(k).DocumentOK(); ok {
					ux, _ := udocs[i].Lookup(k).DocumentOK()
					sub, usub = append(sub, x), append(usub, ux)
				}
			}
			if len(sub) == 0 {
				continue
			}
			v = r.doc(join(path, k), sub, usub, sums)
		case "common":
			if len(vals) < len(docs) || slices.ContainsFunc(vals, func(x bson.RawValue) bool { return !x.Equal(vals[0]) }) {
				continue
			}
			v = vals[0]
		case "capped":
			v = !slices.ContainsFunc(vals, func(x bson.RawValue) bool { b, ok := x.BooleanOK(); return !ok || !b })
		case "avgObjSize":
			size, count := sums["size"], sums["count"]
			switch {
			case vals[0].Type == bson.TypeDouble && count.float() != 0:
				v = size.float() / count.float()
			case vals[0].Type == bson.TypeDouble:
				v = 0.0
			case count.float() == 0:
				v = typed(vals[0].Type, 0)
			case size.t == bson.TypeDouble || count.t == bson.TypeDouble:
				v = typed(vals[0].Type, int64(size.float()/count.float()))
			default:
				v = typed(vals[0].Type, size.i/count.i)
			}
		case "nindexes":
			var idx []bson.Raw
			for _, x := range values(docs, "indexSizes") {
				if d, ok := x.DocumentOK(); ok {
					idx = append(idx, d)
				}
			}
			if len(idx) == 0 {
				continue
			}
			v = typed(vals[0].Type, int64(len(keys(idx))))
		case "scaleFactor":
			v = typed(vals[0].Type, r.scale)
		case "hitRatio":
			p := strings.TrimSuffix(k, "HitRatio")
			if !has(p+"BlksHit") || !has(p+"BlksRead") {
				continue
			}
			v = percent(sums[p+"BlksHit"].float(), sums[p+"BlksHit"].float()+sums[p+"BlksRead"].float())
		case "compressionRatio":
			if !has("input_bytes") || !has("output_bytes") {
				continue
			}
			v = 1.0
			if o := sums["output_bytes"].float(); o != 0 {
				v = sums["input_bytes"].float() / o
			}
		case "unusedPercent":
			storage, ok := parent["storageSize"]
			if !ok || !has("unusedBytes") {
				continue
			}
			v = percent(sums["unusedBytes"].float(), storage.float())
		case "deadPercent":
			if !has("deadDocFragmentsCount") || !has("totalDocFragmentsCount") {
				continue
			}
			v = percent(sums["deadDocFragmentsCount"].float(), sums["totalDocFragmentsCount"].float())
		case "histogram":
			v = histogram(vals)
		case "host":
			v = r.host
		case "now":
			v = r.now
		default:
			continue
		}
		out = append(out, bson.E{Key: k, Value: v})
	}
	return out
}

func percent(part, whole float64) float64 {
	if whole == 0 {
		return 0
	}
	return 100 * part / whole
}

// histogram merges latency histograms: counts are summed per micros, in
// ascending micros order.
func histogram(vals []bson.RawValue) bson.A {
	counts := map[int64]*num{}
	var micros []int64
	for _, v := range vals {
		arr, _ := v.ArrayOK()
		buckets, _ := arr.Values()
		for _, b := range buckets {
			d, _ := b.DocumentOK()
			m, _ := d.Lookup("micros").AsInt64OK()
			if counts[m] == nil {
				counts[m] = &num{}
				micros = append(micros, m)
			}
			counts[m].add(d.Lookup("count"))
		}
	}
	slices.Sort(micros)
	out := bson.A{}
	for _, m := range micros {
		out = append(out, bson.D{{Key: "micros", Value: m}, {Key: "count", Value: counts[m].value()}})
	}
	return out
}
