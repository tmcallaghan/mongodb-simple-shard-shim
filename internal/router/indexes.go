package router

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/big"
	"strings"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// The indexes of a sharded collection (listIndexes and $indexStats) are
// gathered from every shard, because indexes are created directly on every
// shard and the shards can disagree. The reply holds the rolled-up result,
// one entry per index name, and every shard's own result, by shard name.
// listIndexes keeps the index specifications exactly as the shards return
// them, so that they can be used to re-create the indexes (mongorestore
// does), and reports the breakdown in top-level fields; $indexStats adds
// the breakdown to each index's document.

// indexStatsRules are the rules for the fields of an $indexStats document.
// MongoDB returns name, key, host, accesses (ops, since) and spec; Amazon
// DocumentDB name, key, host, size, accesses (ops, docsRead, since),
// cacheStats (blksRead, blksHit, hitRatio) and, except for text indexes,
// unusedStorageSize (unusedSizeBytes, unusedSizePercent). Anything else
// (such as MongoDB's building) is only in the shards' documents.
var indexStatsRules = map[string]statsRule{
	"name": commonValue, "key": firstValue, "host": shimHost, "size": summed, "spec": firstValue,
	"accesses": subDocument, "accesses.ops": summed, "accesses.docsRead": summed, "accesses.since": earliest,
	"cacheStats": subDocument, "cacheStats.blksRead": summed, "cacheStats.blksHit": summed,
	"cacheStats.hitRatio": blocksHitRatio, "unusedStorageSize": subDocument,
	"unusedStorageSize.unusedSizeBytes": summed, "unusedStorageSize.unusedSizePercent": unusedSizeRatio,
}

// indexStatsRule returns the rule for the $indexStats field at path.
func indexStatsRule(path string) statsRule { return indexStatsRules[path] }

// uuidSubtype is the BSON binary subtype of UUIDs.
const uuidSubtype = 0x04

// maxViewDepth is the longest chain of views on views that MongoDB allows.
const maxViewDepth = 20

// listIndexes runs the listIndexes command. On an unsharded collection, or
// when the command names no collection, it runs on the first shard and its
// reply is relayed unchanged (see listIndexesUnsharded). On a sharded
// collection it runs on every shard, and the reply is
//
//	{cursor: {firstBatch: [<the union of the shards' entries>], id: 0, ns},
//	 shards: {<shard>: [<its entries>]}, inconsistentIndexes: [<names>], ok}
//
// The union holds one entry per index name, unchanged: the first shard's
// that has the index, in the order of the first shard, followed by the
// indexes that only later shards have. An index is inconsistent if a shard
// lacks it or has a different entry for it. The cursor document has the
// fields of the first shard where the collection exists, in its order, so
// that ns has the form that the server uses. All the entries are in the
// first batch whatever the client's batchSize: a collection has at most 64
// indexes.
func (r *Router) listIndexes(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	rp, err := readPreference(cmd)
	if err != nil {
		return nil, err
	}
	first := bsonutil.Elements(cmd)[0].Value()
	if first.Type == bsoncore.TypeBinary {
		if subtype, _ := first.Binary(); subtype == uuidSubtype {
			// MongoDB accepts a collection UUID here. UUIDs are per cluster and
			// the shim cannot tell which namespace one names, so forwarding it
			// to the first shard could silently list a sharded collection's
			// indexes on that shard only.
			return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
				"listIndexes by collection UUID, because the shim cannot tell which collection a UUID names "+
					"and whether it is sharded; name the collection instead")
		}
	}
	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	coll, isString := first.StringValueOK()
	ns := db + "." + coll
	if _, sharded := r.opts.ShardKeys[ns]; !isString || !sharded {
		return r.listIndexesUnsharded(ctx, db, cmd, rp)
	}
	fwd, err := withoutBatchSize(forwardable(cmd), "listIndexes.cursor", "listIndexes", ns)
	if err != nil {
		return nil, err
	}
	results := r.runOnAll(ctx, db, fwd, rp)
	lists := make([]indexList, len(results))
	var failed []shardReply
	var open *mongoerr.Error
	missing := 0
	for i, s := range results {
		lists[i].b = s.b
		if code, _, _ := errorFields(s.reply); s.err == nil && !bsonutil.IsOK(s.reply) && code == codeNamespaceNotFound {
			missing++ // MongoDB: the collection doesn't exist on the shard
			continue
		}
		if s.failed() {
			failed = append(failed, s)
			continue
		}
		cur, entries, err := cursorEntries(s.b, s.reply, "listIndexes")
		if err != nil {
			return nil, err
		}
		if id, _ := bsonutil.Lookup(cur, "id"); id.Int64() != 0 {
			// The shards are asked for every index in the first batch.
			r.killCursor(ctx, s.b, db, cur, rp)
			if open == nil {
				open = mongoerr.New(mongoerr.CodeInternalError,
					"shard %s returned an open cursor for listIndexes on %s, which the shim closed", s.b.Name(), ns)
			}
			continue
		}
		lists[i].cursor = cur
		lists[i].ok, _ = bsonutil.Lookup(s.reply, "ok")
		if len(entries) == 0 {
			missing++ // DocumentDB's reply for a collection that doesn't exist
		}
		for _, e := range entries {
			name, ok := indexName(e)
			if !ok {
				return nil, mongoerr.New(mongoerr.CodeInternalError,
					"shard %s returned a listIndexes entry without an index name for %s", s.b.Name(), ns)
			}
			lists[i].names = append(lists[i].names, name)
		}
		lists[i].entries = entries
	}
	if reply := failureOf(failed); reply != nil {
		return reply, nil
	}
	if open != nil {
		return nil, open
	}
	if missing == len(lists) {
		// The collection exists nowhere: reply as one server would.
		return relay(results[0].b, results[0].reply), nil
	}
	return unionReply(lists), nil
}

// codeNamespaceNotFound is MongoDB's error for a collection that doesn't
// exist.
const codeNamespaceNotFound = 26

// indexList is one shard's listIndexes result.
type indexList struct {
	b       Backend
	cursor  bsoncore.Document   // the shard's cursor document; nil if it failed with NamespaceNotFound
	ok      bsoncore.Value      // the shard's ok
	entries []bsoncore.Document // the shard's entries, in its order
	names   []string            // the index names of entries
}

// entry returns the shard's entry for the index name, or nil.
func (l *indexList) entry(name string) bsoncore.Document {
	for i, n := range l.names {
		if n == name {
			return l.entries[i]
		}
	}
	return nil
}

// unionReply builds the listIndexes reply of a sharded collection from the
// shards' results, at least one of which has a cursor (see listIndexes).
func unionReply(lists []indexList) bsoncore.Document {
	var names []string
	rolled := map[string]bsoncore.Document{}
	var layout *indexList // the first shard where the collection exists
	for i := range lists {
		l := &lists[i]
		if layout == nil && len(l.entries) > 0 {
			layout = l
		}
		for j, name := range l.names {
			if _, seen := rolled[name]; !seen {
				names = append(names, name)
				rolled[name] = l.entries[j]
			}
		}
	}
	batch := bsoncore.NewArrayBuilder()
	inconsistent := bsoncore.NewArrayBuilder()
	for _, name := range names {
		batch.AppendDocument(rolled[name])
		for i := range lists {
			if e := lists[i].entry(name); !bytes.Equal(e, rolled[name]) {
				inconsistent.AppendString(name)
				break
			}
		}
	}
	cb := bsoncore.NewDocumentBuilder()
	for _, e := range bsonutil.Elements(layout.cursor) {
		switch e.Key() {
		case "firstBatch":
			cb.AppendArray("firstBatch", batch.Build())
		case "id":
			cb.AppendInt64("id", 0)
		case "ns":
			cb.AppendValue("ns", e.Value())
		}
	}
	shards := bsoncore.NewDocumentBuilder()
	for _, l := range lists {
		ab := bsoncore.NewArrayBuilder()
		for _, e := range l.entries {
			ab.AppendDocument(e)
		}
		shards.AppendArray(l.b.Name(), ab.Build())
	}
	return bsoncore.NewDocumentBuilder().
		AppendDocument("cursor", cb.Build()).
		AppendDocument("shards", shards.Build()).
		AppendArray("inconsistentIndexes", inconsistent.Build()).
		AppendValue("ok", layout.ok).
		Build()
}

// indexName returns the index name of a listIndexes entry: a specification
// ({v, key, name, ...}), or MongoDB's {spec: {...}, ...} with
// includeIndexBuildInfo or for an index build in progress with
// includeBuildUUIDs.
func indexName(entry bsoncore.Document) (string, bool) {
	if v, ok := bsonutil.Lookup(entry, "name"); ok {
		return v.StringValueOK()
	}
	v, _ := bsonutil.Lookup(entry, "spec")
	spec, _ := v.DocumentOK()
	n, _ := bsonutil.Lookup(spec, "name")
	return n.StringValueOK()
}

// cursorEntries returns the cursor document of a shard's successful reply
// to a cursor command, and the documents of its first batch. what names
// the command in errors.
func cursorEntries(b Backend, reply bsoncore.Document, what string) (bsoncore.Document, []bsoncore.Document, *mongoerr.Error) {
	bad := mongoerr.New(mongoerr.CodeInternalError, "shard %s returned a %s reply without a valid cursor", b.Name(), what)
	v, _ := bsonutil.Lookup(reply, "cursor")
	cur, ok := v.DocumentOK()
	if !ok {
		return nil, nil, bad
	}
	id, _ := bsonutil.Lookup(cur, "id")
	ns, _ := bsonutil.Lookup(cur, "ns")
	fb, _ := bsonutil.Lookup(cur, "firstBatch")
	arr, isArray := fb.ArrayOK()
	if id.Type != bsoncore.TypeInt64 || ns.Type != bsoncore.TypeString || !isArray {
		return nil, nil, bad
	}
	var docs []bsoncore.Document
	for _, e := range bsonutil.Values(arr) {
		d, ok := e.DocumentOK()
		if !ok {
			return nil, nil, bad
		}
		docs = append(docs, d)
	}
	return cur, docs, nil
}

// listIndexesUnsharded runs listIndexes on the first shard and relays its
// reply unchanged. The result must fit in the first batch, as for find: if
// the shard keeps a cursor open, the shim kills it and fails the command.
func (r *Router) listIndexesUnsharded(ctx context.Context, db string, cmd bsoncore.Document,
	rp *readpref.ReadPref) (bsoncore.Document, *mongoerr.Error) {
	b := r.shards[0]
	reply, err := b.RunCommand(ctx, db, forwardable(cmd), rp)
	if err != nil {
		return nil, r.transportError(ctx, b, err)
	}
	if !bsonutil.IsOK(reply) {
		return relay(b, reply), nil
	}
	cur, _, cerr := cursorEntries(b, reply, "listIndexes")
	if cerr != nil {
		return nil, cerr
	}
	if id, _ := bsonutil.Lookup(cur, "id"); id.Int64() != 0 {
		r.killCursor(ctx, b, db, cur, rp)
		ns, _ := bsonutil.Lookup(cur, "ns")
		where := ns.StringValue()
		if coll, ok := bsonutil.Elements(cmd)[0].Value().StringValueOK(); ok {
			where = db + "." + coll
		}
		return nil, cursorNotExhausted("listIndexes", where, "set cursor.batchSize")
	}
	return relay(b, reply), nil
}

// killCursor kills the open cursor described by cur, a cursor document
// that b returned, on database db. The killCursors command names the
// cursor's namespace without the database: DocumentDB's listIndexes
// cursors live in "<db>.$cmd.listIndexes.<collection>". The kill is sent
// with the read preference of the command that opened the cursor, so it
// reaches the same server unless that read preference allows several; if
// it fails, the server closes the cursor when it times out.
func (r *Router) killCursor(ctx context.Context, b Backend, db string, cur bsoncore.Document, rp *readpref.ReadPref) {
	id, _ := bsonutil.Lookup(cur, "id")
	ns, _ := bsonutil.Lookup(cur, "ns")
	cmd := bsoncore.NewDocumentBuilder().
		AppendString("killCursors", strings.TrimPrefix(ns.StringValue(), db+".")).
		AppendArray("cursors", bsoncore.NewArrayBuilder().AppendInt64(id.Int64()).Build()).
		Build()
	if _, err := b.RunCommand(ctx, db, cmd, rp); err != nil {
		r.opts.Logger.Warn("killing a cursor failed", "shard", b.Name(), "ns", ns.StringValue(), "error", err)
	}
}

// batchSizeKind classifies a cursor.batchSize value of listIndexes or
// aggregate by how MongoDB and Amazon DocumentDB treat it.
type batchSizeKind uint8

const (
	batchSizeAccepted batchSizeKind = iota // both servers accept it
	batchSizeRejected                      // both servers reject it
	batchSizeDiffers                       // one server accepts it, or they convert it differently
)

// classifyBatchSize says how the servers treat a cursor.batchSize: both
// accept numbers that truncate to an integer from 0 to 2147483647 (and
// doubles above that, and NaN, which MongoDB and DocumentDB both treat as
// 0), and both reject negative integers and non-numbers. MongoDB accepts
// null, which DocumentDB rejects, and larger int64 and decimal values,
// which DocumentDB wraps into an int32, as well as decimal NaN and
// Infinity, which DocumentDB rejects.
func classifyBatchSize(v bsoncore.Value) batchSizeKind {
	switch v.Type {
	case bsoncore.TypeInt32:
		if v.Int32() >= 0 {
			return batchSizeAccepted
		}
	case bsoncore.TypeInt64:
		switch n := v.Int64(); {
		case n > math.MaxInt32:
			return batchSizeDiffers
		case n >= 0:
			return batchSizeAccepted
		}
	case bsoncore.TypeDouble:
		if f := v.Double(); math.IsNaN(f) || f > -1 {
			return batchSizeAccepted
		}
	case bsoncore.TypeDecimal128:
		d := bson.NewDecimal128(v.Decimal128())
		if d.IsNaN() || d.IsInf() > 0 {
			return batchSizeDiffers
		}
		if d.IsInf() < 0 {
			return batchSizeRejected
		}
		coef, exp, _ := d.BigInt()
		x := new(big.Rat).SetInt(coef)
		pow := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(max(exp, -exp))), nil))
		if exp >= 0 {
			x.Mul(x, pow)
		} else {
			x.Quo(x, pow)
		}
		switch {
		case x.Cmp(big.NewRat(math.MaxInt32, 1)) > 0:
			return batchSizeDiffers
		case x.Cmp(big.NewRat(-1, 1)) > 0:
			return batchSizeAccepted
		}
	case bsoncore.TypeNull:
		return batchSizeDiffers
	}
	return batchSizeRejected
}

// withoutBatchSize returns cmd, a listIndexes or aggregate command for the
// shards of the sharded collection ns, without cursor.batchSize, so that
// the shards return every index in the first batch. A batchSize that both
// servers reject, and a cursor that isn't a document, are left unchanged
// for the shards to reject. path is the cursor's path in MongoDB's
// duplicate-field error, and what names the command in errors.
func withoutBatchSize(cmd bsoncore.Document, path, what, ns string) (bsoncore.Document, *mongoerr.Error) {
	v, _ := bsonutil.Lookup(cmd, "cursor")
	cur, ok := v.DocumentOK()
	if !ok {
		return cmd, nil
	}
	if bsonutil.Count(cur, "batchSize") > 1 {
		return nil, duplicateError(path + ".batchSize")
	}
	bs, has := bsonutil.Lookup(cur, "batchSize")
	switch kind := classifyBatchSize(bs); {
	case !has || kind == batchSizeRejected:
		return cmd, nil
	case kind == batchSizeDiffers:
		return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
			"a cursor.batchSize of %s in %s on sharded collection %s: MongoDB and Amazon DocumentDB treat null, "+
				"int64 and decimal values above 2147483647, and decimal NaN and Infinity differently. The shim "+
				"returns every index in the first batch, so leave batchSize out", bs, what, ns)
	}
	out := make([]byte, 0, len(cmd))
	idx, out := bsoncore.AppendDocumentStart(out)
	for _, e := range bsonutil.Elements(cmd) {
		if e.Key() == "cursor" {
			out = bsoncore.AppendDocumentElement(out, "cursor",
				bsonutil.Filter(cur, func(k string) bool { return k != "batchSize" }))
		} else {
			out = append(out, e...)
		}
	}
	return bsonutil.EndDocument(out, idx), nil
}

// indexStatsFirst reports whether the pipeline starts with an $indexStats
// stage, alone in its stage document.
func indexStatsFirst(pipeline []bsoncore.Value) bool {
	if len(pipeline) == 0 {
		return false
	}
	stage, ok := pipeline[0].DocumentOK()
	return ok && len(bsonutil.Elements(stage)) == 1 && bsonutil.FirstKey(stage) == "$indexStats"
}

// indexStatsStage runs an aggregation that starts with $indexStats on the
// sharded collection ns. It must be the only stage: the shim returns one
// document per index name, with the rolled-up statistics of the index and,
// under shards, the $indexStats document of every shard that has the
// index, and would have to run any other stage itself. The documents are
// in the order of the first shard's, followed by the indexes that only
// later shards have.
func (r *Router) indexStatsStage(ctx context.Context, db, ns string, cmd bsoncore.Document, pipeline []bsoncore.Value,
	rp *readpref.ReadPref) (bsoncore.Document, *mongoerr.Error) {
	if len(pipeline) > 1 {
		return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
			"stages after $indexStats on sharded collection %s (pipeline[1] is %s): the shim combines the clusters' "+
				"statistics into one document per index and would have to run the other stages itself; run "+
				"$indexStats alone", ns, stageName(pipeline[1]))
	}
	agg, err := withoutBatchSize(forwardable(cmd), "cursor", "$indexStats", ns)
	if err != nil {
		return nil, err
	}
	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	results := r.fanout(ctx, "aggregate", func(ctx context.Context, b Backend) (bsoncore.Document, error) {
		return b.Find(ctx, db, ns, agg, rp)
	})
	var failed []shardReply
	for _, s := range results {
		if errors.Is(s.cause, ErrCursorNotExhausted) {
			return nil, cursorNotExhausted("$indexStats aggregation", ns, "set cursor.batchSize")
		}
		if s.failed() {
			failed = append(failed, s)
		}
	}
	if reply := failureOf(failed); reply != nil {
		return reply, nil
	}
	var names []string
	byName := map[string][]source{}
	for _, s := range results {
		_, docs, err := cursorEntries(s.b, s.reply, "$indexStats")
		if err != nil {
			return nil, err
		}
		for _, d := range docs {
			v, _ := bsonutil.Lookup(d, "name")
			name, ok := v.StringValueOK()
			if !ok {
				return nil, mongoerr.New(mongoerr.CodeInternalError,
					"shard %s returned an $indexStats document without an index name for %s", s.b.Name(), ns)
			}
			if _, seen := byName[name]; !seen {
				names = append(names, name)
			}
			byName[name] = append(byName[name], source{b: s.b, doc: d})
		}
	}
	if len(names) == 0 {
		// The collection has no indexes anywhere, or doesn't exist.
		return relay(results[0].b, results[0].reply), nil
	}
	c := combiner{scale: 1, rule: indexStatsRule, what: "$indexStats", host: r.opts.Host}
	batch := bsoncore.NewArrayBuilder()
	for _, name := range names {
		b, err := c.level("", byName[name], nil)
		if err != nil {
			return nil, err
		}
		shards := bsoncore.NewDocumentBuilder()
		for _, s := range byName[name] {
			shards.AppendDocument(s.b.Name(), s.doc)
		}
		batch.AppendDocument(b.AppendDocument("shards", shards.Build()).Build())
	}
	return bsoncore.NewDocumentBuilder().
		StartDocument("cursor").
		AppendArray("firstBatch", batch.Build()).
		AppendInt64("id", 0).
		AppendString("ns", ns).
		FinishDocument().
		AppendDouble("ok", 1).
		Build(), nil
}

// first returns field k of the first document that has it.
func first(docs []source, k string) (bsoncore.Value, bool) {
	for _, d := range docs {
		if v, ok := bsonutil.Lookup(d.doc, k); ok {
			return v, true
		}
	}
	return bsoncore.Value{}, false
}

// earliest returns the earliest of the dates in field k of docs, the field
// at path.
func (c *combiner) earliest(path string, docs []source, k string) (int64, *mongoerr.Error) {
	t, found := int64(0), false
	for _, d := range docs {
		v, ok := bsonutil.Lookup(d.doc, k)
		if !ok {
			continue
		}
		dt, isDate := v.DateTimeOK()
		if !isDate {
			return 0, mongoerr.New(mongoerr.CodeInternalError,
				"shard %s returned %s field %q of type %s, which is not a date", d.b.Name(), c.what, path, v.Type)
		}
		if !found || dt < t {
			t, found = dt, true
		}
	}
	return t, nil
}

// checkIndexStatsView rejects $indexStats on a view whose source
// collection is sharded. Both servers return the statistics of a view's
// source collection, but views live on the first shard, which holds only
// part of a sharded collection. The view, and any view it is defined on,
// is looked up with listCollections on the first shard; this is only
// needed in databases that hold sharded collections, since a view's
// source is in the view's database. It returns the first shard's reply if
// listCollections fails.
func (r *Router) checkIndexStatsView(ctx context.Context, db, coll string, rp *readpref.ReadPref) (bsoncore.Document, *mongoerr.Error) {
	if _, ok := r.databases[strings.ToLower(db)]; !ok {
		return nil, nil
	}
	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	b := r.shards[0]
	name := coll
	for range maxViewDepth {
		cmd := bsoncore.NewDocumentBuilder().
			AppendInt32("listCollections", 1).
			AppendDocument("filter", bsoncore.NewDocumentBuilder().AppendString("name", name).Build()).
			Build()
		reply, err := b.Find(ctx, db, db+".$cmd.listCollections", cmd, rp)
		if err != nil {
			return nil, r.transportError(ctx, b, err)
		}
		if !bsonutil.IsOK(reply) {
			return relay(b, reply), nil
		}
		_, docs, cerr := cursorEntries(b, reply, "listCollections")
		if cerr != nil {
			return nil, cerr
		}
		if len(docs) == 0 {
			return nil, nil
		}
		t, _ := bsonutil.Lookup(docs[0], "type")
		o, _ := bsonutil.Lookup(docs[0], "options")
		opts, _ := o.DocumentOK()
		on, _ := bsonutil.Lookup(opts, "viewOn")
		source, isView := on.StringValueOK()
		if t.StringValue() != "view" || !isView {
			return nil, nil
		}
		if _, sharded := r.opts.ShardKeys[db+"."+source]; sharded {
			return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
				"$indexStats on view %s.%s, whose source collection %s.%s is sharded: views live on cluster 1, which "+
					"holds only part of the collection, so the statistics would describe that part only; run "+
					"$indexStats on %s itself", db, coll, db, source, source)
		}
		name = source
	}
	return nil, nil
}
