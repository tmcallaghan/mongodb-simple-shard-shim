package router

import (
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/shardkey"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// writeCmd is a parsed insert, update or delete command.
type writeCmd struct {
	db         string
	name       string // insert, update or delete
	coll       string
	arrayField string // documents, updates or deletes
	cmd        bsoncore.Document
	ops        []bsoncore.Document
	targets    []int // shard index of each op
	ordered    bool
}

// parseWrite extracts the fields common to insert, update and delete.
func parseWrite(db string, cmd bsoncore.Document, arrayField string) (*writeCmd, *mongoerr.Error) {
	coll, _, err := collection(cmd, db)
	if err != nil {
		return nil, err
	}
	w := &writeCmd{db: db, name: bsonutil.FirstKey(cmd), coll: coll, arrayField: arrayField, cmd: cmd, ordered: true}
	v, ok := bsonutil.Lookup(cmd, arrayField)
	if !ok || v.Type != bsoncore.TypeArray {
		return nil, mongoerr.New(mongoerr.CodeFailedToParse, "the %s command requires a %q array", w.name, arrayField)
	}
	for i, ov := range bsonutil.Values(v.Array()) {
		if ov.Type != bsoncore.TypeEmbeddedDocument {
			return nil, mongoerr.New(mongoerr.CodeTypeMismatch, "%s[%d] must be a document, got %s", arrayField, i, ov.Type)
		}
		// Update and delete statements are validated by their first q (or
		// u, multi, ...), so they must not hold a second one (see
		// checkDuplicates). Inserted documents are data, checked for a
		// duplicated shard key by shardkey.FromDocument.
		if arrayField != "documents" {
			if key, dup := bsonutil.Duplicate(ov.Document()); dup {
				return nil, duplicateError(w.name + "." + arrayField + "." + key)
			}
		}
		w.ops = append(w.ops, ov.Document())
	}
	if len(w.ops) == 0 {
		return nil, mongoerr.New(mongoerr.CodeInvalidOptions, "the %s command requires a non-empty %q array", w.name, arrayField)
	}
	if len(w.ops) > MaxWriteBatchSize {
		return nil, mongoerr.New(mongoerr.CodeInvalidOptions,
			"write batch sizes must be between 1 and %d; got %d operations", MaxWriteBatchSize, len(w.ops))
	}
	if ov, ok := bsonutil.Lookup(cmd, "ordered"); ok {
		b, ok := bsonutil.AsBool(ov)
		if !ok {
			return nil, mongoerr.New(mongoerr.CodeTypeMismatch, "ordered must be a boolean, got %s", ov.Type)
		}
		w.ordered = b
	}
	w.targets = make([]int, len(w.ops))
	return w, nil
}

func (r *Router) insert(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	w, err := parseWrite(db, cmd, "documents")
	if err != nil {
		return nil, err
	}
	if key, ok := r.opts.ShardKeys[db+"."+w.coll]; ok {
		for i, d := range w.ops {
			c, nd, kerr := shardkey.FromDocument(d, key)
			if kerr != nil {
				return nil, mongoerr.New(kerr.Code, "documents[%d]: %s", i, kerr.Message)
			}
			w.ops[i] = nd
			w.targets[i] = shardkey.ShardFor(c, len(r.shards))
		}
	}
	return r.write(ctx, w)
}

func (r *Router) update(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	w, err := parseWrite(db, cmd, "updates")
	if err != nil {
		return nil, err
	}
	ns := db + "." + w.coll
	if key, ok := r.opts.ShardKeys[ns]; ok {
		for i, s := range w.ops {
			c, kerr := statementKey(s, ns, key)
			if kerr == nil {
				uv, ok := bsonutil.Lookup(s, "u")
				if !ok {
					kerr = mongoerr.New(mongoerr.CodeFailedToParse, "missing required field 'u'")
				} else {
					kerr = shardkey.CheckUpdate(uv, key, c)
				}
			}
			if kerr != nil {
				return nil, mongoerr.New(kerr.Code, "updates[%d]: %s", i, kerr.Message)
			}
			w.targets[i] = shardkey.ShardFor(c, len(r.shards))
		}
	}
	return r.write(ctx, w)
}

func (r *Router) delete(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	w, err := parseWrite(db, cmd, "deletes")
	if err != nil {
		return nil, err
	}
	ns := db + "." + w.coll
	if key, ok := r.opts.ShardKeys[ns]; ok {
		for i, s := range w.ops {
			c, kerr := statementKey(s, ns, key)
			if kerr != nil {
				return nil, mongoerr.New(kerr.Code, "deletes[%d]: %s", i, kerr.Message)
			}
			w.targets[i] = shardkey.ShardFor(c, len(r.shards))
		}
	}
	return r.write(ctx, w)
}

// statementKey validates an update or delete statement on a sharded
// collection and returns the canonical shard key from its "q" filter.
func statementKey(s bsoncore.Document, ns, key string) ([]byte, *mongoerr.Error) {
	if _, has := bsonutil.Lookup(s, "collation"); has {
		return nil, collationError(ns)
	}
	q, ok := bsonutil.Lookup(s, "q")
	if !ok || q.Type != bsoncore.TypeEmbeddedDocument {
		return nil, mongoerr.New(mongoerr.CodeFailedToParse, "the 'q' filter is required and must be a document")
	}
	return shardkey.Equality(q.Document(), ns, key)
}

// chunk is a group of operations sent to one shard in one command.
type chunk struct {
	shard int
	idx   []int // indexes into writeCmd.ops
}

// chunkResult is the outcome of sending one chunk.
type chunkResult struct {
	chunk
	reply bsoncore.Document // nil if err is set
	err   *mongoerr.Error   // transport failure
}

// failed reports whether the chunk failed as a whole: a transport error or
// an {ok: 0} reply.
func (c *chunkResult) failed() bool { return c.err != nil || !bsonutil.IsOK(c.reply) }

// stops reports whether an ordered write must stop after this chunk.
func (c *chunkResult) stops() bool {
	if c.failed() {
		return true
	}
	_, has := bsonutil.Lookup(c.reply, "writeErrors")
	return has
}

// write executes a write command whose operations have been assigned to
// shards. Each shard receives its operations, in original order, split into
// chunks no larger than MaxBatchBytes; shards are written in parallel and
// their replies are merged into a single mongos-style reply.
func (r *Router) write(ctx context.Context, w *writeCmd) (bsoncore.Document, *mongoerr.Error) {
	byShard := make([][]int, len(r.shards))
	shardCount := 0
	for i, t := range w.targets {
		if byShard[t] == nil {
			shardCount++
		}
		byShard[t] = append(byShard[t], i)
	}
	if w.ordered && shardCount > 1 {
		issue := mongoerr.IssueOrderedUpdates
		if w.name == "insert" {
			issue = mongoerr.IssueOrderedInserts
		}
		return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, issue,
			"ordered %s batches that span more than one shard (this batch of %d operations targets %d shards); "+
				"send the batch with ordered: false or split it so that each batch targets a single shard",
			w.name, len(w.ops), shardCount)
	}

	base := bsonutil.Filter(w.cmd, func(k string) bool {
		return k != w.name && k != w.arrayField && k != "ordered" && !forwardedStrip[k]
	})
	chunksByShard := make([][]chunk, len(r.shards))
	var all []chunk
	for s, idx := range byShard {
		if idx != nil {
			chunksByShard[s] = r.split(s, idx, w.ops, len(base)+len(w.coll))
			all = append(all, chunksByShard[s]...)
		}
	}

	ctx, cancel := r.backendContext(ctx)
	defer cancel()

	if len(all) == 1 {
		// Fast path: a single command to a single shard is relayed verbatim,
		// preserving every field of the shard's reply.
		res := r.runChunk(ctx, w, base, all[0])
		if res.err != nil {
			return nil, res.err
		}
		return relay(r.shards[res.shard], res.reply), nil
	}

	var wg sync.WaitGroup
	results := make([][]chunkResult, len(r.shards))
	for s, chs := range chunksByShard {
		if chs == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, ch := range chs {
				res := r.runChunk(ctx, w, base, ch)
				results[s] = append(results[s], res)
				if w.ordered && res.stops() {
					return
				}
			}
		}()
	}
	wg.Wait()
	return r.merge(w, results), nil
}

// split divides the operations idx for one shard into chunks whose
// operations array fits in MaxBatchBytes (a single larger operation forms a
// chunk of its own). parseWrite already limits batches to MaxWriteBatchSize
// operations.
func (r *Router) split(shard int, idx []int, ops []bsoncore.Document, baseLen int) []chunk {
	const elemOverhead = 8 // type byte, array index key up to 6 digits, NUL
	overhead := baseLen + 64
	var chunks []chunk
	cur := chunk{shard: shard}
	size := overhead
	for _, i := range idx {
		sz := len(ops[i]) + elemOverhead
		if len(cur.idx) > 0 && size+sz > r.opts.MaxBatchBytes {
			chunks = append(chunks, cur)
			cur = chunk{shard: shard}
			size = overhead
		}
		cur.idx = append(cur.idx, i)
		size += sz
	}
	return append(chunks, cur)
}

// runChunk sends one chunk to its shard.
func (r *Router) runChunk(ctx context.Context, w *writeCmd, base bsoncore.Document, ch chunk) chunkResult {
	size := len(base) + len(w.coll) + 64
	for _, i := range ch.idx {
		size += len(w.ops[i]) + 8
	}
	out := make([]byte, 0, size)
	idx, out := bsoncore.AppendDocumentStart(out)
	out = bsoncore.AppendStringElement(out, w.name, w.coll)
	out = bsoncore.AppendBooleanElement(out, "ordered", w.ordered)
	out = append(out, base[4:len(base)-1]...)
	aidx, out := bsoncore.AppendArrayElementStart(out, w.arrayField)
	for n, i := range ch.idx {
		out = bsoncore.AppendDocumentElement(out, arrayIndex(n), w.ops[i])
	}
	out = bsonutil.EndDocument(out, aidx)
	cmd := bsonutil.EndDocument(out, idx)

	b := r.shards[ch.shard]
	reply, err := b.RunCommand(ctx, w.db, cmd, readpref.Primary())
	if err != nil {
		r.opts.Logger.Warn("shard write failed", "shard", b.Name(), "cmd", w.name, "error", err)
		return chunkResult{chunk: ch, err: r.transportError(ctx, b, err)}
	}
	return chunkResult{chunk: ch, reply: reply}
}

func arrayIndex(i int) string {
	const digits = "0123456789"
	if i < 10 {
		return digits[i : i+1]
	}
	var buf [20]byte
	n := len(buf)
	for i > 0 {
		n--
		buf[n] = digits[i%10]
		i /= 10
	}
	return string(buf[n:])
}

// indexed is a reply sub-document (write error or upserted entry) tagged
// with its index in the client's original batch.
type indexed struct {
	index int
	doc   bsoncore.Document
}

// merge combines chunk results into one reply, re-mapping every index to the
// client's original batch.
func (r *Router) merge(w *writeCmd, results [][]chunkResult) bsoncore.Document {
	var n, nModified int64
	var upserted, writeErrors []indexed
	var wces []string
	var firstWCE bsoncore.Document
	for _, shardResults := range results {
		for i := range shardResults {
			res := &shardResults[i]
			name := r.shards[res.shard].Name()
			if res.failed() {
				code, codeName, msg := failure(res, name)
				failedOps := res.idx
				if w.ordered {
					failedOps = failedOps[:1]
				}
				for _, opIdx := range failedOps {
					writeErrors = append(writeErrors, indexed{opIdx, writeError(opIdx, code, codeName, msg)})
				}
				continue
			}
			v, _ := bsonutil.Lookup(res.reply, "n")
			c, _ := bsonutil.AsInt64(v)
			n += c
			v, _ = bsonutil.Lookup(res.reply, "nModified")
			c, _ = bsonutil.AsInt64(v)
			nModified += c
			upserted = append(upserted, remap(res.reply, "upserted", res.idx)...)
			writeErrors = append(writeErrors, remap(res.reply, "writeErrors", res.idx)...)
			if v, ok := bsonutil.Lookup(res.reply, "writeConcernError"); ok && v.Type == bsoncore.TypeEmbeddedDocument {
				if firstWCE == nil {
					firstWCE = neutralWCE(name, v.Document())
				}
				m, _ := bsonutil.Lookup(v.Document(), "errmsg")
				msg, _ := m.StringValueOK()
				wces = append(wces, "shard "+name+": "+msg)
			}
		}
	}

	b := bsoncore.NewDocumentBuilder()
	appendCount(b, "n", n)
	if w.name == "update" {
		appendCount(b, "nModified", nModified)
	}
	if len(upserted) > 0 {
		b.AppendArray("upserted", sortedArray(upserted))
	}
	if len(writeErrors) > 0 {
		b.AppendArray("writeErrors", sortedArray(writeErrors))
	}
	if firstWCE != nil {
		if len(wces) == 1 {
			b.AppendDocument("writeConcernError", firstWCE)
		} else {
			code, _ := bsonutil.Lookup(firstWCE, "code")
			c, _ := bsonutil.AsInt64(code)
			name, _ := bsonutil.Lookup(firstWCE, "codeName")
			codeName, _ := name.StringValueOK()
			b.AppendDocument("writeConcernError", bsoncore.NewDocumentBuilder().
				AppendInt32("code", int32(c)).
				AppendString("codeName", codeName).
				AppendString("errmsg", "write concern errors on multiple shards: "+strings.Join(wces, "; ")).
				Build())
		}
	}
	return b.AppendDouble("ok", 1).Build()
}

// failure returns the error code, code name and message (prefixed with the
// shard name) of a failed chunk.
func failure(res *chunkResult, shard string) (int32, string, string) {
	if res.err != nil {
		return res.err.Code, res.err.CodeName(), res.err.Message // already names the shard
	}
	code, codeName, msg := errorFields(res.reply)
	if code == 0 {
		code = mongoerr.CodeInternalError
	}
	if codeName == "" {
		codeName = mongoerr.CodeName(code)
	}
	return code, codeName, "shard " + shard + ": " + msg
}

func writeError(index int, code int32, codeName, msg string) bsoncore.Document {
	return bsoncore.NewDocumentBuilder().
		AppendInt32("index", int32(index)).
		AppendInt32("code", code).
		AppendString("codeName", codeName).
		AppendString("errmsg", msg).
		Build()
}

// remap returns the documents of the array field (writeErrors or upserted)
// of reply with their "index" rewritten from the chunk-relative position to
// the position in the client's batch.
func remap(reply bsoncore.Document, field string, idx []int) []indexed {
	v, ok := bsonutil.Lookup(reply, field)
	if !ok || v.Type != bsoncore.TypeArray {
		return nil
	}
	var out []indexed
	for _, ev := range bsonutil.Values(v.Array()) {
		if ev.Type != bsoncore.TypeEmbeddedDocument {
			continue
		}
		doc := ev.Document()
		iv, _ := bsonutil.Lookup(doc, "index")
		local, ok := bsonutil.AsInt64(iv)
		if !ok || local < 0 || local >= int64(len(idx)) {
			continue // malformed reply entry; cannot be attributed.
		}
		orig := idx[local]
		dst := make([]byte, 0, len(doc)+4)
		didx, dst := bsoncore.AppendDocumentStart(dst)
		dst = bsoncore.AppendInt32Element(dst, "index", int32(orig))
		for _, e := range bsonutil.Elements(doc) {
			if e.Key() != "index" {
				dst = append(dst, e...)
			}
		}
		out = append(out, indexed{orig, bsonutil.EndDocument(dst, didx)})
	}
	return out
}

func sortedArray(items []indexed) bsoncore.Array {
	slices.SortStableFunc(items, func(a, b indexed) int { return a.index - b.index })
	ab := bsoncore.NewArrayBuilder()
	for _, it := range items {
		ab.AppendDocument(it.doc)
	}
	return ab.Build()
}

func appendCount(b *bsoncore.DocumentBuilder, key string, v int64) {
	if v >= -1<<31 && v < 1<<31 {
		b.AppendInt32(key, int32(v))
	} else {
		b.AppendInt64(key, v)
	}
}
