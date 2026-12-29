package router

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Indexes of a sharded collection are created and dropped on every shard
// (createIndexes and dropIndexes): the command is sent to every shard in
// parallel, and succeeds only if it succeeds on every shard. Nothing is
// rolled back when some shards fail: an index build that timed out may
// still be running, and its shard may have had the index before. Instead,
// the error names every failing shard and says that the command is safe to
// rerun: createIndexes does nothing on a shard that already has the
// indexes, and dropIndexes counts a shard that no longer has them as done.
// On unsharded collections, both commands run on the first shard and its
// reply is relayed unchanged.

// DefaultIndexBuildTimeout is the default Options.IndexBuildTimeout.
const DefaultIndexBuildTimeout = 3 * time.Hour

// maxTimeMSGrace is added to a createIndexes command's maxTimeMS to obtain
// the shim's timeout for it, so that a shard that enforces maxTimeMS
// (MongoDB does, Amazon DocumentDB doesn't) can report MaxTimeMSExpired
// before the shim gives up.
const maxTimeMSGrace = time.Second

const (
	codeIndexNotFound = 27
)

// buildMayBeRunning explains what to do after a createIndexes command that
// timed out or failed on some shards.
const buildMayBeRunning = "createIndexes is safe to rerun: a cluster that already has an index does nothing. An " +
	"index build that timed out may still be running on its cluster: MongoDB waits for it when the command is " +
	"rerun, and Amazon DocumentDB fails the rerun with code 40333 until the build finishes"

// indexBuildContext returns the context for the backend work of a
// createIndexes command: it is cancelled after the command's maxTimeMS
// plus maxTimeMSGrace, if the command sets a maxTimeMS from 1 to
// 2147483647, or after Options.IndexBuildTimeout otherwise. A maxTimeMS of
// 0 means no time limit to MongoDB; the shim then applies
// IndexBuildTimeout. Other values are left for the shards to reject.
func (r *Router) indexBuildContext(ctx context.Context, cmd bsoncore.Document) (context.Context, context.CancelFunc) {
	d := r.opts.IndexBuildTimeout
	what := "index build timeout of " + d.String()
	v, _ := bsonutil.Lookup(cmd, "maxTimeMS")
	if ms, ok := bsonutil.AsInt64(v); ok && ms > 0 && ms <= math.MaxInt32 {
		d = time.Duration(ms)*time.Millisecond + maxTimeMSGrace
		what = fmt.Sprintf("command's maxTimeMS of %d ms (plus %s)", ms, maxTimeMSGrace)
	}
	return timeoutContext(ctx, d, what)
}

// createIndexes runs the createIndexes command (see the top of this file).
func (r *Router) createIndexes(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	ctx, cancel := r.indexBuildContext(ctx, cmd)
	defer cancel()
	coll, isString := bsonutil.Elements(cmd)[0].Value().StringValueOK()
	ns := db + "." + coll
	key, sharded := r.opts.ShardKeys[ns]
	if !isString || !sharded {
		return r.runOnFirst(ctx, db, cmd, buildMayBeRunning)
	}
	if err := checkIndexSpecs(cmd, ns, key); err != nil {
		return nil, err
	}
	results := r.runOnAll(ctx, db, forwardable(cmd), readpref.Primary())
	return r.indexReply("createIndexes", ns, results, nil, "The indexes may now exist on some clusters only "+
		"(listIndexes reports them in inconsistentIndexes). "+buildMayBeRunning), nil
}

// dropIndexes runs the dropIndexes command (see the top of this file). A
// shard where the collection or the index doesn't exist counts as done
// (see dropAbsent), so that the command can be rerun after it failed on
// some shards; if the collection or the index exists on no shard, the
// error is relayed as one server would return it.
func (r *Router) dropIndexes(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	coll, isString := bsonutil.Elements(cmd)[0].Value().StringValueOK()
	ns := db + "." + coll
	if _, sharded := r.opts.ShardKeys[ns]; !isString || !sharded {
		return r.runOnFirst(ctx, db, cmd, "")
	}
	results := r.runOnAll(ctx, db, forwardable(cmd), readpref.Primary())
	index, _ := bsonutil.Lookup(cmd, "index")
	absent := func(s shardReply) bool { return r.dropAbsent(ctx, db, coll, index, s) }
	return r.indexReply("dropIndexes", ns, results, absent, "The indexes may already be dropped on some clusters "+
		"(listIndexes reports them in inconsistentIndexes). dropIndexes is safe to rerun: a cluster where an "+
		"index no longer exists counts as done"), nil
}

// runOnFirst runs cmd on the first shard, which holds every unsharded
// collection, and relays its reply. If the shim's timeout for the command
// expires, hint (if any) is added to the error.
func (r *Router) runOnFirst(ctx context.Context, db string, cmd bsoncore.Document, hint string) (bsoncore.Document, *mongoerr.Error) {
	b := r.shards[0]
	reply, err := b.RunCommand(ctx, db, forwardable(cmd), readpref.Primary())
	if err != nil {
		e := r.transportError(ctx, b, err)
		if hint != "" && timedOut(ctx) {
			e.Message += ". " + hint
		}
		return nil, e
	}
	return relay(b, reply), nil
}

// checkIndexSpecs rejects index specifications of createIndexes on the
// sharded collection ns, with shard key key, that the shim cannot create
// correctly on every shard:
//
//   - a field given twice in a specification: MongoDB and Amazon
//     DocumentDB use the last one, while the shim checks the first;
//   - a collation: queries on sharded collections cannot specify one (see
//     collationError), so they could not use the index for strings, and a
//     unique index with a collation would treat shard-key values as equal
//     that hash to different shards;
//   - a unique index whose key doesn't include the shard key: each shard
//     can only enforce uniqueness among its own documents. If the key
//     includes the shard key, documents with equal values of the key's
//     fields have the same shard key, so they are on the same shard.
//
// Anything else is left for the shards to reject, which they do alike.
func checkIndexSpecs(cmd bsoncore.Document, ns, key string) *mongoerr.Error {
	v, _ := bsonutil.Lookup(cmd, "indexes")
	arr, ok := v.ArrayOK()
	if !ok {
		return nil
	}
	for i, sv := range bsonutil.Values(arr) {
		spec, ok := sv.DocumentOK()
		if !ok {
			continue
		}
		if k, dup := bsonutil.Duplicate(spec); dup {
			return duplicateError(fmt.Sprintf("createIndexes.indexes.%d.%s", i, k))
		}
		if _, has := bsonutil.Lookup(spec, "collation"); has {
			return mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
				"an index collation on sharded collection %s (indexes.%d): queries on sharded collections cannot "+
					"specify a collation, so they could not use the index for strings, and a unique index with a "+
					"collation could not be enforced across clusters", ns, i)
		}
		u, has := bsonutil.Lookup(spec, "unique")
		if !has || !mayBeTrue(u) {
			continue
		}
		kv, _ := bsonutil.Lookup(spec, "key")
		if kd, isDoc := kv.DocumentOK(); !isDoc || !hasField(kd, key) {
			return mongoerr.New(mongoerr.CodeCannotCreateIndex,
				"cannot create unique index %s on sharded collection %s (indexes.%d): the index key must include "+
					"the shard key %q, because each cluster can only enforce uniqueness among its own documents",
				valueString(kv), ns, i, key)
		}
	}
	return nil
}

// mayBeTrue reports whether a shard may take the unique option v of an
// index specification as true. MongoDB takes booleans and numbers (true if
// non-zero, including NaN) and rejects other types; Amazon DocumentDB
// also takes null as false and strings as true. Anything but false, zero
// and null therefore counts as true.
func mayBeTrue(v bsoncore.Value) bool {
	switch v.Type {
	case bsoncore.TypeNull:
		return false
	case bsoncore.TypeDecimal128:
		return !bson.NewDecimal128(v.Decimal128()).IsZero()
	}
	if b, ok := bsonutil.AsBool(v); ok {
		return b
	}
	return true
}

// hasField reports whether doc has a top-level field named k.
func hasField(doc bsoncore.Document, k string) bool {
	_, ok := bsonutil.Lookup(doc, k)
	return ok
}

// valueString renders v as relaxed extended JSON for error messages, or
// "(missing)" if v is unset.
func valueString(v bsoncore.Value) string {
	if v.Type == 0 {
		return "(missing)"
	}
	return v.String()
}

// dropAbsent reports whether the failed reply of shard s to dropIndexes
// means that what the command drops doesn't exist there, so that the shard
// counts as done: NamespaceNotFound (the collection doesn't exist on the
// shard), or IndexNotFound for an index given by name or key pattern. With
// an array of names, IndexNotFound means that at least one of them is
// missing, and MongoDB then drops none (Amazon DocumentDB doesn't support
// arrays and always returns IndexNotFound), so the shard counts as done
// only if listIndexes shows that it has none of them.
func (r *Router) dropAbsent(ctx context.Context, db, coll string, index bsoncore.Value, s shardReply) bool {
	if s.err != nil {
		return false
	}
	switch code, _, _ := errorFields(s.reply); {
	case code == codeNamespaceNotFound:
		return true
	case code != codeIndexNotFound:
		return false
	}
	switch index.Type {
	case bsoncore.TypeString, bsoncore.TypeEmbeddedDocument:
		return true
	case bsoncore.TypeArray:
		var names []string
		for _, v := range bsonutil.Values(index.Array()) {
			name, ok := v.StringValueOK()
			if !ok {
				return false
			}
			names = append(names, name)
		}
		has, known := r.hasAnyIndex(ctx, s.b, db, coll, names)
		return known && !has
	}
	return false
}

// hasAnyIndex reports whether collection coll on shard b has an index
// named in names. known is false if listIndexes failed or its result
// didn't fit in the first batch.
func (r *Router) hasAnyIndex(ctx context.Context, b Backend, db, coll string, names []string) (has, known bool) {
	cmd := bsoncore.NewDocumentBuilder().AppendString("listIndexes", coll).Build()
	reply, err := b.RunCommand(ctx, db, cmd, readpref.Primary())
	if err != nil {
		r.opts.Logger.Warn("listing indexes failed", "shard", b.Name(), "ns", db+"."+coll, "error", err)
		return false, false
	}
	if code, _, _ := errorFields(reply); !bsonutil.IsOK(reply) {
		return false, code == codeNamespaceNotFound
	}
	cur, entries, cerr := cursorEntries(b, reply, "listIndexes")
	if cerr != nil {
		return false, false
	}
	if id, _ := bsonutil.Lookup(cur, "id"); id.Int64() != 0 {
		r.killCursor(ctx, b, db, cur, readpref.Primary())
		return false, false
	}
	for _, e := range entries {
		if name, _ := indexName(e); name != "" && containsString(names, name) {
			return true, true
		}
	}
	return false, true
}

func containsString(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// indexReply combines the shards' replies to createIndexes or dropIndexes
// (what) on the sharded collection ns. A shard has succeeded, failed, or,
// for dropIndexes, has nothing to drop (absent reports that; nil for
// createIndexes).
//
//   - If every shard succeeded or had nothing to drop, and at least one
//     succeeded, the reply is {raw: {<shard>: <its reply>}, ok: 1}, as
//     mongos replies, with the first shard's writeConcernError, if any.
//   - If no shard succeeded and every one had nothing to drop, the first
//     IndexNotFound reply (or else the first shard's) is relayed.
//   - If no shard succeeded, and every shard that failed returned the same
//     error code, nothing changed anywhere: the first failed shard's error
//     is returned as failureOf does, like one server's.
//   - Otherwise the error names every failing shard, carries the replies
//     under raw, and ends with hint, which says what to do.
func (r *Router) indexReply(what, ns string, results []shardReply, absent func(shardReply) bool, hint string) bsoncore.Document {
	var failed []shardReply
	succeeded, uniform := 0, true
	var code0 int32
	for _, s := range results {
		switch {
		case !s.failed():
			succeeded++
		case absent != nil && absent(s):
		default:
			code, _, _ := errorFields(s.reply)
			if s.err != nil || (len(failed) > 0 && code != code0) {
				uniform = false
			}
			if len(failed) == 0 {
				code0 = code
			}
			failed = append(failed, s)
		}
	}
	switch {
	case len(failed) > 0 && succeeded == 0 && uniform:
		return failureOf(failed)
	case len(failed) > 0:
		return partialFailure(what, ns, results, failed, hint)
	case succeeded == 0:
		for _, s := range results {
			if code, _, _ := errorFields(s.reply); code == codeIndexNotFound {
				return relay(s.b, s.reply)
			}
		}
		return relay(results[0].b, results[0].reply)
	}
	b := bsoncore.NewDocumentBuilder().AppendDocument("raw", rawReplies(results))
	for _, s := range results {
		if wce, ok := shardWCE(s); ok {
			b.AppendDocument("writeConcernError", wce)
			break
		}
	}
	return b.AppendDouble("ok", 1).Build()
}

// rawReplies returns every shard's reply, by shard name, prepared for the
// client as relay does; a shard that didn't reply has its error instead.
func rawReplies(results []shardReply) bsoncore.Document {
	b := bsoncore.NewDocumentBuilder()
	for _, s := range results {
		if s.err != nil {
			b.AppendDocument(s.b.Name(), s.err.Document())
		} else {
			b.AppendDocument(s.b.Name(), relay(s.b, s.reply))
		}
	}
	return b.Build()
}

// shardWCE returns the writeConcernError of shard s's reply, if any, with
// its message naming the shard; a state-change code is neutralized (see
// neutralWCE).
func shardWCE(s shardReply) (bsoncore.Document, bool) {
	v, _ := bsonutil.Lookup(s.reply, "writeConcernError")
	wce, ok := v.DocumentOK()
	if !ok {
		return nil, false
	}
	if code, _, _ := errorFields(wce); stateChangeCodes[code] {
		return neutralWCE(s.b.Name(), wce), true
	}
	_, _, msg := errorFields(wce)
	b := bsoncore.NewDocumentBuilder()
	for _, e := range bsonutil.Elements(wce) {
		if e.Key() != "errmsg" {
			b.AppendValue(e.Key(), e.Value())
		}
	}
	return b.AppendString("errmsg", "shard "+s.b.Name()+": "+msg).Build(), true
}

// partialFailure is the error reply of indexReply when the shards' outcomes
// differ: its code is the first failed shard's, and its message names every
// failed shard with its error, followed by hint.
func partialFailure(what, ns string, results, failed []shardReply, hint string) bsoncore.Document {
	var code int32
	var codeName string
	var msgs []string
	for i, s := range failed {
		var c int32
		var name, msg string
		if s.err != nil {
			c, msg = s.err.Code, s.err.Message // already names the shard
		} else {
			reply := relay(s.b, s.reply)
			c, name, msg = errorFields(reply)
			if orig, _, _ := errorFields(s.reply); !stateChangeCodes[orig] {
				msg = "shard " + s.b.Name() + ": " + msg // relay names it otherwise
			}
			if c == 0 {
				c = mongoerr.CodeInternalError
			}
		}
		if name == "" {
			name = mongoerr.CodeName(c)
		}
		if i == 0 {
			code, codeName = c, name
		}
		msgs = append(msgs, fmt.Sprintf("%s (code %d)", msg, c))
	}
	errmsg := fmt.Sprintf("%s on sharded collection %s failed on %d of %d clusters: %s. %s", what, ns, len(failed),
		len(results), strings.Join(msgs, "; "), hint)
	return bsoncore.NewDocumentBuilder().
		AppendDouble("ok", 0).
		AppendString("errmsg", errmsg).
		AppendInt32("code", code).
		AppendString("codeName", codeName).
		AppendDocument("raw", rawReplies(results)).
		Build()
}
