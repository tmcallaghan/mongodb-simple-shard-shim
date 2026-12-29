package router

import (
	"context"
	"fmt"
	"strings"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/shardkey"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// rejection explains why an aggregation stage is not forwarded.
type rejection struct {
	issue  int
	reason string
}

const (
	otherWrite = "it writes to another collection, which may be sharded or live on another cluster, so the " +
		"shim cannot route the write"
	otherRead = "it reads another collection, which may be sharded or live on another cluster, so a single " +
		"cluster cannot see all of its documents"
	changeStream = "change streams need cursors that stay open, and would only see the changes on one cluster"
)

// rejectedStages lists the stages that are rejected wherever they appear in
// a pipeline, including inside $facet, on every collection.
var rejectedStages = map[string]rejection{
	"$out":                         {0, otherWrite},
	"$merge":                       {0, otherWrite},
	"$lookup":                      {0, otherRead},
	"$graphLookup":                 {0, otherRead},
	"$unionWith":                   {0, otherRead},
	"$changeStream":                {mongoerr.IssueCursors, changeStream},
	"$changeStreamSplitLargeEvent": {mongoerr.IssueCursors, changeStream},
	"$listSessions":                {0, "it lists the sessions of a single cluster only"},
}

// clusterLocalStages describe the collection as stored on one cluster: on a
// sharded collection, their output would cover a fraction of the collection.
// The server only accepts them as the first stage, where a pipeline on a
// sharded collection must have its $match, but they are rejected explicitly
// in case a MongoDB-compatible server is more lenient. $collStats and
// $indexStats, which also describe one cluster, run on every cluster when
// they are the only stage (see collStatsStage and indexStatsStage), and are
// rejected elsewhere; onlyStages describes what the shim returns for them.
var clusterLocalStages = map[string]bool{
	"$planCacheStats": true, "$listCatalog": true, "$listSearchIndexes": true,
}

var onlyStages = map[string]string{"$collStats": "into one document", "$indexStats": "into one document per index"}

// aggregate routes an aggregation. On a sharded collection the pipeline must
// start with a $match that is an exact equality on the shard key; the whole
// pipeline then runs on the cluster that owns the key, which holds every
// document the $match can let through. On an unsharded collection any
// pipeline runs on the first cluster. Stages that read or write other
// namespaces are rejected everywhere, because the other collection may be
// sharded or live on another cluster.
func (r *Router) aggregate(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	if v := bsonutil.Elements(cmd)[0].Value(); v.Type != bsoncore.TypeString {
		if _, numeric := bsonutil.AsInt64(v); numeric {
			return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
				"database-level aggregations ({aggregate: 1}, used by $currentOp, $listLocalSessions, $documents "+
					"and similar stages), because they do not read a collection that the shim could route to a cluster")
		}
	}
	coll, ns, err := collection(cmd, db)
	if err != nil {
		return nil, err
	}
	rp, err := readPreference(cmd)
	if err != nil {
		return nil, err
	}
	if v, ok := bsonutil.Lookup(cmd, "explain"); ok {
		explain, isBool := bsonutil.AsBool(v)
		if !isBool {
			return nil, mongoerr.New(mongoerr.CodeTypeMismatch, "explain must be a boolean, got %s", v.Type)
		}
		if explain {
			return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
				"explain for aggregations; run explain directly on the cluster that owns the shard key")
		}
	}
	pv, ok := bsonutil.Lookup(cmd, "pipeline")
	if !ok {
		return nil, mongoerr.New(mongoerr.CodeFailedToParse, "the aggregate command requires a 'pipeline' array")
	}
	if pv.Type != bsoncore.TypeArray {
		return nil, mongoerr.New(mongoerr.CodeTypeMismatch, "the aggregate pipeline must be an array, got %s", pv.Type)
	}
	pipeline := bsonutil.Values(pv.Array())
	key, sharded := r.opts.ShardKeys[ns]
	if sharded && collStatsFirst(pipeline) {
		return r.collStatsStage(ctx, db, ns, cmd, pipeline, rp)
	}
	if sharded && indexStatsFirst(pipeline) {
		return r.indexStatsStage(ctx, db, ns, cmd, pipeline, rp)
	}
	if err := checkStages(pipeline, "pipeline", sharded); err != nil {
		return nil, err
	}
	if !sharded && indexStatsFirst(pipeline) {
		if reply, err := r.checkIndexStatsView(ctx, db, coll, rp); reply != nil || err != nil {
			return reply, err
		}
	}
	shard := 0
	if sharded {
		if _, has := bsonutil.Lookup(cmd, "collation"); has {
			return nil, collationError(ns)
		}
		match, err := leadingMatch(pipeline, ns, key)
		if err != nil {
			return nil, err
		}
		c, err := shardkey.MatchEquality(match, ns, key)
		if err != nil {
			return nil, err
		}
		shard = shardkey.ShardFor(c, len(r.shards))
	}
	return r.cursorCommand(ctx, db, ns, shard, cmd, rp, "aggregation", "set cursor.batchSize")
}

// checkStages rejects the stages in rejectedStages (and, on sharded
// collections, clusterLocalStages) anywhere in stages, which is the
// pipeline at path, including the sub-pipelines of $facet.
func checkStages(stages []bsoncore.Value, path string, sharded bool) *mongoerr.Error {
	for i, sv := range stages {
		at := fmt.Sprintf("%s[%d]", path, i)
		if sv.Type != bsoncore.TypeEmbeddedDocument {
			return mongoerr.New(mongoerr.CodeTypeMismatch, "each stage of an aggregation pipeline must be a document; "+
				"%s is %s", at, sv.Type)
		}
		// Every field is checked: a stage document with several fields is
		// invalid, but must not hide a rejected stage from the shim.
		for _, e := range bsonutil.Elements(sv.Document()) {
			name := e.Key()
			if rej, bad := rejectedStages[name]; bad {
				return mongoerr.Unsupported(mongoerr.CodeNotImplemented, rej.issue,
					"the %s stage (%s) in aggregations: %s", name, at, rej.reason)
			}
			if into, only := onlyStages[name]; sharded && only {
				return mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
					"the %s stage (%s) in aggregations on sharded collections, except as the only stage of "+
						"the pipeline: the shim combines the clusters' statistics %s", name, at, into)
			}
			if sharded && clusterLocalStages[name] {
				return mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
					"the %s stage (%s) in aggregations on sharded collections: it describes only the part of the "+
						"collection stored on one cluster", name, at)
			}
			if name != "$facet" || e.Value().Type != bsoncore.TypeEmbeddedDocument {
				continue
			}
			for _, f := range bsonutil.Elements(e.Value().Document()) {
				if f.Value().Type != bsoncore.TypeArray {
					continue // invalid; the server rejects it.
				}
				sub := fmt.Sprintf("%s.$facet.%s", at, f.Key())
				if err := checkStages(bsonutil.Values(f.Value().Array()), sub, sharded); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// leadingMatch returns the filter of the $match stage that must start a
// pipeline on a sharded collection.
func leadingMatch(pipeline []bsoncore.Value, ns, key string) (bsoncore.Document, *mongoerr.Error) {
	missing := func(found string) *mongoerr.Error {
		return mongoerr.New(mongoerr.CodeShardKeyNotFound,
			"aggregations on sharded collection %s must start with a $match stage that is an exact equality "+
				"match on the shard key %q, e.g. [{$match: {%s: <value>}}, ...]; without it the aggregation would "+
				"have to read every shard, which shardshim v1 does not do (%s)", ns, key, key, found)
	}
	if len(pipeline) == 0 {
		return nil, missing("the pipeline is empty")
	}
	stage := bsonutil.Elements(pipeline[0].Document())
	if len(stage) != 1 {
		keys := make([]string, len(stage))
		for i, e := range stage {
			keys[i] = e.Key()
		}
		return nil, mongoerr.New(mongoerr.CodeFailedToParse,
			"a pipeline stage must be a document with exactly one field; pipeline[0] has %d: [%s]",
			len(stage), strings.Join(keys, ", "))
	}
	if stage[0].Key() != "$match" {
		return nil, missing("the first stage is " + stage[0].Key())
	}
	v := stage[0].Value()
	if v.Type != bsoncore.TypeEmbeddedDocument {
		return nil, mongoerr.New(mongoerr.CodeTypeMismatch, "the $match stage (pipeline[0]) must be a document, got %s",
			v.Type)
	}
	return v.Document(), nil
}
