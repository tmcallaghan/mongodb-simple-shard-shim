package router

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// agg returns an aggregate command on coll with the given stages and an
// empty cursor document, followed by fields.
func agg(coll any, stages bson.A, fields ...bson.E) bson.D {
	return append(bson.D{{Key: "aggregate", Value: coll}, {Key: "pipeline", Value: stages},
		{Key: "cursor", Value: bson.D{}}}, fields...)
}

func match(f bson.D) bson.D { return bson.D{{Key: "$match", Value: f}} }

func stage(name string, v any) bson.D { return bson.D{{Key: name, Value: v}} }

var groupAll = stage("$group", bson.D{{Key: "_id", Value: nil}, {Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}}})

// totalCalls returns the number of commands the shards received.
func (h *harness) totalCalls() int {
	n := 0
	for _, s := range h.shards {
		n += len(s.calls())
	}
	return n
}

func TestAggregateRouting(t *testing.T) {
	h := newHarness(t)
	for _, key := range []any{int32(1), int64(2), "abc", 3.0, bson.D{{Key: "$eq", Value: "x"}}, bson.D{{Key: "$eq", Value: int32(7)}}} {
		want := 0
		if d, ok := key.(bson.D); ok {
			want = shardFor(d[0].Value)
		} else {
			want = shardFor(key)
		}
		before := h.totalCalls()
		stages := bson.A{match(bson.D{{Key: shardKey, Value: key}}), stage("$sort", bson.D{{Key: "i", Value: 1}}), groupAll,
			stage("$facet", bson.D{{Key: "a", Value: bson.A{stage("$limit", 1)}}, {Key: "b", Value: bson.A{}}})}
		cmd := agg("users", stages, bson.E{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "secondaryPreferred"}}},
			bson.E{Key: "$clusterTime", Value: bson.D{}}, bson.E{Key: "allowDiskUse", Value: true})
		r := h.do(cmd)
		if !bsonutil.IsOK(r) {
			t.Fatalf("aggregate %v: %v", key, r)
		}
		if h.totalCalls() != before+1 {
			t.Fatalf("aggregate %v reached %d shards", key, h.totalCalls()-before)
		}
		calls := h.shards[want].calls()
		if len(calls) == 0 {
			t.Fatalf("aggregate %v did not reach shard %d", key, want)
		}
		c := calls[len(calls)-1]
		if c.db != testDB || c.ns != usersNS || c.rp.Mode() != readpref.SecondaryPreferredMode {
			t.Errorf("call %+v", c)
		}
		for _, f := range []string{"$db", "$readPreference", "$clusterTime"} {
			if _, ok := bsonutil.Lookup(c.cmd, f); ok {
				t.Errorf("%s forwarded to shard", f)
			}
		}
		// Everything else is forwarded unchanged, in order.
		sent := mustDoc(cmd[:3])
		if !bytes.HasPrefix(c.cmd[4:], sent[4:len(sent)-1]) || bsonutil.FirstKey(c.cmd) != "aggregate" {
			t.Errorf("forwarded %v, want it to start with %v", c.cmd, sent)
		}
		if v, ok := bsonutil.Lookup(c.cmd, "allowDiskUse"); !ok || !v.Boolean() {
			t.Errorf("allowDiskUse not forwarded: %v", c.cmd)
		}
	}
	// Collections sharded on _id route by _id.
	for _, id := range []any{"alice", int64(99)} {
		r := h.do(agg("events", bson.A{match(bson.D{{Key: "_id", Value: id}})}))
		calls := h.shards[shardFor(id)].calls()
		if !bsonutil.IsOK(r) || calls[len(calls)-1].ns != eventsNS {
			t.Errorf("events %v: %v", id, r)
		}
	}
	// explain: false is an ordinary aggregation.
	before := len(h.shards[shardFor(int64(5))].calls())
	r := h.do(agg("users", bson.A{match(bson.D{{Key: shardKey, Value: int64(5)}})}, bson.E{Key: "explain", Value: false}))
	if !bsonutil.IsOK(r) || len(h.shards[shardFor(int64(5))].calls()) != before+1 {
		t.Errorf("explain: false: %v", r)
	}
}

// TestAggregateUnsharded checks that any pipeline on an unsharded collection
// runs on the first cluster, which holds the whole collection, including
// collation and the stages that describe the collection on one cluster.
func TestAggregateUnsharded(t *testing.T) {
	h := newHarness(t)
	for _, stages := range []bson.A{
		{},
		{groupAll},
		{match(bson.D{{Key: "x", Value: bson.D{{Key: "$gt", Value: 1}}}}), stage("$sort", bson.D{{Key: "x", Value: -1}})},
		{stage("$collStats", bson.D{{Key: "count", Value: bson.D{}}})},
		{stage("$indexStats", bson.D{})},
		{stage("$sample", bson.D{{Key: "size", Value: 3}})},
		{stage("$facet", bson.D{{Key: "n", Value: bson.A{groupAll}}})},
	} {
		before := len(h.shards[0].calls())
		r := h.do(agg("plain", stages, bson.E{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}}}))
		want := before + 1
		if indexStatsFirst(bsonutil.Values(mustArray(stages))) {
			want++ // the view check's listCollections; see TestIndexStatsViews
		}
		if !bsonutil.IsOK(r) || len(h.shards[0].calls()) != want {
			t.Fatalf("%v: %v", stages, r)
		}
		if c := h.shards[0].calls()[want-1]; c.ns != testDB+".plain" || c.rp.Mode() != readpref.PrimaryMode {
			t.Errorf("call %+v", c)
		}
	}
	if n := len(h.shards[1].calls()) + len(h.shards[2].calls()); n != 0 {
		t.Fatalf("unsharded aggregations reached other shards (%d calls)", n)
	}
}

// TestAggregateStagesThatAreNotStages checks that only stage names are
// checked: field names and string values that look like stages are data.
func TestAggregateStagesThatAreNotStages(t *testing.T) {
	h := newHarness(t)
	k := bson.D{{Key: shardKey, Value: 1}}
	for _, stages := range []bson.A{
		{match(k), stage("$addFields", bson.D{{Key: "note", Value: bson.D{{Key: "$literal", Value: "$out"}}}})},
		{match(k), stage("$project", bson.D{{Key: "lookup", Value: "$lookup"}})},
		{match(k), stage("$facet", bson.D{{Key: "$out", Value: bson.A{}}})},
		// Malformed $facet specifications are left to the server.
		{match(k), stage("$facet", 1)},
		{match(k), stage("$facet", bson.D{{Key: "a", Value: 1}})},
	} {
		if r := h.do(agg("users", stages)); !bsonutil.IsOK(r) {
			t.Errorf("%v: %v", stages, r)
		}
	}
}

func TestAggregateErrors(t *testing.T) {
	h := newHarness(t)
	k := match(bson.D{{Key: shardKey, Value: 1}})
	lookup := stage("$lookup", bson.D{{Key: "from", Value: "plain"}, {Key: "localField", Value: "a"},
		{Key: "foreignField", Value: "b"}, {Key: "as", Value: "j"}})
	cases := []struct {
		name  string
		cmd   bson.D
		code  int32
		msg   string
		issue int
	}{
		{"database-level", agg(1, bson.A{stage("$currentOp", bson.D{})}), mongoerr.CodeNotImplemented,
			"database-level aggregations ({aggregate: 1}", 0},
		{"database-level int64", agg(int64(1), bson.A{}), mongoerr.CodeNotImplemented, "database-level", 0},
		{"collection not a string", agg(true, bson.A{}), mongoerr.CodeFailedToParse, "collection name", 0},
		{"fractional collection", agg(1.5, bson.A{}), mongoerr.CodeFailedToParse, "collection name", 0},
		{"empty collection", agg("", bson.A{}), mongoerr.CodeFailedToParse, "collection name", 0},
		{"duplicate pipeline", agg("users", bson.A{k}, bson.E{Key: "pipeline", Value: bson.A{groupAll}}),
			mongoerr.CodeIDLDuplicateField, "BSON field 'aggregate.pipeline' is a duplicate field", 0},
		{"duplicate collation", agg("plain", bson.A{}, bson.E{Key: "collation", Value: bson.D{}}, bson.E{Key: "collation", Value: bson.D{}}),
			mongoerr.CodeIDLDuplicateField, "BSON field 'aggregate.collation' is a duplicate field", 0},
		{"bad read preference", agg("users", bson.A{k}, bson.E{Key: "$readPreference", Value: 1}),
			mongoerr.CodeFailedToParse, "$readPreference", 0},
		{"explain", agg("users", bson.A{k}, bson.E{Key: "explain", Value: true}), mongoerr.CodeNotImplemented,
			"explain for aggregations", 0},
		{"explain unsharded", agg("plain", bson.A{}, bson.E{Key: "explain", Value: 1}), mongoerr.CodeNotImplemented,
			"explain for aggregations", 0},
		{"explain not a boolean", agg("users", bson.A{k}, bson.E{Key: "explain", Value: "yes"}), mongoerr.CodeTypeMismatch,
			"explain must be a boolean", 0},
		{"no pipeline", bson.D{{Key: "aggregate", Value: "users"}, {Key: "cursor", Value: bson.D{}}}, mongoerr.CodeFailedToParse,
			"requires a 'pipeline' array", 0},
		{"pipeline not an array", bson.D{{Key: "aggregate", Value: "plain"}, {Key: "pipeline", Value: bson.D{}}},
			mongoerr.CodeTypeMismatch, "pipeline must be an array, got embedded document", 0},
		{"stage not a document", agg("plain", bson.A{1}), mongoerr.CodeTypeMismatch, "pipeline[0] is 32-bit integer", 0},
		{"later stage not a document", agg("users", bson.A{k, "x"}), mongoerr.CodeTypeMismatch, "pipeline[1] is string", 0},

		// Stages that read or write other namespaces, on any collection.
		{"$out", agg("users", bson.A{k, stage("$out", "copy")}), mongoerr.CodeNotImplemented,
			"the $out stage (pipeline[1]) in aggregations: it writes to another collection", 0},
		{"$merge", agg("plain", bson.A{stage("$merge", bson.D{{Key: "into", Value: "copy"}})}), mongoerr.CodeNotImplemented,
			"the $merge stage (pipeline[0]) in aggregations: it writes", 0},
		{"$lookup", agg("users", bson.A{k, lookup}), mongoerr.CodeNotImplemented,
			"the $lookup stage (pipeline[1]) in aggregations: it reads another collection", 0},
		{"$lookup unsharded", agg("plain", bson.A{lookup}), mongoerr.CodeNotImplemented, "the $lookup stage (pipeline[0])", 0},
		{"$graphLookup", agg("users", bson.A{k, stage("$graphLookup", bson.D{})}), mongoerr.CodeNotImplemented,
			"the $graphLookup stage (pipeline[1])", 0},
		{"$unionWith", agg("plain", bson.A{stage("$unionWith", "other")}), mongoerr.CodeNotImplemented,
			"the $unionWith stage (pipeline[0])", 0},
		{"$changeStream", agg("plain", bson.A{stage("$changeStream", bson.D{})}), mongoerr.CodeNotImplemented,
			"the $changeStream stage (pipeline[0]) in aggregations: change streams", mongoerr.IssueCursors},
		{"$changeStreamSplitLargeEvent", agg("plain", bson.A{stage("$changeStreamSplitLargeEvent", bson.D{})}),
			mongoerr.CodeNotImplemented, "$changeStreamSplitLargeEvent stage", mongoerr.IssueCursors},
		{"$listSessions", agg("plain", bson.A{stage("$listSessions", bson.D{})}), mongoerr.CodeNotImplemented,
			"the $listSessions stage (pipeline[0])", 0},
		{"in $facet", agg("users", bson.A{k, stage("$facet", bson.D{{Key: "ok", Value: bson.A{groupAll}},
			{Key: "joined", Value: bson.A{stage("$limit", 1), lookup}}})}), mongoerr.CodeNotImplemented,
			"the $lookup stage (pipeline[1].$facet.joined[1])", 0},
		{"in nested $facet", agg("plain", bson.A{stage("$facet", bson.D{{Key: "a", Value: bson.A{stage("$facet",
			bson.D{{Key: "b", Value: bson.A{stage("$unionWith", "x")}}})}}})}), mongoerr.CodeNotImplemented,
			"(pipeline[0].$facet.a[0].$facet.b[0])", 0},
		{"stage document in $facet not a document", agg("plain", bson.A{stage("$facet", bson.D{{Key: "a", Value: bson.A{1}}})}),
			mongoerr.CodeTypeMismatch, "pipeline[0].$facet.a[0] is 32-bit integer", 0},
		{"hidden behind another field", agg("users", bson.A{bson.D{{Key: "$match", Value: bson.D{{Key: shardKey, Value: 1}}},
			{Key: "$out", Value: "copy"}}}), mongoerr.CodeNotImplemented, "the $out stage (pipeline[0])", 0},

		// Stages that describe one cluster's part of a sharded collection.
		{"$collStats sharded", agg("users", bson.A{k, stage("$collStats", bson.D{})}), mongoerr.CodeNotImplemented,
			"the $collStats stage (pipeline[1]) in aggregations on sharded collections", 0},
		{"$indexStats sharded, not first", agg("users", bson.A{k, stage("$indexStats", bson.D{})}), mongoerr.CodeNotImplemented,
			"the $indexStats stage (pipeline[1]) in aggregations on sharded collections, except as the only stage", 0},
		{"$planCacheStats in $facet", agg("events", bson.A{match(bson.D{{Key: "_id", Value: 1}}), stage("$facet",
			bson.D{{Key: "x", Value: bson.A{stage("$planCacheStats", bson.D{})}}})}), mongoerr.CodeNotImplemented,
			"the $planCacheStats stage (pipeline[1].$facet.x[0])", 0},

		// The leading $match on sharded collections.
		{"empty pipeline", agg("users", bson.A{}), mongoerr.CodeShardKeyNotFound,
			`aggregations on sharded collection app.users must start with a $match stage that is an exact equality match on the shard key "userId"`, 0},
		{"empty pipeline names the reason", agg("users", bson.A{}), mongoerr.CodeShardKeyNotFound, "(the pipeline is empty)", 0},
		{"first stage not $match", agg("users", bson.A{groupAll}), mongoerr.CodeShardKeyNotFound, "(the first stage is $group)", 0},
		{"$match second", agg("users", bson.A{stage("$sort", bson.D{{Key: "i", Value: 1}}), k}), mongoerr.CodeShardKeyNotFound,
			"(the first stage is $sort)", 0},
		{"empty stage", agg("users", bson.A{bson.D{}}), mongoerr.CodeFailedToParse, "pipeline[0] has 0: []", 0},
		{"two fields", agg("users", bson.A{bson.D{{Key: "$match", Value: bson.D{{Key: shardKey, Value: 1}}}, {Key: "$limit", Value: 1}}}),
			mongoerr.CodeFailedToParse, "exactly one field; pipeline[0] has 2: [$match, $limit]", 0},
		{"$match not a document", agg("users", bson.A{stage("$match", 1)}), mongoerr.CodeTypeMismatch,
			"the $match stage (pipeline[0]) must be a document", 0},
		{"$match empty", agg("users", bson.A{match(bson.D{})}), mongoerr.CodeShardKeyNotFound,
			"leading $match stages of aggregations on sharded collection app.users must contain an exact equality match", 0},
		{"$match other field", agg("users", bson.A{match(bson.D{{Key: "name", Value: "x"}})}), mongoerr.CodeShardKeyNotFound,
			"leading $match stages", 0},
		{"$match extra predicate", agg("users", bson.A{match(bson.D{{Key: shardKey, Value: 1}, {Key: "a", Value: 1}})}),
			mongoerr.CodeNotImplemented, "additional predicates on [a]", mongoerr.IssueAggregateAnd},
		{"$match $and", agg("users", bson.A{match(bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: shardKey, Value: 1}}}}})}),
			mongoerr.CodeShardKeyNotFound, "exact equality", 0},
		{"$match range", agg("users", bson.A{match(bson.D{{Key: shardKey, Value: bson.D{{Key: "$gte", Value: 1}}}})}),
			mongoerr.CodeNotImplemented, "query operators [$gte]", 0},
		{"$match $in", agg("users", bson.A{match(bson.D{{Key: shardKey, Value: bson.D{{Key: "$in", Value: bson.A{1}}}}})}),
			mongoerr.CodeNotImplemented, "query operators [$in]", 0},
		{"$match null", agg("users", bson.A{match(bson.D{{Key: shardKey, Value: nil}})}), mongoerr.CodeBadValue, "null", 0},
		{"$match array", agg("users", bson.A{match(bson.D{{Key: shardKey, Value: bson.A{1}}})}), mongoerr.CodeBadValue, "array", 0},
		{"collation sharded", agg("users", bson.A{k}, bson.E{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}}}),
			mongoerr.CodeNotImplemented, "collation on sharded collection app.users", 0},
	}
	for _, c := range cases {
		r := h.do(c.cmd)
		msg := errMsg(r)
		if bsonutil.IsOK(r) || errCode(r) != c.code || !strings.Contains(msg, c.msg) {
			t.Errorf("%s: %v", c.name, r)
		}
		if c.code == mongoerr.CodeNotImplemented && !strings.HasPrefix(msg, "shardshim v1 does not support ") {
			t.Errorf("%s: %q does not say what is unsupported", c.name, msg)
		}
		if c.issue != 0 && !strings.HasSuffix(msg, fmt.Sprintf("issues/%d)", c.issue)) {
			t.Errorf("%s: %q does not link issue %d", c.name, msg, c.issue)
		}
	}
	if n := h.totalCalls(); n != 0 {
		t.Fatalf("rejected aggregations reached the shards (%d calls)", n)
	}
}

func TestAggregateBackendResults(t *testing.T) {
	h := newHarness(t)
	k := int64(11)
	s := h.shards[shardFor(k)]
	cmd := agg("users", bson.A{match(bson.D{{Key: shardKey, Value: k}}), groupAll})

	s.find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A{bson.D{{Key: "n", Value: 3}}}},
			{Key: "id", Value: int64(0)}, {Key: "ns", Value: usersNS}}}, {Key: "ok", Value: 1.0},
			{Key: "operationTime", Value: bson.Timestamp{T: 1}}, {Key: "$clusterTime", Value: bson.D{}}}), nil
	}
	r := h.do(cmd)
	if got := r.Lookup("cursor", "firstBatch", "0", "n").Int32(); got != 3 || !bsonutil.IsOK(r) {
		t.Errorf("result not relayed: %v", r)
	}
	for _, f := range []string{"operationTime", "$clusterTime"} {
		if _, ok := bsonutil.Lookup(r, f); ok {
			t.Errorf("%s relayed to client: %v", f, r)
		}
	}

	s.find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, ErrCursorNotExhausted }
	r = h.do(cmd)
	if errCode(r) != mongoerr.CodeNotImplemented || !strings.Contains(errMsg(r), "the aggregation on app.users returned more documents") ||
		!strings.Contains(errMsg(r), "set cursor.batchSize large enough") || !strings.HasSuffix(errMsg(r), "issues/2)") {
		t.Errorf("cursor not exhausted: %v", r)
	}

	// Server errors are relayed, with state changes neutralized.
	s.find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 0}, {Key: "errmsg", Value: "Unrecognized pipeline stage name: '$bogus'"},
			{Key: "code", Value: 40324}, {Key: "codeName", Value: "UnrecognizedCommandField"}}), nil
	}
	r = h.do(cmd)
	if errCode(r) != 40324 || errMsg(r) != "Unrecognized pipeline stage name: '$bogus'" {
		t.Errorf("server error: %v", r)
	}
	s.find = func(bsoncore.Document) (bsoncore.Document, error) {
		return mustDoc(bson.D{{Key: "ok", Value: 0}, {Key: "errmsg", Value: "stepped down"}, {Key: "code", Value: 189},
			{Key: "codeName", Value: "PrimarySteppedDown"}}), nil
	}
	r = h.do(cmd)
	if errCode(r) != mongoerr.CodeHostUnreachable || !strings.HasPrefix(errMsg(r), "shard "+s.name+" is not available") {
		t.Errorf("state change: %v", r)
	}

	s.find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, errors.New("weird") }
	r = h.do(cmd)
	if errCode(r) != mongoerr.CodeInternalError || errMsg(r) != "shard "+s.name+": weird" {
		t.Errorf("transport: %v", r)
	}
}
