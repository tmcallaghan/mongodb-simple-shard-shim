package router

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func TestRunOnAllSendsToEveryShardInParallel(t *testing.T) {
	h := newHarness(t)
	// Every shard waits until all of them have received the command, so
	// the test only finishes if the commands are in flight concurrently.
	var arrived sync.WaitGroup
	arrived.Add(numShards)
	for i, s := range h.shards {
		s.run = func(int, bsoncore.Document) (bsoncore.Document, error) {
			arrived.Done()
			arrived.Wait()
			return mustDoc(bson.D{{Key: "shard", Value: int32(i)}, {Key: "ok", Value: 1.0}}), nil
		}
	}
	cmd := mustDoc(bson.D{{Key: "ping", Value: 1}})
	rp := readpref.Secondary()
	done := make(chan []shardReply)
	go func() { done <- h.r.runOnAll(context.Background(), "somedb", cmd, rp) }()
	var res []shardReply
	select {
	case res = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("runOnAll did not send the commands in parallel")
	}
	if len(res) != numShards {
		t.Fatalf("%d results", len(res))
	}
	for i, r := range res {
		want := mustDoc(bson.D{{Key: "shard", Value: int32(i)}, {Key: "ok", Value: 1.0}})
		if r.shard != i || r.b != h.r.shards[i] || r.err != nil || r.cause != nil || !bytes.Equal(r.reply, want) || r.failed() {
			t.Errorf("result %d: %+v", i, r)
		}
		calls := h.shards[i].calls()
		if len(calls) != 1 || calls[0].db != "somedb" || !bytes.Equal(calls[0].cmd, cmd) || calls[0].rp != rp {
			t.Errorf("shard %d received %+v", i, calls)
		}
	}
	if failureOf(res) != nil {
		t.Error("no shard failed, but failureOf reports a failure")
	}
}

func TestFanoutTransportErrorsNameTheShard(t *testing.T) {
	h := newHarness(t)
	h.shards[1].find = func(bsoncore.Document) (bsoncore.Document, error) { return nil, ErrCursorNotExhausted }
	h.shards[2].find = func(bsoncore.Document) (bsoncore.Document, error) {
		return nil, mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: x")
	}
	res := h.r.fanout(context.Background(), "listCollections", func(ctx context.Context, b Backend) (bsoncore.Document, error) {
		return b.Find(ctx, "db", "db.$cmd.listCollections", mustDoc(bson.D{{Key: "listCollections", Value: 1}}), readpref.Primary())
	})
	if res[0].failed() || res[0].err != nil {
		t.Errorf("shard 1: %+v", res[0])
	}
	if !res[1].failed() || res[1].reply != nil || !errors.Is(res[1].cause, ErrCursorNotExhausted) ||
		res[1].err.Code != mongoerr.CodeInternalError || res[1].err.Message != "shard s2: "+ErrCursorNotExhausted.Error() {
		t.Errorf("shard 2: %+v", res[1])
	}
	if res[2].err.Code != mongoerr.CodeHostUnreachable || res[2].err.Message != "shard s3: unavailable: x" {
		t.Errorf("shard 3: %+v", res[2].err)
	}
	// The first failure in shard order is reported.
	if r := failureOf(res); errCode(r) != mongoerr.CodeInternalError || errMsg(r) != res[1].err.Message {
		t.Errorf("failureOf: %v", bson.Raw(r))
	}
	if calls := h.shards[2].calls(); len(calls) != 1 || calls[0].ns != "db.$cmd.listCollections" {
		t.Errorf("shard 3 received %+v", calls)
	}
}

func TestFanoutTimeout(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Timeout = 20 * time.Millisecond })
	h.r.shards[2] = &blockingBackend{fakeBackend: h.shards[2]}
	ctx, cancel := h.r.backendContext(context.Background())
	defer cancel()
	res := h.r.runOnAll(ctx, "db", mustDoc(bson.D{{Key: "ping", Value: 1}}), readpref.Primary())
	if res[0].failed() || res[1].failed() {
		t.Errorf("shards 1 and 2 failed: %+v", res)
	}
	r := failureOf(res)
	if errCode(r) != mongoerr.CodeNetworkTimeout || errMsg(r) != "shard s3: no reply within the backend timeout of 20ms" {
		t.Errorf("timeout: %v", bson.Raw(r))
	}
}

func TestFailureOf(t *testing.T) {
	h := newHarness(t)
	reply := func(fields ...bson.E) bsoncore.Document {
		return mustDoc(append(bson.D{{Key: "ok", Value: 0.0}}, fields...))
	}
	ok := mustDoc(bson.D{{Key: "ok", Value: 1.0}})
	results := func(replies ...bsoncore.Document) []shardReply {
		var out []shardReply
		for i, r := range replies {
			out = append(out, shardReply{shard: i, b: h.r.shards[i], reply: r})
		}
		return out
	}
	badValue := reply(bson.E{Key: "errmsg", Value: "bad"}, bson.E{Key: "code", Value: int32(2)}, bson.E{Key: "codeName", Value: "BadValue"},
		bson.E{Key: "operationTime", Value: bson.Timestamp{T: 1}}, bson.E{Key: "$clusterTime", Value: bson.D{}})
	for _, c := range []struct {
		name    string
		replies []bsoncore.Document
		want    bson.D
	}{
		{"none failed", []bsoncore.Document{ok, ok, ok}, nil},
		{"the first shard's error is relayed as is", []bsoncore.Document{badValue, badValue, ok},
			bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "bad"}, {Key: "code", Value: int32(2)}, {Key: "codeName", Value: "BadValue"}}},
		{"other shards' errors name the shard", []bsoncore.Document{ok, ok, badValue},
			bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s3: bad"}, {Key: "code", Value: int32(2)}, {Key: "codeName", Value: "BadValue"}}},
		{"the first failed shard wins", []bsoncore.Document{ok, badValue, reply(bson.E{Key: "code", Value: int32(13)})},
			bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s2: bad"}, {Key: "code", Value: int32(2)}, {Key: "codeName", Value: "BadValue"}}},
		{"missing code and code name", []bsoncore.Document{ok, reply(bson.E{Key: "errmsg", Value: "?"}), ok},
			bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s2: ?"}, {Key: "code", Value: int32(1)}, {Key: "codeName", Value: "InternalError"}}},
		{"missing code name", []bsoncore.Document{ok, reply(bson.E{Key: "code", Value: int32(59)}), ok},
			bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s2: "}, {Key: "code", Value: int32(59)}, {Key: "codeName", Value: "CommandNotFound"}}},
		{"state changes on another shard are neutralized", []bsoncore.Document{ok, reply(bson.E{Key: "errmsg", Value: "stepping down"},
			bson.E{Key: "code", Value: int32(189)}, bson.E{Key: "codeName", Value: "PrimarySteppedDown"}), ok},
			bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s2 is not available: stepping down (PrimarySteppedDown 189)"},
				{Key: "code", Value: int32(6)}, {Key: "codeName", Value: "HostUnreachable"}}},
		{"state changes on the first shard are neutralized", []bsoncore.Document{reply(bson.E{Key: "errmsg", Value: "not primary"},
			bson.E{Key: "code", Value: int32(10107)}, bson.E{Key: "codeName", Value: "NotWritablePrimary"}), ok, ok},
			bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "shard s1 is not available: not primary (NotWritablePrimary 10107)"},
				{Key: "code", Value: int32(6)}, {Key: "codeName", Value: "HostUnreachable"}}},
	} {
		got := failureOf(results(c.replies...))
		switch {
		case c.want == nil && got != nil:
			t.Errorf("%s: %v", c.name, bson.Raw(got))
		case c.want != nil && !bytes.Equal(got, mustDoc(c.want)):
			t.Errorf("%s:\n got  %v\n want %v", c.name, bson.Raw(got), bson.Raw(mustDoc(c.want)))
		}
	}
	if failureOf(nil) != nil {
		t.Error("failureOf(nil)")
	}
}
