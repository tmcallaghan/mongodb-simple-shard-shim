package router

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/shardkey"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// call records one command received by a fakeBackend.
type call struct {
	db  string
	ns  string
	cmd bsoncore.Document
	rp  *readpref.ReadPref
}

// fakeBackend is a scriptable Backend. By default writes succeed with
// n = number of operations and finds return an empty first batch.
type fakeBackend struct {
	name string
	mu   sync.Mutex
	runs []call
	// run, if set, produces the reply for the i-th RunCommand call.
	run  func(i int, cmd bsoncore.Document) (bsoncore.Document, error)
	find func(cmd bsoncore.Document) (bsoncore.Document, error)
}

func (f *fakeBackend) Name() string { return f.name }

func (f *fakeBackend) RunCommand(_ context.Context, db string, cmd bsoncore.Document, rp *readpref.ReadPref) (bsoncore.Document, error) {
	f.mu.Lock()
	i := len(f.runs)
	f.runs = append(f.runs, call{db: db, cmd: cmd, rp: rp})
	f.mu.Unlock()
	if f.run != nil {
		return f.run(i, cmd)
	}
	return okN(opCount(cmd)), nil
}

func (f *fakeBackend) Find(_ context.Context, db, ns string, cmd bsoncore.Document, rp *readpref.ReadPref) (bsoncore.Document, error) {
	f.mu.Lock()
	f.runs = append(f.runs, call{db: db, ns: ns, cmd: cmd, rp: rp})
	f.mu.Unlock()
	if f.find != nil {
		return f.find(cmd)
	}
	return mustDoc(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A{}}, {Key: "id", Value: int64(0)}, {Key: "ns", Value: ns}}}, {Key: "ok", Value: 1.0}}), nil
}

func (f *fakeBackend) calls() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.runs...)
}

// opCount returns the length of the operations array of a write command.
func opCount(cmd bsoncore.Document) int {
	for _, field := range []string{"documents", "updates", "deletes"} {
		if v, ok := bsonutil.Lookup(cmd, field); ok {
			return len(bsonutil.Values(v.Array()))
		}
	}
	return 0
}

func okN(n int) bsoncore.Document {
	return mustDoc(bson.D{{Key: "n", Value: int32(n)}, {Key: "ok", Value: 1.0}})
}

func mustDoc(d any) bsoncore.Document {
	b, err := bson.Marshal(d)
	if err != nil {
		panic(err)
	}
	return b
}

// harness is a router over n fake shards.
type harness struct {
	t      *testing.T
	r      *Router
	shards []*fakeBackend
}

const (
	testDB    = "app"
	usersNS   = testDB + ".users"  // sharded on userId
	eventsNS  = testDB + ".events" // sharded on _id
	shardKey  = "userId"
	numShards = 3
)

func newHarness(t *testing.T, opts ...func(*Options)) *harness {
	h := &harness{t: t}
	backends := make([]Backend, numShards)
	for i := range numShards {
		h.shards = append(h.shards, &fakeBackend{name: fmt.Sprintf("s%d", i+1)})
		backends[i] = h.shards[i]
	}
	o := Options{ShardKeys: map[string]string{usersNS: shardKey, eventsNS: "_id"}, Version: "test"}
	for _, f := range opts {
		f(&o)
	}
	h.r = New(backends, o)
	return h
}

// do runs cmd (with $db appended) and returns the reply.
func (h *harness) do(cmd bson.D) bsoncore.Document {
	h.t.Helper()
	cmd = append(cmd, bson.E{Key: "$db", Value: testDB})
	reply := h.r.Handle(context.Background(), Request{Command: mustDoc(cmd), ConnID: 7, RemoteAddr: "1.2.3.4:5"})
	if err := reply.Validate(); err != nil {
		h.t.Fatalf("invalid reply: %v", err)
	}
	return reply
}

// shardFor returns the shard index that owns key value v.
func shardFor(v any) int {
	typ, data, err := bson.MarshalValue(v)
	if err != nil {
		panic(err)
	}
	c, kerr := shardkey.Canonical(bsoncore.Value{Type: bsoncore.Type(typ), Data: data})
	if kerr != nil {
		panic(kerr)
	}
	return shardkey.ShardFor(c, numShards)
}

// keysOn returns n distinct int64 key values owned by shard.
func keysOn(shard, n int) []int64 {
	var out []int64
	for v := int64(1); len(out) < n; v++ {
		if shardFor(v) == shard {
			out = append(out, v)
		}
	}
	return out
}

func errCode(reply bsoncore.Document) int32 {
	v, ok := bsonutil.Lookup(reply, "code")
	if !ok {
		return 0
	}
	c, _ := bsonutil.AsInt64(v)
	return int32(c)
}

func errMsg(reply bsoncore.Document) string {
	v, _ := bsonutil.Lookup(reply, "errmsg")
	s, _ := v.StringValueOK()
	return s
}
