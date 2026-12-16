// Package e2e contains end-to-end tests: a real MongoDB driver talks to an
// in-process shim that routes to real shard replica sets (local mongod
// processes by default, or the shards listed in SHARDSHIM_TEST_SHARD_URIS).
package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/backend"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/server"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/shardkey"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const numShards = 3

var cluster *testutil.Cluster

func TestMain(m *testing.M) {
	var err error
	cluster, err = testutil.Start(numShards)
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		os.Exit(1)
	}
	code := m.Run()
	cluster.Stop()
	os.Exit(code)
}

// env is a shim in front of the test cluster plus clients for the shim and
// for each shard directly.
type env struct {
	t      *testing.T
	db     string
	addr   string
	client *mongo.Client   // through the shim
	direct []*mongo.Client // straight to each shard
	shards []*backend.Shard
	srv    *server.Server
}

// Collections used by the tests, relative to env.db.
const (
	usersColl = "users" // sharded on userId
	byIDColl  = "byid"  // sharded on _id
	plainColl = "plain" // unsharded
)

func newEnv(t *testing.T, opts ...func(*router.Options)) *env {
	t.Helper()
	ctx := context.Background()
	b := make([]byte, 6)
	rand.Read(b)
	e := &env{t: t, db: "e2e_" + hex.EncodeToString(b)}
	for i, uri := range cluster.URIs {
		s, err := backend.Connect(ctx, backend.Config{Name: fmt.Sprintf("cluster%d", i+1), URI: uri,
			Username: cluster.Username, Password: cluster.Password, AppName: "e2e"})
		if err != nil {
			t.Fatal(err)
		}
		e.shards = append(e.shards, s)
		dc, err := mongo.Connect(cluster.ClientOptions(uri))
		if err != nil {
			t.Fatal(err)
		}
		e.direct = append(e.direct, dc)
	}
	backends := make([]router.Backend, len(e.shards))
	for i, s := range e.shards {
		backends[i] = s
	}
	ro := router.Options{
		ShardKeys: map[string]string{e.db + "." + usersColl: "userId", e.db + "." + byIDColl: "_id"},
		Timeout:   30 * time.Second,
	}
	for _, o := range opts {
		o(&ro)
	}
	e.srv = server.New(router.New(backends, ro), testLogger(t), 1000)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e.addr = ln.Addr().String()
	go e.srv.Serve(ln)
	e.client, err = mongo.Connect(options.Client().ApplyURI("mongodb://" + e.addr + "/"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.close)
	return e
}

func (e *env) close() {
	ctx := context.Background()
	e.client.Disconnect(ctx)
	e.srv.Shutdown(ctx)
	for i := range e.direct {
		e.direct[i].Database(e.db).Drop(ctx)
		e.direct[i].Disconnect(ctx)
		e.shards[i].Close(ctx)
	}
}

func (e *env) coll(name string) *mongo.Collection { return e.client.Database(e.db).Collection(name) }

func (e *env) directColl(shard int, name string) *mongo.Collection {
	return e.direct[shard].Database(e.db).Collection(name)
}

// shardOf returns the shard index that owns shard key value v.
func shardOf(t *testing.T, v any) int {
	t.Helper()
	typ, data, err := bson.MarshalValue(v)
	if err != nil {
		t.Fatal(err)
	}
	c, kerr := shardkey.Canonical(bsoncore.Value{Type: bsoncore.Type(typ), Data: data})
	if kerr != nil {
		t.Fatal(kerr)
	}
	return shardkey.ShardFor(c, numShards)
}

// keysOn returns n distinct int64 shard key values owned by shard.
func keysOn(t *testing.T, shard, n int) []int64 {
	var out []int64
	for v := int64(1); len(out) < n; v++ {
		if shardOf(t, v) == shard {
			out = append(out, v)
		}
	}
	return out
}

// countOn returns the number of documents matching filter directly on shard.
func (e *env) countOn(shard int, coll string, filter any) int64 {
	e.t.Helper()
	n, err := e.directColl(shard, coll).CountDocuments(context.Background(), filter)
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}
