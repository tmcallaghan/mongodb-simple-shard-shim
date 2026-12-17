package backend

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

var cluster *testutil.Cluster

func TestMain(m *testing.M) {
	var err error
	if cluster, err = testutil.Start(2); err != nil {
		fmt.Fprintln(os.Stderr, "backend tests:", err)
		os.Exit(1)
	}
	code := m.Run()
	cluster.Stop()
	os.Exit(code)
}

func connect(t *testing.T, i int) *Shard {
	t.Helper()
	s, err := Connect(context.Background(), Config{Name: fmt.Sprintf("s%d", i), URI: cluster.URIs[i],
		Username: cluster.Username, Password: cluster.Password, AppName: "backend-test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(context.Background()) })
	return s
}

func testDB(t *testing.T, s *Shard) string {
	b := make([]byte, 6)
	rand.Read(b)
	db := "bt_" + hex.EncodeToString(b)
	t.Cleanup(func() { s.client.Database(db).Drop(context.Background()) })
	return db
}

func raw(d bson.D) bsoncore.Document {
	b, err := bson.Marshal(d)
	if err != nil {
		panic(err)
	}
	return b
}

func TestConnectErrors(t *testing.T) {
	if _, err := Connect(context.Background(), Config{Name: "bad", URI: "mongodb://"}); err == nil || !strings.Contains(err.Error(), "shard bad") {
		t.Fatalf("invalid uri: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	uri := fmt.Sprintf("mongodb://127.0.0.1:%d/?serverSelectionTimeoutMS=200", testutil.FreePort())
	if _, err := Connect(ctx, Config{Name: "down", URI: uri}); err == nil || !strings.Contains(err.Error(), "cannot reach primary") {
		t.Fatalf("unreachable: %v", err)
	}
}

// TestConnectPoolSizeOverridesURI checks that MinPoolSize and MaxPoolSize
// replace the pool options of the connection string: the driver rejects
// minPoolSize > maxPoolSize, so this URI only works once overridden.
func TestConnectPoolSizeOverridesURI(t *testing.T) {
	uri := cluster.URIs[0]
	if strings.Contains(uri, "?") {
		uri += "&"
	} else {
		uri += "/?"
	}
	uri += "minPoolSize=50&maxPoolSize=1"
	cfg := Config{Name: "pool", URI: uri, Username: cluster.Username, Password: cluster.Password}
	if _, err := Connect(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "minPoolSize") {
		t.Fatalf("without override: %v", err)
	}
	cfg.MinPoolSize, cfg.MaxPoolSize = 1, 5
	s, err := Connect(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.Close(context.Background())
}

func TestConnectCredentials(t *testing.T) {
	if cluster.External {
		t.Skip("creates users; local clusters only")
	}
	ctx := context.Background()
	s := connect(t, 0)
	user := "u" + strings.ReplaceAll(t.Name(), "/", "_")
	s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "dropUser", Value: user}})
	if err := s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "createUser", Value: user},
		{Key: "pwd", Value: "p@ss/word"}, {Key: "roles", Value: bson.A{"root"}}}).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "dropUser", Value: user}}) })

	ok, err := Connect(ctx, Config{Name: "auth", URI: cluster.URIs[0], Username: user, Password: "p@ss/word"})
	if err != nil {
		t.Fatalf("valid credentials: %v", err)
	}
	ok.Close(ctx)
	// Credentials from the config override those in the URI, keeping other
	// auth options such as authSource.
	uri := strings.Replace(cluster.URIs[0], "mongodb://", "mongodb://nobody:nothing@", 1) + "&authSource=admin"
	ok, err = Connect(ctx, Config{Name: "auth", URI: uri, Username: user, Password: "p@ss/word"})
	if err != nil {
		t.Fatalf("override: %v", err)
	}
	ok.Close(ctx)
	if _, err := Connect(ctx, Config{Name: "auth", URI: cluster.URIs[0], Username: user, Password: "wrong"}); err == nil {
		t.Fatal("wrong password accepted")
	}
}

func TestRunCommand(t *testing.T) {
	s := connect(t, 0)
	if s.Name() != "s0" {
		t.Fatal(s.Name())
	}
	db := testDB(t, s)
	ctx := context.Background()
	reply, err := s.RunCommand(ctx, db, raw(bson.D{{Key: "insert", Value: "c"}, {Key: "documents", Value: bson.A{
		bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "_id", Value: 2}},
	}}, {Key: "ordered", Value: false}}), readpref.Primary())
	if err != nil {
		t.Fatal(err)
	}
	n, _ := bsonutil.AsInt64(reply.Lookup("n"))
	we := bsonutil.Values(reply.Lookup("writeErrors").Array())
	if n != 2 || len(we) != 1 || we[0].Document().Lookup("index").Int32() != 1 || we[0].Document().Lookup("code").Int32() != 11000 {
		t.Fatalf("write errors not relayed: %v", reply)
	}
	reply, err = s.RunCommand(ctx, db, raw(bson.D{{Key: "noSuchCommand", Value: 1}}), readpref.Primary())
	if err != nil || bsonutil.IsOK(reply) || reply.Lookup("code").Int32() != 59 {
		t.Fatalf("command error not relayed: %v %v", reply, err)
	}
}

func TestRunCommandTransportErrors(t *testing.T) {
	s := connect(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.RunCommand(ctx, "admin", raw(bson.D{{Key: "ping", Value: 1}}), readpref.Primary())
	var me *mongoerr.Error
	if !errors.As(err, &me) {
		t.Fatalf("err = %v", err)
	}
	// A cancelled context is not a timeout.
	if me.Code != mongoerr.CodeHostUnreachable {
		t.Fatalf("cancelled: %v", me)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	time.Sleep(time.Millisecond)
	_, err = s.RunCommand(ctx, "admin", raw(bson.D{{Key: "ping", Value: 1}}), readpref.Primary())
	if !errors.As(err, &me) || me.Code != mongoerr.CodeNetworkTimeout || !strings.HasPrefix(me.Message, "timed out") {
		t.Fatalf("timeout: %v", err)
	}
}

func TestFind(t *testing.T) {
	s := connect(t, 0)
	db := testDB(t, s)
	ctx := context.Background()
	docs := bson.A{}
	for i := range 150 {
		docs = append(docs, bson.D{{Key: "_id", Value: i}, {Key: "g", Value: i % 2}})
	}
	if reply, err := s.RunCommand(ctx, db, raw(bson.D{{Key: "insert", Value: "c"}, {Key: "documents", Value: docs}}), readpref.Primary()); err != nil || !bsonutil.IsOK(reply) {
		t.Fatal(reply, err)
	}
	ns := db + ".c"
	reply, err := s.Find(ctx, db, ns, raw(bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$lt", Value: 3}}}}}, {Key: "sort", Value: bson.D{{Key: "_id", Value: 1}}}}), readpref.Primary())
	if err != nil {
		t.Fatal(err)
	}
	batch := bsonutil.Values(reply.Lookup("cursor", "firstBatch").Array())
	if len(batch) != 3 || batch[2].Document().Lookup("_id").Int32() != 2 || reply.Lookup("cursor", "id").Int64() != 0 ||
		reply.Lookup("cursor", "ns").StringValue() != ns || !bsonutil.IsOK(reply) {
		t.Fatalf("reply %v", reply)
	}
	// A large batchSize returns everything at once.
	reply, err = s.Find(ctx, db, ns, raw(bson.D{{Key: "find", Value: "c"}, {Key: "batchSize", Value: 1000}}), readpref.SecondaryPreferred())
	if err != nil || len(bsonutil.Values(reply.Lookup("cursor", "firstBatch").Array())) != 150 {
		t.Fatalf("batchSize: %v %v", reply, err)
	}
	// The default first batch (101 documents) leaves a cursor open: it must
	// be reported and killed.
	before := openCursors(t, s)
	if _, err := s.Find(ctx, db, ns, raw(bson.D{{Key: "find", Value: "c"}}), readpref.Primary()); !errors.Is(err, router.ErrCursorNotExhausted) {
		t.Fatalf("err = %v", err)
	}
	if after := openCursors(t, s); after != before {
		t.Fatalf("backend cursor leaked: %d open before, %d after", before, after)
	}
	// A first batch that is exactly full is complete when nothing follows.
	for _, cmd := range []bson.D{
		{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$lt", Value: 101}}}}}},
		{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "g", Value: 1}}}, {Key: "batchSize", Value: 75}},
	} {
		reply, err := s.Find(ctx, db, ns, raw(cmd), readpref.Primary())
		if err != nil {
			t.Fatalf("%v: %v", cmd, err)
		}
		if n := len(bsonutil.Values(reply.Lookup("cursor", "firstBatch").Array())); n != 101 && n != 75 {
			t.Fatalf("%v: %d documents", cmd, n)
		}
	}
	if after := openCursors(t, s); after != before {
		t.Fatalf("backend cursor leaked after full first batch: %d open before, %d after", before, after)
	}
	// Server errors are relayed as replies.
	reply, err = s.Find(ctx, db, ns, raw(bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$bogus", Value: 1}}}}}}), readpref.Primary())
	if err != nil || bsonutil.IsOK(reply) || reply.Lookup("code").Int32() != 2 {
		t.Fatalf("server error: %v %v", reply, err)
	}
}

func openCursors(t *testing.T, s *Shard) int64 {
	t.Helper()
	if cluster.External {
		return 0 // serverStatus cursor metrics are not portable.
	}
	var st struct {
		Metrics struct {
			Cursor struct {
				Open struct {
					Total int64 `bson:"total"`
				} `bson:"open"`
			} `bson:"cursor"`
		} `bson:"metrics"`
	}
	if err := s.client.Database("admin").RunCommand(context.Background(), bson.D{{Key: "serverStatus", Value: 1}}).Decode(&st); err != nil {
		t.Fatal(err)
	}
	return st.Metrics.Cursor.Open.Total
}

func TestFindTransportError(t *testing.T) {
	s := connect(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.Find(ctx, "x", "x.c", raw(bson.D{{Key: "find", Value: "c"}}), readpref.Primary())
	var me *mongoerr.Error
	if !errors.As(err, &me) || me.Code != mongoerr.CodeHostUnreachable {
		t.Fatalf("err = %v", err)
	}
}

func dropMarkers(t *testing.T, shards ...*Shard) {
	for _, s := range shards {
		if err := s.client.Database(router.ReservedDatabase).Drop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestVerifyTopology(t *testing.T) {
	if cluster.External {
		t.Skip("rewrites topology markers; local clusters only")
	}
	a, b := connect(t, 0), connect(t, 1)
	b.name = "s1"
	dropMarkers(t, a, b)
	t.Cleanup(func() { dropMarkers(t, a, b) })
	ctx := context.Background()
	db := testDB(t, a)
	keys := map[string]string{db + ".users": "userId"}
	if err := VerifyTopology(ctx, []*Shard{a, b}, keys); err != nil {
		t.Fatalf("first start: %v", err)
	}
	if err := VerifyTopology(ctx, []*Shard{a, b}, keys); err != nil {
		t.Fatalf("restart: %v", err)
	}
	for _, s := range []*Shard{a, b} {
		var m Marker
		if err := s.markers().FindOne(ctx, bson.D{}).Decode(&m); err != nil || m.ShardCount != 2 || m.CreatedAt.IsZero() ||
			len(m.ShardedCollections) != 1 || m.ShardedCollections[0] != (ShardedCollection{db + ".users", "userId"}) {
			t.Fatalf("marker on %s: %+v %v", s.name, m, err)
		}
	}
	err := VerifyTopology(ctx, []*Shard{b, a}, keys)
	if err == nil || !strings.Contains(err.Error(), "shard s1 is listed at position 1 of 2") ||
		!strings.Contains(err.Error(), `initialized as shard "s1" at position 2 of 2`) {
		t.Fatalf("reordered: %v", err)
	}
	if err := VerifyTopology(ctx, []*Shard{a}, keys); err == nil || !strings.Contains(err.Error(), "position 1 of 1") {
		t.Fatalf("shortened: %v", err)
	}
	if err := VerifyTopology(ctx, []*Shard{a, b}, map[string]string{}); err == nil || !strings.Contains(err.Error(), "no longer listed") {
		t.Fatalf("removed collection: %v", err)
	}
	if err := VerifyTopology(ctx, []*Shard{a, b}, map[string]string{db + ".users": "other"}); err == nil ||
		!strings.Contains(err.Error(), `was "userId"`) {
		t.Fatalf("changed key: %v", err)
	}
	// Adding a collection that already has data (here on the second shard) is refused...
	if _, err := b.client.Database(db).Collection("legacy").InsertOne(ctx, bson.D{{Key: "a", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.client.Database(db).Drop(ctx) })
	more := map[string]string{db + ".users": "userId", db + ".legacy": "a", db + ".fresh": "k"}
	if err := VerifyTopology(ctx, []*Shard{a, b}, more); err == nil || !strings.Contains(err.Error(), "shard s1 already holds documents") {
		t.Fatalf("existing collection: %v", err)
	}
	// ...while adding an empty one is recorded.
	delete(more, db+".legacy")
	if err := VerifyTopology(ctx, []*Shard{a, b}, more); err != nil {
		t.Fatalf("new empty collection: %v", err)
	}
	var m Marker
	if err := b.markers().FindOne(ctx, bson.D{}).Decode(&m); err != nil || len(m.ShardedCollections) != 2 ||
		m.ShardedCollections[0].Namespace != db+".fresh" {
		t.Fatalf("marker not updated: %+v %v", m, err)
	}
}

func TestVerifyTopologyError(t *testing.T) {
	s := connect(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := VerifyTopology(ctx, []*Shard{s}, nil); err == nil || !strings.Contains(err.Error(), "reading topology marker") {
		t.Fatalf("err = %v", err)
	}
	if _, err := s.hasDocuments(ctx, "a.b"); err == nil {
		t.Fatal("hasDocuments with cancelled context succeeded")
	}
}

// fakeStore is a markerStore with scripted failures.
type fakeStore struct {
	marker   Marker
	hasErr   error
	setErr   error
	setCalls int
}

func (f *fakeStore) Name() string { return "fake" }
func (f *fakeStore) upsertMarker(context.Context, int, int) (Marker, error) {
	return f.marker, nil
}
func (f *fakeStore) hasDocuments(context.Context, string) (bool, error) { return false, f.hasErr }
func (f *fakeStore) setCollections(context.Context, []ShardedCollection) error {
	f.setCalls++
	return f.setErr
}

func TestVerifyStoreErrors(t *testing.T) {
	ctx := context.Background()
	keys := map[string]string{"a.b": "k"}
	f := &fakeStore{marker: Marker{ShardCount: 1}, hasErr: errors.New("boom")}
	if err := verify(ctx, []markerStore{f}, keys); err == nil || !strings.Contains(err.Error(), "checking a.b: boom") {
		t.Fatalf("hasDocuments error: %v", err)
	}
	f = &fakeStore{marker: Marker{ShardCount: 1}, setErr: errors.New("boom")}
	if err := verify(ctx, []markerStore{f}, keys); err == nil || !strings.Contains(err.Error(), "updating topology marker: boom") {
		t.Fatalf("setCollections error: %v", err)
	}
	// Up-to-date markers are not rewritten.
	f = &fakeStore{marker: Marker{ShardCount: 1, ShardedCollections: []ShardedCollection{{"a.b", "k"}}}}
	if err := verify(ctx, []markerStore{f}, keys); err != nil || f.setCalls != 0 {
		t.Fatalf("up to date: %v, %d writes", err, f.setCalls)
	}
}
