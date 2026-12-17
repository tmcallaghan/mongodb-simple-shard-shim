package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/config"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var cluster *testutil.Cluster

func TestMain(m *testing.M) {
	var err error
	if cluster, err = testutil.Start(2); err != nil {
		fmt.Fprintln(os.Stderr, "main tests:", err)
		os.Exit(1)
	}
	if !cluster.External {
		os.Unsetenv(config.EnvUsername)
		os.Unsetenv(config.EnvPassword)
	}
	code := m.Run()
	cluster.Stop()
	os.Exit(code)
}

// syncBuffer is a goroutine-safe bytes.Buffer.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func writeConfig(t *testing.T, cfg map[string]any) string {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "shardshim.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func baseConfig(uris ...string) map[string]any {
	endpoints := make([]map[string]string, len(uris))
	for i, uri := range uris {
		endpoints[i] = map[string]string{"shardName": fmt.Sprintf("shard%d", i+1), "shardUri": uri}
	}
	return map[string]any{
		"clusterEndpoints":    endpoints,
		"minConnections":      0,
		"maxConnections":      20,
		"sharded-collections": []map[string]string{{"collectionNamespace": "maintest.users", "shardKey": "userId"}},
		"listen":              "127.0.0.1:0",
		"connectTimeout":      "10s",
		"logLevel":            "debug",
	}
}

// resetMarkers removes the topology markers so tests can choose the topology.
func resetMarkers(t *testing.T) {
	t.Helper()
	if cluster.External {
		t.Skip("rewrites topology markers; local clusters only")
	}
	for _, uri := range cluster.URIs {
		c, err := mongo.Connect(cluster.ClientOptions(uri))
		if err != nil {
			t.Fatal(err)
		}
		c.Database(router.ReservedDatabase).Drop(context.Background())
		c.Database("maintest").Drop(context.Background())
		c.Disconnect(context.Background())
	}
}

func TestVersion(t *testing.T) {
	var out bytes.Buffer
	if code := run(context.Background(), []string{"-version"}, &out, &out); code != 0 || out.String() != "shardshim dev\n" {
		t.Fatalf("code %d output %q", code, out.String())
	}
}

func TestBadFlag(t *testing.T) {
	var out bytes.Buffer
	if code := run(context.Background(), []string{"-nope"}, &out, &out); code != 2 {
		t.Fatalf("code %d", code)
	}
}

func TestInvalidConfig(t *testing.T) {
	var out bytes.Buffer
	path := filepath.Join(t.TempDir(), "missing.json")
	if code := run(context.Background(), []string{"-config", path}, &out, &out); code != 1 || !strings.Contains(out.String(), "invalid configuration") {
		t.Fatalf("code %d output %q", code, out.String())
	}
}

func TestUnreachableCluster(t *testing.T) {
	cfg := baseConfig(fmt.Sprintf("mongodb://127.0.0.1:%d/?serverSelectionTimeoutMS=200&maxPoolSize=3", testutil.FreePort()))
	cfg["connectTimeout"] = "500ms"
	var out syncBuffer
	if code := run(context.Background(), []string{"-config", writeConfig(t, cfg)}, &out, &out); code != 1 ||
		!strings.Contains(out.String(), "shard1: cannot reach primary") ||
		!strings.Contains(out.String(), "shard shard1: ignoring maxPoolSize=3 in shardUri") {
		t.Fatalf("code %d output %q", code, out.String())
	}
}

func TestTopologyMismatch(t *testing.T) {
	resetMarkers(t)
	var out syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	listening = func(net.Addr) { cancel() }
	t.Cleanup(func() { listening = func(net.Addr) {} })
	if code := run(ctx, []string{"-config", writeConfig(t, baseConfig(cluster.URIs...))}, &out, &out); code != 0 {
		t.Fatalf("first start: code %d output %s", code, out.String())
	}
	reversed := []string{cluster.URIs[1], cluster.URIs[0]}
	if code := run(context.Background(), []string{"-config", writeConfig(t, baseConfig(reversed...))}, &out, &out); code != 1 ||
		!strings.Contains(out.String(), "must never be reordered") {
		t.Fatalf("reordered start: code %d output %s", code, out.String())
	}
}

func TestListenError(t *testing.T) {
	resetMarkers(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	cfg := baseConfig(cluster.URIs...)
	cfg["listen"] = ln.Addr().String()
	var out syncBuffer
	if code := run(context.Background(), []string{"-config", writeConfig(t, cfg)}, &out, &out); code != 1 ||
		!strings.Contains(out.String(), "address already in use") {
		t.Fatalf("code %d output %s", code, out.String())
	}
}

func TestServeAndShutdown(t *testing.T) {
	resetMarkers(t)
	cfg := baseConfig(cluster.URIs...)
	cfg["verifyTopology"] = false
	cfg["logFormat"] = "json"
	cfg["shutdownTimeout"] = "200ms"
	addrs := make(chan net.Addr, 1)
	listening = func(a net.Addr) { addrs <- a }
	t.Cleanup(func() { listening = func(net.Addr) {} })
	ctx, cancel := context.WithCancel(context.Background())
	var out syncBuffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"-config", writeConfig(t, cfg)}, &out, &out) }()
	var addr net.Addr
	select {
	case addr = <-addrs:
	case code := <-done:
		t.Fatalf("exited early with %d: %s", code, out.String())
	}

	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + addr.String() + "/?retryReads=false&serverSelectionTimeoutMS=1000"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background())
	users := client.Database("maintest").Collection("users")
	if _, err := users.InsertOne(context.Background(), bson.D{{Key: "userId", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	if n := users.FindOne(context.Background(), bson.D{{Key: "userId", Value: 1}}).Err(); n != nil {
		t.Fatal(n)
	}

	// A slow request on an unsharded collection is still running when the
	// shutdown timeout expires.
	plain := client.Database("maintest").Collection("plain")
	if _, err := plain.InsertOne(context.Background(), bson.D{{Key: "a", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	slow := make(chan error, 1)
	go func() {
		slow <- plain.FindOne(context.Background(), bson.D{{Key: "$where", Value: "sleep(3000) || true"}}).Err()
	}()
	time.Sleep(300 * time.Millisecond)
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("code %d: %s", code, out.String())
	}
	if err := <-slow; err == nil {
		t.Fatal("slow request unexpectedly succeeded after forced shutdown")
	}
	log := out.String()
	for _, want := range []string{`"msg":"shardshim listening"`, "topology verification is disabled", "did not finish before the shutdown timeout"} {
		if !strings.Contains(log, want) {
			t.Errorf("log missing %q:\n%s", want, log)
		}
	}
}

func TestMainFunction(t *testing.T) {
	var code = -1
	exit = func(c int) { code = c }
	t.Cleanup(func() { exit = os.Exit })
	args := os.Args
	os.Args = []string{"shardshim", "-version"}
	t.Cleanup(func() { os.Args = args })
	stdout := os.Stdout
	os.Stdout, _ = os.Open(os.DevNull)
	t.Cleanup(func() { os.Stdout = stdout })
	main()
	if code != 0 {
		t.Fatalf("exit code %d", code)
	}
}
