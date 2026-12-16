package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/backend"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/server"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"log/slog"
)

var (
	cluster  *testutil.Cluster
	shimAddr string
)

// TestMain starts two local shards and an in-process shim in front of them
// with shimbench.users sharded on userId.
func TestMain(m *testing.M) {
	var err error
	if cluster, err = testutil.Start(2); err != nil {
		fmt.Fprintln(os.Stderr, "shimbench tests:", err)
		os.Exit(1)
	}
	var backends []router.Backend
	var shards []*backend.Shard
	for i, uri := range cluster.URIs {
		s, err := backend.Connect(context.Background(), backend.Config{Name: fmt.Sprint(i), URI: uri,
			Username: cluster.Username, Password: cluster.Password})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		shards = append(shards, s)
		backends = append(backends, s)
	}
	rt := router.New(backends, router.Options{ShardKeys: map[string]string{"shimbench.users": "userId"}})
	srv := server.New(rt, slog.New(slog.DiscardHandler), 1000)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	shimAddr = "mongodb://" + ln.Addr().String()
	go srv.Serve(ln)
	code := m.Run()
	srv.Shutdown(context.Background())
	for _, s := range shards {
		s.Close(context.Background())
	}
	cluster.Stop()
	os.Exit(code)
}

func TestInsertThenFind(t *testing.T) {
	var out bytes.Buffer
	args := []string{"-uri", shimAddr, "-op", "insert", "-workers", "4", "-batch", "10", "-docsize", "200",
		"-duration", "500ms", "-json", "-label", "t", "-drop", strings.Join(cluster.URIs, ","), "-index"}
	if code := run(context.Background(), args, &out, &out); code != 0 {
		t.Fatalf("insert: code %d: %s", code, out.String())
	}
	var res Result
	if err := json.Unmarshal(out.Bytes(), &res); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	if res.Ops == 0 || res.Docs != res.Ops*10 || res.Errors != 0 || res.OpsPerSec <= 0 || res.P99ms < res.P50ms ||
		res.MaxMs < res.P99ms || res.Config.Label != "t" || res.NextKey < res.Docs {
		t.Fatalf("insert result %+v", res)
	}

	// -index created the shard key index on every cluster.
	for _, uri := range cluster.URIs {
		c, err := mongo.Connect(cluster.ClientOptions(uri))
		if err != nil {
			t.Fatal(err)
		}
		specs, err := c.Database("shimbench").Collection("users").Indexes().ListSpecifications(context.Background())
		c.Disconnect(context.Background())
		if err != nil || len(specs) != 2 || specs[1].Name != "userId_1" {
			t.Fatalf("indexes on %s: %v %v", uri, specs, err)
		}
	}

	out.Reset()
	args = []string{"-uri", shimAddr, "-op", "find", "-workers", "4", "-duration", "300ms",
		"-keyspace", fmt.Sprint(res.Docs * 2)} // half the keys miss: ErrNoDocuments is not an error
	if code := run(context.Background(), args, &out, &out); code != 0 {
		t.Fatalf("find: code %d: %s", code, out.String())
	}
	if !strings.Contains(out.String(), "op=find") || !strings.Contains(out.String(), "errors=0") || strings.Contains(out.String(), "first error") {
		t.Fatalf("find output %s", out.String())
	}
}

func TestErrorsAreCounted(t *testing.T) {
	var out bytes.Buffer
	// The shard key is userId; querying another field is rejected by the shim.
	args := []string{"-uri", shimAddr, "-op", "find", "-key", "other", "-workers", "2", "-duration", "200ms"}
	if code := run(context.Background(), args, &out, &out); code != 0 {
		t.Fatalf("code %d: %s", code, out.String())
	}
	if !strings.Contains(out.String(), "first error:") || !strings.Contains(out.String(), "ops=0") {
		t.Fatalf("output %s", out.String())
	}
}

func TestDirectWithAuthFlag(t *testing.T) {
	if !cluster.External {
		t.Setenv("MONGO_3S_USERNAME", "")
		t.Setenv("MONGO_3S_PASSWORD", "")
	}
	res, err := Run(context.Background(), Config{URI: cluster.URIs[0], Auth: cluster.External, Op: "insert", DB: "shimbench_direct",
		Coll: "c", Key: "k", Workers: 1, Duration: 100 * time.Millisecond, Batch: 1, KeySpace: 1, Drop: cluster.URIs[:1]})
	if err != nil || res.Ops == 0 {
		t.Fatalf("%+v %v", res, err)
	}
	res, err = Run(context.Background(), Config{URI: cluster.URIs[0], Auth: true, Op: "find", DB: "shimbench_direct",
		Coll: "c", Key: "k", Workers: 1, Duration: 100 * time.Millisecond, Batch: 1, KeySpace: 1})
	if err != nil || (cluster.External && res.Errors != 0) {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestRunErrors(t *testing.T) {
	cases := map[string][]string{
		"unknown op":   {"-op", "update"},
		"bad workers":  {"-workers", "0"},
		"bad uri":      {"-uri", "mongodb://", "-duration", "10ms"},
		"bad drop uri": {"-drop", "mongodb://"},
	}
	for name, args := range cases {
		var out bytes.Buffer
		if code := run(context.Background(), args, &out, &out); code != 1 || !strings.Contains(out.String(), "shimbench:") {
			t.Errorf("%s: code %d output %q", name, code, out.String())
		}
	}
	var out bytes.Buffer
	if code := run(context.Background(), []string{"-nope"}, &out, &out); code != 2 {
		t.Errorf("bad flag: code %d", code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Run(ctx, Config{Op: "insert", Workers: 1, Batch: 1, KeySpace: 1, Duration: time.Second, DB: "x", Drop: cluster.URIs[:1]}); err == nil ||
		!strings.Contains(err.Error(), "preparing x") {
		t.Errorf("drop with cancelled context: %v", err)
	}
}

func TestMainFunction(t *testing.T) {
	code := -1
	exit = func(c int) { code = c }
	t.Cleanup(func() { exit = os.Exit })
	args := os.Args
	os.Args = []string{"shimbench", "-op", "nope"}
	t.Cleanup(func() { os.Args = args })
	stderr := os.Stderr
	os.Stderr, _ = os.Open(os.DevNull)
	t.Cleanup(func() { os.Stderr = stderr })
	main()
	if code != 1 {
		t.Fatalf("exit code %d", code)
	}
}
