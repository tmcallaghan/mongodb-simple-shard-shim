package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/backend"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/server"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/testutil"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

var (
	cluster   *testutil.Cluster
	reference *testutil.Reference
	// shimURI routes the test collections (shardKeys) to the clusters in
	// order; misorderedURI routes them to the clusters in reverse order,
	// and unshardedURI shards nothing.
	shimURI, misorderedURI, unshardedURI string
)

const testDB = "shimverify"

// shardKeys are the collections the test shims shard, with their keys.
var shardKeys = map[string]string{"users": "userId", "byid": "_id", "faults": "userId", "tamper": "userId", "misc": "userId"}

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	var err error
	if cluster, err = testutil.Start(3); err != nil {
		fmt.Fprintln(os.Stderr, "shimverify tests:", err)
		return 1
	}
	defer cluster.Stop()
	if reference, err = testutil.StartReference(); err != nil {
		fmt.Fprintln(os.Stderr, "shimverify tests:", err)
		return 1
	}
	defer reference.Stop()
	var shards []router.Backend
	for i, uri := range cluster.URIs {
		s, err := backend.Connect(context.Background(), backend.Config{Name: fmt.Sprintf("cluster%d", i+1), URI: uri,
			Username: cluster.Username, Password: cluster.Password})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		defer s.Close(context.Background())
		shards = append(shards, s)
	}
	keys := map[string]string{}
	for coll, key := range shardKeys {
		keys[testDB+"."+coll] = key
	}
	reversed := slices.Clone(shards)
	slices.Reverse(reversed)
	shimURI = startShim(router.New(shards, router.Options{ShardKeys: keys, Timeout: time.Minute}))
	misorderedURI = startShim(router.New(reversed, router.Options{ShardKeys: keys, Timeout: time.Minute}))
	unshardedURI = startShim(router.New(shards, router.Options{Timeout: time.Minute}))
	return m.Run()
}

func startShim(rt *router.Router) string {
	srv := server.New(rt, slog.New(slog.DiscardHandler), 10000)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	go srv.Serve(ln)
	return "mongodb://" + ln.Addr().String() + "/"
}

func mustMix(t *testing.T, s string) [numKinds]int {
	t.Helper()
	mix, err := parseMix(s)
	if err != nil {
		t.Fatal(err)
	}
	return mix
}

// config returns a small lockstep run on coll.
func config(t *testing.T, coll string) Config {
	return Config{ShimURI: shimURI, ReferenceURI: reference.URI, ClusterURIs: cluster.URIs,
		Username: cluster.Username, Password: secret(cluster.Password), DB: testDB, Coll: coll, Key: shardKeys[coll],
		Mode: modeLockstep, Workers: 8, Keys: 400, Preload: 0.5, Ops: 3001, Batch: 5, DocSize: 100, Hot: 4,
		Seed: 1, Mix: mustMix(t, defaultMix), Timeout: time.Minute, MaxFailures: 20}
}

func mustRun(t *testing.T, c Config) *Result {
	t.Helper()
	res, err := Run(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func mustPass(t *testing.T, c Config) *Result {
	t.Helper()
	res := mustRun(t, c)
	if !res.Passed || res.FailureCount != 0 || res.Verified == nil {
		t.Fatalf("run did not pass: %d failures: %v", res.FailureCount, res.Failures)
	}
	v := res.Verified
	var sum int64
	for _, n := range v.Clusters {
		sum += n
	}
	if v.Expected == 0 || sum != v.Expected || (v.Reference != nil && *v.Reference != v.Expected) {
		t.Fatalf("verified %+v", v)
	}
	return res
}

// mustFail runs c and checks that every failure message contains one of
// want, and that each of want occurs.
func mustFail(t *testing.T, c Config, want ...string) *Result {
	t.Helper()
	res := mustRun(t, c)
	if res.Passed || res.FailureCount == 0 {
		t.Fatalf("run passed, want failures %q", want)
	}
	all := fmt.Sprint(res.Failures)
	for _, w := range want {
		if !strings.Contains(all, w) {
			t.Errorf("no failure contains %q; failures:\n%s", w, all)
		}
	}
	return res
}

// ---------------------------------------------------------------------------
// Correct shims pass

func TestLockstep(t *testing.T) {
	res := mustPass(t, config(t, "users"))
	for _, name := range kindNames {
		if res.OpCounts[name] == 0 {
			t.Errorf("no %s operations ran: %v", name, res.OpCounts)
		}
	}
	var ops int64
	for _, n := range res.OpCounts {
		ops += n
	}
	if ops != 3001 || res.Mode != modeLockstep || res.Interrupted || len(res.Phases) != 2 || res.Phases[1].Commands != 3001 ||
		len(res.Phases[1].Latency) != 2 || res.Phases[1].Latency[0].Target != "shim" || res.Phases[1].Latency[1].P50ms <= 0 {
		t.Fatalf("result %+v", res)
	}
}

// TestSequential runs on a collection sharded on _id, for a duration.
func TestSequential(t *testing.T) {
	c := config(t, "byid")
	c.Mode, c.Ops, c.Duration, c.Workers, c.DocSize = modeSequential, 0, 300*time.Millisecond, 16, 0
	res := mustPass(t, c)
	var names []string
	for _, p := range res.Phases {
		names = append(names, p.Name)
	}
	if !slices.Equal(names, []string{"shim load", "shim run", "reference load", "reference run"}) ||
		res.Phases[1].Commands == 0 || res.Phases[1].Commands != res.Phases[3].Commands ||
		res.Phases[0].Commands != res.Phases[2].Commands || len(res.Phases[3].Latency) != 1 {
		t.Fatalf("phases %+v", res.Phases)
	}
}

func TestShimOnly(t *testing.T) {
	c := config(t, "users")
	c.ReferenceURI, c.Preload, c.Batch = "", 1, 50
	res := mustPass(t, c)
	if res.Mode != "shim-only" || res.Verified.Reference != nil {
		t.Fatalf("result %+v", res)
	}
}

// TestInterrupted cancels the context before the run: nothing beyond the
// load runs, and the outcome is verified.
func TestInterrupted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := config(t, "users")
	c.Ops, c.Duration = 0, time.Minute
	res, err := Run(ctx, c)
	if err != nil || !res.Passed || !res.Interrupted || res.Phases[1].Commands != 0 || res.Verified.Expected == 0 {
		t.Fatalf("%+v %v", res, err)
	}
}

// TestFewKeys gives each worker a single key, so that ordered batches
// target clusters that own none of a worker's keys.
func TestFewKeys(t *testing.T) {
	c := config(t, "users")
	c.Workers, c.Keys, c.Batch, c.Hot, c.Preload = 4, 4, 1, 0, 0
	c.Mix = mustMix(t, "insertOrdered=2,delete=1,find=1")
	mustPass(t, c)
}

// ---------------------------------------------------------------------------
// Faults are detected

// faulty replaces the reply of the first command that match selects.
type faulty struct {
	runner
	match func(cmd bson.D) bool
	act   func(ctx context.Context, r runner, cmd bson.D) (bson.Raw, error)
	fired atomic.Bool
}

func (f *faulty) run(ctx context.Context, cmd bson.D) (bson.Raw, error) {
	if f.match(cmd) && f.fired.CompareAndSwap(false, true) {
		return f.act(ctx, f.runner, cmd)
	}
	return f.runner.run(ctx, cmd)
}

func onShim(match func(bson.D) bool, act func(context.Context, runner, bson.D) (bson.Raw, error)) func(*session, string, runner) runner {
	return func(_ *session, name string, r runner) runner {
		if name != "shim" {
			return r
		}
		return &faulty{runner: r, match: match, act: act}
	}
}

// isWorkload reports whether cmd is a workload command, not the probe.
func isWorkload(cmd bson.D) bool {
	return cmd[0].Key != "insert" || bson.Raw(mustMarshal(cmd[1].Value.(bson.A)[0])).Lookup("v").Type != 0
}

func named(name string) func(bson.D) bool {
	return func(cmd bson.D) bool { return cmd[0].Key == name && isWorkload(cmd) }
}

func mustMarshal(v any) []byte {
	b, err := bson.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func reply(d bson.D) bson.Raw { return mustMarshal(d) }

func fabricate(d bson.D) func(context.Context, runner, bson.D) (bson.Raw, error) {
	return func(context.Context, runner, bson.D) (bson.Raw, error) { return reply(d), nil }
}

// TestLostUpdate makes the shim acknowledge an update it never applies, with
// the reply the reference sends. Only the final verification can see it.
func TestLostUpdate(t *testing.T) {
	c := config(t, "faults")
	c.Preload, c.Mix, c.Hot = 1, mustMix(t, "update=1"), 0
	c.wrap = onShim(named("update"), fabricate(bson.D{{Key: "n", Value: int32(1)}, {Key: "nModified", Value: int32(1)}, {Key: "ok", Value: 1.0}}))
	res := mustFail(t, c, "[verify] cluster", "differs from the reference: cluster", "; reference: ")
	if res.Verified == nil {
		t.Fatal("not verified")
	}
}

func TestWrongAggregateResult(t *testing.T) {
	c := config(t, "faults")
	c.Preload, c.Mix = 1, mustMix(t, "aggregate=1")
	c.wrap = onShim(named("aggregate"), fabricate(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A{}},
		{Key: "id", Value: int64(0)}, {Key: "ns", Value: testDB + ".faults"}}}, {Key: "ok", Value: 1.0}}))
	res := mustFail(t, c, "aggregate on shim: the aggregate returned 0 documents, want 1")
	if res.FailureCount != 1 || res.Verified != nil {
		t.Fatalf("%+v", res)
	}
}

func TestWrongFindResult(t *testing.T) {
	c := config(t, "faults")
	c.Preload, c.Mix = 1, mustMix(t, "find=1")
	c.wrap = onShim(named("find"), fabricate(bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A{}},
		{Key: "id", Value: int64(0)}, {Key: "ns", Value: testDB + ".faults"}}}, {Key: "ok", Value: 1.0}}))
	res := mustFail(t, c, "find on shim: the find returned 0 documents, want 1")
	if res.FailureCount != 1 || res.Verified != nil {
		t.Fatalf("%+v", res)
	}
}

// TestRepliesDiffer adds a field to a reply that the model does not check;
// comparing with the reference finds it.
func TestRepliesDiffer(t *testing.T) {
	c := config(t, "faults")
	c.wrap = onShim(named("delete"), func(ctx context.Context, r runner, cmd bson.D) (bson.Raw, error) {
		raw, err := r.run(ctx, cmd)
		d := bson.D{{Key: "extra", Value: true}}
		elems, _ := raw.Elements()
		for _, e := range elems {
			d = append(d, bson.E{Key: e.Key(), Value: e.Value()})
		}
		return reply(d), err
	})
	mustFail(t, c, "delete on shim and reference: the replies differ", `"extra":true`)
}

// TestFailureStopsTheWorkload fails the first workload command and blocks
// all later ones until the workload is cancelled: exactly one failure is
// reported (the cancelled commands are not), and the sequential replay and
// the verification are skipped.
func TestFailureStopsTheWorkload(t *testing.T) {
	c := config(t, "faults")
	c.Mode = modeSequential
	c.wrap = func(_ *session, name string, r runner) runner {
		if name != "shim" {
			return r
		}
		return &failThenBlock{runner: r}
	}
	res := mustFail(t, c, "[shim load] worker", "on shim: command failed: injected")
	if res.FailureCount != 1 || res.Verified != nil || len(res.Phases) != 1 {
		t.Fatalf("%+v", res)
	}
}

type failThenBlock struct {
	runner
	n atomic.Int64
}

func (f *failThenBlock) run(ctx context.Context, cmd bson.D) (bson.Raw, error) {
	if !isWorkload(cmd) {
		return f.runner.run(ctx, cmd)
	}
	if f.n.Add(1) == 1 {
		return nil, errors.New("injected")
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestBadWriteReply(t *testing.T) {
	c := config(t, "faults")
	c.wrap = onShim(named("update"), fabricate(bson.D{{Key: "ok", Value: 0.0}}))
	mustFail(t, c, "on shim: ok is 0; n is missing, want 1")
}

// ---------------------------------------------------------------------------
// The final verification detects changes made behind the workload's back

// directColl returns the test collection coll on cluster i, or on the
// reference if i < 0.
func directColl(t *testing.T, i int, coll string) *mongo.Collection {
	o := reference.ClientOptions()
	if i >= 0 {
		o = cluster.ClientOptions(cluster.URIs[i])
	}
	client, err := mongo.Connect(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Disconnect(context.Background()) })
	return client.Database(testDB).Collection(coll)
}

// someDoc returns a workload document (not a hot one) stored on cluster i.
func someDoc(t *testing.T, i int, coll string) bson.D {
	var d bson.D
	err := directColl(t, i, coll).FindOne(context.Background(), bson.D{{Key: "k", Value: bson.D{{Key: "$lt", Value: 400}}}}).Decode(&d)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestTampering(t *testing.T) {
	bg := context.Background()
	cases := []struct {
		name   string
		tamper func(t *testing.T)
		want   []string
	}{
		{"resurrected document", nil, []string{"should not exist (it was deleted or never inserted)"}},
		{"stray document", func(t *testing.T) {
			directColl(t, 0, "tamper").InsertOne(bg, bson.D{{Key: "_id", Value: "stray"}})
		}, []string{"[verify] cluster 1: unexpected document, which the workload did not write"}},
		{"misplaced document", func(t *testing.T) {
			d := someDoc(t, 0, "tamper")
			directColl(t, 0, "tamper").DeleteOne(bg, bson.D{{Key: "_id", Value: d[0].Value}})
			directColl(t, 1, "tamper").InsertOne(bg, d)
		}, []string{"is on cluster 2 but belongs on cluster 1"}},
		{"document without shard key", func(t *testing.T) {
			d := someDoc(t, 0, "tamper")
			directColl(t, 0, "tamper").UpdateOne(bg, bson.D{{Key: "_id", Value: d[0].Value}},
				bson.D{{Key: "$unset", Value: bson.D{{Key: "userId", Value: 1}}}})
		}, []string{"belongs on no cluster", "differs from the reference: cluster 1: "}},
		{"duplicate on the clusters", func(t *testing.T) {
			directColl(t, 1, "tamper").InsertOne(bg, someDoc(t, 0, "tamper"))
		}, []string{"is stored more than once on the clusters"}},
		{"missing on the clusters", func(t *testing.T) {
			directColl(t, 2, "tamper").DeleteOne(bg, bson.D{{Key: "_id", Value: someDoc(t, 2, "tamper")[0].Value}})
		}, []string{"[verify] clusters: document k=", "is missing"}},
		{"missing on the reference", func(t *testing.T) {
			directColl(t, -1, "tamper").DeleteOne(bg, bson.D{{Key: "_id", Value: someDoc(t, -1, "tamper")[0].Value}})
		}, []string{"[verify] reference: document k="}},
		{"duplicate on the reference", func(t *testing.T) {
			d := someDoc(t, -1, "tamper")
			d[0].Value = "copy"
			directColl(t, -1, "tamper").InsertOne(bg, d)
		}, []string{"[verify] reference: document k=", "is stored more than once"}},
		{"field order", func(t *testing.T) {
			d := someDoc(t, -1, "tamper")
			slices.Reverse(d[1:])
			directColl(t, -1, "tamper").ReplaceOne(bg, bson.D{{Key: "_id", Value: d[0].Value}}, d)
		}, []string{"differs from the reference"}},
		{"hot counter", func(t *testing.T) {
			for i := range cluster.URIs {
				directColl(t, i, "tamper").UpdateOne(bg, bson.D{{Key: "k", Value: 400}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: 1}}}})
			}
		}, []string{"document k=400 is "}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := config(t, "tamper")
			c.Ops = 500
			c.beforeVerify = func(s *session, wl *workload) {
				if tc.tamper != nil {
					tc.tamper(t)
					return
				}
				// Store a document the model says was deleted or never inserted.
				for k := range c.Keys {
					if v, _ := wl.expect(k); v == 0 {
						directColl(t, s.ownerOfKey(k), "tamper").InsertOne(bg, s.doc(k, 1, 0))
						return
					}
				}
				t.Fatal("every key exists")
			}
			mustFail(t, c, tc.want...)
		})
	}
}

// TestDifferencesAreShownWhileThereIsRoom changes two documents with
// -max-failures 1: only the first is shown.
func TestDifferencesAreShownWhileThereIsRoom(t *testing.T) {
	c := config(t, "tamper")
	c.MaxFailures, c.Ops = 1, 500
	c.beforeVerify = func(*session, *workload) {
		directColl(t, -1, "tamper").UpdateMany(context.Background(), bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "f", Value: "x"}}}})
	}
	res := mustFail(t, c, "[verify] reference: document k=")
	if res.FailureCount < 10 || len(res.Failures) != 1 {
		t.Fatalf("%+v", res)
	}
}

func TestVerifyReadError(t *testing.T) {
	c := config(t, "tamper")
	c.beforeVerify = func(s *session, _ *workload) { s.ioCancel() }
	if _, err := Run(context.Background(), c); err == nil || !strings.Contains(err.Error(), "verification: reading shimverify.tamper") {
		t.Fatalf("got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Setup and preflight

func TestSetupErrors(t *testing.T) {
	unreachable := "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200"
	cases := []struct {
		name string
		edit func(c *Config)
		want string
	}{
		{"misordered clusters", func(c *Config) { c.ShimURI = misorderedURI }, "preflight: the shim placed probe documents"},
		{"a cluster not listed", func(c *Config) { c.ClusterURIs = cluster.URIs[:2] }, "preflight: the shim placed probe documents"},
		{"unsharded collection", func(c *Config) { c.ShimURI = unshardedURI }, "preflight: the shim placed probe documents"},
		{"other shard key", func(c *Config) { c.Coll, c.Key = "misc", "other" }, "preflight: inserting 24 probe documents into shimverify.misc through the shim:"},
		{"bad probe reply", func(c *Config) {
			c.wrap = onShim(func(bson.D) bool { return true }, fabricate(bson.D{{Key: "n", Value: int32(2)}, {Key: "ok", Value: 1.0}}))
		}, "probe documents into shimverify.misc through the shim: n is 2, want 24"},
		{"probe read error", func(c *Config) {
			c.wrap = func(s *session, name string, r runner) runner {
				return &faulty{runner: r, match: func(bson.D) bool { return true }, act: func(ctx context.Context, r runner, cmd bson.D) (bson.Raw, error) {
					defer s.ioCancel()
					return r.run(ctx, cmd)
				}}
			}
		}, "preflight: reading the probe documents on cluster 1"},
		{"cluster unreachable", func(c *Config) { c.ClusterURIs = []string{cluster.URIs[0], unreachable} }, "preparing shimverify.misc on the cluster 2"},
		{"shim unreachable", func(c *Config) { c.ShimURI = unreachable }, "the shim does not answer"},
		{"not a shim", func(c *Config) { c.ShimURI, c.ReferenceURI = reference.URI, "" }, "-shim is not shardshim"},
		{"bad shim uri", func(c *Config) { c.ShimURI = "mongodb://" }, "connecting to the shim"},
		{"bad cluster uri", func(c *Config) { c.ClusterURIs = []string{cluster.URIs[0], "mongodb://"} }, "connecting to the cluster 2"},
		{"bad reference uri", func(c *Config) { c.ReferenceURI = "mongodb://" }, "connecting to the reference"},
		{"invalid config", func(c *Config) { c.Workers = 0 }, "-workers must be between"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := config(t, "misc")
			tc.edit(&c)
			_, err := Run(context.Background(), c)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	cases := map[string]func(c *Config){
		"-shim is required":                 func(c *Config) { c.ShimURI = "" },
		"-clusters is required":             func(c *Config) { c.ClusterURIs = nil },
		"-shim must not be one of":          func(c *Config) { c.ShimURI = c.ClusterURIs[1] },
		"-reference must be a separate":     func(c *Config) { c.ReferenceURI = c.ShimURI },
		"-mode must be":                     func(c *Config) { c.Mode = "x" },
		"-mode sequential needs -reference": func(c *Config) { c.Mode, c.ReferenceURI = modeSequential, "" },
		"-db must be":                       func(c *Config) { c.DB = "shardshim_meta" },
		"-coll must be":                     func(c *Config) { c.Coll = "system.x" },
		"-key must be":                      func(c *Config) { c.Key = "v" },
		"-workers must be":                  func(c *Config) { c.Workers = 1 << 17 },
		"-keys must be":                     func(c *Config) { c.Keys = 7 },
		"-preload must be":                  func(c *Config) { c.Preload = 1.5 },
		"-ops must be positive":             func(c *Config) { c.Ops, c.Duration = 0, 0 },
		"-batch must be":                    func(c *Config) { c.Batch = 51 },
		"-docsize must be":                  func(c *Config) { c.DocSize = 2 << 20 },
		"-hot must be":                      func(c *Config) { c.Hot = 0 },
		"-mix must give":                    func(c *Config) { c.Mix = [numKinds]int{} },
		"-timeout must be":                  func(c *Config) { c.Timeout = 0 },
		"-max-failures must be":             func(c *Config) { c.MaxFailures = 0 },
	}
	for want, edit := range cases {
		c := config(t, "users")
		edit(&c)
		if err := validate(&c); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", want, err)
		}
	}
	c := config(t, "users")
	if err := validate(&c); err != nil {
		t.Fatal(err)
	}
}

func TestParseMix(t *testing.T) {
	mix, err := parseMix(" find=3, incHot=0,update=2")
	if err != nil || mix[opFind] != 3 || mix[opUpdate] != 2 || mix[opDelete] != 0 {
		t.Fatalf("%v %v", mix, err)
	}
	for _, bad := range []string{"nope=1", "find", "find=-1", "find=x", ""} {
		if _, err := parseMix(bad); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}
}

// ---------------------------------------------------------------------------
// Command line

func TestCommandLine(t *testing.T) {
	args := func(extra ...string) []string {
		return append([]string{"-shim", shimURI, "-clusters", strings.Join(cluster.URIs, ","), "-reference", reference.URI,
			"-coll", "users", "-workers", "4", "-keys", "200", "-ops", "500", "-hot", "2"}, extra...)
	}
	if cluster.External {
		t.Setenv("MONGO_3S_USERNAME", cluster.Username)
		t.Setenv("MONGO_3S_PASSWORD", cluster.Password)
	}
	var out bytes.Buffer
	if code := run(context.Background(), args("-json"), &out, &out); code != 0 {
		t.Fatalf("code %d: %s", code, out.String())
	}
	var res Result
	if err := json.Unmarshal(out.Bytes(), &res); err != nil || !res.Passed || res.Config.Workers != 4 || res.Mix["find"] != 25 || res.Mix["aggregate"] != 5 {
		t.Fatalf("%v: %s", err, out.String())
	}

	// Text output of an interrupted run.
	out.Reset()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if code := run(ctx, args(), &out, &out); code != 0 || !strings.Contains(out.String(), "shimverify PASSED: mode=lockstep clusters=3") ||
		!strings.Contains(out.String(), "interrupted:") || !strings.Contains(out.String(), "reference  latency ms") ||
		!strings.Contains(out.String(), "mixed operations: find=0") || !strings.Contains(out.String(), ", reference ") {
		t.Fatalf("code %d: %s", code, out.String())
	}

	// A failing run: documents appear behind the workload's back.
	out.Reset()
	stray := directColl(t, 0, "users")
	stray.Drop(context.Background()) // so that the documents of the previous run don't count below
	done := make(chan int)
	go func() {
		done <- run(context.Background(), args("-ops", "0", "-duration", "3s", "-max-failures", "1"), &out, &out)
	}()
	deadline := time.Now().Add(20 * time.Second)
	for {
		if n, _ := stray.CountDocuments(context.Background(), bson.D{{Key: "k", Value: bson.D{{Key: "$lt", Value: 200}}}}); n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stray.InsertMany(context.Background(), []any{bson.D{{Key: "_id", Value: "stray1"}}, bson.D{{Key: "_id", Value: "stray2"}}})
	if code := <-done; code != 1 || !strings.Contains(out.String(), "shimverify FAILED") ||
		!strings.Contains(out.String(), "2 failure(s), the first 1:") || !strings.Contains(out.String(), "- [verify] cluster 1: unexpected document") {
		t.Fatalf("code %d: %s", code, out.String())
	}

	for _, bad := range [][]string{{"-nope"}, {"-mix", "x=1"}} {
		if code := run(context.Background(), bad, &out, &out); code != 2 {
			t.Errorf("%v: code %d", bad, code)
		}
	}
	out.Reset()
	if code := run(context.Background(), []string{"-clusters", ""}, &out, &out); code != 1 || !strings.Contains(out.String(), "-clusters is required") {
		t.Errorf("code %d: %s", code, out.String())
	}
}

func TestMainFunction(t *testing.T) {
	code := -1
	exit = func(c int) { code = c }
	t.Cleanup(func() { exit = os.Exit })
	args := os.Args
	os.Args = []string{"shimverify", "-nope"}
	t.Cleanup(func() { os.Args = args })
	stderr := os.Stderr
	os.Stderr, _ = os.Open(os.DevNull)
	t.Cleanup(func() { os.Stderr = stderr })
	main()
	if code != 2 {
		t.Fatalf("exit code %d", code)
	}
}
