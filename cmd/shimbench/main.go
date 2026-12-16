// Command shimbench is a load generator for shardshim (or any MongoDB
// endpoint). It runs one workload for a fixed duration with many concurrent
// workers and reports throughput and latency percentiles.
//
// Workloads:
//
//	insert  unordered InsertMany batches of documents with unique, sequential
//	        shard keys 0, 1, 2, ... (shared counter across workers)
//	find    FindOne by a random shard key in [0, -keyspace)
//
// Example:
//
//	shimbench -uri mongodb://127.0.0.1:27017 -op insert -workers 64 -batch 100 -duration 60s
//	shimbench -uri mongodb://127.0.0.1:27017 -op find -keyspace 1000000 -workers 64 -duration 60s
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Hooks replaced by tests.
var exit = os.Exit

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	exit(code)
}

// Config is a benchmark run.
type Config struct {
	URI      string        `json:"-"`
	Auth     bool          `json:"auth"`
	Op       string        `json:"op"`
	DB       string        `json:"db"`
	Coll     string        `json:"coll"`
	Key      string        `json:"key"`
	Workers  int           `json:"workers"`
	Duration time.Duration `json:"duration"`
	Batch    int           `json:"batch"`
	DocSize  int           `json:"docSize"`
	KeySpace int64         `json:"keySpace"`
	KeyStart int64         `json:"keyStart"`
	Label    string        `json:"label"`
	Drop     []string      `json:"-"`
	Index    bool          `json:"index"`
}

// Result summarizes a run.
type Result struct {
	Config     Config  `json:"config"`
	Seconds    float64 `json:"seconds"`
	Ops        int64   `json:"ops"`
	Docs       int64   `json:"docs"`
	Errors     int64   `json:"errors"`
	FirstError string  `json:"firstError,omitempty"`
	OpsPerSec  float64 `json:"opsPerSec"`
	DocsPerSec float64 `json:"docsPerSec"`
	P50ms      float64 `json:"p50ms"`
	P95ms      float64 `json:"p95ms"`
	P99ms      float64 `json:"p99ms"`
	MaxMs      float64 `json:"maxMs"`
	NextKey    int64   `json:"nextKey"`
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("shimbench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var c Config
	var drop string
	jsonOut := fs.Bool("json", false, "print the result as JSON")
	fs.StringVar(&c.URI, "uri", "mongodb://127.0.0.1:27017", "MongoDB connection string of the shim (or of a cluster, for baselines)")
	fs.BoolVar(&c.Auth, "auth", false, "authenticate with $MONGO_3S_USERNAME / $MONGO_3S_PASSWORD (for direct cluster baselines)")
	fs.StringVar(&c.Op, "op", "insert", "workload: insert or find")
	fs.StringVar(&c.DB, "db", "shimbench", "database")
	fs.StringVar(&c.Coll, "coll", "users", "collection (configure it as sharded in the shim)")
	fs.StringVar(&c.Key, "key", "userId", "shard key field")
	fs.IntVar(&c.Workers, "workers", 32, "concurrent workers")
	fs.DurationVar(&c.Duration, "duration", 30*time.Second, "how long to run")
	fs.IntVar(&c.Batch, "batch", 100, "documents per InsertMany (insert)")
	fs.IntVar(&c.DocSize, "docsize", 1000, "approximate document size in bytes")
	fs.Int64Var(&c.KeySpace, "keyspace", 100000, "find keys are drawn uniformly from [0, keyspace)")
	fs.Int64Var(&c.KeyStart, "keystart", 0, "first shard key used by insert")
	fs.StringVar(&c.Label, "label", "", "free-form label included in the result")
	fs.StringVar(&drop, "drop", "", "comma-separated connection strings of clusters on which to drop -db before the run")
	fs.BoolVar(&c.Index, "index", false, "after dropping, create an index on -key in -coll on every -drop cluster")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if drop != "" {
		c.Drop = strings.Split(drop, ",")
	}
	res, err := Run(ctx, c)
	if err != nil {
		fmt.Fprintln(stderr, "shimbench:", err)
		return 1
	}
	if *jsonOut {
		json.NewEncoder(stdout).Encode(res)
	} else {
		fmt.Fprintf(stdout, "%s op=%s workers=%d batch=%d docsize=%d duration=%.1fs\n", c.Label, c.Op, c.Workers, c.Batch, c.DocSize, res.Seconds)
		fmt.Fprintf(stdout, "  ops=%d docs=%d errors=%d  ops/s=%.0f docs/s=%.0f\n", res.Ops, res.Docs, res.Errors, res.OpsPerSec, res.DocsPerSec)
		fmt.Fprintf(stdout, "  latency ms: p50=%.2f p95=%.2f p99=%.2f max=%.2f\n", res.P50ms, res.P95ms, res.P99ms, res.MaxMs)
		if res.FirstError != "" {
			fmt.Fprintf(stdout, "  first error: %s\n", res.FirstError)
		}
	}
	return 0
}

func clientOptions(uri string, auth bool, pool int) *options.ClientOptions {
	o := options.Client().ApplyURI(uri).SetMaxPoolSize(uint64(pool)).SetAppName("shimbench")
	if auth {
		o.SetAuth(options.Credential{Username: os.Getenv("MONGO_3S_USERNAME"), Password: os.Getenv("MONGO_3S_PASSWORD")})
	}
	return o
}

// Run executes the benchmark described by c.
func Run(ctx context.Context, c Config) (*Result, error) {
	if c.Op != "insert" && c.Op != "find" {
		return nil, fmt.Errorf("unknown -op %q (want insert or find)", c.Op)
	}
	if c.Workers < 1 || c.Batch < 1 || c.KeySpace < 1 || c.Duration <= 0 {
		return nil, errors.New("-workers, -batch, -keyspace and -duration must be positive")
	}
	for _, uri := range c.Drop {
		if err := setup(ctx, uri, c); err != nil {
			return nil, fmt.Errorf("preparing %s: %w", c.DB, err)
		}
	}
	client, err := mongo.Connect(clientOptions(c.URI, c.Auth, c.Workers+4))
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())
	coll := client.Database(c.DB).Collection(c.Coll)

	pad := strings.Repeat("x", max(c.DocSize-60, 0))
	var nextKey atomic.Int64
	nextKey.Store(c.KeyStart)
	var ops, docs, errs atomic.Int64
	var firstErr atomic.Value
	lat := make([][]time.Duration, c.Workers)

	// Workers stop starting operations at end (or when ctx is cancelled);
	// operations already running finish normally. Running them under a
	// deadline instead would make drivers shrink maxTimeMS towards zero and
	// fail the final operations spuriously.
	start := time.Now()
	end := start.Add(c.Duration)
	running := func() bool { return ctx.Err() == nil && time.Now().Before(end) }
	var wg sync.WaitGroup
	for w := range c.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), uint64(start.UnixNano())))
			batch := make([]any, c.Batch)
			for running() {
				t0 := time.Now()
				var n int
				var err error
				if c.Op == "insert" {
					first := nextKey.Add(int64(c.Batch)) - int64(c.Batch)
					for i := range batch {
						batch[i] = bson.D{{Key: c.Key, Value: first + int64(i)}, {Key: "w", Value: w}, {Key: "ts", Value: t0}, {Key: "pad", Value: pad}}
					}
					_, err = coll.InsertMany(ctx, batch, options.InsertMany().SetOrdered(false))
					n = c.Batch
				} else {
					err = coll.FindOne(ctx, bson.D{{Key: c.Key, Value: rng.Int64N(c.KeySpace)}}).Err()
					if errors.Is(err, mongo.ErrNoDocuments) {
						err = nil
					}
					n = 1
				}
				if err != nil {
					errs.Add(1)
					firstErr.CompareAndSwap(nil, err.Error())
					continue
				}
				lat[w] = append(lat[w], time.Since(t0))
				ops.Add(1)
				docs.Add(int64(n))
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	slices.Sort(all)
	res := &Result{Config: c, Seconds: elapsed, Ops: ops.Load(), Docs: docs.Load(), Errors: errs.Load(),
		OpsPerSec: float64(ops.Load()) / elapsed, DocsPerSec: float64(docs.Load()) / elapsed, NextKey: nextKey.Load()}
	if s, ok := firstErr.Load().(string); ok {
		res.FirstError = s
	}
	if len(all) > 0 {
		pct := func(p float64) float64 { return ms(all[int(p*float64(len(all)-1))]) }
		res.P50ms, res.P95ms, res.P99ms, res.MaxMs = pct(0.50), pct(0.95), pct(0.99), ms(all[len(all)-1])
	}
	return res, nil
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// setup drops c.DB on the cluster at uri and optionally indexes c.Key. It
// connects to the cluster directly, since the shim does not support either.
func setup(ctx context.Context, uri string, c Config) error {
	client, err := mongo.Connect(clientOptions(uri, os.Getenv("MONGO_3S_USERNAME") != "", 2))
	if err != nil {
		return err
	}
	defer client.Disconnect(context.Background())
	if err := client.Database(c.DB).Drop(ctx); err != nil {
		return err
	}
	if !c.Index {
		return nil
	}
	_, err = client.Database(c.DB).Collection(c.Coll).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: c.Key, Value: 1}}})
	return err
}
