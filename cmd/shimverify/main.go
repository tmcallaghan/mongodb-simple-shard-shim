// Command shimverify checks, under a high-rate concurrent workload, that
// shardshim produces exactly the outcome a single unsharded deployment
// produces.
//
// It runs a seeded workload of every operation the shim routes (point
// finds, inserts, ordered single-cluster and unordered multi-cluster insert
// batches, updates, replacement upserts, deletes, and unordered update and
// delete batches that span clusters) with many concurrent workers, and
// checks three things:
//
//  1. Every reply has the expected outcome. An in-memory model of every
//     document predicts each reply: n, nModified, the upserted ids and
//     indexes, the indexes of duplicate-key errors, and the exact document a
//     find returns.
//  2. With a reference deployment (-reference), every reply from the shim
//     equals the reference's reply (-mode lockstep), or the reference runs
//     the identical workload after the shim (-mode sequential), so that the
//     shim can run at its full rate.
//  3. At the end, the contents of the collection, read directly from every
//     cluster, are correct: every document is on the cluster that owns its
//     shard key, none is missing, duplicated or unexpected, every field has
//     the value the model predicts, and every document is byte-for-byte
//     identical to the reference's.
//
// The outcome is deterministic although the workers run concurrently: every
// worker owns a disjoint set of keys and draws its operations from its own
// seeded random generator, so the final state of a document depends only on
// that worker's sequence of operations. A few shared "hot" counter documents
// are incremented by all workers concurrently; their final values are sums,
// which do not depend on the order of the increments.
//
// shimverify drops the collection (-db.-coll, default shimverify.users) on
// every cluster and on the reference before it starts.
//
// Example:
//
//	shimverify -shim mongodb://127.0.0.1:27017 -clusters "$C1,$C2,$C3" -reference "$REF" \
//	  -workers 64 -keys 1000000 -duration 5m
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Hooks replaced by tests.
var exit = os.Exit

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// The first signal stops the workload gracefully. Restoring the default
	// handling lets a second signal terminate the process.
	context.AfterFunc(ctx, stop)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	exit(code)
}

// Modes of running the workload with a reference deployment.
const (
	modeLockstep   = "lockstep"
	modeSequential = "sequential"
)

// Config is a verification run.
type Config struct {
	ShimURI      string   `json:"-"`
	ReferenceURI string   `json:"-"`
	ClusterURIs  []string `json:"-"`
	// Username and Password authenticate the direct connections to the
	// clusters and to the reference (the shim takes no credentials).
	Username string `json:"-"`
	Password secret `json:"-"`

	DB          string        `json:"db"`
	Coll        string        `json:"coll"`
	Key         string        `json:"key"`
	Mode        string        `json:"mode"`
	Workers     int           `json:"workers"`
	Keys        int           `json:"keys"`
	Preload     float64       `json:"preload"`
	Duration    time.Duration `json:"duration"`
	Ops         int64         `json:"ops"`
	Batch       int           `json:"batch"`
	DocSize     int           `json:"docSize"`
	Hot         int           `json:"hot"`
	Seed        uint64        `json:"seed"`
	Mix         [numKinds]int `json:"-"`
	Timeout     time.Duration `json:"timeout"`
	MaxFailures int           `json:"maxFailures"`

	// Test hooks: wrap replaces the runner of a target ("shim" or
	// "reference"), and beforeVerify runs before the final verification.
	wrap         func(s *session, target string, r runner) runner
	beforeVerify func(s *session, wl *workload)
}

// secret is a string that is never printed.
type secret string

func (secret) String() string { return "<redacted>" }

// defaultMix is the default operation mix, in percent.
const defaultMix = "find=25,aggregate=5,update=20,replace=5,insert=5,insertMany=5,insertOrdered=5,delete=5,updateBatch=5,deleteBatch=5,incHot=10"

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("shimverify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var c Config
	var clusters, mix string
	jsonOut := fs.Bool("json", false, "print the result as JSON")
	fs.StringVar(&c.ShimURI, "shim", "mongodb://127.0.0.1:27017", "connection string of the shim")
	fs.StringVar(&clusters, "clusters", "", "comma-separated connection strings of the shim's clusters, in the shim's order (required)")
	fs.StringVar(&c.ReferenceURI, "reference", "", "connection string of a single unsharded reference deployment (optional)")
	fs.StringVar(&c.Mode, "mode", modeLockstep, "with -reference: lockstep (send every command to both and compare the replies) or "+
		"sequential (run the workload on the shim, then the identical workload on the reference)")
	fs.StringVar(&c.DB, "db", "shimverify", "database")
	fs.StringVar(&c.Coll, "coll", "users", "collection; configure it in the shim as sharded on -key. It is dropped first")
	fs.StringVar(&c.Key, "key", "userId", "shard key field of -coll")
	fs.IntVar(&c.Workers, "workers", 32, "concurrent workers")
	fs.IntVar(&c.Keys, "keys", 100000, "number of documents the workers own (split between them)")
	fs.Float64Var(&c.Preload, "preload", 0.5, "fraction of the keys inserted before the mixed workload")
	fs.DurationVar(&c.Duration, "duration", 30*time.Second, "how long the mixed workload runs (ignored with -ops)")
	fs.Int64Var(&c.Ops, "ops", 0, "run exactly this many mixed operations in total instead of -duration")
	fs.IntVar(&c.Batch, "batch", 10, "documents or statements per batch operation")
	fs.IntVar(&c.DocSize, "docsize", 200, "approximate document size in bytes")
	fs.IntVar(&c.Hot, "hot", 16, "number of hot counter documents that all workers increment concurrently")
	fs.Uint64Var(&c.Seed, "seed", 1, "random seed of the workload")
	fs.StringVar(&mix, "mix", defaultMix, "operation weights as name=weight pairs; omitted operations get weight 0")
	fs.DurationVar(&c.Timeout, "timeout", time.Minute, "timeout of a single command")
	fs.IntVar(&c.MaxFailures, "max-failures", 20, "number of failures reported in detail")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var err error
	if c.Mix, err = parseMix(mix); err != nil {
		fmt.Fprintln(stderr, "shimverify:", err)
		return 2
	}
	if clusters != "" {
		c.ClusterURIs = strings.Split(clusters, ",")
	}
	c.Username, c.Password = os.Getenv("MONGO_3S_USERNAME"), secret(os.Getenv("MONGO_3S_PASSWORD"))
	res, err := Run(ctx, c)
	if err != nil {
		fmt.Fprintln(stderr, "shimverify:", err)
		return 1
	}
	if *jsonOut {
		json.NewEncoder(stdout).Encode(res)
	} else {
		printResult(stdout, res)
	}
	if !res.Passed {
		return 1
	}
	return 0
}

// parseMix parses "name=weight,..." into weights indexed by operation kind.
func parseMix(s string) ([numKinds]int, error) {
	var mix [numKinds]int
	for part := range strings.SplitSeq(s, ",") {
		name, weight, _ := strings.Cut(strings.TrimSpace(part), "=")
		kind := slices.Index(kindNames[:], name)
		w, err := strconv.Atoi(weight)
		switch {
		case kind < 0:
			return mix, fmt.Errorf("-mix: unknown operation %q (known: %s)", name, strings.Join(kindNames[:], ", "))
		case err != nil || w < 0:
			return mix, fmt.Errorf("-mix: weight of %s must be a non-negative integer, got %q", name, weight)
		}
		mix[kind] = w
	}
	return mix, nil
}

// reservedDBs can't hold the test collection.
var reservedDBs = []string{"admin", "local", "config", "shardshim_meta"}

// docFields are the fields of every workload document besides _id and the
// shard key.
var docFields = []string{"k", "v", "n", "f"}

// maxKeys bounds -keys plus -hot so that every key fits in an int32 (keys
// are also queried as int32) with room for the preflight probe keys.
const maxKeys = 1 << 30

func validate(c *Config) error {
	total := 0
	for _, w := range c.Mix {
		total += w
	}
	perWorker := c.Keys / max(c.Workers, 1)
	checks := []struct {
		bad bool
		msg string
	}{
		{c.ShimURI == "", "-shim is required"},
		{len(c.ClusterURIs) == 0, "-clusters is required: list the shim's clusters in the shim's order"},
		{slices.Contains(c.ClusterURIs, c.ShimURI), "-shim must not be one of the -clusters"},
		{c.ReferenceURI != "" && (slices.Contains(c.ClusterURIs, c.ReferenceURI) || c.ReferenceURI == c.ShimURI),
			"-reference must be a separate deployment, neither the shim nor one of its clusters"},
		{c.Mode != modeLockstep && c.Mode != modeSequential, "-mode must be lockstep or sequential"},
		{c.Mode == modeSequential && c.ReferenceURI == "", "-mode sequential needs -reference"},
		{c.DB == "" || strings.ContainsAny(c.DB, "./\\ \"$") || slices.Contains(reservedDBs, c.DB), "-db must be a valid database name other than " + strings.Join(reservedDBs, ", ")},
		{c.Coll == "" || strings.HasPrefix(c.Coll, "system.") || strings.ContainsRune(c.Coll, '$'), "-coll must be a valid collection name"},
		{c.Key == "" || strings.ContainsRune(c.Key, '.') || strings.HasPrefix(c.Key, "$") || slices.Contains(docFields, c.Key),
			"-key must be a top-level field name other than " + strings.Join(docFields, ", ")},
		{c.Workers < 1 || c.Workers > 1<<16, "-workers must be between 1 and 65536"},
		{c.Keys < c.Workers || c.Keys+c.Hot > maxKeys, fmt.Sprintf("-keys must be at least -workers, and -keys plus -hot at most %d", maxKeys)},
		{!(c.Preload >= 0 && c.Preload <= 1), "-preload must be between 0 and 1"},
		{c.Ops < 0 || (c.Ops == 0 && c.Duration <= 0), "-ops must be positive, or -duration positive"},
		{c.Batch < 1 || c.Batch > 1000 || c.Batch > perWorker, "-batch must be between 1 and 1000, and at most -keys / -workers"},
		{c.DocSize < 0 || (c.DocSize+200)*c.Batch > 8<<20, "-docsize must be non-negative, with -batch documents fitting in 8 MiB"},
		{c.Hot < 0 || (c.Hot == 0 && c.Mix[opIncHot] > 0), "-hot must be non-negative, and positive if -mix includes incHot"},
		{total == 0, "-mix must give at least one operation a positive weight"},
		{c.Timeout <= 0, "-timeout must be positive"},
		{c.MaxFailures < 1, "-max-failures must be positive"},
	}
	for _, ch := range checks {
		if ch.bad {
			return errors.New(ch.msg)
		}
	}
	return nil
}

func printResult(w io.Writer, r *Result) {
	verdict := "PASSED"
	if !r.Passed {
		verdict = "FAILED"
	}
	c := r.Config
	fmt.Fprintf(w, "shimverify %s: mode=%s clusters=%d workers=%d keys=%d hot=%d batch=%d docsize=%d seed=%d\n",
		verdict, r.Mode, r.Clusters, c.Workers, c.Keys, c.Hot, c.Batch, c.DocSize, c.Seed)
	if r.Interrupted {
		fmt.Fprintln(w, "  interrupted: the mixed workload stopped early; what ran was verified")
	}
	for _, p := range r.Phases {
		fmt.Fprintf(w, "  %-14s %8.1fs  commands=%d  commands/s=%.0f\n", p.Name, p.Seconds, p.Commands, p.CommandsPerSec)
		for _, t := range p.Latency {
			fmt.Fprintf(w, "    %-10s latency ms: p50=%.2f p95=%.2f p99=%.2f max=%.2f\n", t.Target, t.P50ms, t.P95ms, t.P99ms, t.MaxMs)
		}
	}
	if len(r.OpCounts) > 0 {
		var parts []string
		for _, name := range kindNames {
			if n, ok := r.OpCounts[name]; ok {
				parts = append(parts, fmt.Sprintf("%s=%d", name, n))
			}
		}
		fmt.Fprintf(w, "  mixed operations: %s\n", strings.Join(parts, " "))
	}
	if v := r.Verified; v != nil {
		fmt.Fprintf(w, "  verified %d documents in %.1fs: per cluster %v", v.Expected, v.Seconds, v.Clusters)
		if v.Reference != nil {
			fmt.Fprintf(w, ", reference %d", *v.Reference)
		}
		fmt.Fprintln(w)
	}
	if r.FailureCount > 0 {
		fmt.Fprintf(w, "  %d failure(s)", r.FailureCount)
		if r.FailureCount > len(r.Failures) {
			fmt.Fprintf(w, ", the first %d:", len(r.Failures))
		}
		fmt.Fprintln(w)
		for _, f := range r.Failures {
			fmt.Fprintf(w, "  - %s\n", f)
		}
	}
}
