// Command shardshim is a MongoDB-compatible sharding router. Client
// applications connect to it as if it were mongos; it routes find, aggregate,
// insert, update and delete operations to independent shard replica sets by
// hashing a single shard-key field.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/backend"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/config"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/server"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

// Hooks replaced by tests.
var (
	exit      = os.Exit
	listening = func(net.Addr) {}
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	exit(code)
}

// run starts the shim and blocks until ctx is cancelled. It returns the
// process exit code.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("shardshim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "shardshim.json", "path to the JSON configuration file")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *showVersion {
		fmt.Fprintf(stdout, "shardshim %s\n", version)
		return 0
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(stderr, "shardshim: invalid configuration %s: %v\n", *configPath, err)
		return 1
	}
	log := newLogger(cfg, stderr)
	for _, w := range cfg.Warnings {
		log.Warn("configuration: " + w)
	}
	if err := serve(ctx, cfg, log); err != nil {
		log.Error("shardshim failed", "error", err)
		return 1
	}
	return 0
}

func newLogger(cfg *config.Config, w io.Writer) *slog.Logger {
	level, _ := cfg.SlogLevel() // validated by config.Load
	opts := &slog.HandlerOptions{Level: level}
	if cfg.LogFormat == "json" {
		return slog.New(slog.NewJSONHandler(w, opts))
	}
	return slog.New(slog.NewTextHandler(w, opts))
}

func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	shards, err := connectShards(ctx, cfg)
	defer func() {
		for _, s := range shards {
			if s != nil {
				s.Close(context.Background())
			}
		}
	}()
	if err != nil {
		return err
	}
	if *cfg.VerifyTopology {
		vctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.ConnectTimeout))
		err := backend.VerifyTopology(vctx, shards, cfg.ShardKeys())
		cancel()
		if err != nil {
			return err
		}
		log.Info("topology verified", "shards", len(shards))
	} else {
		log.Warn("topology verification is disabled (verifyTopology: false)")
	}

	backends := make([]router.Backend, len(shards))
	for i, s := range shards {
		backends[i] = s
	}
	// $collStats reports the shim as host:port, as a server reports itself.
	hostname, _ := os.Hostname()
	_, port, _ := net.SplitHostPort(cfg.Listen)
	rt := router.New(backends, router.Options{
		ShardKeys:         cfg.ShardKeys(),
		Timeout:           time.Duration(cfg.BackendTimeout),
		IndexBuildTimeout: cfg.IndexBuildDuration(),
		Logger:            log,
		Version:           version,
		Host:              hostname + ":" + port,
	})

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	srv := server.New(rt, log, cfg.MaxClientConnections)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	log.Info("shardshim listening", "version", version, "addr", ln.Addr().String(), "shards", len(shards),
		"sharded_collections", len(cfg.ShardedCollections))
	listening(ln.Addr())

	<-ctx.Done()
	log.Info("shutting down", "timeout", time.Duration(cfg.ShutdownTimeout))
	sctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.ShutdownTimeout))
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		log.Warn("in-flight requests did not finish before the shutdown timeout", "error", err)
	}
	return <-served
}

// connectShards connects to all shards in parallel. The returned slice has an
// entry (possibly nil) for every shard so that the caller can close the ones
// that connected even when others failed.
func connectShards(ctx context.Context, cfg *config.Config) ([]*backend.Shard, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.ConnectTimeout))
	defer cancel()
	shardCfgs := cfg.Shards()
	shards := make([]*backend.Shard, len(shardCfgs))
	errs := make([]error, len(shardCfgs))
	var wg sync.WaitGroup
	for i, sc := range shardCfgs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			shards[i], errs[i] = backend.Connect(ctx, backend.Config{
				Name: sc.Name, URI: sc.URI, Username: sc.Username, Password: sc.Password,
				AppName: "shardshim", MinPoolSize: sc.MinPoolSize, MaxPoolSize: sc.MaxPoolSize,
			})
		}()
	}
	wg.Wait()
	return shards, errors.Join(errs...)
}
