// Package config loads and validates the shim's JSON configuration file.
//
// Minimal example:
//
//	{
//	  "clusterEndpoints": [
//	    {"shardName": "shard-a", "shardUri": "mongodb://shard1.example.com:27017/?replicaSet=rs0&retryWrites=false"},
//	    {"shardName": "shard-b", "shardUri": "mongodb://shard2.example.com:27017/?replicaSet=rs0&retryWrites=false"}
//	  ],
//	  "minConnections": 0,
//	  "maxConnections": 100,
//	  "sharded-collections": [
//	    {"collectionNamespace": "app.users", "shardKey": "userId"}
//	  ]
//	}
//
// Cluster endpoints must not contain credentials. The username and password
// used for every cluster are read from $MONGO_3S_USERNAME and
// $MONGO_3S_PASSWORD. The connection pool size of every cluster comes from
// minConnections and maxConnections; minPoolSize and maxPoolSize options in
// a shardUri are overridden, with a warning.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
)

// Environment variables holding the credentials used for every cluster.
const (
	EnvUsername = "MONGO_3S_USERNAME"
	EnvPassword = "MONGO_3S_PASSWORD"
)

// Defaults applied to omitted settings.
const (
	DefaultListen               = "127.0.0.1:27017"
	DefaultMaxClientConnections = 10000
	DefaultBackendTimeout       = 60 * time.Second
	DefaultShutdownTimeout      = 30 * time.Second
	DefaultConnectTimeout       = 30 * time.Second
	// DefaultIndexBuildTimeout is the default of indexBuildTimeout, in
	// seconds (3 hours).
	DefaultIndexBuildTimeout = 10800
	DefaultLogLevel          = "info"
	DefaultLogFormat         = "text"
)

// MaxIndexBuildTimeout is the largest indexBuildTimeout, in seconds: the
// largest maxTimeMS that MongoDB accepts (2147483647 ms, about 24.8 days),
// rounded down.
const MaxIndexBuildTimeout = 2147483

// Duration is a time.Duration written in JSON as a Go duration string such
// as "30s" or "1m30s".
type Duration time.Duration

// UnmarshalJSON parses a duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("durations must be strings such as \"30s\", got %s", b)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// Config is the shim configuration.
type Config struct {
	// ClusterEndpoints lists the shard clusters (replica sets). Order
	// matters and must never change: the first entry is "cluster 1", which
	// also holds every unsharded collection.
	ClusterEndpoints []ClusterEndpoint `json:"clusterEndpoints"`
	// MinConnections and MaxConnections size the connection pool to each
	// cluster. Both are required.
	MinConnections *int `json:"minConnections"`
	MaxConnections *int `json:"maxConnections"`
	// ShardedCollections lists the sharded namespaces and their shard keys.
	ShardedCollections []ShardedCollection `json:"sharded-collections"`

	// Listen is the TCP address client applications connect to.
	Listen string `json:"listen"`
	// MaxClientConnections caps concurrent client connections.
	MaxClientConnections int `json:"maxClientConnections"`
	// BackendTimeout bounds the backend work for a single client command.
	BackendTimeout Duration `json:"backendTimeout"`
	// IndexBuildTimeout bounds the backend work for a single createIndexes
	// command, in seconds. A client's maxTimeMS overrides it.
	IndexBuildTimeout int `json:"indexBuildTimeout"`
	// ConnectTimeout bounds connecting to every cluster at startup.
	ConnectTimeout Duration `json:"connectTimeout"`
	// ShutdownTimeout bounds how long in-flight requests may run after a
	// shutdown signal.
	ShutdownTimeout Duration `json:"shutdownTimeout"`
	// VerifyTopology enables the startup check that every cluster holds the
	// topology marker matching its position in ClusterEndpoints.
	VerifyTopology *bool `json:"verifyTopology"`
	// LogLevel is one of debug, info, warn, error.
	LogLevel string `json:"logLevel"`
	// LogFormat is text or json.
	LogFormat string `json:"logFormat"`

	// Username and Password come from $MONGO_3S_USERNAME and
	// $MONGO_3S_PASSWORD, never from the file.
	Username string `json:"-"`
	Password string `json:"-"`

	// Warnings lists non-fatal configuration problems found by Parse, to be
	// logged at startup.
	Warnings []string `json:"-"`
}

// ClusterEndpoint is one shard cluster.
type ClusterEndpoint struct {
	// ShardName identifies the cluster in logs and errors.
	ShardName string `json:"shardName"`
	// ShardURI is a MongoDB connection string without credentials.
	ShardURI string `json:"shardUri"`
}

// ShardedCollection is a namespace sharded on a single hashed field.
type ShardedCollection struct {
	CollectionNamespace string `json:"collectionNamespace"`
	ShardKey            string `json:"shardKey"`
}

// Shard is one cluster, ready to connect to.
type Shard struct {
	Name     string
	URI      string
	Username string
	Password string
	// MinPoolSize and MaxPoolSize size the connection pool. They override
	// any pool size options in URI.
	MinPoolSize int
	MaxPoolSize int
}

// Load reads and validates the config file at path, taking credentials from
// the process environment.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Parse(f, os.LookupEnv)
}

// Parse decodes and validates a config. lookupEnv resolves the credential
// environment variables.
func Parse(r io.Reader, lookupEnv func(string) (string, bool)) (*Config, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("config is empty")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parsing config: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("parsing config: unexpected data after the top-level JSON object")
	}
	user, hasUser := lookupEnv(EnvUsername)
	pass, hasPass := lookupEnv(EnvPassword)
	if hasUser != hasPass {
		return nil, fmt.Errorf("set both %s and %s, or neither (to connect without authentication)", EnvUsername, EnvPassword)
	}
	c.Username, c.Password = user, pass
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	c.Warnings = c.poolWarnings()
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = DefaultListen
	}
	if c.MaxClientConnections == 0 {
		c.MaxClientConnections = DefaultMaxClientConnections
	}
	if c.BackendTimeout == 0 {
		c.BackendTimeout = Duration(DefaultBackendTimeout)
	}
	if c.IndexBuildTimeout == 0 {
		c.IndexBuildTimeout = DefaultIndexBuildTimeout
	}
	if c.ConnectTimeout == 0 {
		c.ConnectTimeout = Duration(DefaultConnectTimeout)
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = Duration(DefaultShutdownTimeout)
	}
	if c.VerifyTopology == nil {
		t := true
		c.VerifyTopology = &t
	}
	if c.LogLevel == "" {
		c.LogLevel = DefaultLogLevel
	}
	if c.LogFormat == "" {
		c.LogFormat = DefaultLogFormat
	}
}

// uriAuthority returns the host list part of a mongodb:// or mongodb+srv://
// connection string.
func uriAuthority(uri string) (string, bool) {
	for _, scheme := range []string{"mongodb://", "mongodb+srv://"} {
		if rest, ok := strings.CutPrefix(uri, scheme); ok {
			if i := strings.IndexAny(rest, "/?"); i >= 0 {
				rest = rest[:i]
			}
			return rest, rest != ""
		}
	}
	return "", false
}

func (c *Config) validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if c.MaxClientConnections < 0 {
		add("maxClientConnections must be positive")
	}
	switch {
	case c.MinConnections == nil:
		add("minConnections is required")
	case *c.MinConnections < 0:
		add("minConnections must not be negative")
	}
	switch {
	case c.MaxConnections == nil:
		add("maxConnections is required")
	case *c.MaxConnections < 1:
		add("maxConnections must be at least 1")
	case c.MinConnections != nil && *c.MinConnections > *c.MaxConnections:
		add("minConnections (%d) must not be greater than maxConnections (%d)", *c.MinConnections, *c.MaxConnections)
	}
	for _, d := range []struct {
		name string
		v    Duration
	}{{"backendTimeout", c.BackendTimeout}, {"connectTimeout", c.ConnectTimeout}, {"shutdownTimeout", c.ShutdownTimeout}} {
		if d.v < 0 {
			add("%s must be positive", d.name)
		}
	}
	if c.IndexBuildTimeout < 0 || c.IndexBuildTimeout > MaxIndexBuildTimeout {
		add("indexBuildTimeout must be a number of seconds from 1 to %d", MaxIndexBuildTimeout)
	}
	if _, err := c.SlogLevel(); err != nil {
		add("%v", err)
	}
	if c.LogFormat != "text" && c.LogFormat != "json" {
		add("logFormat must be text or json, got %q", c.LogFormat)
	}
	if len(c.ClusterEndpoints) == 0 {
		add("clusterEndpoints must list at least one cluster")
	}
	seenURI, seenName := map[string]bool{}, map[string]bool{}
	for i, ep := range c.ClusterEndpoints {
		switch {
		case strings.TrimSpace(ep.ShardName) == "":
			add("clusterEndpoints[%d]: shardName is required", i)
		case seenName[ep.ShardName]:
			add("clusterEndpoints[%d]: duplicate shardName %q", i, ep.ShardName)
		}
		seenName[ep.ShardName] = true
		uri := ep.ShardURI
		authority, ok := uriAuthority(uri)
		switch {
		case uri == "":
			add("clusterEndpoints[%d]: shardUri is required", i)
		case !ok:
			add("clusterEndpoints[%d]: shardUri %q is not a mongodb:// or mongodb+srv:// connection string", i, uri)
		case strings.Contains(authority, "@"):
			add("clusterEndpoints[%d]: shardUri must not contain a username or password; set %s and %s instead",
				i, EnvUsername, EnvPassword)
		case seenURI[uri]:
			add("clusterEndpoints[%d]: duplicate shardUri %q", i, uri)
		}
		seenURI[uri] = true
	}
	namespaces := map[string]bool{}
	for i, sc := range c.ShardedCollections {
		db, coll, ok := strings.Cut(sc.CollectionNamespace, ".")
		switch {
		case !ok || db == "" || coll == "":
			add("sharded-collections[%d]: collectionNamespace %q must be of the form <database>.<collection>", i, sc.CollectionNamespace)
		case strings.ContainsAny(db, "/\\ \"$") || strings.Contains(coll, "$"):
			add("sharded-collections[%d]: collectionNamespace %q contains characters not allowed in MongoDB names", i, sc.CollectionNamespace)
		case namespaces[sc.CollectionNamespace]:
			add("sharded-collections[%d]: duplicate collectionNamespace %q", i, sc.CollectionNamespace)
		}
		namespaces[sc.CollectionNamespace] = true
		switch {
		case sc.ShardKey == "":
			add("sharded-collections[%d]: shardKey is required", i)
		case strings.Contains(sc.ShardKey, ".") || strings.HasPrefix(sc.ShardKey, "$"):
			add("sharded-collections[%d]: shardKey %q must be a top-level field name (no dots, must not start with $)", i, sc.ShardKey)
		}
	}
	return errors.Join(errs...)
}

// SlogLevel returns the configured log level.
func (c *Config) SlogLevel() (slog.Level, error) {
	switch c.LogLevel {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("logLevel must be one of debug, info, warn, error; got %q", c.LogLevel)
}

// poolOptions are the connection string options that size the connection
// pool, which minConnections and maxConnections override.
var poolOptions = []string{"minPoolSize", "maxPoolSize"}

// poolWarnings reports pool size options set in a shardUri.
func (c *Config) poolWarnings() []string {
	var out []string
	for _, ep := range c.ClusterEndpoints {
		_, query, _ := strings.Cut(ep.ShardURI, "?")
		values, _ := url.ParseQuery(query) // malformed options are left to the driver
		for _, key := range slices.Sorted(maps.Keys(values)) {
			for _, opt := range poolOptions {
				if strings.EqualFold(key, opt) {
					out = append(out, fmt.Sprintf("shard %s: ignoring %s=%s in shardUri; using minConnections=%d and maxConnections=%d",
						ep.ShardName, key, values.Get(key), *c.MinConnections, *c.MaxConnections))
				}
			}
		}
	}
	return out
}

// IndexBuildDuration returns indexBuildTimeout as a duration.
func (c *Config) IndexBuildDuration() time.Duration {
	return time.Duration(c.IndexBuildTimeout) * time.Second
}

// Shards returns the clusters in order, with the credentials from the
// environment and the configured pool size.
func (c *Config) Shards() []Shard {
	out := make([]Shard, len(c.ClusterEndpoints))
	for i, ep := range c.ClusterEndpoints {
		out[i] = Shard{Name: ep.ShardName, URI: ep.ShardURI, Username: c.Username, Password: c.Password,
			MinPoolSize: *c.MinConnections, MaxPoolSize: *c.MaxConnections}
	}
	return out
}

// ShardKeys returns the sharded namespaces mapped to their shard key field.
func (c *Config) ShardKeys() map[string]string {
	m := make(map[string]string, len(c.ShardedCollections))
	for _, sc := range c.ShardedCollections {
		m[sc.CollectionNamespace] = sc.ShardKey
	}
	return m
}
