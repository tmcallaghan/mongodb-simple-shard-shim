// Package config loads and validates the shim's JSON configuration file.
//
// Minimal example:
//
//	{
//	  "clusterEndpoints": [
//	    "mongodb://shard1.example.com:27017/?replicaSet=rs0&retryWrites=false",
//	    "mongodb://shard2.example.com:27017/?replicaSet=rs0&retryWrites=false"
//	  ],
//	  "sharded-collections": [
//	    {"collectionNamespace": "app.users", "shardKey": "userId"}
//	  ]
//	}
//
// Cluster endpoints must not contain credentials. The username and password
// used for every cluster are read from $MONGO_3S_USERNAME and
// $MONGO_3S_PASSWORD.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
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
	DefaultListen          = "127.0.0.1:27017"
	DefaultMaxConnections  = 10000
	DefaultBackendTimeout  = 60 * time.Second
	DefaultShutdownTimeout = 30 * time.Second
	DefaultConnectTimeout  = 30 * time.Second
	DefaultLogLevel        = "info"
	DefaultLogFormat       = "text"
)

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
	// ClusterEndpoints lists the shard clusters (replica sets) as MongoDB
	// connection strings without credentials. Order matters and must never
	// change: the first entry is "cluster 1", which also holds every
	// unsharded collection.
	ClusterEndpoints []string `json:"clusterEndpoints"`
	// ShardedCollections lists the sharded namespaces and their shard keys.
	ShardedCollections []ShardedCollection `json:"sharded-collections"`

	// Listen is the TCP address client applications connect to.
	Listen string `json:"listen"`
	// MaxConnections caps concurrent client connections.
	MaxConnections int `json:"maxConnections"`
	// BackendTimeout bounds the backend work for a single client command.
	BackendTimeout Duration `json:"backendTimeout"`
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
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = DefaultListen
	}
	if c.MaxConnections == 0 {
		c.MaxConnections = DefaultMaxConnections
	}
	if c.BackendTimeout == 0 {
		c.BackendTimeout = Duration(DefaultBackendTimeout)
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
	if c.MaxConnections < 0 {
		add("maxConnections must be positive")
	}
	for _, d := range []struct {
		name string
		v    Duration
	}{{"backendTimeout", c.BackendTimeout}, {"connectTimeout", c.ConnectTimeout}, {"shutdownTimeout", c.ShutdownTimeout}} {
		if d.v < 0 {
			add("%s must be positive", d.name)
		}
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
	seen := map[string]bool{}
	for i, uri := range c.ClusterEndpoints {
		authority, ok := uriAuthority(uri)
		switch {
		case !ok:
			add("clusterEndpoints[%d]: %q is not a mongodb:// or mongodb+srv:// connection string", i, uri)
		case strings.Contains(authority, "@"):
			add("clusterEndpoints[%d]: must not contain a username or password; set %s and %s instead",
				i, EnvUsername, EnvPassword)
		case seen[uri]:
			add("clusterEndpoints[%d]: duplicate endpoint %q", i, uri)
		}
		seen[uri] = true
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

// Shards returns the clusters in order, named cluster1..clusterN, with the
// credentials from the environment.
func (c *Config) Shards() []Shard {
	out := make([]Shard, len(c.ClusterEndpoints))
	for i, uri := range c.ClusterEndpoints {
		out[i] = Shard{Name: fmt.Sprintf("cluster%d", i+1), URI: uri, Username: c.Username, Password: c.Password}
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
