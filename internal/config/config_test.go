package config

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

// ep is the minimal valid set of required fields.
const ep = `"clusterEndpoints": [{"shardName": "s1", "shardUri": "mongodb://x"}], "minConnections": 0, "maxConnections": 10`

var creds = env(map[string]string{EnvUsername: "u", EnvPassword: "p@ss:w/rd"})

const full = `{
  "clusterEndpoints": [
    {"shardName": "east", "shardUri": "mongodb://h1:27017/?replicaSet=rs0&retryWrites=false"},
    {"shardName": "west", "shardUri": "mongodb://h2a:27017,h2b:27017/?replicaSet=rs1"},
    {"shardName": "north", "shardUri": "mongodb+srv://cluster3.example.com"}
  ],
  "minConnections": 5,
  "maxConnections": 20,
  "sharded-collections": [
    {"collectionNamespace": "app.users", "shardKey": "userId"},
    {"collectionNamespace": "app.orders.archive", "shardKey": "_id"}
  ],
  "listen": "0.0.0.0:27018",
  "maxClientConnections": 50,
  "backendTimeout": "5s",
  "indexBuildTimeout": 600,
  "connectTimeout": "7s",
  "shutdownTimeout": "1m30s",
  "verifyTopology": false,
  "logLevel": "debug",
  "logFormat": "json"
}`

func TestParseFull(t *testing.T) {
	c, err := Parse(strings.NewReader(full), creds)
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != "0.0.0.0:27018" || c.MaxClientConnections != 50 || len(c.Warnings) != 0 || time.Duration(c.BackendTimeout) != 5*time.Second ||
		c.IndexBuildTimeout != 600 || c.IndexBuildDuration() != 10*time.Minute || time.Duration(c.ConnectTimeout) != 7*time.Second || time.Duration(c.ShutdownTimeout) != 90*time.Second ||
		*c.VerifyTopology || c.LogFormat != "json" {
		t.Fatalf("unexpected config %+v", c)
	}
	shards := c.Shards()
	if len(shards) != 3 {
		t.Fatalf("Shards = %+v", shards)
	}
	for i, s := range shards {
		if s.Name != []string{"east", "west", "north"}[i] || s.URI != c.ClusterEndpoints[i].ShardURI ||
			s.Username != "u" || s.Password != "p@ss:w/rd" || s.MinPoolSize != 5 || s.MaxPoolSize != 20 {
			t.Errorf("shard %d = %+v", i, s)
		}
	}
	keys := c.ShardKeys()
	if len(keys) != 2 || keys["app.users"] != "userId" || keys["app.orders.archive"] != "_id" {
		t.Fatalf("ShardKeys = %v", keys)
	}
	if l, err := c.SlogLevel(); err != nil || l != slog.LevelDebug {
		t.Fatalf("level %v %v", l, err)
	}
}

func TestDefaultsAndNoCredentials(t *testing.T) {
	c, err := Parse(strings.NewReader(`{`+ep+`}`), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != DefaultListen || c.MaxClientConnections != DefaultMaxClientConnections ||
		time.Duration(c.BackendTimeout) != DefaultBackendTimeout || time.Duration(c.ConnectTimeout) != DefaultConnectTimeout ||
		c.IndexBuildTimeout != DefaultIndexBuildTimeout || c.IndexBuildDuration() != 3*time.Hour ||
		time.Duration(c.ShutdownTimeout) != DefaultShutdownTimeout || !*c.VerifyTopology ||
		c.LogLevel != DefaultLogLevel || c.LogFormat != DefaultLogFormat || len(c.ShardKeys()) != 0 {
		t.Fatalf("defaults not applied: %+v", c)
	}
	if s := c.Shards()[0]; s.Username != "" || s.Password != "" || s.Name != "s1" || s.MinPoolSize != 0 || s.MaxPoolSize != 10 {
		t.Fatalf("shard %+v", s)
	}
}

func TestLogLevels(t *testing.T) {
	for name, want := range map[string]slog.Level{"debug": slog.LevelDebug, "info": slog.LevelInfo, "warn": slog.LevelWarn, "error": slog.LevelError} {
		c := &Config{LogLevel: name}
		if got, err := c.SlogLevel(); err != nil || got != want {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestParseErrors(t *testing.T) {
	const pool = `{"minConnections": 0, "maxConnections": 10, `
	cases := map[string]string{
		"":                                    "config is empty",
		"  \n":                                "config is empty",
		"{":                                   "parsing config",
		`{"bogus": 1}`:                        `unknown field "bogus"`,
		`{` + ep + `} {}`:                     "unexpected data after",
		`{` + ep + `}}`:                       "unexpected data after",
		`{` + ep + `, "backendTimeout": 5}`:   "durations must be strings",
		`{` + ep + `, "backendTimeout": "x"}`: "invalid duration",
		pool + `"clusterEndpoints": []}`:      "at least one cluster",
		`{` + ep + `, "maxClientConnections": -1}`:                                                                                                "maxClientConnections must be positive",
		`{` + ep + `, "indexBuildTimeout": -1}`:                                                                                                   "indexBuildTimeout must be a number of seconds from 1 to 2147483",
		`{` + ep + `, "indexBuildTimeout": 2147484}`:                                                                                              "indexBuildTimeout must be a number of seconds from 1 to 2147483",
		`{` + ep + `, "indexBuildTimeout": "3h"}`:                                                                                                 "cannot unmarshal string",
		`{` + ep + `, "indexBuildTimeout": 1.5}`:                                                                                                  "cannot unmarshal number 1.5",
		`{` + ep + `, "backendTimeout": "-1s"}`:                                                                                                   "backendTimeout must be positive",
		`{` + ep + `, "logLevel": "loud"}`:                                                                                                        "logLevel must be one of",
		`{` + ep + `, "logFormat": "xml"}`:                                                                                                        "logFormat must be text or json",
		pool + `"clusterEndpoints": ["mongodb://x"]}`:                                                                                             "cannot unmarshal string",
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "h1:27017"}]}`:                                                                "is not a mongodb:// or mongodb+srv://",
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://"}]}`:                                                              "is not a mongodb://",
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb:///?x=1"}]}`:                                                         "is not a mongodb://",
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://u:p@h/"}]}`:                                                        "must not contain a username or password",
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb+srv://u@h?x=1"}]}`:                                                   "must not contain a username or password",
		pool + `"clusterEndpoints": [{"shardName": "a"}]}`:                                                                                        "shardUri is required",
		pool + `"clusterEndpoints": [{"shardUri": "mongodb://a"}]}`:                                                                               "shardName is required",
		pool + `"clusterEndpoints": [{"shardName": " ", "shardUri": "mongodb://a"}]}`:                                                             "shardName is required",
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a", "x": 1}]}`:                                                     `unknown field "x"`,
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}, {"shardName": "b", "shardUri": "mongodb://a"}]}`:              "duplicate shardUri",
		pool + `"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}, {"shardName": "a", "shardUri": "mongodb://b"}]}`:              "duplicate shardName",
		`{"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}], "maxConnections": 10}`:                                             "minConnections is required",
		`{"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}], "minConnections": 0}`:                                              "maxConnections is required",
		`{"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}], "minConnections": -1, "maxConnections": 10}`:                       "minConnections must not be negative",
		`{"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}], "minConnections": 0, "maxConnections": 0}`:                         "maxConnections must be at least 1",
		`{"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}], "minConnections": 11, "maxConnections": 10}`:                       "must not be greater than maxConnections",
		`{"clusterEndpoints": [{"shardName": "a", "shardUri": "mongodb://a"}], "minConnections": 1.5, "maxConnections": 10}`:                      "cannot unmarshal number",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "nodot", "shardKey": "k"}]}`:                                                "must be of the form",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": ".c", "shardKey": "k"}]}`:                                                   "must be of the form",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "d.", "shardKey": "k"}]}`:                                                   "must be of the form",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "a b.c", "shardKey": "k"}]}`:                                                "characters not allowed",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "d.c$x", "shardKey": "k"}]}`:                                                "characters not allowed",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "d.c", "shardKey": "k"}, {"collectionNamespace": "d.c", "shardKey": "j"}]}`: "duplicate collectionNamespace",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "d.c"}]}`:                                                                   "shardKey is required",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "d.c", "shardKey": "a.b"}]}`:                                                "must be a top-level field name",
		`{` + ep + `, "sharded-collections": [{"collectionNamespace": "d.c", "shardKey": "$k"}]}`:                                                 "must be a top-level field name",
	}
	for in, want := range cases {
		_, err := Parse(strings.NewReader(in), env(nil))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) = %v, want error containing %q", in, err, want)
		}
	}
}

func TestPoolOptionWarnings(t *testing.T) {
	c, err := Parse(strings.NewReader(`{
  "clusterEndpoints": [
    {"shardName": "a", "shardUri": "mongodb://h1/?replicaSet=rs0&maxPoolSize=500&minpoolsize=7"},
    {"shardName": "b", "shardUri": "mongodb://h2/?replicaSet=rs0"},
    {"shardName": "c", "shardUri": "mongodb+srv://h3/?MAXPOOLSIZE=1"}
  ],
  "minConnections": 2,
  "maxConnections": 50
}`), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"shard a: ignoring maxPoolSize=500 in shardUri; using minConnections=2 and maxConnections=50",
		"shard a: ignoring minpoolsize=7 in shardUri; using minConnections=2 and maxConnections=50",
		"shard c: ignoring MAXPOOLSIZE=1 in shardUri; using minConnections=2 and maxConnections=50",
	}
	if !slices.Equal(c.Warnings, want) {
		t.Fatalf("Warnings = %q, want %q", c.Warnings, want)
	}
	for _, s := range c.Shards() {
		if s.MinPoolSize != 2 || s.MaxPoolSize != 50 {
			t.Errorf("shard %+v", s)
		}
	}
}

func TestPartialCredentials(t *testing.T) {
	for _, m := range []map[string]string{{EnvUsername: "u"}, {EnvPassword: "p"}} {
		_, err := Parse(strings.NewReader(`{`+ep+`}`), env(m))
		if err == nil || !strings.Contains(err.Error(), "set both") {
			t.Errorf("%v: %v", m, err)
		}
	}
}

func TestParseReadError(t *testing.T) {
	if _, err := Parse(failingReader{}, env(nil)); err == nil || err.Error() != "read failed" {
		t.Fatalf("err = %v", err)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.json")
	if err := os.WriteFile(path, []byte(`{`+ep+`}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvUsername, "user")
	t.Setenv(EnvPassword, "secret")
	c, err := Load(path)
	if err != nil || c.Username != "user" || c.Password != "secret" {
		t.Fatalf("Load = %+v, %v", c, err)
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
}

// TestTemplate makes sure the shipped configuration template stays valid.
func TestTemplate(t *testing.T) {
	t.Setenv(EnvUsername, "user")
	t.Setenv(EnvPassword, "secret")
	c, err := Load("../../shardshim.template.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.ClusterEndpoints) == 0 || len(c.ShardedCollections) == 0 {
		t.Fatalf("template has no clusters or sharded collections: %+v", c)
	}
}
