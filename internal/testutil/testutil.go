// Package testutil starts throw-away single-node mongod replica sets for
// integration tests, or points tests at externally provided shards.
//
// Tests use real shards in one of two ways:
//
//   - By default, n local replica sets are started from the mongod binary
//     found in $SHARDSHIM_MONGOD, $PATH or ~/.local/mongodb/bin (see
//     "make mongod").
//   - If $SHARDSHIM_TEST_SHARD_URIS is set (comma-separated connection
//     strings without credentials, for example DocumentDB clusters), those
//     are used instead, authenticating with $MONGO_3S_USERNAME and
//     $MONGO_3S_PASSWORD.
package testutil

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Environment variables understood by the package.
const (
	EnvMongod    = "SHARDSHIM_MONGOD"
	EnvShardURIs = "SHARDSHIM_TEST_SHARD_URIS"
)

// StartTimeout bounds how long a replica set may take to elect a primary.
var StartTimeout = 60 * time.Second

// StopTimeout is how long Stop waits after SIGTERM before killing mongod.
var StopTimeout = 10 * time.Second

// ReplicaSet is a running single-node replica set.
type ReplicaSet struct {
	URI  string
	Name string
	cmd  *exec.Cmd
	dir  string
}

// Cluster is a set of shards for a test run.
type Cluster struct {
	URIs []string
	// Username and Password are the credentials for external shards,
	// taken from $MONGO_3S_USERNAME and $MONGO_3S_PASSWORD.
	Username string
	Password string
	External bool
	sets     []*ReplicaSet
}

// MongodPath locates the mongod binary.
func MongodPath() (string, error) {
	if p := os.Getenv(EnvMongod); p != "" {
		return p, nil
	}
	if p, err := exec.LookPath("mongod"); err == nil {
		return p, nil
	}
	home, _ := os.UserHomeDir()
	p := filepath.Join(home, ".local", "mongodb", "bin", "mongod")
	if _, err := os.Stat(p); err == nil {
		return p, nil
	}
	return "", fmt.Errorf("mongod not found: set %s, add mongod to PATH, or run 'make mongod'; "+
		"alternatively set %s to existing shards", EnvMongod, EnvShardURIs)
}

// Start returns n shards: the external ones from $SHARDSHIM_TEST_SHARD_URIS
// (which must list at least n), or n freshly started local replica sets.
func Start(n int) (*Cluster, error) {
	if env := os.Getenv(EnvShardURIs); env != "" {
		uris := strings.Split(env, ",")
		if len(uris) < n {
			return nil, fmt.Errorf("%s lists %d shards, need %d", EnvShardURIs, len(uris), n)
		}
		return &Cluster{URIs: uris[:n], External: true,
			Username: os.Getenv("MONGO_3S_USERNAME"), Password: os.Getenv("MONGO_3S_PASSWORD")}, nil
	}
	path, err := MongodPath()
	if err != nil {
		return nil, err
	}
	c := &Cluster{}
	for i := range n {
		rs, err := StartReplicaSet(path, fmt.Sprintf("shimtest%d", i))
		if err != nil {
			c.Stop()
			return nil, err
		}
		c.sets = append(c.sets, rs)
		c.URIs = append(c.URIs, rs.URI)
	}
	return c, nil
}

// Stop terminates the local replica sets and removes their data.
func (c *Cluster) Stop() {
	for _, rs := range c.sets {
		rs.Stop()
	}
}

// ClientOptions returns driver options for connecting directly to uri with
// the cluster's credentials.
func (c *Cluster) ClientOptions(uri string) *options.ClientOptions {
	o := options.Client().ApplyURI(uri)
	if c.Username != "" {
		o.SetAuth(options.Credential{Username: c.Username, Password: c.Password})
	}
	return o
}

// StartReplicaSet starts mongod at path as a single-node replica set named
// name on a free local port and waits for it to become primary.
func StartReplicaSet(path, name string) (*ReplicaSet, error) {
	dir, err := os.MkdirTemp("", "shardshim-"+name+"-")
	if err != nil {
		return nil, err
	}
	port := FreePort()
	rs := &ReplicaSet{Name: name, dir: dir, URI: fmt.Sprintf("mongodb://127.0.0.1:%d/?replicaSet=%s", port, name)}
	rs.cmd = exec.Command(path, "--replSet", name, "--port", fmt.Sprint(port), "--bind_ip", "127.0.0.1",
		"--dbpath", dir, "--logpath", filepath.Join(dir, "mongod.log"), "--wiredTigerCacheSizeGB", "0.25",
		"--setParameter", "diagnosticDataCollectionEnabled=false")
	rs.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := rs.cmd.Start(); err != nil {
		os.RemoveAll(dir)
		return nil, fmt.Errorf("starting %s: %w", path, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), StartTimeout)
	defer cancel()
	if err := initiate(ctx, port, name); err != nil {
		rs.Stop()
		return nil, fmt.Errorf("replica set %s did not start: %w (log: %s)", name, err, filepath.Join(dir, "mongod.log"))
	}
	return rs, nil
}

func initiate(ctx context.Context, port int, name string) error {
	client, _ := mongo.Connect(options.Client().
		ApplyURI(fmt.Sprintf("mongodb://127.0.0.1:%d/?directConnection=true", port)).
		SetServerSelectionTimeout(time.Second))
	defer client.Disconnect(context.Background())
	admin := client.Database("admin")
	cfg := bson.D{{Key: "_id", Value: name}, {Key: "members", Value: bson.A{
		bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: fmt.Sprintf("127.0.0.1:%d", port)}},
	}}}
	initiated := false
	for {
		if !initiated {
			err := admin.RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: cfg}}).Err()
			initiated = err == nil
		}
		if initiated {
			var hello struct {
				IsWritablePrimary bool `bson:"isWritablePrimary"`
			}
			if admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello) == nil && hello.IsWritablePrimary {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Stop terminates mongod and removes its data directory.
func (rs *ReplicaSet) Stop() {
	rs.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		rs.cmd.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(StopTimeout):
		rs.cmd.Process.Kill()
		<-done
	}
	os.RemoveAll(rs.dir)
}

// FreePort returns a TCP port that was free a moment ago.
func FreePort() int {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}
