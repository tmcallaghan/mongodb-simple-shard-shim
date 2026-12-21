package testutil

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// script writes an executable shell script and returns its path.
func script(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "mongod")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestStartAndStop(t *testing.T) {
	t.Setenv(EnvShardURIs, "")
	c, err := Start(1)
	if err != nil {
		t.Fatal(err)
	}
	client, err := mongo.Connect(c.ClientOptions(c.URIs[0]))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Ping(context.Background(), readpref.Primary()); err != nil {
		t.Fatal(err)
	}
	client.Disconnect(context.Background())
	dir := c.sets[0].dir
	c.Stop()
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("data directory not removed: %v", err)
	}
}

func TestExternalShards(t *testing.T) {
	t.Setenv(EnvShardURIs, "mongodb://a,mongodb://b")
	t.Setenv("MONGO_3S_USERNAME", "u")
	t.Setenv("MONGO_3S_PASSWORD", "p")
	c, err := Start(2)
	if err != nil || !c.External || len(c.URIs) != 2 || c.Username != "u" || c.Password != "p" {
		t.Fatalf("%+v %v", c, err)
	}
	if o := c.ClientOptions("mongodb://a"); o.Auth == nil || o.Auth.Username != "u" {
		t.Fatalf("auth not applied: %+v", o.Auth)
	}
	if _, err := Start(3); err == nil || !strings.Contains(err.Error(), "need 3") {
		t.Fatalf("too few: %v", err)
	}
	c.Stop() // no local processes: no-op
}

func TestMongodPath(t *testing.T) {
	t.Setenv(EnvMongod, "/custom/mongod")
	if p, err := MongodPath(); err != nil || p != "/custom/mongod" {
		t.Fatalf("env: %q %v", p, err)
	}
	t.Setenv(EnvMongod, "")
	bin := t.TempDir()
	os.WriteFile(filepath.Join(bin, "mongod"), []byte("#!/bin/sh\n"), 0o755)
	t.Setenv("PATH", bin)
	if p, err := MongodPath(); err != nil || p != filepath.Join(bin, "mongod") {
		t.Fatalf("PATH: %q %v", p, err)
	}
	home := t.TempDir()
	os.MkdirAll(filepath.Join(home, ".local", "mongodb", "bin"), 0o755)
	os.WriteFile(filepath.Join(home, ".local", "mongodb", "bin", "mongod"), []byte("#!/bin/sh\n"), 0o755)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("HOME", home)
	if p, err := MongodPath(); err != nil || p != filepath.Join(home, ".local", "mongodb", "bin", "mongod") {
		t.Fatalf("home: %q %v", p, err)
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvShardURIs, "")
	if _, err := Start(1); err == nil || !strings.Contains(err.Error(), "make mongod") {
		t.Fatalf("not found: %v", err)
	}
}

func TestStartFailures(t *testing.T) {
	t.Setenv(EnvShardURIs, "")
	t.Setenv(EnvMongod, filepath.Join(t.TempDir(), "missing"))
	if _, err := Start(2); err == nil || !strings.Contains(err.Error(), "starting") {
		t.Fatalf("missing binary: %v", err)
	}

	// A process that never becomes a replica set member.
	old := StartTimeout
	StartTimeout = 300 * time.Millisecond
	t.Cleanup(func() { StartTimeout = old })
	if _, err := StartReplicaSet(script(t, "exec sleep 30"), "rs"); err == nil || !strings.Contains(err.Error(), "did not start") {
		t.Fatalf("no primary: %v", err)
	}

	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
	if _, err := StartReplicaSet("mongod", "rs"); err == nil {
		t.Fatal("unwritable temp dir accepted")
	}
}

func TestStopKillsStubbornProcess(t *testing.T) {
	oldStart, oldStop := StartTimeout, StopTimeout
	StartTimeout, StopTimeout = 200*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { StartTimeout, StopTimeout = oldStart, oldStop })
	start := time.Now()
	// The script ignores SIGTERM, so Stop (called on the start failure) has
	// to kill it.
	if _, err := StartReplicaSet(script(t, "trap '' TERM\nwhile true; do sleep 0.05; done"), "rs"); err == nil {
		t.Fatal("expected start failure")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("Stop did not kill the process promptly")
	}
}

func TestStartReferenceStandalone(t *testing.T) {
	t.Setenv(EnvShardURIs, "")
	t.Setenv(EnvReferenceURI, "")
	r, err := StartReference()
	if err != nil {
		t.Fatal(err)
	}
	if r.External || !strings.Contains(r.URI, "directConnection=true") {
		t.Fatalf("%+v", r)
	}
	client, err := mongo.Connect(r.ClientOptions())
	if err != nil {
		t.Fatal(err)
	}
	var hello bson.M
	if err := client.Database("admin").RunCommand(context.Background(), bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatal(err)
	}
	if hello["isWritablePrimary"] != true {
		t.Fatalf("not writable: %v", hello)
	}
	if _, ok := hello["setName"]; ok {
		t.Fatalf("reference is a replica set member, want a standalone: %v", hello)
	}
	client.Disconnect(context.Background())
	dir := r.mongod.dir
	r.Stop()
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("data directory not removed: %v", err)
	}
}

func TestExternalReference(t *testing.T) {
	t.Setenv(EnvReferenceURI, "mongodb://ref")
	t.Setenv("MONGO_3S_USERNAME", "u")
	t.Setenv("MONGO_3S_PASSWORD", "p")
	r, err := StartReference()
	if err != nil || !r.External || r.URI != "mongodb://ref" || r.Username != "u" || r.Password != "p" {
		t.Fatalf("%+v %v", r, err)
	}
	if o := r.ClientOptions(); o.Auth == nil || o.Auth.Username != "u" {
		t.Fatalf("auth not applied: %+v", o.Auth)
	}
	r.Stop() // no local process: no-op

	t.Setenv("MONGO_3S_USERNAME", "")
	if r, _ := StartReference(); r.ClientOptions().Auth != nil {
		t.Fatal("auth set without credentials")
	}
}

func TestStartReferenceFailures(t *testing.T) {
	t.Setenv(EnvReferenceURI, "")
	t.Setenv(EnvShardURIs, "mongodb://a")
	if _, err := StartReference(); err == nil || !strings.Contains(err.Error(), EnvReferenceURI) {
		t.Fatalf("external shards with a local reference: %v", err)
	}
	t.Setenv(EnvShardURIs, "")
	t.Setenv(EnvMongod, "")
	t.Setenv("PATH", t.TempDir())
	t.Setenv("HOME", t.TempDir())
	if _, err := StartReference(); err == nil || !strings.Contains(err.Error(), "make mongod") {
		t.Fatalf("no mongod: %v", err)
	}
	t.Setenv(EnvMongod, filepath.Join(t.TempDir(), "missing"))
	if _, err := StartReference(); err == nil || !strings.Contains(err.Error(), "starting") {
		t.Fatalf("missing binary: %v", err)
	}
	old := StartTimeout
	StartTimeout = 300 * time.Millisecond
	t.Cleanup(func() { StartTimeout = old })
	if _, err := StartStandalone(script(t, "exec sleep 30"), "ref"); err == nil ||
		!strings.Contains(err.Error(), "standalone mongod ref did not start") {
		t.Fatalf("never ready: %v", err)
	}
}
