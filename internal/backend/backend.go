// Package backend connects the shim to shard replica sets using the official
// MongoDB Go driver, which provides authentication, connection pooling,
// replica set monitoring and primary failover handling.
package backend

import (
	"context"
	"errors"
	"fmt"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Config describes one shard.
type Config struct {
	Name string
	URI  string
	// Username and Password, when set, override credentials in URI.
	Username string
	Password string
	// AppName is reported to the shard in the connection handshake.
	AppName string
	// MinPoolSize and MaxPoolSize, when MaxPoolSize is set, size the
	// connection pool and override pool size options in URI.
	MinPoolSize int
	MaxPoolSize int
}

// Shard is a connected shard replica set. It implements router.Backend.
type Shard struct {
	name   string
	client *mongo.Client
}

var _ router.Backend = (*Shard)(nil)

// Connect connects to a shard and verifies the connection with a ping to the
// primary.
func Connect(ctx context.Context, cfg Config) (*Shard, error) {
	opts := options.Client().ApplyURI(cfg.URI).SetAppName(cfg.AppName)
	if cfg.MaxPoolSize > 0 {
		opts.SetMinPoolSize(uint64(cfg.MinPoolSize)).SetMaxPoolSize(uint64(cfg.MaxPoolSize))
	}
	if cfg.Username != "" || cfg.Password != "" {
		cred := options.Credential{}
		if opts.Auth != nil {
			cred = *opts.Auth
		}
		cred.Username, cred.Password, cred.PasswordSet = cfg.Username, cfg.Password, true
		opts.SetAuth(cred)
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("shard %s: %w", cfg.Name, err)
	}
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("shard %s: cannot reach primary: %w", cfg.Name, err)
	}
	return &Shard{name: cfg.Name, client: client}, nil
}

// Name returns the shard name.
func (s *Shard) Name() string { return s.name }

// Close disconnects from the shard.
func (s *Shard) Close(ctx context.Context) error { return s.client.Disconnect(ctx) }

// RunCommand runs cmd and returns the server's reply. The driver does not
// retry RunCommand, so a write is sent at most once.
func (s *Shard) RunCommand(ctx context.Context, db string, cmd bsoncore.Document, rp *readpref.ReadPref) (bsoncore.Document, error) {
	raw, err := s.client.Database(db).RunCommand(ctx, bson.Raw(cmd), options.RunCmd().SetReadPreference(rp)).Raw()
	if len(raw) > 0 {
		// A reply was received. For {ok: 0} replies and write errors the
		// driver also returns an error, but the reply is relayed as-is.
		return bsoncore.Document(raw), nil
	}
	return nil, transport(err)
}

// Find runs a command that returns a cursor: find or aggregate. If the first
// batch does not hold the complete result, the cursor is killed on the
// server that owns it and router.ErrCursorNotExhausted is returned.
func (s *Shard) Find(ctx context.Context, db, ns string, cmd bsoncore.Document, rp *readpref.ReadPref) (bsoncore.Document, error) {
	cur, err := s.client.Database(db).RunCommandCursor(ctx, bson.Raw(cmd), options.RunCmd().SetReadPreference(rp))
	if err != nil {
		var ce mongo.CommandError
		if errors.As(err, &ce) && len(ce.Raw) > 0 {
			return bsoncore.Document(ce.Raw), nil
		}
		return nil, transport(err)
	}
	defer cur.Close(context.WithoutCancel(ctx))
	ab := bsoncore.NewArrayBuilder()
	for range cur.RemainingBatchLength() {
		// Documents of the first batch are already buffered: no getMore.
		cur.Next(ctx)
		ab.AppendDocument(cur.Current)
	}
	if cur.ID() != 0 {
		// The server keeps a cursor open when the first batch is exactly
		// full, even if nothing is left. Ask for one more document: if the
		// cursor turns out to be exhausted the result is complete.
		cur.SetBatchSize(1)
		if cur.Next(ctx) || cur.Err() != nil {
			return nil, router.ErrCursorNotExhausted
		}
	}
	return bsoncore.NewDocumentBuilder().
		StartDocument("cursor").
		AppendArray("firstBatch", ab.Build()).
		AppendInt64("id", 0).
		AppendString("ns", ns).
		FinishDocument().
		AppendDouble("ok", 1).
		Build(), nil
}

// transport classifies an error for which no server reply exists.
func transport(err error) *mongoerr.Error {
	if mongo.IsTimeout(err) {
		return mongoerr.New(mongoerr.CodeNetworkTimeout, "timed out: %v", err)
	}
	return mongoerr.New(mongoerr.CodeHostUnreachable, "unavailable: %v", err)
}
