// Package router implements command handling: the mongos-style handshake,
// routing of find/aggregate/insert/update/delete to shards, and the
// descriptive rejection of everything shardshim v1 does not support.
package router

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/shardkey"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/tag"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Limits advertised to clients in the hello reply. They match mongos.
const (
	MaxBSONObjectSize   = 16 * 1024 * 1024
	MaxMessageSizeBytes = 48_000_000
	MaxWriteBatchSize   = 100_000
	// MaxWireVersion is the highest wire protocol version advertised to
	// clients (MongoDB 7.0).
	MaxWireVersion = 21
	// CompatibleServerVersion is the MongoDB version reported by buildInfo.
	CompatibleServerVersion = "7.0.0"
)

// ReservedDatabase is the database on every shard that holds the shim's
// topology marker. Client commands cannot read or write it through the shim.
const ReservedDatabase = "shardshim_meta"

// ErrCursorNotExhausted is returned by Backend.Find when the backend's first
// batch did not contain the complete result. The backend closes the cursor
// before returning it.
var ErrCursorNotExhausted = errors.New("the first batch did not hold the complete result")

// Backend is a shard replica set.
type Backend interface {
	// Name is the shard name used in logs and error messages.
	Name() string
	// RunCommand runs cmd on database db. It returns the server's reply
	// (which may be an {ok: 0} error reply) or, if no reply was received, an
	// error, preferably a *mongoerr.Error.
	RunCommand(ctx context.Context, db string, cmd bsoncore.Document, rp *readpref.ReadPref) (bsoncore.Document, error)
	// Find runs a command that returns a cursor (find or aggregate) and
	// returns a reply of the form {cursor: {firstBatch: [...], id: 0, ns},
	// ok: 1}, the server's error reply, ErrCursorNotExhausted, or a
	// transport error.
	Find(ctx context.Context, db, ns string, cmd bsoncore.Document, rp *readpref.ReadPref) (bsoncore.Document, error)
}

// Options configures a Router.
type Options struct {
	// ShardKeys maps sharded namespaces ("db.coll") to their shard key.
	ShardKeys map[string]string
	// Timeout bounds the backend work for a single client command.
	Timeout time.Duration
	// IndexBuildTimeout bounds the backend work for a single createIndexes
	// command, unless the command sets maxTimeMS; defaults to
	// DefaultIndexBuildTimeout.
	IndexBuildTimeout time.Duration
	// Logger receives diagnostic logs.
	Logger *slog.Logger
	// Version is the shim version reported in buildInfo.
	Version string
	// MaxBatchBytes caps the size of the operations array in a write
	// command sent to a shard; larger batches are split. Defaults to
	// MaxBSONObjectSize.
	MaxBatchBytes int
	// Now returns the current time; defaults to time.Now.
	Now func() time.Time
	// Host is reported as the host of the documents that $collStats
	// returns for sharded collections, which combine every shard's
	// statistics; defaults to "shardshim".
	Host string
}

// Router routes client commands to shards.
type Router struct {
	shards []Backend
	opts   Options
	// databases maps the lower-cased name of every database that holds a
	// sharded collection (and of ReservedDatabase) to its configured case.
	databases map[string]string
}

// Request is a client command.
type Request struct {
	// Command is the command document, with OP_MSG document sequences
	// already merged in.
	Command bsoncore.Document
	// DB is the target database for legacy OP_QUERY commands; OP_MSG
	// commands carry it in $db.
	DB string
	// ConnID identifies the client connection.
	ConnID int64
	// RemoteAddr is the client's address.
	RemoteAddr string
}

// New returns a router for shards. shards[0] is "cluster 1", which holds all
// unsharded collections.
func New(shards []Backend, opts Options) *Router {
	if opts.MaxBatchBytes <= 0 {
		opts.MaxBatchBytes = MaxBSONObjectSize
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Timeout <= 0 {
		opts.Timeout = time.Minute
	}
	if opts.IndexBuildTimeout <= 0 {
		opts.IndexBuildTimeout = DefaultIndexBuildTimeout
	}
	if opts.Host == "" {
		opts.Host = "shardshim"
	}
	dbs := map[string]string{strings.ToLower(ReservedDatabase): ReservedDatabase}
	for ns := range opts.ShardKeys {
		db, _, _ := strings.Cut(ns, ".")
		dbs[strings.ToLower(db)] = db
	}
	return &Router{shards: shards, opts: opts, databases: dbs}
}

// checkDatabase rejects the reserved database and names that differ only in
// case from a database holding sharded collections. MongoDB does not allow
// two databases whose names differ only in case on one server, and routing
// such a name as unsharded would send it to the wrong place.
func (r *Router) checkDatabase(db string) *mongoerr.Error {
	actual, ok := r.databases[strings.ToLower(db)]
	switch {
	case !ok:
		return nil
	case actual == ReservedDatabase:
		return mongoerr.New(mongoerr.CodeInvalidNamespace,
			"database %s is reserved for shardshim's topology metadata", ReservedDatabase)
	case actual != db:
		return mongoerr.New(mongoerr.CodeInvalidNamespace,
			"database name %q differs only in case from %q, which holds sharded collections; MongoDB database "+
				"names must not differ only in case", db, actual)
	}
	return nil
}

// Handle executes a command and returns its reply. It never fails: errors are
// returned as MongoDB {ok: 0} error replies.
func (r *Router) Handle(ctx context.Context, req Request) bsoncore.Document {
	start := r.opts.Now()
	reply, err := r.handle(ctx, req)
	if err != nil {
		r.opts.Logger.Debug("command rejected", "conn", req.ConnID, "cmd", bsonutil.FirstKey(req.Command),
			"code", err.Code, "error", err.Message)
		return err.Document()
	}
	r.opts.Logger.Debug("command", "conn", req.ConnID, "cmd", bsonutil.FirstKey(req.Command),
		"duration", r.opts.Now().Sub(start))
	return reply
}

func (r *Router) handle(ctx context.Context, req Request) (bsoncore.Document, *mongoerr.Error) {
	cmd := req.Command
	name := bsonutil.FirstKey(cmd)
	if name == "" {
		return nil, mongoerr.New(mongoerr.CodeFailedToParse, "empty command document")
	}
	db := req.DB
	if v, ok := bsonutil.Lookup(cmd, "$db"); ok {
		if v.Type != bsoncore.TypeString {
			return nil, mongoerr.New(mongoerr.CodeTypeMismatch, "$db must be a string, got %s", v.Type)
		}
		db = v.StringValue()
	}
	if db == "" {
		return nil, mongoerr.New(mongoerr.CodeFailedToParse, "command %q is missing the $db field", name)
	}
	if err := checkSessionFields(cmd); err != nil {
		return nil, err
	}

	switch name {
	case "find", "aggregate", "insert", "update", "delete", "dbStats", "dbstats", "collStats", "collstats", "listIndexes",
		"createIndexes", "dropIndexes":
		if err := r.checkDatabase(db); err != nil {
			return nil, err
		}
		if err := checkDuplicates(cmd, name); err != nil {
			return nil, err
		}
	}

	// Every command handled here (anything not rejected with CommandNotFound
	// or CommandNotSupported) must be covered by the differential tests in
	// test/differential and listed in their coveredCommands; new options and
	// operators of a handled command need differential cases too.
	switch name {
	case "hello", "isMaster", "ismaster":
		return r.hello(name, cmd, req), nil
	case "ping":
		return okReply(), nil
	case "buildInfo", "buildinfo":
		return r.buildInfo(), nil
	case "whatsmyuri":
		return bsoncore.NewDocumentBuilder().AppendString("you", req.RemoteAddr).AppendDouble("ok", 1).Build(), nil
	case "endSessions":
		// The shim never advertises sessions, so there is nothing to end.
		return okReply(), nil
	case "find":
		return r.find(ctx, db, cmd)
	case "insert":
		return r.insert(ctx, db, cmd)
	case "update":
		return r.update(ctx, db, cmd)
	case "delete":
		return r.delete(ctx, db, cmd)
	case "aggregate":
		return r.aggregate(ctx, db, cmd)
	case "dbStats", "dbstats":
		return r.dbStats(ctx, db, cmd)
	case "collStats", "collstats":
		return r.collStats(ctx, db, cmd)
	case "listIndexes":
		return r.listIndexes(ctx, db, cmd)
	case "createIndexes":
		return r.createIndexes(ctx, db, cmd)
	case "dropIndexes":
		return r.dropIndexes(ctx, db, cmd)
	case "getMore", "killCursors":
		return nil, mongoerr.Unsupported(mongoerr.CodeCommandNotSupported, mongoerr.IssueCursors,
			"cursors (%s); every find must return its complete result in the first batch", name)
	case "commitTransaction", "abortTransaction":
		return nil, transactionsError(name)
	case "saslStart", "saslContinue", "authenticate", "logout":
		return nil, mongoerr.Unsupported(mongoerr.CodeCommandNotSupported, mongoerr.IssueAuth,
			"authentication of client connections (%s); connect to the shim without credentials. The shim "+
				"authenticates to the shards with the credentials in its configuration file", name)
	}
	return nil, mongoerr.New(mongoerr.CodeCommandNotFound,
		"no such command: '%s'. shardshim v1 supports: find, aggregate, insert, update, delete, dbStats, "+
			"collStats, listIndexes, createIndexes, dropIndexes, hello, isMaster, ping, buildInfo, whatsmyuri, endSessions", name)
}

// checkDuplicates rejects a command routed to a shard that contains a
// top-level field more than once, as MongoDB does. The shim validates the
// first occurrence of a field, but Amazon DocumentDB accepts duplicated
// fields and uses the last one (or, for the operations array of a write,
// all of them), which would execute something the shim never checked.
func checkDuplicates(cmd bsoncore.Document, name string) *mongoerr.Error {
	key, dup := bsonutil.Duplicate(cmd)
	if !dup {
		return nil
	}
	switch name {
	case "find":
		name = "FindCommandRequest" // MongoDB's name for the find command in this error
	case "dbstats", "collstats":
		// MongoDB names the command dbStats or collStats in this error,
		// whatever the spelling.
		name = strings.Replace(name, "stats", "Stats", 1)
	}
	return duplicateError(name + "." + key)
}

// duplicateError is MongoDB's error for a duplicated field at path.
func duplicateError(path string) *mongoerr.Error {
	return mongoerr.New(mongoerr.CodeIDLDuplicateField, "BSON field '%s' is a duplicate field", path)
}

func transactionsError(what string) *mongoerr.Error {
	return mongoerr.Unsupported(mongoerr.CodeCommandNotSupported, 0,
		"transactions (%s); a transaction that spans shards would require a two-phase commit protocol", what)
}

func checkSessionFields(cmd bsoncore.Document) *mongoerr.Error {
	for _, f := range []string{"startTransaction", "autocommit"} {
		if _, ok := bsonutil.Lookup(cmd, f); ok {
			return transactionsError(f)
		}
	}
	if _, ok := bsonutil.Lookup(cmd, "txnNumber"); ok {
		return mongoerr.Unsupported(mongoerr.CodeInvalidOptions, 0,
			"retryable writes or transactions (txnNumber); connect with retryWrites=false")
	}
	if _, ok := bsonutil.Lookup(cmd, "lsid"); ok {
		return mongoerr.Unsupported(mongoerr.CodeInvalidOptions, 0,
			"logical sessions (lsid); the shim does not advertise session support, so drivers should not send "+
				"lsid unless an explicit session was started")
	}
	return nil
}

func okReply() bsoncore.Document {
	return bsoncore.NewDocumentBuilder().AppendDouble("ok", 1).Build()
}

// hello answers hello/isMaster the way mongos does. The "isdbgrid" msg makes
// drivers treat the shim as a router instead of discovering a replica set.
// logicalSessionTimeoutMinutes is deliberately omitted: without it, drivers
// do not attach sessions, retryable writes or transactions to commands.
func (r *Router) hello(name string, cmd bsoncore.Document, req Request) bsoncore.Document {
	b := bsoncore.NewDocumentBuilder()
	if name == "hello" {
		b.AppendBoolean("isWritablePrimary", true)
	} else {
		b.AppendBoolean("ismaster", true)
	}
	if v, ok := bsonutil.Lookup(cmd, "helloOk"); ok {
		if t, _ := bsonutil.AsBool(v); t {
			b.AppendBoolean("helloOk", true)
		}
	}
	return b.AppendString("msg", "isdbgrid").
		AppendInt32("maxBsonObjectSize", MaxBSONObjectSize).
		AppendInt32("maxMessageSizeBytes", MaxMessageSizeBytes).
		AppendInt32("maxWriteBatchSize", MaxWriteBatchSize).
		AppendDateTime("localTime", r.opts.Now().UnixMilli()).
		AppendInt32("connectionId", int32(req.ConnID&0x7FFFFFFF)).
		AppendInt32("minWireVersion", 0).
		AppendInt32("maxWireVersion", MaxWireVersion).
		AppendBoolean("readOnly", false).
		AppendDouble("ok", 1).
		Build()
}

func (r *Router) buildInfo() bsoncore.Document {
	arr := bsoncore.NewArrayBuilder().AppendInt32(7).AppendInt32(0).AppendInt32(0).AppendInt32(0).Build()
	return bsoncore.NewDocumentBuilder().
		AppendString("version", CompatibleServerVersion).
		AppendArray("versionArray", arr).
		AppendString("gitVersion", "shardshim").
		AppendString("shardshimVersion", r.opts.Version).
		AppendArray("modules", bsoncore.NewArrayBuilder().Build()).
		AppendInt32("bits", 64).
		AppendBoolean("debug", false).
		AppendInt32("maxBsonObjectSize", MaxBSONObjectSize).
		AppendDouble("ok", 1).
		Build()
}

// collection returns the collection named by the command's first field and
// its namespace.
func collection(cmd bsoncore.Document, db string) (string, string, *mongoerr.Error) {
	e := bsonutil.Elements(cmd)[0]
	v := e.Value()
	if v.Type != bsoncore.TypeString || v.StringValue() == "" {
		return "", "", mongoerr.New(mongoerr.CodeFailedToParse,
			"the %s command requires a non-empty collection name string as its first field", e.Key())
	}
	return v.StringValue(), db + "." + v.StringValue(), nil
}

// forwarded lists top-level fields that are stripped from client commands
// before they are sent to a shard: the driver used to talk to the shard sets
// $db and $readPreference itself, and cluster times from the shim's clients
// are meaningless to the shards.
var forwardedStrip = map[string]bool{"$db": true, "$readPreference": true, "$clusterTime": true}

func forwardable(cmd bsoncore.Document) bsoncore.Document {
	return bsonutil.Filter(cmd, func(k string) bool { return !forwardedStrip[k] })
}

// replyStrip lists top-level reply fields that only make sense for a
// specific shard (cluster times, election ids, replication op times).
var replyStrip = map[string]bool{
	"operationTime": true, "electionId": true, "opTime": true, "lastCommittedOpTime": true, "topologyVersion": true,
}

// stateChangeCodes are the "not writable primary" and "node is recovering"
// error codes. Drivers react to them by marking the server they are
// connected to (the shim) as Unknown and, for shutdown codes, clearing their
// whole connection pool. Relayed verbatim, one shard's failover would
// therefore disrupt all of a client's traffic to every shard, so the shim
// reports them with a neutral code instead.
var stateChangeCodes = map[int32]bool{
	10107: true, // NotWritablePrimary
	13435: true, // NotPrimaryNoSecondaryOk
	13436: true, // NotPrimaryOrSecondary
	11602: true, // InterruptedDueToReplStateChange
	189:   true, // PrimarySteppedDown
	91:    true, // ShutdownInProgress
	11600: true, // InterruptedAtShutdown
	10058: true, // LegacyNotPrimary
}

// errorFields returns the code, code name and message of an error document
// (a reply or a writeConcernError).
func errorFields(d bsoncore.Document) (int32, string, string) {
	v, _ := bsonutil.Lookup(d, "code")
	code, _ := bsonutil.AsInt64(v)
	v, _ = bsonutil.Lookup(d, "codeName")
	name, _ := v.StringValueOK()
	v, _ = bsonutil.Lookup(d, "errmsg")
	msg, _ := v.StringValueOK()
	return int32(code), name, msg
}

// neutralWCE returns wce, or a WriteConcernFailed replacement if its code is
// a state-change code.
func neutralWCE(shard string, wce bsoncore.Document) bsoncore.Document {
	code, name, msg := errorFields(wce)
	if !stateChangeCodes[code] {
		return wce
	}
	return bsoncore.NewDocumentBuilder().
		AppendInt32("code", codeWriteConcernFailed).
		AppendString("codeName", "WriteConcernFailed").
		AppendString("errmsg", fmt.Sprintf("shard %s: %s (%s %d)", shard, msg, name, code)).
		Build()
}

const codeWriteConcernFailed = 64

// relay prepares a shard's reply for the client: shard-specific fields are
// removed and state-change error codes are neutralized.
func relay(b Backend, reply bsoncore.Document) bsoncore.Document {
	reply = stripReply(reply)
	if !bsonutil.IsOK(reply) {
		if code, name, msg := errorFields(reply); stateChangeCodes[code] {
			return mongoerr.New(mongoerr.CodeHostUnreachable, "shard %s is not available: %s (%s %d)",
				b.Name(), msg, name, code).Document()
		}
		return reply
	}
	v, ok := bsonutil.Lookup(reply, "writeConcernError")
	if !ok || v.Type != bsoncore.TypeEmbeddedDocument {
		return reply
	}
	wce := neutralWCE(b.Name(), v.Document())
	if string(wce) == string(v.Document()) {
		return reply
	}
	out := make([]byte, 0, len(reply)+len(wce))
	idx, out := bsoncore.AppendDocumentStart(out)
	for _, e := range bsonutil.Elements(reply) {
		if e.Key() == "writeConcernError" {
			out = bsoncore.AppendDocumentElement(out, "writeConcernError", wce)
		} else {
			out = append(out, e...)
		}
	}
	return bsonutil.EndDocument(out, idx)
}

func stripReply(reply bsoncore.Document) bsoncore.Document {
	return bsonutil.Filter(reply, func(k string) bool { return k == "" || (k[0] != '$' && !replyStrip[k]) })
}

func collationError(ns string) *mongoerr.Error {
	return mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
		"collation on sharded collection %s, because a collation can make the shard key match values that "+
			"live on other shards", ns)
}

func (r *Router) find(ctx context.Context, db string, cmd bsoncore.Document) (bsoncore.Document, *mongoerr.Error) {
	_, ns, err := collection(cmd, db)
	if err != nil {
		return nil, err
	}
	rp, err := readPreference(cmd)
	if err != nil {
		return nil, err
	}
	shard := 0
	if key, ok := r.opts.ShardKeys[ns]; ok {
		if _, has := bsonutil.Lookup(cmd, "collation"); has {
			return nil, collationError(ns)
		}
		filter := bsoncore.Document(emptyDocument)
		if v, has := bsonutil.Lookup(cmd, "filter"); has {
			if v.Type != bsoncore.TypeEmbeddedDocument {
				return nil, mongoerr.New(mongoerr.CodeTypeMismatch, "find filter must be a document, got %s", v.Type)
			}
			filter = v.Document()
		}
		c, kerr := shardkey.Equality(filter, ns, key)
		if kerr != nil {
			return nil, kerr
		}
		shard = shardkey.ShardFor(c, len(r.shards))
	}
	return r.cursorCommand(ctx, db, ns, shard, cmd, rp, "find", "set batchSize (and limit)")
}

// cursorCommand sends a find or aggregate command to a shard. The result
// must fit in the first batch: cursors are not supported. what names the
// operation and fix says how to make the result fit, in error messages.
func (r *Router) cursorCommand(ctx context.Context, db, ns string, shard int, cmd bsoncore.Document,
	rp *readpref.ReadPref, what, fix string) (bsoncore.Document, *mongoerr.Error) {
	ctx, cancel := r.backendContext(ctx)
	defer cancel()
	b := r.shards[shard]
	reply, ferr := b.Find(ctx, db, ns, forwardable(cmd), rp)
	if errors.Is(ferr, ErrCursorNotExhausted) {
		return nil, cursorNotExhausted(what, ns, fix)
	}
	if ferr != nil {
		return nil, r.transportError(ctx, b, ferr)
	}
	return relay(b, reply), nil
}

// cursorNotExhausted is the error for a result that does not fit in the
// first batch (see cursorCommand).
func cursorNotExhausted(what, ns, fix string) *mongoerr.Error {
	return mongoerr.Unsupported(mongoerr.CodeNotImplemented, mongoerr.IssueCursors,
		"results that do not fit in a single batch: the %s on %s returned more documents than the first "+
			"batch holds (101 documents by default, at most 16 MiB), so the shim closed the cursor. To "+
			"return the entire result in the first batch, %s large enough", what, ns, fix)
}

// backendTimeout is the cancellation cause of a context whose timeout for
// backend work expired. It describes the timeout, for error messages.
type backendTimeout struct{ what string }

func (t *backendTimeout) Error() string { return t.what }

// backendContext returns a context for backend work that is cancelled after
// Options.Timeout (see timeoutContext).
func (r *Router) backendContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return timeoutContext(ctx, r.opts.Timeout, "backend timeout of "+r.opts.Timeout.String())
}

// timeoutContext returns a context for backend work that is cancelled
// after d, with a *backendTimeout cause that describes the timeout as what.
// It deliberately has no deadline: given a deadline, the driver talking to
// the shard would add its own maxTimeMS to every command, duplicating the
// maxTimeMS that the client's driver may already have set (which the shard
// rejects). The client's maxTimeMS is forwarded unchanged and enforced by
// the shard.
func timeoutContext(ctx context.Context, d time.Duration, what string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(d, func() { cancel(&backendTimeout{what: what}) })
	return ctx, func() {
		timer.Stop()
		cancel(context.Canceled)
	}
}

// timedOut reports whether ctx was cancelled because its timeout for
// backend work expired (see timeoutContext).
func timedOut(ctx context.Context) bool {
	var t *backendTimeout
	return errors.As(context.Cause(ctx), &t)
}

// transportError converts an error from a backend into a *mongoerr.Error
// whose message names the shard.
func (r *Router) transportError(ctx context.Context, b Backend, err error) *mongoerr.Error {
	var t *backendTimeout
	if errors.As(context.Cause(ctx), &t) {
		return mongoerr.New(mongoerr.CodeNetworkTimeout, "shard %s: no reply within the %s", b.Name(), t.what)
	}
	var me *mongoerr.Error
	if errors.As(err, &me) {
		return mongoerr.New(me.Code, "shard %s: %s", b.Name(), me.Message)
	}
	return mongoerr.New(mongoerr.CodeInternalError, "shard %s: %v", b.Name(), err)
}

var emptyDocument = bsoncore.NewDocumentBuilder().Build()

// readPreference converts the client's $readPreference to a driver read
// preference. Writes always go to the primary regardless.
func readPreference(cmd bsoncore.Document) (*readpref.ReadPref, *mongoerr.Error) {
	v, ok := bsonutil.Lookup(cmd, "$readPreference")
	if !ok {
		return readpref.Primary(), nil
	}
	bad := func(format string, args ...any) (*readpref.ReadPref, *mongoerr.Error) {
		return nil, mongoerr.New(mongoerr.CodeFailedToParse, "invalid $readPreference: "+format, args...)
	}
	if v.Type != bsoncore.TypeEmbeddedDocument {
		return bad("must be a document, got %s", v.Type)
	}
	d := v.Document()
	mv, ok := bsonutil.Lookup(d, "mode")
	if !ok || mv.Type != bsoncore.TypeString {
		return bad("mode must be a string")
	}
	mode, merr := readpref.ModeFromString(mv.StringValue())
	if merr != nil {
		return bad("%v", merr)
	}
	var opts []readpref.Option
	if tv, ok := bsonutil.Lookup(d, "tags"); ok {
		if tv.Type != bsoncore.TypeArray {
			return bad("tags must be an array of documents")
		}
		var sets []tag.Set
		nonEmpty := false
		for _, sv := range bsonutil.Values(tv.Array()) {
			if sv.Type != bsoncore.TypeEmbeddedDocument {
				return bad("tags must be an array of documents")
			}
			var set tag.Set
			for _, e := range bsonutil.Elements(sv.Document()) {
				if e.Value().Type != bsoncore.TypeString {
					return bad("tag values must be strings")
				}
				set = append(set, tag.Tag{Name: e.Key(), Value: e.Value().StringValue()})
			}
			nonEmpty = nonEmpty || len(set) > 0
			sets = append(sets, set)
		}
		if nonEmpty {
			opts = append(opts, readpref.WithTagSets(sets...))
		}
	}
	if sv, ok := bsonutil.Lookup(d, "maxStalenessSeconds"); ok {
		secs, ok := bsonutil.AsInt64(sv)
		if !ok {
			return bad("maxStalenessSeconds must be an integer")
		}
		if secs > 0 {
			opts = append(opts, readpref.WithMaxStaleness(time.Duration(secs)*time.Second))
		}
	}
	rp, rerr := readpref.New(mode, opts...)
	if rerr != nil {
		return bad("%v", rerr)
	}
	return rp, nil
}
