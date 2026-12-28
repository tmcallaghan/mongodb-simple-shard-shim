package router

import (
	"context"
	"sync"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// shardReply is the outcome of a command that fanout sent to one shard.
type shardReply struct {
	shard int     // index into Router.shards
	b     Backend // the shard; b.Name() names it in errors
	// reply is the shard's reply, which may be an {ok: 0} error reply. It
	// is nil when err is set.
	reply bsoncore.Document
	// err is set when no reply was received: a transport error or the
	// backend timeout, converted by transportError so that it names the
	// shard.
	err *mongoerr.Error
	// cause is the backend's original error, for example
	// ErrCursorNotExhausted from Backend.Find.
	cause error
}

// failed reports whether the shard returned no reply or an {ok: 0} reply.
func (s *shardReply) failed() bool { return s.err != nil || !bsonutil.IsOK(s.reply) }

// fanout runs send on every shard in parallel and returns each shard's
// outcome, indexed by shard. send runs one command on one backend, usually
// with Backend.RunCommand (see runOnAll) or, for commands that return a
// cursor, Backend.Find. ctx should come from backendContext, so that the
// backend timeout is reported as NetworkTimeout and covers all the
// commands of one client request.
func (r *Router) fanout(ctx context.Context, what string,
	send func(ctx context.Context, b Backend) (bsoncore.Document, error)) []shardReply {
	out := make([]shardReply, len(r.shards))
	var wg sync.WaitGroup
	for i, b := range r.shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := shardReply{shard: i, b: b}
			reply, err := send(ctx, b)
			if err != nil {
				r.opts.Logger.Warn("shard command failed", "shard", b.Name(), "cmd", what, "error", err)
				res.err, res.cause = r.transportError(ctx, b, err), err
			} else {
				res.reply = reply
			}
			out[i] = res
		}()
	}
	wg.Wait()
	return out
}

// runOnAll sends cmd to database db on every shard in parallel (see
// fanout). cmd is sent as is: strip client-only fields with forwardable.
func (r *Router) runOnAll(ctx context.Context, db string, cmd bsoncore.Document, rp *readpref.ReadPref) []shardReply {
	return r.fanout(ctx, bsonutil.FirstKey(cmd), func(ctx context.Context, b Backend) (bsoncore.Document, error) {
		return b.RunCommand(ctx, db, cmd, rp)
	})
}

// failureOf returns the client reply for the first failed shard, in shard
// order, or nil if every shard succeeded. An error reply from the first
// shard is relayed as it is (see relay): option errors, which every shard
// reports identically, then look exactly like a single server's. Errors
// from the other shards, and transport errors, name the shard.
func failureOf(results []shardReply) bsoncore.Document {
	for i := range results {
		res := &results[i]
		switch {
		case !res.failed():
			continue
		case res.err != nil:
			return res.err.Document()
		case res.shard == 0:
			return relay(res.b, res.reply)
		}
		code, codeName, msg := errorFields(res.reply)
		if stateChangeCodes[code] {
			return relay(res.b, res.reply) // neutralized; names the shard
		}
		if code == 0 {
			code = mongoerr.CodeInternalError
		}
		if codeName == "" {
			codeName = mongoerr.CodeName(code)
		}
		return bsoncore.NewDocumentBuilder().
			AppendDouble("ok", 0).
			AppendString("errmsg", "shard "+res.b.Name()+": "+msg).
			AppendInt32("code", code).
			AppendString("codeName", codeName).
			Build()
	}
	return nil
}
