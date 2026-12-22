// Package server accepts client connections and runs the request/reply loop
// of the MongoDB wire protocol, delegating command execution to a Handler.
package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/wire"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// codeUnsupportedOpQueryCommand is returned for OP_QUERY messages other than
// the connection handshake commands, as mongod does.
const codeUnsupportedOpQueryCommand = 352

// opQueryCommands are the commands accepted as legacy OP_QUERY messages on
// <db>.$cmd. Drivers send hello/isMaster this way before they know the server
// speaks OP_MSG. Older drivers, such as the MongoDB Java driver 3.x used by
// YCSB 0.17.0, also send buildInfo as OP_QUERY while connecting and treat
// the server as unusable if it fails. mongod 5.1+ rejects buildInfo over
// OP_QUERY; MongoDB 5.0 and earlier, and Amazon DocumentDB, accept it.
var opQueryCommands = map[string]bool{
	"hello": true, "isMaster": true, "ismaster": true, "buildInfo": true, "buildinfo": true,
}

const ioBufferSize = 64 * 1024

// Handler executes commands.
type Handler interface {
	Handle(ctx context.Context, req router.Request) bsoncore.Document
}

// Server is a MongoDB wire protocol server.
type Server struct {
	handler  Handler
	log      *slog.Logger
	maxConns int

	// AcceptRetryDelay is how long Serve waits after a failed Accept
	// (for example when file descriptors are exhausted) before retrying.
	AcceptRetryDelay time.Duration

	ctx    context.Context // cancelled when Shutdown gives up waiting
	cancel context.CancelFunc

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	closing  atomic.Bool
	wg       sync.WaitGroup

	connIDs    atomic.Int64
	requestIDs atomic.Int32
}

// New returns a server that executes commands with h and accepts at most
// maxConns concurrent connections.
func New(h Handler, log *slog.Logger, maxConns int) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		handler:          h,
		log:              log,
		maxConns:         maxConns,
		AcceptRetryDelay: 100 * time.Millisecond,
		ctx:              ctx,
		cancel:           cancel,
		conns:            map[net.Conn]struct{}{},
	}
}

// Serve accepts connections on ln until Shutdown is called, then returns nil.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
	if s.closing.Load() {
		ln.Close()
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			s.log.Warn("accept failed; retrying", "error", err)
			time.Sleep(s.AcceptRetryDelay)
			continue
		}
		s.mu.Lock()
		switch {
		case s.closing.Load():
			c.Close()
		case len(s.conns) >= s.maxConns:
			s.log.Warn("connection limit reached; rejecting connection", "remote", c.RemoteAddr().String(),
				"max_connections", s.maxConns)
			c.Close()
		default:
			s.conns[c] = struct{}{}
			s.wg.Add(1)
			go s.serveConn(c)
		}
		s.mu.Unlock()
	}
}

// Shutdown stops accepting connections and waits for in-flight requests to
// finish. Idle connections are closed immediately. If ctx expires first,
// in-flight backend operations are cancelled, all connections are closed and
// ctx's error is returned.
func (s *Server) Shutdown(ctx context.Context) error {
	s.closing.Store(true)
	s.mu.Lock()
	if s.listener != nil {
		s.listener.Close()
	}
	for c := range s.conns {
		// Unblocks connections waiting for their next request; a request
		// being processed finishes and its reply is still written.
		c.SetReadDeadline(time.Now())
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		s.cancel()
		return nil
	case <-ctx.Done():
		s.cancel()
		s.mu.Lock()
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
		<-done
		return ctx.Err()
	}
}

// ConnectionCount returns the number of open client connections.
func (s *Server) ConnectionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func (s *Server) serveConn(c net.Conn) {
	id := s.connIDs.Add(1)
	remote := c.RemoteAddr().String()
	log := s.log.With("conn", id, "remote", remote)
	log.Debug("connection opened")
	defer func() {
		// A bug must not take down the whole process (and every other
		// client's connection): log it and close only this connection.
		if r := recover(); r != nil {
			log.Error("panic while serving connection; closing it", "panic", r, "stack", string(debug.Stack()))
		}
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.wg.Done()
		log.Debug("connection closed")
	}()
	if s.closing.Load() {
		return
	}
	r := bufio.NewReaderSize(c, ioBufferSize)
	w := bufio.NewWriterSize(c, ioBufferSize)
	for {
		m, err := wire.ReadMessage(r)
		if err != nil {
			if !errors.Is(err, io.EOF) && !s.closing.Load() {
				log.Debug("read failed; closing connection", "error", err)
			}
			return
		}
		reply, keep := s.process(id, remote, m, log)
		if !keep {
			return
		}
		if reply != nil {
			w.Write(reply)
			if err := w.Flush(); err != nil {
				log.Debug("write failed; closing connection", "error", err)
				return
			}
		}
	}
}

// process executes one message and returns the reply bytes (nil when no
// reply is expected) and whether the connection should stay open.
func (s *Server) process(connID int64, remote string, m *wire.Message, log *slog.Logger) ([]byte, bool) {
	switch m.Header.OpCode {
	case wire.OpMsg:
		msg, err := wire.ParseMsg(m)
		var cmd bsoncore.Document
		if err == nil {
			cmd, err = msg.Command()
		}
		if err != nil {
			log.Warn("malformed OP_MSG", "error", err)
			if m.MsgFlags()&wire.FlagMoreToCome != 0 {
				return nil, true // the client expects no reply to this message
			}
			return s.msgReply(m, mongoerr.New(mongoerr.CodeFailedToParse, "%v", err).Document()), true
		}
		reply := s.handler.Handle(s.ctx, router.Request{Command: cmd, ConnID: connID, RemoteAddr: remote})
		if msg.MoreToCome() {
			return nil, true
		}
		return s.msgReply(m, reply), true
	case wire.OpQuery:
		q, err := wire.ParseQuery(m)
		if err != nil {
			log.Warn("malformed OP_QUERY", "error", err)
			return s.queryFailure(m, mongoerr.CodeFailedToParse, err.Error()), true
		}
		db, coll, _ := strings.Cut(q.FullCollectionName, ".")
		cmd := q.Query
		if v, ok := bsonutil.Lookup(cmd, "$query"); ok && v.Type == bsoncore.TypeEmbeddedDocument {
			cmd = v.Document()
		}
		switch name := bsonutil.FirstKey(cmd); {
		case coll == "$cmd" && opQueryCommands[name]:
			reply := s.handler.Handle(s.ctx, router.Request{Command: cmd, DB: db, ConnID: connID, RemoteAddr: remote})
			return wire.BuildReply(s.requestIDs.Add(1), m.Header.RequestID, 0, reply), true
		default:
			return s.queryFailure(m, codeUnsupportedOpQueryCommand,
				"OP_QUERY is only supported for the connection handshake (hello, isMaster, buildInfo); use OP_MSG for '"+name+"' on "+
					q.FullCollectionName), true
		}
	}
	log.Warn("unsupported wire protocol opcode; closing connection (OP_COMPRESSED is not supported: "+
		"do not enable compressors in the connection string)", "opcode", m.Header.OpCode)
	return nil, false
}

func (s *Server) msgReply(m *wire.Message, doc bsoncore.Document) []byte {
	return wire.BuildMsg(s.requestIDs.Add(1), m.Header.RequestID, 0, doc)
}

func (s *Server) queryFailure(m *wire.Message, code int32, msg string) []byte {
	doc := bsoncore.NewDocumentBuilder().
		AppendString("$err", msg).
		AppendInt32("code", code).
		AppendDouble("ok", 0).
		Build()
	return wire.BuildReply(s.requestIDs.Add(1), m.Header.RequestID, wire.ReplyFlagQueryFailure, doc)
}
