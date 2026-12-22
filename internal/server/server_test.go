package server

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/wire"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// echoHandler replies {ok: 1, cmd: <first key>, db: <Request.DB>} and records
// requests. If block is set, Handle waits for it to be closed or for ctx.
type echoHandler struct {
	mu     sync.Mutex
	reqs   []router.Request
	block  chan struct{}
	ctxErr atomic.Value
}

func (h *echoHandler) Handle(ctx context.Context, req router.Request) bsoncore.Document {
	h.mu.Lock()
	h.reqs = append(h.reqs, req)
	block := h.block
	h.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			h.ctxErr.Store(ctx.Err())
		}
	}
	return bsoncore.NewDocumentBuilder().
		AppendDouble("ok", 1).
		AppendString("cmd", bsonutil.FirstKey(req.Command)).
		AppendString("db", req.DB).
		Build()
}

func (h *echoHandler) requests() []router.Request {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]router.Request(nil), h.reqs...)
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func start(t *testing.T, h Handler, maxConns int) (*Server, string) {
	t.Helper()
	s := New(h, quietLogger(), maxConns)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	t.Cleanup(func() {
		s.Shutdown(context.Background())
		if err := <-done; err != nil {
			t.Errorf("Serve returned %v", err)
		}
	})
	return s, ln.Addr().String()
}

type client struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(10 * time.Second))
	return &client{t: t, c: c, r: bufio.NewReader(c)}
}

func (c *client) send(b []byte) {
	c.t.Helper()
	if _, err := c.c.Write(b); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) read() *wire.Message {
	c.t.Helper()
	m, err := wire.ReadMessage(c.r)
	if err != nil {
		c.t.Fatal(err)
	}
	return m
}

func (c *client) readMsg() (*wire.Message, bsoncore.Document) {
	c.t.Helper()
	m := c.read()
	msg, err := wire.ParseMsg(m)
	if err != nil {
		c.t.Fatal(err)
	}
	return m, msg.Body
}

// expectClosed asserts that the server closes the connection.
func (c *client) expectClosed() {
	c.t.Helper()
	if _, err := wire.ReadMessage(c.r); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !isReset(err) {
		c.t.Fatalf("expected connection to be closed, got %v", err)
	}
}

func isReset(err error) bool {
	return err != nil && strings.Contains(err.Error(), "connection reset")
}

func cmd(name string) bsoncore.Document {
	return bsoncore.NewDocumentBuilder().AppendInt32(name, 1).AppendString("$db", "admin").Build()
}

func TestOpMsgRoundTrip(t *testing.T) {
	h := &echoHandler{}
	_, addr := start(t, h, 10)
	c := dial(t, addr)
	c.send(wire.BuildMsg(42, 0, 0, cmd("ping")))
	m, body := c.readMsg()
	if m.Header.ResponseTo != 42 || m.Header.OpCode != wire.OpMsg || body.Lookup("cmd").StringValue() != "ping" {
		t.Fatalf("reply %+v %v", m.Header, body)
	}
	reqs := h.requests()
	if len(reqs) != 1 || reqs[0].ConnID == 0 || !strings.HasPrefix(reqs[0].RemoteAddr, "127.0.0.1:") {
		t.Fatalf("requests %+v", reqs)
	}
}

func TestOpMsgDocumentSequencesAreMerged(t *testing.T) {
	h := &echoHandler{}
	_, addr := start(t, h, 10)
	c := dial(t, addr)
	body := bsoncore.NewDocumentBuilder().AppendString("insert", "c").AppendString("$db", "d").Build()
	doc := bsoncore.NewDocumentBuilder().AppendInt32("a", 1).Build()
	payload := append([]byte("documents\x00"), doc...)
	sec := binary.LittleEndian.AppendUint32([]byte{1}, uint32(4+len(payload)))
	sec = append(sec, payload...)
	msg := wire.BuildMsg(1, 0, 0, body)
	msg = append(msg, sec...)
	binary.LittleEndian.PutUint32(msg, uint32(len(msg)))
	c.send(msg)
	c.readMsg()
	got := h.requests()[0].Command
	if got.Lookup("documents", "0", "a").Int32() != 1 {
		t.Fatalf("sequence not merged: %v", got)
	}
}

func TestMoreToComeGetsNoReply(t *testing.T) {
	h := &echoHandler{}
	_, addr := start(t, h, 10)
	c := dial(t, addr)
	c.send(wire.BuildMsg(1, 0, wire.FlagMoreToCome, cmd("insert")))
	c.send(wire.BuildMsg(2, 0, 0, cmd("ping")))
	m, body := c.readMsg()
	if m.Header.ResponseTo != 2 || body.Lookup("cmd").StringValue() != "ping" {
		t.Fatalf("first reply should answer request 2: %+v %v", m.Header, body)
	}
	if n := len(h.requests()); n != 2 {
		t.Fatalf("handled %d requests", n)
	}
}

func TestMalformedOpMsgGetsErrorReply(t *testing.T) {
	h := &echoHandler{}
	_, addr := start(t, h, 10)
	c := dial(t, addr)
	bad := wire.BuildMsg(5, 0, 0, cmd("ping"))
	bad[20] = 9 // unknown section kind
	c.send(bad)
	m, body := c.readMsg()
	if m.Header.ResponseTo != 5 || bsonutil.IsOK(body) || body.Lookup("code").Int32() != 9 ||
		!strings.Contains(body.Lookup("errmsg").StringValue(), "section kind") {
		t.Fatalf("reply %v", body)
	}
	// A body field duplicated by a document sequence is rejected too.
	body2 := bsoncore.NewDocumentBuilder().AppendString("insert", "c").AppendInt32("documents", 1).Build()
	payload := []byte("documents\x00")
	sec := binary.LittleEndian.AppendUint32([]byte{1}, uint32(4+len(payload)))
	msg := append(wire.BuildMsg(6, 0, 0, body2), append(sec, payload...)...)
	binary.LittleEndian.PutUint32(msg, uint32(len(msg)))
	c.send(msg)
	if _, body := c.readMsg(); !strings.Contains(body.Lookup("errmsg").StringValue(), "duplicate field") {
		t.Fatalf("reply %v", body)
	}
	// The connection is still usable.
	c.send(wire.BuildMsg(7, 0, 0, cmd("ping")))
	if m, _ := c.readMsg(); m.Header.ResponseTo != 7 {
		t.Fatal("connection unusable after malformed message")
	}
	if len(h.requests()) != 1 {
		t.Fatal("malformed messages reached the handler")
	}
}

func TestLegacyOpQueryHandshake(t *testing.T) {
	h := &echoHandler{}
	_, addr := start(t, h, 10)
	c := dial(t, addr)
	for i, tc := range []struct {
		ns  string
		q   bsoncore.Document
		db  string
		cmd string
	}{
		{"admin.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("isMaster", 1).Build(), "admin", "isMaster"},
		{"admin.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("ismaster", 1).Build(), "admin", "ismaster"},
		{"admin.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("hello", 1).Build(), "admin", "hello"},
		{"admin.$cmd", bsoncore.NewDocumentBuilder().AppendDocument("$query", bsoncore.NewDocumentBuilder().AppendInt32("isMaster", 1).Build()).
			AppendDocument("$readPreference", bsoncore.NewDocumentBuilder().Build()).Build(), "admin", "isMaster"},
		// Legacy drivers (for example the Java driver 3.x) send buildInfo
		// as OP_QUERY while connecting.
		{"admin.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("buildinfo", 1).Build(), "admin", "buildinfo"},
		{"app.$cmd", bsoncore.NewDocumentBuilder().AppendInt32("buildInfo", 1).Build(), "app", "buildInfo"},
		{"admin.$cmd", bsoncore.NewDocumentBuilder().AppendDocument("$query", bsoncore.NewDocumentBuilder().AppendInt32("buildinfo", 1).Build()).
			AppendDocument("$readPreference", bsoncore.NewDocumentBuilder().Build()).Build(), "admin", "buildinfo"},
	} {
		c.send(wire.BuildQuery(int32(10+i), tc.ns, tc.q))
		m := c.read()
		flags, doc, err := wire.ParseReply(m)
		if err != nil || m.Header.OpCode != wire.OpReply || m.Header.ResponseTo != int32(10+i) || flags != 0 {
			t.Fatalf("%s: reply %+v %d %v", tc.cmd, m.Header, flags, err)
		}
		if doc.Lookup("db").StringValue() != tc.db || doc.Lookup("cmd").StringValue() != tc.cmd {
			t.Fatalf("%s: reply doc %v", tc.cmd, doc)
		}
	}
	if n := len(h.requests()); n != 7 {
		t.Fatalf("%d requests reached the handler, want 7", n)
	}
}

func TestOpQueryOtherCommandsFail(t *testing.T) {
	h := &echoHandler{}
	_, addr := start(t, h, 10)
	c := dial(t, addr)
	for _, tc := range []struct {
		ns   string
		q    bsoncore.Document
		code int32
	}{
		{"admin.$cmd", cmd("ping"), codeUnsupportedOpQueryCommand},
		{"app.users", bsoncore.NewDocumentBuilder().AppendInt32("isMaster", 1).Build(), codeUnsupportedOpQueryCommand},
		{"app.users", bsoncore.NewDocumentBuilder().AppendInt32("buildInfo", 1).Build(), codeUnsupportedOpQueryCommand},
		{"admin.$cmd", cmd("buildINFO"), codeUnsupportedOpQueryCommand},
		{"admin.$cmd", cmd("find"), codeUnsupportedOpQueryCommand},
	} {
		c.send(wire.BuildQuery(3, tc.ns, tc.q))
		flags, doc, err := wire.ParseReply(c.read())
		if err != nil || flags&wire.ReplyFlagQueryFailure == 0 || doc.Lookup("code").Int32() != tc.code ||
			!strings.Contains(doc.Lookup("$err").StringValue(), "OP_QUERY is only supported") {
			t.Fatalf("%s: flags %d doc %v err %v", tc.ns, flags, doc, err)
		}
	}
	// Malformed OP_QUERY.
	q := wire.BuildQuery(4, "admin.$cmd", cmd("isMaster"))
	q = append(q, 1)
	binary.LittleEndian.PutUint32(q, uint32(len(q)))
	c.send(q)
	flags, doc, _ := wire.ParseReply(c.read())
	if flags&wire.ReplyFlagQueryFailure == 0 || doc.Lookup("code").Int32() != 9 {
		t.Fatalf("malformed: %d %v", flags, doc)
	}
	if len(h.requests()) != 0 {
		t.Fatal("unsupported OP_QUERY reached the handler")
	}
}

func TestUnsupportedOpcodeClosesConnection(t *testing.T) {
	_, addr := start(t, &echoHandler{}, 10)
	c := dial(t, addr)
	msg := wire.BuildMsg(1, 0, 0, cmd("ping"))
	binary.LittleEndian.PutUint32(msg[12:], uint32(wire.OpCompressed))
	c.send(msg)
	c.expectClosed()
}

func TestInvalidLengthClosesConnection(t *testing.T) {
	_, addr := start(t, &echoHandler{}, 10)
	c := dial(t, addr)
	c.send([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	c.expectClosed()
}

func TestMaxConnections(t *testing.T) {
	s, addr := start(t, &echoHandler{}, 1)
	c1 := dial(t, addr)
	c1.send(wire.BuildMsg(1, 0, 0, cmd("ping")))
	c1.readMsg()
	if s.ConnectionCount() != 1 {
		t.Fatalf("ConnectionCount = %d", s.ConnectionCount())
	}
	c2 := dial(t, addr)
	c2.expectClosed()
	// The first connection still works.
	c1.send(wire.BuildMsg(2, 0, 0, cmd("ping")))
	c1.readMsg()
}

func TestShutdownClosesIdleConnections(t *testing.T) {
	h := &echoHandler{}
	s := New(h, quietLogger(), 10)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	c := dial(t, ln.Addr().String())
	c.send(wire.BuildMsg(1, 0, 0, cmd("ping")))
	c.readMsg()
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.expectClosed()
	if s.ConnectionCount() != 0 {
		t.Fatal("connections left open")
	}
	if _, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		t.Fatal("listener still accepting")
	}
}

func TestShutdownWaitsForInFlightRequests(t *testing.T) {
	h := &echoHandler{block: make(chan struct{})}
	s := New(h, quietLogger(), 10)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	go s.Serve(ln)
	c := dial(t, ln.Addr().String())
	c.send(wire.BuildMsg(1, 0, 0, cmd("slow")))
	waitFor(t, func() bool { return len(h.requests()) == 1 })
	shutdown := make(chan error, 1)
	go func() { shutdown <- s.Shutdown(context.Background()) }()
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-shutdown:
		t.Fatalf("Shutdown returned %v while a request was in flight", err)
	default:
	}
	close(h.block)
	if m, _ := c.readMsg(); m.Header.ResponseTo != 1 {
		t.Fatal("in-flight reply not delivered")
	}
	if err := <-shutdown; err != nil {
		t.Fatal(err)
	}
}

func TestShutdownTimeoutCancelsRequests(t *testing.T) {
	h := &echoHandler{block: make(chan struct{})}
	s := New(h, quietLogger(), 10)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	go s.Serve(ln)
	c := dial(t, ln.Addr().String())
	c.send(wire.BuildMsg(1, 0, 0, cmd("slow")))
	waitFor(t, func() bool { return len(h.requests()) == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v", err)
	}
	if err, _ := h.ctxErr.Load().(error); !errors.Is(err, context.Canceled) {
		t.Fatalf("handler context not cancelled: %v", err)
	}
	c.expectClosed()
}

func TestServeAfterShutdown(t *testing.T) {
	s := New(&echoHandler{}, quietLogger(), 10)
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	if err := s.Serve(ln); err != nil {
		t.Fatal(err)
	}
}

// fakeListener returns scripted Accept results.
type fakeListener struct {
	net.Listener
	accept func(n int) (net.Conn, error)
	n      int
}

func (f *fakeListener) Accept() (net.Conn, error) {
	f.n++
	return f.accept(f.n)
}

func (f *fakeListener) Close() error   { return nil }
func (f *fakeListener) Addr() net.Addr { return &net.TCPAddr{} }

func TestServeRetriesTransientAcceptErrors(t *testing.T) {
	s := New(&echoHandler{}, quietLogger(), 10)
	s.AcceptRetryDelay = time.Millisecond
	ln := &fakeListener{accept: func(n int) (net.Conn, error) {
		if n < 3 {
			return nil, errors.New("too many open files")
		}
		return nil, net.ErrClosed
	}}
	if err := s.Serve(ln); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Serve = %v", err)
	}
	if ln.n != 3 {
		t.Fatalf("Accept called %d times", ln.n)
	}
}

func TestServeClosesConnectionAcceptedDuringShutdown(t *testing.T) {
	s := New(&echoHandler{}, quietLogger(), 10)
	server, peer := net.Pipe()
	defer peer.Close()
	ln := &fakeListener{accept: func(n int) (net.Conn, error) {
		if n == 1 {
			s.closing.Store(true)
			return server, nil
		}
		return nil, net.ErrClosed
	}}
	if err := s.Serve(ln); err != nil {
		t.Fatal(err)
	}
	peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("connection not closed: %v", err)
	}
}

func TestServeConnReturnsWhenClosing(t *testing.T) {
	s := New(&echoHandler{}, quietLogger(), 10)
	server, peer := net.Pipe()
	defer peer.Close()
	s.closing.Store(true)
	s.conns[server] = struct{}{}
	s.wg.Add(1)
	s.serveConn(server)
	if s.ConnectionCount() != 0 {
		t.Fatal("connection not removed")
	}
}

// closingHandler closes the client end of the connection before replying,
// so writing the reply fails.
type closingHandler struct{ peer net.Conn }

func (h closingHandler) Handle(context.Context, router.Request) bsoncore.Document {
	h.peer.Close()
	return bsoncore.NewDocumentBuilder().AppendDouble("ok", 1).Build()
}

func TestWriteFailureClosesConnection(t *testing.T) {
	server, peer := net.Pipe()
	s := New(closingHandler{peer: peer}, quietLogger(), 10)
	s.conns[server] = struct{}{}
	s.wg.Add(1)
	done := make(chan struct{})
	go func() {
		s.serveConn(server)
		close(done)
	}()
	peer.Write(wire.BuildMsg(1, 0, 0, cmd("ping")))
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("serveConn did not return after write failure")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// panicHandler panics on every request.
type panicHandler struct{}

func (panicHandler) Handle(context.Context, router.Request) bsoncore.Document { panic("boom") }

func TestPanicClosesOnlyThatConnection(t *testing.T) {
	s, addr := start(t, panicHandler{}, 10)
	c := dial(t, addr)
	c.send(wire.BuildMsg(1, 0, 0, cmd("ping")))
	c.expectClosed()
	waitFor(t, func() bool { return s.ConnectionCount() == 0 })
	// The server keeps serving new connections.
	c2 := dial(t, addr)
	c2.send(wire.BuildMsg(2, 0, 0, cmd("ping")))
	c2.expectClosed()
}

func TestMalformedMoreToComeGetsNoReply(t *testing.T) {
	_, addr := start(t, &echoHandler{}, 10)
	c := dial(t, addr)
	bad := wire.BuildMsg(1, 0, wire.FlagMoreToCome, cmd("insert"))
	bad[20] = 9 // unknown section kind
	c.send(bad)
	c.send(wire.BuildMsg(2, 0, 0, cmd("ping")))
	if m, _ := c.readMsg(); m.Header.ResponseTo != 2 {
		t.Fatalf("got a reply to request %d; malformed moreToCome messages must not be answered", m.Header.ResponseTo)
	}
}

// TestMalformedNestedValueIsRejected is the regression test for a crash: a
// zero-length string nested in a command used to panic the process.
func TestMalformedNestedValueIsRejected(t *testing.T) {
	h := &echoHandler{}
	_, addr := start(t, h, 10)
	c := dial(t, addr)
	c.send(wire.BuildMsg(3, 0, 0, []byte{16, 0, 0, 0, 0x02, '$', 'd', 'b', 0, 0, 0, 0, 0, 0, 0, 0}))
	if _, body := c.readMsg(); body.Lookup("code").Int32() != 9 || !strings.Contains(body.Lookup("errmsg").StringValue(), "invalid string length") {
		t.Fatalf("reply %v", body)
	}
	if len(h.requests()) != 0 {
		t.Fatal("malformed document reached the handler")
	}
}
