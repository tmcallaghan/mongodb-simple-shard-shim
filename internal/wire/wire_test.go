package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func doc(k string, v int32) bsoncore.Document {
	return bsoncore.NewDocumentBuilder().AppendInt32(k, v).Build()
}

// nestedBadString is {find: "c", filter: {k: <string with length 0>}}.
var nestedBadString = func() []byte {
	inner := []byte{12, 0, 0, 0, 0x02, 'k', 0, 0, 0, 0, 0, 0}
	return bsoncore.NewDocumentBuilder().AppendString("find", "c").AppendDocument("filter", inner).Build()
}()

// invalidDoc passes the length/terminator checks but fails validation.
var invalidDoc = []byte{9, 0, 0, 0, 0x10, 'a', 0, 1, 0}

func header(length, reqID, respTo, op int32) []byte {
	b := binary.LittleEndian.AppendUint32(nil, uint32(length))
	b = binary.LittleEndian.AppendUint32(b, uint32(reqID))
	b = binary.LittleEndian.AppendUint32(b, uint32(respTo))
	return binary.LittleEndian.AppendUint32(b, uint32(op))
}

// message builds a complete message with opcode op and body.
func message(op int32, body []byte) *Message {
	raw := append(header(int32(HeaderLen+len(body)), 7, 0, op), body...)
	m, err := ReadMessage(bytes.NewReader(raw))
	if err != nil {
		panic(err)
	}
	return m
}

func TestReadMessage(t *testing.T) {
	raw := BuildMsg(5, 3, 0, doc("ping", 1))
	m, err := ReadMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if m.Header != (Header{Length: int32(len(raw)), RequestID: 5, ResponseTo: 3, OpCode: OpMsg}) {
		t.Fatalf("header = %+v", m.Header)
	}
	if !bytes.Equal(m.Raw, raw) || !bytes.Equal(m.Body(), raw[HeaderLen:]) {
		t.Fatal("raw/body mismatch")
	}
}

func TestReadMessageErrors(t *testing.T) {
	if _, err := ReadMessage(bytes.NewReader(nil)); err != io.EOF {
		t.Errorf("empty: %v", err)
	}
	if _, err := ReadMessage(bytes.NewReader([]byte{1, 2})); err != io.ErrUnexpectedEOF {
		t.Errorf("short header: %v", err)
	}
	for _, l := range []int32{15, MaxMessageSize + 1, -1} {
		if _, err := ReadMessage(bytes.NewReader(header(l, 1, 0, OpMsg))); !errors.Is(err, ErrMalformed) {
			t.Errorf("length %d: %v", l, err)
		}
	}
	if _, err := ReadMessage(bytes.NewReader(header(30, 1, 0, OpMsg))); err != io.ErrUnexpectedEOF {
		t.Errorf("truncated body at EOF: %v", err)
	}
	partial := append(header(30, 1, 0, OpMsg), 1, 2, 3)
	if _, err := ReadMessage(bytes.NewReader(partial)); err != io.ErrUnexpectedEOF {
		t.Errorf("partial body: %v", err)
	}
	failing := io.MultiReader(bytes.NewReader(header(30, 1, 0, OpMsg)), errReader{})
	if _, err := ReadMessage(failing); err == nil || err.Error() != "boom" {
		t.Errorf("read error: %v", err)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("boom") }

func msgBody(flags uint32, sections ...[]byte) []byte {
	b := binary.LittleEndian.AppendUint32(nil, flags)
	for _, s := range sections {
		b = append(b, s...)
	}
	return b
}

func kind0(d []byte) []byte { return append([]byte{0}, d...) }

func kind1(id string, docs ...[]byte) []byte {
	payload := append([]byte(id), 0)
	for _, d := range docs {
		payload = append(payload, d...)
	}
	b := []byte{1}
	b = binary.LittleEndian.AppendUint32(b, uint32(4+len(payload)))
	return append(b, payload...)
}

func TestParseMsg(t *testing.T) {
	m := message(OpMsg, msgBody(FlagMoreToCome|FlagExhaustAllowed,
		kind1("documents", doc("a", 1), doc("a", 2)),
		kind0(bsoncore.NewDocumentBuilder().AppendString("insert", "c").AppendString("$db", "d").Build()),
		kind1("other")))
	msg, err := ParseMsg(m)
	if err != nil {
		t.Fatal(err)
	}
	if !msg.MoreToCome() || len(msg.Sequences) != 2 || len(msg.Sequences[0].Documents) != 2 || msg.Sequences[1].Identifier != "other" {
		t.Fatalf("unexpected %+v", msg)
	}
	cmd, err := msg.Command()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Validate(); err != nil {
		t.Fatal(err)
	}
	if cmd.Lookup("insert").StringValue() != "c" || cmd.Lookup("$db").StringValue() != "d" {
		t.Fatalf("cmd = %v", cmd)
	}
	vals, _ := cmd.Lookup("documents").Array().Values()
	if len(vals) != 2 || vals[1].Document().Lookup("a").Int32() != 2 {
		t.Fatalf("documents = %v", vals)
	}
	if v, err := cmd.Lookup("other").Array().Values(); err != nil || len(v) != 0 {
		t.Fatalf("other = %v %v", v, err)
	}
	keys, _ := cmd.Elements()
	if keys[0].Key() != "insert" {
		t.Fatalf("first key %q", keys[0].Key())
	}
}

func TestCommandWithoutSequencesReturnsBody(t *testing.T) {
	body := doc("ping", 1)
	msg, err := ParseMsg(message(OpMsg, msgBody(0, kind0(body))))
	if err != nil {
		t.Fatal(err)
	}
	if msg.MoreToCome() {
		t.Fatal("moreToCome set")
	}
	cmd, err := msg.Command()
	if err != nil || !bytes.Equal(cmd, body) {
		t.Fatalf("cmd = %v, %v", cmd, err)
	}
}

func TestCommandManyDocuments(t *testing.T) {
	docs := make([][]byte, 1205)
	for i := range docs {
		docs[i] = doc("i", int32(i))
	}
	msg, err := ParseMsg(message(OpMsg, msgBody(0, kind0(doc("insert", 1)), kind1("documents", docs...))))
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := msg.Command()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := cmd.Lookup("documents", "1204", "i").Int32(); got != 1204 {
		t.Fatalf("documents.1204.i = %d", got)
	}
}

func TestCommandDuplicateFields(t *testing.T) {
	cases := map[string][]byte{
		"body and sequence": msgBody(0, kind0(doc("documents", 1)), kind1("documents", doc("a", 1))),
		"two sequences":     msgBody(0, kind0(doc("insert", 1)), kind1("x"), kind1("x")),
	}
	for name, body := range cases {
		msg, err := ParseMsg(message(OpMsg, body))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := msg.Command(); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestParseMsgChecksum(t *testing.T) {
	body := msgBody(FlagChecksumPresent, kind0(doc("ping", 1)))
	raw := append(header(int32(HeaderLen+len(body)+4), 1, 0, OpMsg), body...)
	raw = binary.LittleEndian.AppendUint32(raw, crc32.Checksum(raw, castagnoli))
	m, err := ReadMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseMsg(m); err != nil {
		t.Fatalf("valid checksum: %v", err)
	}
	m.Raw[len(m.Raw)-1] ^= 0xFF
	if _, err := ParseMsg(m); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("bad checksum: %v", err)
	}
	if _, err := ParseMsg(message(OpMsg, msgBody(FlagChecksumPresent))); err == nil || !strings.Contains(err.Error(), "checksum missing") {
		t.Fatalf("missing checksum: %v", err)
	}
}

func TestParseMsgErrors(t *testing.T) {
	cases := map[string][]byte{
		"too short":            {1, 0},
		"unknown required bit": msgBody(1<<3, kind0(doc("a", 1))),
		"no body":              msgBody(0),
		"two bodies":           msgBody(0, kind0(doc("a", 1)), kind0(doc("b", 1))),
		"truncated body":       msgBody(0, []byte{0, 50, 0, 0, 0}),
		"invalid body bson":    msgBody(0, kind0(invalidDoc)),
		"unknown kind":         msgBody(0, kind0(doc("a", 1)), []byte{2, 0, 0, 0, 0}),
		"sequence size small":  msgBody(0, kind0(doc("a", 1)), []byte{1, 4, 0, 0, 0}),
		"sequence size large":  msgBody(0, kind0(doc("a", 1)), []byte{1, 99, 0, 0, 0, 'x', 0}),
		"sequence size short":  msgBody(0, kind0(doc("a", 1)), []byte{1, 5, 0}),
		"sequence id":          msgBody(0, kind0(doc("a", 1)), []byte{1, 6, 0, 0, 0, 'x', 'y'}),
		"sequence bad doc":     msgBody(0, kind0(doc("a", 1)), kind1("d", invalidDoc)),
		// A zero-length string passes bsoncore's shallow validation but
		// panics when read; it must be rejected while parsing.
		"zero-length string": msgBody(0, kind0([]byte{16, 0, 0, 0, 0x02, '$', 'd', 'b', 0, 0, 0, 0, 0, 0, 0, 0})),
		"bad nested value":   msgBody(0, kind0(nestedBadString)),
	}
	for name, body := range cases {
		if _, err := ParseMsg(message(OpMsg, body)); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestMsgFlags(t *testing.T) {
	if got := message(OpMsg, msgBody(FlagMoreToCome)).MsgFlags(); got != FlagMoreToCome {
		t.Fatalf("MsgFlags = %d", got)
	}
	if got := message(OpMsg, []byte{1}).MsgFlags(); got != 0 {
		t.Fatalf("short MsgFlags = %d", got)
	}
}

func TestBuildMsg(t *testing.T) {
	raw := BuildMsg(9, 4, FlagMoreToCome, doc("ok", 1))
	m, err := ReadMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if m.Header.RequestID != 9 || m.Header.ResponseTo != 4 || m.Header.OpCode != OpMsg {
		t.Fatalf("header %+v", m.Header)
	}
	msg, err := ParseMsg(m)
	if err != nil || msg.Flags != FlagMoreToCome || msg.Body.Lookup("ok").Int32() != 1 {
		t.Fatalf("%+v %v", msg, err)
	}
}

func queryBody(name string, docs ...[]byte) []byte {
	b := binary.LittleEndian.AppendUint32(nil, 4)
	b = append(append(b, name...), 0)
	b = binary.LittleEndian.AppendUint32(b, 1)
	b = binary.LittleEndian.AppendUint32(b, 0xFFFFFFFF)
	for _, d := range docs {
		b = append(b, d...)
	}
	return b
}

func TestParseQuery(t *testing.T) {
	q, err := ParseQuery(message(OpQuery, queryBody("admin.$cmd", doc("isMaster", 1), doc("x", 1))))
	if err != nil {
		t.Fatal(err)
	}
	if q.Flags != 4 || q.FullCollectionName != "admin.$cmd" || q.NumberToSkip != 1 || q.NumberToReturn != -1 ||
		q.Query.Lookup("isMaster").Int32() != 1 {
		t.Fatalf("q = %+v", q)
	}
	raw := BuildQuery(3, "admin.$cmd", doc("hello", 1))
	m, err := ReadMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	q, err = ParseQuery(m)
	if err != nil || m.Header.OpCode != OpQuery || q.FullCollectionName != "admin.$cmd" || q.Query.Lookup("hello").Int32() != 1 {
		t.Fatalf("roundtrip %+v %v", q, err)
	}
}

func TestParseQueryErrors(t *testing.T) {
	full := queryBody("a.$cmd", doc("x", 1))
	nameEnd := 4 + len("a.$cmd") + 1
	cases := map[string][]byte{
		"no flags":          {1},
		"unterminated name": append(binary.LittleEndian.AppendUint32(nil, 0), 'a'),
		"no skip":           full[:nameEnd+2],
		"no return":         full[:nameEnd+6],
		"no query":          full[:nameEnd+8],
		"bad selector":      queryBody("a.$cmd", doc("x", 1), invalidDoc),
		"trailing bytes":    append(queryBody("a.$cmd", doc("x", 1), doc("y", 1)), 1),
	}
	for name, body := range cases {
		if _, err := ParseQuery(message(OpQuery, body)); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestReply(t *testing.T) {
	raw := BuildReply(11, 7, ReplyFlagQueryFailure, doc("ok", 1))
	m, err := ReadMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if m.Header.OpCode != OpReply || m.Header.ResponseTo != 7 || m.Header.RequestID != 11 {
		t.Fatalf("header %+v", m.Header)
	}
	flags, d, err := ParseReply(m)
	if err != nil || flags != ReplyFlagQueryFailure || d.Lookup("ok").Int32() != 1 {
		t.Fatalf("%d %v %v", flags, d, err)
	}
	if _, _, err := ParseReply(message(OpReply, []byte{1, 2, 3})); !errors.Is(err, ErrMalformed) {
		t.Fatalf("short reply: %v", err)
	}
}
