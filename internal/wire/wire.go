// Package wire implements the subset of the MongoDB wire protocol the shim
// speaks to client applications: OP_MSG for all commands, plus OP_QUERY /
// OP_REPLY for the legacy hello/isMaster handshake that drivers still send as
// their first message.
//
// See https://www.mongodb.com/docs/manual/reference/mongodb-wire-protocol/.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Opcodes.
const (
	OpReply      int32 = 1
	OpQuery      int32 = 2004
	OpCompressed int32 = 2012
	OpMsg        int32 = 2013
)

// HeaderLen is the size of the standard message header.
const HeaderLen = 16

// MaxMessageSize is the largest message the shim accepts. It matches the
// maxMessageSizeBytes value advertised by mongod and mongos.
const MaxMessageSize = 48_000_000

// OP_MSG flag bits.
const (
	FlagChecksumPresent uint32 = 1 << 0
	FlagMoreToCome      uint32 = 1 << 1
	FlagExhaustAllowed  uint32 = 1 << 16

	// Bits 0-15 are "required" flags: a receiver must fail on unknown ones.
	requiredFlagsMask = 0xFFFF
	knownRequiredBits = FlagChecksumPresent | FlagMoreToCome
)

// OP_REPLY response flags.
const ReplyFlagQueryFailure int32 = 1 << 1

// ErrMalformed is returned (wrapped) for messages that violate the protocol.
var ErrMalformed = errors.New("malformed message")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Header is the standard message header.
type Header struct {
	Length     int32
	RequestID  int32
	ResponseTo int32
	OpCode     int32
}

// Message is a complete wire message; Raw includes the header.
type Message struct {
	Header Header
	Raw    []byte
}

// Body returns the message bytes following the header.
func (m *Message) Body() []byte { return m.Raw[HeaderLen:] }

func malformed(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrMalformed, fmt.Sprintf(format, args...))
}

// ReadMessage reads one complete message from r. io.EOF is returned unchanged
// when r is at end of stream before any byte of a new message was read.
func ReadMessage(r io.Reader) (*Message, error) {
	var hdr [HeaderLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	h := Header{
		Length:     int32(binary.LittleEndian.Uint32(hdr[0:])),
		RequestID:  int32(binary.LittleEndian.Uint32(hdr[4:])),
		ResponseTo: int32(binary.LittleEndian.Uint32(hdr[8:])),
		OpCode:     int32(binary.LittleEndian.Uint32(hdr[12:])),
	}
	if h.Length < HeaderLen || h.Length > MaxMessageSize {
		return nil, malformed("invalid message length %d (allowed %d..%d)", h.Length, HeaderLen, MaxMessageSize)
	}
	raw := make([]byte, h.Length)
	copy(raw, hdr[:])
	if _, err := io.ReadFull(r, raw[HeaderLen:]); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return &Message{Header: h, Raw: raw}, nil
}

// MsgFlags returns the OP_MSG flag bits of m without parsing the rest of
// the message, or 0 if the message is too short to carry them.
func (m *Message) MsgFlags() uint32 {
	if b := m.Body(); len(b) >= 4 {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

// Sequence is an OP_MSG kind-1 document sequence.
type Sequence struct {
	Identifier string
	Documents  []bsoncore.Document
}

// Msg is a parsed OP_MSG.
type Msg struct {
	Flags     uint32
	Body      bsoncore.Document
	Sequences []Sequence
}

// MoreToCome reports whether the sender does not expect a reply.
func (m *Msg) MoreToCome() bool { return m.Flags&FlagMoreToCome != 0 }

func readCString(b []byte) (string, []byte, bool) {
	for i, c := range b {
		if c == 0 {
			return string(b[:i]), b[i+1:], true
		}
	}
	return "", nil, false
}

func readInt32(b []byte) (int32, []byte, bool) {
	if len(b) < 4 {
		return 0, nil, false
	}
	return int32(binary.LittleEndian.Uint32(b)), b[4:], true
}

// readDocument reads and fully validates a BSON document from the front of b.
func readDocument(b []byte) (bsoncore.Document, []byte, error) {
	doc, rem, ok := bsoncore.ReadDocument(b)
	if !ok {
		return nil, nil, malformed("truncated BSON document")
	}
	if err := bsonutil.Validate(doc); err != nil {
		return nil, nil, malformed("invalid BSON document: %v", err)
	}
	return doc, rem, nil
}

// ParseMsg parses an OP_MSG message.
func ParseMsg(m *Message) (*Msg, error) {
	b := m.Body()
	if len(b) < 4 {
		return nil, malformed("OP_MSG too short")
	}
	flags := binary.LittleEndian.Uint32(b)
	if unknown := flags & requiredFlagsMask &^ knownRequiredBits; unknown != 0 {
		return nil, malformed("unsupported required OP_MSG flag bits 0x%x", unknown)
	}
	b = b[4:]
	if flags&FlagChecksumPresent != 0 {
		if len(b) < 4 {
			return nil, malformed("OP_MSG checksum missing")
		}
		want := binary.LittleEndian.Uint32(b[len(b)-4:])
		got := crc32.Checksum(m.Raw[:len(m.Raw)-4], castagnoli)
		if want != got {
			return nil, malformed("OP_MSG checksum mismatch")
		}
		b = b[:len(b)-4]
	}
	msg := &Msg{Flags: flags}
	for len(b) > 0 {
		kind := b[0]
		b = b[1:]
		switch kind {
		case 0:
			if msg.Body != nil {
				return nil, malformed("OP_MSG contains more than one body section")
			}
			doc, rem, err := readDocument(b)
			if err != nil {
				return nil, err
			}
			msg.Body, b = doc, rem
		case 1:
			size, _, ok := readInt32(b)
			if !ok || size < 5 || int(size) > len(b) {
				return nil, malformed("invalid document sequence size")
			}
			sec := b[4:size]
			b = b[size:]
			id, sec, ok := readCString(sec)
			if !ok {
				return nil, malformed("unterminated document sequence identifier")
			}
			seq := Sequence{Identifier: id}
			for len(sec) > 0 {
				doc, rem, err := readDocument(sec)
				if err != nil {
					return nil, err
				}
				seq.Documents = append(seq.Documents, doc)
				sec = rem
			}
			msg.Sequences = append(msg.Sequences, seq)
		default:
			return nil, malformed("unknown OP_MSG section kind %d", kind)
		}
	}
	if msg.Body == nil {
		return nil, malformed("OP_MSG has no body section")
	}
	return msg, nil
}

// Command returns the command document with every document sequence merged
// into it as an array field named after the sequence identifier, which is how
// the server interprets sequences.
func (m *Msg) Command() (bsoncore.Document, error) {
	if len(m.Sequences) == 0 {
		return m.Body, nil
	}
	seen := make(map[string]bool, len(m.Sequences))
	for _, s := range m.Sequences {
		if _, dup := bsonutil.Lookup(m.Body, s.Identifier); dup || seen[s.Identifier] {
			return nil, malformed("duplicate field %q in OP_MSG body and document sequences", s.Identifier)
		}
		seen[s.Identifier] = true
	}
	size := len(m.Body)
	for _, s := range m.Sequences {
		for _, d := range s.Documents {
			size += len(d) + 8
		}
	}
	out := make([]byte, 0, size+64)
	idx, out := bsoncore.AppendDocumentStart(out)
	out = append(out, m.Body[4:len(m.Body)-1]...)
	for _, s := range m.Sequences {
		aidx, o := bsoncore.AppendArrayElementStart(out, s.Identifier)
		for i, d := range s.Documents {
			o = bsoncore.AppendDocumentElement(o, arrayKey(i), d)
		}
		out = bsonutil.EndDocument(o, aidx)
	}
	return bsonutil.EndDocument(out, idx), nil
}

// arrayKey returns the decimal string for array index i.
func arrayKey(i int) string {
	if i < len(smallKeys) {
		return smallKeys[i]
	}
	return fmt.Sprint(i)
}

var smallKeys = func() []string {
	k := make([]string, 1000)
	for i := range k {
		k[i] = fmt.Sprint(i)
	}
	return k
}()

func appendHeader(dst []byte, requestID, responseTo, opCode int32) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, 0) // length, patched later
	dst = binary.LittleEndian.AppendUint32(dst, uint32(requestID))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(responseTo))
	return binary.LittleEndian.AppendUint32(dst, uint32(opCode))
}

func patchLength(b []byte) []byte {
	binary.LittleEndian.PutUint32(b, uint32(len(b)))
	return b
}

// BuildMsg returns an OP_MSG with flags and a single body section.
func BuildMsg(requestID, responseTo int32, flags uint32, body bsoncore.Document) []byte {
	b := make([]byte, 0, HeaderLen+5+len(body))
	b = appendHeader(b, requestID, responseTo, OpMsg)
	b = binary.LittleEndian.AppendUint32(b, flags)
	b = append(b, 0)
	b = append(b, body...)
	return patchLength(b)
}

// Query is a parsed OP_QUERY.
type Query struct {
	Flags              int32
	FullCollectionName string
	NumberToSkip       int32
	NumberToReturn     int32
	Query              bsoncore.Document
}

// ParseQuery parses an OP_QUERY message. An optional returnFieldsSelector is
// validated and ignored.
func ParseQuery(m *Message) (*Query, error) {
	b := m.Body()
	q := &Query{}
	var ok bool
	if q.Flags, b, ok = readInt32(b); !ok {
		return nil, malformed("OP_QUERY too short")
	}
	if q.FullCollectionName, b, ok = readCString(b); !ok {
		return nil, malformed("unterminated OP_QUERY collection name")
	}
	if q.NumberToSkip, b, ok = readInt32(b); !ok {
		return nil, malformed("OP_QUERY too short")
	}
	if q.NumberToReturn, b, ok = readInt32(b); !ok {
		return nil, malformed("OP_QUERY too short")
	}
	doc, rem, err := readDocument(b)
	if err != nil {
		return nil, err
	}
	q.Query = doc
	if len(rem) > 0 {
		if _, rem, err = readDocument(rem); err != nil {
			return nil, err
		}
		if len(rem) > 0 {
			return nil, malformed("trailing bytes after OP_QUERY")
		}
	}
	return q, nil
}

// BuildReply returns an OP_REPLY containing a single document.
func BuildReply(requestID, responseTo, responseFlags int32, doc bsoncore.Document) []byte {
	b := make([]byte, 0, HeaderLen+20+len(doc))
	b = appendHeader(b, requestID, responseTo, OpReply)
	b = binary.LittleEndian.AppendUint32(b, uint32(responseFlags))
	b = binary.LittleEndian.AppendUint64(b, 0) // cursorID
	b = binary.LittleEndian.AppendUint32(b, 0) // startingFrom
	b = binary.LittleEndian.AppendUint32(b, 1) // numberReturned
	b = append(b, doc...)
	return patchLength(b)
}

// BuildQuery returns an OP_QUERY message. It is used by tests and tools.
func BuildQuery(requestID int32, fullCollectionName string, query bsoncore.Document) []byte {
	b := make([]byte, 0, HeaderLen+len(fullCollectionName)+13+len(query))
	b = appendHeader(b, requestID, 0, OpQuery)
	b = binary.LittleEndian.AppendUint32(b, 0)
	b = append(b, fullCollectionName...)
	b = append(b, 0)
	b = binary.LittleEndian.AppendUint32(b, 0)
	b = binary.LittleEndian.AppendUint32(b, 0xFFFFFFFF) // -1: single batch
	b = append(b, query...)
	return patchLength(b)
}

// ParseReply returns the first document in an OP_REPLY. It is used by tests
// and tools.
func ParseReply(m *Message) (flags int32, doc bsoncore.Document, err error) {
	b := m.Body()
	if len(b) < 20 {
		return 0, nil, malformed("OP_REPLY too short")
	}
	flags = int32(binary.LittleEndian.Uint32(b))
	doc, _, err = readDocument(b[20:])
	return flags, doc, err
}
