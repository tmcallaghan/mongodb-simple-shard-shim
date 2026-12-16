package bsonutil

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// MaxDepth is the maximum nesting depth of documents and arrays accepted by
// Validate. It matches the limit the MongoDB server applies when parsing.
const MaxDepth = 200

var errTruncated = errors.New("truncated value")

// Validate fully validates a BSON document: every length prefix,
// terminator and element type, recursively for embedded documents, arrays
// and code-with-scope values, with nesting limited to MaxDepth. doc must be
// exactly one document (no trailing bytes).
//
// bsoncore.Document.Validate only checks top-level element sizes; the
// accessors used on client documents panic on malformed nested values, so
// every client document is validated with this function first.
func Validate(doc []byte) error {
	return validateDoc(doc, 1)
}

func validateDoc(d []byte, depth int) error {
	if depth > MaxDepth {
		return fmt.Errorf("document nesting exceeds the maximum depth of %d", MaxDepth)
	}
	if len(d) < 5 || int(binary.LittleEndian.Uint32(d)) != len(d) {
		return errors.New("invalid document length")
	}
	if d[len(d)-1] != 0 {
		return errors.New("document is not NUL-terminated")
	}
	b := d[4 : len(d)-1]
	for len(b) > 0 {
		t := b[0]
		key := bytes.IndexByte(b[1:], 0)
		if key < 0 {
			return errors.New("unterminated element key")
		}
		name := string(b[1 : key+1])
		b = b[key+2:]
		n, err := valueSize(t, b, depth)
		if err != nil {
			return fmt.Errorf("field %q: %w", name, err)
		}
		b = b[n:]
	}
	return nil
}

// valueSize validates the value of type t at the start of b and returns its
// size.
func valueSize(t byte, b []byte, depth int) (int, error) {
	fixed := func(n int) (int, error) {
		if len(b) < n {
			return 0, errTruncated
		}
		return n, nil
	}
	switch t {
	case 0x01, 0x09, 0x11, 0x12: // double, datetime, timestamp, int64
		return fixed(8)
	case 0x10: // int32
		return fixed(4)
	case 0x07: // objectId
		return fixed(12)
	case 0x13: // decimal128
		return fixed(16)
	case 0x06, 0x0A, 0x7F, 0xFF: // undefined, null, maxKey, minKey
		return 0, nil
	case 0x08: // bool
		if len(b) < 1 || b[0] > 1 {
			return 0, errors.New("invalid boolean")
		}
		return 1, nil
	case 0x02, 0x0D, 0x0E: // string, JavaScript, symbol
		return stringSize(b)
	case 0x03, 0x04: // document, array
		n, err := lengthPrefixed(b, 5)
		if err != nil {
			return 0, err
		}
		return n, validateDoc(b[:n], depth+1)
	case 0x05: // binary
		if len(b) < 5 {
			return 0, errTruncated
		}
		n := int(int32(binary.LittleEndian.Uint32(b)))
		if n < 0 || 5+n > len(b) {
			return 0, errors.New("invalid binary length")
		}
		// Subtype 0x02 (old binary) nests a second length prefix that must
		// equal the remaining payload size.
		if b[4] == 0x02 && (n < 4 || int(int32(binary.LittleEndian.Uint32(b[5:]))) != n-4) {
			return 0, errors.New("invalid old-style binary length")
		}
		return 5 + n, nil
	case 0x0B: // regex: two cstrings
		p := bytes.IndexByte(b, 0)
		if p < 0 {
			return 0, errTruncated
		}
		o := bytes.IndexByte(b[p+1:], 0)
		if o < 0 {
			return 0, errTruncated
		}
		return p + o + 2, nil
	case 0x0C: // DBPointer: string + objectId
		n, err := stringSize(b)
		if err != nil {
			return 0, err
		}
		if len(b) < n+12 {
			return 0, errTruncated
		}
		return n + 12, nil
	case 0x0F: // code with scope: int32 total, string, document
		total, err := lengthPrefixed(b, 14)
		if err != nil {
			return 0, err
		}
		inner := b[4:total]
		n, err := stringSize(inner)
		if err != nil {
			return 0, err
		}
		return total, validateDoc(inner[n:], depth+1)
	}
	return 0, fmt.Errorf("unknown BSON type 0x%02x", t)
}

// stringSize validates a BSON string (int32 length including the NUL, bytes,
// NUL) at the start of b.
func stringSize(b []byte) (int, error) {
	if len(b) < 4 {
		return 0, errTruncated
	}
	n := int(int32(binary.LittleEndian.Uint32(b)))
	if n < 1 || 4+n > len(b) {
		return 0, errors.New("invalid string length")
	}
	if b[4+n-1] != 0 {
		return 0, errors.New("string is not NUL-terminated")
	}
	return 4 + n, nil
}

// lengthPrefixed returns the int32 length at the start of b after checking
// that it is at least min and fits in b.
func lengthPrefixed(b []byte, min int) (int, error) {
	if len(b) < 4 {
		return 0, errTruncated
	}
	n := int(int32(binary.LittleEndian.Uint32(b)))
	if n < min || n > len(b) {
		return 0, errors.New("invalid length")
	}
	return n, nil
}
