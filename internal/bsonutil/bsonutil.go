// Package bsonutil contains small helpers for working with raw BSON
// (bsoncore) documents without decoding them into Go values.
//
// All helpers assume their input documents were validated beforehand: the
// wire layer fully validates every document received from a client with
// Validate, and replies from shards come from MongoDB servers.
package bsonutil

import (
	"math"

	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Elements returns the elements of a validated document. Malformed input
// yields the elements that could be read before the malformation.
func Elements(doc bsoncore.Document) []bsoncore.Element {
	elems, _ := doc.Elements()
	return elems
}

// Values returns the values of a validated array.
func Values(arr bsoncore.Array) []bsoncore.Value {
	vals, _ := arr.Values()
	return vals
}

// FirstKey returns the key of the first element of doc, or "" if doc is empty.
func FirstKey(doc bsoncore.Document) string {
	elems := Elements(doc)
	if len(elems) == 0 {
		return ""
	}
	return elems[0].Key()
}

// Lookup returns the value of the top-level field key and whether it exists.
func Lookup(doc bsoncore.Document, key string) (bsoncore.Value, bool) {
	v, err := doc.LookupErr(key)
	return v, err == nil
}

// Duplicate returns the first key that occurs more than once among the
// top-level fields of doc, and whether there is one.
//
// MongoDB rejects commands with duplicated fields, but some
// MongoDB-compatible servers (Amazon DocumentDB) accept them and use the
// last occurrence, while Lookup returns the first. A command the shim
// validates must therefore not contain duplicates.
func Duplicate(doc bsoncore.Document) (string, bool) {
	elems := Elements(doc)
	if len(elems) <= 16 {
		// Few fields: comparing pairs is cheaper than building a map.
		for i := 1; i < len(elems); i++ {
			for j := range i {
				if elems[i].Key() == elems[j].Key() {
					return elems[i].Key(), true
				}
			}
		}
		return "", false
	}
	seen := make(map[string]bool, len(elems))
	for _, e := range elems {
		if seen[e.Key()] {
			return e.Key(), true
		}
		seen[e.Key()] = true
	}
	return "", false
}

// Count returns the number of top-level fields of doc named key.
func Count(doc bsoncore.Document, key string) int {
	n := 0
	for _, e := range Elements(doc) {
		if e.Key() == key {
			n++
		}
	}
	return n
}

// AsInt64 converts a numeric BSON value (int32, int64 or a double holding an
// integral value) to an int64.
func AsInt64(v bsoncore.Value) (int64, bool) {
	switch v.Type {
	case bsoncore.TypeInt32:
		return int64(v.Int32()), true
	case bsoncore.TypeInt64:
		return v.Int64(), true
	case bsoncore.TypeDouble:
		f := v.Double()
		if f == math.Trunc(f) && f >= math.MinInt64 && f < math.MaxInt64 {
			return int64(f), true
		}
	}
	return 0, false
}

// AsBool interprets v the way the MongoDB server interprets boolean command
// options: booleans as-is and numbers as true when non-zero.
func AsBool(v bsoncore.Value) (bool, bool) {
	switch v.Type {
	case bsoncore.TypeBoolean:
		return v.Boolean(), true
	case bsoncore.TypeInt32:
		return v.Int32() != 0, true
	case bsoncore.TypeInt64:
		return v.Int64() != 0, true
	case bsoncore.TypeDouble:
		return v.Double() != 0, true
	}
	return false, false
}

// IsOK reports whether a command reply has a truthy "ok" field.
func IsOK(reply bsoncore.Document) bool {
	v, ok := Lookup(reply, "ok")
	if !ok {
		return false
	}
	b, _ := AsBool(v)
	return b
}

// Filter returns a copy of doc that contains only the elements for which keep
// returns true.
func Filter(doc bsoncore.Document, keep func(key string) bool) bsoncore.Document {
	out := make([]byte, 0, len(doc))
	idx, out := bsoncore.AppendDocumentStart(out)
	for _, e := range Elements(doc) {
		if keep(e.Key()) {
			out = append(out, e...)
		}
	}
	return EndDocument(out, idx)
}

// EndDocument finishes a document started with bsoncore.AppendDocumentStart.
// idx must be the index returned by AppendDocumentStart for dst.
func EndDocument(dst []byte, idx int32) []byte {
	dst = append(dst, 0x00)
	n := int32(len(dst)) - idx
	dst[idx] = byte(n)
	dst[idx+1] = byte(n >> 8)
	dst[idx+2] = byte(n >> 16)
	dst[idx+3] = byte(n >> 24)
	return dst
}
