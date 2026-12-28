// Package shardkey implements shard-key value normalization, hashing and the
// v1 rules for which filters, documents and updates can be routed to a shard.
//
// # Routing algorithm
//
// A shard-key value is first converted to a canonical byte string (see
// Canonical), so that values the MongoDB server considers equal in an
// equality match always produce the same bytes (for example int32(5),
// int64(5) and double(5.0)). The canonical bytes are hashed with 64-bit
// FNV-1a, the result is passed through the SplitMix64 finalizer to spread the
// bits, and the shard index is the hash modulo the number of shards.
//
// The algorithm is stable and documented so that external tools can compute
// where a document lives. Changing the number or the order of shards changes
// the placement of existing data, which is why the topology is immutable.
package shardkey

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
	"math"
	"strings"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Canonical type tags. They are part of the documented routing algorithm and
// must never change.
const (
	tagNumber    = 'N' // int32, int64 and integral doubles, as big-endian int64
	tagDouble    = 'D' // non-integral doubles, as IEEE-754 bits
	tagString    = 'S'
	tagObjectID  = 'O'
	tagBool      = 'B'
	tagDateTime  = 'T'
	tagTimestamp = 'Z'
	tagBinary    = 'X'
)

// canonicalNaN is the bit pattern used for every NaN so that all NaNs (which
// the server treats as equal to each other) route to the same shard.
const canonicalNaN = 0x7FF8000000000001

// SupportedTypes is a human-readable list of the BSON types allowed as
// shard-key values, used in error messages.
const SupportedTypes = "string, int32, int64, double, objectId, bool, date, timestamp, binData"

// Canonical returns the canonical byte representation of a shard-key value.
//
// Only types whose equality semantics are simple and unambiguous are allowed.
// In particular null (which also matches missing fields), arrays (which match
// any element), embedded documents, regular expressions (which are pattern
// matches in filters), decimal128, minKey/maxKey, symbols and JavaScript are
// rejected.
func Canonical(v bsoncore.Value) ([]byte, *mongoerr.Error) {
	switch v.Type {
	case bsoncore.TypeInt32:
		return number(int64(v.Int32())), nil
	case bsoncore.TypeInt64:
		return number(v.Int64()), nil
	case bsoncore.TypeDouble:
		f := v.Double()
		if i, ok := bsonutil.AsInt64(v); ok {
			return number(i), nil // also maps -0.0 to 0
		}
		bits := math.Float64bits(f)
		if math.IsNaN(f) {
			bits = canonicalNaN
		}
		return binary.BigEndian.AppendUint64([]byte{tagDouble}, bits), nil
	case bsoncore.TypeString:
		return append([]byte{tagString}, v.StringValue()...), nil
	case bsoncore.TypeObjectID:
		oid := v.ObjectID()
		return append([]byte{tagObjectID}, oid[:]...), nil
	case bsoncore.TypeBoolean:
		if v.Boolean() {
			return []byte{tagBool, 1}, nil
		}
		return []byte{tagBool, 0}, nil
	case bsoncore.TypeDateTime:
		return binary.BigEndian.AppendUint64([]byte{tagDateTime}, uint64(v.DateTime())), nil
	case bsoncore.TypeTimestamp:
		t, i := v.Timestamp()
		b := binary.BigEndian.AppendUint32([]byte{tagTimestamp}, t)
		return binary.BigEndian.AppendUint32(b, i), nil
	case bsoncore.TypeBinary:
		sub, data := v.Binary()
		return append([]byte{tagBinary, sub}, data...), nil
	}
	return nil, mongoerr.New(mongoerr.CodeBadValue,
		"shard key values of BSON type %s are not supported; supported types are: %s", v.Type, SupportedTypes)
}

func number(i int64) []byte {
	return binary.BigEndian.AppendUint64([]byte{tagNumber}, uint64(i))
}

// Hash returns the 64-bit routing hash of canonical bytes.
func Hash(canonical []byte) uint64 {
	h := fnv.New64a()
	h.Write(canonical)
	x := h.Sum64()
	// SplitMix64 finalizer.
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// ShardFor returns the index of the shard (0-based) that owns canonical, for
// a topology of n shards.
func ShardFor(canonical []byte, n int) int {
	return int(Hash(canonical) % uint64(n))
}

// Equality extracts the shard-key value from a filter that consists of
// nothing more than an exact equality on field: {field: v} or
// {field: {$eq: v}}. ns is used in error messages. It returns the canonical
// value bytes.
func Equality(filter bsoncore.Document, ns, field string) ([]byte, *mongoerr.Error) {
	return equality(filter, ns, field, "filters", mongoerr.IssueFindAnd)
}

// MatchEquality is Equality for the $match stage that starts an aggregation
// pipeline. Only its error messages differ.
func MatchEquality(match bsoncore.Document, ns, field string) ([]byte, *mongoerr.Error) {
	return equality(match, ns, field, "leading $match stages of aggregations", mongoerr.IssueAggregateAnd)
}

// equality implements Equality and MatchEquality. what names the filters
// in error messages, and andIssue is the issue that tracks support for
// additional predicates.
func equality(filter bsoncore.Document, ns, field, what string, andIssue int) ([]byte, *mongoerr.Error) {
	elems := bsonutil.Elements(filter)
	hasKey := false
	var extra []string
	for _, e := range elems {
		if e.Key() == field && !hasKey {
			hasKey = true
			continue
		}
		extra = append(extra, e.Key())
	}
	if !hasKey {
		return nil, mongoerr.New(mongoerr.CodeShardKeyNotFound,
			"%s on sharded collection %s must contain an exact equality match on the shard key %q, "+
				"e.g. {%s: <value>} or {%s: {$eq: <value>}}; without it the operation is ambiguous and would "+
				"have to be sent to every shard, which shardshim v1 does not do (filter: %s)",
			what, ns, field, field, field, describe(filter))
	}
	if len(extra) > 0 {
		return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, andIssue,
			"%s on sharded collection %s that contain anything besides an exact equality match on the "+
				"shard key %q; found additional predicates on [%s] (filter: %s)",
			what, ns, field, strings.Join(extra, ", "), describe(filter))
	}
	v := elems[0].Value()
	if v.Type == bsoncore.TypeEmbeddedDocument {
		opDoc := v.Document()
		ops := bsonutil.Elements(opDoc)
		if len(ops) > 0 && strings.HasPrefix(ops[0].Key(), "$") {
			if len(ops) != 1 || ops[0].Key() != "$eq" {
				names := make([]string, len(ops))
				for i, o := range ops {
					names[i] = o.Key()
				}
				return nil, mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
					"query operators [%s] on the shard key %q of sharded collection %s; only exact equality "+
						"({%s: <value>} or {%s: {$eq: <value>}}) can be routed to a single shard (filter: %s)",
					strings.Join(names, ", "), field, ns, field, field, describe(filter))
			}
			v = ops[0].Value()
		}
	}
	return Canonical(v)
}

// FromDocument returns the canonical shard-key value of a document being
// inserted. When the shard key is _id and the document has no _id, a new
// ObjectID is generated and prepended (as mongod would do) and the rewritten
// document is returned.
func FromDocument(doc bsoncore.Document, field string) ([]byte, bsoncore.Document, *mongoerr.Error) {
	if err := singleKey(doc, field); err != nil {
		return nil, nil, err
	}
	v, ok := bsonutil.Lookup(doc, field)
	if !ok {
		if field != "_id" {
			return nil, nil, mongoerr.New(mongoerr.CodeShardKeyNotFound,
				"document does not contain the shard key field %q; every document inserted into a sharded "+
					"collection must contain the shard key", field)
		}
		oid := bson.NewObjectID()
		out := make([]byte, 0, len(doc)+17)
		idx, out := bsoncore.AppendDocumentStart(out)
		out = bsoncore.AppendObjectIDElement(out, "_id", oid)
		out = append(out, doc[4:len(doc)-1]...)
		doc = bsonutil.EndDocument(out, idx)
		v = bsoncore.Value{Type: bsoncore.TypeObjectID, Data: oid[:]}
	}
	c, err := Canonical(v)
	if err != nil {
		return nil, nil, err
	}
	return c, doc, nil
}

// CheckUpdate verifies that the update modification u (the "u" field of an
// update statement) does not change or remove the shard key field, whose
// value in the statement's filter has canonical bytes key.
func CheckUpdate(u bsoncore.Value, field string, key []byte) *mongoerr.Error {
	switch u.Type {
	case bsoncore.TypeArray:
		return mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
			"aggregation pipeline-style updates on sharded collections, because the shim cannot verify that "+
				"the pipeline leaves the shard key %q unchanged; use update operators or a replacement document", field)
	case bsoncore.TypeEmbeddedDocument:
	default:
		return mongoerr.New(mongoerr.CodeFailedToParse,
			"update modification must be a document or a pipeline, got %s", u.Type)
	}
	doc := u.Document()
	elems := bsonutil.Elements(doc)
	if len(elems) == 0 || !strings.HasPrefix(elems[0].Key(), "$") {
		return checkReplacement(doc, field, key)
	}
	for _, op := range elems {
		if op.Value().Type != bsoncore.TypeEmbeddedDocument {
			continue // malformed; the shard rejects it.
		}
		for _, f := range bsonutil.Elements(op.Value().Document()) {
			path := f.Key()
			if op.Key() == "$rename" && f.Value().Type == bsoncore.TypeString && touches(f.Value().StringValue(), field) {
				return keyChangeError(field, op.Key(), f.Value().StringValue())
			}
			if !touches(path, field) {
				continue
			}
			if (op.Key() == "$set" || op.Key() == "$setOnInsert") && path == field && sameKey(f.Value(), key) {
				continue // setting the shard key to its current value is a no-op.
			}
			return keyChangeError(field, op.Key(), path)
		}
	}
	return nil
}

func checkReplacement(doc bsoncore.Document, field string, key []byte) *mongoerr.Error {
	if err := singleKey(doc, field); err != nil {
		return err
	}
	v, ok := bsonutil.Lookup(doc, field)
	if !ok {
		if field == "_id" {
			return nil // replacements always preserve _id.
		}
		return mongoerr.New(mongoerr.CodeImmutableField,
			"replacement document must contain the shard key field %q with its current value; replacing a "+
				"document without its shard key would remove the shard key, and changing the shard key value "+
				"is not allowed", field)
	}
	if !sameKey(v, key) {
		return mongoerr.New(mongoerr.CodeImmutableField,
			"replacement document changes the value of the shard key %q; updates that change the shard key "+
				"value are not allowed (they would require moving the document to a different shard)", field)
	}
	return nil
}

// singleKey rejects a document that contains the shard key field more than
// once. MongoDB stores such a document with both fields and matches the
// first, but Amazon DocumentDB keeps only the last, so the document would
// be stored on the cluster of the first value with the second value.
func singleKey(doc bsoncore.Document, field string) *mongoerr.Error {
	if n := bsonutil.Count(doc, field); n > 1 {
		return mongoerr.New(mongoerr.CodeBadValue,
			"document contains the shard key field %q %d times; documents in sharded collections must contain it "+
				"exactly once, because servers disagree on which of several values counts", field, n)
	}
	return nil
}

func touches(path, field string) bool {
	return path == field || strings.HasPrefix(path, field+".")
}

func sameKey(v bsoncore.Value, key []byte) bool {
	c, err := Canonical(v)
	return err == nil && bytes.Equal(c, key)
}

func keyChangeError(field, op, path string) *mongoerr.Error {
	return mongoerr.New(mongoerr.CodeImmutableField,
		"update operator %s on %q would modify the shard key %q; updates that change the shard key value "+
			"are not allowed (they would require moving the document to a different shard)", op, path, field)
}

// describe renders a (possibly large) filter for error messages.
func describe(doc bsoncore.Document) string {
	s := doc.String()
	const max = 256
	if len(s) > max {
		s = s[:max] + "..."
	}
	return s
}
