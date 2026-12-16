package bsonutil

import (
	"encoding/binary"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// allTypes is a document containing every BSON type, nested.
func allTypes(t testing.TB) []byte {
	dec, _ := bson.ParseDecimal128("1.5")
	inner := bson.D{{Key: "s", Value: "x"}, {Key: "a", Value: bson.A{1, "y", bson.D{{Key: "z", Value: true}}}}}
	b, err := bson.Marshal(bson.D{
		{Key: "double", Value: 1.5}, {Key: "string", Value: "str"}, {Key: "doc", Value: inner},
		{Key: "array", Value: bson.A{1, 2}}, {Key: "binary", Value: bson.Binary{Subtype: 4, Data: []byte{1, 2}}},
		{Key: "undefined", Value: bson.Undefined{}}, {Key: "oid", Value: bson.NewObjectID()}, {Key: "bool", Value: true},
		{Key: "date", Value: bson.DateTime(5)}, {Key: "null", Value: bson.Null{}}, {Key: "regex", Value: bson.Regex{Pattern: "a", Options: "i"}},
		{Key: "dbptr", Value: bson.DBPointer{DB: "db.c", Pointer: bson.NewObjectID()}}, {Key: "js", Value: bson.JavaScript("f()")},
		{Key: "symbol", Value: bson.Symbol("s")}, {Key: "cws", Value: bson.CodeWithScope{Code: "f()", Scope: bson.D{{Key: "x", Value: 1}}}},
		{Key: "int32", Value: int32(1)}, {Key: "ts", Value: bson.Timestamp{T: 1, I: 2}}, {Key: "int64", Value: int64(1)},
		{Key: "dec", Value: dec}, {Key: "min", Value: bson.MinKey{}}, {Key: "max", Value: bson.MaxKey{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestValidateAcceptsAllTypes(t *testing.T) {
	if err := Validate(allTypes(t)); err != nil {
		t.Fatal(err)
	}
	old := doc(cat([]byte{0x05, 'a', 0}, i32(6), []byte{2}, i32(2), []byte{7, 8})...)
	if err := Validate(old); err != nil {
		t.Fatalf("valid old-style binary rejected: %v", err)
	}
	walk(old)
	if err := Validate(bsoncore.NewDocumentBuilder().Build()); err != nil {
		t.Fatal(err)
	}
}

// doc wraps raw element bytes (type, key, value) in a document.
func doc(elems ...byte) []byte {
	b := binary.LittleEndian.AppendUint32(nil, uint32(4+len(elems)+1))
	return append(append(b, elems...), 0)
}

func i32(n int32) []byte { return binary.LittleEndian.AppendUint32(nil, uint32(n)) }

func cat(parts ...[]byte) []byte {
	var b []byte
	for _, p := range parts {
		b = append(b, p...)
	}
	return b
}

func TestValidateRejects(t *testing.T) {
	nested := func(depth int) []byte {
		d := doc()
		for range depth {
			d = doc(cat([]byte{0x03, 'a', 0}, d)...)
		}
		return d
	}
	cases := map[string][]byte{
		"short":                 {5, 0, 0},
		"length mismatch":       append(doc(), 0),
		"missing terminator":    {5, 0, 0, 0, 1},
		"unterminated key":      doc(0x10, 'a'),
		"truncated int32":       doc(0x10, 'a', 0, 1, 2),
		"truncated double":      doc(0x01, 'a', 0, 1),
		"truncated oid":         doc(0x07, 'a', 0, 1),
		"truncated decimal":     doc(0x13, 'a', 0, 1),
		"bad bool":              doc(0x08, 'a', 0, 2),
		"missing bool":          doc(0x08, 'a', 0),
		"zero string length":    doc(cat([]byte{0x02, 'a', 0}, i32(0))...),
		"negative string len":   doc(cat([]byte{0x02, 'a', 0}, i32(-5), []byte{0})...),
		"long string length":    doc(cat([]byte{0x02, 'a', 0}, i32(50), []byte{'x', 0})...),
		"string without NUL":    doc(cat([]byte{0x02, 'a', 0}, i32(2), []byte{'x', 'y'})...),
		"short string prefix":   doc(0x02, 'a', 0, 1),
		"bad nested doc length": doc(cat([]byte{0x03, 'a', 0}, i32(3), []byte{0, 0})...),
		"short nested prefix":   doc(0x03, 'a', 0, 1),
		"bad nested contents":   doc(cat([]byte{0x04, 'a', 0}, doc(0x10, 'b', 0, 1))...),
		"too deep":              nested(MaxDepth),
		"short binary":          doc(0x05, 'a', 0, 1, 0),
		"negative binary len":   doc(cat([]byte{0x05, 'a', 0}, i32(-1), []byte{0})...),
		"long binary length":    doc(cat([]byte{0x05, 'a', 0}, i32(10), []byte{0, 1})...),
		"old binary too short":  doc(cat([]byte{0x05, 'a', 0}, i32(0), []byte{2})...),
		"old binary bad inner":  doc(cat([]byte{0x05, 'a', 0}, i32(5), []byte{2}, i32(7), []byte{1})...),
		"regex no pattern NUL":  doc(0x0B, 'a', 0, 'x'),
		"regex no options NUL":  doc(0x0B, 'a', 0, 'x', 0, 'i'),
		"dbpointer bad string":  doc(cat([]byte{0x0C, 'a', 0}, i32(0))...),
		"dbpointer short oid":   doc(cat([]byte{0x0C, 'a', 0}, i32(1), []byte{0, 1, 2})...),
		"cws short total":       doc(cat([]byte{0x0F, 'a', 0}, i32(5), []byte{0})...),
		"cws bad string":        doc(cat([]byte{0x0F, 'a', 0}, i32(14), i32(0), make([]byte, 6))...),
		"cws bad scope":         doc(cat([]byte{0x0F, 'a', 0}, i32(15), i32(1), []byte{0}, i32(6), []byte{0, 0})...),
		"unknown type":          doc(0x42, 'a', 0),
	}
	for name, b := range cases {
		if err := Validate(b); err == nil {
			t.Errorf("%s: accepted %x", name, b)
		}
	}
	if err := Validate(nested(MaxDepth - 1)); err != nil {
		t.Errorf("depth %d rejected: %v", MaxDepth, err)
	}
	err := Validate(doc(cat([]byte{0x02, 'k', 'e', 'y', 0}, i32(0))...))
	if err == nil || !strings.Contains(err.Error(), `field "key"`) {
		t.Errorf("error does not name the field: %v", err)
	}
}

// walk reads every value of a document recursively with the bsoncore
// accessors the shim uses; it panics on malformed input.
func walk(d bsoncore.Document) {
	elems, err := d.Elements()
	if err != nil {
		panic(err)
	}
	for _, e := range elems {
		v := e.Value()
		switch v.Type {
		case bsoncore.TypeEmbeddedDocument:
			walk(v.Document())
		case bsoncore.TypeArray:
			walk(bsoncore.Document(v.Array()))
		case bsoncore.TypeString:
			_ = v.StringValue()
		case bsoncore.TypeBinary:
			v.Binary()
		case bsoncore.TypeCodeWithScope:
			_, scope := v.CodeWithScope()
			walk(scope)
		case bsoncore.TypeRegex:
			v.Regex()
		case bsoncore.TypeDBPointer:
			v.DBPointer()
		case bsoncore.TypeJavaScript:
			v.JavaScript()
		case bsoncore.TypeSymbol:
			v.Symbol()
		}
		_ = v.String()
	}
}

// FuzzValidate checks that whatever Validate accepts can be fully read
// without panicking, which is what the shim relies on.
func FuzzValidate(f *testing.F) {
	f.Add(allTypes(f))
	f.Add(doc(cat([]byte{0x02, 'a', 0}, i32(0))...))
	f.Fuzz(func(t *testing.T, b []byte) {
		if Validate(b) != nil {
			return
		}
		walk(b)
	})
}
