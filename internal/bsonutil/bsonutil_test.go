package bsonutil

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func TestElementsAndFirstKey(t *testing.T) {
	doc := bsoncore.NewDocumentBuilder().AppendInt32("a", 1).AppendString("b", "x").Build()
	if got := len(Elements(doc)); got != 2 {
		t.Fatalf("Elements = %d, want 2", got)
	}
	if got := FirstKey(doc); got != "a" {
		t.Fatalf("FirstKey = %q", got)
	}
	if got := FirstKey(bsoncore.NewDocumentBuilder().Build()); got != "" {
		t.Fatalf("FirstKey(empty) = %q", got)
	}
	if got := Elements(bsoncore.Document{1, 2}); got != nil {
		t.Fatalf("Elements(malformed) = %v", got)
	}
}

func TestValues(t *testing.T) {
	arr := bsoncore.NewArrayBuilder().AppendInt32(1).AppendInt32(2).Build()
	if got := len(Values(arr)); got != 2 {
		t.Fatalf("Values = %d", got)
	}
}

func TestLookup(t *testing.T) {
	doc := bsoncore.NewDocumentBuilder().AppendInt32("a", 7).Build()
	v, ok := Lookup(doc, "a")
	if !ok || v.Int32() != 7 {
		t.Fatalf("Lookup(a) = %v, %v", v, ok)
	}
	if _, ok := Lookup(doc, "missing"); ok {
		t.Fatal("Lookup(missing) found")
	}
}

func TestDuplicateAndCount(t *testing.T) {
	build := func(keys ...string) bsoncore.Document {
		b := bsoncore.NewDocumentBuilder()
		for i, k := range keys {
			b.AppendInt32(k, int32(i))
		}
		return b.Build()
	}
	many := make([]string, 40)
	for i := range many {
		many[i] = fmt.Sprintf("f%d", i)
	}
	for _, c := range []struct {
		keys []string
		dup  string
	}{
		{nil, ""},
		{[]string{"a"}, ""},
		{[]string{"a", "b", "c"}, ""},
		{[]string{"a", "b", "a"}, "a"},
		{[]string{"a", "b", "b", "a"}, "b"},
		{many, ""},
		{append(slices.Clone(many), "x", "f3", "x"), "f3"},
	} {
		got, ok := Duplicate(build(c.keys...))
		if got != c.dup || ok != (c.dup != "") {
			t.Errorf("Duplicate(%v) = %q, %v; want %q", c.keys, got, ok, c.dup)
		}
	}
	doc := build("a", "b", "a", "a")
	if Count(doc, "a") != 3 || Count(doc, "b") != 1 || Count(doc, "c") != 0 {
		t.Errorf("Count: %d %d %d", Count(doc, "a"), Count(doc, "b"), Count(doc, "c"))
	}
}

func val(build func(*bsoncore.DocumentBuilder)) bsoncore.Value {
	b := bsoncore.NewDocumentBuilder()
	build(b)
	return b.Build().Index(0).Value()
}

func TestAsInt64(t *testing.T) {
	cases := []struct {
		name string
		v    bsoncore.Value
		want int64
		ok   bool
	}{
		{"int32", val(func(b *bsoncore.DocumentBuilder) { b.AppendInt32("x", -5) }), -5, true},
		{"int64", val(func(b *bsoncore.DocumentBuilder) { b.AppendInt64("x", 1<<40) }), 1 << 40, true},
		{"integral double", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", 3) }), 3, true},
		{"fractional double", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", 3.5) }), 0, false},
		{"huge double", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", 1e19) }), 0, false},
		{"2^63", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", math.Pow(2, 63)) }), 0, false},
		{"-2^63", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", -math.Pow(2, 63)) }), math.MinInt64, true},
		{"nan", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", math.NaN()) }), 0, false},
		{"inf", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", math.Inf(1)) }), 0, false},
		{"string", val(func(b *bsoncore.DocumentBuilder) { b.AppendString("x", "1") }), 0, false},
	}
	for _, c := range cases {
		got, ok := AsInt64(c.v)
		if got != c.want || ok != c.ok {
			t.Errorf("%s: AsInt64 = %d, %v; want %d, %v", c.name, got, ok, c.want, c.ok)
		}
	}
}

func TestAsBool(t *testing.T) {
	cases := []struct {
		name   string
		v      bsoncore.Value
		want   bool
		wantOK bool
	}{
		{"true", val(func(b *bsoncore.DocumentBuilder) { b.AppendBoolean("x", true) }), true, true},
		{"false", val(func(b *bsoncore.DocumentBuilder) { b.AppendBoolean("x", false) }), false, true},
		{"int32 1", val(func(b *bsoncore.DocumentBuilder) { b.AppendInt32("x", 1) }), true, true},
		{"int32 0", val(func(b *bsoncore.DocumentBuilder) { b.AppendInt32("x", 0) }), false, true},
		{"int64 2", val(func(b *bsoncore.DocumentBuilder) { b.AppendInt64("x", 2) }), true, true},
		{"double 0", val(func(b *bsoncore.DocumentBuilder) { b.AppendDouble("x", 0) }), false, true},
		{"string", val(func(b *bsoncore.DocumentBuilder) { b.AppendString("x", "true") }), false, false},
	}
	for _, c := range cases {
		got, ok := AsBool(c.v)
		if got != c.want || ok != c.wantOK {
			t.Errorf("%s: AsBool = %v, %v", c.name, got, ok)
		}
	}
}

func TestIsOK(t *testing.T) {
	if !IsOK(bsoncore.NewDocumentBuilder().AppendDouble("ok", 1).Build()) {
		t.Error("ok:1 not ok")
	}
	if IsOK(bsoncore.NewDocumentBuilder().AppendDouble("ok", 0).Build()) {
		t.Error("ok:0 ok")
	}
	if IsOK(bsoncore.NewDocumentBuilder().Build()) {
		t.Error("missing ok is ok")
	}
}

func TestFilter(t *testing.T) {
	doc := bsoncore.NewDocumentBuilder().AppendInt32("a", 1).AppendInt32("b", 2).AppendInt32("c", 3).Build()
	got := Filter(doc, func(k string) bool { return k != "b" })
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	want := bsoncore.NewDocumentBuilder().AppendInt32("a", 1).AppendInt32("c", 3).Build()
	if string(got) != string(want) {
		t.Fatalf("Filter = %v, want %v", got, want)
	}
}

func TestEndDocument(t *testing.T) {
	idx, b := bsoncore.AppendDocumentStart([]byte{0xAA})
	b = bsoncore.AppendInt32Element(b, "x", 1)
	b = EndDocument(b, idx)
	doc := bsoncore.Document(b[1:])
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	if doc.Lookup("x").Int32() != 1 {
		t.Fatal("x != 1")
	}
}
