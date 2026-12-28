package shardkey

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// value converts a Go value to a bsoncore.Value using the driver's encoder.
func value(t testing.TB, v any) bsoncore.Value {
	t.Helper()
	typ, data, err := bson.MarshalValue(v)
	if err != nil {
		t.Fatal(err)
	}
	return bsoncore.Value{Type: bsoncore.Type(typ), Data: data}
}

func doc(t testing.TB, d bson.D) bsoncore.Document {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func canon(t testing.TB, v any) []byte {
	t.Helper()
	c, err := Canonical(value(t, v))
	if err != nil {
		t.Fatalf("Canonical(%v): %v", v, err)
	}
	return c
}

func TestCanonicalNumericEquivalence(t *testing.T) {
	groups := [][]any{
		{int32(5), int64(5), float64(5)},
		{int32(0), int64(0), float64(0), math.Copysign(0, -1)},
		{int32(-7), int64(-7), float64(-7)},
		{int64(1 << 53), float64(1 << 53)},
		{math.NaN(), math.Float64frombits(0x7FF8000000000123)},
	}
	for _, g := range groups {
		first := canon(t, g[0])
		for _, v := range g[1:] {
			if !bytes.Equal(first, canon(t, v)) {
				t.Errorf("%v (%T) and %v (%T) canonicalize differently", g[0], g[0], v, v)
			}
		}
	}
	distinct := []any{int64(5), 5.5, "5", true, false, int64(1<<53 + 1), math.Inf(1), math.Inf(-1), 1e300}
	seen := map[string]any{}
	for _, v := range distinct {
		k := string(canon(t, v))
		if prev, dup := seen[k]; dup {
			t.Errorf("%v and %v canonicalize identically", prev, v)
		}
		seen[k] = v
	}
}

func TestCanonicalTypes(t *testing.T) {
	oid := bson.NewObjectID()
	ok := []any{
		"abc", oid, true, false, bson.DateTime(1700000000000), bson.Timestamp{T: 1, I: 2},
		bson.Binary{Subtype: 4, Data: []byte{1, 2, 3}}, 2.5,
	}
	for _, v := range ok {
		if _, err := Canonical(value(t, v)); err != nil {
			t.Errorf("Canonical(%T) = %v", v, err)
		}
	}
	// Binary subtype is part of equality.
	if bytes.Equal(canon(t, bson.Binary{Subtype: 0, Data: []byte{1}}), canon(t, bson.Binary{Subtype: 4, Data: []byte{1}})) {
		t.Error("binary subtypes collide")
	}
	// Strings and binary with the same bytes differ.
	if bytes.Equal(canon(t, "a"), canon(t, bson.Binary{Data: []byte("a")})) {
		t.Error("string and binary collide")
	}
	dec, _ := bson.ParseDecimal128("1")
	bad := []any{
		bson.Null{}, bson.A{1}, bson.D{{Key: "a", Value: 1}}, bson.Regex{Pattern: "a"}, dec, bson.MinKey{}, bson.MaxKey{},
		bson.Symbol("s"), bson.JavaScript("x"), bson.Undefined{},
	}
	for _, v := range bad {
		_, err := Canonical(value(t, v))
		if err == nil || err.Code != mongoerr.CodeBadValue || !strings.Contains(err.Message, SupportedTypes) {
			t.Errorf("Canonical(%T) = %v, want BadValue", v, err)
		}
	}
}

// TestHashStability pins the routing algorithm: changing it would move
// existing data to different shards.
func TestHashStability(t *testing.T) {
	cases := []struct {
		v     any
		hash  uint64
		shard int // with 5 shards
	}{
		{int64(1), 0, 0},
		{"user-1", 0, 0},
		{bson.ObjectID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, 0, 0},
	}
	for i := range cases {
		cases[i].hash = Hash(canon(t, cases[i].v))
		cases[i].shard = ShardFor(canon(t, cases[i].v), 5)
	}
	want := []uint64{pinnedHashInt1, pinnedHashString, pinnedHashOID}
	for i, c := range cases {
		if c.hash != want[i] {
			t.Errorf("Hash(%v) = %#x, want %#x", c.v, c.hash, want[i])
		}
		if c.shard != int(want[i]%5) {
			t.Errorf("ShardFor(%v) = %d", c.v, c.shard)
		}
	}
}

func TestShardForDistribution(t *testing.T) {
	const n, keys = 5, 100000
	counts := make([]int, n)
	for i := range keys {
		counts[ShardFor(canon(t, int64(i)), n)]++
	}
	for s, c := range counts {
		if c < keys/n*95/100 || c > keys/n*105/100 {
			t.Errorf("shard %d got %d of %d sequential keys; distribution is skewed: %v", s, c, keys, counts)
		}
	}
	if ShardFor(canon(t, "x"), 1) != 0 {
		t.Error("single shard must always be 0")
	}
}

func TestEquality(t *testing.T) {
	ok := []bson.D{
		{{Key: "k", Value: 5}},
		{{Key: "k", Value: bson.D{{Key: "$eq", Value: int64(5)}}}},
		{{Key: "k", Value: 5.0}},
	}
	for _, f := range ok {
		c, err := Equality(doc(t, f), "db.c", "k")
		if err != nil || !bytes.Equal(c, canon(t, 5)) {
			t.Errorf("Equality(%v) = %x, %v", f, c, err)
		}
	}
	cases := []struct {
		f    bson.D
		code int32
		msg  string
	}{
		{bson.D{}, mongoerr.CodeShardKeyNotFound, "must contain an exact equality match on the shard key"},
		{bson.D{{Key: "other", Value: 1}}, mongoerr.CodeShardKeyNotFound, "ambiguous"},
		{bson.D{{Key: "k", Value: 1}, {Key: "x", Value: 2}}, mongoerr.CodeNotImplemented, "additional predicates on [x]"},
		{bson.D{{Key: "k", Value: 1}, {Key: "k", Value: 2}}, mongoerr.CodeNotImplemented, "additional predicates on [k]"},
		{bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: "k", Value: 1}}}}}, mongoerr.CodeShardKeyNotFound, "exact equality"},
		{bson.D{{Key: "k", Value: bson.D{{Key: "$in", Value: bson.A{1, 2}}}}}, mongoerr.CodeNotImplemented, "operators [$in]"},
		{bson.D{{Key: "k", Value: bson.D{{Key: "$gt", Value: 1}}}}, mongoerr.CodeNotImplemented, "operators [$gt]"},
		{bson.D{{Key: "k", Value: bson.D{{Key: "$eq", Value: 1}, {Key: "$ne", Value: 2}}}}, mongoerr.CodeNotImplemented, "operators [$eq, $ne]"},
		{bson.D{{Key: "k", Value: bson.D{{Key: "a", Value: 1}}}}, mongoerr.CodeBadValue, "embedded document"},
		{bson.D{{Key: "k", Value: bson.D{}}}, mongoerr.CodeBadValue, "embedded document"},
		{bson.D{{Key: "k", Value: bson.Null{}}}, mongoerr.CodeBadValue, "null"},
		{bson.D{{Key: "k", Value: bson.Regex{Pattern: "^a"}}}, mongoerr.CodeBadValue, "regex"},
		{bson.D{{Key: "k", Value: bson.D{{Key: "$eq", Value: bson.A{1}}}}}, mongoerr.CodeBadValue, "array"},
	}
	for _, c := range cases {
		_, err := Equality(doc(t, c.f), "db.c", "k")
		if err == nil || err.Code != c.code || !strings.Contains(err.Message, c.msg) {
			t.Errorf("Equality(%v) = %v, want code %d containing %q", c.f, err, c.code, c.msg)
		}
	}
}

func TestEqualityDescribeTruncates(t *testing.T) {
	_, err := Equality(doc(t, bson.D{{Key: "x", Value: strings.Repeat("a", 1000)}}), "db.c", "k")
	if err == nil || !strings.HasSuffix(err.Message, "...)") {
		t.Fatalf("expected truncated filter in %v", err)
	}
}

// TestMatchEquality checks that the leading $match of an aggregation is held
// to exactly the rules of find filters, and that its errors name the $match
// stage and link the aggregation issue rather than the find issue.
func TestMatchEquality(t *testing.T) {
	for _, f := range []bson.D{
		{{Key: "k", Value: 5}},
		{{Key: "k", Value: bson.D{{Key: "$eq", Value: int64(5)}}}},
		{{Key: "k", Value: 5.0}},
	} {
		c, err := MatchEquality(doc(t, f), "db.c", "k")
		if err != nil || !bytes.Equal(c, canon(t, 5)) {
			t.Errorf("MatchEquality(%v) = %x, %v", f, c, err)
		}
	}
	missing := doc(t, bson.D{{Key: "other", Value: 1}})
	_, err := MatchEquality(missing, "db.c", "k")
	if err == nil || err.Code != mongoerr.CodeShardKeyNotFound ||
		!strings.HasPrefix(err.Message, "leading $match stages of aggregations on sharded collection db.c must contain") {
		t.Errorf("missing key: %v", err)
	}
	if _, ferr := Equality(missing, "db.c", "k"); ferr == nil || !strings.HasPrefix(ferr.Message, "filters on sharded collection db.c") {
		t.Errorf("find wording changed: %v", ferr)
	}
	extra := doc(t, bson.D{{Key: "k", Value: 1}, {Key: "x", Value: 2}})
	_, err = MatchEquality(extra, "db.c", "k")
	if err == nil || err.Code != mongoerr.CodeNotImplemented || !strings.Contains(err.Message, "leading $match stages") ||
		!strings.HasSuffix(err.Message, "issues/5)") {
		t.Errorf("extra predicate: %v", err)
	}
	if _, ferr := Equality(extra, "db.c", "k"); ferr == nil || !strings.HasSuffix(ferr.Message, "issues/4)") {
		t.Errorf("find issue changed: %v", ferr)
	}
	for _, f := range []bson.D{
		{{Key: "k", Value: bson.D{{Key: "$gt", Value: 1}}}},
		{{Key: "k", Value: bson.Null{}}},
		{{Key: "$and", Value: bson.A{bson.D{{Key: "k", Value: 1}}}}},
		{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$k", 1}}}}},
	} {
		_, ferr := Equality(doc(t, f), "db.c", "k")
		_, merr := MatchEquality(doc(t, f), "db.c", "k")
		if ferr == nil || merr == nil || ferr.Code != merr.Code {
			t.Errorf("%v: find %v, $match %v", f, ferr, merr)
		}
	}
}

func TestFromDocument(t *testing.T) {
	d := doc(t, bson.D{{Key: "_id", Value: 1}, {Key: "k", Value: "v"}})
	c, out, err := FromDocument(d, "k")
	if err != nil || !bytes.Equal(c, canon(t, "v")) || !bytes.Equal(out, d) {
		t.Fatalf("FromDocument = %x %v %v", c, out, err)
	}
	if _, _, err := FromDocument(doc(t, bson.D{{Key: "a", Value: 1}}), "k"); err == nil || err.Code != mongoerr.CodeShardKeyNotFound {
		t.Fatalf("missing key: %v", err)
	}
	if _, _, err := FromDocument(doc(t, bson.D{{Key: "k", Value: bson.A{}}}), "k"); err == nil || err.Code != mongoerr.CodeBadValue {
		t.Fatalf("array key: %v", err)
	}
	// _id is generated (and prepended) when it is the shard key.
	c, out, err = FromDocument(doc(t, bson.D{{Key: "a", Value: 1}}), "_id")
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Validate(); err != nil {
		t.Fatal(err)
	}
	elems, _ := out.Elements()
	if len(elems) != 2 || elems[0].Key() != "_id" || elems[0].Value().Type != bsoncore.TypeObjectID || elems[1].Key() != "a" {
		t.Fatalf("generated doc = %v", out)
	}
	if !bytes.Equal(c, canon(t, bson.ObjectID(elems[0].Value().ObjectID()))) {
		t.Fatal("canonical value does not match generated _id")
	}
}

func TestCheckUpdate(t *testing.T) {
	key := canon(t, 5)
	allowed := []any{
		bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "k", Value: 5.0}, {Key: "a", Value: 1}}}},
		bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "k", Value: int64(5)}}}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "kk", Value: 1}}}},
		bson.D{{Key: "$rename", Value: bson.D{{Key: "a", Value: "b"}}}},
		bson.D{{Key: "$set", Value: 1}}, // malformed: left to the shard
		bson.D{{Key: "k", Value: 5}, {Key: "a", Value: 1}},
	}
	for _, u := range allowed {
		if err := CheckUpdate(value(t, u), "k", key); err != nil {
			t.Errorf("CheckUpdate(%v) = %v", u, err)
		}
	}
	rejected := []struct {
		u    any
		code int32
		msg  string
	}{
		{bson.D{{Key: "$set", Value: bson.D{{Key: "k", Value: 6}}}}, mongoerr.CodeImmutableField, "$set on \"k\""},
		{bson.D{{Key: "$set", Value: bson.D{{Key: "k", Value: "5"}}}}, mongoerr.CodeImmutableField, "$set"},
		{bson.D{{Key: "$set", Value: bson.D{{Key: "k", Value: bson.A{5}}}}}, mongoerr.CodeImmutableField, "$set"},
		{bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "k", Value: 6}}}}, mongoerr.CodeImmutableField, "$setOnInsert"},
		{bson.D{{Key: "$set", Value: bson.D{{Key: "k.x", Value: 1}}}}, mongoerr.CodeImmutableField, "\"k.x\""},
		{bson.D{{Key: "$unset", Value: bson.D{{Key: "k", Value: ""}}}}, mongoerr.CodeImmutableField, "$unset"},
		{bson.D{{Key: "$inc", Value: bson.D{{Key: "k", Value: 0}}}}, mongoerr.CodeImmutableField, "$inc"},
		{bson.D{{Key: "$currentDate", Value: bson.D{{Key: "k", Value: true}}}}, mongoerr.CodeImmutableField, "$currentDate"},
		{bson.D{{Key: "$rename", Value: bson.D{{Key: "k", Value: "z"}}}}, mongoerr.CodeImmutableField, "$rename"},
		{bson.D{{Key: "$rename", Value: bson.D{{Key: "z", Value: "k"}}}}, mongoerr.CodeImmutableField, "$rename"},
		{bson.D{{Key: "$push", Value: bson.D{{Key: "k", Value: 1}}}}, mongoerr.CodeImmutableField, "$push"},
		{bson.D{{Key: "k", Value: 6}}, mongoerr.CodeImmutableField, "changes the value"},
		{bson.D{{Key: "a", Value: 1}}, mongoerr.CodeImmutableField, "must contain the shard key"},
		{bson.D{}, mongoerr.CodeImmutableField, "must contain the shard key"},
		{bson.A{bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}}, mongoerr.CodeNotImplemented, "pipeline"},
		{"x", mongoerr.CodeFailedToParse, "must be a document or a pipeline"},
	}
	for _, c := range rejected {
		err := CheckUpdate(value(t, c.u), "k", key)
		if err == nil || err.Code != c.code || !strings.Contains(err.Message, c.msg) {
			t.Errorf("CheckUpdate(%v) = %v, want code %d containing %q", c.u, err, c.code, c.msg)
		}
	}
}

// TestDuplicatedShardKey checks that documents holding the shard key more
// than once are rejected, even when every value is the same: DocumentDB
// keeps the last value and MongoDB matches the first.
func TestDuplicatedShardKey(t *testing.T) {
	key := canon(t, 5)
	for _, d := range []bson.D{
		{{Key: "k", Value: 5}, {Key: "k", Value: 6}},
		{{Key: "k", Value: 5}, {Key: "a", Value: 1}, {Key: "k", Value: 5}},
	} {
		if _, _, err := FromDocument(doc(t, d), "k"); err == nil || err.Code != mongoerr.CodeBadValue ||
			!strings.Contains(err.Message, `shard key field "k" 2 times`) {
			t.Errorf("FromDocument(%v) = %v", d, err)
		}
		if err := CheckUpdate(value(t, d), "k", key); err == nil || err.Code != mongoerr.CodeBadValue ||
			!strings.Contains(err.Message, "exactly once") {
			t.Errorf("replacement %v: %v", d, err)
		}
	}
	twoIDs := bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: 1}, {Key: "_id", Value: "b"}}
	if _, _, err := FromDocument(doc(t, twoIDs), "_id"); err == nil || err.Code != mongoerr.CodeBadValue {
		t.Errorf("two _ids: %v", err)
	}
	if err := CheckUpdate(value(t, twoIDs), "_id", canon(t, "a")); err == nil || err.Code != mongoerr.CodeBadValue {
		t.Errorf("replacement with two _ids: %v", err)
	}
	// Other duplicated fields are data, left to the server.
	other := bson.D{{Key: "k", Value: 5}, {Key: "a", Value: 1}, {Key: "a", Value: 2}}
	if _, _, err := FromDocument(doc(t, other), "k"); err != nil {
		t.Errorf("duplicated non-key field: %v", err)
	}
	if err := CheckUpdate(value(t, other), "k", key); err != nil {
		t.Errorf("replacement with a duplicated non-key field: %v", err)
	}
	// Operator updates are checked field by field already.
	if err := CheckUpdate(value(t, bson.D{{Key: "$set", Value: bson.D{{Key: "k", Value: 5}, {Key: "k", Value: 6}}}}), "k", key); err == nil ||
		err.Code != mongoerr.CodeImmutableField {
		t.Errorf("$set of the key twice: %v", err)
	}
}

func TestCheckUpdateIDKey(t *testing.T) {
	key := canon(t, "id1")
	// Replacements preserve _id, so omitting it is fine.
	if err := CheckUpdate(value(t, bson.D{{Key: "a", Value: 1}}), "_id", key); err != nil {
		t.Fatal(err)
	}
	if err := CheckUpdate(value(t, bson.D{{Key: "_id", Value: "id1"}, {Key: "a", Value: 1}}), "_id", key); err != nil {
		t.Fatal(err)
	}
	if err := CheckUpdate(value(t, bson.D{{Key: "_id", Value: "id2"}}), "_id", key); err == nil {
		t.Fatal("changing _id accepted")
	}
}

func BenchmarkShardFor(b *testing.B) {
	v := value(b, "user-123456789")
	for b.Loop() {
		c, _ := Canonical(v)
		ShardFor(c, 5)
	}
}

func BenchmarkEquality(b *testing.B) {
	f := doc(b, bson.D{{Key: "userId", Value: int64(123456789)}})
	for b.Loop() {
		Equality(f, "db.users", "userId")
	}
}
