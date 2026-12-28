package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/shardkey"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func TestCheckWrite(t *testing.T) {
	ok := bson.E{Key: "ok", Value: 1.0}
	cases := []struct {
		reply bson.D
		want  writeWant
		msg   string // "" if the reply matches
	}{
		{bson.D{{Key: "n", Value: int32(2)}, ok}, writeWant{n: 2, nModified: -1}, ""},
		{bson.D{{Key: "n", Value: int64(2)}, ok}, writeWant{n: 2, nModified: -1}, ""},
		{bson.D{{Key: "n", Value: 2.0}, {Key: "ok", Value: int32(1)}}, writeWant{n: 2, nModified: -1}, ""},
		{bson.D{{Key: "n", Value: 2.5}, ok}, writeWant{n: 2, nModified: -1}, `n is {"$numberDouble":"2.5"}, want 2`},
		{bson.D{{Key: "n", Value: "2"}, ok}, writeWant{n: 2, nModified: -1}, `n is "2", want 2`},
		{bson.D{ok}, writeWant{n: 0, nModified: -1}, "n is missing, want 0"},
		{bson.D{{Key: "n", Value: int32(1)}}, writeWant{n: 1, nModified: -1}, "ok is missing"},
		{bson.D{{Key: "n", Value: int32(1)}, {Key: "nModified", Value: int32(0)}, ok}, writeWant{n: 1, nModified: 1}, "nModified is 0, want 1"},
		{bson.D{{Key: "n", Value: int32(1)}, ok}, writeWant{n: 1, nModified: 1}, "nModified is missing, want 1"},
		{bson.D{{Key: "n", Value: int32(1)}, {Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 64}}}, ok},
			writeWant{n: 1, nModified: -1}, "writeConcernError"},
		{bson.D{{Key: "n", Value: int32(1)}, {Key: "writeErrors", Value: bson.A{
			bson.D{{Key: "index", Value: int32(1)}, {Key: "code", Value: int32(11000)}}}}, ok},
			writeWant{n: 1, nModified: -1, dups: []int{1}}, ""},
		{bson.D{{Key: "n", Value: int32(1)}, {Key: "writeErrors", Value: bson.A{
			bson.D{{Key: "index", Value: int32(1)}, {Key: "code", Value: int32(2)}}}}, ok},
			writeWant{n: 1, nModified: -1, dups: []int{1}}, "write errors are [index 1 code 2], want [index 1 code 11000]"},
		{bson.D{{Key: "n", Value: int32(1)}, ok}, writeWant{n: 1, nModified: -1, dups: []int{0}}, "write errors are [], want [index 0 code 11000]"},
		{bson.D{{Key: "n", Value: int32(1)}, {Key: "nModified", Value: int32(0)}, {Key: "upserted", Value: bson.A{
			bson.D{{Key: "index", Value: int32(0)}, {Key: "_id", Value: int64(4)}}}}, ok},
			writeWant{n: 1, upserted: []upsert{{0, int64(4)}}}, ""},
		{bson.D{{Key: "n", Value: int32(1)}, {Key: "nModified", Value: int32(0)}, {Key: "upserted", Value: bson.A{
			bson.D{{Key: "index", Value: int32(0)}, {Key: "_id", Value: int32(4)}}}}, ok},
			writeWant{n: 1, upserted: []upsert{{0, int64(4)}}}, `upserted are [index 0 _id {"$numberInt":"4"}], want [index 0 _id {"$numberLong":"4"}]`},
	}
	for i, tc := range cases {
		got := checkWrite(reply(tc.reply), tc.want)
		if (tc.msg == "") != (got == "") || !strings.Contains(got, tc.msg) {
			t.Errorf("case %d: got %q, want %q", i, got, tc.msg)
		}
	}
}

func TestCheckFind(t *testing.T) {
	s := &session{c: Config{Key: "userId"}, pad: "pp"}
	full := s.doc(2, 7, 3)
	cursor := func(id int64, docs ...any) bson.D {
		return bson.D{{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: bson.A(docs)}, {Key: "id", Value: id}}}, {Key: "ok", Value: 1.0}}
	}
	cases := []struct {
		reply bson.D
		v     int64
		proj  bool
		msg   string
	}{
		{cursor(0, full), 7, false, ""},
		{cursor(0), 0, false, ""},
		{cursor(0, bson.D{{Key: "_id", Value: int64(2)}, {Key: "v", Value: int64(7)}, {Key: "n", Value: int64(3)}}), 7, true, ""},
		{cursor(0, full), 7, true, "document k=2 is "},
		{cursor(0, full), 0, false, "the find returned 1 documents, want 0"},
		{cursor(0), 7, false, "the find returned 0 documents, want 1"},
		{cursor(5, full), 7, false, "no exhausted cursor"},
		{bson.D{{Key: "ok", Value: 1.0}}, 7, false, "no exhausted cursor"},
		{bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "x"}}, 7, false, "ok is 0"},
		{cursor(0, s.doc(2, 8, 3)), 7, false, "document k=2 is "},
		{cursor(0, s.doc(2, 7, 4)), 7, false, "document k=2 is "},
		{cursor(0, append(s.doc(2, 7, 3), bson.E{Key: "extra", Value: 1})), 7, false, "document k=2 is "},
		{cursor(0, s.doc(2, 7, 3)[1:]), 7, false, "document k=2 is "},
		// Same fields, other order: the model accepts it (the reference
		// comparison does not).
		{cursor(0, append(bson.D{full[5]}, full[:5]...)), 7, false, ""},
		// int32 instead of int64.
		{cursor(0, bson.D{full[0], full[1], {Key: "k", Value: int32(2)}, full[3], full[4], full[5]}), 7, false, "document k=2 is "},
	}
	for i, tc := range cases {
		got := s.checkFind(reply(tc.reply), "find", 2, tc.v, 3, tc.proj)
		if (tc.msg == "") != (got == "") || !strings.Contains(got, tc.msg) {
			t.Errorf("case %d: got %q, want %q", i, got, tc.msg)
		}
	}
}

func TestNormalize(t *testing.T) {
	a := reply(bson.D{{Key: "n", Value: int32(1)}, {Key: "writeErrors", Value: bson.A{bson.D{{Key: "index", Value: int32(0)},
		{Key: "code", Value: int32(11000)}, {Key: "errmsg", Value: "dup"}}}}, {Key: "ok", Value: 1.0},
		{Key: "$clusterTime", Value: bson.D{{Key: "clusterTime", Value: bson.Timestamp{T: 1}}}}, {Key: "operationTime", Value: bson.Timestamp{T: 1}}, {Key: "waitedMS", Value: int64(0)}})
	b := reply(bson.D{{Key: "ok", Value: 1.0}, {Key: "writeErrors", Value: bson.A{bson.D{{Key: "code", Value: int32(11000)},
		{Key: "errmsg", Value: "dup"}, {Key: "index", Value: int32(0)}}}}, {Key: "n", Value: int32(1)}})
	if !slices.Equal(normalize(a), normalize(b)) {
		t.Fatalf("%s != %s", ext(bson.Raw(normalize(a))), ext(bson.Raw(normalize(b))))
	}
	for _, other := range []bson.D{
		{{Key: "ok", Value: 1.0}, {Key: "n", Value: int64(1)}},
		{{Key: "ok", Value: 1.0}, {Key: "n", Value: int32(1)}, {Key: "writeErrors", Value: bson.A{bson.D{{Key: "index", Value: int32(0)},
			{Key: "code", Value: int32(11000)}, {Key: "errmsg", Value: "other"}}}}},
	} {
		if slices.Equal(normalize(b), normalize(reply(other))) {
			t.Errorf("%s normalizes like %s", ext(other), ext(b))
		}
	}
}

func TestHistogram(t *testing.T) {
	// Buckets are contiguous and increasing, and every value lies in its
	// bucket, which is at most 1/16 wide.
	prev := uint64(0)
	for i := 0; i < 976; i++ {
		upper := bucketUpper(i)
		if i > 0 && upper <= prev {
			t.Fatalf("bucket %d upper %d <= %d", i, upper, prev)
		}
		lower := prev + 1
		if i == 0 {
			lower = 0
		}
		if bucket(lower) != i || bucket(upper) != i || (i >= 32 && float64(upper-lower+1) > float64(lower)/16+1) {
			t.Fatalf("bucket %d = [%d, %d]: bucket(lower)=%d bucket(upper)=%d", i, lower, upper, bucket(lower), bucket(upper))
		}
		prev = upper
	}
	if bucket(^uint64(0)) != 975 {
		t.Fatalf("max bucket %d", bucket(^uint64(0)))
	}
	var h, empty histogram
	for i := 1; i <= 1000; i++ {
		h.add(time.Duration(i) * time.Millisecond)
	}
	var m histogram
	m.merge(&h)
	m.merge(&empty)
	for _, c := range []struct{ q, want float64 }{{0.5, 500}, {0.99, 990}, {1, 1000}} {
		if got := m.quantile(c.q); got < c.want || got > c.want*1.07 {
			t.Errorf("quantile %v = %v, want about %v", c.q, got, c.want)
		}
	}
	if m.n != 1000 || ms(m.max) != 1000 || empty.quantile(0.5) != 0 {
		t.Fatalf("n %d max %v", m.n, m.max)
	}
}

func TestSample(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for _, c := range [][2]int{{10, 10}, {10, 1}, {1000, 50}, {1, 1}} {
		for range 100 {
			got := sample(rng, c[0], c[1])
			s := slices.Clone(got)
			slices.Sort(s)
			if len(got) != c[1] || len(slices.Compact(s)) != c[1] || s[0] < 0 || s[len(s)-1] >= c[0] {
				t.Fatalf("sample(%d, %d) = %v", c[0], c[1], got)
			}
		}
	}
}

// TestFilterValues checks that every filter variant of a key is the key
// value, an equal number of another type, or $eq of the key value, and
// routes like it.
func TestFilterValues(t *testing.T) {
	canonical := func(v any) []byte {
		typ, data, _ := bson.MarshalValue(v)
		c, err := shardkey.Canonical(bsoncore.Value{Type: bsoncore.Type(typ), Data: data})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	for _, k := range []int{0, 1, 2, 3, 1 << 30} {
		want := canonical(keyValue(k))
		types := map[bson.Type]bool{}
		for r := range 4 {
			v := filterValue(k, r)
			if d, ok := v.(bson.D); ok {
				if len(d) != 1 || d[0].Key != "$eq" {
					t.Fatalf("k %d variant %d: %v", k, r, v)
				}
				v = d[0].Value
				types[bson.TypeEmbeddedDocument] = true
			} else {
				typ, _, _ := bson.MarshalValue(v)
				types[typ] = true
			}
			if !slices.Equal(canonical(v), want) {
				t.Fatalf("k %d variant %d: %v routes differently", k, r, v)
			}
		}
		if (k%2 == 0 && len(types) != 4) || (k%2 == 1 && len(types) != 2) {
			t.Errorf("k %d variants %v", k, types)
		}
	}
}

func TestKeysOf(t *testing.T) {
	c := Config{Keys: 10, Workers: 4}
	if got := []int{keysOf(c, 0), keysOf(c, 1), keysOf(c, 2), keysOf(c, 3)}; !slices.Equal(got, []int{3, 3, 2, 2}) {
		t.Fatal(got)
	}
}

func TestConnectWithCredentials(t *testing.T) {
	c := config(t, "users")
	c.Username, c.Password = "user", "password"
	s, err := connect(c)
	if err != nil {
		t.Fatal(err)
	}
	s.close()
}

func TestDBRunnerError(t *testing.T) {
	s, err := connect(config(t, "users"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if _, err := s.ref.r.run(context.Background(), bson.D{{Key: "noSuchCommand", Value: 1}}); err == nil {
		t.Fatal("no error")
	}
}

func TestFailureString(t *testing.T) {
	f := Failure{Phase: "run", Target: "shim", Op: "find", Worker: 3, Message: "m"}
	if f.String() != "[run] worker 3, find on shim: m" {
		t.Fatal(f.String())
	}
	f.Op = ""
	if f.String() != "[run] shim: m" {
		t.Fatal(f.String())
	}
	if s := fmt.Sprintf("%+v", Config{Password: "hunter2"}); strings.Contains(s, "hunter2") || !strings.Contains(s, "<redacted>") {
		t.Fatal(s)
	}
}
