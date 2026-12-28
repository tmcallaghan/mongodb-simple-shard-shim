package main

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// upsert is an expected entry of an update reply's upserted array.
type upsert struct {
	index int
	id    any
}

// writeWant is the expected outcome of an insert, update or delete command.
type writeWant struct {
	n         int
	nModified int   // -1 for inserts and deletes, whose replies have no nModified
	dups      []int // indexes of the expected duplicate-key write errors
	upserted  []upsert
}

// checkWrite compares a write reply with want. It returns "" if they match.
func checkWrite(r bson.Raw, want writeWant) string {
	var p []string
	if ok, found := num(r, "ok"); !found || ok != 1 {
		p = append(p, "ok is "+field(r, "ok"))
	}
	if wce, err := r.LookupErr("writeConcernError"); err == nil {
		p = append(p, "writeConcernError "+wce.String())
	}
	if n, found := num(r, "n"); !found || n != int64(want.n) {
		p = append(p, fmt.Sprintf("n is %s, want %d", field(r, "n"), want.n))
	}
	if m, found := num(r, "nModified"); want.nModified >= 0 && (!found || m != int64(want.nModified)) {
		p = append(p, fmt.Sprintf("nModified is %s, want %d", field(r, "nModified"), want.nModified))
	}
	var gotErrs, wantErrs []string
	for _, d := range docs(r.Lookup("writeErrors")) {
		index, _ := num(d, "index")
		code, _ := num(d, "code")
		gotErrs = append(gotErrs, fmt.Sprintf("index %d code %d", index, code))
	}
	for _, i := range want.dups {
		wantErrs = append(wantErrs, fmt.Sprintf("index %d code %d", i, codeDuplicateKey))
	}
	if !slices.Equal(gotErrs, wantErrs) {
		p = append(p, fmt.Sprintf("write errors are %v, want %v", gotErrs, wantErrs))
	}
	var gotUps, wantUps []string
	for _, d := range docs(r.Lookup("upserted")) {
		index, _ := num(d, "index")
		gotUps = append(gotUps, fmt.Sprintf("index %d _id %s", index, d.Lookup("_id")))
	}
	for _, u := range want.upserted {
		t, data, _ := bson.MarshalValue(u.id)
		wantUps = append(wantUps, fmt.Sprintf("index %d _id %s", u.index, bson.RawValue{Type: t, Value: data}))
	}
	if !slices.Equal(gotUps, wantUps) {
		p = append(p, fmt.Sprintf("upserted are %v, want %v", gotUps, wantUps))
	}
	return strings.Join(p, "; ")
}

// checkFind checks the reply of a find or aggregate (what) for key k, whose
// expected version is v (0: absent) and counter n. With proj, the command
// projected v and n.
func (s *session) checkFind(r bson.Raw, what string, k int, v, n int64, proj bool) string {
	cursor, _ := r.Lookup("cursor").DocumentOK()
	id, idOK := cursor.Lookup("id").Int64OK()
	batch := docs(cursor.Lookup("firstBatch"))
	want := 0
	if v != 0 {
		want = 1
	}
	ok, _ := num(r, "ok")
	switch {
	case ok != 1:
		return "ok is " + field(r, "ok")
	case !idOK || id != 0:
		return "the reply has no exhausted cursor (cursor.id 0)"
	case len(batch) != want:
		return fmt.Sprintf("the %s returned %d documents, want %d", what, len(batch), want)
	case want == 0:
		return ""
	}
	return s.checkDoc(batch[0], k, v, n, proj)
}

// checkDoc checks that d is the document with key k, version v (0: it must
// not exist) and counter n: exactly its fields, with exactly their values
// and BSON types. With proj it checks the projection {_id, v, n}. Field
// order is not checked here; comparing with the reference covers it.
func (s *session) checkDoc(d bson.Raw, k int, v, n int64, proj bool) string {
	if v == 0 {
		return fmt.Sprintf("document k=%d should not exist (it was deleted or never inserted): %s", k, ext(d))
	}
	want := s.doc(k, v, n)
	if proj {
		want = bson.D{{Key: "_id", Value: keyValue(k)}, {Key: "v", Value: v}, {Key: "n", Value: n}}
	}
	elems, err := d.Elements()
	match := err == nil && len(elems) == len(want)
	for _, e := range want {
		match = match && sameValue(d.Lookup(e.Key), e.Value)
	}
	if !match {
		return fmt.Sprintf("document k=%d is %s, want %s", k, ext(d), ext(want))
	}
	return ""
}

// sameValue reports whether rv has exactly the BSON type and value of want.
func sameValue(rv bson.RawValue, want any) bool {
	t, data, _ := bson.MarshalValue(want)
	return rv.Type == t && bytes.Equal(rv.Value, data)
}

// num returns a numeric reply field as an int64.
func num(r bson.Raw, key string) (int64, bool) {
	v := r.Lookup(key)
	switch v.Type {
	case bson.TypeInt32:
		return int64(v.Int32()), true
	case bson.TypeInt64:
		return v.Int64(), true
	case bson.TypeDouble:
		f := v.Double()
		return int64(f), f == float64(int64(f))
	}
	return 0, false
}

// field renders a reply field for messages: integers plainly, other values
// as canonical extended JSON.
func field(r bson.Raw, key string) string {
	v := r.Lookup(key)
	if n, ok := num(r, key); ok {
		return strconv.FormatInt(n, 10)
	}
	if v.Type == 0 {
		return "missing"
	}
	return v.String()
}

// docs returns the documents of an array value; other values have none.
func docs(v bson.RawValue) []bson.Raw {
	arr, _ := v.ArrayOK()
	vals, _ := arr.Values()
	var out []bson.Raw
	for _, e := range vals {
		d, _ := e.DocumentOK()
		out = append(out, d)
	}
	return out
}

// serverFields are reply fields that describe one particular server.
// DocumentDB adds waitedMS (time the server waited) to find replies; the
// shim's find replies, which it builds itself, have only cursor and ok.
var serverFields = map[string]bool{
	"$clusterTime": true, "operationTime": true, "electionId": true, "opTime": true,
	"lastCommittedOpTime": true, "topologyVersion": true, "$gleStats": true, "waitedMS": true,
}

// normalize returns a reply without the fields that describe a particular
// server, with its top-level fields sorted (the shim builds merged replies
// in its own field order) and the fields of each write error sorted, so that
// the replies of the shim and of the reference can be compared byte for
// byte.
func normalize(r bson.Raw) []byte {
	elems, _ := r.Elements()
	var out bson.D
	for _, e := range elems {
		if serverFields[e.Key()] {
			continue
		}
		var v any = e.Value()
		if e.Key() == "writeErrors" {
			var errs bson.A
			for _, d := range docs(e.Value()) {
				errs = append(errs, sortedFields(d))
			}
			v = errs
		}
		out = append(out, bson.E{Key: e.Key(), Value: v})
	}
	slices.SortFunc(out, func(a, b bson.E) int { return cmp.Compare(a.Key, b.Key) })
	b, _ := bson.Marshal(out)
	return b
}

func sortedFields(d bson.Raw) bson.D {
	elems, _ := d.Elements()
	out := bson.D{}
	for _, e := range elems {
		out = append(out, bson.E{Key: e.Key(), Value: e.Value()})
	}
	slices.SortFunc(out, func(a, b bson.E) int { return cmp.Compare(a.Key, b.Key) })
	return out
}

// ext renders v as canonical extended JSON, shortened if long.
func ext(v any) string {
	b, err := bson.MarshalExtJSON(v, true, false)
	if err != nil {
		return fmt.Sprintf("<%T: %v>", v, err)
	}
	if len(b) > 600 {
		return fmt.Sprintf("%s... (%d bytes)", b[:600], len(b))
	}
	return string(b)
}

// scan calls fn with every document of coll. fn must not retain d.
func scan(ctx context.Context, coll *mongo.Collection, fn func(d bson.Raw)) error {
	cur, err := coll.Find(ctx, bson.D{}, options.Find().SetBatchSize(1000))
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		fn(cur.Current)
	}
	return cur.Err()
}
