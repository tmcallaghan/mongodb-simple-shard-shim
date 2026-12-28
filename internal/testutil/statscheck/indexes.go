package statscheck

import (
	"bytes"
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// CheckListIndexes checks the listIndexes reply of a sharded collection
// against the per-cluster lists in the same reply. names are the clusters,
// in order. It returns the problems found:
//
//   - the reply's fields must be cursor, shards, inconsistentIndexes and ok;
//   - shards must hold an array for every cluster, in order;
//   - cursor.id must be the int64 0, and cursor.firstBatch must hold one
//     entry per index name: the first cluster's entry that has the name,
//     in the order of the clusters' lists;
//   - inconsistentIndexes must name, in the same order, the indexes that a
//     cluster lacks or lists with a different entry.
func CheckListIndexes(reply bson.Raw, names []string) []string {
	var problems []string
	fail := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	if got := fieldNames(reply); !slices.Equal(got, []string{"cursor", "shards", "inconsistentIndexes", "ok"}) {
		fail("the reply has the fields %v, want [cursor shards inconsistentIndexes ok]", got)
	}
	if ok, _ := reply.Lookup("ok").AsFloat64OK(); ok != 1 {
		fail("ok is %v", reply.Lookup("ok"))
	}
	shards, _ := reply.Lookup("shards").DocumentOK()
	elems, _ := shards.Elements()
	var got []string
	lists := make([][]bson.Raw, len(elems))
	for i, e := range elems {
		got = append(got, e.Key())
		arr, ok := e.Value().ArrayOK()
		if !ok {
			fail("shards.%s is %v, not an array", e.Key(), e.Value())
		}
		vals, _ := arr.Values()
		for _, v := range vals {
			lists[i] = append(lists[i], v.Document())
		}
	}
	if !slices.Equal(got, names) {
		return append(problems, fmt.Sprintf("shards holds %v, want %v", got, names))
	}
	name := func(entry bson.Raw) string {
		if n, ok := entry.Lookup("name").StringValueOK(); ok {
			return n
		}
		return entry.Lookup("spec", "name").StringValue()
	}
	var union, inconsistent bson.A
	var seen []string
	for _, l := range lists {
		for _, entry := range l {
			n := name(entry)
			if slices.Contains(seen, n) {
				continue
			}
			seen = append(seen, n)
			union = append(union, entry)
			for _, other := range lists {
				if !slices.ContainsFunc(other, func(e bson.Raw) bool { return bytes.Equal(e, entry) }) {
					inconsistent = append(inconsistent, n)
					break
				}
			}
		}
	}
	if union == nil {
		union = bson.A{}
	}
	if inconsistent == nil {
		inconsistent = bson.A{}
	}
	if id, ok := reply.Lookup("cursor", "id").Int64OK(); !ok || id != 0 {
		fail("cursor.id is %v, want the int64 0", reply.Lookup("cursor", "id"))
	}
	if g, w := reply.Lookup("cursor", "firstBatch"), marshalValue(union); !bytes.Equal(g.Value, w) || g.Type != bson.TypeArray {
		fail("cursor.firstBatch:\n  got  %v\n  want %v", g, bson.RawArray(w))
	}
	if g, w := reply.Lookup("inconsistentIndexes"), marshalValue(inconsistent); !bytes.Equal(g.Value, w) || g.Type != bson.TypeArray {
		fail("inconsistentIndexes is %v, want %v", g, bson.RawArray(w))
	}
	return problems
}

// marshalValue encodes an array.
func marshalValue(a bson.A) []byte {
	doc := marshal(bson.D{{Key: "a", Value: a}})
	return doc.Lookup("a").Value
}

// CheckIndexStats checks the documents that $indexStats returns for a
// sharded collection, docs, against the per-cluster documents in each of
// them. names are the clusters, in order, and host is the shim's host. It
// returns the problems found:
//
//   - every index name must have one document, ending with shards;
//   - shards must hold one or more clusters, in the order of names, each
//     with a document for the index;
//   - every other field must be the roll-up of the entries, in order and
//     with its type: the sum of the counters (accesses.ops and docsRead,
//     size, cacheStats.blksRead and blksHit, unusedStorageSize.
//     unusedSizeBytes), the earliest accesses.since, hitRatio and
//     unusedSizePercent computed from the sums, key and spec from the first
//     cluster, host the shim's; other fields are only in the entries.
func CheckIndexStats(docs []bson.Raw, names []string, host string) []string {
	var problems []string
	fail := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	var seen []string
	for _, doc := range docs {
		name, _ := doc.Lookup("name").StringValueOK()
		if slices.Contains(seen, name) {
			fail("%s: more than one document", name)
		}
		seen = append(seen, name)
		elems, _ := doc.Elements()
		if len(elems) == 0 || elems[len(elems)-1].Key() != "shards" {
			fail("%s: the fields are %v, want them to end with shards", name, fieldNames(doc))
			continue
		}
		var rolled bson.D
		for _, e := range elems[:len(elems)-1] {
			rolled = append(rolled, bson.E{Key: e.Key(), Value: e.Value()})
		}
		entries, got := shardEntries(doc)
		at := -1
		for _, g := range got {
			i := slices.Index(names, g)
			if i <= at {
				fail("%s: shards holds %v, want clusters of %v in order", name, got, names)
				break
			}
			at = i
		}
		if len(entries) == 0 {
			fail("%s: shards is empty", name)
			continue
		}
		for i, e := range entries {
			if n, _ := e.Lookup("name").StringValueOK(); n != name {
				fail("%s: the entry of %s is for %v", name, got[i], e.Lookup("name"))
			}
		}
		if g, w := marshal(rolled), marshal(indexDoc("", entries, nil, host)); !bytes.Equal(g, w) {
			fail("%s: rolled up:\n  got  %s\n  want %s", name, g, w)
		}
	}
	return problems
}

// indexDoc rolls up the $indexStats documents docs at path; parent holds
// the sums of the enclosing document.
func indexDoc(path string, docs []bson.Raw, parent map[string]num, host string) bson.D {
	sums := map[string]num{}
	has := map[string]bool{}
	for _, k := range keys(docs) {
		var n num
		for _, d := range docs {
			if v, err := d.LookupErr(k); err == nil {
				n.add(v)
				has[k] = true
			}
		}
		sums[k] = n
	}
	out := bson.D{}
	for _, k := range keys(docs) {
		var v any
		switch p := join(path, k); p {
		case "name":
			v = docs[0].Lookup(k)
		case "key", "spec":
			for _, d := range docs {
				if x, err := d.LookupErr(k); err == nil {
					v = x
					break
				}
			}
		case "host":
			v = host
		case "size", "accesses.ops", "accesses.docsRead", "cacheStats.blksRead", "cacheStats.blksHit",
			"unusedStorageSize.unusedSizeBytes":
			v = sums[k].value()
		case "accesses.since":
			var t *bson.DateTime
			for _, d := range docs {
				if x, ok := d.Lookup(k).DateTimeOK(); ok && (t == nil || bson.DateTime(x) < *t) {
					dt := bson.DateTime(x)
					t = &dt
				}
			}
			if t == nil {
				continue
			}
			v = *t
		case "cacheStats.hitRatio":
			if !has["blksHit"] || !has["blksRead"] {
				continue
			}
			v = percent(sums["blksHit"].float(), sums["blksHit"].float()+sums["blksRead"].float())
		case "unusedStorageSize.unusedSizePercent":
			size, ok := parent["size"]
			if !ok || !has["unusedSizeBytes"] || size.t == 0 {
				continue
			}
			v = percent(sums["unusedSizeBytes"].float(), size.float())
		case "accesses", "cacheStats", "unusedStorageSize":
			var sub []bson.Raw
			for _, d := range docs {
				if x, ok := d.Lookup(k).DocumentOK(); ok {
					sub = append(sub, x)
				}
			}
			if len(sub) == 0 {
				continue
			}
			v = indexDoc(p, sub, sums, host)
		default:
			continue
		}
		out = append(out, bson.E{Key: k, Value: v})
	}
	return out
}
