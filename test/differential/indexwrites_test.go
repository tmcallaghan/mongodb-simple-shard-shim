package differential

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// createIndexes and dropIndexes run on every cluster for sharded
// collections, and on cluster 1 for unsharded ones. After every step, the
// indexes of every cluster that holds the collection (cluster 1 only, for
// an unsharded collection) must be the reference's. The test collections
// are seeded on every cluster, so that every cluster's reply to a
// successful command on a sharded collection, under raw, must also equal
// the reference's reply. Errors that every cluster reports alike must be
// relayed as the reference reports them.

// indexStep runs cmd, a createIndexes or dropIndexes command on coll, on
// both deployments and compares the outcomes, the replies and the indexes
// (see above).
func (h *harness) indexStep(name, coll string, cmd bson.D, opts ...stepOpt) {
	h.t.Helper()
	o := parseOpts(opts)
	shim := replyOf(h.shim.RunCommand(bg, cmd))
	ref := replyOf(h.ref.RunCommand(bg, cmd))
	h.checkOutcome(name, "shim", shim, o)
	h.checkOutcome(name, "reference", ref, o)
	r := h.maskDB(h.normalizeReply(ref.doc))
	// A replica set's createIndexes reply has commitQuorum; a standalone
	// reference's doesn't.
	_, quorum := ref.doc.Lookup("commitQuorum").StringValueOK()
	norm := func(doc bson.Raw) string {
		if !quorum {
			doc = without(doc, "commitQuorum")
		}
		return h.maskDB(h.normalizeReply(doc))
	}
	_, sharded := shardKeys[coll]
	if sharded && o.code == 0 {
		raw, ok := shim.doc.Lookup("raw").DocumentOK()
		elems, _ := raw.Elements()
		if !ok || len(elems) != numShards {
			h.t.Errorf("%s: the shim's reply has no raw reply of every cluster: %s", name, ext(shim.doc))
		}
		for i := range numShards {
			entry, _ := raw.Lookup(fmt.Sprintf("cluster%d", i+1)).DocumentOK()
			if s := norm(entry); s != r {
				h.t.Errorf("%s: cluster %d's reply differs\n  shim:      %s\n  reference: %s", name, i+1, s, r)
			}
		}
	} else if s := norm(shim.doc); s != r {
		h.t.Errorf("%s: replies differ\n  shim:      %s\n  reference: %s", name, s, r)
	}
	h.compareIndexes(name, coll)
	h.compareState(name, o)
}

// without returns doc without its top-level field k.
func without(doc bson.Raw, k string) bson.Raw {
	elems, err := doc.Elements()
	if err != nil {
		return doc
	}
	out := bson.D{}
	for _, f := range elems {
		if f.Key() != k {
			out = append(out, bson.E{Key: f.Key(), Value: f.Value()})
		}
	}
	return rawOf(out)
}

// maskDB replaces both databases' names in s.
func (h *harness) maskDB(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, h.ref.Name(), "<db>"), h.db, "<db>")
}

// indexSpecs returns the index specifications of coll in db, masked (see
// masked); none if the collection doesn't exist.
func (h *harness) indexSpecs(db *mongo.Database, coll string) []string {
	h.t.Helper()
	cur, err := db.Collection(coll).Indexes().List(bg)
	var se mongo.ServerError
	if errors.As(err, &se) && se.HasErrorCode(26) {
		return nil
	}
	if err != nil {
		h.t.Fatalf("listIndexes on %s: %v", db.Name(), err)
	}
	var docs []bson.Raw
	if err := cur.All(bg, &docs); err != nil {
		h.t.Fatalf("listIndexes on %s: %v", db.Name(), err)
	}
	var out []string
	for _, d := range docs {
		out = append(out, h.masked(d))
	}
	return out
}

// compareIndexes checks that every cluster that must hold the indexes of
// coll has the reference's, and that the others have none.
func (h *harness) compareIndexes(step, coll string) {
	h.t.Helper()
	ref := h.indexSpecs(h.ref, coll)
	_, sharded := shardKeys[coll]
	for i, db := range h.shards {
		got := h.indexSpecs(db, coll)
		if !sharded && i > 0 {
			if len(got) != 0 {
				h.t.Errorf("%s: cluster %d has indexes of unsharded collection %s: %v", step, i+1, coll, got)
			}
			continue
		}
		h.compareWith(step+": indexes", fmt.Sprintf("cluster %d", i+1), got, ref, false)
	}
}

// seedEverywhere inserts documents into coll on every cluster.
func (h *harness) seedEverywhere(t *testing.T, coll, key string) {
	var docs bson.A
	for c := range numShards {
		for _, k := range keysOn(t, c, 2, 1) {
			doc := d{e("_id", k), e("a", k), e("bio", fmt.Sprint("bio ", k))}
			if key != "_id" {
				doc = append(doc, e(key, k))
			}
			docs = append(docs, doc)
		}
	}
	h.insert(coll, docs...)
}

func idx(key bson.D, name string, opts ...bson.E) bson.D {
	return append(d{e("key", key), e("name", name)}, opts...)
}

func createIndexesCmd(coll string, specs ...bson.D) bson.D {
	a := bson.A{}
	for _, s := range specs {
		a = append(a, s)
	}
	return d{e("createIndexes", coll), e("indexes", a)}
}

func TestCreateIndexes(t *testing.T) {
	h := newHarness(t)
	h.seedEverywhere(t, usersColl, "userId")
	h.seedEverywhere(t, byIDColl, "_id")
	h.insert(plainColl, d{e("_id", 1), e("a", 1)})
	for _, coll := range []string{usersColl, byIDColl, plainColl} {
		step := func(name string, cmd bson.D, opts ...stepOpt) { h.indexStep(coll+": "+name, coll, cmd, opts...) }
		step("one index", createIndexesCmd(coll, idx(d{e("a", 1)}, "a_1")))
		step("again", createIndexesCmd(coll, idx(d{e("a", 1)}, "a_1")))
		step("one new, one existing", createIndexesCmd(coll, idx(d{e("a", 1)}, "a_1"), idx(d{e("b", 1), e("c", -1)}, "b_c")))
		step("kinds", createIndexesCmd(coll,
			idx(d{e("s", 1)}, "sparse", e("sparse", true)),
			idx(d{e("p", 1)}, "partial", e("partialFilterExpression", d{e("p", d{e("$exists", true)})})),
			idx(d{e("ts", 1)}, "ttl", e("expireAfterSeconds", int32(3600))),
			idx(d{e("bio", "text")}, "text"),
			idx(d{e("loc", "2dsphere")}, "geo"),
			idx(d{e("hid", 1)}, "hidden", e("hidden", true))))
		key := shardKeys[coll]
		if key == "" {
			key = "_id"
		}
		step("unique with the shard key", createIndexesCmd(coll,
			idx(d{e(key, 1), e("email", 1)}, "unique_key", e("unique", true)),
			idx(d{e("email2", 1), e(key, 1)}, "unique_key_last", e("unique", int32(1)))))
		step("not unique", createIndexesCmd(coll, idx(d{e("u", 1)}, "u_1", e("unique", false))))
		step("options", append(createIndexesCmd(coll, idx(d{e("o", 1)}, "o_1")),
			e("comment", "c"), e("maxTimeMS", int32(60000)), e("writeConcern", d{e("w", int32(1))})))
		// Errors that every cluster reports alike.
		step("same name, other key", createIndexesCmd(coll, idx(d{e("z", 1)}, "a_1")), wantError(86))
		step("same name, other options", createIndexesCmd(coll, idx(d{e("a", 1)}, "a_1", e("sparse", true))),
			wantError(86), onDocumentDB(wantError(85)))
		step("no indexes", createIndexesCmd(coll), wantError(2))
		step("indexes missing", d{e("createIndexes", coll)}, wantError(40414))
		step("indexes not an array", d{e("createIndexes", coll), e("indexes", d{})}, wantError(14))
		step("an index not a document", d{e("createIndexes", coll), e("indexes", bson.A{idx(d{e("q", 1)}, "q_1"), 1})}, wantError(14))
		step("unknown index option", createIndexesCmd(coll, idx(d{e("q", 1)}, "q_1", e("bogus", 1))), wantError(197))
		step("negative maxTimeMS", append(createIndexesCmd(coll, idx(d{e("q", 1)}, "q_1")), e("maxTimeMS", -1)), wantError(2))
		if !documentDB { // DocumentDB accepts a second name for the same key
			step("same key, other name", createIndexesCmd(coll, idx(d{e("a", 1)}, "other")), wantError(85))
		}
	}
	// A sharded collection that exists nowhere is created on every cluster.
	h.indexStep("new collection", validatedColl, createIndexesCmd(validatedColl, idx(d{e("a", 1)}, "a_1")))
	// The driver's helpers.
	h.driver("Indexes().CreateMany()", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).Indexes().CreateMany(bg, []mongo.IndexModel{{Keys: d{e("m", 1)}},
			{Keys: d{e("userId", 1), e("n", -1)}, Options: options.Index().SetUnique(true)}})
	})
	h.compareIndexes("Indexes().CreateMany()", usersColl)
}

func TestDropIndexes(t *testing.T) {
	h := newHarness(t)
	h.seedEverywhere(t, usersColl, "userId")
	h.insert(plainColl, d{e("_id", 1), e("a", 1)})
	for _, coll := range []string{usersColl, plainColl} {
		// The indexes are created directly: on the reference and every
		// cluster for the sharded collection, on cluster 1 for plain.
		dbs := []*mongo.Database{h.ref, h.shards[0]}
		if coll == usersColl {
			dbs = append([]*mongo.Database{h.ref}, h.shards...)
		}
		for _, db := range dbs {
			for _, name := range []string{"a", "b", "c", "f", "g", "h"} {
				if _, err := db.Collection(coll).Indexes().CreateOne(bg, mongo.IndexModel{Keys: d{e(name, 1)}}); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.compareIndexes(coll+": created", coll)
		step := func(name string, cmd bson.D, opts ...stepOpt) { h.indexStep(coll+": "+name, coll, cmd, opts...) }
		drop := func(index any, fields ...bson.E) bson.D {
			return append(d{e("dropIndexes", coll), e("index", index)}, fields...)
		}
		step("by name", drop("a_1"))
		step("by key", drop(d{e("b", 1)}))
		step("by key, other number type", drop(d{e("c", 1.0)}))
		step("array of names", drop(bson.A{"f_1", "g_1"}), onDocumentDB(wantError(27)))
		step("options", drop("h_1", e("comment", "c"), e("maxTimeMS", int32(60000)), e("writeConcern", d{e("w", int32(1))})))
		// Errors that every cluster reports alike.
		step("an index that doesn't exist", drop("nope"), wantError(27))
		step("an array with an index that doesn't exist", drop(bson.A{"f_1", "nope"}), wantError(27))
		step("_id index", drop("_id_"), wantError(72))
		step("index missing", d{e("dropIndexes", coll)}, wantError(40414), onDocumentDB(wantError(27)))
		step("index a number", drop(int32(1)), wantError(14), onDocumentDB(wantError(27)))
		step("all", drop("*"))
		step("all again", drop("*"))
	}
	// A collection that exists nowhere.
	h.indexStep("no collection", validatedColl, d{e("dropIndexes", validatedColl), e("index", "a_1")}, wantError(26))
	h.indexStep("no collection, all", validatedColl, d{e("dropIndexes", validatedColl), e("index", "*")}, wantError(26))
	// The driver's helpers.
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("x", 1)}})
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("y", 1)}})
	h.driver("Indexes().DropOne()", func(db *mongo.Database) (any, error) {
		return nil, db.Collection(usersColl).Indexes().DropOne(bg, "x_1")
	})
	h.driver("Indexes().DropWithKey()", func(db *mongo.Database) (any, error) {
		return nil, db.Collection(usersColl).Indexes().DropWithKey(bg, d{e("y", 1)})
	})
	h.driver("Indexes().DropAll()", func(db *mongo.Database) (any, error) {
		return nil, db.Collection(usersColl).Indexes().DropAll(bg)
	})
	h.compareIndexes("Indexes().Drop*()", usersColl)
}
