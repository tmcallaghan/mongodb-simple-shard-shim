package differential

import (
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

func find(coll string, filter bson.D, fields ...bson.E) bson.D {
	return append(d{e("find", coll), e("filter", filter)}, fields...)
}

// seedFind fills the test collections: for each of the keys, docsPerKey
// users documents with varied fields, every key type on byid, and a mixed
// unsharded collection.
func seedFind(t *testing.T, h *harness, keys []int64, docsPerKey int) {
	t.Helper()
	var docs []any
	id := 0
	for _, k := range keys {
		for i := range docsPerKey {
			docs = append(docs, d{e("_id", id), e("userId", k), e("i", i), e("g", i%3), e("s", string(rune('a'+i%26))),
				e("arr", bson.A{i, i + 1, d{e("x", i%4)}}), e("sub", d{e("a", i), e("b", bson.A{"p", "q"})})})
			id++
		}
	}
	h.insert(usersColl, docs...)
	docs = nil
	for i, k := range keyValues() {
		docs = append(docs, d{e("_id", k), e("i", i)})
	}
	h.insert(byIDColl, docs...)
	docs = nil
	for i := range 150 {
		docs = append(docs, d{e("_id", i), e("v", i%10), e("name", []string{"Ann", "bob", "Cid", "ann"}[i%4]),
			e("tags", bson.A{i % 2, i % 3}), e("nested", d{e("x", i), e("y", i%5)})})
	}
	h.insert(plainColl, docs...)
}

// docDBFind holds the outcomes of find cases on DocumentDB that differ from
// MongoDB's, by case name (see onDocumentDB).
var docDBFind = map[string]stepOpt{
	// Not supported by DocumentDB.
	"returnKey":       onDocumentDB(wantError(303)),
	"allowDiskUse":    onDocumentDB(wantError(303)),
	"let":             onDocumentDB(wantError(303)),
	"noCursorTimeout": onDocumentDB(wantError(303)),
	"collation":       onDocumentDB(wantError(303)),
	"collation sort":  onDocumentDB(wantError(303)),
	// Other error codes.
	"positional projection without array filter": onDocumentDB(wantError(2)),
	"bad sort":        onDocumentDB(wantError(15975)),
	"bad readConcern": onDocumentDB(wantError(9)),
}

func TestFindShardKeyEquality(t *testing.T) {
	h := newHarness(t)
	keys := []int64{keysOn(t, 0, 1, 1)[0], keysOn(t, 1, 1, 1)[0], keysOn(t, 2, 1, 1)[0]}
	seedFind(t, h, keys, 10)
	for _, k := range keys {
		h.command("equality", find(usersColl, d{e("userId", k)}), wantDocs(10))
		h.command("$eq", find(usersColl, d{e("userId", d{e("$eq", k)})}), wantDocs(10))
		h.command("int32", find(usersColl, d{e("userId", int32(k))}), wantDocs(10))
		h.command("double", find(usersColl, d{e("userId", float64(k))}), wantDocs(10))
		h.command("$eq double", find(usersColl, d{e("userId", d{e("$eq", float64(k))})}), wantDocs(10))
	}
	h.command("no match", find(usersColl, d{e("userId", int64(-12345))}), wantDocs(0))
	h.command("no filter field: string key", find(usersColl, d{e("userId", "nobody")}), wantDocs(0))
	for _, k := range keyValues() {
		h.command("by _id", find(byIDColl, d{e("_id", k)}), wantDocs(1))
		h.command("by _id $eq", find(byIDColl, d{e("_id", d{e("$eq", k)})}), wantDocs(1))
	}
}

func TestFindOptions(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 1, 1, 1)[0]
	seedFind(t, h, []int64{k}, 60)
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("userId", 1), e("i", 1)}, Options: options.Index().SetName("key_i")})
	f := d{e("userId", k)}
	byI := d{e("i", 1)}
	for _, c := range []struct {
		name   string
		fields []bson.E
		n      int
	}{
		{"sort ascending", []bson.E{e("sort", byI)}, 60},
		{"sort descending", []bson.E{e("sort", d{e("i", -1)})}, 60},
		{"sort compound", []bson.E{e("sort", d{e("g", 1), e("i", -1)})}, 60},
		{"sort nested", []bson.E{e("sort", d{e("sub.a", -1)})}, 60},
		{"skip and limit", []bson.E{e("sort", byI), e("skip", 10), e("limit", 20)}, 20},
		{"skip past the end", []bson.E{e("sort", byI), e("skip", 100)}, 0},
		{"limit 0", []bson.E{e("sort", byI), e("limit", 0)}, 60},
		{"batchSize", []bson.E{e("sort", byI), e("batchSize", 1000)}, 60},
		{"singleBatch", []bson.E{e("sort", byI), e("limit", 5), e("singleBatch", true)}, 5},
		{"inclusion projection", []bson.E{e("projection", d{e("i", 1), e("sub.a", 1)})}, 60},
		{"exclusion projection", []bson.E{e("projection", d{e("arr", 0), e("sub.b", 0)})}, 60},
		{"no _id", []bson.E{e("projection", d{e("_id", 0), e("i", 1)})}, 60},
		{"$slice", []bson.E{e("projection", d{e("arr", d{e("$slice", -2)})})}, 60},
		{"$elemMatch projection", []bson.E{e("projection", d{e("arr", d{e("$elemMatch", d{e("x", 1)})})})}, 60},
		{"computed projection", []bson.E{e("projection", d{e("i", 1), e("twice", d{e("$multiply", bson.A{"$i", 2})})})}, 60},
		{"$meta-free sort with projection", []bson.E{e("sort", d{e("s", 1), e("i", 1)}), e("projection", d{e("s", 1)})}, 60},
		{"hint by key", []bson.E{e("hint", d{e("userId", 1), e("i", 1)})}, 60},
		{"hint by name", []bson.E{e("hint", "key_i")}, 60},
		{"hint _id", []bson.E{e("hint", d{e("_id", 1)})}, 60},
		{"min and max", []bson.E{e("hint", "key_i"), e("min", d{e("userId", k), e("i", 5)}),
			e("max", d{e("userId", k), e("i", 15)})}, 10},
		{"returnKey", []bson.E{e("hint", "key_i"), e("returnKey", true)}, 60},
		{"comment", []bson.E{e("comment", "differential")}, 60},
		{"maxTimeMS", []bson.E{e("maxTimeMS", 30000)}, 60},
		{"readConcern local", []bson.E{e("readConcern", d{e("level", "local")})}, 60},
		{"readConcern majority", []bson.E{e("readConcern", d{e("level", "majority")})}, 60},
		{"readConcern available", []bson.E{e("readConcern", d{e("level", "available")})}, 60},
		{"allowDiskUse", []bson.E{e("sort", byI), e("allowDiskUse", true)}, 60},
		{"let", []bson.E{e("let", d{e("x", 1)})}, 60},
		{"noCursorTimeout", []bson.E{e("noCursorTimeout", true), e("batchSize", 100)}, 60},
	} {
		h.command(c.name, find(usersColl, f, c.fields...), wantDocs(c.n), docDBFind[c.name])
	}
	// Errors the server reports for invalid options are relayed unchanged.
	for _, c := range []struct {
		name   string
		fields []bson.E
		code   int32
	}{
		{"mixed projection", []bson.E{e("projection", d{e("i", 1), e("arr", 0)})}, 31254},
		{"positional projection without array filter", []bson.E{e("projection", d{e("arr.$", 1)})}, 51246},
		{"bad sort", []bson.E{e("sort", d{e("i", "sideways")})}, 15974},
		{"negative skip", []bson.E{e("skip", -1)}, 2},
		{"negative limit", []bson.E{e("limit", -1)}, 2},
		{"unknown hint", []bson.E{e("hint", "nosuchindex")}, 2},
		{"unknown field", []bson.E{e("bogus", 1)}, 40415},
		{"bad readConcern", []bson.E{e("readConcern", d{e("level", "nosuchlevel")})}, 2},
		{"min without hint", []bson.E{e("min", d{e("i", 1)})}, 291},
	} {
		h.command(c.name, find(usersColl, f, c.fields...), wantError(c.code), docDBFind[c.name])
	}
}

func TestFindFirstBatchBoundaries(t *testing.T) {
	h := newHarness(t)
	// 101 documents fill the default first batch exactly; the shim checks
	// that nothing follows. 150 documents need batchSize.
	k101, k150 := keysOn(t, 0, 1, 1)[0], keysOn(t, 2, 1, 1)[0]
	var docs []any
	for i := range 101 {
		docs = append(docs, d{e("_id", i), e("userId", k101), e("i", i)})
	}
	for i := range 150 {
		docs = append(docs, d{e("_id", 1000+i), e("userId", k150), e("i", i)})
	}
	h.insert(usersColl, docs...)
	h.command("exactly 101", find(usersColl, d{e("userId", k101)}), wantDocs(101))
	h.command("exactly the batchSize", find(usersColl, d{e("userId", k101)}, e("batchSize", 101)), wantDocs(101))
	h.command("batchSize 150", find(usersColl, d{e("userId", k150)}, e("batchSize", 150)), wantDocs(150))
	h.command("limit within batch", find(usersColl, d{e("userId", k150)}, e("sort", d{e("i", -1)}), e("limit", 101)),
		wantDocs(101))
	h.command("limit equals batchSize", find(usersColl, d{e("userId", k150)}, e("sort", d{e("i", 1)}), e("limit", 50),
		e("batchSize", 50)), wantDocs(50))
}

func TestFindUnsharded(t *testing.T) {
	h := newHarness(t)
	seedFind(t, h, []int64{1}, 1)
	h.createIndex(plainColl, mongo.IndexModel{Keys: d{e("name", "text")}})
	big := e("batchSize", 1000)
	for _, c := range []struct {
		name   string
		filter bson.D
		fields []bson.E
		n      int
	}{
		{"everything", d{}, []bson.E{big}, 150},
		{"range", d{e("_id", d{e("$gte", 10), e("$lt", 20)})}, nil, 10},
		{"$in", d{e("v", d{e("$in", bson.A{1, 3})})}, nil, 30},
		{"$nin", d{e("v", d{e("$nin", bson.A{1, 3})})}, []bson.E{big}, 120},
		{"$or", d{e("$or", bson.A{d{e("v", 1)}, d{e("name", "bob")}})}, nil, 45},
		{"$and", d{e("$and", bson.A{d{e("v", 2)}, d{e("nested.y", 2)}})}, nil, 15},
		{"$not", d{e("v", d{e("$not", d{e("$gt", 1)})})}, nil, 30},
		{"$nor", d{e("$nor", bson.A{d{e("v", d{e("$gt", 0)})}})}, nil, 15},
		{"$exists", d{e("nested.x", d{e("$exists", true)})}, []bson.E{big}, 150},
		{"$type", d{e("name", d{e("$type", "string")})}, []bson.E{big}, 150},
		{"$regex", d{e("name", d{e("$regex", "^a"), e("$options", "i")})}, nil, 75},
		{"$elemMatch", d{e("tags", d{e("$elemMatch", d{e("$gt", 1)})})}, nil, 50},
		{"$all", d{e("tags", d{e("$all", bson.A{0, 1})})}, nil, 50},
		{"$size", d{e("tags", d{e("$size", 2)})}, []bson.E{big}, 150},
		{"$mod", d{e("_id", d{e("$mod", bson.A{7, 0})})}, nil, 22},
		{"$expr", d{e("$expr", d{e("$eq", bson.A{"$v", "$nested.y"})})}, nil, 75},
		{"$text", d{e("$text", d{e("$search", "bob")})}, nil, 38},
		{"sort skip limit", d{}, []bson.E{e("sort", d{e("v", -1), e("_id", 1)}), e("skip", 5), e("limit", 30)}, 30},
		{"projection", d{e("v", 0)}, []bson.E{e("projection", d{e("nested", 1)})}, 15},
		{"collation", d{e("name", "ann")}, []bson.E{e("collation", d{e("locale", "en"), e("strength", 2)})}, 75},
		{"collation sort", d{}, []bson.E{e("collation", d{e("locale", "en")}), e("sort", d{e("name", 1), e("_id", 1)}), big}, 150},
		{"let", d{e("$expr", d{e("$eq", bson.A{"$v", "$$target"})})}, []bson.E{e("let", d{e("target", 4)})}, 15},
		{"no match", d{e("v", 99)}, nil, 0},
	} {
		h.command(c.name, find(plainColl, c.filter, c.fields...), wantDocs(c.n), docDBFind[c.name])
	}
	if !reference.External && !cluster.External {
		// $where is not available on every MongoDB-compatible database.
		h.command("$where", find(plainColl, d{e("$where", "this.v === 3")}), wantDocs(15))
	}
	h.command("bad operator", find(plainColl, d{e("v", d{e("$nosuch", 1)})}), wantError(2))
}

func TestFindDriverAPI(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 2, 1, 1)[0]
	seedFind(t, h, []int64{k}, 30)
	all := func(cur *mongo.Cursor, err error) (any, error) {
		if err != nil {
			return nil, err
		}
		var docs []bson.Raw
		for cur.Next(bg) {
			docs = append(docs, append(bson.Raw(nil), cur.Current...))
		}
		cur.Close(bg)
		return docs, cur.Err()
	}
	h.driver("Find sorted", func(db *mongo.Database) (any, error) {
		return all(db.Collection(usersColl).Find(bg, d{e("userId", k)}, options.Find().SetSort(d{e("i", -1)}).
			SetProjection(d{e("i", 1), e("arr", d{e("$slice", 1)})}).SetSkip(3).SetLimit(20)))
	})
	h.driver("Find with batchSize", func(db *mongo.Database) (any, error) {
		return all(db.Collection(usersColl).Find(bg, d{e("userId", k)}, options.Find().SetSort(d{e("i", 1)}).SetBatchSize(500)))
	})
	h.driver("FindOne", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).FindOne(bg, d{e("userId", k)}, options.FindOne().SetSort(d{e("i", -1)}).SetSkip(2)).Raw()
	})
	h.driver("FindOne no match", func(db *mongo.Database) (any, error) {
		_, err := db.Collection(usersColl).FindOne(bg, d{e("userId", k+1)}).Raw()
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, err
		}
		return "ErrNoDocuments", nil
	})
	h.driver("FindOne by _id", func(db *mongo.Database) (any, error) {
		return db.Collection(byIDColl).FindOne(bg, d{e("_id", "alice")}).Raw()
	})
	h.driver("Find unsharded", func(db *mongo.Database) (any, error) {
		return all(db.Collection(plainColl).Find(bg, d{e("v", d{e("$lte", 2)})}, options.Find().SetSort(d{e("_id", 1)})))
	})
	h.driver("read preference and concern", func(db *mongo.Database) (any, error) {
		coll := db.Collection(usersColl, options.Collection().SetReadPreference(readpref.SecondaryPreferred()).
			SetReadConcern(readconcern.Majority()))
		return all(coll.Find(bg, d{e("userId", k)}, options.Find().SetSort(d{e("i", 1)})))
	})
}
