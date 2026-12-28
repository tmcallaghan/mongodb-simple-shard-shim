package differential

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// aggregate returns an aggregate command on coll. Unless fields contain a
// cursor document, it requests the default first batch with cursor: {}.
func aggregate(coll string, pipeline bson.A, fields ...bson.E) bson.D {
	cmd := d{e("aggregate", coll), e("pipeline", pipeline)}
	hasCursor := false
	for _, f := range fields {
		hasCursor = hasCursor || f.Key == "cursor"
	}
	if !hasCursor {
		cmd = append(cmd, e("cursor", d{}))
	}
	return append(cmd, fields...)
}

func st(name string, v any) bson.D { return d{e(name, v)} }

func matchKey(k any) bson.D { return st("$match", d{e("userId", k)}) }

// docDBAggregate holds the outcomes of aggregate cases on DocumentDB that
// differ from MongoDB's, by case name (see onDocumentDB).
var docDBAggregate = map[string]stepOpt{
	// Not supported by DocumentDB.
	"let":       onDocumentDB(wantError(303)),
	"collation": onDocumentDB(wantError(303)),
	// Other error codes.
	"bad $limit":      onDocumentDB(wantError(2)),
	"bad $sort":       onDocumentDB(wantError(15975)),
	"bad expression":  onDocumentDB(wantError(305)),
	"unknown field":   onDocumentDB(wantError(9)),
	"bad readConcern": onDocumentDB(wantError(9)),
}

func TestAggregateShardKeyEquality(t *testing.T) {
	h := newHarness(t)
	keys := []int64{keysOn(t, 0, 1, 1)[0], keysOn(t, 1, 1, 1)[0], keysOn(t, 2, 1, 1)[0]}
	seedFind(t, h, keys, 20)
	byI := st("$sort", d{e("i", 1)})
	for _, k := range keys {
		// The forms of shard-key equality the shim accepts.
		h.command("equality", aggregate(usersColl, bson.A{matchKey(k)}), wantDocs(20))
		h.command("$eq", aggregate(usersColl, bson.A{matchKey(d{e("$eq", k)})}), wantDocs(20))
		h.command("int32", aggregate(usersColl, bson.A{matchKey(int32(k))}), wantDocs(20))
		h.command("double", aggregate(usersColl, bson.A{matchKey(float64(k))}), wantDocs(20))
		h.command("$eq double", aggregate(usersColl, bson.A{matchKey(d{e("$eq", float64(k))})}), wantDocs(20))

		// Every later stage runs on the owning cluster.
		for _, c := range []struct {
			name    string
			stages  bson.A
			n       int
			ordered bool
		}{
			{"$sort", bson.A{st("$sort", d{e("g", 1), e("i", -1)})}, 20, true},
			{"$sort $skip $limit", bson.A{byI, st("$skip", 3), st("$limit", 5)}, 5, true},
			{"$project", bson.A{st("$project", d{e("i", 1), e("sub.a", 1), e("twice", d{e("$multiply", bson.A{"$i", 2})})})}, 20, false},
			{"$project exclusion", bson.A{st("$project", d{e("arr", 0), e("sub", 0)})}, 20, false},
			{"$addFields", bson.A{st("$addFields", d{e("plus", d{e("$add", bson.A{"$i", "$g"})})})}, 20, false},
			{"$set", bson.A{st("$set", d{e("userId", "changed"), e("s", d{e("$toUpper", "$s")})})}, 20, false},
			{"$unset", bson.A{st("$unset", bson.A{"arr", "sub.b"})}, 20, false},
			{"$replaceRoot", bson.A{st("$replaceRoot", d{e("newRoot", "$sub")})}, 20, false},
			{"$replaceWith", bson.A{st("$replaceWith", d{e("k", "$userId"), e("i", "$i")})}, 20, false},
			{"$unwind", bson.A{st("$unwind", "$arr")}, 60, false},
			{"$unwind with index", bson.A{st("$unwind", d{e("path", "$sub.b"), e("includeArrayIndex", "idx")})}, 40, false},
			{"later $match", bson.A{st("$match", d{e("g", 1)})}, 7, false},
			{"later $match on the key", bson.A{st("$match", d{e("userId", d{e("$gte", 0)}), e("i", d{e("$lt", 4)})})}, 4, false},
			{"$expr", bson.A{st("$match", d{e("$expr", d{e("$gt", bson.A{"$i", "$g"})})})}, 17, false},
			{"$count", bson.A{st("$count", "n")}, 1, false},
			{"countDocuments shape", bson.A{st("$group", d{e("_id", 1), e("n", d{e("$sum", 1)})})}, 1, false},
			{"$group", bson.A{st("$group", d{e("_id", "$g"), e("n", d{e("$sum", 1)}), e("total", d{e("$sum", "$i")}),
				e("max", d{e("$max", "$i")}), e("avg", d{e("$avg", "$i")}), e("all", d{e("$push", "$i")})}), st("$sort", d{e("_id", 1)})}, 3, true},
			{"$group by key", bson.A{st("$group", d{e("_id", "$userId"), e("first", d{e("$first", "$i")})})}, 1, false},
			{"$group $addToSet", bson.A{st("$group", d{e("_id", nil), e("s", d{e("$addToSet", "$g")})}),
				st("$project", d{e("n", d{e("$size", "$s")})})}, 1, false},
			{"$sortByCount", bson.A{st("$sortByCount", "$g"), st("$sort", d{e("_id", 1)})}, 3, true},
			{"$bucket", bson.A{st("$bucket", d{e("groupBy", "$i"), e("boundaries", bson.A{0, 5, 10, 20}),
				e("output", d{e("n", d{e("$sum", 1)})})})}, 3, true},
			{"$facet", bson.A{st("$facet", d{e("byG", bson.A{st("$group", d{e("_id", "$g"), e("n", d{e("$sum", 1)})}),
				st("$sort", d{e("_id", 1)})}), e("top", bson.A{st("$sort", d{e("i", -1)}), st("$limit", 2), st("$project", d{e("i", 1)})})})}, 1, false},
			{"$sample of everything", bson.A{st("$sample", d{e("size", 100)})}, 20, false},
			{"$redact", bson.A{st("$redact", d{e("$cond", bson.A{d{e("$eq", bson.A{"$g", 0})}, "$$PRUNE", "$$KEEP"})})}, 13, false},
			{"$lookup-like field names are data", bson.A{st("$project", d{e("lookup", d{e("$literal", "$lookup")})})}, 20, false},
		} {
			stages := append(bson.A{matchKey(k)}, c.stages...)
			opts := []stepOpt{wantDocs(c.n), docDBAggregate[c.name]}
			if c.ordered {
				opts = append(opts, inOrder())
			}
			h.command(c.name, aggregate(usersColl, stages), opts...)
		}
	}
	h.command("no match", aggregate(usersColl, bson.A{matchKey(int64(-12345))}), wantDocs(0))
	h.command("no match: string key", aggregate(usersColl, bson.A{matchKey("nobody")}), wantDocs(0))
	h.command("no match grouped", aggregate(usersColl, bson.A{matchKey(int64(-12345)), st("$count", "n")}), wantDocs(0))
	for _, k := range keyValues() {
		h.command("by _id", aggregate(byIDColl, bson.A{st("$match", d{e("_id", k)})}), wantDocs(1))
		h.command("by _id $eq", aggregate(byIDColl, bson.A{st("$match", d{e("_id", d{e("$eq", k)})}),
			st("$project", d{e("i", 1)})}), wantDocs(1))
	}
}

func TestAggregateOptions(t *testing.T) {
	h := newHarness(t)
	k := keysOn(t, 1, 1, 1)[0]
	seedFind(t, h, []int64{k}, 60)
	h.createIndex(usersColl, mongo.IndexModel{Keys: d{e("userId", 1), e("i", 1)}, Options: options.Index().SetName("key_i")})
	m := matchKey(k)
	sorted := bson.A{m, st("$sort", d{e("i", 1)})}
	for _, c := range []struct {
		name   string
		stages bson.A
		fields []bson.E
		n      int
	}{
		{"cursor batchSize", sorted, []bson.E{e("cursor", d{e("batchSize", 1000)})}, 60},
		{"cursor batchSize equals the result", sorted, []bson.E{e("cursor", d{e("batchSize", 60)})}, 60},
		{"maxTimeMS", sorted, []bson.E{e("maxTimeMS", 30000)}, 60},
		{"comment", sorted, []bson.E{e("comment", "differential")}, 60},
		{"hint by name", sorted, []bson.E{e("hint", "key_i")}, 60},
		{"hint by key", sorted, []bson.E{e("hint", d{e("userId", 1), e("i", 1)})}, 60},
		{"readConcern local", sorted, []bson.E{e("readConcern", d{e("level", "local")})}, 60},
		{"readConcern majority", sorted, []bson.E{e("readConcern", d{e("level", "majority")})}, 60},
		{"explain false", sorted, []bson.E{e("explain", false)}, 60},
		{"allowDiskUse", sorted, []bson.E{e("allowDiskUse", true)}, 60},
		{"let", bson.A{m, st("$match", d{e("$expr", d{e("$lt", bson.A{"$i", "$$cut"})})}), st("$sort", d{e("i", 1)})},
			[]bson.E{e("let", d{e("cut", 10)})}, 10},
	} {
		h.command(c.name, aggregate(usersColl, c.stages, c.fields...), wantDocs(c.n), inOrder(), docDBAggregate[c.name])
	}
	// Errors the server reports for invalid pipelines and options are
	// relayed unchanged.
	for _, c := range []struct {
		name   string
		stages bson.A
		fields []bson.E
		code   int32
	}{
		{"unknown stage", bson.A{m, st("$bogus", 1)}, nil, 40324},
		{"$group without _id", bson.A{m, st("$group", d{e("n", d{e("$sum", 1)})})}, nil, 15955},
		{"bad $limit", bson.A{m, st("$limit", -1)}, nil, 5107201},
		{"bad $sort", bson.A{m, st("$sort", d{e("i", "sideways")})}, nil, 15974},
		{"bad expression", bson.A{m, st("$project", d{e("x", d{e("$nosuchop", 1)})})}, nil, 31325},
		{"unknown hint", sorted, []bson.E{e("hint", "nosuchindex")}, 2},
		{"unknown field", sorted, []bson.E{e("bogus", 1)}, 40415},
		{"bad readConcern", sorted, []bson.E{e("readConcern", d{e("level", "nosuchlevel")})}, 2},
		{"negative batchSize", sorted, []bson.E{e("cursor", d{e("batchSize", -1)})}, 2},
	} {
		h.command(c.name, aggregate(usersColl, c.stages, c.fields...), wantError(c.code), docDBAggregate[c.name])
	}
	// Without a cursor document the server rejects the command.
	h.command("no cursor", d{e("aggregate", usersColl), e("pipeline", sorted)}, wantError(9), docDBAggregate["no cursor"])
}

func TestAggregateFirstBatchBoundaries(t *testing.T) {
	h := newHarness(t)
	// 101 documents fill the default first batch exactly; the shim checks
	// that nothing follows. 150 documents need cursor.batchSize, unless the
	// pipeline reduces them.
	k101, k150 := keysOn(t, 0, 1, 1)[0], keysOn(t, 2, 1, 1)[0]
	var docs []any
	for i := range 101 {
		docs = append(docs, d{e("_id", i), e("userId", k101), e("i", i)})
	}
	for i := range 150 {
		docs = append(docs, d{e("_id", 1000+i), e("userId", k150), e("i", i)})
	}
	h.insert(usersColl, docs...)
	h.command("exactly 101", aggregate(usersColl, bson.A{matchKey(k101)}), wantDocs(101))
	h.command("exactly the batchSize", aggregate(usersColl, bson.A{matchKey(k101)}, e("cursor", d{e("batchSize", 101)})),
		wantDocs(101))
	h.command("batchSize 150", aggregate(usersColl, bson.A{matchKey(k150)}, e("cursor", d{e("batchSize", 150)})), wantDocs(150))
	h.command("$limit within the batch", aggregate(usersColl, bson.A{matchKey(k150), st("$sort", d{e("i", -1)}), st("$limit", 101)}),
		wantDocs(101), inOrder())
	h.command("$limit equals batchSize", aggregate(usersColl, bson.A{matchKey(k150), st("$sort", d{e("i", 1)}), st("$limit", 50)},
		e("cursor", d{e("batchSize", 50)})), wantDocs(50), inOrder())
	h.command("grouped", aggregate(usersColl, bson.A{matchKey(k150), st("$group", d{e("_id", nil), e("n", d{e("$sum", 1)})})}),
		wantDocs(1))
	h.command("unwound within batchSize", aggregate(usersColl, bson.A{matchKey(k150), st("$set", d{e("x", bson.A{1, 2})}),
		st("$unwind", "$x")}, e("cursor", d{e("batchSize", 300)})), wantDocs(300))
}

func TestAggregateUnsharded(t *testing.T) {
	h := newHarness(t)
	seedFind(t, h, []int64{1}, 1)
	big := e("cursor", d{e("batchSize", 1000)})
	byID := st("$sort", d{e("_id", 1)})
	for _, c := range []struct {
		name    string
		stages  bson.A
		fields  []bson.E
		n       int
		ordered bool
	}{
		{"empty pipeline", bson.A{}, []bson.E{big}, 150, false},
		{"$match everything", bson.A{st("$match", d{})}, []bson.E{big}, 150, false},
		{"range", bson.A{st("$match", d{e("_id", d{e("$gte", 10), e("$lt", 20)})}), byID}, nil, 10, true},
		{"$or", bson.A{st("$match", d{e("$or", bson.A{d{e("v", 1)}, d{e("name", "bob")}})})}, nil, 45, false},
		{"$group first", bson.A{st("$group", d{e("_id", "$v"), e("n", d{e("$sum", 1)}), e("ids", d{e("$push", "$_id")})}),
			st("$sort", d{e("_id", 1)})}, nil, 10, true},
		{"$sort $skip $limit", bson.A{st("$sort", d{e("v", -1), e("_id", 1)}), st("$skip", 5), st("$limit", 30)}, nil, 30, true},
		{"$project", bson.A{st("$project", d{e("nested.x", 1), e("upper", d{e("$toUpper", "$name")})}), byID}, []bson.E{big}, 150, true},
		{"$unwind $group", bson.A{st("$unwind", "$tags"), st("$group", d{e("_id", "$tags"), e("n", d{e("$sum", 1)})}),
			st("$sort", d{e("_id", 1)})}, nil, 3, true},
		{"$count", bson.A{st("$match", d{e("v", d{e("$in", bson.A{1, 3})})}), st("$count", "n")}, nil, 1, false},
		{"$sortByCount", bson.A{st("$sortByCount", "$name"), st("$sort", d{e("_id", 1)})}, nil, 4, true},
		{"$facet", bson.A{st("$facet", d{e("small", bson.A{st("$match", d{e("v", d{e("$lt", 2)})}), st("$count", "n")}),
			e("names", bson.A{st("$group", d{e("_id", "$name")}), st("$sort", d{e("_id", 1)})})})}, nil, 1, false},
		{"$sample", bson.A{st("$sample", d{e("size", 500)})}, []bson.E{big}, 150, false},
		{"collation", bson.A{st("$match", d{e("name", "ann")}), st("$count", "n")},
			[]bson.E{e("collation", d{e("locale", "en"), e("strength", 2)})}, 1, false},
		{"let", bson.A{st("$match", d{e("$expr", d{e("$eq", bson.A{"$v", "$$target"})})})}, []bson.E{e("let", d{e("target", 4)})}, 15, false},
		{"no match", bson.A{st("$match", d{e("v", 99)})}, nil, 0, false},
	} {
		opts := []stepOpt{wantDocs(c.n), docDBAggregate[c.name]}
		if c.ordered {
			opts = append(opts, inOrder())
		}
		h.command(c.name, aggregate(plainColl, c.stages, c.fields...), opts...)
	}
	h.command("unknown stage", aggregate(plainColl, bson.A{st("$bogus", 1)}), wantError(40324), docDBAggregate["unknown stage"])
}

func TestAggregateDriverAPI(t *testing.T) {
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
	h.driver("Aggregate", func(db *mongo.Database) (any, error) {
		return all(db.Collection(usersColl).Aggregate(bg, mongo.Pipeline{matchKey(k), st("$sort", d{e("i", -1)}),
			st("$project", d{e("i", 1), e("g", 1)})}))
	})
	h.driver("Aggregate with options", func(db *mongo.Database) (any, error) {
		return all(db.Collection(usersColl).Aggregate(bg, bson.A{matchKey(d{e("$eq", k)}), st("$group", d{e("_id", "$g"),
			e("n", d{e("$sum", 1)})}), st("$sort", d{e("_id", 1)})}, options.Aggregate().SetBatchSize(500).
			SetComment("driver").SetHint("_id_")))
	})
	h.driver("Aggregate by _id", func(db *mongo.Database) (any, error) {
		return all(db.Collection(byIDColl).Aggregate(bg, mongo.Pipeline{st("$match", d{e("_id", "alice")})}))
	})
	h.driver("Aggregate unsharded", func(db *mongo.Database) (any, error) {
		return all(db.Collection(plainColl).Aggregate(bg, mongo.Pipeline{st("$match", d{e("v", d{e("$lte", 2)})}),
			st("$sort", d{e("_id", 1)})}))
	})
	h.driver("read preference and concern", func(db *mongo.Database) (any, error) {
		coll := db.Collection(usersColl, options.Collection().SetReadPreference(readpref.SecondaryPreferred()).
			SetReadConcern(readconcern.Majority()))
		return all(coll.Aggregate(bg, mongo.Pipeline{matchKey(k), st("$sort", d{e("i", 1)})}))
	})
	h.driver("CountDocuments", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).CountDocuments(bg, d{e("userId", k)})
	})
	h.driver("CountDocuments skip limit", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).CountDocuments(bg, d{e("userId", int32(k))}, options.Count().SetSkip(5).SetLimit(20))
	})
	h.driver("CountDocuments no match", func(db *mongo.Database) (any, error) {
		return db.Collection(usersColl).CountDocuments(bg, d{e("userId", k+1)})
	})
	h.driver("CountDocuments unsharded", func(db *mongo.Database) (any, error) {
		return db.Collection(plainColl).CountDocuments(bg, d{e("v", d{e("$gt", 6)})})
	})
}
