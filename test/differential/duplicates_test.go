package differential

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// codeIDLDuplicateField is MongoDB's error for a command field given twice.
const codeIDLDuplicateField = 40413

// TestDuplicatedFields checks that the shim rejects commands with a
// duplicated field exactly as MongoDB does (issue #15), and that nothing
// is written. DocumentDB accepts such commands and uses the last copy of
// the field, so there is no reference behaviour to compare with there;
// test/e2e checks that the shim rejects them in front of DocumentDB too.
func TestDuplicatedFields(t *testing.T) {
	if documentDB {
		t.Skip("DocumentDB accepts duplicated command fields; test/e2e covers the shim's rejection")
	}
	h := newHarness(t)
	k := keysOn(t, 1, 1, 1)[0]
	h.insert(usersColl, d{e("_id", 1), e("userId", k), e("i", 1)}, d{e("_id", 2), e("userId", k+1), e("i", 2)})
	h.insert(plainColl, d{e("_id", 1), e("v", 1)})
	key := d{e("userId", k)}
	set := d{e("$set", d{e("x", 1)})}
	dup := wantError(codeIDLDuplicateField)
	for _, c := range []struct {
		name string
		cmd  bson.D
	}{
		{"find filter", d{e("find", usersColl), e("filter", key), e("filter", d{})}},
		{"find limit", d{e("find", plainColl), e("limit", 1), e("limit", 0)}},
		{"aggregate pipeline", d{e("aggregate", usersColl), e("pipeline", bson.A{st("$match", key)}), e("pipeline", bson.A{}), e("cursor", d{})}},
		{"aggregate cursor", d{e("aggregate", plainColl), e("pipeline", bson.A{}), e("cursor", d{}), e("cursor", d{})}},
		{"insert documents", d{e("insert", usersColl), e("documents", bson.A{d{e("_id", 3), e("userId", k)}}),
			e("documents", bson.A{d{e("_id", 4), e("userId", k)}})}},
		{"insert ordered", d{e("insert", plainColl), e("documents", bson.A{d{e("_id", 5)}}), e("ordered", false), e("ordered", true)}},
		{"update updates", d{e("update", usersColl), e("updates", bson.A{d{e("q", key), e("u", set)}}),
			e("updates", bson.A{d{e("q", d{}), e("u", set), e("multi", true)}})}},
		{"update q", d{e("update", usersColl), e("updates", bson.A{d{e("q", key), e("q", d{}), e("u", set), e("multi", true)}})}},
		{"update u", d{e("update", usersColl), e("updates", bson.A{d{e("q", key), e("u", set), e("u", d{e("$set", d{e("userId", 0)})})}})}},
		{"update multi", d{e("update", plainColl), e("updates", bson.A{d{e("q", d{}), e("u", set), e("multi", false), e("multi", true)}})}},
		{"delete deletes", d{e("delete", usersColl), e("deletes", bson.A{d{e("q", key), e("limit", 0)}}),
			e("deletes", bson.A{d{e("q", d{}), e("limit", 0)}})}},
		{"delete q", d{e("delete", usersColl), e("deletes", bson.A{d{e("q", key), e("q", d{}), e("limit", 0)}})}},
		{"delete limit", d{e("delete", usersColl), e("deletes", bson.A{d{e("q", key), e("limit", 1), e("limit", 0)}})}},
	} {
		h.command(c.name, c.cmd, dup)
	}
}
