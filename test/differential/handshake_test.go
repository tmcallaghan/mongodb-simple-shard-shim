package differential

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// The shim answers the handshake and diagnostic commands itself, the way
// mongos does. A few fields differ from a single server on purpose (see
// README.md, "Differential tests"); every other field a driver relies on
// must match the reference.

// runBoth runs cmd on the admin database of both deployments and returns
// the two replies, failing the test if either is not {ok: 1}.
func (h *harness) runBoth(cmd bson.D) (shim, ref bson.Raw) {
	h.t.Helper()
	get := func(db *mongo.Database, side string) bson.Raw {
		raw, err := db.Client().Database("admin").RunCommand(bg, cmd).Raw()
		if err != nil {
			h.t.Fatalf("%v on the %s: %v", cmd, side, err)
		}
		return raw
	}
	return get(h.shim, "shim"), get(h.ref, "reference")
}

// sameFields checks that the listed fields are present in both replies with
// identical types and values.
func (h *harness) sameFields(what string, shim, ref bson.Raw, fields ...string) {
	h.t.Helper()
	for _, f := range fields {
		s, serr := shim.LookupErr(f)
		r, rerr := ref.LookupErr(f)
		if serr != nil || rerr != nil || s.Type != r.Type || !s.Equal(r) {
			h.t.Errorf("%s: field %q differs\n  shim:      %v\n  reference: %v", what, f, s, r)
		}
	}
}

// sameTypes checks that the listed fields are present in both replies with
// the same BSON type (their values are specific to the server).
func (h *harness) sameTypes(what string, shim, ref bson.Raw, fields ...string) {
	h.t.Helper()
	for _, f := range fields {
		s, serr := shim.LookupErr(f)
		r, rerr := ref.LookupErr(f)
		if serr != nil || rerr != nil || s.Type != r.Type {
			h.t.Errorf("%s: field %q has a different type\n  shim:      %v\n  reference: %v", what, f, s, r)
		}
	}
}

// mongoDBFields compares fields with check when the reference is MongoDB.
// On DocumentDB, which omits them, it only checks that the shim sends them.
func (h *harness) mongoDBFields(what string, shim, ref bson.Raw, check func(string, bson.Raw, bson.Raw, ...string),
	fields ...string) {
	h.t.Helper()
	if !documentDB {
		check(what, shim, ref, fields...)
		return
	}
	for _, f := range fields {
		if _, err := shim.LookupErr(f); err != nil {
			h.t.Errorf("%s: the shim does not send %q", what, f)
		}
	}
}

func TestHello(t *testing.T) {
	h := newHarness(t)
	for _, c := range []struct {
		name    string
		primary string // the field that says the server accepts writes
	}{{"hello", "isWritablePrimary"}, {"isMaster", "ismaster"}, {"ismaster", "ismaster"}} {
		for _, helloOk := range []bool{false, true} {
			cmd := d{e(c.name, 1)}
			if helloOk {
				cmd = append(cmd, e("helloOk", true))
			}
			shim, ref := h.runBoth(cmd)
			what := c.name
			h.sameFields(what, shim, ref, "ok", c.primary, "maxBsonObjectSize", "maxMessageSizeBytes",
				"maxWriteBatchSize", "readOnly", "minWireVersion")
			h.sameTypes(what, shim, ref, "localTime", "maxWireVersion")
			// DocumentDB omits connectionId and does not echo helloOk; the
			// shim sends both, as mongos does.
			h.mongoDBFields(what, shim, ref, h.sameTypes, "connectionId")
			if helloOk {
				h.mongoDBFields(what, shim, ref, h.sameFields, "helloOk")
			}
			// The shim may not advertise a wire version that the clusters
			// behind it do not speak.
			if s, r := shim.Lookup("maxWireVersion").Int32(), ref.Lookup("maxWireVersion").Int32(); s > r {
				t.Errorf("%s: shim advertises maxWireVersion %d, the reference only %d", what, s, r)
			}
			// Intentional differences: the shim presents itself as a router
			// and does not advertise sessions.
			if shim.Lookup("msg").StringValue() != "isdbgrid" {
				t.Errorf("%s: shim reply lacks msg: isdbgrid: %s", what, shim)
			}
			if _, err := shim.LookupErr("logicalSessionTimeoutMinutes"); err == nil {
				t.Errorf("%s: shim advertises sessions: %s", what, shim)
			}
		}
	}
}

func TestPing(t *testing.T) {
	h := newHarness(t)
	shim, ref := h.runBoth(d{e("ping", 1)})
	if s, r := h.normalizeReply(shim), h.normalizeReply(ref); s != r {
		t.Errorf("ping replies differ\n  shim:      %s\n  reference: %s", s, r)
	}
}

func TestBuildInfo(t *testing.T) {
	h := newHarness(t)
	for _, name := range []string{"buildInfo", "buildinfo"} {
		shim, ref := h.runBoth(d{e(name, 1)})
		h.sameFields(name, shim, ref, "ok", "maxBsonObjectSize", "bits")
		h.sameTypes(name, shim, ref, "version", "versionArray")
		// DocumentDB omits these; the shim sends them, as mongos does.
		h.mongoDBFields(name, shim, ref, h.sameTypes, "gitVersion", "modules", "debug")
		// The shim reports the oldest MongoDB version whose behaviour it
		// implements, which must not be newer than the reference.
		sv, _ := shim.Lookup("versionArray").Array().Values()
		rv, _ := ref.Lookup("versionArray").Array().Values()
		if len(sv) != 4 || len(rv) != 4 {
			t.Fatalf("%s: versionArray %v / %v", name, sv, rv)
		}
		for i := range 4 {
			if s, r := sv[i].Int32(), rv[i].Int32(); s != r {
				if s > r {
					t.Errorf("%s: shim reports version %v, newer than the reference %v", name, sv, rv)
				}
				break
			}
		}
	}
}

func TestWhatsMyURI(t *testing.T) {
	h := newHarness(t)
	shim, ref := h.runBoth(d{e("whatsmyuri", 1)})
	h.sameFields("whatsmyuri", shim, ref, "ok")
	h.sameTypes("whatsmyuri", shim, ref, "you")
	// The shim runs in process, so it sees the client at 127.0.0.1. An
	// external reference sees the client's network address.
	if you := shim.Lookup("you").StringValue(); !strings.HasPrefix(you, "127.0.0.1:") {
		t.Errorf("shim: you = %q, want the client's 127.0.0.1 address", you)
	}
	if you := ref.Lookup("you").StringValue(); !strings.Contains(you, ":") || (!reference.External && !strings.HasPrefix(you, "127.0.0.1:")) {
		t.Errorf("reference: you = %q, want the client's host:port", you)
	}
}

func TestEndSessions(t *testing.T) {
	h := newHarness(t)
	if documentDB {
		// DocumentDB rejects endSessions. The shim accepts it (it has no
		// sessions to end), which is harmless: drivers only send it when
		// the server advertises sessions, and the shim does not.
		err := h.ref.Client().Database("admin").RunCommand(bg, d{e("endSessions", bson.A{})}).Err()
		if err == nil {
			t.Error("DocumentDB now supports endSessions: compare the replies")
		}
		if err := h.shim.Client().Database("admin").RunCommand(bg, d{e("endSessions", bson.A{})}).Err(); err != nil {
			t.Errorf("shim: %v", err)
		}
		return
	}
	for _, ids := range []bson.A{{}, {d{e("id", bson.Binary{Subtype: 4, Data: make([]byte, 16)})}}} {
		shim, ref := h.runBoth(d{e("endSessions", ids)})
		if s, r := h.normalizeReply(shim), h.normalizeReply(ref); s != r {
			t.Errorf("endSessions %v: replies differ\n  shim:      %s\n  reference: %s", ids, s, r)
		}
	}
}
