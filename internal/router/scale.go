package router

import (
	"math"
	"math/big"
	"strconv"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/bsonutil"
	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/mongoerr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// scaleRule describes the scales of one command or stage that MongoDB and
// Amazon DocumentDB convert alike. The shim asks the shards for unscaled
// values and scales the totals itself, exactly as one server scales its own
// totals, so it must know the scale the client means. Both servers truncate
// a fractional double scale towards zero.
type scaleRule struct {
	what string // the command or stage, in error messages
	// max is the largest scale that both servers use as given.
	max int64
	// decimals reports whether both servers accept integral decimal
	// scales. Fractional decimals are always rejected: MongoDB rounds
	// them and DocumentDB truncates them.
	decimals bool
	// differ describes the scales that the servers convert differently.
	differ string
}

var (
	// dbStatsScaleRule: beyond the int64 range, DocumentDB caps or rejects
	// a scale, and MongoDB's conversion of a double depends on the
	// processor it runs on (on x86-64, 2^63 or more becomes the smallest
	// int64).
	dbStatsScaleRule = scaleRule{what: "dbStats", max: math.MaxInt64, decimals: true,
		differ: "convert fractional decimal scales and scales beyond the int64 range differently"}
	// collStatsScaleRule: MongoDB converts collStats scales to an int32,
	// capping larger ones at 2147483647; DocumentDB divides by the scale
	// as given.
	collStatsScaleRule = scaleRule{what: "collStats", max: math.MaxInt32, decimals: true,
		differ: "convert fractional decimal scales and scales above 2147483647 differently"}
	// collStatsStageScaleRule: the $collStats storageStats scale is
	// converted like collStats's on MongoDB, but DocumentDB rejects every
	// decimal scale, and reports scales above 2147483647 as a wrapped
	// int32 scaleFactor.
	collStatsStageScaleRule = scaleRule{what: "$collStats", max: math.MaxInt32,
		differ: "treat decimal scales and scales above 2147483647 differently"}
)

// commandScale returns the client's scale and the command to send to the
// shards, without the client-only fields (see forwardable): a valid scale
// is replaced with 1 (see rewriteScale).
func commandScale(cmd bsoncore.Document, rule scaleRule) (int64, bsoncore.Document, *mongoerr.Error) {
	return rewriteScale(forwardable(cmd), rule)
}

// rewriteScale returns the scale in the scale field of doc and doc with
// that scale replaced with int32 1, so that the shards compute unscaled
// values. Without a scale field, the scale is 1 and doc is returned as it
// is. A scale that both servers reject (below 1, NaN, or not a number) and
// null (which MongoDB ignores) are left unchanged, so that the shards
// report their own error or ignore it; the returned scale is then 0. Scales
// that the servers convert differently (see scaleRule) are rejected.
func rewriteScale(doc bsoncore.Document, rule scaleRule) (int64, bsoncore.Document, *mongoerr.Error) {
	v, ok := bsonutil.Lookup(doc, "scale")
	if !ok {
		return 1, doc, nil
	}
	scale, err := scaleOf(v, rule)
	if err != nil {
		return 0, nil, err
	}
	if scale < 1 {
		return 0, doc, nil
	}
	out := make([]byte, 0, len(doc))
	idx, out := bsoncore.AppendDocumentStart(out)
	for _, e := range bsonutil.Elements(doc) {
		if e.Key() == "scale" {
			out = bsoncore.AppendInt32Element(out, "scale", 1)
		} else {
			out = append(out, e...)
		}
	}
	return scale, bsonutil.EndDocument(out, idx), nil
}

// scaleOf converts a scale value. It returns 0 for the values that both
// servers reject, and for null and non-numbers.
func scaleOf(v bsoncore.Value, rule scaleRule) (int64, *mongoerr.Error) {
	scale := int64(0)
	switch v.Type {
	case bsoncore.TypeInt32, bsoncore.TypeInt64:
		scale, _ = bsonutil.AsInt64(v)
		if scale > rule.max {
			return 0, unsupportedScale(strconv.FormatInt(scale, 10), rule)
		}
	case bsoncore.TypeDouble:
		// float64(rule.max)+1 is 2^31 for MaxInt32, and 2^63 for MaxInt64,
		// whose conversion to a double already rounds up to 2^63.
		switch f := v.Double(); {
		case f >= float64(rule.max)+1: // also +Inf
			return 0, unsupportedScale(strconv.FormatFloat(f, 'g', -1, 64), rule)
		case f >= 1:
			scale = int64(f)
		}
	case bsoncore.TypeDecimal128:
		d := bson.NewDecimal128(v.Decimal128())
		s, err := decimalScale(d, rule)
		if err != nil {
			return 0, err
		}
		if s > 0 && !rule.decimals {
			return 0, unsupportedScale(d.String(), rule)
		}
		scale = s
	}
	return scale, nil
}

// unsupportedScale is the error for a scale that MongoDB and DocumentDB
// convert differently.
func unsupportedScale(scale string, rule scaleRule) *mongoerr.Error {
	return mongoerr.Unsupported(mongoerr.CodeNotImplemented, 0,
		"a scale of %s in %s: MongoDB and Amazon DocumentDB %s; use an integer from 1 to %d",
		scale, rule.what, rule.differ, rule.max)
}

// decimalScale converts a decimal128 scale. It returns 0 for the values
// that MongoDB and DocumentDB both reject (zero, negative values, NaN), and
// an error for values that they convert differently (MongoDB rounds and
// caps them, DocumentDB truncates them and rejects values beyond int64).
func decimalScale(d bson.Decimal128, rule scaleRule) (int64, *mongoerr.Error) {
	unsupported := unsupportedScale(d.String(), rule)
	if d.IsNaN() || d.IsInf() < 0 {
		return 0, nil
	}
	if d.IsInf() > 0 {
		return 0, unsupported
	}
	coef, exp, _ := d.BigInt()
	if coef.Sign() <= 0 {
		return 0, nil
	}
	if exp > 19 { // at least 10^20: beyond int64
		return 0, unsupported
	}
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(max(exp, -exp))), nil)
	if exp >= 0 {
		coef.Mul(coef, pow)
	} else if _, rem := coef.QuoRem(coef, pow, new(big.Int)); rem.Sign() != 0 {
		return 0, unsupported
	}
	if !coef.IsInt64() || coef.Int64() > rule.max {
		return 0, unsupported
	}
	return coef.Int64(), nil
}

// checkScaleFactor checks the scaleFactor field of doc, part of shard s's
// reply, when the client's scale was forwarded unchanged (see
// rewriteScale): the shard accepted that scale, so it must have meant no
// scaling.
func checkScaleFactor(s shardReply, doc bsoncore.Document) *mongoerr.Error {
	v, ok := bsonutil.Lookup(doc, "scaleFactor")
	if !ok {
		return nil
	}
	if f, integral := bsonutil.AsInt64(v); f != 1 {
		desc := v.String()
		if integral {
			desc = strconv.FormatInt(f, 10)
		}
		return mongoerr.New(mongoerr.CodeInternalError,
			"shard %s applied a scale factor of %s that shardshim did not expect", s.b.Name(), desc)
	}
	return nil
}
