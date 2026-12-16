package backend

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tmcallaghan/mongodb-simple-shard-shim/internal/router"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MarkerCollection holds the topology marker document in
// router.ReservedDatabase on every shard.
const MarkerCollection = "topology"

const markerID = "topology"

// Marker records a shard's position in the topology and the sharded
// collections the shim was configured with.
type Marker struct {
	ShardIndex         int                 `bson:"shardIndex"`
	ShardCount         int                 `bson:"shardCount"`
	ShardName          string              `bson:"shardName"`
	CreatedAt          time.Time           `bson:"createdAt"`
	ShardedCollections []ShardedCollection `bson:"shardedCollections"`
}

// ShardedCollection is a sharded namespace recorded in a Marker.
type ShardedCollection struct {
	Namespace string `bson:"namespace"`
	Key       string `bson:"key"`
}

// markerStore is the per-shard storage used by verify; *Shard implements it.
type markerStore interface {
	Name() string
	// upsertMarker returns the shard's marker, creating it if missing.
	upsertMarker(ctx context.Context, index, count int) (Marker, error)
	// hasDocuments reports whether the collection ns holds any document.
	hasDocuments(ctx context.Context, ns string) (bool, error)
	// setCollections records the sharded collections in the marker.
	setCollections(ctx context.Context, cols []ShardedCollection) error
}

// VerifyTopology protects existing data against configuration changes that
// would silently misroute it, and records the current configuration:
//
//   - every shard must carry a marker matching its position in shards and
//     the total shard count (markers are created on first start), because
//     documents are placed by hash(shard key) modulo the number of shards;
//   - every sharded collection recorded in the markers must still be
//     configured, with the same shard key;
//   - a collection newly added to the sharded collections must be empty on
//     every shard, because existing documents would sit on the wrong shard.
//
// shardKeys maps sharded namespaces to their shard key.
func VerifyTopology(ctx context.Context, shards []*Shard, shardKeys map[string]string) error {
	stores := make([]markerStore, len(shards))
	for i, s := range shards {
		stores[i] = s
	}
	return verify(ctx, stores, shardKeys)
}

func verify(ctx context.Context, stores []markerStore, shardKeys map[string]string) error {
	markers := make([]Marker, len(stores))
	for i, s := range stores {
		m, err := s.upsertMarker(ctx, i, len(stores))
		if err != nil {
			return fmt.Errorf("shard %s: reading topology marker: %w", s.Name(), err)
		}
		if m.ShardIndex != i || m.ShardCount != len(stores) {
			return fmt.Errorf("shard %s is listed at position %d of %d in the config, but its topology marker "+
				"(%s.%s, created %s) says it was initialized as shard %q at position %d of %d. The cluster list "+
				"must never be reordered, extended or shortened because documents are placed by hash modulo "+
				"the number of clusters; restore the original clusterEndpoints list",
				s.Name(), i+1, len(stores), router.ReservedDatabase, MarkerCollection,
				m.CreatedAt.Format(time.RFC3339), m.ShardName, m.ShardIndex+1, m.ShardCount)
		}
		markers[i] = m
	}

	recorded := map[string]bool{}
	for i, m := range markers {
		for _, c := range m.ShardedCollections {
			key, ok := shardKeys[c.Namespace]
			switch {
			case !ok:
				return fmt.Errorf("collection %s was sharded on %q (recorded on shard %s), but it is no longer "+
					"listed in sharded-collections; its documents are spread over all clusters, so treating it "+
					"as unsharded would hide them. Restore the entry", c.Namespace, c.Key, stores[i].Name())
			case key != c.Key:
				return fmt.Errorf("the shard key of %s was %q (recorded on shard %s) but is now configured as %q; "+
					"changing the shard key of a collection is not supported", c.Namespace, c.Key, stores[i].Name(), key)
			}
			recorded[c.Namespace] = true
		}
	}

	want := make([]ShardedCollection, 0, len(shardKeys))
	for ns, key := range shardKeys {
		want = append(want, ShardedCollection{Namespace: ns, Key: key})
	}
	want = sortedCollections(want)
	for _, c := range want {
		if recorded[c.Namespace] {
			continue
		}
		for _, s := range stores {
			has, err := s.hasDocuments(ctx, c.Namespace)
			if err != nil {
				return fmt.Errorf("shard %s: checking %s: %w", s.Name(), c.Namespace, err)
			}
			if has {
				return fmt.Errorf("%s is newly listed in sharded-collections, but shard %s already holds "+
					"documents for it; they were not placed by the shard key and would be misrouted. Sharding an "+
					"existing collection (resharding) is not supported: use a new, empty collection", c.Namespace, s.Name())
			}
		}
	}
	for i, s := range stores {
		if !slices.Equal(sortedCollections(markers[i].ShardedCollections), want) {
			if err := s.setCollections(ctx, want); err != nil {
				return fmt.Errorf("shard %s: updating topology marker: %w", s.Name(), err)
			}
		}
	}
	return nil
}

func sortedCollections(c []ShardedCollection) []ShardedCollection {
	c = slices.Clone(c)
	slices.SortFunc(c, func(a, b ShardedCollection) int { return strings.Compare(a.Namespace, b.Namespace) })
	return c
}

func (s *Shard) markers() *mongo.Collection {
	return s.client.Database(router.ReservedDatabase).Collection(MarkerCollection)
}

func (s *Shard) upsertMarker(ctx context.Context, index, count int) (Marker, error) {
	update := bson.D{{Key: "$setOnInsert", Value: bson.D{
		{Key: "shardIndex", Value: index},
		{Key: "shardCount", Value: count},
		{Key: "shardName", Value: s.name},
		{Key: "createdAt", Value: time.Now().UTC()},
		{Key: "shardedCollections", Value: bson.A{}},
	}}}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	var m Marker
	err := s.markers().FindOneAndUpdate(ctx, bson.D{{Key: "_id", Value: markerID}}, update, opts).Decode(&m)
	return m, err
}

func (s *Shard) hasDocuments(ctx context.Context, ns string) (bool, error) {
	db, coll, _ := strings.Cut(ns, ".")
	err := s.client.Database(db).Collection(coll).FindOne(ctx, bson.D{},
		options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (s *Shard) setCollections(ctx context.Context, cols []ShardedCollection) error {
	_, err := s.markers().UpdateOne(ctx, bson.D{{Key: "_id", Value: markerID}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "shardedCollections", Value: cols}}}})
	return err
}
