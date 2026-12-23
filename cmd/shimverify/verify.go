package main

import (
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// VerifyResult describes the final verification of the stored documents.
type VerifyResult struct {
	Seconds float64 `json:"seconds"`
	// Expected is the number of documents the model expects.
	Expected int64 `json:"expected"`
	// Clusters is the number of documents read on each cluster.
	Clusters []int64 `json:"clusters"`
	// Reference is the number of documents read on the reference.
	Reference *int64 `json:"reference,omitempty"`
}

// verify reads the whole collection on every cluster and on the reference,
// directly, and checks that:
//
//   - every document is on the cluster that owns its shard key;
//   - every document the model expects exists exactly once on the clusters
//     (and once on the reference), and no other document exists;
//   - every document has exactly the fields and values the model expects;
//   - every document on the clusters is byte-for-byte identical to the
//     reference's, including field order.
//
// The model is complete for a key that the workload touched, so documents
// are checked one by one, without sorting or holding them in memory.
func (s *session) verify(wl *workload) (*VerifyResult, error) {
	start := time.Now()
	total := s.c.Keys + s.c.Hot
	v := &VerifyResult{Clusters: make([]int64, len(s.clusters))}
	seen := make([]atomic.Uint32, total)
	hashes := make([]atomic.Uint64, total)
	errs := make([]error, len(s.clusters)+1)
	var wg sync.WaitGroup
	for i, coll := range s.clusters {
		where := fmt.Sprintf("cluster %d", i+1)
		wg.Go(func() {
			errs[i] = scan(s.ioCtx, coll, func(d bson.Raw) {
				v.Clusters[i]++
				if k, ok := s.checkStored(wl, where, i, d); ok {
					if seen[k].Add(1) > 1 {
						s.problem(where, "document k=%d is stored more than once on the clusters: %s", k, ext(d))
					}
					hashes[k].Store(hashDoc(d))
				}
			})
		})
	}
	var refSeen []bool
	var refHash []uint64
	if s.ref != nil {
		var refDocs int64
		v.Reference = &refDocs
		refSeen, refHash = make([]bool, total), make([]uint64, total)
		wg.Go(func() {
			errs[len(errs)-1] = scan(s.ioCtx, s.refColl, func(d bson.Raw) {
				refDocs++
				if k, ok := s.checkStored(wl, "reference", -1, d); ok {
					if refSeen[k] {
						s.problem("reference", "document k=%d is stored more than once: %s", k, ext(d))
					}
					refSeen[k], refHash[k] = true, hashDoc(d)
				}
			})
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("verification: reading %s.%s: %w", s.c.DB, s.c.Coll, err)
	}
	for k := range total {
		ver, _ := wl.expect(k)
		exists := ver != 0
		if exists {
			v.Expected++
		}
		n := seen[k].Load()
		if exists && n == 0 {
			s.problem("clusters", "document k=%d is missing", k)
		}
		if s.ref == nil {
			continue
		}
		if exists && !refSeen[k] {
			s.problem("reference", "document k=%d is missing", k)
		}
		if n == 1 && refSeen[k] && hashes[k].Load() != refHash[k] {
			msg := fmt.Sprintf("document k=%d differs from the reference", k)
			if s.failures.room() {
				msg += ": " + s.show(k)
			}
			s.problem("clusters", "%s", msg)
		}
	}
	v.Seconds = time.Since(start).Seconds()
	return v, nil
}

// checkStored checks a document read directly from cluster index cluster
// (-1 for the reference) against the model, and returns its key.
func (s *session) checkStored(wl *workload, where string, cluster int, d bson.Raw) (int, bool) {
	kv, ok := d.Lookup("k").Int64OK()
	if !ok || kv < 0 || kv >= int64(s.c.Keys+s.c.Hot) {
		s.problem(where, "unexpected document, which the workload did not write: %s", ext(d))
		return 0, false
	}
	k := int(kv)
	if o := s.ownerOfDoc(d); cluster >= 0 && o != cluster {
		owner := "no cluster: its shard key is missing or can't be routed"
		if o >= 0 {
			owner = fmt.Sprintf("cluster %d", o+1)
		}
		s.problem(where, "document k=%d is on cluster %d but belongs on %s: %s", k, cluster+1, owner, ext(d))
	}
	ver, n := wl.expect(k)
	if p := s.checkDoc(d, k, ver, n, false); p != "" {
		s.problem(where, "%s", p)
	}
	return k, true
}

func (s *session) problem(where, format string, args ...any) {
	s.failures.add(Failure{Phase: "verify", Target: where, Message: fmt.Sprintf(format, args...)})
}

func hashDoc(d bson.Raw) uint64 {
	h := fnv.New64a()
	h.Write(d)
	return h.Sum64()
}

// show returns the stored versions of the document with key k.
func (s *session) show(k int) string {
	names, colls := s.direct()
	var parts []string
	for i, coll := range colls {
		if d, err := coll.FindOne(s.ioCtx, bson.D{{Key: "_id", Value: keyValue(k)}}).Raw(); err == nil {
			parts = append(parts, names[i]+": "+ext(d))
		}
	}
	return strings.Join(parts, "; ")
}
