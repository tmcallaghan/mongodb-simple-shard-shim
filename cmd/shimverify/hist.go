package main

import (
	"math"
	"math/bits"
	"time"
)

// histogram records latencies in microseconds in log-linear buckets: exact
// below 32 µs, then 16 buckets per power of two (at most 6.25% wide), so
// that long runs need constant memory.
type histogram struct {
	counts [1024]int64
	n      int64
	max    time.Duration
}

func bucket(us uint64) int {
	if us < 32 {
		return int(us)
	}
	shift := bits.Len64(us) - 5
	return 16*shift + int(us>>shift)
}

// bucketUpper returns the largest value in bucket i.
func bucketUpper(i int) uint64 {
	if i < 32 {
		return uint64(i)
	}
	shift := i/16 - 1
	return (uint64(i%16+16)+1)<<shift - 1
}

func (h *histogram) add(d time.Duration) {
	h.counts[bucket(uint64(d.Microseconds()))]++
	h.n++
	h.max = max(h.max, d)
}

func (h *histogram) merge(o *histogram) {
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.max = max(h.max, o.max)
}

// quantile returns the q-quantile in milliseconds: the upper bound of the
// bucket that holds it, but at most the maximum.
func (h *histogram) quantile(q float64) float64 {
	rank := int64(math.Ceil(q * float64(h.n)))
	var seen int64
	for i, c := range h.counts {
		seen += c
		if seen >= rank && seen > 0 {
			return min(float64(bucketUpper(i))/1000, ms(h.max))
		}
	}
	return 0
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
