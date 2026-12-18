package freecache

import "sync/atomic"

const batchPrefetch = true

// prefetchRead hints that the address will be read soon.
//
//go:noescape
func prefetchRead(addr *byte)

// getLargeBatch handles the ARM64 prefetch path. It uses the same shard
// grouping and input order as getBatch, with a large-batch scratch allocation.
func (cache *Cache) getLargeBatch(keys [][]byte) (values [][]byte, errs []error) {
	// Limit speculative cache traffic as concurrent large batches accumulate.
	const maxPrefetchBatches = 4
	running := cache.largeBatchReaders.Add(1)
	defer cache.largeBatchReaders.Add(-1)
	if running > maxPrefetchBatches {
		return cache.getBatch(keys)
	}
	type keyLoc struct {
		hashVal uint64
		next    int
	}
	locs := make([]keyLoc, len(keys))

	// Heads and links store the input index plus one, so zero ends a list.
	// Prepending in reverse preserves input order within each segment.
	var heads [segmentCount]int
	for pos := len(keys); pos > 0; pos-- {
		i := pos - 1
		hashVal := hashFunc(keys[i])
		segID := hashVal & segmentAndOpVal
		locs[i] = keyLoc{hashVal: hashVal, next: heads[segID]}
		heads[segID] = pos
	}

	// Large, widely distributed batches amortize the cost of looking ahead.
	const (
		minPrefetchEntries = 256
		prefetchDistance   = 4
	)
	active := 0
	for _, head := range heads {
		if head != 0 {
			active++
		}
	}
	prefetchBatch := active >= segmentCount/2
	values = make([][]byte, len(keys))
	errs = make([]error, len(keys))
	for segID := range heads {
		pos := heads[segID]
		if pos == 0 {
			continue
		}
		seg := &cache.segments[segID]
		seg.lockRegular()
		// A queued regular operation may need the shard shortly.
		if prefetchBatch && seg.spinState.Load() < spinWaiterUnit && atomic.LoadInt64(&seg.entryCount) >= minPrefetchEntries {
			ahead := pos
			for i := 0; i < prefetchDistance && ahead != 0; i++ {
				ahead = locs[ahead-1].next
			}
			if ahead != 0 && !seg.prefetchWorthwhile(locs[pos-1].hashVal, locs[ahead-1].hashVal) {
				ahead = 0
			}
			// The hint is refreshed before each read, because a prior read
			// may have removed an expired entry from the slot.
			for ahead != 0 {
				next := locs[ahead-1]
				seg.prefetchKey(next.hashVal)
				ahead = next.next
				i := pos - 1
				loc := locs[i]
				values[i], _, errs[i] = seg.get(keys[i], nil, loc.hashVal, false)
				pos = loc.next
			}
		}
		for pos != 0 {
			i := pos - 1
			loc := locs[i]
			values[i], _, errs[i] = seg.get(keys[i], nil, loc.hashVal, false)
			pos = loc.next
		}
		seg.mu.Unlock()
	}
	return values, errs
}

// prefetchCandidate finds a possible resident entry from the hash fragment.
// The caller holds the segment lock. The resulting address is used only as
// a cache hint; get still performs the complete key lookup and expiry check.
func (seg *segment) prefetchCandidate(hashVal uint64) *entryPtr {
	slot := seg.getSlot(seg.slotID(hashVal))
	hash16 := uint16(hashVal >> 16)
	idx := entryPtrIdx(slot, hash16)
	if idx < len(slot) && slot[idx].hash16 == hash16 {
		return &slot[idx]
	}
	return nil
}

func (seg *segment) prefetchKey(hashVal uint64) {
	if ptr := seg.prefetchCandidate(hashVal); ptr != nil {
		off := seg.rb.getDataOff(ptr.offset)
		prefetchRead(&seg.rb.data[off])
	}
}

func (seg *segment) prefetchWorthwhile(first, next uint64) bool {
	a, b := seg.prefetchCandidate(first), seg.prefetchCandidate(next)
	if a == nil || b == nil {
		return false
	}
	delta := a.offset - b.offset
	// Nearby offsets suggest a hot or sequential working set where explicit
	// prefetching has little opportunity to hide a cache miss.
	const minSpan = 32 << 10
	return delta <= -minSpan || delta >= minSpan
}
