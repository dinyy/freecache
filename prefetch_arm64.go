package freecache

import (
	"math"
	"sync"
	"sync/atomic"
	"unsafe"
)

const batchPrefetch = true

// prefetchLock hints at the write performed by mutex acquisition.
// It does not inspect or change the state of the mutex.
//
//go:noescape
func prefetchLock(mu *sync.Mutex)

//go:noescape
func prefetchReadLock(mu *sync.Mutex)

// prefetchRead hints that the address will be read soon.
//
//go:noescape
func prefetchRead(addr *byte)

// getLargeBatch uses the same shard grouping and input order as getBatch.
func (cache *Cache) getLargeBatch(keys [][]byte) (values [][]byte, errs []error) {
	// One-based links must fit in uint32. Lookup uses only the low 32 hash
	// bits (segment, slot and hash16) and still compares the complete key.
	if len(keys) > math.MaxUint32 {
		return cache.getBatch(keys)
	}
	type keyLoc struct {
		hashVal uint32
		next    uint32
	}

	// Limit speculative cache traffic as concurrent large batches accumulate.
	const maxPrefetchBatches = 4
	running := cache.largeBatchReaders.Add(1)
	defer cache.largeBatchReaders.Add(-1)
	locs := make([]keyLoc, len(keys))

	// Heads and links store the input index plus one, so zero ends a list.
	// Prepending in reverse preserves input order within each segment.
	var heads [segmentCount]uint32
	for pos := len(keys); pos > 0; pos-- {
		i := pos - 1
		hashVal := uint32(hashFunc(keys[i]))
		segID := hashVal & segmentAndOpVal
		locs[i] = keyLoc{hashVal: hashVal, next: heads[segID]}
		heads[segID] = uint32(pos)
	}

	// Large, widely distributed batches amortize the cost of looking ahead.
	const (
		minPrefetchEntries = 256
		prefetchDistance   = 4
	)
	prefetchBatch := false
	if running <= maxPrefetchBatches {
		active := 0
		for _, head := range heads {
			if head != 0 {
				active++
			}
		}
		prefetchBatch = active >= segmentCount/2
	}
	values = make([][]byte, len(keys))
	errs = make([]error, len(keys))
	var buffers batchValueBuffers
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
			// Add index hints for dense batches admitted without another
			// in-flight large batch. Other batches use ring-only hints.
			const minIndexPrefetchKeys = 32768
			const minEntriesPerSlot = 8
			const slotPrefetchDistance = 8
			if ahead != 0 && running == 1 && len(keys) >= minIndexPrefetchKeys &&
				atomic.LoadInt64(&seg.entryCount) >= (int64(seg.slotMask)+1)*minEntriesPerSlot {
				far := ahead
				for i := prefetchDistance; i < slotPrefetchDistance && far != 0; i++ {
					far = locs[far-1].next
				}
				for ahead != 0 {
					if far != 0 {
						next := locs[far-1]
						seg.prefetchSlot(next.hashVal)
						far = next.next
					}
					next := locs[ahead-1]
					seg.prefetchKey(next.hashVal)
					ahead = next.next
					i := pos - 1
					loc := locs[i]
					values[i], errs[i] = seg.readBatchValue(keys[i], loc.hashVal, &buffers)
					pos = loc.next
				}
			} else {
				// Refresh the hint before each read. Expiry can shift a slot.
				for ahead != 0 {
					next := locs[ahead-1]
					seg.prefetchKey(next.hashVal)
					ahead = next.next
					i := pos - 1
					loc := locs[i]
					values[i], errs[i] = seg.readBatchValue(keys[i], loc.hashVal, &buffers)
					pos = loc.next
				}
			}
		}
		for pos != 0 {
			i := pos - 1
			loc := locs[i]
			values[i], errs[i] = seg.readBatchValue(keys[i], loc.hashVal, &buffers)
			pos = loc.next
		}
		seg.mu.Unlock()
	}
	return values, errs
}

// prefetchCandidate finds a possible resident entry from the hash fragment.
// The caller holds the segment lock. The resulting address is used only as
// a cache hint. locate still performs the full key and expiry checks.
func (seg *segment) prefetchCandidate(hashVal uint32) *entryPtr {
	slot := seg.getSlot(seg.slotID(uint64(hashVal)))
	hash16 := uint16(hashVal >> 16)
	idx := entryPtrIdx(slot, hash16)
	if idx < len(slot) && slot[idx].hash16 == hash16 {
		return &slot[idx]
	}
	return nil
}

func (seg *segment) prefetchKey(hashVal uint32) {
	if ptr := seg.prefetchCandidate(hashVal); ptr != nil {
		off := seg.rb.getDataOff(ptr.offset)
		prefetchRead(&seg.rb.data[off])
	}
}

func (seg *segment) prefetchWorthwhile(first, next uint32) bool {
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

//go:noescape
func prefetchSlotRead(addr *byte)

// Load the start of a future slot before looking up its ring entry.
// The slot is inspected later under the same segment lock.
func (seg *segment) prefetchSlot(hashVal uint32) {
	slot := seg.getSlot(seg.slotID(uint64(hashVal)))
	if len(slot) != 0 {
		prefetchSlotRead((*byte)(unsafe.Pointer(&slot[0])))
	}
}
