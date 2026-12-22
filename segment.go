package freecache

import (
	"encoding/binary"
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

const HASH_ENTRY_SIZE = 16
const ENTRY_HDR_SIZE = 24

var ErrLargeKey = errors.New("The key is larger than 65535")
var ErrLargeEntry = errors.New("The entry size is larger than 1/1024 of cache size")
var ErrNotFound = errors.New("Entry not found")

// entry pointer struct points to an entry in ring buffer
type entryPtr struct {
	offset   int64  // entry offset in ring buffer
	hash16   uint16 // entries are ordered by hash16 in a slot.
	keyLen   uint16 // used to compare a key
	reserved uint32
}

// entry header struct in ring buffer, followed by key and value.
type entryHdr struct {
	accessTime uint32
	expireAt   uint32
	keyLen     uint16
	hash16     uint16
	valLen     uint32
	valCap     uint32
	deleted    bool
	slotId     uint8
	reserved   uint16
}

const (
	entryExpireAtOffset = int(unsafe.Offsetof(entryHdr{}.expireAt))
	entryValLenOffset   = int(unsafe.Offsetof(entryHdr{}.valLen))
	entryReadHeaderSize = entryValLenOffset + 4
)

// A segment indexes its ring buffer with up to 256 slots.
// Each slot holds entry pointers ordered by hash16.
type segment struct {
	rb    RingBuf // ring buffer that stores data.
	timer Timer   // gives the current time.

	// Keep each shard's mutex beside its frequently updated counters.
	// Separate shards no longer contend for a shared line of mutexes.
	// The typed hit counter also ensures 64-bit alignment on 32-bit Go.
	mu         sync.Mutex
	hitCount   atomic.Int64
	missCount  int64
	overwrites int64
	totalTime  int64 // used to calculate least recently used entry.
	touched    int64
	entryCount int64
	totalCount int64 // number of entries in ring buffer, including deleted entries.

	totalEvacuate int64
	totalExpired  int64
	vacuumLen     int64 // bytes available without overwriting live data.
	slotMask      uint8 // active slot count minus one.
	// Reuse the padding after slotMask to keep the 64-byte segment stride.
	spinState atomic.Uint32 // low bits: read-spin mode; high bits: regular waiters.
	slotLens  [256]int32    // actual length of each slot.
	slotCap   int32         // maximum number of entry pointers per slot.
	slotsData []entryPtr    // shared by the active slots.
}

func (seg *segment) init(data []byte, timer Timer) {
	bufSize := len(data)
	seg.rb.data = data
	seg.timer = timer
	seg.vacuumLen = int64(bufSize)
	// Use a power of two so lookup can mask the hash. Keep the initial
	// index within a quarter of the ring size on small caches.
	slots := len(seg.slotLens)
	for slots > 1 && slots*HASH_ENTRY_SIZE > bufSize/4 {
		slots /= 2
	}
	seg.slotMask = uint8(slots - 1)
	seg.slotCap = 1
	seg.slotsData = make([]entryPtr, slots)
}

func (seg *segment) slotID(hashVal uint64) uint8 {
	return uint8(hashVal>>8) & seg.slotMask
}

// expireAtFrom converts a relative TTL in seconds into an absolute unix
// timestamp. expireSeconds <= 0 means no expiry (0).
//
// The relative TTL is taken as uint32(expireSeconds), matching the historical
// cast before addition. If now+ttl wraps in uint32, the old code could store 0
// (treated as never-expire) or a time in the past (immediate miss). Clamp to
// math.MaxUint32 so the entry still expires at the far end of the representable
// range instead of wrapping.
func expireAtFrom(now uint32, expireSeconds int) uint32 {
	if expireSeconds <= 0 {
		return 0
	}
	ttl := uint32(expireSeconds)
	expireAt := now + ttl
	if expireAt < now {
		// wrapped
		return math.MaxUint32
	}
	return expireAt
}

// addLockedCounter is used only while the segment mutex is held. Readers of
// statistics do not take that mutex, so keep atomic access to the counter.
// ARM64 can use a load and store instead of an atomic read-modify-write.
func addLockedCounter(counter *int64, delta int64) {
	if runtime.GOARCH == "arm64" {
		atomic.StoreInt64(counter, atomic.LoadInt64(counter)+delta)
	} else {
		atomic.AddInt64(counter, delta)
	}
}

func (seg *segment) set(key, value []byte, hashVal uint64, expireSeconds int) (err error) {
	if len(key) > 65535 {
		return ErrLargeKey
	}
	maxKeyValLen := len(seg.rb.data)/4 - ENTRY_HDR_SIZE
	if len(key)+len(value) > maxKeyValLen {
		// Do not accept large entry.
		return ErrLargeEntry
	}
	now := seg.timer.Now()
	expireAt := expireAtFrom(now, expireSeconds)
	valLen := uint32(len(value))

	slotId := seg.slotID(hashVal)
	hash16 := uint16(hashVal >> 16)
	slot := seg.getSlot(slotId)
	idx, match := seg.lookup(slot, hash16, key)

	var hdrBuf [ENTRY_HDR_SIZE]byte
	hdr := (*entryHdr)(unsafe.Pointer(&hdrBuf[0]))
	if match {
		offset := slot[idx].offset
		seg.rb.readFullAt(hdrBuf[:], offset)
		if valLen <= hdr.valCap {
			if hdr.accessTime != now || hdr.expireAt != expireAt || hdr.valLen != valLen {
				if hdr.accessTime != now {
					addLockedCounter(&seg.totalTime, int64(now)-int64(hdr.accessTime))
				}
				hdr.accessTime = now
				hdr.expireAt = expireAt
				hdr.valLen = valLen
				_, _ = seg.rb.WriteAt(hdrBuf[:], offset)
			}
			_, _ = seg.rb.WriteAt(value, offset+ENTRY_HDR_SIZE+int64(len(key)))
			addLockedCounter(&seg.overwrites, 1)
			return
		}
		seg.delEntryPtr(slotId, slot, idx)
		// increase capacity and limit entry len.
		for hdr.valCap < valLen {
			hdr.valCap *= 2
		}
		if hdr.valCap > uint32(maxKeyValLen-len(key)) {
			hdr.valCap = uint32(maxKeyValLen - len(key))
		}
	} else {
		hdr.slotId = slotId
		hdr.hash16 = hash16
		hdr.keyLen = uint16(len(key))
		hdr.valCap = valLen
		if hdr.valCap == 0 { // avoid infinite loop when increasing capacity.
			hdr.valCap = 1
		}
	}
	hdr.accessTime = now
	hdr.expireAt = expireAt
	hdr.valLen = valLen

	entryLen := ENTRY_HDR_SIZE + int64(len(key)) + int64(hdr.valCap)
	if seg.vacuumLen < entryLen && seg.evacuate(entryLen, slotId, now) {
		// Evacuation changed this slot. Find the insertion index again.
		slot = seg.getSlot(slotId)
		idx, _ = seg.lookup(slot, hash16, key)
	}
	newOff := seg.rb.End()
	seg.insertEntryPtr(slotId, hash16, newOff, idx, hdr.keyLen)
	seg.rb.writeEntry(&hdrBuf, key, value, int64(hdr.valCap-hdr.valLen))
	addLockedCounter(&seg.totalTime, int64(now))
	addLockedCounter(&seg.totalCount, 1)
	seg.vacuumLen -= entryLen
	return
}

func (seg *segment) touch(key []byte, hashVal uint64, expireSeconds int) (err error) {
	if len(key) > 65535 {
		return ErrLargeKey
	}

	slotId := seg.slotID(hashVal)
	hash16 := uint16(hashVal >> 16)
	slot := seg.getSlot(slotId)
	idx, match := seg.lookup(slot, hash16, key)
	if !match {
		err = ErrNotFound
		return
	}
	matchedPtr := &slot[idx]

	var hdrBuf [ENTRY_HDR_SIZE]byte
	seg.rb.ReadAt(hdrBuf[:], matchedPtr.offset)
	hdr := (*entryHdr)(unsafe.Pointer(&hdrBuf[0]))

	now := seg.timer.Now()
	if isExpired(hdr.expireAt, now) {
		seg.delEntryPtr(slotId, slot, idx)
		addLockedCounter(&seg.totalExpired, 1)
		err = ErrNotFound
		addLockedCounter(&seg.missCount, 1)
		return
	}

	expireAt := expireAtFrom(now, expireSeconds)

	if hdr.accessTime != now || hdr.expireAt != expireAt {
		if hdr.accessTime != now {
			addLockedCounter(&seg.totalTime, int64(now)-int64(hdr.accessTime))
		}
		hdr.accessTime = now
		hdr.expireAt = expireAt
		seg.rb.WriteAt(hdrBuf[:], matchedPtr.offset)
	}
	addLockedCounter(&seg.touched, 1)
	return
}

func (seg *segment) evacuate(entryLen int64, slotId uint8, now uint32) (slotModified bool) {
	var oldHdrBuf [ENTRY_HDR_SIZE]byte
	consecutiveEvacuate := 0
	for seg.vacuumLen < entryLen {
		oldOff := seg.rb.End() + seg.vacuumLen - seg.rb.Size()
		seg.rb.readFullAt(oldHdrBuf[:], oldOff)
		oldHdr := (*entryHdr)(unsafe.Pointer(&oldHdrBuf[0]))
		oldEntryLen := ENTRY_HDR_SIZE + int64(oldHdr.keyLen) + int64(oldHdr.valCap)
		if oldHdr.deleted {
			consecutiveEvacuate = 0
			addLockedCounter(&seg.totalTime, -int64(oldHdr.accessTime))
			addLockedCounter(&seg.totalCount, -1)
			seg.vacuumLen += oldEntryLen
			continue
		}
		expired := isExpired(oldHdr.expireAt, now)
		leastRecentUsed := int64(oldHdr.accessTime)*atomic.LoadInt64(&seg.totalCount) <= atomic.LoadInt64(&seg.totalTime)
		if expired || leastRecentUsed || consecutiveEvacuate > 5 {
			seg.unlinkEntryPtrByOffset(oldHdr.slotId, oldHdr.hash16, oldOff)
			if oldHdr.slotId == slotId {
				slotModified = true
			}
			consecutiveEvacuate = 0
			addLockedCounter(&seg.totalTime, -int64(oldHdr.accessTime))
			addLockedCounter(&seg.totalCount, -1)
			seg.vacuumLen += oldEntryLen
			if expired {
				addLockedCounter(&seg.totalExpired, 1)
			} else {
				addLockedCounter(&seg.totalEvacuate, 1)
			}
		} else {
			// evacuate an old entry that has been accessed recently for better cache hit rate.
			newOff := seg.rb.Evacuate(oldOff, int(oldEntryLen))
			seg.updateEntryPtr(oldHdr.slotId, oldHdr.hash16, oldOff, newOff)
			consecutiveEvacuate++
			addLockedCounter(&seg.totalEvacuate, 1)
		}
	}
	return
}

const (
	spinOff uint32 = iota
	spinProbe
	spinActive
	spinWaiterUnit uint32 = 1 << 2
	spinModeMask   uint32 = spinWaiterUnit - 1
)

const (
	spinProbeInterval  = 256
	spinActiveInterval = 4096
	spinRetries        = 16
)

// Sample contention infrequently. Once a shard has observed contention,
// give the bounded spin path more hits before checking contention again.
func (seg *segment) scheduleSpinProbe(count int64) {
	mode := seg.spinState.Load()
	if mode < spinWaiterUnit && (mode != spinActive || count&(spinActiveInterval-1) == 0) {
		seg.spinState.CompareAndSwap(mode, spinProbe)
	}
}

// The spin state is an advisory hint: sync.Mutex still protects every read
// and write. Use ARM64 YIELD between failed attempts, then let sync.Mutex
// handle longer waits. Compare-and-swap preserves any concurrently arriving
// regular lock waiters.
func (seg *segment) lockReadContended(mode uint32) {
	if mode == spinProbe && seg.mu.TryLock() {
		seg.spinState.CompareAndSwap(spinProbe, spinOff)
		return
	}
	for i := 0; i < spinRetries; i++ {
		if seg.mu.TryLock() {
			if mode == spinProbe {
				seg.spinState.CompareAndSwap(spinProbe, spinActive)
			}
			return
		}
		segmentYield()
	}
	seg.mu.Lock()
	if mode == spinProbe {
		seg.spinState.CompareAndSwap(spinProbe, spinActive)
	}
}

// lockRead is used by the copying single-key read APIs. Other operations,
// including callbacks and batches that may hold the lock for longer, use the
// lockRegular path.
func (seg *segment) lockRead() {
	if runtime.GOARCH == "arm64" {
		mode := seg.spinState.Load()
		// On quiet shards, request the lock line for the upcoming CAS.
		// Avoid issuing ownership hints while readers or writers queue.
		if mode == spinOff {
			prefetchReadLock(&seg.mu)
		}
		// These exact values also imply there are no regular waiters.
		if mode == spinProbe || mode == spinActive {
			seg.lockReadContended(mode)
			return
		}
	}
	seg.mu.Lock()
}

// Register contended regular acquisitions (writes, callbacks, and batches)
// before waiting. Readers that arrive while these operations are queued use
// the ordinary mutex path, which prevents ongoing spinning from overtaking
// them. A reader already in its spin loop can still finish its bounded tries.
func (seg *segment) lockRegular() {
	if runtime.GOARCH == "arm64" {
		if seg.mu.TryLock() {
			return
		}
		seg.spinState.Add(spinWaiterUnit)
		seg.mu.Lock()
		seg.spinState.Add(^spinModeMask) // subtract one waiter
		return
	}
	seg.mu.Lock()
}

// Clear the read-side hint without discarding waiters that registered
// before acquiring the same mutex.
func (seg *segment) resetSpinMode() {
	for state := seg.spinState.Load(); state&spinModeMask != spinOff; state = seg.spinState.Load() {
		if seg.spinState.CompareAndSwap(state, state&^spinModeMask) {
			return
		}
	}
}

func (seg *segment) recordHit() {
	count := seg.hitCount.Add(1)
	if runtime.GOARCH == "arm64" && count&(spinProbeInterval-1) == 0 {
		seg.scheduleSpinProbe(count)
	}
}

func (seg *segment) get(key, buf []byte, hashVal uint64, peek bool) (value []byte, expireAt uint32, err error) {
	valuePos, valLen, expiry, err := seg.locate(key, hashVal, peek)
	if err != nil {
		return
	}
	expireAt = expiry
	if cap(buf) >= int(valLen) {
		value = buf[:valLen]
	} else {
		value = make([]byte, valLen)
	}
	seg.rb.readFullAt(value, valuePos)
	if !peek {
		seg.recordHit()
	}
	return
}

// view provides zero-copy access to the element's value, without copying to
// an intermediate buffer.
func (seg *segment) view(key []byte, fn func([]byte) error, hashVal uint64, peek bool) (err error) {
	valuePos, valLen, _, err := seg.locate(key, hashVal, peek)
	if err != nil {
		return err
	}
	val, err := seg.rb.Slice(valuePos, int64(valLen))
	if err != nil {
		return err
	}
	err = fn(val)
	if !peek {
		seg.recordHit()
	}
	return
}

// locate reads the resident header fields needed by Get and GetFn. The
// caller holds the segment mutex, so the matched entry remains resident.
func (seg *segment) locate(key []byte, hashVal uint64, peek bool) (valuePos int64, valLen, expiry uint32, err error) {
	slotId := seg.slotID(hashVal)
	hash16 := uint16(hashVal >> 16)
	slot := seg.getSlot(slotId)
	idx, match := seg.lookup(slot, hash16, key)
	if !match {
		if !peek {
			addLockedCounter(&seg.missCount, 1)
		}
		return 0, 0, 0, ErrNotFound
	}
	ptr := &slot[idx]
	headerIndex := seg.rb.getDataOff(ptr.offset)
	// Use the native-endian header bytes in place when the read prefix is
	// contiguous; only a prefix that wraps needs a temporary buffer.
	var split [entryReadHeaderSize]byte
	var header []byte
	if len(seg.rb.data)-headerIndex >= entryReadHeaderSize {
		header = seg.rb.data[headerIndex : headerIndex+entryReadHeaderSize]
	} else {
		seg.rb.readFullAt(split[:], ptr.offset)
		header = split[:]
	}
	expiry = binary.NativeEndian.Uint32(header[entryExpireAtOffset:])
	valLen = binary.NativeEndian.Uint32(header[entryValLenOffset:])
	// lookup has matched both the key and its length.
	valuePos = ptr.offset + ENTRY_HDR_SIZE + int64(len(key))

	if !peek {
		now := seg.timer.Now()
		if isExpired(expiry, now) {
			seg.delEntryPtr(slotId, slot, idx)
			addLockedCounter(&seg.totalExpired, 1)
			addLockedCounter(&seg.missCount, 1)
			return 0, 0, 0, ErrNotFound
		}
		accessTime := binary.NativeEndian.Uint32(header[:4])
		if now != accessTime {
			addLockedCounter(&seg.totalTime, int64(now)-int64(accessTime))
			if len(seg.rb.data)-headerIndex >= 4 {
				binary.NativeEndian.PutUint32(seg.rb.data[headerIndex:headerIndex+4], now)
			} else {
				var access [4]byte
				binary.NativeEndian.PutUint32(access[:], now)
				_, _ = seg.rb.WriteAt(access[:], ptr.offset)
			}
		}
	}
	return valuePos, valLen, expiry, nil
}

func (seg *segment) del(key []byte, hashVal uint64) (affected bool) {
	slotId := seg.slotID(hashVal)
	hash16 := uint16(hashVal >> 16)
	slot := seg.getSlot(slotId)
	idx, match := seg.lookup(slot, hash16, key)
	if !match {
		return false
	}
	seg.delEntryPtr(slotId, slot, idx)
	return true
}

func (seg *segment) ttl(key []byte, hashVal uint64) (timeLeft uint32, err error) {
	slotId := seg.slotID(hashVal)
	hash16 := uint16(hashVal >> 16)
	slot := seg.getSlot(slotId)
	idx, match := seg.lookup(slot, hash16, key)
	if !match {
		err = ErrNotFound
		return
	}
	ptr := &slot[idx]

	var hdrBuf [ENTRY_HDR_SIZE]byte
	seg.rb.ReadAt(hdrBuf[:], ptr.offset)
	hdr := (*entryHdr)(unsafe.Pointer(&hdrBuf[0]))

	if hdr.expireAt == 0 {
		return
	} else {
		now := seg.timer.Now()
		if !isExpired(hdr.expireAt, now) {
			timeLeft = hdr.expireAt - now
			return
		}
	}
	err = ErrNotFound
	return
}

func (seg *segment) expand() {
	newSlotData := make([]entryPtr, 2*len(seg.slotsData))
	for i := 0; i <= int(seg.slotMask); i++ {
		n := seg.slotLens[i]
		if n == 0 {
			continue
		}
		off := int32(i) * seg.slotCap
		copy(newSlotData[off*2:], seg.slotsData[off:off+n])
	}
	seg.slotCap *= 2
	seg.slotsData = newSlotData
}

func (seg *segment) updateEntryPtr(slotId uint8, hash16 uint16, oldOff, newOff int64) {
	slot := seg.getSlot(slotId)
	idx, match := seg.lookupByOff(slot, hash16, oldOff)
	if !match {
		return
	}
	ptr := &slot[idx]
	ptr.offset = newOff
}

func (seg *segment) insertEntryPtr(slotId uint8, hash16 uint16, offset int64, idx int, keyLen uint16) {
	if seg.slotLens[slotId] == seg.slotCap {
		seg.expand()
	}
	seg.slotLens[slotId]++
	addLockedCounter(&seg.entryCount, 1)
	slot := seg.getSlot(slotId)
	copy(slot[idx+1:], slot[idx:])
	slot[idx].offset = offset
	slot[idx].hash16 = hash16
	slot[idx].keyLen = keyLen
}

// An evicted entry is reclaimed immediately, so only its index needs updating.
func (seg *segment) unlinkEntryPtrByOffset(slotId uint8, hash16 uint16, offset int64) {
	slot := seg.getSlot(slotId)
	idx, match := seg.lookupByOff(slot, hash16, offset)
	if !match {
		return
	}
	seg.unlinkEntryPtr(slotId, slot, idx)
}

func (seg *segment) delEntryPtr(slotId uint8, slot []entryPtr, idx int) {
	offset := slot[idx].offset
	var entryHdrBuf [ENTRY_HDR_SIZE]byte
	seg.rb.ReadAt(entryHdrBuf[:], offset)
	entryHdr := (*entryHdr)(unsafe.Pointer(&entryHdrBuf[0]))
	entryHdr.deleted = true
	seg.rb.WriteAt(entryHdrBuf[:], offset)
	seg.unlinkEntryPtr(slotId, slot, idx)
}

func (seg *segment) unlinkEntryPtr(slotId uint8, slot []entryPtr, idx int) {
	copy(slot[idx:], slot[idx+1:])
	seg.slotLens[slotId]--
	addLockedCounter(&seg.entryCount, -1)
}

func entryPtrIdx(slot []entryPtr, hash16 uint16) (idx int) {
	// On ARM64, avoid binary search for short slots. Check the first
	// entry before scanning so ties still return the first matching hash.
	if runtime.GOARCH == "arm64" && len(slot) <= 12 {
		if len(slot) == 0 || slot[0].hash16 >= hash16 {
			return
		}
		idx = 1
		for idx < len(slot) && slot[idx].hash16 < hash16 {
			idx++
		}
		return
	}
	high := len(slot)
	for idx < high {
		mid := (idx + high) >> 1
		oldEntry := &slot[mid]
		if oldEntry.hash16 < hash16 {
			idx = mid + 1
		} else {
			high = mid
		}
	}
	return
}

func (seg *segment) lookup(slot []entryPtr, hash16 uint16, key []byte) (idx int, match bool) {
	idx = entryPtrIdx(slot, hash16)
	for idx < len(slot) {
		ptr := &slot[idx]
		if ptr.hash16 != hash16 {
			break
		}
		match = int(ptr.keyLen) == len(key) && seg.rb.EqualAt(key, ptr.offset+ENTRY_HDR_SIZE)
		if match {
			return
		}
		idx++
	}
	return
}

func (seg *segment) lookupByOff(slot []entryPtr, hash16 uint16, offset int64) (idx int, match bool) {
	idx = entryPtrIdx(slot, hash16)
	for idx < len(slot) {
		ptr := &slot[idx]
		if ptr.hash16 != hash16 {
			break
		}
		match = ptr.offset == offset
		if match {
			return
		}
		idx++
	}
	return
}

func (seg *segment) resetStatistics() {
	atomic.StoreInt64(&seg.totalEvacuate, 0)
	atomic.StoreInt64(&seg.totalExpired, 0)
	atomic.StoreInt64(&seg.overwrites, 0)
	seg.hitCount.Store(0)
	if runtime.GOARCH == "arm64" {
		seg.resetSpinMode()
	}
	atomic.StoreInt64(&seg.missCount, 0)
}

func (seg *segment) clear() {
	bufSize := len(seg.rb.data)
	seg.rb.Reset(0)
	seg.vacuumLen = int64(bufSize)
	slots := int(seg.slotMask) + 1
	if seg.slotCap > 1 {
		seg.slotCap = 1
		seg.slotsData = make([]entryPtr, slots)
	}
	clear(seg.slotLens[:slots])

	seg.hitCount.Store(0)
	if runtime.GOARCH == "arm64" {
		seg.resetSpinMode()
	}
	atomic.StoreInt64(&seg.missCount, 0)
	atomic.StoreInt64(&seg.entryCount, 0)
	atomic.StoreInt64(&seg.totalCount, 0)
	atomic.StoreInt64(&seg.totalTime, 0)
	atomic.StoreInt64(&seg.totalEvacuate, 0)
	atomic.StoreInt64(&seg.totalExpired, 0)
	atomic.StoreInt64(&seg.overwrites, 0)
}

func (seg *segment) getSlot(slotId uint8) []entryPtr {
	slotOff := int32(slotId) * seg.slotCap
	return seg.slotsData[slotOff : slotOff+seg.slotLens[slotId] : slotOff+seg.slotCap]
}

// isExpired checks if a key is expired.
func isExpired(keyExpireAt, now uint32) bool {
	return keyExpireAt != 0 && keyExpireAt <= now
}
