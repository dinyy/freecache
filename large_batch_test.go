package freecache

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"testing"
)

func TestMultiGetPublishesEachHit(t *testing.T) {
	var cache *Cache
	var expected int64
	active := false
	timer := &mockTimer{nowCallback: func() uint32 {
		// The next lookup must see the previous hit, even inside a batch.
		if active {
			if got := cache.HitCount(); got != expected {
				t.Fatalf("hit count = %d, want %d", got, expected)
			}
			expected++
		}
		return 100
	}}
	cache = NewCacheCustomTimer(8<<20, timer)
	keys := benchmarkSegmentKeys(2, 1)
	for i := range keys {
		if err := cache.Set(keys[i][:], []byte{byte(i)}, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, width := range []int{100, 4096} {
		cache.ResetStatistics()
		// Start the two segments at different counts.
		if _, err := cache.Get(keys[0][:]); err != nil {
			t.Fatal(err)
		}
		request := make([][]byte, width)
		for i := range request {
			request[i] = keys[i%2][:]
		}
		expected = 1
		active = true
		values, errs := cache.MultiGet(request)
		active = false
		for i, value := range values {
			if errs[i] != nil || len(value) != 1 || value[0] != byte(i%2) {
				t.Fatalf("width %d, invalid result at %d", width, i)
			}
		}
		if got := cache.HitCount(); got != int64(width)+1 || got != expected {
			t.Fatalf("width %d, hit count = %d, timer expects %d", width, got, expected)
		}
	}
}

func TestMultiGetValueRuns(t *testing.T) {
	// Keep all keys in one segment so misses and changes in value size
	// interrupt runs in exactly the order below.
	cache := NewCache(8 << 20)
	keys := benchmarkSegmentKeys(6, 0)
	values := [][]byte{
		bytes.Repeat([]byte{1}, 64),
		bytes.Repeat([]byte{2}, 64),
		bytes.Repeat([]byte{3}, 79),
		bytes.Repeat([]byte{4}, 513),
		nil,
	}
	for i, value := range values {
		if err := cache.Set(keys[i][:], value, 0); err != nil {
			t.Fatal(err)
		}
	}
	order := []int{0, 1, 0, 1, 5, 4, 2, 2, 2, 2, 3, 0, 1, 0, 1, 0, 1}
	request := make([][]byte, len(order))
	for i, id := range order {
		request[i] = keys[id][:]
	}
	got, errs := cache.MultiGet(request)
	for i, id := range order {
		if id == len(values) {
			if errs[i] != ErrNotFound || got[i] != nil {
				t.Fatalf("result %d: expected a miss", i)
			}
			continue
		}
		v := got[i]
		if errs[i] != nil || !bytes.Equal(v, values[id]) || cap(v) != len(v) || (len(v) == 0 && v != nil) {
			t.Fatalf("result %d: incorrect or overlapping value", i)
		}
		if len(v) > 0 {
			v[0]++
		}
		got[i] = append(v, 0xff)
	}
}

func TestLargeMultiGetValueOwnership(t *testing.T) {
	cache := NewCache(4 << 20)
	sizes := []int{0, 1, 7, 63, 64, 127, 128, 129, 255, 256, 257, 511, 512, 513, 1023, 1024, 1025}
	// Repeat every key, including a miss, across result buffers and batches.
	keys := smallCacheBenchmarkKeys(len(sizes) + 1)
	want := make([][]byte, len(sizes))
	for i, n := range sizes {
		want[i] = bytes.Repeat([]byte{byte(i + 1)}, n)
		if err := cache.Set(keys[i][:], want[i], 0); err != nil {
			t.Fatal(err)
		}
	}
	req := make([][]byte, 8193)
	for i := range req {
		req[i] = keys[i%len(keys)][:]
	}
	for _, width := range []int{4095, 4096, 8193} {
		values, errs := cache.MultiGet(req[:width])
		other, _ := cache.MultiGet(req[:width])
		for i, v := range values {
			j := i % len(keys)
			if j == len(sizes) {
				if errs[i] != ErrNotFound || v != nil {
					t.Fatalf("index %d: expected a miss", i)
				}
				continue
			}
			if errs[i] != nil || !bytes.Equal(v, want[j]) || cap(v) != len(v) || (sizes[j] == 0 && v != nil) {
				t.Fatalf("index %d: invalid value, len=%d cap=%d err=%v", i, len(v), cap(v), errs[i])
			}
			// Neither direct writes nor appending may affect another result.
			if len(v) > 0 {
				v[0] ^= 0xff
			}
			values[i] = append(v, 0xff)
		}
		for i, v := range other {
			if j := i % len(keys); j < len(sizes) && !bytes.Equal(v, want[j]) {
				t.Fatalf("index %d: writes escaped into another batch", i)
			}
		}
		for i, expected := range want {
			if value, err := cache.Get(keys[i][:]); err != nil || !bytes.Equal(value, expected) {
				t.Fatalf("key %d: writes escaped into the cache", i)
			}
		}
	}
}

func TestLargeMultiGetConsistency(t *testing.T) {
	t.Run("distributed", func(t *testing.T) {
		checkLargeMultiGetConsistency(t, 1<<17, 1<<14, 32<<20)
	})
	t.Run("dense", func(t *testing.T) {
		checkLargeMultiGetConsistency(t, 1<<20, 1<<15, 128<<20)
	})
}

func checkLargeMultiGetConsistency(t *testing.T, resident, width, cacheSize int) {
	t.Helper()
	// Include expired entries, misses, and duplicate keys that expire mid-batch.
	keys := smallCacheBenchmarkKeys(resident + width/11 + 1)

	var callsA, callsB uint32
	active := false
	timerA := &mockTimer{nowCallback: func() uint32 {
		if !active {
			return 100
		}
		callsA++
		return 100 + callsA/77
	}}
	timerB := &mockTimer{nowCallback: func() uint32 {
		if !active {
			return 100
		}
		callsB++
		return 100 + callsB/77
	}}
	a := NewCacheCustomTimer(cacheSize, timerA)
	b := NewCacheCustomTimer(cacheSize, timerB)
	for i := 0; i < resident; i++ {
		var value [64]byte
		binary.LittleEndian.PutUint64(value[:], uint64(i))
		ttl := 0
		if i%4 == 0 {
			ttl = i%11 + 1
		}
		if err := a.Set(keys[i][:], value[:], ttl); err != nil {
			t.Fatal(err)
		}
		if err := b.Set(keys[i][:], value[:], ttl); err != nil {
			t.Fatal(err)
		}
	}
	if a.EntryCount() != int64(resident) || b.EntryCount() != int64(resident) {
		t.Fatal("working set was not fully resident")
	}

	order := rand.New(rand.NewSource(903)).Perm(resident)
	req := make([][]byte, width)
	var grouped [segmentCount][]int
	for i := range req {
		switch {
		case i%11 == 0:
			req[i] = keys[resident+i/11][:]
		case i%13 == 0 && i%128 != 0:
			req[i] = req[i-1]
		default:
			req[i] = keys[order[i]][:]
		}
		segID := hashFunc(req[i]) & segmentAndOpVal
		grouped[segID] = append(grouped[segID], i)
	}

	active = true
	values, errs := a.MultiGet(req)
	if len(values) != len(req) || len(errs) != len(req) {
		t.Fatal("wrong result lengths")
	}

	// MultiGet preserves the order inside each segment, including timer calls.
	// Repeat that order with single-key Get and compare every result and counter.
	for _, group := range grouped {
		for _, i := range group {
			want, err := b.Get(req[i])
			if errs[i] != err || !bytes.Equal(values[i], want) {
				t.Fatalf("result %d: got (%x, %v), want (%x, %v)", i, values[i], errs[i], want, err)
			}
		}
	}
	if callsA != callsB || a.HitCount() != b.HitCount() || a.MissCount() != b.MissCount() ||
		a.EntryCount() != b.EntryCount() || a.ExpiredCount() != b.ExpiredCount() ||
		a.AverageAccessTime() != b.AverageAccessTime() {
		t.Fatalf("statistics or timer calls differ: %d %d", callsA, callsB)
	}
}
