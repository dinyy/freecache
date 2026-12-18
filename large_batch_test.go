package freecache

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"testing"
)

func TestLargeMultiGetConsistency(t *testing.T) {
	// A large, distributed resident set exercises the prefetch path on ARM64.
	// Include expired entries, misses, and duplicate keys that expire mid-batch.
	const resident = 1 << 17
	const width = 1 << 14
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
	a := NewCacheCustomTimer(32<<20, timerA)
	b := NewCacheCustomTimer(32<<20, timerB)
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
	if a.EntryCount() != resident || b.EntryCount() != resident {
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
