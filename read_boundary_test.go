package freecache

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func TestReadAcrossAllRingBoundaries(t *testing.T) {
	ringSize := minBufSize / segmentCount
	for _, key := range [][]byte{nil, []byte("xyz"), []byte("key00008"), []byte("a-longer-resident-key-of-31-bytes")} {
		for _, value := range [][]byte{nil, bytes.Repeat([]byte{0x31, 0x8a, 0xfe, 0x00}, 17)} {
			for _, tail := range []int{0, 1, 2, 3, 4, 7, 8, 12, 15, 16, 23, 24, 25, 31, 32, 33, 40} {
				t.Run(fmt.Sprintf("key=%d/value=%d/tail=%d", len(key), len(value), tail), func(t *testing.T) {
					var now uint32 = 100
					cache := NewCacheCustomTimer(minBufSize, &mockTimer{nowCallback: func() uint32 { return now }})
					padding := make([]byte, ringSize/4-ENTRY_HDR_SIZE-len(key))
					for i := 0; i < 4; i++ {
						n := len(padding)
						if i == 3 {
							n -= tail
						}
						if err := cache.Set(key, padding[:n], 0); err != nil || !cache.Del(key) {
							t.Fatalf("advance ring: %v", err)
						}
					}
					if err := cache.Set(key, value, 60); err != nil {
						t.Fatal(err)
					}
					h := hashFunc(key)
					seg := &cache.segments[h&segmentAndOpVal]
					slot := seg.getSlot(seg.slotID(h))
					idx, match := seg.lookup(slot, uint16(h>>16), key)
					if !match {
						t.Fatal("entry pointer missing")
					}
					off := slot[idx].offset
					wantIndex := (ringSize - tail) % ringSize
					if pos := seg.rb.getDataOff(off); pos != wantIndex {
						t.Fatalf("entry position %d, want %d", pos, wantIndex)
					}
					assertAccessTime := func(want uint32) {
						t.Helper()
						var hdr [ENTRY_HDR_SIZE]byte
						if _, err := seg.rb.ReadAt(hdr[:], off); err != nil {
							t.Fatal(err)
						}
						if got := binary.NativeEndian.Uint32(hdr[:4]); got != want {
							t.Fatalf("accessTime=%d, want %d", got, want)
						}
					}
					now = 101
					got, expiry, err := cache.GetWithExpirationAndBuf(key, make([]byte, len(value)))
					if err != nil || expiry != 160 || !bytes.Equal(got, value) {
						t.Fatalf("get: expiry=%d, err=%v, value=%x", expiry, err, got)
					}
					assertAccessTime(now)
					now = 102
					if err := cache.GetFn(key, func(got []byte) error {
						if !bytes.Equal(got, value) || cap(got) != len(got) {
							t.Errorf("view: value/cap mismatch")
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					assertAccessTime(now)
					now = 160
					got, expiry, err = cache.PeekWithExpiration(key)
					if err != nil || expiry != 160 || !bytes.Equal(got, value) {
						t.Fatalf("peek expired: expiry=%d err=%v", expiry, err)
					}
					assertAccessTime(102)
					if got, expiry, err = cache.GetWithExpiration(key); err != ErrNotFound || expiry != 0 || got != nil {
						t.Fatalf("expired get: value=%x expiry=%d err=%v", got, expiry, err)
					}
				})
			}
		}
	}
}
