package freecache

import (
	"encoding/binary"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

// Fixed keys chosen for different shard indices exercise independent table
// addresses and slot patterns while each worker contends on one shard.
func BenchmarkSameSegmentKeysets(b *testing.B) {
	for _, shard := range []uint64{0, 85, 170, 255} {
		b.Run(fmt.Sprintf("shard=%d", shard), func(b *testing.B) {
			workers := runtime.GOMAXPROCS(0)
			if workers > segmentCount {
				b.Skip("too many workers")
			}
			keys := make([][8]byte, workers)
			id := (uint64(1) << 32) + shard*4096
			cache := NewCache(8 << 20)
			var value [benchValueSize]byte
			for i := range keys {
				for {
					binary.LittleEndian.PutUint64(keys[i][:], id)
					id++
					if hashFunc(keys[i][:])&segmentAndOpVal == shard {
						break
					}
				}
				value[0] = byte(i)
				if err := cache.Set(keys[i][:], value[:], 0); err != nil {
					b.Fatal(err)
				}
			}
			var ids atomic.Uint32
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := int(ids.Add(1)) - 1
				var buf [benchValueSize]byte
				for pb.Next() {
					got, err := cache.GetWithBuf(keys[i][:], buf[:])
					if err != nil || len(got) != len(buf) || got[0] != byte(i) {
						b.Error("incorrect result", err)
						return
					}
				}
			})
			b.StopTimer()
			if cache.HitCount() != int64(b.N) || cache.MissCount() != 0 {
				b.Fatal("incorrect hit count")
			}
		})
	}
}
