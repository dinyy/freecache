package freecache

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
)

func BenchmarkPrefetchDenseBatch(b *testing.B) {
	cases := []struct {
		n, width, valSize int
	}{
		{1 << 18, 1 << 15, 256},
		{1 << 20, 1 << 15, 64},
		{1 << 20, 1 << 16, 64},
	}
	for _, c := range cases {
		b.Run(fmt.Sprintf("entries=%d/keys=%d", c.n, c.width), func(b *testing.B) {
			cache := NewCache(c.n * (c.valSize + 48) * 2)
			keys := smallCacheBenchmarkKeys(c.n)
			var payload [256]byte
			for i := range keys {
				binary.LittleEndian.PutUint64(payload[:], uint64(i))
				if err := cache.Set(keys[i][:], payload[:c.valSize], 0); err != nil {
					b.Fatal(err)
				}
			}
			if cache.EntryCount() != int64(c.n) || cache.EvacuateCount() != 0 {
				b.Fatal("dense batch working set not resident")
			}
			var requests [8][][]byte
			rng := rand.New(rand.NewSource(839))
			for i := range requests {
				requests[i] = make([][]byte, c.width)
				for j := range requests[i] {
					requests[i][j] = keys[rng.Intn(c.n)][:]
				}
			}
			var ids atomic.Uint32
			b.SetBytes(int64(c.width * c.valSize))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := int(ids.Add(1))
				for pb.Next() {
					req := requests[i&7]
					vals, errs := cache.MultiGet(req)
					for _, j := range []int{0, c.width / 2, c.width - 1} {
						if len(vals) != c.width || len(errs) != c.width || errs[j] != nil || len(vals[j]) != c.valSize ||
							binary.LittleEndian.Uint64(vals[j]) != binary.LittleEndian.Uint64(req[j]) {
							b.Error("wrong result")
							return
						}
					}
					i++
				}
			})
			b.StopTimer()
			if cache.HitCount() != int64(b.N)*int64(c.width) || cache.MissCount() != 0 {
				b.Fatal("wrong cached operation count")
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(c.width)), "ns/key")
		})
	}
}
