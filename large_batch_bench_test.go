package freecache

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
)

func BenchmarkLargeMultiGet(b *testing.B) {
	const large = 1 << 18
	cases := []struct {
		pattern                             string
		width, entries, poolSize, valueSize int
	}{
		{"uniform", 128, large, large, 256},
		{"uniform", 1024, large, large, 256},
		{"uniform", 4096, large, large, 256},
		{"uniform", 16384, large, large, 256},
		{"skew", 256, large, large, 256},
		{"skew", 1024, large, large, 256},
		{"skew", 4096, large, large, 256},
		{"hot1024", 4096, large, 1024, 256},
		{"hot1024", 16384, large, 1024, 256},
		{"hot8192", 16384, large, 8192, 256},
		{"smallresident", 16384, 4096, 4096, 256},
		{"halfshards", 16384, large, large, 256},
		{"ordered", 16384, large, large, 256},
		{"halfmiss", 16384, large, large, 256},
		{"uniform64", 8192, large, large, 64},
	}
	for _, tc := range cases {
		b.Run(fmt.Sprintf("%s/keys=%d", tc.pattern, tc.width), func(b *testing.B) {
			cacheSize := 128 << 20
			if tc.entries < large {
				cacheSize = 4 << 20
			}
			cache := NewCache(cacheSize)
			keyCount := tc.entries
			if tc.pattern == "halfmiss" {
				keyCount *= 2
			}
			keys := smallCacheBenchmarkKeys(keyCount)
			var payload [256]byte
			var pool [][]byte
			for i := 0; i < tc.entries; i++ {
				binary.LittleEndian.PutUint64(payload[:], uint64(i))
				if err := cache.Set(keys[i][:], payload[:tc.valueSize], 0); err != nil {
					b.Fatal(err)
				}
				hash := hashFunc(keys[i][:])
				if i >= tc.poolSize || (tc.pattern == "skew" && hash&15 != 0) ||
					(tc.pattern == "halfshards" && hash&1 != 0) {
					continue
				}
				pool = append(pool, keys[i][:])
			}
			if cache.EntryCount() != int64(tc.entries) || cache.EvacuateCount() != 0 {
				b.Fatal("working set was not fully resident")
			}

			const batches = 16
			var requests [batches][][]byte
			seed := int64(67)
			if tc.pattern == "uniform" || tc.pattern == "skew" {
				seed = 43
			}
			rng := rand.New(rand.NewSource(seed))
			for i := range requests {
				requests[i] = make([][]byte, tc.width)
				for j := range requests[i] {
					switch {
					case tc.pattern == "ordered":
						requests[i][j] = pool[(i*tc.width+j)%len(pool)]
					case tc.pattern == "halfmiss" && j&1 != 0:
						requests[i][j] = keys[tc.entries+rng.Intn(tc.entries)][:]
					default:
						requests[i][j] = pool[rng.Intn(len(pool))]
					}
				}
			}

			var ids atomic.Uint32
			payloadBytes := int64(tc.width * tc.valueSize)
			if tc.pattern == "halfmiss" {
				payloadBytes /= 2
			}
			b.SetBytes(payloadBytes)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := int(ids.Add(1))
				for pb.Next() {
					req := requests[i&(batches-1)]
					values, errs := cache.MultiGet(req)
					if len(values) != tc.width || len(errs) != tc.width {
						b.Error("wrong batch length")
						return
					}
					for _, j := range []int{0, tc.width / 2, tc.width - 1} {
						if tc.pattern == "halfmiss" && j&1 != 0 {
							if errs[j] != ErrNotFound || values[j] != nil {
								b.Error("expected miss")
								return
							}
						} else if errs[j] != nil || len(values[j]) != tc.valueSize ||
							binary.LittleEndian.Uint64(values[j]) != binary.LittleEndian.Uint64(req[j]) {
							b.Error("invalid value")
							return
						}
					}
					i++
				}
			})
			b.StopTimer()
			hits := int64(b.N) * int64(tc.width)
			var misses int64
			if tc.pattern == "halfmiss" {
				misses = hits / 2
				hits -= misses
			}
			if cache.HitCount() != hits || cache.MissCount() != misses {
				b.Fatal("incorrect hit/miss count")
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(tc.width)), "ns/key")
		})
	}
}
