package freecache

import (
	"bytes"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Sample writer latency while the remaining workers continuously read keys
// that map to the same shard. Each goroutine uses its own key and buffer.
func BenchmarkSameSegmentWriterLatency(b *testing.B) {
	n := runtime.GOMAXPROCS(0)
	if n < 2 || n > segmentCount {
		b.Skip("requires 2 to 256 workers")
	}
	cache := NewCache(8 << 20)
	keys := benchmarkSegmentKeys(n, 0)
	var value [benchValueSize]byte
	for i := range keys {
		if err := cache.Set(keys[i][:], value[:], 0); err != nil {
			b.Fatal(err)
		}
	}
	var stop atomic.Bool
	var reads atomic.Uint64
	var ready, done sync.WaitGroup
	ready.Add(n - 1)
	done.Add(n - 1)
	start := make(chan struct{})
	for i := 1; i < n; i++ {
		go func(i int) {
			defer done.Done()
			var buf [benchValueSize]byte
			var count uint64
			ready.Done()
			<-start
			for !stop.Load() {
				for j := 0; j < 32; j++ {
					got, err := cache.GetWithBuf(keys[i][:], buf[:])
					if err != nil || !bytes.Equal(got, value[:]) {
						b.Error("incorrect reader value", err)
						return
					}
					count++
				}
			}
			reads.Add(count)
		}(i)
	}
	ready.Wait()
	const period = 16
	samples := make([]int64, (b.N-1)/period+1)
	b.ReportAllocs()
	b.ResetTimer()
	begin := time.Now()
	close(start)
	for i := 0; i < b.N; i++ {
		if i%period == 0 {
			before := time.Now()
			if err := cache.Set(keys[0][:], value[:], 0); err != nil {
				b.Error(err)
			}
			samples[i/period] = time.Since(before).Nanoseconds()
		} else {
			if err := cache.Set(keys[0][:], value[:], 0); err != nil {
				b.Error(err)
			}
		}
	}
	elapsed := time.Since(begin)
	stop.Store(true)
	b.StopTimer()
	done.Wait()
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	b.ReportMetric(float64(samples[(len(samples)-1)*50/100]), "writer-p50-ns")
	b.ReportMetric(float64(samples[(len(samples)-1)*95/100]), "writer-p95-ns")
	b.ReportMetric(float64(samples[(len(samples)-1)*99/100]), "writer-p99-ns")
	b.ReportMetric(float64(reads.Load())/elapsed.Seconds(), "reader-ops/s")
	if cache.OverwriteCount() != int64(b.N) || cache.HitCount() != int64(reads.Load()) || cache.MissCount() != 0 {
		b.Fatal("incorrect reader/writer operation counts")
	}
}
