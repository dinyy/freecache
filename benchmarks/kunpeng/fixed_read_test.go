package kunpeng

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"testing"

	"github.com/coocood/freecache"
)

const residentValueSize = 256

func residentCache(b *testing.B, entries int) (*freecache.Cache, [][8]byte) {
	b.Helper()
	cache := freecache.NewCache(max(4<<20, entries*512))
	keys := make([][8]byte, entries)
	var value [residentValueSize]byte
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:], uint64(i))
		binary.LittleEndian.PutUint64(value[:], uint64(i))
		if err := cache.Set(keys[i][:], value[:], 0); err != nil {
			b.Fatal(err)
		}
	}
	if cache.EntryCount() != int64(entries) || cache.EvacuateCount() != 0 {
		b.Fatal("working set was not fully resident")
	}
	return cache, keys
}

// Give each worker a fixed share of the total work. In particular, the hot
// path does not ask testing.PB for another iteration after each cache read.
func BenchmarkFixedResidentRandomRead(b *testing.B) {
	for _, entries := range []int{256, 1 << 18} {
		b.Run(fmt.Sprintf("keys=%d", entries), func(b *testing.B) {
			cache, keys := residentCache(b, entries)
			workers := runtime.GOMAXPROCS(0)
			start := make(chan struct{})
			var ready, done sync.WaitGroup
			ready.Add(workers)
			done.Add(workers)
			for worker := 0; worker < workers; worker++ {
				go func(worker int) {
					defer done.Done()
					rng := rand.New(rand.NewSource(int64(777 + worker)))
					var buf [residentValueSize]byte
					count := b.N / workers
					if worker < b.N%workers {
						count++
					}
					ready.Done()
					<-start
					for i := 0; i < count; i++ {
						index := rng.Intn(entries)
						value, err := cache.GetWithBuf(keys[index][:], buf[:])
						if err != nil || len(value) != len(buf) ||
							binary.LittleEndian.Uint64(value) != uint64(index) {
							b.Errorf("key %d: incorrect value or error: %v", index, err)
							return
						}
					}
				}(worker)
			}
			ready.Wait()
			runtime.GC()
			b.SetBytes(residentValueSize)
			b.ReportAllocs()
			b.ResetTimer()
			close(start)
			done.Wait()
			b.StopTimer()
			if cache.HitCount() != int64(b.N) || cache.MissCount() != 0 {
				b.Fatal("incorrect hit or miss count")
			}
		})
	}
}

func BenchmarkFixedResidentMultiGet(b *testing.B) {
	const entries = 1 << 18
	const width = 1 << 14
	cache, keys := residentCache(b, entries)
	var requests [16][][]byte
	rng := rand.New(rand.NewSource(43))
	for i := range requests {
		requests[i] = make([][]byte, width)
		for j := range requests[i] {
			requests[i][j] = keys[rng.Intn(entries)][:]
		}
	}

	workers := runtime.GOMAXPROCS(0)
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer done.Done()
			ready.Done()
			<-start
			for i, j := worker, worker+1; i < b.N; i, j = i+workers, j+1 {
				request := requests[j&(len(requests)-1)]
				values, errs := cache.MultiGet(request)
				if len(values) != width || len(errs) != width {
					b.Error("incorrect batch length")
					return
				}
				for _, k := range []int{0, width / 2, width - 1} {
					if errs[k] != nil || len(values[k]) != residentValueSize ||
						binary.LittleEndian.Uint64(values[k]) != binary.LittleEndian.Uint64(request[k]) {
						b.Error("incorrect batch value")
						return
					}
				}
			}
		}(worker)
	}
	ready.Wait()
	runtime.GC()
	b.SetBytes(width * residentValueSize)
	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	done.Wait()
	b.StopTimer()
	hits := int64(b.N) * width
	if cache.HitCount() != hits || cache.MissCount() != 0 {
		b.Fatal("incorrect hit or miss count")
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(hits), "ns/key")
}
