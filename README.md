# FreeCache - A cache library for Go with zero GC overhead and high concurrent performance.

Long lived objects in memory introduce expensive GC overhead, With FreeCache, you can cache unlimited number of objects in memory 
without increased latency and degraded throughput. 

[![Build Status](https://github.com/coocood/freecache/workflows/Test/badge.svg)](https://github.com/coocood/freecache/actions/workflows/test.yml)
[![GoCover](http://github.com/coocood/freecache/wiki/coverage.svg)](https://raw.githack.com/wiki/coocood/freecache/coverage.html)
[![GoDoc](https://godoc.org/github.com/coocood/freecache?status.svg)](https://godoc.org/github.com/coocood/freecache)

## Features

* Store hundreds of millions of entries
* Zero GC overhead
* High concurrent thread-safe access
* Pure Go implementation
* Expiration support
* Nearly LRU algorithm
* Strictly limited memory usage
* Come with a toy server that supports a few basic Redis commands with pipeline
* Iterator support

## Performance

Here is the benchmark result compares to built-in map, `Set` performance is about 2x faster than built-in map, `Get` performance is about 1/2x slower than built-in map. Since it is single threaded benchmark, in multi-threaded environment, 
FreeCache should be many times faster than single lock protected built-in map.

    BenchmarkCacheSet        3000000               446 ns/op
    BenchmarkMapSet          2000000               861 ns/op
    BenchmarkCacheGet        3000000               517 ns/op
    BenchmarkMapGet         10000000               212 ns/op

### Tango on Kunpeng 950

For Linux/arm64 deployments built with Tango, use the opt-in build profile in `scripts/tango-kunpeng.sh`. The profile uses `GOARM64=v8.0` and `GOEXPERIMENT=memmoveopt`, with `-gcflags=github.com/coocood/freecache=-d=aarch64ldst=all`. It was evaluated with Tango Go 1.26.4 (revision `cbc29cb1f742d3e06638be64c58291dd876ce9e7`).

```sh
TANGO_GO=/path/to/tango/bin/go ./scripts/tango-kunpeng.sh build -o freecache-server ./server
```

Applications using Freecache can invoke the same script by its absolute path from their own Go module. The compiler and runtime settings are applied as part of the application build.

The fixed-workload benchmarks in `benchmarks/kunpeng` exercise the public single-read and batch-read APIs with per-worker operation counts. Pin each run to the same NUMA node and use matching CPU placement when comparing versions.

```sh
TANGO_GO=/path/to/tango/bin/go ./scripts/tango-kunpeng.sh test \
  -run '^$' -bench '^BenchmarkFixedResident' -cpu=24 -benchtime=2s ./benchmarks/kunpeng
```

## Example Usage

```go
// In bytes, where 1024 * 1024 represents a single Megabyte, and 100 * 1024*1024 represents 100 Megabytes.
cacheSize := 100 * 1024 * 1024
cache := freecache.NewCache(cacheSize)
debug.SetGCPercent(20)
key := []byte("abc")
val := []byte("def")
expire := 60 // expire in 60 seconds
cache.Set(key, val, expire)
got, err := cache.Get(key)
if err != nil {
    fmt.Println(err)
} else {
    fmt.Printf("%s\n", got)
}
affected := cache.Del(key)
fmt.Println("deleted key ", affected)
fmt.Println("entry count ", cache.EntryCount())
```

## Notice

* Memory is preallocated.
* If you allocate large amount of memory, you may need to set `debug.SetGCPercent()`
to a much lower percentage to get a normal GC frequency.
* If you set a key to be expired in X seconds, e.g. using `cache.Set(key, val, X)`, 
the effective cache duration will be within this range: `(X-1, X] seconds`.
This is because that sub-second time at the moment will be ignored when calculating the
the expiration: for example, if the current time is 8:15::01.800 (800 milliseconds passed
since 8:15::01), the actual duration will be `X-800ms`.

## How it is done

FreeCache avoids GC overhead by reducing the number of pointers.
No matter how many entries stored in it, there are only 512 pointers.
The data set is sharded into 256 segments by the hash value of the key.
Each segment has only two pointers, one is the ring buffer that stores keys and values, 
the other one is the index slice which used to lookup for an entry.
Each segment has its own lock, so it supports high concurrent access.

## TODO

* Support dump to file and load from file.
* Support resize cache size at runtime.

## License

The MIT License
