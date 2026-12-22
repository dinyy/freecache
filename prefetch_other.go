//go:build !arm64

package freecache

import "sync"

const batchPrefetch = false

func prefetchLock(mu *sync.Mutex) {}

func prefetchReadLock(mu *sync.Mutex) {}

type batchBuffer struct{}

func (*batchBuffer) read(seg *segment, key []byte, hash uint64, remaining int) ([]byte, error) {
	value, _, err := seg.get(key, nil, hash, false)
	return value, err
}

func (cache *Cache) getLargeBatch(keys [][]byte) ([][]byte, []error) {
	return cache.getBatch(keys)
}
