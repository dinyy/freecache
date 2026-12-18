//go:build !arm64

package freecache

const batchPrefetch = false

func (cache *Cache) getLargeBatch(keys [][]byte) ([][]byte, []error) {
	return cache.getBatch(keys)
}
