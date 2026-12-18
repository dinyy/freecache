package freecache

// Each batch owns its output blocks. Keep tiny results separate so retaining
// one value of up to 128 bytes keeps at most 4 KiB of value storage live.
type batchValueBuffers struct {
	small, medium []byte
}

func (b *batchValueBuffers) alloc(n uint32) []byte {
	if n == 0 {
		return nil
	}
	if n > 1024 {
		return make([]byte, n)
	}
	block, size := &b.small, 4<<10
	if n > 128 {
		block, size = &b.medium, 16<<10
	}
	if len(*block) < int(n) {
		*block = make([]byte, size)
	}
	// An append must never overwrite a neighboring result.
	value := (*block)[:n:n]
	*block = (*block)[n:]
	return value
}

// The caller holds the segment lock through lookup and copying, just as in get.
func (seg *segment) readBatchValue(key []byte, hashVal uint32, buffers *batchValueBuffers) ([]byte, error) {
	pos, n, _, err := seg.locate(key, uint64(hashVal), false)
	if err != nil {
		return nil, err
	}
	value := buffers.alloc(n)
	seg.rb.readFullAt(value, pos)
	seg.recordHit()
	return value, nil
}
