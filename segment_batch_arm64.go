package freecache

// Ordinary batches can be sparse. Wait for consecutive hits of the same
// size before reserving storage for more than one result.
type batchBuffer struct {
	tail []byte
	size uint32
	run  int
}

func (b *batchBuffer) read(seg *segment, key []byte, hash uint64, remaining int) ([]byte, error) {
	pos, n, _, err := seg.locate(key, hash, false)
	if err != nil {
		b.run = 0
		return nil, err
	}
	value := b.alloc(n, remaining)
	seg.rb.readFullAt(value, pos)
	seg.recordBatchHit()
	return value, nil
}

func (b *batchBuffer) alloc(n uint32, remaining int) []byte {
	if n != b.size {
		b.size = n
		b.run = 0
	}
	b.run++
	if n == 0 {
		return nil
	}
	if int(n) > len(b.tail) {
		if b.run < 4 || n > 512 {
			return make([]byte, n)
		}
		// Grow only as far as the observed run, capped at 2 KiB per
		// allocation even when the batch contains thousands of keys.
		count := min(b.run, remaining, 2048/int(n))
		b.tail = make([]byte, count*int(n))
	}
	value := b.tail[:n:n]
	b.tail = b.tail[n:]
	return value
}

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
	seg.recordBatchHit()
	return value, nil
}

// The caller holds the segment lock, which serializes increments and
// resets. Publish every hit atomically so HitCount can run without the lock.
func (seg *segment) recordBatchHit() {
	count := seg.hitCount.Load() + 1
	seg.hitCount.Store(count)
	if count&(spinProbeInterval-1) == 0 {
		seg.scheduleSpinProbe(count)
	}
}
