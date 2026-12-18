package freecache

import (
	"bytes"
	"testing"
)

func TestRingBufReadFullAt(t *testing.T) {
	const origin = 100
	stream := []byte("abcdefghij")
	rb := NewRingBuf(8, origin)
	rb.Write(stream[:6])
	rb.Write(stream[6:])
	for off := rb.Begin(); off <= rb.End(); off++ {
		for end := off; end <= rb.End(); end++ {
			got := make([]byte, end-off)
			rb.readFullAt(got, off)
			want := stream[off-origin : end-origin]
			if !bytes.Equal(got, want) {
				t.Fatalf("read [%d, %d) = %q, want %q", off, end, got, want)
			}
		}
	}
}

func TestRingBufWriteEntry(t *testing.T) {
	const size = 257
	var hdr [ENTRY_HDR_SIZE]byte
	for i := range hdr {
		hdr[i] = byte(i + 1)
	}
	key, value := []byte("somekey"), []byte("a longer value")
	fill := bytes.Repeat([]byte{0xff}, size)
	write := func(rb *RingBuf, p []byte) {
		t.Helper()
		if n, err := rb.Write(p); n != len(p) || err != nil {
			t.Fatalf("Write: got (%d, %v), want (%d, nil)", n, err, len(p))
		}
	}
	for _, tc := range []struct{ keyLen, valLen, padding int }{
		{0, 0, 1}, {len(key), 0, 8}, {0, len(value), 0},
		{len(key), len(value), 0}, {len(key), len(value), 13},
	} {
		for start := 0; start < 2*size; start++ {
			got, want := NewRingBuf(size, 100), NewRingBuf(size, 100)
			for _, rb := range []*RingBuf{&got, &want} {
				if start >= size {
					write(rb, fill)
				}
				write(rb, fill[:start%size])
			}
			write(&want, hdr[:])
			write(&want, key[:tc.keyLen])
			write(&want, value[:tc.valLen])
			want.Skip(int64(tc.padding))
			got.writeEntry(&hdr, key[:tc.keyLen], value[:tc.valLen], int64(tc.padding))
			if got.begin != want.begin || got.end != want.end || got.index != want.index || !bytes.Equal(got.data, want.data) {
				t.Fatalf("start %d, lengths %+v: got %v, want %v (data equal: %t)", start, tc, &got, &want, bytes.Equal(got.data, want.data))
			}
		}
	}
}

func TestRingBuf(t *testing.T) {
	rb := NewRingBuf(16, 0)
	for i := 0; i < 2; i++ {
		rb.Write([]byte("fghibbbbccccddde"))
		rb.Write([]byte("fghibbbbc"))
		rb.Resize(16)
		off := rb.Evacuate(9, 3)
		t.Log(string(rb.Dump()))
		if off != rb.End()-3 {
			t.Log(string(rb.Dump()), rb.End())
			t.Fatalf("off got %v", off)
		}
		off = rb.Evacuate(15, 5)
		t.Log(string(rb.Dump()))
		if off != rb.End()-5 {
			t.Fatalf("off got %v", off)
		}
		rb.Resize(64)
		rb.Resize(32)
		data := make([]byte, 5)
		rb.ReadAt(data, off)
		if string(data) != "efghi" {
			t.Fatalf("read at should be efghi, got %v", string(data))
		}

		off = rb.Evacuate(0, 10)
		if off != -1 {
			t.Fatal("evacutate out of range offset should return error")
		}

		/* -- After reset the buffer should behave exactly the same as a new one.
		 *    Hence, run the test once more again with reset buffer. */
		rb.Reset(0)
	}
}

func TestRingBufEqualAtEightBytes(t *testing.T) {
	const size = 16
	key := []byte{0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0}
	for start := 0; start < size; start++ {
		rb := NewRingBuf(size, 100)
		if _, err := rb.Write(make([]byte, start)); err != nil {
			t.Fatal(err)
		}
		off := rb.End()
		if _, err := rb.Write(key); err != nil {
			t.Fatal(err)
		}
		if !rb.EqualAt(key, off) {
			t.Fatalf("start %d: equal key did not match", start)
		}
		different := append([]byte(nil), key...)
		for i := range different {
			different[i] ^= 0xff
			if rb.EqualAt(different, off) {
				t.Fatalf("start %d: different byte %d matched", start, i)
			}
			different[i] ^= 0xff
		}
		if rb.EqualAt(key, rb.Begin()-1) || rb.EqualAt(key, rb.End()-7) {
			t.Fatalf("start %d: out-of-range key matched", start)
		}
	}
}
