package delta

import (
	"bytes"
	"os"
	"syscall"
	"testing"
)

func guardedExact(t *testing.T, src []byte) []byte {
	t.Helper()
	pageSize := os.Getpagesize()
	size := (len(src) + pageSize - 1) / pageSize * pageSize
	mapping, err := syscall.Mmap(-1, 0, size+pageSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Munmap(mapping); err != nil {
			t.Error(err)
		}
	})
	if err := syscall.Mprotect(mapping[size:], syscall.PROT_NONE); err != nil {
		t.Fatal(err)
	}
	buf := mapping[size-len(src) : size : size]
	copy(buf, src)
	return buf
}

func TestDecodeByteArrayOverflowGuarded(t *testing.T) {
	e := new(ByteArrayEncoding)
	prefix := make([]int32, 8)
	suffix := make([]int32, 8)
	for i := range suffix {
		suffix[i] = 1 << 28
	}
	// Payload is longer than the AVX2 padding and shorter than the claimed
	// suffix total. A validator that accepts the wrapped total reads past src.
	page := deltaByteArrayPage(prefix, suffix, bytes.Repeat([]byte{0x11}, 65))
	src := guardedExact(t, page)
	if _, _, err := e.DecodeByteArray(nil, src, nil); err == nil {
		t.Fatal("DecodeByteArray returned nil error")
	}
	if _, err := e.DecodeFixedLenByteArray(nil, src, 1); err == nil {
		t.Fatal("DecodeFixedLenByteArray returned nil error")
	}
}

func TestEncodeByteArrayGuardedBuffers(t *testing.T) {
	guarded := func(n int) []byte {
		t.Helper()
		pageSize := os.Getpagesize()
		size := (n + pageSize - 1) / pageSize * pageSize
		mapping, err := syscall.Mmap(-1, 0, size+pageSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := syscall.Munmap(mapping); err != nil {
				t.Error(err)
			}
		})
		if err := syscall.Mprotect(mapping[size:], syscall.PROT_NONE); err != nil {
			t.Fatal(err)
		}
		return mapping[size-n : size : size]
	}
	e := new(ByteArrayEncoding)
	for residue := range 32 {
		src := guarded(4096 + residue)
		offsets := make([]uint32, len(src)+1)
		for i := range src {
			src[i] = byte(i)
			offsets[i] = uint32(i)
		}
		offsets[len(src)] = uint32(len(src))
		want, err := e.EncodeByteArray(nil, src, offsets)
		if err != nil {
			t.Fatal(err)
		}
		dst := guarded(len(want))
		got, err := e.EncodeByteArray(dst[:0], src, offsets)
		if err != nil {
			t.Fatal(err)
		}
		if &got[0] != &dst[0] {
			t.Fatal("exact-size destination was reallocated")
		}
		if !bytes.Equal(got, want) {
			t.Fatal("encoded bytes differ with guarded buffers")
		}
	}
}
