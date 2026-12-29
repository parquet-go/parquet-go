package snappy

import (
	"encoding/binary"
	"runtime"
	"testing"
)

func TestDecodeLimitRejectsForgedDecodedLenBeforeAlloc(t *testing.T) {
	src := binary.AppendUvarint(nil, 1<<30)
	src = append(src, 0x00)

	codec := new(Codec)
	var err error
	alloc := allocatedBytes(func() {
		_, err = codec.decodeLimit(nil, src, 128)
	})
	if err == nil {
		t.Fatal("expected forged snappy length to be rejected")
	}
	if alloc > 64<<10 {
		t.Fatalf("forged snappy header allocated %d bytes", alloc)
	}
}

func allocatedBytes(fn func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	if after.TotalAlloc < before.TotalAlloc {
		return 0
	}
	return after.TotalAlloc - before.TotalAlloc
}
