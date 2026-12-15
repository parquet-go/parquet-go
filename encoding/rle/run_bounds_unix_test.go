//go:build unix

package rle

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"runtime/debug"
	"testing"

	"golang.org/x/sys/unix"
)

func mapGuardedPage(t *testing.T) (page []byte, leadingGuard, trailingGuard []byte) {
	t.Helper()
	pageSize := os.Getpagesize()
	mapping, err := unix.Mmap(-1, 0, 3*pageSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unix.Munmap(mapping); err != nil {
			t.Error(err)
		}
	})
	if err := unix.Mprotect(mapping[:pageSize], unix.PROT_NONE); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mprotect(mapping[2*pageSize:], unix.PROT_NONE); err != nil {
		t.Fatal(err)
	}
	return mapping[pageSize : 2*pageSize : 2*pageSize], mapping[:pageSize:pageSize], mapping[2*pageSize : 3*pageSize : 3*pageSize]
}

func makeBitPackedLevels(bitWidth, groups int) (encoded, want []byte) {
	n := groups * 8
	want = make([]byte, n)
	if bitWidth == 0 {
		return packHead(uint64(groups)), want
	}
	mask := byte((1 << bitWidth) - 1)
	for i := range want {
		want[i] = byte((uint32(i+1)*2654435761+uint32(bitWidth)*0x9e3779b9)>>24) & mask
	}
	packed := make([]byte, groups*bitWidth)
	for g := range groups {
		var word uint64
		for lane := range 8 {
			word |= uint64(want[g*8+lane]) << (lane * bitWidth)
		}
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], word)
		copy(packed[g*bitWidth:(g+1)*bitWidth], tmp[:bitWidth])
	}
	encoded = append(packHead(uint64(groups)), packed...)
	return encoded, want
}

func callNoFault(fn func()) (fault any) {
	prev := debug.SetPanicOnFault(true)
	defer debug.SetPanicOnFault(prev)
	defer func() {
		if r := recover(); r != nil {
			fault = r
		}
	}()
	fn()
	return nil
}

func TestDecodeLevelsBitpackGuardPage(t *testing.T) {
	page, _, trailingGuard := mapGuardedPage(t)
	dstPage, _, _ := mapGuardedPage(t)
	pageSize := len(page)

	// Minimal 2-byte replay at bitWidth=1: [0,1,0,1,0,1,0,1].
	{
		replay := []byte{0x03, 0xAA}
		want := []byte{0, 1, 0, 1, 0, 1, 0, 1}
		src := page[pageSize-len(replay) : pageSize : pageSize]
		copy(src, replay)
		dst := dstPage[pageSize-len(want) : pageSize : pageSize]
		for i := range dst {
			dst[i] = 0xAA
		}
		var got []byte
		var err error
		if fault := callNoFault(func() {
			got, err = (&Encoding{BitWidth: 1}).DecodeLevels(dst[:0], src)
		}); fault != nil {
			t.Errorf("2-byte replay faulted: %v", fault)
		} else if err != nil {
			t.Errorf("2-byte replay error: %v", err)
		} else if !bytes.Equal(got, want) {
			t.Errorf("2-byte replay got %x, want %x", got, want)
		}
	}

	// Trailing guard-page search: bitWidth 0..8 x groups {1,2,3,7,8,9,16} x tailSlack 0..8 (567 cases).
	groupsList := []int{1, 2, 3, 7, 8, 9, 16}
	var trailingFaults, trailingTotal int
	var firstFault string
	for bitWidth := 0; bitWidth <= 8; bitWidth++ {
		enc := &Encoding{BitWidth: bitWidth}
		for _, groups := range groupsList {
			encoded, want := makeBitPackedLevels(bitWidth, groups)
			for slack := 0; slack <= 8; slack++ {
				trailingTotal++
				end := pageSize - slack
				start := end - len(encoded)
				src := page[start:end:end]
				copy(src, encoded)

				dst := dstPage[pageSize-len(want) : pageSize : pageSize]
				for i := range dst {
					dst[i] = 0xAA
				}

				var got []byte
				var err error
				if fault := callNoFault(func() {
					got, err = enc.DecodeLevels(dst[:0], src)
				}); fault != nil {
					trailingFaults++
					if firstFault == "" {
						firstFault = fmt.Sprintf("bitWidth=%d groups=%d slack=%d: %v", bitWidth, groups, slack, fault)
					}
					continue
				}
				if err != nil {
					t.Fatalf("trailing guard error (bitWidth=%d, groups=%d, slack=%d): %v", bitWidth, groups, slack, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("trailing guard mismatch (bitWidth=%d, groups=%d, slack=%d): got %x, want %x", bitWidth, groups, slack, got, want)
				}
			}
		}
	}
	if trailingFaults > 0 {
		t.Fatalf("%d/%d trailing guard-page cases faulted (first: %s)", trailingFaults, trailingTotal, firstFault)
	}

	// Leading guard-page check: src placed at byte 0 immediately after PROT_NONE.
	// Catches any backward over-read before src_base.
	for bitWidth := 0; bitWidth <= 8; bitWidth++ {
		enc := &Encoding{BitWidth: bitWidth}
		for _, groups := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 16} {
			encoded, want := makeBitPackedLevels(bitWidth, groups)
			src := page[:len(encoded):len(encoded)]
			copy(src, encoded)

			dst := dstPage[:len(want):len(want)]
			for i := range dst {
				dst[i] = 0xAA
			}

			var got []byte
			var err error
			if fault := callNoFault(func() {
				got, err = enc.DecodeLevels(dst[:0], src)
			}); fault != nil {
				t.Fatalf("leading guard fault (bitWidth=%d, groups=%d): %v", bitWidth, groups, fault)
			}
			if err != nil {
				t.Fatalf("leading guard error (bitWidth=%d, groups=%d): %v", bitWidth, groups, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("leading guard mismatch (bitWidth=%d, groups=%d): got %x, want %x", bitWidth, groups, got, want)
			}

			// Also test decodeBytesBitpack directly with packed payload flush at leading & trailing edges.
			payload := encoded[len(packHead(uint64(groups))):]
			if len(payload) > 0 {
				leadSrc := page[:len(payload):len(payload)]
				copy(leadSrc, payload)
				for i := range dst {
					dst[i] = 0xAA
				}
				if fault := callNoFault(func() {
					decodeBytesBitpack(dst, leadSrc, uint(len(want)), uint(bitWidth))
				}); fault != nil {
					t.Fatalf("direct leading guard fault (bitWidth=%d, groups=%d): %v", bitWidth, groups, fault)
				}
				if !bytes.Equal(dst, want) {
					t.Fatalf("direct leading mismatch (bitWidth=%d, groups=%d): got %x, want %x", bitWidth, groups, dst, want)
				}

				trailSrc := page[pageSize-len(payload) : pageSize : pageSize]
				copy(trailSrc, payload)
				for i := range dst {
					dst[i] = 0xAA
				}
				if fault := callNoFault(func() {
					decodeBytesBitpack(dst, trailSrc, uint(len(want)), uint(bitWidth))
				}); fault != nil {
					t.Fatalf("direct trailing guard fault (bitWidth=%d, groups=%d): %v", bitWidth, groups, fault)
				}
				if !bytes.Equal(dst, want) {
					t.Fatalf("direct trailing mismatch (bitWidth=%d, groups=%d): got %x, want %x", bitWidth, groups, dst, want)
				}
			}
		}
	}

	// Direct zero-count and zero-bit-width calls with src pointing at PROT_NONE.
	unreadable := trailingGuard[:0:0]
	for bitWidth := uint(0); bitWidth <= 8; bitWidth++ {
		if fault := callNoFault(func() {
			decodeBytesBitpack(unreadable, unreadable, 0, bitWidth)
		}); fault != nil {
			t.Fatalf("direct count=0 fault (bitWidth=%d): %v", bitWidth, fault)
		}
	}
	zeroDst := dstPage[pageSize-16 : pageSize : pageSize]
	for i := range zeroDst {
		zeroDst[i] = 0xAA
	}
	if fault := callNoFault(func() {
		decodeBytesBitpack(zeroDst, unreadable, 16, 0)
	}); fault != nil {
		t.Fatalf("direct bitWidth=0 unreadable src fault: %v", fault)
	}
	if !bytes.Equal(zeroDst, make([]byte, 16)) {
		t.Fatalf("direct bitWidth=0 unreadable src got %x, want zeros", zeroDst)
	}

	// Multi-run stream (RLE followed by bit-packed) flush against trailing guard page.
	for bitWidth := 0; bitWidth <= 8; bitWidth++ {
		enc := &Encoding{BitWidth: bitWidth}
		var prefix []byte
		var wantPrefix []byte
		if bitWidth == 0 {
			prefix = rleHead(3)
			wantPrefix = []byte{0, 0, 0}
		} else {
			prefix = append(rleHead(3), 1)
			wantPrefix = []byte{1, 1, 1}
		}
		bp, wantBP := makeBitPackedLevels(bitWidth, 3)
		stream := append(prefix, bp...)
		want := append(wantPrefix, wantBP...)

		src := page[pageSize-len(stream) : pageSize : pageSize]
		copy(src, stream)
		dst := dstPage[pageSize-len(want) : pageSize : pageSize]
		for i := range dst {
			dst[i] = 0xAA
		}
		var got []byte
		var err error
		if fault := callNoFault(func() {
			got, err = enc.DecodeLevels(dst[:0], src)
		}); fault != nil {
			t.Fatalf("multi-run trailing guard fault (bitWidth=%d): %v", bitWidth, fault)
		}
		if err != nil {
			t.Fatalf("multi-run trailing guard error (bitWidth=%d): %v", bitWidth, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("multi-run trailing guard mismatch (bitWidth=%d): got %x, want %x", bitWidth, got, want)
		}
	}
}
