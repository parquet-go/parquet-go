package fuzz

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/parquet-go/bitpack/unsafecast"
)

const (
	// sentinelA and sentinelB fill spare capacity past len so a decoder
	// that reads past the input cannot return the same bytes for both.
	sentinelA byte = 0xA5
	sentinelB byte = 0x5A
	// spareCap covers bit-unpacking lookahead past the input length.
	spareCap = 64
)

// AddSeeds adds empty input, short inputs, and extras to f.
// Nil and empty are both added. Extras are copied and not truncated;
// callers add truncated inputs themselves when a prefix is safe to decode.
func AddSeeds(f *testing.F, extra ...[]byte) {
	f.Helper()
	f.Add([]byte(nil))
	f.Add([]byte{})
	seen := map[string]struct{}{}
	add := func(s []byte) {
		if _, ok := seen[string(s)]; ok {
			return
		}
		seen[string(s)] = struct{}{}
		f.Add(append([]byte(nil), s...))
	}
	for _, s := range [][]byte{
		{0x00},
		{0xff},
		{0x00, 0x00},
		{0x01, 0x00},
		{0x80},
		{0x01, 0x00, 0x00},
		{0x01, 0x00, 0x00, 0x00},
		{0x00, 0x00, 0x00, 0x00},
		{0xff, 0xff, 0xff, 0xff},
		{0x80, 0x00, 0x00, 0x00},
		{0x05, 0x00, 0x00, 0x00, 'a', 'b'},
	} {
		add(s)
	}
	for _, s := range extra {
		add(s)
	}
}

// Truncations returns short prefixes of in. It does not include in itself.
// Every prefix is a copy, so later changes to in do not change the result.
func Truncations(in []byte) [][]byte {
	if len(in) == 0 {
		return nil
	}
	out := [][]byte{append([]byte(nil), in[:1]...)}
	if len(in) > 2 {
		out = append(out, append([]byte(nil), in[:len(in)/2]...))
	}
	if len(in) > 1 {
		out = append(out, append([]byte(nil), in[:len(in)-1]...))
	}
	return out
}

// CheckSlice decodes src three times: spare capacity filled with 0xA5,
// spare capacity filled with 0x5A, and cap == len. A panic is a failure.
// The three calls must return the same error. On success they must return
// the same values. Values are compared by their memory bytes, so NaN
// payloads compare equal.
func CheckSlice[T any](t *testing.T, src []byte, decode func([]byte) ([]T, error)) {
	t.Helper()
	check(t, src, func(view []byte) (result, error) {
		vals, err := decode(view)
		if err != nil {
			return result{}, err
		}
		n, sum := digest(vals)
		return result{n: n, sum: sum}, nil
	})
}

// CheckByteArray is CheckSlice for byte-array decoders. Offsets are part of
// the success value.
func CheckByteArray(t *testing.T, src []byte, decode func([]byte) ([]byte, []uint32, error)) {
	t.Helper()
	check(t, src, func(view []byte) (result, error) {
		vals, offsets, err := decode(view)
		if err != nil {
			return result{}, err
		}
		n, sum := digest(vals)
		extraN, extra := digest(offsets)
		return result{n: n, sum: sum, extraN: extraN, extra: extra}, nil
	})
}

type result struct {
	n      int
	sum    [32]byte
	extraN int
	extra  [32]byte
}

type outcome struct {
	result
	err      error
	panic    any
	panicked bool
	label    string
}

func check(t *testing.T, src []byte, decode func([]byte) (result, error)) {
	t.Helper()
	views := []outcome{
		{label: "sentinel 0xA5"},
		{label: "sentinel 0x5A"},
		{label: "exact cap"},
	}
	filled := []struct {
		fill  byte
		exact bool
	}{
		{sentinelA, false},
		{sentinelB, false},
		{0, true},
	}
	for i, spec := range filled {
		view := capacityView(src, spec.fill, spec.exact)
		views[i].result, views[i].err, views[i].panic, views[i].panicked = call(decode, view)
	}
	for _, got := range views {
		if got.panicked {
			t.Fatalf("decode panicked on %s: %v; %s", got.label, got.panic, inputSnippet(src))
		}
	}
	base := views[0]
	for _, got := range views[1:] {
		if !sameError(base.err, got.err) {
			t.Fatalf("errors differ on %s and %s: %v vs %v; %s", base.label, got.label, base.err, got.err, inputSnippet(src))
		}
		if base.err != nil {
			continue
		}
		if base.n != got.n || base.extraN != got.extraN || base.sum != got.sum || base.extra != got.extra {
			t.Fatalf("decoded values differ on %s and %s; %s", base.label, got.label, inputSnippet(src))
		}
	}
}

func call(decode func([]byte) (result, error), view []byte) (res result, err error, panicVal any, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
			panicked = true
		}
	}()
	res, err = decode(view)
	return res, err, nil, false
}

func capacityView(src []byte, fill byte, exact bool) []byte {
	if exact {
		buf := make([]byte, len(src))
		copy(buf, src)
		return buf
	}
	buf := make([]byte, len(src)+spareCap)
	copy(buf, src)
	for i := len(src); i < len(buf); i++ {
		buf[i] = fill
	}
	return buf[: len(src) : len(src)+spareCap]
}

// digest hashes the value bytes in place. A successful decode can be large
// enough that copying it again exhausts a 32-bit address space.
func digest[T any](v []T) (int, [32]byte) {
	if len(v) == 0 {
		return 0, sha256.Sum256(nil)
	}
	return len(v), sha256.Sum256(unsafecast.Slice[byte](v))
}

func sameError(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Error() == b.Error()
}

func inputSnippet(src []byte) string {
	n := min(len(src), 16)
	return fmt.Sprintf("len=%d prefix=%x", len(src), src[:n])
}
