package parquet

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

func TestIncrementByteArrayInplace(t *testing.T) {
	testCases := [][]byte{
		{0x00, 0x01, 0x02, 0x03}, {0x00, 0x01, 0x02, 0x04},
		{0x00, 0x01, 0x02, 0xFF}, {0x00, 0x01, 0x03, 0x00},
		{0x00, 0x01, 0xFF, 0xFF}, {0x00, 0x02, 0x00, 0x00},
		{0xFF, 0xFF, 0xFF, 0xFF}, {0xFF, 0xFF, 0xFF, 0xFF},
	}

	for i := 0; i < len(testCases); i += 2 {
		input := testCases[i]
		expected := testCases[i+1]
		actual := copyBytes(input)
		incrementByteArrayInplace(actual)
		if !bytes.Equal(actual, expected) {
			t.Errorf("incrementByteArrayInplace(%v) = %v, want %v", input, actual, expected)
		}
	}
}

func TestSearchFileAndMultiColumnIndexAbsentNullCounts(t *testing.T) {
	makeFormatIndex := func(withNullCounts bool) *format.ColumnIndex {
		indexer := Int32Type.NewColumnIndexer(0)
		indexer.IndexPage(2, 0, ValueOf(int32(1)), ValueOf(int32(2)))
		fi := indexer.ColumnIndex()
		fi.BoundaryOrder = format.Ascending
		if !withNullCounts {
			fi.NullCounts = nil
		}
		return &fi
	}

	fileNoCounts := &FileColumnIndex{index: makeFormatIndex(false), kind: Int32}
	if got := Search(fileNoCounts, Value{}, Int32Type); got != 0 {
		t.Errorf("FileColumnIndex without NullCounts: Search(null)=%d want=0", got)
	}

	fileWithCounts := &FileColumnIndex{index: makeFormatIndex(true), kind: Int32}
	if got := Search(fileWithCounts, Value{}, Int32Type); got != 1 {
		t.Errorf("FileColumnIndex with NullCounts=[0]: Search(null)=%d want=1", got)
	}

	multi := &multiColumnIndex{
		indexes:  []ColumnIndex{fileWithCounts, fileNoCounts},
		offsets:  []int{0, 1, 2},
		numPages: 2,
		typ:      Int32Type,
	}
	if got := Search(multi, Value{}, Int32Type); got != 1 {
		t.Errorf("multiColumnIndex [withCounts=[0], noCounts]: Search(null)=%d want=1", got)
	}
}

// Truncation of BYTE_ARRAY page bounds. A max prefix of
// only 0xFF cannot be incremented into an upper bound, so the original max is
// kept. Every other input stays on the historical truncation path.
func TestTruncateLargeByteArrayValue(t *testing.T) {
	const limit = 4
	ff := bytes.Repeat([]byte{0xFF}, 4)

	tests := []struct {
		name      string
		in        []byte
		limit     int
		wantMin   []byte
		wantMax   []byte
		keepInput bool
	}{
		{name: "nil", limit: limit, keepInput: true},
		{name: "empty", in: []byte{}, limit: limit, keepInput: true},
		{name: "shorter", in: []byte{0x01, 0x02, 0x03}, wantMin: []byte{0x01, 0x02, 0x03}, wantMax: []byte{0x01, 0x02, 0x03}, limit: limit, keepInput: true},
		{name: "equal", in: []byte{0x01, 0x02, 0x03, 0x04}, wantMin: []byte{0x01, 0x02, 0x03, 0x04}, wantMax: []byte{0x01, 0x02, 0x03, 0x04}, limit: limit, keepInput: true},
		{name: "equal all 0xFF", in: append([]byte(nil), ff...), wantMin: append([]byte(nil), ff...), wantMax: append([]byte(nil), ff...), limit: limit, keepInput: true},
		{name: "longer", in: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}, wantMin: []byte{0x01, 0x02, 0x03, 0x04}, wantMax: []byte{0x01, 0x02, 0x03, 0x05}, limit: limit},
		{name: "carry", in: []byte{0x01, 0x02, 0xFF, 0xFF, 0x05}, wantMin: []byte{0x01, 0x02, 0xFF, 0xFF}, wantMax: []byte{0x01, 0x03, 0x00, 0x00}, limit: limit},
		{name: "last prefix byte below 0xFF", in: []byte{0xFF, 0xFF, 0xFF, 0xFE, 0x01, 0x02}, wantMin: []byte{0xFF, 0xFF, 0xFF, 0xFE}, wantMax: []byte{0xFF, 0xFF, 0xFF, 0xFF}, limit: limit},
		{name: "saturated prefix", in: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x01}, wantMin: append([]byte(nil), ff...), wantMax: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x01}, limit: limit, keepInput: true},
		{name: "saturated value", in: bytes.Repeat([]byte{0xFF}, 6), wantMin: append([]byte(nil), ff...), wantMax: bytes.Repeat([]byte{0xFF}, 6), limit: limit, keepInput: true},
		{name: "limit zero", in: []byte{0x01, 0x02, 0x03}, limit: 0, keepInput: true},
		{name: "limit above length", in: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x01}, wantMin: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x01}, wantMax: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x01}, limit: 8, keepInput: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			minIn := append([]byte(nil), tt.in...)
			minBuf := make([]byte, len(minIn), len(minIn)+4)
			copy(minBuf, minIn)
			gotMin := truncateLargeMinByteArrayValue(minBuf, tt.limit)
			if !bytes.Equal(gotMin, tt.wantMin) || len(gotMin) != len(tt.wantMin) {
				t.Fatalf("min = %x (len %d), want %x", gotMin, len(gotMin), tt.wantMin)
			}
			if !bytes.Equal(minBuf[:len(minIn)], minIn) {
				t.Fatalf("min truncation mutated input %x, want %x", minBuf[:len(minIn)], minIn)
			}

			maxIn := append([]byte(nil), tt.in...)
			maxBuf := make([]byte, len(maxIn), len(maxIn)+4)
			copy(maxBuf, maxIn)
			gotMax := truncateLargeMaxByteArrayValue(maxBuf, tt.limit)
			if !bytes.Equal(gotMax, tt.wantMax) || len(gotMax) != len(tt.wantMax) {
				t.Fatalf("max = %x (len %d), want %x", gotMax, len(gotMax), tt.wantMax)
			}
			if tt.keepInput {
				if !bytes.Equal(maxBuf[:len(maxIn)], maxIn) {
					t.Fatalf("max truncation mutated input %x, want %x", maxBuf[:len(maxIn)], maxIn)
				}
				return
			}
			if !bytes.Equal(maxBuf[:tt.limit], tt.wantMax) {
				t.Fatalf("max prefix = %x, want %x", maxBuf[:tt.limit], tt.wantMax)
			}
			if !bytes.Equal(maxBuf[tt.limit:len(maxIn)], maxIn[tt.limit:]) {
				t.Fatalf("max tail = %x, want %x", maxBuf[tt.limit:len(maxIn)], maxIn[tt.limit:])
			}
		})
	}
}

// A published column index owns its bounds, including a max that was kept
// whole because its prefix was 0xFF. cap == len, and later IndexPage or Reset
// calls must not rewrite those bytes.
func TestColumnIndexUntruncatedMaxOwnsItsBytes(t *testing.T) {
	const limit = 4
	normal := []byte{0x10, 0x20, 0x30, 0x40, 0x50, 0x60}
	saturated := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x10, 0x20}

	kinds := []struct {
		name  string
		kind  Kind
		width int
		new   func() ColumnIndexer
	}{
		{name: "byte array", kind: ByteArray, new: func() ColumnIndexer { return newByteArrayColumnIndexer(limit) }},
		{name: "fixed", kind: FixedLenByteArray, width: len(normal), new: func() ColumnIndexer { return FixedLenByteArrayType(len(normal)).NewColumnIndexer(limit) }},
	}

	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			wantNormalMin := []byte{0x10, 0x20, 0x30, 0x40}
			wantNormalMax := []byte{0x10, 0x20, 0x30, 0x41}
			wantSatMin := []byte{0xFF, 0xFF, 0xFF, 0xFF}
			if kind.kind == FixedLenByteArray {
				wantNormalMin, wantNormalMax, wantSatMin = normal, normal, saturated
			}

			t.Run("zero pages", func(t *testing.T) {
				index := kind.new().ColumnIndex()
				if len(index.NullPages) != 0 || len(index.MinValues) != 0 || len(index.MaxValues) != 0 {
					t.Fatalf("zero pages published %+v", index.NullPages)
				}
				assertOwnedColumnIndexBytes(t, index.MinValues)
				assertOwnedColumnIndexBytes(t, index.MaxValues)
			})

			for _, rows := range []int64{1, 100} {
				t.Run(fmt.Sprintf("one page/rows=%d", rows), func(t *testing.T) {
					page := append([]byte(nil), saturated...)
					indexer := kind.new()
					indexer.IndexPage(rows, 0, makeValueBytes(kind.kind, page), makeValueBytes(kind.kind, page))
					index := indexer.ColumnIndex()
					again := indexer.ColumnIndex()
					for i := range page {
						page[i] = 0
					}
					for _, got := range []format.ColumnIndex{index, again} {
						if len(got.MaxValues) != 1 || !bytes.Equal(got.MinValues[0], wantSatMin) || !bytes.Equal(got.MaxValues[0], saturated) {
							t.Fatalf("rows=%d bounds min=%x max=%x, want min=%x max=%x", rows, got.MinValues[0], got.MaxValues[0], wantSatMin, saturated)
						}
						assertOwnedColumnIndexBytes(t, got.MinValues)
						assertOwnedColumnIndexBytes(t, got.MaxValues)
					}
					indexer.Reset()
					other := bytes.Repeat([]byte{0x7E}, len(saturated))
					indexer.IndexPage(1, 0, makeValueBytes(kind.kind, other), makeValueBytes(kind.kind, other))
					indexer.IndexPage(3, 0, makeValueBytes(kind.kind, other), makeValueBytes(kind.kind, other))
					if !bytes.Equal(index.MaxValues[0], saturated) || !bytes.Equal(index.MinValues[0], wantSatMin) {
						t.Fatalf("reuse overwrote max %x min %x", index.MaxValues[0], index.MinValues[0])
					}
				})
			}

			t.Run("many pages", func(t *testing.T) {
				indexer := kind.new()
				indexer.IndexPage(1, 0, makeValueBytes(kind.kind, normal), makeValueBytes(kind.kind, normal))
				indexer.IndexPage(50, 0, makeValueBytes(kind.kind, saturated), makeValueBytes(kind.kind, saturated))
				indexer.IndexPage(0, 0, Value{}, Value{})
				index := indexer.ColumnIndex()
				if len(index.MaxValues) != 3 || len(index.NullCounts) != 3 {
					t.Fatalf("pages=%d nullCounts=%d, want 3", len(index.MaxValues), len(index.NullCounts))
				}
				if !index.NullPages[2] || index.NullCounts[0] != 0 || index.NullCounts[1] != 0 || index.NullCounts[2] != 0 {
					t.Fatalf("nulls=%v counts=%v", index.NullPages, index.NullCounts)
				}
				if !bytes.Equal(index.MinValues[0], wantNormalMin) || !bytes.Equal(index.MaxValues[0], wantNormalMax) {
					t.Fatalf("normal bounds %x/%x, want %x/%x", index.MinValues[0], index.MaxValues[0], wantNormalMin, wantNormalMax)
				}
				if !bytes.Equal(index.MinValues[1], wantSatMin) || !bytes.Equal(index.MaxValues[1], saturated) {
					t.Fatalf("saturated bounds %x/%x, want %x/%x", index.MinValues[1], index.MaxValues[1], wantSatMin, saturated)
				}
				if len(index.MinValues[2]) != 0 || len(index.MaxValues[2]) != 0 {
					t.Fatalf("null page bounds %x/%x, want empty", index.MinValues[2], index.MaxValues[2])
				}
				assertOwnedColumnIndexBytes(t, index.MinValues)
				assertOwnedColumnIndexBytes(t, index.MaxValues)
			})
		})
	}
}

func assertOwnedColumnIndexBytes(t *testing.T, values [][]byte) {
	t.Helper()
	logical := 0
	for i, v := range values {
		if cap(v) != len(v) {
			t.Errorf("value %d cap %d != len %d", i, cap(v), len(v))
		}
		logical += len(v)
	}
	if retained := byteSliceFootprint(values); retained != logical {
		t.Errorf("retained %d bytes for %d logical bytes", retained, logical)
	}
}
