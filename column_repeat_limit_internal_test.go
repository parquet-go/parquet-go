package parquet

import (
	"bytes"
	"encoding/binary"
	"io"
	"runtime"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/rle"
	"github.com/parquet-go/parquet-go/format"
)

// TestDecodeLevelsRepeatLimit checks that a repeated level run does not grow
// the buffer past the page's declared value count.
func TestDecodeLevelsRepeatLimit(t *testing.T) {
	enc := &levelEncodingsRLE[0]
	const large = 1 << 20

	t.Run("zero rows empty src", func(t *testing.T) {
		got, rest, err := decodeLevelsV1(enc, 0, levelPrefix(0, nil))
		if got != nil {
			defer got.unref()
		}
		if err != nil {
			t.Fatal(err)
		}
		if got.data.Len() != 0 {
			t.Fatalf("len = %d, want 0", got.data.Len())
		}
		if len(rest) != 0 {
			t.Fatalf("rest = %x, want empty", rest)
		}
	})

	t.Run("zero rows large run", func(t *testing.T) {
		body := append(levelRun(large), 1)
		got := allocLevels(t, enc, 0, body)
		defer got.unref()
		if got.data.Len() != 0 {
			t.Fatalf("len = %d, want 0", got.data.Len())
		}
	})

	for _, n := range []int{1, 24} {
		name := "one row"
		if n > 1 {
			name = "many rows"
		}
		t.Run(name, func(t *testing.T) {
			levels := bytes.Repeat([]byte{1}, n)
			payload := encodeLevelPayload(t, enc, levels)
			got, rest, err := decodeLevelsV1(enc, n, append(levelPrefix(uint32(len(payload)), payload), 0x5a))
			if got != nil {
				defer got.unref()
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.data.Slice(), levels) {
				t.Fatalf("levels = %x, want %x", got.data.Slice(), levels)
			}
			if !bytes.Equal(rest, []byte{0x5a}) {
				t.Fatalf("rest = %x, want 5a", rest)
			}
		})
	}

	t.Run("exact", func(t *testing.T) {
		const n = 4
		body := append(levelRun(n), 1)
		got := mustLevels(t, enc, n, body)
		defer got.unref()
		if !bytes.Equal(got.data.Slice(), bytes.Repeat([]byte{1}, n)) {
			t.Fatalf("levels = %x", got.data.Slice())
		}
	})

	t.Run("one over", func(t *testing.T) {
		const n = 4
		body := append(levelRun(n+1), 1)
		got := mustLevels(t, enc, n, body)
		defer got.unref()
		if got.data.Len() != n {
			t.Fatalf("len = %d, want %d", got.data.Len(), n)
		}
		if !bytes.Equal(got.data.Slice(), bytes.Repeat([]byte{1}, n)) {
			t.Fatalf("levels = %x", got.data.Slice())
		}
	})

	t.Run("large run", func(t *testing.T) {
		const n = 4
		body := append(levelRun(large), 1)
		got := mustLevels(t, enc, n, body)
		defer got.unref()
		if got.data.Len() != n || !bytes.Equal(got.data.Slice(), bytes.Repeat([]byte{1}, n)) {
			t.Fatalf("levels = %x", got.data.Slice())
		}
	})

	t.Run("three large runs", func(t *testing.T) {
		const n = 4
		body := append(levelRun(large), 1)
		body = append(append(body, levelRun(large)...), 1)
		body = append(append(body, levelRun(large)...), 1)
		got := mustLevels(t, enc, n, body)
		defer got.unref()
		if got.data.Len() != n {
			t.Fatalf("len = %d, want %d", got.data.Len(), n)
		}
	})

	t.Run("empty src many rows", func(t *testing.T) {
		got, _, err := decodeLevelsV1(enc, 4, levelPrefix(0, nil))
		if got != nil {
			defer got.unref()
		}
		if err == nil {
			t.Fatal("expected an error for a short level payload")
		}
	})

	t.Run("dictionary page one over", func(t *testing.T) {
		col := &Column{typ: ByteArrayType, schema: &format.SchemaElement{Name: "s"}}
		dict := newTestByteArrayDictionary("a", "b")
		const n = 4
		// Bit width 1, one repeated index of 1, five values. The page keeps four.
		body := append(levelRun(n+1), 1)
		data := append([]byte{1}, body...)
		page, err := decodeDictionaryPageResult(col, dict, format.RLEDictionary, n, data)
		page = mustDictionaryPage(t, page, err)
		defer Release(page)
		if got, want := page.NumValues(), int64(n); got != want {
			t.Fatalf("values = %d, want %d", got, want)
		}
		if got, want := readPageStrings(t, page), []string{"b", "b", "b", "b"}; !stringSlicesEqual(got, want) {
			t.Fatalf("values = %q, want %q", got, want)
		}
	})

	t.Run("dictionary page zero rows", func(t *testing.T) {
		col := &Column{typ: ByteArrayType, schema: &format.SchemaElement{Name: "s"}}
		dict := newTestByteArrayDictionary("a")
		body := append(levelRun(large), 1)
		data := append([]byte{1}, body...)
		page, err := decodeDictionaryPageResult(col, dict, format.RLEDictionary, 0, data)
		page = mustDictionaryPage(t, page, err)
		defer Release(page)
		if page.NumValues() != 0 {
			t.Fatalf("values = %d, want 0", page.NumValues())
		}
	})

	t.Run("boolean page one over", func(t *testing.T) {
		col := newBooleanColumn(t)
		const n = 8
		body := append(levelRun(n+1), 1)
		page := mustBooleanPage(t, col, n, body)
		defer Release(page)
		if page.NumValues() != n {
			t.Fatalf("values = %d, want %d", page.NumValues(), n)
		}
		values := make([]Value, n)
		read, err := page.Values().ReadValues(values)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if read != n {
			t.Fatalf("read %d values, want %d", read, n)
		}
		for i, value := range values {
			if !value.Boolean() {
				t.Fatalf("value %d is false", i)
			}
		}
	})
}

func newBooleanColumn(t *testing.T) *Column {
	t.Helper()
	return &Column{
		typ:    BooleanType,
		schema: &format.SchemaElement{Name: "b"},
	}
}

func mustBooleanPage(t *testing.T, col *Column, n int, body []byte) Page {
	t.Helper()
	pageData := make([]byte, 4+len(body))
	binary.LittleEndian.PutUint32(pageData, uint32(len(body)))
	copy(pageData[4:], body)
	page, err := col.decodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
		NumValues:               int32(n),
		Encoding:                format.RLE,
		DefinitionLevelEncoding: format.RLE,
		RepetitionLevelEncoding: format.RLE,
	}}, newBuffer(pageData), nil, -1)
	if err != nil {
		t.Fatal(err)
	}
	return page
}

func mustLevels(t *testing.T, enc *rle.Encoding, n int, body []byte) *buffer[byte] {
	t.Helper()
	return allocLevels(t, enc, n, body)
}

// allocLevels fails when decoding allocates the repeated run instead of
// stopping at numValues. A pool buffer's capacity is not a signal: a previous
// test may have returned a large buffer.
func allocLevels(t *testing.T, enc *rle.Encoding, n int, body []byte) *buffer[byte] {
	t.Helper()
	before := totalAlloc()
	got, _, err := decodeLevelsV1(enc, n, levelPrefix(uint32(len(body)), body))
	if err != nil {
		t.Fatal(err)
	}
	if grew := totalAlloc() - before; grew > 1<<18 {
		got.unref()
		t.Fatalf("allocated %d bytes decoding %d declared values", grew, n)
	}
	return got
}

func totalAlloc() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc
}

func levelRun(count int) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(count)<<1)
	return append([]byte(nil), buf[:n]...)
}
