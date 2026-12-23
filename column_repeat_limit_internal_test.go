package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/rle"
	"github.com/parquet-go/parquet-go/format"
)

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
			t.Fatalf("rest = %x", rest)
		}
	})

	t.Run("zero rows repeated run", func(t *testing.T) {
		body := append(levelRun(large), 1)
		_, err := decodeLevelsAlloc(t, enc, 0, body)
		if !errors.Is(err, ErrCorrupted) {
			t.Fatalf("err = %v, want %v", err, ErrCorrupted)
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
				t.Fatalf("rest = %x", rest)
			}
		})
	}

	t.Run("exact", func(t *testing.T) {
		const n = 4
		got := mustLevels(t, enc, n, append(levelRun(n), 1))
		defer got.unref()
		if !bytes.Equal(got.data.Slice(), bytes.Repeat([]byte{1}, n)) {
			t.Fatalf("levels = %x", got.data.Slice())
		}
	})

	t.Run("one over the group", func(t *testing.T) {
		_, err := decodeLevelsAlloc(t, enc, 4, append(levelRun(9), 1))
		if !errors.Is(err, ErrCorrupted) {
			t.Fatalf("err = %v, want %v", err, ErrCorrupted)
		}
	})

	t.Run("large run", func(t *testing.T) {
		_, err := decodeLevelsAlloc(t, enc, 4, append(levelRun(large), 1))
		if !errors.Is(err, ErrCorrupted) {
			t.Fatalf("err = %v, want %v", err, ErrCorrupted)
		}
	})

	t.Run("padded repeated group kept", func(t *testing.T) {
		// A repeated run of eight for three declared values is what writers
		// emit. The page keeps the declared prefix.
		got := mustLevels(t, enc, 3, append(levelRun(8), 1))
		defer got.unref()
		if got.data.Len() != 3 {
			t.Fatalf("len = %d, want 3", got.data.Len())
		}
	})

	t.Run("bit-packed tail kept", func(t *testing.T) {
		// One bit-packed group is eight values. The page declares three and
		// keeps the prefix.
		body := []byte{0x03, 0x01}
		got := mustLevels(t, enc, 3, body)
		defer got.unref()
		if got.data.Len() != 3 {
			t.Fatalf("len = %d, want 3", got.data.Len())
		}
	})

	t.Run("empty src many rows", func(t *testing.T) {
		_, _, err := decodeLevelsV1(enc, 4, levelPrefix(0, nil))
		if err == nil {
			t.Fatal("expected an error for a short level payload")
		}
	})
}

func TestBooleanDataPageRepeatLimit(t *testing.T) {
	col := &Column{typ: BooleanType, schema: &format.SchemaElement{Name: "b"}}
	const large = 1 << 23

	t.Run("zero empty", func(t *testing.T) {
		page, err := decodeBooleanDataPage(col, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer Release(page)
		if page.NumValues() != 0 {
			t.Fatalf("values = %d, want 0", page.NumValues())
		}
	})

	for _, n := range []int{0, 1, 24} {
		name := "zero"
		if n == 1 {
			name = "one"
		} else if n > 1 {
			name = "many"
		}
		t.Run(name+" hostile", func(t *testing.T) {
			page, err := decodeBooleanAlloc(t, col, n, append(levelRun(large), 1))
			if page != nil {
				Release(page)
			}
			if !errors.Is(err, ErrCorrupted) {
				t.Fatalf("err = %v, want %v", err, ErrCorrupted)
			}
		})
		if n == 0 {
			continue
		}
		t.Run(name, func(t *testing.T) {
			page, err := decodeBooleanDataPage(col, n, append(levelRun(n), 1))
			if err != nil {
				t.Fatal(err)
			}
			defer Release(page)
			if page.NumValues() != int64(n) {
				t.Fatalf("values = %d, want %d", page.NumValues(), n)
			}
		})
	}
}

func TestDictionaryPageRepeatLimit(t *testing.T) {
	const large = 1 << 20

	t.Run("boolean rle zero", func(t *testing.T) {
		col := &Column{typ: BooleanType, schema: &format.SchemaElement{Name: "b"}}
		// 1<<23 bits is about 1 MiB when expanded. The bound is the declared
		// count, so decoding zero values stays small.
		body := append(levelRun(1<<23), 1)
		page := booleanPayload(body)
		_, err := decodeDictAlloc(t, col, format.RLE, 0, page)
		if !errors.Is(err, ErrCorrupted) {
			t.Fatalf("err = %v, want %v", err, ErrCorrupted)
		}
	})

	t.Run("boolean rle one", func(t *testing.T) {
		col := &Column{typ: BooleanType, schema: &format.SchemaElement{Name: "b"}}
		page := booleanPayload(append(levelRun(1), 1))
		dict, err := col.decodeDictionary(col.compression, DictionaryPageHeader{header: &format.DictionaryPageHeader{
			NumValues: 1,
			Encoding:  format.RLE,
		}}, newBuffer(page), -1)
		if err != nil {
			t.Fatal(err)
		}
		if dict.Len() != 1 {
			t.Fatalf("len = %d, want 1", dict.Len())
		}
	})

	t.Run("int32 rle dictionary zero", func(t *testing.T) {
		col := &Column{typ: Int32Type, schema: &format.SchemaElement{Name: "i"}}
		data := append([]byte{0}, levelRun(large)...)
		_, err := decodeDictAlloc(t, col, format.RLEDictionary, 0, data)
		if !errors.Is(err, ErrCorrupted) {
			t.Fatalf("err = %v, want %v", err, ErrCorrupted)
		}
	})

	t.Run("int32 rle dictionary one", func(t *testing.T) {
		col := &Column{typ: Int32Type, schema: &format.SchemaElement{Name: "i"}}
		data := append([]byte{0}, levelRun(1)...)
		dict, err := col.decodeDictionary(col.compression, DictionaryPageHeader{header: &format.DictionaryPageHeader{
			NumValues: 1,
			Encoding:  format.RLEDictionary,
		}}, newBuffer(data), -1)
		if err != nil {
			t.Fatal(err)
		}
		if dict.Len() != 1 {
			t.Fatalf("len = %d, want 1", dict.Len())
		}
	})

	t.Run("int32 rle dictionary empty", func(t *testing.T) {
		col := &Column{typ: Int32Type, schema: &format.SchemaElement{Name: "i"}}
		dict, err := col.decodeDictionary(col.compression, DictionaryPageHeader{header: &format.DictionaryPageHeader{
			NumValues: 0,
			Encoding:  format.RLEDictionary,
		}}, newBuffer([]byte{}), -1)
		if err != nil {
			t.Fatal(err)
		}
		if dict.Len() != 0 {
			t.Fatalf("len = %d, want 0", dict.Len())
		}
	})

	t.Run("indexed data page padded group", func(t *testing.T) {
		col := &Column{typ: ByteArrayType, schema: &format.SchemaElement{Name: "s"}}
		dict := newTestByteArrayDictionary("a")
		data := append([]byte{0}, levelRun(8)...)
		page, err := decodeDictionaryPageResult(col, dict, format.RLEDictionary, 3, data)
		if err != nil {
			t.Fatal(err)
		}
		defer Release(page)
		if page.NumValues() != 3 {
			t.Fatalf("values = %d, want 3", page.NumValues())
		}
	})

	for _, n := range []int{1, 24} {
		name := "indexed data page one"
		if n > 1 {
			name = "indexed data page many"
		}
		t.Run(name, func(t *testing.T) {
			col := &Column{typ: ByteArrayType, schema: &format.SchemaElement{Name: "s"}}
			dict := newTestByteArrayDictionary("a")
			page, err := decodeDictionaryPageResult(col, dict, format.RLEDictionary, n, append([]byte{0}, levelRun(n)...))
			if err != nil {
				t.Fatal(err)
			}
			defer Release(page)
			if page.NumValues() != int64(n) {
				t.Fatalf("values = %d, want %d", page.NumValues(), n)
			}
		})
		t.Run(name+" hostile", func(t *testing.T) {
			col := &Column{typ: ByteArrayType, schema: &format.SchemaElement{Name: "s"}}
			dict := newTestByteArrayDictionary("a")
			before := totalAlloc()
			page, err := decodeDictionaryPageResult(col, dict, format.RLEDictionary, n, append([]byte{0}, levelRun(large)...))
			if grew := totalAlloc() - before; grew > 1<<18 {
				if page != nil {
					Release(page)
				}
				t.Fatalf("allocated %d bytes", grew)
			}
			if page != nil {
				Release(page)
			}
			if !errors.Is(err, ErrCorrupted) {
				t.Fatalf("err = %v, want %v", err, ErrCorrupted)
			}
		})
	}

	t.Run("indexed data page zero", func(t *testing.T) {
		col := &Column{typ: ByteArrayType, schema: &format.SchemaElement{Name: "s"}}
		dict := newTestByteArrayDictionary("a")
		data := append([]byte{1}, append(levelRun(large), 1)...)
		before := totalAlloc()
		page, err := decodeDictionaryPageResult(col, dict, format.RLEDictionary, 0, data)
		if grew := totalAlloc() - before; grew > 1<<18 {
			if page != nil {
				Release(page)
			}
			t.Fatalf("allocated %d bytes", grew)
		}
		if page != nil {
			Release(page)
		}
		if !errors.Is(err, ErrCorrupted) {
			t.Fatalf("err = %v, want %v", err, ErrCorrupted)
		}
	})
}

func decodeBooleanDataPage(col *Column, n int, body []byte) (Page, error) {
	return col.decodeDataPageV1(col.compression, DataPageHeaderV1{header: &format.DataPageHeader{
		NumValues:               int32(n),
		Encoding:                format.RLE,
		DefinitionLevelEncoding: format.RLE,
		RepetitionLevelEncoding: format.RLE,
	}}, newBuffer(booleanPayload(body)), nil, nil, -1)
}

func decodeBooleanAlloc(t *testing.T, col *Column, n int, body []byte) (Page, error) {
	t.Helper()
	before := totalAlloc()
	page, err := decodeBooleanDataPage(col, n, body)
	if grew := totalAlloc() - before; grew > 1<<18 {
		if page != nil {
			Release(page)
		}
		t.Fatalf("allocated %d bytes decoding %d declared values", grew, n)
	}
	return page, err
}

func decodeLevelsAlloc(t *testing.T, enc *rle.Encoding, n int, body []byte) (*buffer[byte], error) {
	t.Helper()
	before := totalAlloc()
	got, _, err := decodeLevelsV1(enc, n, levelPrefix(uint32(len(body)), body))
	if grew := totalAlloc() - before; grew > 1<<18 {
		if got != nil {
			got.unref()
		}
		t.Fatalf("allocated %d bytes decoding %d declared values", grew, n)
	}
	return got, err
}

func decodeDictAlloc(t *testing.T, col *Column, enc format.Encoding, n int32, data []byte) (Dictionary, error) {
	t.Helper()
	before := totalAlloc()
	dict, err := col.decodeDictionary(col.compression, DictionaryPageHeader{header: &format.DictionaryPageHeader{
		NumValues: n,
		Encoding:  enc,
	}}, newBuffer(data), -1)
	if grew := totalAlloc() - before; grew > 1<<18 {
		t.Fatalf("allocated %d bytes", grew)
	}
	return dict, err
}

func mustLevels(t *testing.T, enc *rle.Encoding, n int, body []byte) *buffer[byte] {
	t.Helper()
	got, err := decodeLevelsAlloc(t, enc, n, body)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("nil levels")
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

func booleanPayload(body []byte) []byte {
	page := make([]byte, 4+len(body))
	binary.LittleEndian.PutUint32(page, uint32(len(body)))
	copy(page[4:], body)
	return page
}
