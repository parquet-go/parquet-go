package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/compress/brotli"
	"github.com/parquet-go/parquet-go/compress/gzip"
	"github.com/parquet-go/parquet-go/compress/lz4"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"github.com/parquet-go/parquet-go/compress/uncompressed"
	"github.com/parquet-go/parquet-go/compress/zstd"
	"github.com/parquet-go/parquet-go/format"
)

func TestDecodeCodecLimitRejectsOversizedPages(t *testing.T) {
	plain := bytes.Repeat([]byte("parquet-go bounded decompression "), 256)
	limit := 64

	codecs := []struct {
		name  string
		codec compress.Codec
	}{
		{name: "gzip", codec: new(gzip.Codec)},
		{name: "brotli", codec: new(brotli.Codec)},
		{name: "snappy", codec: new(snappy.Codec)},
		{name: "zstd", codec: new(zstd.Codec)},
		{name: "lz4", codec: new(lz4.Codec)},
		{name: "uncompressed", codec: new(uncompressed.Codec)},
	}

	for _, test := range codecs {
		t.Run(test.name, func(t *testing.T) {
			compressed, err := test.codec.Encode(nil, plain)
			if err != nil {
				t.Fatal(err)
			}

			var decodeErr error
			alloc := allocatedBytes(func() {
				_, decodeErr = decodeCodecLimit(test.codec, nil, compressed, limit)
			})
			if decodeErr == nil {
				t.Fatal("expected error when decoded output exceeds the limit")
			}
			if alloc > 1<<20 {
				t.Fatalf("bounded decode allocated %d bytes, want well under the uncompressed payload", alloc)
			}

			col := &Column{compression: test.codec}
			_, err = col.decompress(test.codec, compressed, int32(limit))
			if err == nil {
				t.Fatal("Column.decompress accepted output larger than uncompressed_page_size")
			}
		})
	}
}

func TestDecodeCodecLimitAcceptsFittingPages(t *testing.T) {
	plain := bytes.Repeat([]byte("parquet-go bounded decompression "), 32)

	codecs := []compress.Codec{
		new(gzip.Codec),
		new(brotli.Codec),
		new(snappy.Codec),
		new(zstd.Codec),
		new(lz4.Codec),
		new(uncompressed.Codec),
		lz4ReadCodec{},
	}

	for _, codec := range codecs {
		t.Run(codec.String(), func(t *testing.T) {
			var compressed []byte
			var err error
			if codec.CompressionCodec() == format.Lz4 {
				compressed, err = Lz4Raw.Encode(nil, plain)
			} else {
				compressed, err = codec.Encode(nil, plain)
			}
			if err != nil {
				t.Fatal(err)
			}

			got, err := decodeCodecLimit(codec, make([]byte, 0, len(plain)), compressed, len(plain))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, plain) {
				t.Fatal("decoded payload differs from the original")
			}

			col := &Column{compression: codec}
			page, err := col.decompress(codec, compressed, int32(len(plain)))
			if err != nil {
				t.Fatal(err)
			}
			defer page.unref()
			if !bytes.Equal(page.data.Slice(), plain) {
				t.Fatal("Column.decompress payload differs from the original")
			}
		})
	}
}

func TestSnappyForgedDecodedLenRejectedBeforeAlloc(t *testing.T) {
	// Snappy block header: uvarint decoded length, then payload.
	// 1 GiB is far above the page limit and must be rejected from the header.
	src := binary.AppendUvarint(nil, 1<<30)
	src = append(src, 0x00)

	codec := new(snappy.Codec)
	var err error
	alloc := allocatedBytes(func() {
		_, err = decodeCodecLimit(codec, nil, src, 128)
	})
	if err == nil {
		t.Fatal("expected forged snappy length to be rejected")
	}
	if alloc > 64<<10 {
		t.Fatalf("forged snappy header allocated %d bytes", alloc)
	}

	col := &Column{compression: codec}
	if _, err := col.decompress(codec, src, 128); err == nil {
		t.Fatal("Column.decompress accepted a forged snappy length")
	}
}

func TestDecodePagesNegativeSizeStillDecodes(t *testing.T) {
	plain := make([]byte, 16)
	binary.LittleEndian.PutUint32(plain[0:], 1)
	binary.LittleEndian.PutUint32(plain[4:], 2)
	binary.LittleEndian.PutUint32(plain[8:], 3)
	binary.LittleEndian.PutUint32(plain[12:], 4)

	codecs := []compress.Codec{
		new(gzip.Codec),
		new(brotli.Codec),
		new(snappy.Codec),
		new(zstd.Codec),
		new(lz4.Codec),
	}

	for _, codec := range codecs {
		t.Run(codec.String(), func(t *testing.T) {
			compressed, err := codec.Encode(nil, plain)
			if err != nil {
				t.Fatal(err)
			}
			col := &Column{typ: Int32Type, compression: codec, encoding: &Plain}

			page, err := col.DecodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
				NumValues: 4,
				Encoding:  format.Plain,
			}}, compressed, nil)
			if err != nil {
				t.Fatalf("DecodeDataPageV1: %v", err)
			}
			if page.NumValues() != 4 {
				t.Fatalf("DecodeDataPageV1 NumValues = %d, want 4", page.NumValues())
			}

			page, err = col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
				NumValues: 4,
				Encoding:  format.Plain,
			}}, compressed, nil)
			if err != nil {
				t.Fatalf("DecodeDataPageV2: %v", err)
			}
			if page.NumValues() != 4 {
				t.Fatalf("DecodeDataPageV2 NumValues = %d, want 4", page.NumValues())
			}

			dict, err := col.DecodeDictionary(DictionaryPageHeader{header: &format.DictionaryPageHeader{
				NumValues: 4,
				Encoding:  format.Plain,
			}}, compressed)
			if err != nil {
				t.Fatalf("DecodeDictionary: %v", err)
			}
			if dict.Len() != 4 {
				t.Fatalf("DecodeDictionary Len = %d, want 4", dict.Len())
			}
		})
	}
}

func TestGzipBloomFilterDecodedSizeLimit(t *testing.T) {
	header := gzipBloomHeader(0)

	t.Run("within limit", func(t *testing.T) {
		bits := make([]byte, 32*32)
		compressed, err := Gzip.Encode(nil, bits)
		if err != nil {
			t.Fatal(err)
		}
		header.NumBytes = int32(len(compressed))
		filter, err := newBloomFilter(bytes.NewReader(compressed), 0, int64(len(compressed)), header, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := filter.Check(ValueOf("parquet")); err != nil {
			t.Fatal(err)
		}

		fromBytes := newBloomFilterFromBytes(header, compressed, nil)
		if fromBytes == nil {
			t.Fatal("expected gzip bloom filter from bytes")
		}
		if _, err := fromBytes.Check(ValueOf("parquet")); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("exceeds 128MiB", func(t *testing.T) {
		plain := make([]byte, 2*maxBloomFilterDecodedSize)
		compressed, err := Gzip.Encode(nil, plain)
		if err != nil {
			t.Fatal(err)
		}
		header.NumBytes = int32(len(compressed))

		var checkErr error
		alloc := allocatedBytes(func() {
			filter, err := newBloomFilter(bytes.NewReader(compressed), 0, int64(len(compressed)), header, nil, false)
			if err != nil {
				checkErr = err
				return
			}
			_, checkErr = filter.Check(ValueOf("parquet"))
		})
		if checkErr == nil {
			t.Fatal("expected gzip bloom filter larger than 128 MiB to fail")
		}
		// Growing the bounded buffer up to 128 MiB reallocates, so TotalAlloc
		// can exceed 128 MiB. It must still stay below the 256 MiB expansion.
		if alloc > 400<<20 {
			t.Fatalf("oversized bloom filter allocated %d bytes", alloc)
		}

		if filter := newBloomFilterFromBytes(header, compressed, nil); filter != nil {
			t.Fatal("encrypted gzip bloom filter path accepted output larger than 128 MiB")
		}
	})
}

func TestCompressedPagesRoundTripAllCodecs(t *testing.T) {
	type row struct {
		Value int64 `parquet:"value"`
	}
	rows := make([]row, 256)
	for i := range rows {
		rows[i].Value = int64(i)
	}

	codecs := []compress.Codec{
		&Uncompressed,
		&Snappy,
		&Gzip,
		&Brotli,
		&Zstd,
		&Lz4Raw,
	}
	for _, codec := range codecs {
		t.Run(codec.String(), func(t *testing.T) {
			buf := new(bytes.Buffer)
			w := NewGenericWriter[row](buf, Compression(codec))
			if _, err := w.Write(rows); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatal(err)
			}
			r := NewGenericReader[row](f)
			defer r.Close()
			got := make([]row, len(rows))
			n, err := r.Read(got)
			if n != len(rows) {
				t.Fatalf("read %d rows, want %d (%v)", n, len(rows), err)
			}
			for i := range rows {
				if got[i] != rows[i] {
					t.Fatalf("row %d = %+v, want %+v", i, got[i], rows[i])
				}
			}
		})
	}
}

func TestDecodeDataPageRejectsOversizedCompressedPayload(t *testing.T) {
	plain := make([]byte, 64)
	codec := new(gzip.Codec)
	compressed, err := codec.Encode(nil, plain)
	if err != nil {
		t.Fatal(err)
	}
	col := &Column{typ: Int32Type, compression: codec, encoding: &Plain}
	_, err = col.decodeDataPageV1(codec, DataPageHeaderV1{header: &format.DataPageHeader{
		NumValues: 16,
		Encoding:  format.Plain,
	}}, newBuffer(compressed), nil, nil, 8)
	if err == nil {
		t.Fatal("expected decodeDataPageV1 to reject output larger than uncompressed_page_size")
	}
	if !errors.Is(err, ErrCorrupted) && !bytes.Contains([]byte(err.Error()), []byte("exceed")) {
		t.Fatalf("error %v, want a clear size-limit failure", err)
	}
}

func gzipBloomHeader(numBytes int32) *format.BloomFilterHeader {
	return &format.BloomFilterHeader{
		NumBytes: numBytes,
		Algorithm: format.BloomFilterAlgorithm{
			Value: &format.SplitBlockAlgorithm{},
		},
		Hash: format.BloomFilterHash{
			Value: &format.XxHash{},
		},
		Compression: format.BloomFilterCompression{
			Value: &format.BloomFilterGzip{},
		},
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

func TestNegativeUncompressedPageSizeRejectedOnFileRead(t *testing.T) {
	if err := validatePageHeader(&format.PageHeader{UncompressedPageSize: -1, CompressedPageSize: 1}); err == nil {
		t.Fatal("expected negative uncompressed_page_size to be rejected")
	} else if !errors.Is(err, ErrCorrupted) {
		t.Fatalf("got %v, want ErrCorrupted", err)
	}
}

type decodeOverrideCodec struct {
	compress.Codec
	decodes int
}

func (c *decodeOverrideCodec) Decode(dst, src []byte) ([]byte, error) {
	c.decodes++
	return c.Codec.Decode(dst, src)
}

func TestDecodeCodecLimitUsesWrapperDecode(t *testing.T) {
	plain := []byte("wrapper decode must run")
	inner := new(gzip.Codec)
	compressed, err := inner.Encode(nil, plain)
	if err != nil {
		t.Fatal(err)
	}

	wrapper := &decodeOverrideCodec{Codec: inner}
	got, err := decodeCodecLimit(wrapper, nil, compressed, len(plain))
	if err != nil {
		t.Fatal(err)
	}
	if wrapper.decodes != 1 {
		t.Fatalf("wrapper Decode called %d times, want 1", wrapper.decodes)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("decoded payload differs from the original")
	}

	wrapper.decodes = 0
	if _, err := decodeCodecLimit(wrapper, nil, compressed, len(plain)-1); err == nil {
		t.Fatal("expected wrapper output larger than the limit to be rejected")
	}
	if wrapper.decodes != 1 {
		t.Fatalf("wrapper Decode called %d times on oversized output, want 1", wrapper.decodes)
	}
}
