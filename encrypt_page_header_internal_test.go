package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/parquet-go/parquet-go/internal/thriftcompact"
)

// encryptedHeaderRow is written with a dictionary column and a plain column so
// both encrypted page-header call sites run.
type encryptedHeaderRow struct {
	Name  string `parquet:"name,dict"`
	Value int64  `parquet:"value"`
}

func TestEncryptedPageHeaderMatchesThrift(t *testing.T) {
	names := []string{"alpha", "beta", "gamma", "delta"}
	rowsOf := func(n int) []encryptedHeaderRow {
		rows := make([]encryptedHeaderRow, n)
		for i := range rows {
			rows[i] = encryptedHeaderRow{Name: names[i%len(names)], Value: int64(i*17 - 3)}
		}
		return rows
	}

	cases := []struct {
		name     string
		rows     int
		version  int
		pageSize int
		alg      EncryptionAlgorithmType
		pages    int // minimum data pages expected on the value column; 0 skips the check
	}{
		{name: "zero_rows_v1_gcm", rows: 0, version: 1, alg: AES_GCM_V1},
		{name: "zero_rows_v2_ctr", rows: 0, version: 2, alg: AES_GCM_CTR_V1},
		{name: "one_row_v1_gcm", rows: 1, version: 1, alg: AES_GCM_V1, pages: 1},
		{name: "one_row_v2_ctr", rows: 1, version: 2, alg: AES_GCM_CTR_V1, pages: 1},
		{name: "many_rows_v1_ctr", rows: 400, version: 1, pageSize: 64, alg: AES_GCM_CTR_V1, pages: 2},
		{name: "many_rows_v2_gcm", rows: 400, version: 2, pageSize: 64, alg: AES_GCM_V1, pages: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := rowsOf(tc.rows)
			data, f, key := writeEncryptedHeaderFile(t, rows, tc.alg, tc.version, tc.pageSize)
			got := readEncryptedHeaderRows(t, data, key)
			if len(got) != len(rows) {
				t.Fatalf("read %d rows, wrote %d", len(got), len(rows))
			}
			for i := range rows {
				if got[i] != rows[i] {
					t.Fatalf("row %d = %+v, want %+v", i, got[i], rows[i])
				}
			}
			if tc.rows == 0 {
				// No rows were written, so there is no page header to decode.
				for _, group := range f.RowGroups() {
					if group.NumRows() != 0 {
						t.Fatalf("zero-row file has %d rows", group.NumRows())
					}
					for _, chunk := range group.ColumnChunks() {
						pages := chunk.(*FileColumnChunk).PagesFrom(f.reader)
						page, err := pages.ReadPage()
						if page != nil || !errors.Is(err, io.EOF) {
							t.Fatalf("zero-row ReadPage = %v, %v; want EOF", page, err)
						}
						dict, err := pages.ReadDictionary()
						if dict != nil || err != nil {
							t.Fatalf("zero-row ReadDictionary = %v, %v", dict, err)
						}
					}
				}
				return
			}
			for colIdx, col := range f.metadata.RowGroups[0].Columns {
				n := walkEncryptedPageHeaders(t, data, col, key, f.aadPrefix, f.fileUnique, 0, int16(colIdx))
				if colIdx == 1 && n < tc.pages {
					t.Fatalf("value column data pages = %d, want at least %d", n, tc.pages)
				}
			}
		})
	}
}

func TestEncryptedPageHeaderRefillsSmallBuffer(t *testing.T) {
	raw := marshalCompactPageHeader(t, &format.PageHeader{
		Type:                 format.DataPage,
		UncompressedPageSize: 10,
		CompressedPageSize:   10,
		DataPageHeader: thrift.New(format.DataPageHeader{
			NumValues:               1,
			Encoding:                format.Plain,
			DefinitionLevelEncoding: format.RLE,
			RepetitionLevelEncoding: format.RLE,
			Statistics: format.Statistics{
				MaxValue:  bytes.Repeat([]byte{'x'}, encryptedPageHeaderBuffer+64),
				MinValue:  []byte("a"),
				NullCount: 1,
			},
		}),
	})
	if len(raw) <= encryptedPageHeaderBuffer {
		t.Fatalf("header is %d bytes, buffer is %d", len(raw), encryptedPageHeaderBuffer)
	}
	assertEncryptedHeaderMatchesThrift(t, raw, true)
}

func TestEncryptedPageHeaderMalformed(t *testing.T) {
	rows := []encryptedHeaderRow{
		{Name: "alpha", Value: 1},
		{Name: "beta", Value: 2},
		{Name: "alpha", Value: 3},
	}
	keyBytes := bytes.Repeat([]byte{0x42}, 16)
	keys := schemeKeys{footer: keyBytes}
	data, f, _ := writeEncryptedHeaderFile(t, rows, AES_GCM_V1, 2, 0)

	dictCol := f.metadata.RowGroups[0].Columns[0]
	valueCol := f.metadata.RowGroups[0].Columns[1]
	dictPlain := decryptFileModule(t, data, dictCol.MetaData.DictionaryPageOffset, keyBytes, makeAAD(f.aadPrefix, f.fileUnique, dictPageHeaderModule, 0, 0))
	valuePlain := decryptFileModule(t, data, valueCol.MetaData.DataPageOffset, keyBytes, makeAAD(f.aadPrefix, f.fileUnique, dataPageHeaderModule, 0, 1, 0))

	nested := nestedPageHeaderTooDeep()
	huge := hugePageHeaderBinary()

	type site struct {
		name   string
		column int
		offset int64
		module byte
		ords   []int16
		valid  []byte
		// readDict selects FilePages.readDictionary. Otherwise ReadPage
		// selects FilePages.readEncryptedPage.
		readDict bool
		wrap     string
	}
	sites := []site{
		{
			name: "dict_read_dictionary", column: 0,
			offset: dictCol.MetaData.DictionaryPageOffset, module: dictPageHeaderModule,
			ords: []int16{0, 0}, valid: dictPlain, readDict: true,
			wrap: "parquet decryption: decoding dict page header:",
		},
		{
			name: "dict_read_page", column: 0,
			offset: dictCol.MetaData.DictionaryPageOffset, module: dictPageHeaderModule,
			ords: []int16{0, 0}, valid: dictPlain, readDict: false,
			wrap: "parquet decryption: decoding page header:",
		},
		{
			name: "data_read_page", column: 1,
			offset: valueCol.MetaData.DataPageOffset, module: dataPageHeaderModule,
			ords: []int16{0, 1, 0}, valid: valuePlain, readDict: false,
			wrap: "parquet decryption: decoding page header:",
		},
	}
	mutators := []struct {
		name    string
		mutate  func([]byte) []byte
		nesting bool
		bound   bool
	}{
		{name: "truncated", mutate: func(p []byte) []byte {
			if len(p) < 2 {
				return nil
			}
			return append([]byte(nil), p[:len(p)/2]...)
		}},
		{name: "garbage", mutate: func(p []byte) []byte {
			if len(p) == 0 {
				return []byte{0xff}
			}
			return bytes.Repeat([]byte{0xff}, len(p))
		}},
		{name: "empty", mutate: func([]byte) []byte { return []byte{} }},
		{name: "nested", mutate: func([]byte) []byte { return nested }, nesting: true, bound: true},
		{name: "huge_binary", mutate: func([]byte) []byte { return huge }, bound: true},
	}

	for _, s := range sites {
		for _, m := range mutators {
			t.Run(s.name+"/"+m.name, func(t *testing.T) {
				plain := m.mutate(s.valid)
				spoiled := spliceEncryptedModule(t, data, f, s.column, s.offset, keyBytes, makeAAD(f.aadPrefix, f.fileUnique, s.module, s.ords...), plain)
				opened := openSchemeBytes(t, spoiled, keys)
				chunk := opened.RowGroups()[0].ColumnChunks()[s.column].(*FileColumnChunk)
				var err error
				read := func() {
					pages := chunk.PagesFrom(opened.reader)
					if s.readDict {
						_, err = pages.ReadDictionary()
						return
					}
					for {
						page, readErr := pages.ReadPage()
						if page != nil {
							Release(page)
						}
						if readErr != nil {
							err = readErr
							return
						}
					}
				}
				if m.bound {
					alloc := bytesAllocated(read)
					if alloc > 1<<20 {
						t.Fatalf("allocated %d bytes", alloc)
					}
				} else {
					read()
				}
				if err == nil || !strings.Contains(err.Error(), s.wrap) {
					t.Fatalf("got %v, want error containing %q", err, s.wrap)
				}
				if m.nesting && !errors.Is(err, thriftcompact.ErrNestingTooDeep) {
					t.Fatalf("got %v, want thriftcompact.ErrNestingTooDeep", err)
				}
			})
		}
	}
}

func writeEncryptedHeaderFile(t *testing.T, rows []encryptedHeaderRow, alg EncryptionAlgorithmType, version, pageSize int) ([]byte, *File, []byte) {
	t.Helper()
	key := bytes.Repeat([]byte{0x42}, 16)
	var buf bytes.Buffer
	opts := []WriterOption{
		DataPageVersion(version),
		WithEncryption(&EncryptionConfig{
			FooterKey:       key,
			Algorithm:       alg,
			EncryptedFooter: false,
			FileIdentifier:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
			AadPrefix:       []byte("hdr"),
		}),
	}
	if pageSize > 0 {
		opts = append(opts, PageBufferSize(pageSize))
	}
	w := NewGenericWriter[encryptedHeaderRow](&buf, opts...)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	f := openSchemeBytes(t, data, schemeKeys{footer: key})
	return data, f, key
}

func readEncryptedHeaderRows(t *testing.T, data, key []byte) []encryptedHeaderRow {
	t.Helper()
	f := openSchemeBytes(t, data, schemeKeys{footer: key})
	r := NewGenericReader[encryptedHeaderRow](f)
	defer r.Close()
	var out []encryptedHeaderRow
	buf := make([]encryptedHeaderRow, 32)
	for {
		n, err := r.Read(buf)
		out = append(out, buf[:n]...)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// walkEncryptedPageHeaders decrypts every page header in the column chunk,
// checks it against thrift.Unmarshal of the same plaintext, and returns the
// number of data pages.
func walkEncryptedPageHeaders(t *testing.T, data []byte, col format.ColumnChunk, key, prefix, fileUnique []byte, rowGroup, column int16) int {
	t.Helper()
	meta := col.MetaData
	start := meta.DataPageOffset
	if meta.DictionaryPageOffset != 0 {
		start = meta.DictionaryPageOffset
	}
	end := start + meta.TotalCompressedSize
	off := start
	if meta.DictionaryPageOffset != 0 {
		plain, n := decryptModuleSpan(t, data[off:], key, makeAAD(prefix, fileUnique, dictPageHeaderModule, rowGroup, column))
		assertEncryptedHeaderMatchesThrift(t, plain, false)
		off += int64(n)
		var header format.PageHeader
		if err := decodeEncryptedPageHeader(plain, &header); err != nil {
			t.Fatal(err)
		}
		off += int64(header.CompressedPageSize)
		if off != meta.DataPageOffset {
			t.Fatalf("dictionary page ended at %d, data page offset is %d", off, meta.DataPageOffset)
		}
	}
	pages := 0
	for off < end {
		plain, n := decryptModuleSpan(t, data[off:], key, makeAAD(prefix, fileUnique, dataPageHeaderModule, rowGroup, column, int16(pages)))
		assertEncryptedHeaderMatchesThrift(t, plain, true)
		var header format.PageHeader
		if err := decodeEncryptedPageHeader(plain, &header); err != nil {
			t.Fatal(err)
		}
		off += int64(n) + int64(header.CompressedPageSize)
		pages++
		if pages > 100000 {
			t.Fatal("page walk did not reach the end of the column chunk")
		}
	}
	if off != end {
		t.Fatalf("walked to %d, column chunk ends at %d", off, end)
	}
	return pages
}

func assertEncryptedHeaderMatchesThrift(t *testing.T, plain []byte, dataPage bool) {
	t.Helper()
	var got format.PageHeader
	if err := decodeEncryptedPageHeader(plain, &got); err != nil {
		t.Fatalf("decodeEncryptedPageHeader: %v", err)
	}
	var want format.PageHeader
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, plain, &want); err != nil {
		t.Fatalf("thrift.Unmarshal: %v", err)
	}
	if dataPage {
		stats, ok := reflectedPageStats(want)
		if !ok || !statisticsRecorded(stats) {
			t.Fatalf("data page header has no statistics: %+v", want)
		}
		gotStats, _ := reflectedPageStats(got)
		if statisticsRecorded(gotStats) {
			t.Fatalf("hand-written decoder kept page statistics: %+v", gotStats)
		}
	}
	clearPageHeaderStats(&want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("header mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func reflectedPageStats(h format.PageHeader) (format.Statistics, bool) {
	switch {
	case h.DataPageHeader.Valid:
		return h.DataPageHeader.V.Statistics, true
	case h.DataPageHeaderV2.Valid:
		return h.DataPageHeaderV2.V.Statistics, true
	default:
		return format.Statistics{}, false
	}
}

func statisticsRecorded(s format.Statistics) bool {
	return s.NullCount != 0 || s.DistinctCount != 0 ||
		len(s.Min) != 0 || len(s.Max) != 0 ||
		len(s.MinValue) != 0 || len(s.MaxValue) != 0 ||
		s.IsMaxValueExact.Valid || s.IsMinValueExact.Valid ||
		s.NaNCount.Valid
}

func clearPageHeaderStats(h *format.PageHeader) {
	if h.DataPageHeader.Valid {
		h.DataPageHeader.V.Statistics = format.Statistics{}
	}
	if h.DataPageHeaderV2.Valid {
		h.DataPageHeaderV2.V.Statistics = format.Statistics{}
	}
}

func decryptFileModule(t *testing.T, data []byte, off int64, key, aad []byte) []byte {
	t.Helper()
	plain, err := decryptModule(key, aad, data[off:])
	if err != nil {
		t.Fatalf("decrypt module at %d: %v", off, err)
	}
	return plain
}

func decryptModuleSpan(t *testing.T, envelope, key, aad []byte) ([]byte, int) {
	t.Helper()
	if len(envelope) < 4 {
		t.Fatal("module shorter than a length prefix")
	}
	n := int(binary.LittleEndian.Uint32(envelope[:4]))
	total := 4 + n
	if n < encNonceSize+encTagSize || total > len(envelope) {
		t.Fatalf("module length %d does not fit in %d bytes", n, len(envelope))
	}
	plain, err := decryptModule(key, aad, envelope[:total])
	if err != nil {
		t.Fatal(err)
	}
	return plain, total
}

func spliceEncryptedModule(t *testing.T, file []byte, f *File, column int, offset int64, key, aad, plain []byte) []byte {
	t.Helper()
	env, err := encryptModule(key, aad, plain)
	if err != nil {
		t.Fatal(err)
	}
	meta := f.metadata.RowGroups[0].Columns[column].MetaData
	start := meta.DataPageOffset
	if meta.DictionaryPageOffset != 0 && meta.DictionaryPageOffset < start {
		start = meta.DictionaryPageOffset
	}
	chunkEnd := start + meta.TotalCompressedSize
	if offset < start || offset+int64(len(env)) > chunkEnd {
		t.Fatalf("replacement module [%d,%d) does not fit in column chunk [%d,%d)", offset, offset+int64(len(env)), start, chunkEnd)
	}
	out := bytes.Clone(file)
	copy(out[offset:], env)
	return out
}

func nestedPageHeaderTooDeep() []byte {
	var b []byte
	for range thriftcompact.MaxSkipDepth + 5 {
		b = append(b, byte(1<<4)|byte(thrift.STRUCT))
	}
	return b
}

func hugePageHeaderBinary() []byte {
	b := appendCompactFieldHeader(nil, 0, 20, thrift.BINARY)
	b = binary.AppendUvarint(b, math.MaxInt32)
	return append(b, 1, 2, 3)
}
