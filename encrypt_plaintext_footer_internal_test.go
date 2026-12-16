package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	geom "github.com/twpayne/go-geom"
)

// plaintextFooterColumnKeyConfig is the encrypted-footer column-key setup with
// the footer left as signed plaintext. secret and note use column keys.
// shared and tag use the footer key.
func plaintextFooterColumnKeyConfig() *EncryptionConfig {
	cfg := encryptedFooterColumnKeyConfig()
	cfg.EncryptedFooter = false
	cfg.FileIdentifier = []byte{0xC0, 0x1A, 0xE7, 0xA1, 0xD0, 0xF0, 0x07, 0x02}
	cfg.AadPrefix = []byte("plain-colkey")
	return cfg
}

func newPlaintextFooterColumnKeyWriter(t *testing.T, output io.Writer, bloom bloomPlacement, pageBuffer int, extra ...WriterOption) *GenericWriter[encryptedFooterColumnRow] {
	t.Helper()
	opts := []WriterOption{WithEncryption(plaintextFooterColumnKeyConfig())}
	if pageBuffer > 0 {
		opts = append(opts, PageBufferSize(pageBuffer))
	}
	if bloom != bloomNowhere {
		opts = append(opts, BloomFilters(
			SplitBlockFilter(10, "secret"),
			SplitBlockFilter(10, "shared"),
			SplitBlockFilter(10, "note"),
			SplitBlockFilter(10, "tag"),
		))
	}
	if bloom == bloomDeferred {
		opts = append(opts, DeferBloomFiltersWithBuffers(NewBufferPool()))
	}
	opts = append(opts, extra...)
	return NewGenericWriter[encryptedFooterColumnRow](output, opts...)
}

func writePlaintextFooterColumnKeyFile(t *testing.T, groups [][]encryptedFooterColumnRow, bloom bloomPlacement, pageBuffer int, extra ...WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := newPlaintextFooterColumnKeyWriter(t, &buf, bloom, pageBuffer, extra...)
	writeEncryptedFooterColumnKeyGroups(t, w, groups, pageBuffer > 0)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestPlaintextFooterColumnKeyRoundTrip writes plaintext-footer files and reads
// them back with the same keys. Zero-row flushes must not create a row group.
func TestPlaintextFooterColumnKeyRoundTrip(t *testing.T) {
	cases := []struct {
		name       string
		groups     [][]encryptedFooterColumnRow
		bloom      bloomPlacement
		pageBuffer int
		extra      []WriterOption
	}{
		{name: "zero rows", bloom: bloomNowhere},
		{name: "nil row group", groups: [][]encryptedFooterColumnRow{nil}, bloom: bloomNowhere},
		{name: "empty row group", groups: [][]encryptedFooterColumnRow{{}}, bloom: bloomInline},
		{name: "one null row", groups: [][]encryptedFooterColumnRow{oneNullRow(1)}, bloom: bloomNowhere},
		{name: "one present row", groups: [][]encryptedFooterColumnRow{onePresentRow(2)}, bloom: bloomDeferred},
		{name: "many mixed", groups: [][]encryptedFooterColumnRow{mixedNullGroup(3, 8)}, bloom: bloomInline},
		{
			name:       "many groups small pages",
			groups:     [][]encryptedFooterColumnRow{presentGroup(4, 6), mixedNullGroup(5, 5), nullOptionalGroup(6)},
			bloom:      bloomDeferred,
			pageBuffer: 32,
		},
		{name: "snappy", groups: [][]encryptedFooterColumnRow{presentGroup(7, 3)}, extra: []WriterOption{Compression(&Snappy)}},
		{name: "ctr pages", groups: [][]encryptedFooterColumnRow{onePresentRow(8)}, extra: []WriterOption{withPlaintextFooterCTR()}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := writePlaintextFooterColumnKeyFile(t, tc.groups, tc.bloom, tc.pageBuffer, tc.extra...)
			assertPlaintextFooterRoundTrip(t, data, tc.groups)
		})
	}

	t.Run("flush of zero rows then one row", func(t *testing.T) {
		var buf bytes.Buffer
		w := newPlaintextFooterColumnKeyWriter(t, &buf, bloomNowhere, 0)
		if _, err := w.Write(nil); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]encryptedFooterColumnRow{}); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		rows := onePresentRow(9)
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		assertPlaintextFooterRoundTrip(t, buf.Bytes(), [][]encryptedFooterColumnRow{rows})
	})
}

func withPlaintextFooterCTR() WriterOption {
	return writerOption(func(c *WriterConfig) {
		if c.Encryption != nil {
			c.Encryption.Algorithm = AES_GCM_CTR_V1
		}
	})
}

func assertPlaintextFooterRoundTrip(t *testing.T, data []byte, groups [][]encryptedFooterColumnRow) {
	t.Helper()
	if string(data[:4]) != "PAR1" || string(data[len(data)-4:]) != "PAR1" {
		t.Fatalf("magic = %q ... %q, want PAR1", data[:4], data[len(data)-4:])
	}
	if _, err := OpenFile(bytes.NewReader(data), int64(len(data))); err == nil {
		t.Fatal("opened a signed plaintext footer without keys")
	}
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(encryptedFooterFullKeys()))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if f.NumRows() != int64(columnKeyRowCount(groups)) {
		t.Fatalf("rows = %d, want %d", f.NumRows(), columnKeyRowCount(groups))
	}
	got := readColumnKeyRows(t, f)
	want := flattenColumnKeyRows(groups)
	if len(got) != len(want) {
		t.Fatalf("read %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Secret != want[i].Secret || got[i].Shared != want[i].Shared || !columnKeySameString(got[i].Note, want[i].Note) || !columnKeySameInt32(got[i].Tag, want[i].Tag) {
			t.Fatalf("row %d = {secret:%q shared:%d note:%v tag:%v}, want {secret:%q shared:%d note:%v tag:%v}",
				i, got[i].Secret, got[i].Shared, ptrString(got[i].Note), ptrInt32(got[i].Tag),
				want[i].Secret, want[i].Shared, ptrString(want[i].Note), ptrInt32(want[i].Tag))
		}
	}
}

// TestPlaintextFooterColumnMetadataLayout checks the footer ColumnChunk fields
// Encryption.md section 5.5 requires. meta_data is set for footer-key and
// column-key columns, without statistics or encoding stats. The full metadata
// is in encrypted_column_metadata.
func TestPlaintextFooterColumnMetadataLayout(t *testing.T) {
	cases := []struct {
		name       string
		groups     [][]encryptedFooterColumnRow
		bloom      bloomPlacement
		pageBuffer int
		extra      []WriterOption
	}{
		{name: "zero/bloom-off", bloom: bloomNowhere},
		{name: "zero/bloom-deferred", bloom: bloomDeferred},
		{name: "zero/empty-slice", groups: [][]encryptedFooterColumnRow{{}}, bloom: bloomInline},
		{name: "one/nulls/bloom-off", groups: [][]encryptedFooterColumnRow{oneNullRow(1)}, bloom: bloomNowhere},
		{name: "one/present/bloom-deferred", groups: [][]encryptedFooterColumnRow{onePresentRow(2)}, bloom: bloomDeferred},
		{name: "one/present/bloom-inline", groups: [][]encryptedFooterColumnRow{onePresentRow(3)}, bloom: bloomInline},
		{name: "many/mixed-nulls/bloom-off", groups: [][]encryptedFooterColumnRow{mixedNullGroup(4, 8)}, bloom: bloomNowhere},
		{
			name:       "many/groups/bloom-deferred/small-pages",
			groups:     [][]encryptedFooterColumnRow{presentGroup(5, 6), mixedNullGroup(6, 8), nullOptionalGroup(7)},
			bloom:      bloomDeferred,
			pageBuffer: 32,
		},
		{
			name:   "many/groups/bloom-inline",
			groups: [][]encryptedFooterColumnRow{mixedNullGroup(8, 5), nullOptionalGroup(9), presentGroup(10, 4)},
			bloom:  bloomInline,
		},
		{name: "snappy", groups: [][]encryptedFooterColumnRow{presentGroup(11, 3), oneNullRow(12)}, extra: []WriterOption{Compression(&Snappy)}},
		{name: "ctr pages", groups: [][]encryptedFooterColumnRow{mixedNullGroup(13, 4)}, extra: []WriterOption{withPlaintextFooterCTR()}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := writePlaintextFooterColumnKeyFile(t, tc.groups, tc.bloom, tc.pageBuffer, tc.extra...)
			assertPlaintextFooterLayout(t, data, tc.groups, tc.bloom)
			assertPlaintextFooterRoundTrip(t, data, tc.groups)
			if columnKeyRowCount(tc.groups) > 0 {
				assertPlaintextFooterOnlyReader(t, data, tc.groups)
			}
		})
	}
}

// TestPlaintextFooterColumnMetadataWriterReuse checks Reset between an empty
// file and a non-empty file. The next file must not keep the previous file's
// column metadata, including a deferred bloom offset sealed only at Close.
func TestPlaintextFooterColumnMetadataWriterReuse(t *testing.T) {
	steps := []struct {
		bloom  bloomPlacement
		groups [][][]encryptedFooterColumnRow
	}{
		{
			bloom: bloomDeferred,
			groups: [][][]encryptedFooterColumnRow{
				nil,
				{onePresentRow(1), mixedNullGroup(2, 4)},
				{nullOptionalGroup(3)},
			},
		},
		{
			bloom: bloomNowhere,
			groups: [][][]encryptedFooterColumnRow{
				{presentGroup(4, 5)},
				nil,
				{oneNullRow(5)},
			},
		},
		{
			bloom: bloomInline,
			groups: [][][]encryptedFooterColumnRow{
				{mixedNullGroup(6, 3)},
				{presentGroup(7, 2), onePresentRow(8)},
				nil,
			},
		},
	}
	for _, step := range steps {
		t.Run(step.bloom.String(), func(t *testing.T) {
			var (
				buf    bytes.Buffer
				w      *GenericWriter[encryptedFooterColumnRow]
				forbid []string
			)
			for _, groups := range step.groups {
				buf.Reset()
				if w == nil {
					w = newPlaintextFooterColumnKeyWriter(t, &buf, step.bloom, 0)
				} else {
					w.Reset(&buf)
				}
				writeEncryptedFooterColumnKeyGroups(t, w, groups, false)
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				data := bytes.Clone(buf.Bytes())
				assertPlaintextFooterLayout(t, data, groups, step.bloom)
				assertPlaintextFooterRoundTrip(t, data, groups)
				plain, _ := plaintextFooterAndSignature(t, data)
				for _, secret := range forbid {
					if bytes.Contains(plain, []byte(secret)) {
						t.Errorf("reset file footer still contains previous value %q", secret)
					}
				}
				forbid = append(forbid, columnKeyPlaintexts(groups)...)
			}
		})
	}
}

// TestPlaintextFooterKeepsFileMetadata checks fields that are not column
// statistics still round-trip through the plaintext footer encoding view:
// created_by, key-value metadata, column orders, and sorting columns.
func TestPlaintextFooterKeepsFileMetadata(t *testing.T) {
	data := writePlaintextFooterColumnKeyFile(t,
		[][]encryptedFooterColumnRow{onePresentRow(1), mixedNullGroup(2, 3)},
		bloomNowhere, 0,
		CreatedBy("app", "1", "abc"),
		KeyValueMetadata("k", "v"),
		SortingWriterConfig(SortingColumns(Ascending("shared"), Descending("tag"))),
	)
	assertPlaintextFooterLayout(t, data, [][]encryptedFooterColumnRow{onePresentRow(1), mixedNullGroup(2, 3)}, bloomNowhere)
	assertPlaintextFooterRoundTrip(t, data, [][]encryptedFooterColumnRow{onePresentRow(1), mixedNullGroup(2, 3)})
	plain, _ := plaintextFooterAndSignature(t, data)
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, plain, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.CreatedBy != "app version 1(build abc)" {
		t.Fatalf("created_by = %q", meta.CreatedBy)
	}
	if len(meta.KeyValueMetadata) != 1 || meta.KeyValueMetadata[0].Key != "k" || meta.KeyValueMetadata[0].Value != "v" {
		t.Fatalf("key_value_metadata = %+v", meta.KeyValueMetadata)
	}
	if len(meta.ColumnOrders) != 4 {
		t.Fatalf("column_orders = %d", len(meta.ColumnOrders))
	}
	if len(meta.RowGroups) != 2 {
		t.Fatalf("row groups = %d", len(meta.RowGroups))
	}
	for i, rg := range meta.RowGroups {
		if len(rg.SortingColumns) != 2 ||
			rg.SortingColumns[0].ColumnIdx != 1 || rg.SortingColumns[0].Descending ||
			rg.SortingColumns[1].ColumnIdx != 3 || !rg.SortingColumns[1].Descending {
			t.Fatalf("row group %d sorting columns = %+v", i, rg.SortingColumns)
		}
	}
}

// TestPlaintextFooterLegacyLayoutStillReads rebuilds the pre-fix footer, where
// every column has an empty meta_data and only encrypted_column_metadata, and
// checks the reader still returns the rows.
func TestPlaintextFooterLegacyLayoutStillReads(t *testing.T) {
	cases := []struct {
		name   string
		groups [][]encryptedFooterColumnRow
		bloom  bloomPlacement
	}{
		{name: "one row", groups: [][]encryptedFooterColumnRow{onePresentRow(1)}, bloom: bloomNowhere},
		{name: "many groups deferred bloom", groups: [][]encryptedFooterColumnRow{mixedNullGroup(2, 6), presentGroup(3, 3)}, bloom: bloomDeferred},
		{name: "inline bloom", groups: [][]encryptedFooterColumnRow{nullOptionalGroup(4)}, bloom: bloomInline},
		{name: "zero rows", bloom: bloomNowhere},
	}
	cfg := plaintextFooterColumnKeyConfig()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := writePlaintextFooterColumnKeyFile(t, tc.groups, tc.bloom, 0)
			legacy := plaintextFooterLegacyLayout(t, data, cfg)
			assertPlaintextFooterRoundTrip(t, legacy, tc.groups)
			if columnKeyRowCount(tc.groups) > 0 {
				assertPlaintextFooterOnlyReader(t, legacy, tc.groups)
				// The rebuilt footer is the old layout: meta_data is unset.
				probe := decodePlaintextFooterProbe(t, legacy)
				for i, rg := range probe.RowGroups {
					for j, c := range rg.Columns {
						if c.MetaData != nil {
							t.Errorf("row group %d column %d: legacy meta_data is set", i, j)
						}
						if len(c.EncryptedColumnMetadata) == 0 {
							t.Errorf("row group %d column %d: legacy encrypted_column_metadata is empty", i, j)
						}
					}
				}
			}
		})
	}
}

func plaintextFooterLegacyLayout(t *testing.T, data []byte, cfg *EncryptionConfig) []byte {
	t.Helper()
	plain, _ := plaintextFooterAndSignature(t, data)
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, plain, &meta); err != nil {
		t.Fatal(err)
	}
	for i := range meta.RowGroups {
		for j := range meta.RowGroups[i].Columns {
			meta.RowGroups[i].Columns[j].MetaData = format.ColumnMetaData{}
		}
	}
	encoded, err := thrift.Marshal(&thrift.CompactProtocol{}, &meta)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := signFooter(cfg.FooterKey, makeAAD(cfg.AadPrefix, cfg.FileIdentifier, footerModule), encoded)
	if err != nil {
		t.Fatal(err)
	}
	footerSize := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	footerStart := len(data) - 8 - int(footerSize)
	var out bytes.Buffer
	out.Write(data[:footerStart])
	out.Write(encoded)
	out.Write(sig)
	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(len(encoded)+len(sig)))
	copy(trailer[4:], "PAR1")
	out.Write(trailer[:])
	return out.Bytes()
}

func assertPlaintextFooterOnlyReader(t *testing.T, data []byte, groups [][]encryptedFooterColumnRow) {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(footerOnlyColumnKeys{footer: encryptedFooterColumnKeyFooter}))
	if err != nil {
		t.Fatalf("footer-only open: %v", err)
	}
	visible := readVisibleRows(t, f)
	want := visibleRows(groups)
	if len(visible) != len(want) {
		t.Fatalf("footer-only rows = %d, want %d", len(visible), len(want))
	}
	for i := range want {
		if visible[i].Shared != want[i].Shared || !columnKeySameInt32(visible[i].Tag, want[i].Tag) {
			t.Errorf("footer-only row %d = {shared:%d tag:%v}, want {shared:%d tag:%v}", i, visible[i].Shared, ptrInt32(visible[i].Tag), want[i].Shared, ptrInt32(want[i].Tag))
		}
	}
	full := NewGenericReader[encryptedFooterColumnRow](f)
	defer full.Close()
	_, err = full.Read(make([]encryptedFooterColumnRow, 4))
	if !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("footer-only read of column-key values: %v, want ErrKeyNotFound", err)
	}
}

type plainFooterProbe struct {
	Version             int32                               `thrift:"1,required"`
	Schema              thrift.Slice[format.SchemaElement]  `thrift:"2,required"`
	NumRows             int64                               `thrift:"3,required"`
	RowGroups           thrift.Slice[plainFooterProbeGroup] `thrift:"4,required"`
	CreatedBy           string                              `thrift:"6,optional"`
	ColumnOrders        thrift.Slice[format.ColumnOrder]    `thrift:"7,optional"`
	EncryptionAlgorithm format.EncryptionAlgorithm          `thrift:"8,optional"`
}

type plainFooterProbeGroup struct {
	Columns             thrift.Slice[plainFooterProbeChunk] `thrift:"1,required"`
	TotalByteSize       int64                               `thrift:"2,required"`
	NumRows             int64                               `thrift:"3,required"`
	TotalCompressedSize int64                               `thrift:"6,optional"`
	Ordinal             int16                               `thrift:"7,optional"`
}

type plainFooterProbeChunk struct {
	FileOffset              int64                       `thrift:"2,required"`
	MetaData                *plainFooterProbeMeta       `thrift:"3,optional"`
	OffsetIndexOffset       int64                       `thrift:"4,optional"`
	OffsetIndexLength       int32                       `thrift:"5,optional"`
	ColumnIndexOffset       int64                       `thrift:"6,optional"`
	ColumnIndexLength       int32                       `thrift:"7,optional"`
	CryptoMetadata          format.ColumnCryptoMetaData `thrift:"8,optional"`
	EncryptedColumnMetadata []byte                      `thrift:"9,optional"`
}

type plainFooterProbeMeta struct {
	Type                  format.Type                            `thrift:"1,required"`
	Encoding              thrift.Slice[format.Encoding]          `thrift:"2,required"`
	PathInSchema          thrift.Slice[string]                   `thrift:"3,required"`
	Codec                 format.CompressionCodec                `thrift:"4,required"`
	NumValues             int64                                  `thrift:"5,required"`
	TotalUncompressedSize int64                                  `thrift:"6,required"`
	TotalCompressedSize   int64                                  `thrift:"7,required"`
	DataPageOffset        int64                                  `thrift:"9,required"`
	DictionaryPageOffset  int64                                  `thrift:"11,optional"`
	Statistics            *format.Statistics                     `thrift:"12,optional"`
	EncodingStats         thrift.Slice[format.PageEncodingStats] `thrift:"13,optional"`
	BloomFilterOffset     int64                                  `thrift:"14,optional"`
	BloomFilterLength     int32                                  `thrift:"15,optional"`
	SizeStatistics        *format.SizeStatistics                 `thrift:"16,optional"`
	GeospatialStatistics  *format.GeospatialStatistics           `thrift:"17,optional"`
}

func decodePlaintextFooterProbe(t *testing.T, data []byte) plainFooterProbe {
	t.Helper()
	plain, _ := plaintextFooterAndSignature(t, data)
	var probe plainFooterProbe
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, plain, &probe); err != nil {
		t.Fatal(err)
	}
	return probe
}

func assertPlaintextFooterLayout(t *testing.T, data []byte, groups [][]encryptedFooterColumnRow, bloom bloomPlacement) {
	t.Helper()
	if string(data[:4]) != "PAR1" || string(data[len(data)-4:]) != "PAR1" {
		t.Fatalf("magic = %q ... %q, want PAR1", data[:4], data[len(data)-4:])
	}
	cfg := plaintextFooterColumnKeyConfig()
	probe := decodePlaintextFooterProbe(t, data)
	if probe.CreatedBy == "" {
		t.Error("created_by is empty")
	}
	if probe.EncryptionAlgorithm.Value == nil {
		t.Fatal("encryption_algorithm is unset")
	}
	if len(probe.ColumnOrders) != len(encryptedFooterColumnSpecs()) {
		t.Errorf("column_orders = %d, want %d", len(probe.ColumnOrders), len(encryptedFooterColumnSpecs()))
	}
	wantRows := columnKeyRowCount(groups)
	if probe.NumRows != int64(wantRows) {
		t.Fatalf("footer rows = %d, want %d", probe.NumRows, wantRows)
	}
	nonEmpty := nonEmptyGroups(groups)
	if len(probe.RowGroups) != len(nonEmpty) {
		t.Fatalf("row groups = %d, want %d", len(probe.RowGroups), len(nonEmpty))
	}
	if wantRows == 0 {
		return
	}
	secrets := columnKeyPlaintexts(groups)
	footerSize := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	footerAt := int64(len(data) - 8 - int(footerSize))
	plain, _ := plaintextFooterAndSignature(t, data)
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(encryptedFooterFullKeys()))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	specs := encryptedFooterColumnSpecs()
	for i, rg := range probe.RowGroups {
		rows := nonEmpty[i]
		if rg.Ordinal != int16(i) {
			t.Errorf("row group %d ordinal = %d", i, rg.Ordinal)
		}
		if rg.NumRows != int64(len(rows)) || rg.TotalByteSize == 0 || rg.TotalCompressedSize == 0 {
			t.Errorf("row group %d rows=%d byte size=%d compressed=%d", i, rg.NumRows, rg.TotalByteSize, rg.TotalCompressedSize)
		}
		if len(rg.Columns) != len(specs) {
			t.Fatalf("row group %d columns = %d, want %d", i, len(rg.Columns), len(specs))
		}
		for j, spec := range specs {
			chunk := rg.Columns[j]
			assertPlaintextFooterChunk(t, plain, chunk, spec, rows, bloom, int16(i), int16(j), footerAt, cfg, secrets, &f.Metadata().RowGroups[i].Columns[j].MetaData)
		}
	}
}

func nonEmptyGroups(groups [][]encryptedFooterColumnRow) [][]encryptedFooterColumnRow {
	var out [][]encryptedFooterColumnRow
	for _, g := range groups {
		if len(g) > 0 {
			out = append(out, g)
		}
	}
	return out
}

func assertPlaintextFooterChunk(t *testing.T, footer []byte, chunk plainFooterProbeChunk, spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow, bloom bloomPlacement, rowGroup, column int16, footerAt int64, cfg *EncryptionConfig, secrets []string, restored *format.ColumnMetaData) {
	t.Helper()
	if chunk.MetaData == nil {
		t.Fatalf("row group %d column %s: meta_data is unset", rowGroup, spec.path)
	}
	meta := chunk.MetaData
	if meta.Statistics != nil {
		t.Errorf("row group %d column %s: plaintext statistics are set (%+v)", rowGroup, spec.path, meta.Statistics)
	}
	if meta.EncodingStats != nil {
		t.Errorf("row group %d column %s: plaintext encoding stats are set (%+v)", rowGroup, spec.path, meta.EncodingStats)
	}
	if meta.GeospatialStatistics != nil {
		t.Errorf("row group %d column %s: plaintext geospatial statistics are set (%+v)", rowGroup, spec.path, meta.GeospatialStatistics)
	}
	if meta.SizeStatistics != nil {
		t.Errorf("row group %d column %s: plaintext size statistics are set (%+v)", rowGroup, spec.path, meta.SizeStatistics)
	}
	if columnPathString(meta.PathInSchema) != spec.path || meta.Type != spec.typ {
		t.Errorf("row group %d column %s: path=%v type=%v", rowGroup, spec.path, meta.PathInSchema, meta.Type)
	}
	if meta.NumValues != int64(len(rows)) || meta.DataPageOffset <= 0 || meta.TotalCompressedSize <= 0 || meta.TotalUncompressedSize <= 0 || len(meta.Encoding) == 0 {
		t.Errorf("row group %d column %s: values=%d data offset=%d compressed=%d uncompressed=%d encodings=%v",
			rowGroup, spec.path, meta.NumValues, meta.DataPageOffset, meta.TotalCompressedSize, meta.TotalUncompressedSize, meta.Encoding)
	}
	if spec.columnKey {
		crypto, ok := chunk.CryptoMetadata.Value.(*format.EncryptionWithColumnKey)
		if !ok || columnPathString(crypto.PathInSchema) != spec.path {
			t.Errorf("row group %d column %s: crypto = %T %+v", rowGroup, spec.path, chunk.CryptoMetadata.Value, crypto)
		}
	} else if _, ok := chunk.CryptoMetadata.Value.(*format.EncryptionWithFooterKey); !ok {
		t.Errorf("row group %d column %s: crypto = %T, want footer key", rowGroup, spec.path, chunk.CryptoMetadata.Value)
	}
	if len(chunk.EncryptedColumnMetadata) == 0 {
		t.Fatalf("row group %d column %s: encrypted_column_metadata is empty", rowGroup, spec.path)
	}
	assertExactEnvelope(t, chunk.EncryptedColumnMetadata, "column metadata")
	key := cfg.FooterKey
	if spec.columnKey {
		key = spec.key
	}
	full := decryptPlainColumnMetadata(t, chunk.EncryptedColumnMetadata, key, cfg.AadPrefix, cfg.FileIdentifier, rowGroup, column)
	if err := sameColumnPayload(*restored, full, true); err != nil || restored.BloomFilterOffset != full.BloomFilterOffset || restored.DictionaryPageOffset != full.DictionaryPageOffset || restored.DataPageOffset != full.DataPageOffset || !reflect.DeepEqual(restored.GeospatialStatistics, full.GeospatialStatistics) {
		t.Errorf("row group %d column %s: reader metadata differs from sealed metadata: %v (bloom %d/%d dict %d/%d data %d/%d)",
			rowGroup, spec.path, err, restored.BloomFilterOffset, full.BloomFilterOffset, restored.DictionaryPageOffset, full.DictionaryPageOffset, restored.DataPageOffset, full.DataPageOffset)
	}
	if full.NumValues != meta.NumValues || full.Type != meta.Type || full.Codec != meta.Codec ||
		full.DataPageOffset != meta.DataPageOffset || full.DictionaryPageOffset != meta.DictionaryPageOffset ||
		full.TotalCompressedSize != meta.TotalCompressedSize || full.TotalUncompressedSize != meta.TotalUncompressedSize ||
		!reflect.DeepEqual([]string(full.PathInSchema), []string(meta.PathInSchema)) ||
		!reflect.DeepEqual([]format.Encoding(full.Encoding), []format.Encoding(meta.Encoding)) {
		t.Errorf("row group %d column %s: plaintext meta does not match the sealed metadata (plain type=%v codec=%v values=%d enc=%v; full type=%v codec=%v values=%d enc=%v dict=%d/%d data=%d/%d)",
			rowGroup, spec.path,
			meta.Type, meta.Codec, meta.NumValues, meta.Encoding,
			full.Type, full.Codec, full.NumValues, full.Encoding,
			meta.DictionaryPageOffset, full.DictionaryPageOffset, meta.DataPageOffset, full.DataPageOffset)
	}
	if !reflect.DeepEqual(restored.SizeStatistics, full.SizeStatistics) {
		t.Errorf("row group %d column %s: reader size statistics %+v, sealed %+v", rowGroup, spec.path, restored.SizeStatistics, full.SizeStatistics)
	}
	if len(full.EncodingStats) == 0 {
		t.Errorf("row group %d column %s: sealed metadata has no encoding stats", rowGroup, spec.path)
	}
	if !columnMetadataHasSensitiveStats(full) {
		t.Errorf("row group %d column %s: sealed metadata has no statistics (nulls=%d min=%d max=%d)", rowGroup, spec.path, full.Statistics.NullCount, len(full.Statistics.MinValue), len(full.Statistics.MaxValue))
	}
	if full.BloomFilterOffset != meta.BloomFilterOffset || full.BloomFilterLength != meta.BloomFilterLength {
		t.Errorf("row group %d column %s: sealed bloom %d/%d, plaintext %d/%d", rowGroup, spec.path, full.BloomFilterOffset, full.BloomFilterLength, meta.BloomFilterOffset, meta.BloomFilterLength)
	}
	if bloom == bloomNowhere {
		if meta.BloomFilterOffset != 0 || meta.BloomFilterLength != 0 || full.BloomFilterOffset != 0 || full.BloomFilterLength != 0 {
			t.Errorf("row group %d column %s: bloom offset plain %d/%d sealed %d/%d, want none", rowGroup, spec.path, meta.BloomFilterOffset, meta.BloomFilterLength, full.BloomFilterOffset, full.BloomFilterLength)
		}
	} else if meta.BloomFilterOffset <= 0 || meta.BloomFilterLength <= 0 || meta.BloomFilterOffset != full.BloomFilterOffset || meta.BloomFilterLength != full.BloomFilterLength {
		t.Errorf("row group %d column %s: bloom plain %d/%d sealed %d/%d", rowGroup, spec.path, meta.BloomFilterOffset, meta.BloomFilterLength, full.BloomFilterOffset, full.BloomFilterLength)
	}
	if chunk.ColumnIndexOffset <= 0 || chunk.ColumnIndexLength <= 0 || chunk.OffsetIndexOffset <= 0 || chunk.OffsetIndexLength <= 0 {
		t.Errorf("row group %d column %s: index offsets column %d/%d offset %d/%d", rowGroup, spec.path, chunk.ColumnIndexOffset, chunk.ColumnIndexLength, chunk.OffsetIndexOffset, chunk.OffsetIndexLength)
	} else if chunk.ColumnIndexOffset+int64(chunk.ColumnIndexLength) > footerAt || chunk.OffsetIndexOffset+int64(chunk.OffsetIndexLength) > footerAt {
		t.Errorf("row group %d column %s: index overlaps footer at %d", rowGroup, spec.path, footerAt)
	}
	wrong := bytes.Repeat([]byte{0xEE}, 16)
	aad := makeAAD(cfg.AadPrefix, cfg.FileIdentifier, columnMetaDataModule, rowGroup, column)
	if _, err := decryptModule(wrong, aad, chunk.EncryptedColumnMetadata); err == nil {
		t.Errorf("row group %d column %s: wrong key decrypted column metadata", rowGroup, spec.path)
	}
	other := cfg.FooterKey
	if !spec.columnKey {
		other = encryptedFooterColumnKeySecret
	}
	if bytes.Equal(other, key) {
		t.Fatalf("row group %d column %s: test keys are not distinct", rowGroup, spec.path)
	}
	if _, err := decryptModule(other, aad, chunk.EncryptedColumnMetadata); err == nil {
		t.Errorf("row group %d column %s: the other column's key decrypted column metadata", rowGroup, spec.path)
	}
	if _, err := decryptModule(key, makeAAD(cfg.AadPrefix, cfg.FileIdentifier, columnMetaDataModule, rowGroup, column+1), chunk.EncryptedColumnMetadata); err == nil {
		t.Errorf("row group %d column %s: wrong column ordinal decrypted column metadata", rowGroup, spec.path)
	}
	if _, err := decryptModule(key, makeAAD(nil, cfg.FileIdentifier, columnMetaDataModule, rowGroup, column), chunk.EncryptedColumnMetadata); err == nil {
		t.Errorf("row group %d column %s: missing AAD prefix decrypted column metadata", rowGroup, spec.path)
	}
	// Statistics bytes of the sealed metadata must not also sit in the plaintext
	// footer outside the encrypted blob. Drop the blob and search the rest.
	redacted := bytes.ReplaceAll(footer, chunk.EncryptedColumnMetadata, nil)
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if bytes.Contains(redacted, []byte(secret)) {
			t.Errorf("row group %d column %s: plaintext footer contains %q", rowGroup, spec.path, secret)
		}
	}
}

func columnMetadataHasSensitiveStats(meta format.ColumnMetaData) bool {
	s := meta.Statistics
	return s.NullCount > 0 || len(s.MinValue) > 0 || len(s.MaxValue) > 0 || len(s.Min) > 0 || len(s.Max) > 0
}

// TestPlaintextFooterViewMatchesFileMetaData keeps the plaintext-footer
// encoding types aligned with format.FileMetaData. Statistics is the one
// tag that differs: the view drops writezero so a zero value is omitted.
func TestPlaintextFooterViewMatchesFileMetaData(t *testing.T) {
	assertThriftTwin(t, reflect.TypeFor[format.FileMetaData](), reflect.TypeFor[plaintextFooterFileMeta](), map[string]reflect.Type{
		"RowGroups": reflect.TypeFor[thrift.Slice[plaintextFooterRowGroup]](),
	})
	assertThriftTwin(t, reflect.TypeFor[format.RowGroup](), reflect.TypeFor[plaintextFooterRowGroup](), map[string]reflect.Type{
		"Columns": reflect.TypeFor[thrift.Slice[plaintextFooterColumnChunk]](),
	})
	assertThriftTwin(t, reflect.TypeFor[format.ColumnChunk](), reflect.TypeFor[plaintextFooterColumnChunk](), map[string]reflect.Type{
		"MetaData": reflect.TypeFor[plaintextFooterColumnMeta](),
	})
	assertThriftTwin(t, reflect.TypeFor[format.ColumnMetaData](), reflect.TypeFor[plaintextFooterColumnMeta](), nil)
}

func assertThriftTwin(t *testing.T, formatType, viewType reflect.Type, subs map[string]reflect.Type) {
	t.Helper()
	ff := thriftFields(formatType)
	vf := thriftFields(viewType)
	if len(ff) != len(vf) {
		t.Fatalf("%s has %d thrift fields, %s has %d", formatType, len(ff), viewType, len(vf))
	}
	for name, field := range ff {
		view, ok := vf[name]
		if !ok {
			t.Fatalf("%s.%s is missing from %s", formatType, name, viewType)
		}
		wantTag := field.tag
		if formatType == reflect.TypeFor[format.ColumnMetaData]() && name == "Statistics" {
			wantTag = "12,optional"
		}
		if view.tag != wantTag {
			t.Fatalf("%s.%s tag %q, view tag %q", formatType, name, wantTag, view.tag)
		}
		if sub, ok := subs[name]; ok {
			if view.typ != sub {
				t.Fatalf("%s.%s view type %s, want %s", formatType, name, view.typ, sub)
			}
			continue
		}
		if field.typ != view.typ {
			t.Fatalf("%s.%s type %s, view type %s", formatType, name, field.typ, view.typ)
		}
	}
}

type thriftFieldInfo struct {
	tag string
	typ reflect.Type
}

func thriftFields(t reflect.Type) map[string]thriftFieldInfo {
	out := make(map[string]thriftFieldInfo, t.NumField())
	for f := range t.Fields() {
		tag := f.Tag.Get("thrift")
		if tag == "" {
			continue
		}
		out[f.Name] = thriftFieldInfo{tag: tag, typ: f.Type}
	}
	return out
}

// TestPlaintextFooterViewOmitsZeroStatistics checks the thrift tag itself.
// A zero Statistics or a nil EncodingStats is absent. A non-zero value is written.
func TestPlaintextFooterViewOmitsZeroStatistics(t *testing.T) {
	meta := plaintextFooterColumnMeta{
		Type:                  format.Int64,
		Encoding:              thrift.Slice[format.Encoding]{format.Plain},
		PathInSchema:          thrift.Slice[string]{"shared"},
		NumValues:             2,
		DataPageOffset:        4,
		TotalUncompressedSize: 8,
		TotalCompressedSize:   8,
		Statistics:            format.Statistics{NullCount: 1, MinValue: []byte{1}, MaxValue: []byte{2}},
		EncodingStats: thrift.Slice[format.PageEncodingStats]{{
			PageType: format.DataPage,
			Encoding: format.Plain,
			Count:    1,
		}},
		GeospatialStatistics: format.GeospatialStatistics{
			BBox:            format.BoundingBox{XMin: 10, XMax: 30, YMin: 20, YMax: 40},
			GeoSpatialTypes: thrift.Slice[int32]{1},
		},
	}
	probe := decodeColumnMetaProbe(t, meta)
	if probe.Statistics == nil || probe.Statistics.NullCount != 1 || len(probe.EncodingStats) != 1 {
		t.Fatalf("non-zero statistics were omitted: %+v encoding stats %v", probe.Statistics, probe.EncodingStats)
	}
	if probe.GeospatialStatistics == nil || probe.GeospatialStatistics.BBox.XMin != 10 || probe.GeospatialStatistics.BBox.YMax != 40 {
		t.Fatalf("non-zero geospatial statistics were omitted: %+v", probe.GeospatialStatistics)
	}
	meta.Statistics = format.Statistics{}
	meta.EncodingStats = nil
	meta.GeospatialStatistics = format.GeospatialStatistics{}
	probe = decodeColumnMetaProbe(t, meta)
	if probe.Statistics != nil {
		t.Fatalf("zero statistics were written: %+v", probe.Statistics)
	}
	if probe.EncodingStats != nil {
		t.Fatalf("nil encoding stats were written: %+v", probe.EncodingStats)
	}
	if probe.GeospatialStatistics != nil {
		t.Fatalf("zero geospatial statistics were written: %+v", probe.GeospatialStatistics)
	}
	if probe.NumValues != 2 || probe.DataPageOffset != 4 {
		t.Fatalf("offsets did not survive redaction: %+v", probe)
	}
}

func decodeColumnMetaProbe(t *testing.T, meta plaintextFooterColumnMeta) plainFooterProbeMeta {
	t.Helper()
	encoded, err := thrift.Marshal(&thrift.CompactProtocol{}, &meta)
	if err != nil {
		t.Fatal(err)
	}
	var probe plainFooterProbeMeta
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, encoded, &probe); err != nil {
		t.Fatal(err)
	}
	return probe
}

// geoPlainRow is a geometry column plus a footer-key id. Geom is optional so
// an all-null group is distinct from a group that has coordinates.
type geoPlainRow struct {
	ID   int64  `parquet:"id"`
	Geom geom.T `parquet:"geom,optional,geometry(OGC:CRS84)"`
}

func geoPoint(x, y float64) geom.T {
	return geom.NewPointFlat(geom.XY, []float64{x, y})
}

type geoPlainKeys struct {
	footer  []byte
	columns map[string][]byte
}

func (k geoPlainKeys) FooterKey([]byte) ([]byte, error) { return k.footer, nil }

func (k geoPlainKeys) ColumnKey(path []string, _ []byte) ([]byte, error) {
	if key, ok := k.columns[columnPathString(path)]; ok {
		return key, nil
	}
	return nil, fmt.Errorf("column key withheld for %s: %w", columnPathString(path), ErrKeyNotFound)
}

// TestPlaintextFooterRedactsGeospatialStatistics checks that a geometry
// column's bounding box is not in the plaintext footer. The sealed metadata
// still has it, and OpenFile restores it. Zero rows write no column chunk.
// One row, many rows, nulls, a footer-key geometry column, and a deferred
// bloom filter are covered.
func TestPlaintextFooterRedactsGeospatialStatistics(t *testing.T) {
	footerKey := bytes.Repeat([]byte{0x51}, 16)
	geomKey := bytes.Repeat([]byte{0x52}, 16)
	fileID := []byte{0xC0, 0x1A, 0xE7, 0xA1, 0xD0, 0xF0, 0x07, 0x03}
	prefix := []byte("plain-geo")

	cases := []struct {
		name      string
		columnKey bool
		groups    [][]geoPlainRow
		deferred  bool
	}{
		{name: "zero rows", columnKey: true},
		{name: "empty slice", columnKey: true, groups: [][]geoPlainRow{{}}},
		{name: "one point column key", columnKey: true, groups: [][]geoPlainRow{{{ID: 1, Geom: geoPoint(10, 20)}}}},
		{name: "one point footer key", columnKey: false, groups: [][]geoPlainRow{{{ID: 1, Geom: geoPoint(10, 20)}}}},
		{name: "one null", columnKey: true, groups: [][]geoPlainRow{{{ID: 1}}}},
		{
			name:      "many groups column key deferred bloom",
			columnKey: true,
			deferred:  true,
			groups: [][]geoPlainRow{
				{{ID: 1, Geom: geoPoint(10, 20)}, {ID: 2, Geom: geoPoint(30, 40)}},
				{{ID: 3}, {ID: 4, Geom: geoPoint(-5, 7)}},
			},
		},
		{
			name:      "many footer key",
			columnKey: false,
			groups: [][]geoPlainRow{
				{{ID: 1, Geom: geoPoint(1, 2)}, {ID: 2, Geom: geoPoint(3, 4)}, {ID: 3, Geom: geoPoint(8, 9)}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &EncryptionConfig{
				FooterKey:       footerKey,
				EncryptedFooter: false,
				FileIdentifier:  fileID,
				AadPrefix:       prefix,
			}
			keys := geoPlainKeys{footer: footerKey}
			if tc.columnKey {
				cfg.ColumnKeys = map[string][]byte{"geom": geomKey}
				keys.columns = cfg.ColumnKeys
			}
			var buf bytes.Buffer
			opts := []WriterOption{WithEncryption(cfg)}
			if tc.deferred {
				opts = append(opts,
					BloomFilters(SplitBlockFilter(10, "id"), SplitBlockFilter(10, "geom")),
					DeferBloomFiltersWithBuffers(NewBufferPool()),
				)
			}
			w := NewGenericWriter[geoPlainRow](&buf, opts...)
			for i, rows := range tc.groups {
				if _, err := w.Write(rows); err != nil {
					t.Fatal(err)
				}
				if i+1 < len(tc.groups) {
					if err := w.Flush(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			data := buf.Bytes()
			assertGeoPlainFooter(t, data, cfg, keys, tc.groups)
		})
	}
}

func assertGeoPlainFooter(t *testing.T, data []byte, cfg *EncryptionConfig, keys geoPlainKeys, groups [][]geoPlainRow) {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(keys))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	var want []geoPlainRow
	var nonEmpty [][]geoPlainRow
	for _, g := range groups {
		if len(g) == 0 {
			continue
		}
		nonEmpty = append(nonEmpty, g)
		want = append(want, g...)
	}
	if f.NumRows() != int64(len(want)) {
		t.Fatalf("rows = %d, want %d", f.NumRows(), len(want))
	}
	got := readGeoPlainRows(t, f)
	if len(got) != len(want) {
		t.Fatalf("read %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID || !sameGeo(got[i].Geom, want[i].Geom) {
			t.Fatalf("row %d = {id:%d geom:%v}, want {id:%d geom:%v}", i, got[i].ID, got[i].Geom, want[i].ID, want[i].Geom)
		}
	}
	probe := decodePlaintextFooterProbe(t, data)
	if len(probe.RowGroups) != len(nonEmpty) {
		t.Fatalf("row groups = %d, want %d", len(probe.RowGroups), len(nonEmpty))
	}
	plain, _ := plaintextFooterAndSignature(t, data)
	redacted := append([]byte(nil), plain...)
	for i, rg := range probe.RowGroups {
		if len(rg.Columns) != 2 {
			t.Fatalf("row group %d columns = %d", i, len(rg.Columns))
		}
		for j, column := range rg.Columns {
			redacted = bytes.ReplaceAll(redacted, column.EncryptedColumnMetadata, nil)
			if column.MetaData == nil {
				t.Fatalf("row group %d column %d: meta_data is unset", i, j)
			}
			if column.MetaData.GeospatialStatistics != nil || column.MetaData.Statistics != nil || column.MetaData.SizeStatistics != nil {
				t.Errorf("row group %d column %d: plaintext sensitive stats geo=%+v stats=%+v", i, j, column.MetaData.GeospatialStatistics, column.MetaData.Statistics)
			}
			key := cfg.FooterKey
			if _, ok := column.CryptoMetadata.Value.(*format.EncryptionWithColumnKey); ok {
				key = cfg.ColumnKeys["geom"]
			}
			full := decryptPlainColumnMetadata(t, column.EncryptedColumnMetadata, key, cfg.AadPrefix, cfg.FileIdentifier, int16(i), int16(j))
			restored := f.Metadata().RowGroups[i].Columns[j].MetaData
			if !reflect.DeepEqual(restored.GeospatialStatistics, full.GeospatialStatistics) {
				t.Errorf("row group %d column %d: reader geospatial %+v, sealed %+v", i, j, restored.GeospatialStatistics, full.GeospatialStatistics)
			}
			if j != 1 {
				continue
			}
			bbox := bboxOf(nonEmpty[i])
			gotBox := full.GeospatialStatistics.BBox
			if bbox == nil {
				if gotBox.XMin != 0 || gotBox.XMax != 0 || gotBox.YMin != 0 || gotBox.YMax != 0 || len(full.GeospatialStatistics.GeoSpatialTypes) != 0 {
					t.Errorf("row group %d all-null geometry sealed bbox %+v types %v", i, gotBox, full.GeospatialStatistics.GeoSpatialTypes)
				}
				continue
			}
			if gotBox.XMin != bbox[0] || gotBox.XMax != bbox[1] || gotBox.YMin != bbox[2] || gotBox.YMax != bbox[3] {
				t.Errorf("row group %d sealed bbox %+v, want %v", i, gotBox, bbox)
			}
			if len(full.GeospatialStatistics.GeoSpatialTypes) != 1 || full.GeospatialStatistics.GeoSpatialTypes[0] != 1 {
				t.Errorf("row group %d geospatial types %v, want [1]", i, full.GeospatialStatistics.GeoSpatialTypes)
			}
		}
	}
	for _, rows := range nonEmpty {
		for _, row := range rows {
			if row.Geom == nil {
				continue
			}
			for _, coord := range row.Geom.FlatCoords() {
				var le [8]byte
				binary.LittleEndian.PutUint64(le[:], math.Float64bits(coord))
				if bytes.Contains(redacted, le[:]) {
					t.Errorf("plaintext footer contains coordinate %v", coord)
				}
			}
		}
	}
}

func bboxOf(rows []geoPlainRow) *[4]float64 {
	var box [4]float64
	seen := false
	for _, row := range rows {
		if row.Geom == nil {
			continue
		}
		coords := row.Geom.FlatCoords()
		for i := 0; i+1 < len(coords); i += 2 {
			x, y := coords[i], coords[i+1]
			if !seen {
				box = [4]float64{x, x, y, y}
				seen = true
				continue
			}
			if x < box[0] {
				box[0] = x
			}
			if x > box[1] {
				box[1] = x
			}
			if y < box[2] {
				box[2] = y
			}
			if y > box[3] {
				box[3] = y
			}
		}
	}
	if !seen {
		return nil
	}
	return &box
}

func sameGeo(a, b geom.T) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Layout() == b.Layout() && reflect.DeepEqual(a.FlatCoords(), b.FlatCoords())
}

func readGeoPlainRows(t *testing.T, f *File) []geoPlainRow {
	t.Helper()
	r := NewGenericReader[geoPlainRow](f)
	defer r.Close()
	var out []geoPlainRow
	buf := make([]geoPlainRow, 4)
	for {
		n, err := r.Read(buf)
		for _, row := range buf[:n] {
			out = append(out, row)
		}
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
	}
}

func decryptPlainColumnMetadata(t *testing.T, blob, key, prefix, fileID []byte, rowGroup, column int16) format.ColumnMetaData {
	t.Helper()
	aad := makeAAD(prefix, fileID, columnMetaDataModule, rowGroup, column)
	plain, err := decryptModule(key, aad, blob)
	if err != nil {
		t.Fatalf("decrypt column metadata rg %d col %d: %v", rowGroup, column, err)
	}
	var meta format.ColumnMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, plain, &meta); err != nil {
		t.Fatalf("decode column metadata rg %d col %d: %v", rowGroup, column, err)
	}
	return meta
}

// TestPlaintextFooterRedactionClassifiesFields fails when a field is added to
// format.ColumnMetaData and not named as kept or stripped. A kept field that
// redactPlaintextColumnMeta does not copy, or a stripped field that it copies,
// fails the second half.
func TestPlaintextFooterRedactionClassifiesFields(t *testing.T) {
	typ := reflect.TypeFor[format.ColumnMetaData]()
	var names []string
	for f := range typ.Fields() {
		if f.Tag.Get("thrift") == "" {
			continue
		}
		names = append(names, f.Name)
	}
	class := map[string]bool{}
	for _, name := range plaintextFooterKeptFields {
		if _, ok := class[name]; ok {
			t.Fatalf("duplicate classification of %s", name)
		}
		class[name] = true
	}
	for _, name := range plaintextFooterStrippedFields {
		if _, ok := class[name]; ok {
			t.Fatalf("%s is both kept and stripped", name)
		}
		class[name] = false
	}
	for _, name := range names {
		if _, ok := class[name]; !ok {
			t.Errorf("ColumnMetaData.%s is not classified as kept or stripped", name)
		}
	}
	for name := range class {
		found := slices.Contains(names, name)
		if !found {
			t.Errorf("classified field %s is not a thrift field of ColumnMetaData", name)
		}
	}

	in := format.ColumnMetaData{
		Type:                  format.ByteArray,
		Encoding:              thrift.Slice[format.Encoding]{format.Plain, format.RLE},
		PathInSchema:          thrift.Slice[string]{"note"},
		Codec:                 format.Snappy,
		NumValues:             4,
		TotalUncompressedSize: 40,
		TotalCompressedSize:   20,
		KeyValueMetadata:      thrift.Slice[format.KeyValue]{{Key: "k", Value: "v"}},
		DataPageOffset:        12,
		IndexPageOffset:       8,
		DictionaryPageOffset:  4,
		Statistics:            format.Statistics{NullCount: 1, MinValue: []byte("a"), MaxValue: []byte("z")},
		EncodingStats: thrift.Slice[format.PageEncodingStats]{{
			PageType: format.DataPage, Encoding: format.Plain, Count: 1,
		}},
		BloomFilterOffset: 100,
		BloomFilterLength: 32,
		SizeStatistics: format.SizeStatistics{
			UnencodedByteArrayDataBytes: 9,
			DefinitionLevelHistogram:    thrift.Slice[int64]{1, 3},
		},
		GeospatialStatistics: format.GeospatialStatistics{
			BBox:            format.BoundingBox{XMin: 1, XMax: 2, YMin: 3, YMax: 4},
			GeoSpatialTypes: thrift.Slice[int32]{1},
		},
	}
	out := redactPlaintextColumnMeta(in)
	inV := reflect.ValueOf(in)
	outV := reflect.ValueOf(out)
	for _, name := range names {
		got := outV.FieldByName(name)
		want := inV.FieldByName(name)
		if class[name] {
			if !reflect.DeepEqual(got.Interface(), want.Interface()) {
				t.Errorf("kept field %s = %#v, want %#v", name, got.Interface(), want.Interface())
			}
			continue
		}
		if !got.IsZero() {
			t.Errorf("stripped field %s leaked %#v", name, got.Interface())
		}
	}
}

// sizeStatsRow mixes the column shapes whose size statistics leak null counts
// or value sizes: an optional byte array, a required byte array, and two lists.
// note and tags use column keys. blob and items use the footer key.
type sizeStatsRow struct {
	ID    int64    `parquet:"id"`
	Note  *string  `parquet:"note,optional"`
	Blob  string   `parquet:"blob"`
	Tags  []string `parquet:"tags,list"`
	Items []int32  `parquet:"items,list"`
}

func TestPlaintextFooterOmitsSizeStatistics(t *testing.T) {
	note := "secret-note"
	cases := []struct {
		name     string
		groups   [][]sizeStatsRow
		deferred bool
	}{
		{name: "zero rows"},
		{name: "nil group", groups: [][]sizeStatsRow{nil}},
		{name: "empty group", groups: [][]sizeStatsRow{{}}},
		{name: "one empty row", groups: [][]sizeStatsRow{{{ID: 1, Tags: []string{}, Items: []int32{}}}}},
		{name: "one present row", groups: [][]sizeStatsRow{{{
			ID: 1, Note: &note, Blob: "blob-bytes", Tags: []string{"a", "bb"}, Items: []int32{7, 8, 9},
		}}}},
		{
			name:     "many groups deferred bloom",
			deferred: true,
			groups: [][]sizeStatsRow{
				{
					{ID: 1, Note: &note, Blob: "one", Tags: []string{"a"}, Items: []int32{1}},
					{ID: 2, Blob: "two", Tags: nil, Items: []int32{}},
				},
				{
					{ID: 3, Note: &note, Blob: "three", Tags: []string{"c", "d", "e"}, Items: []int32{2, 3}},
					{ID: 4},
				},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := writeSizeStatsFile(t, tc.groups, tc.deferred)
			assertSizeStatsFooter(t, data, tc.groups)
		})
	}
}

func writeSizeStatsFile(t *testing.T, groups [][]sizeStatsRow, deferred bool) []byte {
	t.Helper()
	cfg := &EncryptionConfig{
		FooterKey: bytes.Repeat([]byte{0x61}, 16),
		ColumnKeys: map[string][]byte{
			"note":              bytes.Repeat([]byte{0x62}, 16),
			"tags.list.element": bytes.Repeat([]byte{0x63}, 16),
		},
		EncryptedFooter: false,
		FileIdentifier:  []byte{0xC0, 0x1A, 0xE7, 0xA1, 0xD0, 0xF0, 0x07, 0x04},
		AadPrefix:       []byte("plain-size"),
	}
	var buf bytes.Buffer
	opts := []WriterOption{WithEncryption(cfg)}
	if deferred {
		opts = append(opts,
			BloomFilters(
				SplitBlockFilter(10, "id"),
				SplitBlockFilter(10, "note"),
				SplitBlockFilter(10, "blob"),
				SplitBlockFilter(10, "tags", "list", "element"),
				SplitBlockFilter(10, "items", "list", "element"),
			),
			DeferBloomFiltersWithBuffers(NewBufferPool()),
		)
	}
	w := NewGenericWriter[sizeStatsRow](&buf, opts...)
	for i, rows := range groups {
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if i+1 < len(groups) {
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func assertSizeStatsFooter(t *testing.T, data []byte, groups [][]sizeStatsRow) {
	t.Helper()
	keys := sizeStatsKeys()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(keys))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	var want []sizeStatsRow
	var nonEmpty [][]sizeStatsRow
	for _, g := range groups {
		if len(g) == 0 {
			continue
		}
		nonEmpty = append(nonEmpty, g)
		want = append(want, g...)
	}
	if f.NumRows() != int64(len(want)) {
		t.Fatalf("rows = %d, want %d", f.NumRows(), len(want))
	}
	got := readSizeStatsRows(t, f)
	if len(got) != len(want) {
		t.Fatalf("read %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID || !sameStringPtr(got[i].Note, want[i].Note) || got[i].Blob != want[i].Blob ||
			!sameSlice(got[i].Tags, want[i].Tags) || !sameSlice(got[i].Items, want[i].Items) {
			t.Fatalf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	probe := decodePlaintextFooterProbe(t, data)
	if len(probe.RowGroups) != len(nonEmpty) {
		t.Fatalf("row groups = %d, want %d", len(probe.RowGroups), len(nonEmpty))
	}
	cfg := sizeStatsConfig()
	for i, rg := range probe.RowGroups {
		if len(rg.Columns) != 5 {
			t.Fatalf("row group %d columns = %d, want 5", i, len(rg.Columns))
		}
		for j, column := range rg.Columns {
			if column.MetaData == nil {
				t.Fatalf("row group %d column %d: meta_data is unset", i, j)
			}
			path := columnPathString(column.MetaData.PathInSchema)
			if column.MetaData.SizeStatistics != nil {
				t.Errorf("row group %d column %s: plaintext size_statistics is set (%+v)", i, path, column.MetaData.SizeStatistics)
			}
			key := cfg.FooterKey
			if crypto, ok := column.CryptoMetadata.Value.(*format.EncryptionWithColumnKey); ok {
				var found bool
				key, found = cfg.ColumnKeys[columnPathString(crypto.PathInSchema)]
				if !found {
					t.Fatalf("row group %d column %s: no column key", i, path)
				}
			} else if _, ok := column.CryptoMetadata.Value.(*format.EncryptionWithFooterKey); !ok {
				t.Fatalf("row group %d column %s: crypto = %T", i, path, column.CryptoMetadata.Value)
			}
			full := decryptPlainColumnMetadata(t, column.EncryptedColumnMetadata, key, cfg.AadPrefix, cfg.FileIdentifier, int16(i), int16(j))
			restored := f.Metadata().RowGroups[i].Columns[j].MetaData.SizeStatistics
			if !reflect.DeepEqual(restored, full.SizeStatistics) {
				t.Errorf("row group %d column %s: reader size statistics %+v, sealed %+v", i, path, restored, full.SizeStatistics)
			}
			if sizeStatsExpectPlaintextLeak(path, nonEmpty[i]) && !sizeStatisticsPresent(full.SizeStatistics) {
				t.Errorf("row group %d column %s: sealed size statistics are empty (%+v)", i, path, full.SizeStatistics)
			}
		}
	}
}

func sizeStatsExpectPlaintextLeak(path string, rows []sizeStatsRow) bool {
	switch path {
	case "note", "blob", "tags.list.element", "items.list.element":
		for _, row := range rows {
			switch path {
			case "note":
				if row.Note != nil && *row.Note != "" {
					return true
				}
			case "blob":
				if row.Blob != "" {
					return true
				}
			case "tags.list.element":
				if len(row.Tags) > 0 {
					return true
				}
			case "items.list.element":
				if len(row.Items) > 0 {
					return true
				}
			}
		}
	}
	return false
}

func sizeStatisticsPresent(s format.SizeStatistics) bool {
	return s.UnencodedByteArrayDataBytes != 0 || len(s.DefinitionLevelHistogram) != 0 || len(s.RepetitionLevelHistogram) != 0
}

func sizeStatsConfig() *EncryptionConfig {
	return &EncryptionConfig{
		FooterKey: bytes.Repeat([]byte{0x61}, 16),
		ColumnKeys: map[string][]byte{
			"note":              bytes.Repeat([]byte{0x62}, 16),
			"tags.list.element": bytes.Repeat([]byte{0x63}, 16),
		},
		EncryptedFooter: false,
		FileIdentifier:  []byte{0xC0, 0x1A, 0xE7, 0xA1, 0xD0, 0xF0, 0x07, 0x04},
		AadPrefix:       []byte("plain-size"),
	}
}

func sizeStatsKeys() geoPlainKeys {
	cfg := sizeStatsConfig()
	return geoPlainKeys{footer: cfg.FooterKey, columns: cfg.ColumnKeys}
}

func sameSlice[T comparable](a, b []T) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}

func readSizeStatsRows(t *testing.T, f *File) []sizeStatsRow {
	t.Helper()
	r := NewGenericReader[sizeStatsRow](f)
	defer r.Close()
	var out []sizeStatsRow
	buf := make([]sizeStatsRow, 4)
	for {
		n, err := r.Read(buf)
		for _, row := range buf[:n] {
			if row.Note != nil {
				s := *row.Note
				row.Note = &s
			}
			row.Tags = append([]string(nil), row.Tags...)
			row.Items = append([]int32(nil), row.Items...)
			out = append(out, row)
		}
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
	}
}
