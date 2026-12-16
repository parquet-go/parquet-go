package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// encryptedFooterColumnRow is the row written by the encrypted-footer column-key
// tests. secret and note are sealed with column keys. shared and tag are sealed
// with the footer key, so their ColumnMetaData stays in the encrypted footer.
type encryptedFooterColumnRow struct {
	Secret string  `parquet:"secret"`
	Shared int64   `parquet:"shared"`
	Note   *string `parquet:"note,optional"`
	Tag    *int32  `parquet:"tag,optional"`
}

// footerVisibleRow is the projection a reader holding only the footer key can read.
type footerVisibleRow struct {
	Shared int64  `parquet:"shared"`
	Tag    *int32 `parquet:"tag,optional"`
}

type bloomPlacement int

const (
	bloomNowhere bloomPlacement = iota
	bloomInline
	bloomDeferred
)

func (p bloomPlacement) String() string {
	switch p {
	case bloomInline:
		return "inline"
	case bloomDeferred:
		return "deferred"
	default:
		return "off"
	}
}

const encryptedFooterColumnKeyPrefix = "footer-colkey"

var (
	encryptedFooterColumnKeyFooter = bytes.Repeat([]byte{0x41}, 16)
	encryptedFooterColumnKeySecret = bytes.Repeat([]byte{0x42}, 16)
	encryptedFooterColumnKeyNote   = bytes.Repeat([]byte{0x43}, 16)
	encryptedFooterColumnKeyFileID = []byte{0xC0, 0x1A, 0xE7, 0xA1, 0xD0, 0xF0, 0x07, 0x01}
)

func encryptedFooterColumnKeyConfig() *EncryptionConfig {
	return &EncryptionConfig{
		FooterKey: encryptedFooterColumnKeyFooter,
		ColumnKeys: map[string][]byte{
			"secret": encryptedFooterColumnKeySecret,
			"note":   encryptedFooterColumnKeyNote,
		},
		EncryptedFooter: true,
		FileIdentifier:  encryptedFooterColumnKeyFileID,
		AadPrefix:       []byte(encryptedFooterColumnKeyPrefix),
	}
}

// footerOnlyColumnKeys withholds every column key. Footer-key columns stay readable.
type footerOnlyColumnKeys struct{ footer []byte }

func (k footerOnlyColumnKeys) FooterKey([]byte) ([]byte, error) { return k.footer, nil }

func (k footerOnlyColumnKeys) ColumnKey(path []string, _ []byte) ([]byte, error) {
	return nil, fmt.Errorf("column key withheld for %s: %w", columnPathString(path), ErrKeyNotFound)
}

// strictColumnKeys returns only the configured column keys. A footer-key column
// must not ask for a column key.
type strictColumnKeys struct {
	footer  []byte
	columns map[string][]byte
}

func (k strictColumnKeys) FooterKey([]byte) ([]byte, error) { return k.footer, nil }

func (k strictColumnKeys) ColumnKey(path []string, _ []byte) ([]byte, error) {
	joined := columnPathString(path)
	key, ok := k.columns[joined]
	if !ok {
		return nil, fmt.Errorf("no column key for %s: %w", joined, ErrKeyNotFound)
	}
	return key, nil
}

func encryptedFooterFullKeys() strictColumnKeys {
	return strictColumnKeys{
		footer: encryptedFooterColumnKeyFooter,
		columns: map[string][]byte{
			"secret": encryptedFooterColumnKeySecret,
			"note":   encryptedFooterColumnKeyNote,
		},
	}
}

func strPtr(s string) *string { return &s }

func i32Ptr(v int32) *int32 { return &v }

func columnKeySecret(group, i int) string {
	return fmt.Sprintf("columnkey-secret:g%d-i%02d", group, i)
}

func columnKeyNote(group, i int) string {
	return fmt.Sprintf("columnkey-note:g%d-i%02d", group, i)
}

func mixedNullGroup(group, n int) []encryptedFooterColumnRow {
	rows := make([]encryptedFooterColumnRow, n)
	for i := range rows {
		rows[i].Secret = columnKeySecret(group, i)
		// Includes negative, zero, and positive shared values.
		rows[i].Shared = int64(i) - int64(n)/2
		if i%2 == 0 {
			rows[i].Note = strPtr(columnKeyNote(group, i))
		}
		if i%3 != 0 {
			rows[i].Tag = i32Ptr(int32(i) - 5)
		}
	}
	return rows
}

func presentGroup(group, n int) []encryptedFooterColumnRow {
	rows := make([]encryptedFooterColumnRow, n)
	for i := range rows {
		rows[i] = encryptedFooterColumnRow{
			Secret: columnKeySecret(group, i),
			Shared: int64(group*1000 + i),
			Note:   strPtr(columnKeyNote(group, i)),
			Tag:    i32Ptr(int32(100 + i)),
		}
	}
	return rows
}

func nullOptionalGroup(group int) []encryptedFooterColumnRow {
	return []encryptedFooterColumnRow{
		{Secret: columnKeySecret(group, 0), Shared: -8},
		{Secret: columnKeySecret(group, 1), Shared: 0},
		{Secret: columnKeySecret(group, 2), Shared: 4},
	}
}

func oneNullRow(group int) []encryptedFooterColumnRow {
	return []encryptedFooterColumnRow{{
		Secret: columnKeySecret(group, 0),
		Shared: -5,
	}}
}

func onePresentRow(group int) []encryptedFooterColumnRow {
	return []encryptedFooterColumnRow{{
		Secret: columnKeySecret(group, 0),
		Shared: -5,
		Note:   strPtr(columnKeyNote(group, 0)),
		Tag:    i32Ptr(-7),
	}}
}

func flattenColumnKeyRows(groups [][]encryptedFooterColumnRow) []encryptedFooterColumnRow {
	var out []encryptedFooterColumnRow
	for _, group := range groups {
		out = append(out, group...)
	}
	return out
}

func columnKeyPlaintexts(groups [][]encryptedFooterColumnRow) []string {
	var out []string
	for _, rows := range groups {
		for _, row := range rows {
			out = append(out, row.Secret)
			if row.Note != nil {
				out = append(out, *row.Note)
			}
		}
	}
	return out
}

type encryptedFooterColumnSpec struct {
	path      string
	columnKey bool
	key       []byte
	typ       format.Type
}

func encryptedFooterColumnSpecs() []encryptedFooterColumnSpec {
	return []encryptedFooterColumnSpec{
		{path: "secret", columnKey: true, key: encryptedFooterColumnKeySecret, typ: format.ByteArray},
		{path: "shared", columnKey: false, typ: format.Int64},
		{path: "note", columnKey: true, key: encryptedFooterColumnKeyNote, typ: format.ByteArray},
		{path: "tag", columnKey: false, typ: format.Int32},
	}
}

// TestEncryptedFooterColumnKeyStoredMetadata pins the encrypted-footer layout
// for a mix of column-key and footer-key columns. Column-key chunks store an
// empty meta_data and a column-key sealed encrypted_column_metadata. Footer-key
// chunks keep meta_data and do not set encrypted_column_metadata. The cases
// cover zero, one, and many rows, several row groups, optional nulls, bloom
// filters written inline and through the deferred offset rewrite, and a column
// index.
func TestEncryptedFooterColumnKeyStoredMetadata(t *testing.T) {
	cases := []struct {
		name          string
		groups        [][]encryptedFooterColumnRow
		bloom         bloomPlacement
		pageBuffer    int
		minIndexPages int
	}{
		{name: "zero/bloom-off", bloom: bloomNowhere},
		{name: "zero/bloom-deferred", bloom: bloomDeferred},
		{name: "zero/bloom-inline", bloom: bloomInline},
		{name: "one/nulls/bloom-off", groups: [][]encryptedFooterColumnRow{oneNullRow(1)}, bloom: bloomNowhere, minIndexPages: 1},
		{name: "one/present/bloom-deferred", groups: [][]encryptedFooterColumnRow{onePresentRow(2)}, bloom: bloomDeferred, minIndexPages: 1},
		{name: "one/present/bloom-inline", groups: [][]encryptedFooterColumnRow{onePresentRow(3)}, bloom: bloomInline, minIndexPages: 1},
		{name: "many/one-group/mixed-nulls/bloom-off", groups: [][]encryptedFooterColumnRow{mixedNullGroup(4, 8)}, bloom: bloomNowhere, minIndexPages: 1},
		{
			name:          "many/groups/nulls-and-present/bloom-deferred/small-pages",
			groups:        [][]encryptedFooterColumnRow{presentGroup(5, 6), mixedNullGroup(6, 8), nullOptionalGroup(7)},
			bloom:         bloomDeferred,
			pageBuffer:    32,
			minIndexPages: 2,
		},
		{
			name:          "many/groups/mixed/bloom-inline",
			groups:        [][]encryptedFooterColumnRow{mixedNullGroup(8, 5), nullOptionalGroup(9), presentGroup(10, 4)},
			bloom:         bloomInline,
			minIndexPages: 1,
		},
		{
			name:          "many/groups/no-nulls/bloom-off",
			groups:        [][]encryptedFooterColumnRow{presentGroup(11, 3), presentGroup(12, 5)},
			bloom:         bloomNowhere,
			minIndexPages: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := writeEncryptedFooterColumnKeyFile(t, tc.groups, tc.bloom, tc.pageBuffer)
			assertEncryptedFooterColumnKeyFile(t, data, tc.groups, tc.bloom, tc.pageBuffer, tc.minIndexPages, nil)
		})
	}
}

// TestEncryptedFooterColumnKeyWriterReuse writes several files through one
// writer. Reset must drop the previous file's column metadata, including a
// deferred bloom offset that is sealed only at Close.
func TestEncryptedFooterColumnKeyWriterReuse(t *testing.T) {
	steps := []struct {
		bloom  bloomPlacement
		groups [][][]encryptedFooterColumnRow
	}{
		{
			bloom: bloomDeferred,
			groups: [][][]encryptedFooterColumnRow{
				{presentGroup(20, 4), mixedNullGroup(21, 5)},
				nil,
				{onePresentRow(22)},
			},
		},
		{
			bloom: bloomNowhere,
			groups: [][][]encryptedFooterColumnRow{
				nil,
				{nullOptionalGroup(23), presentGroup(24, 6)},
				{oneNullRow(25)},
			},
		},
		{
			bloom: bloomInline,
			groups: [][][]encryptedFooterColumnRow{
				{oneNullRow(26)},
				{mixedNullGroup(27, 7), presentGroup(28, 2)},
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
					w = newEncryptedFooterColumnKeyWriter(t, &buf, step.bloom, 0)
				} else {
					w.Reset(&buf)
				}
				writeEncryptedFooterColumnKeyGroups(t, w, groups, false)
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				minPages := 0
				if columnKeyRowCount(groups) > 0 {
					minPages = 1
				}
				assertEncryptedFooterColumnKeyFile(t, bytes.Clone(buf.Bytes()), groups, step.bloom, 0, minPages, forbid)
				forbid = append(forbid, columnKeyPlaintexts(groups)...)
			}
		})
	}
}

func columnKeyRowCount(groups [][]encryptedFooterColumnRow) int {
	n := 0
	for _, group := range groups {
		n += len(group)
	}
	return n
}

func newEncryptedFooterColumnKeyWriter(t *testing.T, output io.Writer, bloom bloomPlacement, pageBuffer int) *GenericWriter[encryptedFooterColumnRow] {
	t.Helper()
	opts := []WriterOption{WithEncryption(encryptedFooterColumnKeyConfig())}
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
	return NewGenericWriter[encryptedFooterColumnRow](output, opts...)
}

func writeEncryptedFooterColumnKeyGroups(t *testing.T, w *GenericWriter[encryptedFooterColumnRow], groups [][]encryptedFooterColumnRow, oneRowAtATime bool) {
	t.Helper()
	for i, rows := range groups {
		if oneRowAtATime {
			for _, row := range rows {
				if _, err := w.Write([]encryptedFooterColumnRow{row}); err != nil {
					t.Fatal(err)
				}
			}
		} else if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if i+1 < len(groups) {
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func writeEncryptedFooterColumnKeyFile(t *testing.T, groups [][]encryptedFooterColumnRow, bloom bloomPlacement, pageBuffer int) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := newEncryptedFooterColumnKeyWriter(t, &buf, bloom, pageBuffer)
	// A single Write of many rows becomes one page. Writing one row at a time
	// with a small page buffer produces a column index with more than one page.
	writeEncryptedFooterColumnKeyGroups(t, w, groups, pageBuffer > 0)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func assertEncryptedFooterColumnKeyFile(t *testing.T, data []byte, groups [][]encryptedFooterColumnRow, bloom bloomPlacement, pageBuffer, minIndexPages int, forbid []string) {
	t.Helper()
	if string(data[:4]) != "PARE" || string(data[len(data)-4:]) != "PARE" {
		t.Fatalf("magic = %q ... %q, want PARE", data[:4], data[len(data)-4:])
	}
	secrets := columnKeyPlaintexts(groups)
	assertPlaintextAbsent(t, "file bytes", data, secrets)
	assertPlaintextAbsent(t, "file bytes", data, forbid)

	if _, err := OpenFile(bytes.NewReader(data), int64(len(data))); err == nil {
		t.Fatal("opened encrypted footer without keys")
	}
	wrongFooter := bytes.Repeat([]byte{0xEE}, 16)
	if _, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(footerOnlyColumnKeys{footer: wrongFooter})); err == nil {
		t.Fatal("opened encrypted footer with the wrong footer key")
	}

	footer := decryptStoredEncryptedFooter(t, data)
	if footer.NumRows != int64(columnKeyRowCount(groups)) {
		t.Fatalf("stored footer rows = %d, want %d", footer.NumRows, columnKeyRowCount(groups))
	}
	if len(footer.RowGroups) != len(groups) {
		t.Fatalf("stored footer row groups = %d, want %d", len(footer.RowGroups), len(groups))
	}
	assertPlaintextAbsent(t, "scrubbed footer", marshalScrubbedFooter(t, footer), secrets)
	assertPlaintextAbsent(t, "scrubbed footer", marshalScrubbedFooter(t, footer), forbid)

	specs := encryptedFooterColumnSpecs()
	decrypted := make([][]format.ColumnMetaData, len(footer.RowGroups))
	for i, rg := range footer.RowGroups {
		if rg.Ordinal != int16(i) {
			t.Errorf("row group %d ordinal = %d", i, rg.Ordinal)
		}
		if rg.NumRows != int64(len(groups[i])) {
			t.Errorf("row group %d rows = %d, want %d", i, rg.NumRows, len(groups[i]))
		}
		if len(rg.Columns) != len(specs) {
			t.Fatalf("row group %d columns = %d, want %d", i, len(rg.Columns), len(specs))
		}
		decrypted[i] = make([]format.ColumnMetaData, len(specs))
		for j, spec := range specs {
			chunk := rg.Columns[j]
			meta := assertStoredColumnChunk(t, data, footerStart(data), i, j, spec, groups[i], bloom, minIndexPages, chunk)
			decrypted[i][j] = meta
			assertPlaintextAbsent(t, spec.path+" decrypted metadata", marshalColumnMeta(t, &meta), forbid)
			if !spec.columnKey {
				assertPlaintextAbsent(t, spec.path+" stored metadata", marshalColumnMeta(t, &chunk.MetaData), secrets)
			}
		}
	}

	if bloom == bloomDeferred && columnKeyRowCount(groups) > 0 {
		inline := writeEncryptedFooterColumnKeyFile(t, groups, bloomInline, pageBuffer)
		inlineFooter := decryptStoredEncryptedFooter(t, inline)
		if len(inlineFooter.RowGroups) != len(decrypted) {
			t.Fatalf("inline twin row groups = %d, want %d", len(inlineFooter.RowGroups), len(decrypted))
		}
		for i, rg := range inlineFooter.RowGroups {
			for j, spec := range specs {
				var inlineMeta format.ColumnMetaData
				if spec.columnKey {
					inlineMeta = decryptColumnKeyMetadata(t, rg.Columns[j], spec, int16(i), int16(j))
				} else {
					inlineMeta = rg.Columns[j].MetaData
				}
				// Page CRCs cover ciphertext, so the thrift header's CRC varint
				// changes TotalCompressedSize between two writes of the same
				// rows. Compare the logical column metadata and bloom length.
				if err := sameColumnPayload(decrypted[i][j], inlineMeta, false); err != nil {
					t.Errorf("row group %d column %s: deferred metadata differs from inline: %v", i, spec.path, err)
				}
			}
		}
	}

	assertFooterOnlyReader(t, data, groups, bloom, minIndexPages)
	assertFullKeyReader(t, data, groups, bloom, decrypted, minIndexPages)
}

func footerStart(data []byte) int64 {
	footerSize := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	return int64(len(data) - 8 - int(footerSize))
}

func decryptStoredEncryptedFooter(t *testing.T, data []byte) format.FileMetaData {
	t.Helper()
	footerBytes := data[footerStart(data) : len(data)-8]
	var crypto format.FileCryptoMetaData
	pr := (&thrift.CompactProtocol{}).NewReaderFromBytes(footerBytes)
	if err := thrift.NewDecoder(pr).Decode(&crypto); err != nil {
		t.Fatal(err)
	}
	unique, prefix, supply, ctr := encryptionAADParams(crypto.EncryptionAlgorithm)
	if supply || ctr || !bytes.Equal(unique, encryptedFooterColumnKeyFileID) || !bytes.Equal(prefix, []byte(encryptedFooterColumnKeyPrefix)) {
		t.Fatalf("stored AAD params unique=%x prefix=%q supply=%v ctr=%v", unique, prefix, supply, ctr)
	}
	plain, err := decryptModule(encryptedFooterColumnKeyFooter, makeAAD(prefix, unique, footerModule), footerBytes[pr.BytesRead():])
	if err != nil {
		t.Fatal(err)
	}
	r := (&thrift.CompactProtocol{}).NewReaderFromBytes(plain)
	var meta format.FileMetaData
	if err := thrift.NewDecoder(r).Decode(&meta); err != nil {
		t.Fatal(err)
	}
	if trailing := len(plain) - r.BytesRead(); trailing != 0 {
		t.Fatalf("encrypted footer plaintext trailing bytes = %d", trailing)
	}
	return meta
}

func marshalScrubbedFooter(t *testing.T, meta format.FileMetaData) []byte {
	t.Helper()
	meta.RowGroups = slices.Clone(meta.RowGroups)
	for i := range meta.RowGroups {
		meta.RowGroups[i].Columns = slices.Clone(meta.RowGroups[i].Columns)
		for j := range meta.RowGroups[i].Columns {
			meta.RowGroups[i].Columns[j].EncryptedColumnMetadata = nil
		}
	}
	encoded, err := thrift.Marshal(&thrift.CompactProtocol{}, &meta)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func marshalColumnMeta(t *testing.T, meta *format.ColumnMetaData) []byte {
	t.Helper()
	encoded, err := thrift.Marshal(&thrift.CompactProtocol{}, meta)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func assertPlaintextAbsent(t *testing.T, where string, data []byte, texts []string) {
	t.Helper()
	for _, text := range texts {
		if text == "" {
			continue
		}
		if bytes.Contains(data, []byte(text)) {
			t.Errorf("%s contains plaintext %q", where, text)
		}
	}
}

func assertStoredColumnChunk(t *testing.T, data []byte, footerAt int64, rowGroup, column int, spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow, bloom bloomPlacement, minIndexPages int, chunk format.ColumnChunk) format.ColumnMetaData {
	t.Helper()
	path := storedChunkPath(chunk)
	if path != spec.path {
		t.Fatalf("row group %d column %d path = %q, want %q", rowGroup, column, path, spec.path)
	}
	if spec.columnKey {
		if _, ok := chunk.CryptoMetadata.Value.(*format.EncryptionWithColumnKey); !ok {
			t.Fatalf("row group %d column %s: crypto = %T, want EncryptionWithColumnKey", rowGroup, spec.path, chunk.CryptoMetadata.Value)
		}
		if !reflect.DeepEqual(chunk.MetaData, format.ColumnMetaData{}) {
			t.Errorf("row group %d column %s: stored meta_data = %+v, want empty", rowGroup, spec.path, chunk.MetaData)
		}
		if len(chunk.EncryptedColumnMetadata) == 0 {
			t.Fatalf("row group %d column %s: encrypted_column_metadata is empty", rowGroup, spec.path)
		}
		assertExactEnvelope(t, chunk.EncryptedColumnMetadata, fmt.Sprintf("row group %d column %s encrypted_column_metadata", rowGroup, spec.path))
	} else {
		if _, ok := chunk.CryptoMetadata.Value.(*format.EncryptionWithFooterKey); !ok {
			t.Fatalf("row group %d column %s: crypto = %T, want EncryptionWithFooterKey", rowGroup, spec.path, chunk.CryptoMetadata.Value)
		}
		if len(chunk.EncryptedColumnMetadata) != 0 {
			t.Errorf("row group %d column %s: encrypted_column_metadata length = %d, want 0", rowGroup, spec.path, len(chunk.EncryptedColumnMetadata))
		}
		if reflect.DeepEqual(chunk.MetaData, format.ColumnMetaData{}) {
			t.Errorf("row group %d column %s: footer-key meta_data is empty", rowGroup, spec.path)
		}
	}

	var meta format.ColumnMetaData
	if spec.columnKey {
		meta = decryptColumnKeyMetadata(t, chunk, spec, int16(rowGroup), int16(column))
		assertColumnMetadataRejects(t, chunk.EncryptedColumnMetadata, spec, int16(rowGroup), int16(column))
	} else {
		meta = chunk.MetaData
	}
	assertColumnMetadataValues(t, meta, spec, rows, bloom)
	wantPages := 1
	if spec.path == "secret" {
		wantPages = minIndexPages
	}
	if len(rows) == 0 {
		wantPages = 0
	}
	assertPageIndexLocation(t, data, footerAt, chunk, spec, int16(rowGroup), int16(column), meta, wantPages, rows)
	return meta
}

func storedChunkPath(chunk format.ColumnChunk) string {
	if crypto, ok := chunk.CryptoMetadata.Value.(*format.EncryptionWithColumnKey); ok {
		return columnPathString(crypto.PathInSchema)
	}
	return columnPathString(chunk.MetaData.PathInSchema)
}

func decryptColumnKeyMetadata(t *testing.T, chunk format.ColumnChunk, spec encryptedFooterColumnSpec, rowGroup, column int16) format.ColumnMetaData {
	t.Helper()
	aad := columnKeyAAD(columnMetaDataModule, rowGroup, column)
	plain, err := decryptModule(spec.key, aad, chunk.EncryptedColumnMetadata)
	if err != nil {
		t.Fatalf("row group %d column %s: decrypt column metadata: %v", rowGroup, spec.path, err)
	}
	var meta format.ColumnMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, plain, &meta); err != nil {
		t.Fatalf("row group %d column %s: decode column metadata: %v", rowGroup, spec.path, err)
	}
	return meta
}

func columnKeyAAD(module byte, rowGroup, column int16) []byte {
	return makeAAD([]byte(encryptedFooterColumnKeyPrefix), encryptedFooterColumnKeyFileID, module, rowGroup, column)
}

func assertColumnMetadataRejects(t *testing.T, blob []byte, spec encryptedFooterColumnSpec, rowGroup, column int16) {
	t.Helper()
	good := columnKeyAAD(columnMetaDataModule, rowGroup, column)
	mutated := bytes.Clone(spec.key)
	mutated[0] ^= 0xFF
	rejects := []struct {
		name string
		key  []byte
		aad  []byte
	}{
		{name: "footer key", key: encryptedFooterColumnKeyFooter, aad: good},
		{name: "mutated column key", key: mutated, aad: good},
		{name: "missing AAD prefix", key: spec.key, aad: makeAAD(nil, encryptedFooterColumnKeyFileID, columnMetaDataModule, rowGroup, column)},
		{name: "wrong module", key: spec.key, aad: columnKeyAAD(columnIndexModule, rowGroup, column)},
		{name: "wrong row group", key: spec.key, aad: columnKeyAAD(columnMetaDataModule, rowGroup+1, column)},
		{name: "wrong column", key: spec.key, aad: columnKeyAAD(columnMetaDataModule, rowGroup, column^1)},
	}
	for _, reject := range rejects {
		if _, err := decryptModule(reject.key, reject.aad, blob); err == nil {
			t.Errorf("row group %d column %s: column metadata decrypted with %s", rowGroup, spec.path, reject.name)
		}
	}
}

func assertColumnMetadataValues(t *testing.T, meta format.ColumnMetaData, spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow, bloom bloomPlacement) {
	t.Helper()
	if meta.Type != spec.typ {
		t.Errorf("column %s type = %v, want %v", spec.path, meta.Type, spec.typ)
	}
	if columnPathString(meta.PathInSchema) != spec.path {
		t.Errorf("column %s path = %v", spec.path, meta.PathInSchema)
	}
	if meta.NumValues != int64(len(rows)) {
		t.Errorf("column %s num values = %d, want %d", spec.path, meta.NumValues, len(rows))
	}
	if len(rows) > 0 && (meta.DataPageOffset <= 0 || meta.TotalCompressedSize <= 0 || meta.TotalUncompressedSize <= 0) {
		t.Errorf("column %s offsets/sizes data=%d compressed=%d uncompressed=%d", spec.path, meta.DataPageOffset, meta.TotalCompressedSize, meta.TotalUncompressedSize)
	}
	if len(meta.Encoding) == 0 && len(rows) > 0 {
		t.Errorf("column %s encodings are empty", spec.path)
	}
	wantNulls, wantMin, wantMax := columnBounds(spec, rows)
	if meta.Statistics.NullCount != wantNulls {
		t.Errorf("column %s null count = %d, want %d", spec.path, meta.Statistics.NullCount, wantNulls)
	}
	if !bytes.Equal(meta.Statistics.MinValue, wantMin) || !bytes.Equal(meta.Statistics.MaxValue, wantMax) {
		t.Errorf("column %s bounds = %q/%q, want %q/%q", spec.path, meta.Statistics.MinValue, meta.Statistics.MaxValue, wantMin, wantMax)
	}
	switch {
	case bloom == bloomNowhere || len(rows) == 0:
		if meta.BloomFilterOffset != 0 || meta.BloomFilterLength != 0 {
			t.Errorf("column %s bloom offset/length = %d/%d, want unset", spec.path, meta.BloomFilterOffset, meta.BloomFilterLength)
		}
	default:
		if meta.BloomFilterOffset <= 0 || meta.BloomFilterLength <= 0 {
			t.Errorf("column %s bloom offset/length = %d/%d, want set", spec.path, meta.BloomFilterOffset, meta.BloomFilterLength)
		}
	}
}

func columnBounds(spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow) (nulls int64, min, max []byte) {
	switch spec.path {
	case "secret":
		return byteBounds(len(rows), func(i int) []byte { return []byte(rows[i].Secret) })
	case "note":
		return byteBounds(len(rows), func(i int) []byte {
			if rows[i].Note == nil {
				return nil
			}
			return []byte(*rows[i].Note)
		})
	case "shared":
		if len(rows) == 0 {
			return 0, nil, nil
		}
		lo, hi := rows[0].Shared, rows[0].Shared
		for _, row := range rows[1:] {
			if row.Shared < lo {
				lo = row.Shared
			}
			if row.Shared > hi {
				hi = row.Shared
			}
		}
		return 0, binary.LittleEndian.AppendUint64(nil, uint64(lo)), binary.LittleEndian.AppendUint64(nil, uint64(hi))
	case "tag":
		var lo, hi int32
		seen := false
		for _, row := range rows {
			if row.Tag == nil {
				nulls++
				continue
			}
			if !seen || *row.Tag < lo {
				lo = *row.Tag
			}
			if !seen || *row.Tag > hi {
				hi = *row.Tag
			}
			seen = true
		}
		if !seen {
			return nulls, nil, nil
		}
		return nulls, binary.LittleEndian.AppendUint32(nil, uint32(lo)), binary.LittleEndian.AppendUint32(nil, uint32(hi))
	default:
		return 0, nil, nil
	}
}

func byteBounds(n int, value func(int) []byte) (nulls int64, min, max []byte) {
	seen := false
	for i := range n {
		v := value(i)
		if v == nil {
			nulls++
			continue
		}
		if !seen || bytes.Compare(v, min) < 0 {
			min = v
		}
		if !seen || bytes.Compare(v, max) > 0 {
			max = v
		}
		seen = true
	}
	if !seen {
		return nulls, nil, nil
	}
	return nulls, min, max
}

func assertPageIndexLocation(t *testing.T, data []byte, footerAt int64, chunk format.ColumnChunk, spec encryptedFooterColumnSpec, rowGroup, column int16, meta format.ColumnMetaData, minIndexPages int, rows []encryptedFooterColumnRow) {
	t.Helper()
	if len(rows) == 0 {
		return
	}
	if chunk.ColumnIndexOffset <= 0 || chunk.ColumnIndexLength <= 0 || chunk.OffsetIndexOffset <= 0 || chunk.OffsetIndexLength <= 0 {
		t.Fatalf("column %s page index location column=%d/%d offset=%d/%d", spec.path, chunk.ColumnIndexOffset, chunk.ColumnIndexLength, chunk.OffsetIndexOffset, chunk.OffsetIndexLength)
	}
	assertRangeInside(t, spec.path+" column index", chunk.ColumnIndexOffset, chunk.ColumnIndexLength, footerAt)
	assertRangeInside(t, spec.path+" offset index", chunk.OffsetIndexOffset, chunk.OffsetIndexLength, footerAt)
	if meta.BloomFilterOffset > 0 {
		assertRangeInside(t, spec.path+" bloom filter", meta.BloomFilterOffset, meta.BloomFilterLength, footerAt)
		if rangesOverlap(meta.BloomFilterOffset, meta.BloomFilterLength, chunk.ColumnIndexOffset, chunk.ColumnIndexLength) ||
			rangesOverlap(meta.BloomFilterOffset, meta.BloomFilterLength, chunk.OffsetIndexOffset, chunk.OffsetIndexLength) {
			t.Errorf("column %s bloom filter overlaps a page index", spec.path)
		}
	}

	key := encryptedFooterColumnKeyFooter
	if spec.columnKey {
		key = spec.key
	}
	columnIndex := decryptIndex(t, data, chunk.ColumnIndexOffset, chunk.ColumnIndexLength, key, columnIndexModule, rowGroup, column, spec.path+" column index")
	offsetIndex := decryptIndexBytes(t, data, chunk.OffsetIndexOffset, chunk.OffsetIndexLength, key, offsetIndexModule, rowGroup, column, spec.path+" offset index")
	var colIdx format.ColumnIndex
	var offIdx format.OffsetIndex
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, columnIndex, &colIdx); err != nil {
		t.Fatalf("column %s: decode column index: %v", spec.path, err)
	}
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, offsetIndex, &offIdx); err != nil {
		t.Fatalf("column %s: decode offset index: %v", spec.path, err)
	}
	if len(colIdx.NullPages) < minIndexPages {
		t.Errorf("column %s column index pages = %d, want at least %d", spec.path, len(colIdx.NullPages), minIndexPages)
	}
	if len(offIdx.PageLocations) != len(colIdx.NullPages) {
		t.Errorf("column %s offset index pages = %d, column index pages = %d", spec.path, len(offIdx.PageLocations), len(colIdx.NullPages))
	}
	assertIndexBounds(t, spec, colIdx, meta.Statistics.MinValue, meta.Statistics.MaxValue)
	other := encryptedFooterColumnKeySecret
	if spec.columnKey {
		other = encryptedFooterColumnKeyFooter
	}
	if _, err := decryptModule(other, columnKeyAAD(columnIndexModule, rowGroup, column), data[chunk.ColumnIndexOffset:chunk.ColumnIndexOffset+int64(chunk.ColumnIndexLength)]); err == nil {
		t.Errorf("column %s column index decrypted with the other key", spec.path)
	}
	if !spec.columnKey {
		assertPlaintextAbsent(t, spec.path+" column index", columnIndex, []string{"columnkey-secret:", "columnkey-note:"})
	}
}

func assertIndexBounds(t *testing.T, spec encryptedFooterColumnSpec, idx format.ColumnIndex, chunkMin, chunkMax []byte) {
	t.Helper()
	if chunkMin == nil {
		for i, nullPage := range idx.NullPages {
			if !nullPage {
				t.Errorf("column %s page %d is not null, want an all-null column index", spec.path, i)
			}
		}
		return
	}
	sawMin, sawMax := false, false
	for i, nullPage := range idx.NullPages {
		if nullPage {
			continue
		}
		if i >= len(idx.MinValues) || i >= len(idx.MaxValues) {
			t.Fatalf("column %s page %d missing bounds", spec.path, i)
		}
		// Byte-array column index bounds are truncated to DefaultColumnIndexSizeLimit.
		// The min is a prefix of the chunk min. The max is incremented after
		// truncation, so it is not a prefix of the chunk max. Integer bounds
		// are stored whole and must match the chunk statistics.
		if spec.typ == format.ByteArray {
			if len(idx.MinValues[i]) > 0 && bytes.HasPrefix(chunkMin, idx.MinValues[i]) {
				sawMin = true
			}
			continue
		}
		if bytes.Equal(idx.MinValues[i], chunkMin) {
			sawMin = true
		}
		if bytes.Equal(idx.MaxValues[i], chunkMax) {
			sawMax = true
		}
	}
	if spec.typ == format.ByteArray {
		if !sawMin {
			t.Errorf("column %s column index min is not a prefix of chunk min %q", spec.path, chunkMin)
		}
		return
	}
	if !sawMin || !sawMax {
		t.Errorf("column %s column index does not include chunk bounds %q/%q", spec.path, chunkMin, chunkMax)
	}
}

func decryptIndex(t *testing.T, data []byte, offset int64, length int32, key []byte, module byte, rowGroup, column int16, what string) []byte {
	t.Helper()
	return decryptIndexBytes(t, data, offset, length, key, module, rowGroup, column, what)
}

func decryptIndexBytes(t *testing.T, data []byte, offset int64, length int32, key []byte, module byte, rowGroup, column int16, what string) []byte {
	t.Helper()
	blob := data[offset : offset+int64(length)]
	assertExactEnvelope(t, blob, what)
	plain, err := decryptModule(key, columnKeyAAD(module, rowGroup, column), blob)
	if err != nil {
		t.Fatalf("%s: decrypt: %v", what, err)
	}
	if _, err := decryptModule(key, columnKeyAAD(columnMetaDataModule, rowGroup, column), blob); err == nil && module != columnMetaDataModule {
		t.Errorf("%s decrypted with the column-metadata module", what)
	}
	return plain
}

func assertExactEnvelope(t *testing.T, blob []byte, what string) {
	t.Helper()
	if len(blob) < 4 {
		t.Fatalf("%s envelope length = %d", what, len(blob))
	}
	moduleLen := binary.LittleEndian.Uint32(blob[:4])
	if int(moduleLen)+4 != len(blob) {
		t.Fatalf("%s envelope length = %d, header says %d", what, len(blob), int(moduleLen)+4)
	}
}

func assertRangeInside(t *testing.T, what string, offset int64, length int32, footerAt int64) {
	t.Helper()
	if offset <= 0 || length <= 0 || offset+int64(length) > footerAt {
		t.Errorf("%s range offset=%d length=%d footer=%d", what, offset, length, footerAt)
	}
}

func rangesOverlap(aOff int64, aLen int32, bOff int64, bLen int32) bool {
	aEnd := aOff + int64(aLen)
	bEnd := bOff + int64(bLen)
	return aOff < bEnd && bOff < aEnd
}

func sameColumnPayload(a, b format.ColumnMetaData, sizes bool) error {
	if a.Type != b.Type || a.Codec != b.Codec || a.NumValues != b.NumValues || (sizes && (a.TotalCompressedSize != b.TotalCompressedSize || a.TotalUncompressedSize != b.TotalUncompressedSize)) {
		return fmt.Errorf("type=%v/%v codec=%v/%v values=%d/%d compressed=%d/%d uncompressed=%d/%d",
			a.Type, b.Type, a.Codec, b.Codec, a.NumValues, b.NumValues, a.TotalCompressedSize, b.TotalCompressedSize, a.TotalUncompressedSize, b.TotalUncompressedSize)
	}
	if !slices.Equal(a.PathInSchema, b.PathInSchema) || !slices.Equal(a.Encoding, b.Encoding) {
		return fmt.Errorf("path=%v/%v encoding=%v/%v", a.PathInSchema, b.PathInSchema, a.Encoding, b.Encoding)
	}
	if !reflect.DeepEqual(a.EncodingStats, b.EncodingStats) {
		return fmt.Errorf("encoding stats %+v vs %+v", a.EncodingStats, b.EncodingStats)
	}
	if a.Statistics.NullCount != b.Statistics.NullCount || !bytes.Equal(a.Statistics.MinValue, b.Statistics.MinValue) || !bytes.Equal(a.Statistics.MaxValue, b.Statistics.MaxValue) {
		return fmt.Errorf("stats nulls=%d/%d min=%q/%q max=%q/%q", a.Statistics.NullCount, b.Statistics.NullCount, a.Statistics.MinValue, b.Statistics.MinValue, a.Statistics.MaxValue, b.Statistics.MaxValue)
	}
	if a.BloomFilterLength != b.BloomFilterLength {
		return fmt.Errorf("bloom length %d vs %d", a.BloomFilterLength, b.BloomFilterLength)
	}
	if !reflect.DeepEqual(a.SizeStatistics, b.SizeStatistics) {
		return fmt.Errorf("size stats %+v vs %+v", a.SizeStatistics, b.SizeStatistics)
	}
	return nil
}

func assertFooterOnlyReader(t *testing.T, data []byte, groups [][]encryptedFooterColumnRow, bloom bloomPlacement, minIndexPages int) {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(footerOnlyColumnKeys{footer: encryptedFooterColumnKeyFooter}))
	if err != nil {
		t.Fatalf("footer-only open: %v", err)
	}
	if f.NumRows() != int64(columnKeyRowCount(groups)) {
		t.Fatalf("footer-only rows = %d, want %d", f.NumRows(), columnKeyRowCount(groups))
	}
	wantPaths := [][]string{{"secret"}, {"shared"}, {"note"}, {"tag"}}
	if !reflect.DeepEqual(f.Schema().Columns(), wantPaths) {
		t.Fatalf("footer-only schema columns = %v, want %v", f.Schema().Columns(), wantPaths)
	}

	visible := readVisibleRows(t, f)
	wantVisible := visibleRows(groups)
	if len(visible) != len(wantVisible) {
		t.Fatalf("footer-only visible rows = %d, want %d", len(visible), len(wantVisible))
	}
	for i := range wantVisible {
		if visible[i].Shared != wantVisible[i].Shared || !columnKeySameInt32(visible[i].Tag, wantVisible[i].Tag) {
			t.Errorf("footer-only row %d = {shared:%d tag:%v}, want {shared:%d tag:%v}", i, visible[i].Shared, ptrInt32(visible[i].Tag), wantVisible[i].Shared, ptrInt32(wantVisible[i].Tag))
		}
	}

	if columnKeyRowCount(groups) == 0 {
		n, err := NewGenericReader[encryptedFooterColumnRow](f).Read(make([]encryptedFooterColumnRow, 1))
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("footer-only empty read = %d, %v", n, err)
		}
		return
	}

	full := NewGenericReader[encryptedFooterColumnRow](f)
	defer full.Close()
	_, err = full.Read(make([]encryptedFooterColumnRow, 4))
	if !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("footer-only full-row read: %v, want ErrKeyNotFound", err)
	}

	for i, rg := range f.RowGroups() {
		chunks := rg.ColumnChunks()
		for j, spec := range encryptedFooterColumnSpecs() {
			chunk := chunks[j]
			if spec.columnKey {
				pages := chunk.Pages()
				page, pageErr := pages.ReadPage()
				pages.Close()
				if page != nil {
					Release(page)
				}
				if !errors.Is(pageErr, ErrKeyNotFound) {
					t.Errorf("row group %d column %s pages: %v, want ErrKeyNotFound", i, spec.path, pageErr)
				}
				if _, indexErr := chunk.ColumnIndex(); !errors.Is(indexErr, ErrKeyNotFound) {
					t.Errorf("row group %d column %s column index: %v, want ErrKeyNotFound", i, spec.path, indexErr)
				}
				bf := chunk.BloomFilter()
				if bf == nil {
					t.Errorf("row group %d column %s: missing-key bloom filter is nil", i, spec.path)
					continue
				}
				if _, bloomErr := bf.Check(ValueOf(groups[i][0].Secret)); !errors.Is(bloomErr, ErrKeyNotFound) {
					t.Errorf("row group %d column %s bloom check: %v, want ErrKeyNotFound", i, spec.path, bloomErr)
				}
				continue
			}
			assertReadableFooterColumn(t, chunk, spec, groups[i], bloom, minIndexPages)
		}
	}
}

func assertReadableFooterColumn(t *testing.T, chunk ColumnChunk, spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow, bloom bloomPlacement, minIndexPages int) {
	t.Helper()
	if len(rows) == 0 {
		return
	}
	index, err := chunk.ColumnIndex()
	if err != nil {
		t.Fatalf("column %s column index: %v", spec.path, err)
	}
	if index.NumPages() < 1 {
		t.Errorf("column %s reader column index pages = %d, want at least 1", spec.path, index.NumPages())
	}
	_, wantMin, _ := columnBounds(spec, rows)
	if wantMin == nil {
		for p := range index.NumPages() {
			if !index.NullPage(p) {
				t.Errorf("column %s reader page %d is not null", spec.path, p)
			}
		}
	}
	assertBloomCheck(t, chunk, spec, rows, bloom)
}

func assertBloomCheck(t *testing.T, chunk ColumnChunk, spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow, bloom bloomPlacement) {
	t.Helper()
	bf := chunk.BloomFilter()
	if bloom == bloomNowhere {
		if bf != nil {
			t.Errorf("column %s bloom filter present while bloom filters are off", spec.path)
		}
		return
	}
	if bf == nil {
		t.Fatalf("column %s missing bloom filter", spec.path)
	}
	present, absent, hasValue := columnProbe(spec, rows)
	if !hasValue {
		if _, err := bf.Check(absent); err != nil {
			t.Errorf("column %s bloom check with no values: %v", spec.path, err)
		}
		return
	}
	ok, err := bf.Check(present)
	if err != nil || !ok {
		t.Errorf("column %s bloom Check(present) = %v, %v", spec.path, ok, err)
	}
	ok, err = bf.Check(absent)
	if err != nil || ok {
		t.Errorf("column %s bloom Check(absent) = %v, %v", spec.path, ok, err)
	}
}

func columnProbe(spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow) (present, absent Value, ok bool) {
	switch spec.path {
	case "secret":
		if len(rows) == 0 {
			return Value{}, Value{}, false
		}
		return ValueOf(rows[0].Secret), ValueOf("columnkey-secret:absent"), true
	case "note":
		for _, row := range rows {
			if row.Note != nil {
				return ValueOf(*row.Note), ValueOf("columnkey-note:absent"), true
			}
		}
		return Value{}, ValueOf("columnkey-note:absent"), false
	case "shared":
		if len(rows) == 0 {
			return Value{}, Value{}, false
		}
		return ValueOf(rows[0].Shared), ValueOf(int64(-999999)), true
	case "tag":
		for _, row := range rows {
			if row.Tag != nil {
				return ValueOf(*row.Tag), ValueOf(int32(-999999)), true
			}
		}
		return Value{}, ValueOf(int32(-999999)), false
	default:
		return Value{}, Value{}, false
	}
}

func assertFullKeyReader(t *testing.T, data []byte, groups [][]encryptedFooterColumnRow, bloom bloomPlacement, decrypted [][]format.ColumnMetaData, minIndexPages int) {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(encryptedFooterFullKeys()))
	if err != nil {
		t.Fatalf("full-key open: %v", err)
	}
	got := readColumnKeyRows(t, f)
	want := flattenColumnKeyRows(groups)
	if len(got) != len(want) {
		t.Fatalf("full-key rows = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Secret != want[i].Secret || got[i].Shared != want[i].Shared || !columnKeySameString(got[i].Note, want[i].Note) || !columnKeySameInt32(got[i].Tag, want[i].Tag) {
			t.Fatalf("full-key row %d = {secret:%q shared:%d note:%v tag:%v}, want {secret:%q shared:%d note:%v tag:%v}",
				i, got[i].Secret, got[i].Shared, ptrString(got[i].Note), ptrInt32(got[i].Tag),
				want[i].Secret, want[i].Shared, ptrString(want[i].Note), ptrInt32(want[i].Tag))
		}
	}
	if len(groups) == 0 {
		return
	}
	for i, rg := range f.Metadata().RowGroups {
		chunks := f.RowGroups()[i].ColumnChunks()
		for j, spec := range encryptedFooterColumnSpecs() {
			gotMeta := rg.Columns[j].MetaData
			if err := sameColumnPayload(gotMeta, decrypted[i][j], true); err != nil {
				t.Errorf("row group %d column %s: reader metadata differs from stored blob: %v", i, spec.path, err)
			}
			if spec.columnKey && len(rg.Columns[j].EncryptedColumnMetadata) == 0 {
				t.Errorf("row group %d column %s: reader dropped encrypted_column_metadata", i, spec.path)
			}
			if !spec.columnKey && len(rg.Columns[j].EncryptedColumnMetadata) != 0 {
				t.Errorf("row group %d column %s: reader stored encrypted_column_metadata on a footer-key column", i, spec.path)
			}
			// Bloom offsets live in the sealed metadata. The reader must surface the same offset.
			if gotMeta.BloomFilterOffset != decrypted[i][j].BloomFilterOffset || gotMeta.BloomFilterLength != decrypted[i][j].BloomFilterLength {
				t.Errorf("row group %d column %s: reader bloom %d/%d, stored %d/%d", i, spec.path, gotMeta.BloomFilterOffset, gotMeta.BloomFilterLength, decrypted[i][j].BloomFilterOffset, decrypted[i][j].BloomFilterLength)
			}
			assertReadableColumnValues(t, chunks[j], spec, groups[i], bloom, minIndexPages)
		}
	}
}

func assertReadableColumnValues(t *testing.T, chunk ColumnChunk, spec encryptedFooterColumnSpec, rows []encryptedFooterColumnRow, bloom bloomPlacement, minIndexPages int) {
	t.Helper()
	if len(rows) == 0 {
		return
	}
	index, err := chunk.ColumnIndex()
	if err != nil {
		t.Fatalf("column %s column index: %v", spec.path, err)
	}
	wantPages := 1
	if spec.path == "secret" {
		wantPages = minIndexPages
	}
	if index.NumPages() < wantPages {
		t.Errorf("column %s full-key column index pages = %d, want at least %d", spec.path, index.NumPages(), wantPages)
	}
	assertBloomCheck(t, chunk, spec, rows, bloom)
}

func visibleRows(groups [][]encryptedFooterColumnRow) []footerVisibleRow {
	rows := flattenColumnKeyRows(groups)
	out := make([]footerVisibleRow, len(rows))
	for i, row := range rows {
		out[i] = footerVisibleRow{Shared: row.Shared, Tag: row.Tag}
	}
	return out
}

func readVisibleRows(t *testing.T, f *File) []footerVisibleRow {
	t.Helper()
	r := NewGenericReader[footerVisibleRow](f)
	defer r.Close()
	var out []footerVisibleRow
	buf := make([]footerVisibleRow, 8)
	for {
		n, err := r.Read(buf)
		for _, row := range buf[:n] {
			out = append(out, cloneVisible(row))
		}
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("read footer-key columns: %v", err)
		}
	}
}

func readColumnKeyRows(t *testing.T, f *File) []encryptedFooterColumnRow {
	t.Helper()
	r := NewGenericReader[encryptedFooterColumnRow](f)
	defer r.Close()
	var out []encryptedFooterColumnRow
	buf := make([]encryptedFooterColumnRow, 8)
	for {
		n, err := r.Read(buf)
		for _, row := range buf[:n] {
			out = append(out, cloneColumnKeyRow(row))
		}
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
	}
}

func cloneColumnKeyRow(row encryptedFooterColumnRow) encryptedFooterColumnRow {
	if row.Note != nil {
		s := *row.Note
		row.Note = &s
	}
	if row.Tag != nil {
		v := *row.Tag
		row.Tag = &v
	}
	return row
}

func cloneVisible(row footerVisibleRow) footerVisibleRow {
	if row.Tag != nil {
		v := *row.Tag
		row.Tag = &v
	}
	return row
}

func columnKeySameString(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func columnKeySameInt32(a, b *int32) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func ptrString(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func ptrInt32(p *int32) any {
	if p == nil {
		return nil
	}
	return *p
}
