package parquet

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

func TestAADOrdinal(t *testing.T) {
	tests := []struct {
		kind    string
		n       int
		want    int16
		wantErr bool
	}{
		{kind: "row group", n: 0, want: 0},
		{kind: "column", n: 1, want: 1},
		{kind: "page", n: math.MaxInt16, want: math.MaxInt16},
		{kind: "page", n: math.MaxInt16 + 1, wantErr: true},
		{kind: "column", n: math.MaxInt16 + 1, wantErr: true},
		{kind: "row group", n: -1, wantErr: true},
		{kind: "page", n: math.MaxInt32, wantErr: true},
	}
	for _, test := range tests {
		got, err := aadOrdinal(test.kind, test.n)
		if test.wantErr {
			var ordErr *aadOrdinalError
			if !errors.As(err, &ordErr) {
				t.Fatalf("aadOrdinal(%q, %d) err = %v, want aadOrdinalError", test.kind, test.n, err)
			}
			if ordErr.kind != test.kind || ordErr.ordinal != int64(test.n) {
				t.Fatalf("aadOrdinal(%q, %d) error = %+v", test.kind, test.n, ordErr)
			}
			if got != 0 {
				t.Fatalf("aadOrdinal(%q, %d) = %d, want 0 on error", test.kind, test.n, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("aadOrdinal(%q, %d): %v", test.kind, test.n, err)
		}
		if got != test.want {
			t.Fatalf("aadOrdinal(%q, %d) = %d, want %d", test.kind, test.n, got, test.want)
		}
	}
}

func testEncryptionConfig() *EncryptionConfig {
	return &EncryptionConfig{
		FooterKey:       bytes.Repeat([]byte{1}, 16),
		EncryptedFooter: true,
		FileIdentifier:  []byte("ordinal!"),
	}
}

type ordinalRow struct {
	V int32 `parquet:"v"`
}

// TestEncryptedPageOrdinalBoundary forces the page counter to the int16
// boundary so the check runs without writing 32768 pages.
func TestEncryptedPageOrdinalBoundary(t *testing.T) {
	w := NewGenericWriter[ordinalRow](io.Discard, WithEncryption(testEncryptionConfig()))
	col := w.ColumnWriters()[0]

	col.numPages = math.MaxInt16
	if _, err := w.Write([]ordinalRow{{V: 1}}); err != nil {
		t.Fatalf("buffer page at ordinal %d: %v", math.MaxInt16, err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush page at ordinal %d: %v", math.MaxInt16, err)
	}
	if col.numPages != math.MaxInt16+1 {
		t.Fatalf("numPages = %d, want %d", col.numPages, math.MaxInt16+1)
	}

	if _, err := w.Write([]ordinalRow{{V: 2}}); err != nil {
		t.Fatalf("buffering the next page: %v", err)
	}
	err := col.Flush()
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) {
		t.Fatalf("flush past max page ordinal: %v", err)
	}
	if ordErr.kind != "page" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("error = %+v", ordErr)
	}
}

// TestUnencryptedPageOrdinalUnaffected writes a page whose counter is past
// the encryption limit. Unencrypted files do not put that counter in an AAD.
func TestUnencryptedPageOrdinalUnaffected(t *testing.T) {
	var buf bytes.Buffer
	w := NewGenericWriter[ordinalRow](&buf, PageBufferSize(1))
	col := w.ColumnWriters()[0]
	col.numPages = math.MaxInt16 + 8
	if _, err := w.Write([]ordinalRow{{V: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]ordinalRow, 1)
	n, err := NewGenericReader[ordinalRow](f).Read(rows)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != 1 || rows[0].V != 1 {
		t.Fatalf("read %+v n=%d", rows[:n], n)
	}
}

func TestEncryptedRowGroupOrdinalBoundary(t *testing.T) {
	w := NewGenericWriter[ordinalRow](io.Discard, WithEncryption(testEncryptionConfig()))
	base := w.base.writer

	base.nextRowGroupOrdinal.Store(math.MaxInt16)
	ok := w.BeginRowGroup()
	if ok.columns[0].rowGroupOrdinal != math.MaxInt16 || ok.columns[0].ordinalErr != nil {
		t.Fatalf("ordinal=%d err=%v", ok.columns[0].rowGroupOrdinal, ok.columns[0].ordinalErr)
	}
	if _, err := ok.WriteRows([]Row{{Int32Value(1)}}); err != nil {
		t.Fatalf("row group ordinal %d: %v", math.MaxInt16, err)
	}
	if _, err := ok.Commit(); err != nil {
		t.Fatalf("commit row group ordinal %d: %v", math.MaxInt16, err)
	}

	base.nextRowGroupOrdinal.Store(uint32(math.MaxInt16) + 1)
	bad := w.BeginRowGroup()
	if bad.columns[0].ordinalErr == nil {
		t.Fatal("expected row group ordinal error")
	}
	if _, err := bad.WriteRows([]Row{{Int32Value(2)}}); err != nil {
		t.Fatal(err)
	}
	_, err := bad.Commit()
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) {
		t.Fatalf("row group ordinal %d: %v", math.MaxInt16+1, err)
	}
	if ordErr.kind != "row group" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("error = %+v", ordErr)
	}
}

func TestDecryptRejectsTooManyRowGroups(t *testing.T) {
	f := &File{decryption: &DecryptionConfig{}}
	f.metadata.RowGroups = make([]format.RowGroup, math.MaxInt16+2)
	err := f.decryptAllColumnMetadata()
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) {
		t.Fatalf("err = %v", err)
	}
	if ordErr.kind != "row group" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("error = %+v", ordErr)
	}

	f.metadata.RowGroups = make([]format.RowGroup, math.MaxInt16+1)
	if err := f.decryptAllColumnMetadata(); err != nil {
		t.Fatalf("max representable row groups: %v", err)
	}
}

func TestDecryptRejectsColumnOrdinal(t *testing.T) {
	f := &File{decryption: &DecryptionConfig{}}
	cols := make([]format.ColumnChunk, math.MaxInt16+2)
	cols[len(cols)-1].EncryptedColumnMetadata = []byte{1}
	f.metadata.RowGroups = []format.RowGroup{{Columns: cols}}
	err := f.decryptAllColumnMetadata()
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) {
		t.Fatalf("err = %v", err)
	}
	if ordErr.kind != "column" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("error = %+v", ordErr)
	}
}

func TestReadEncryptedPageOrdinalOverflow(t *testing.T) {
	empty := &FilePages{dec: &filePagesDecryptionState{
		dataPageOrd:      math.MaxInt16,
		dataPageOverflow: true,
	}}
	empty.rbuf = bufio.NewReader(bytes.NewReader(nil))
	_, _, err := empty.readEncryptedPage()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("exhausted chunk err = %v, want EOF", err)
	}

	more := &FilePages{dec: &filePagesDecryptionState{
		dataPageOrd:      math.MaxInt16,
		dataPageOverflow: true,
	}}
	more.rbuf = bufio.NewReader(bytes.NewReader([]byte{0x01}))
	_, _, err = more.readEncryptedPage()
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) || ordErr.kind != "page" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("err = %v", err)
	}
}

func TestFileRowGroupInitRejectsColumnOrdinal(t *testing.T) {
	n := math.MaxInt16 + 2
	cols := make([]format.ColumnChunk, n)
	cols[n-1].CryptoMetadata.Value = &format.EncryptionWithFooterKey{}
	columns := make([]*Column, n)
	for i := range columns {
		columns[i] = &Column{}
	}
	f := &File{decryption: &DecryptionConfig{}}
	g := &FileRowGroup{}
	err := g.init(f, columns, &format.RowGroup{Columns: cols})
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) || ordErr.kind != "column" || ordErr.ordinal != int64(n-1) {
		t.Fatalf("err = %v", err)
	}
}

func TestSeekRejectsEncryptedPageOrdinal(t *testing.T) {
	pages := make([]format.PageLocation, math.MaxInt16+2)
	for i := range pages {
		pages[i].FirstRowIndex = int64(i)
		pages[i].CompressedPageSize = 1
	}
	chunk := &FileColumnChunk{}
	chunk.offsetIndex.Store(&FileOffsetIndex{index: &format.OffsetIndex{PageLocations: pages}})
	f := &FilePages{
		chunk: chunk,
		dec:   &filePagesDecryptionState{},
	}
	err := f.SeekToRow(int64(math.MaxInt16) + 1)
	var ordErr *aadOrdinalError
	if !errors.As(err, &ordErr) || ordErr.kind != "page" || ordErr.ordinal != int64(math.MaxInt16)+1 {
		t.Fatalf("seek past max page ordinal: %v", err)
	}
	if f.index != 0 || f.skip != 0 {
		t.Fatalf("failed seek changed position: index=%d skip=%d", f.index, f.skip)
	}
	err = f.SeekToRow(int64(math.MaxInt16) + 1)
	if !errors.As(err, &ordErr) {
		t.Fatalf("second seek past max page ordinal: %v", err)
	}
	// A sequential read can leave f.index on a page whose ordinal does not
	// fit. Seeking there must still fail instead of treating the position
	// as already correct.
	f.index = math.MaxInt16 + 1
	err = f.SeekToRow(int64(math.MaxInt16) + 1)
	if !errors.As(err, &ordErr) {
		t.Fatalf("seek to current out-of-range page: %v", err)
	}

	// The last representable page is accepted by the ordinal check. Seeking
	// then fails because this FilePages has no column section to read.
	inRange := &FilePages{
		chunk: chunk,
		dec:   &filePagesDecryptionState{},
	}
	inRange.rbuf = bufio.NewReader(bytes.NewReader(nil))
	inRange.section = *io.NewSectionReader(bytes.NewReader(nil), 0, 0)
	err = inRange.SeekToRow(int64(math.MaxInt16))
	if errors.As(err, &ordErr) {
		t.Fatalf("in-range seek returned ordinal error: %v", err)
	}
	if inRange.dec.dataPageOrd != math.MaxInt16 || inRange.dec.dataPageOverflow {
		t.Fatalf("dataPageOrd=%d overflow=%v", inRange.dec.dataPageOrd, inRange.dec.dataPageOverflow)
	}
}
