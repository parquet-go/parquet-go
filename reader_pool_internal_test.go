package parquet

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestRowGroupRowsReleaseDeferredClearsStaleBufferSlots(t *testing.T) {
	type row struct {
		S string `parquet:"s,plain"`
	}

	// Write enough rows to cross a page boundary and leave both consumed
	// prefix slots and an unused tail after a short refill.
	const totalRows = defaultValueBufferSize + 11
	rows := make([]row, totalRows)
	for i := range rows {
		rows[i] = row{S: fmt.Sprintf("val-%04d-%s", i, strings.Repeat("x", 32))}
	}

	var buf bytes.Buffer
	w := NewGenericWriter[row](&buf, PageBufferSize(defaultValueBufferSize*41))
	if _, err := w.Write(rows[:defaultValueBufferSize]); err != nil {
		t.Fatalf("Write page 1: %v", err)
	}
	if _, err := w.Write(rows[defaultValueBufferSize:]); err != nil {
		t.Fatalf("Write page 2: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	rr := f.RowGroups()[0].Rows().(*rowGroupRows)
	defer rr.Close()
	deferred := rr.setPooled(true)

	// Consume the first full buffer (entire page 1).
	out := make([]Row, defaultValueBufferSize)
	n, err := rr.ReadRows(out)
	if err != nil || n != defaultValueBufferSize {
		t.Fatalf("first ReadRows: n=%d err=%v", n, err)
	}

	// Reading 5 more rows finishes page 1 (deferring it) and refills 11 rows from page 2,
	// leaving stale page-1 values in slots [11:170].
	n, err = rr.ReadRows(out[:5])
	if err != nil || n != 5 {
		t.Fatalf("second ReadRows: n=%d err=%v", n, err)
	}
	if len(*deferred) == 0 {
		t.Fatalf("expected at least one deferred page before releaseDeferred")
	}
	colBuf := rr.buffer(0)
	if rr.columns[0].offset != 5 || rr.columns[0].length != 11 {
		t.Fatalf("expected offset=5 length=11, got offset=%d length=%d", rr.columns[0].offset, rr.columns[0].length)
	}
	if colBuf[11] == (Value{}) {
		t.Fatalf("expected stale page-1 Value at slot 11 before releaseDeferred")
	}
	rr.releaseDeferred()
	if len(*deferred) != 0 {
		t.Fatalf("expected deferred queue empty after releaseDeferred, got %d", len(*deferred))
	}

	for i := range 5 {
		if colBuf[i] != (Value{}) {
			t.Fatalf("stale consumed Value left at slot %d after releaseDeferred: %#v", i, colBuf[i])
		}
	}
	for i := 5; i < 11; i++ {
		if colBuf[i] == (Value{}) {
			t.Fatalf("unread Value at slot %d was unexpectedly cleared", i)
		}
	}
	for i := 11; i < len(colBuf); i++ {
		if colBuf[i] != (Value{}) {
			t.Fatalf("stale tail Value left at slot %d after releaseDeferred: %#v", i, colBuf[i])
		}
	}

	// Remaining 6 rows still read accurately; releasing the final deferred page clears the buffer.
	n, err = rr.ReadRows(out[:10])
	if err != io.EOF || n != 6 {
		t.Fatalf("EOF ReadRows: n=%d err=%v", n, err)
	}
	for i := range n {
		got := out[i][0].String()
		want := rows[defaultValueBufferSize+5+i].S
		if got != want {
			t.Fatalf("remaining row %d = %q, want %q", i, got, want)
		}
	}
	rr.releaseDeferred()
	if len(*deferred) != 0 {
		t.Fatalf("expected deferred queue empty after final releaseDeferred, got %d", len(*deferred))
	}
	for i := range colBuf {
		if colBuf[i] != (Value{}) {
			t.Fatalf("stale Value left at slot %d after final releaseDeferred: %#v", i, colBuf[i])
		}
	}
}

func TestPooledRowBufClearsCapacityTail(t *testing.T) {
	assertRowBufCleared := func(t *testing.T, rowbuf []Row) {
		t.Helper()
		for i, r := range rowbuf {
			full := r[:cap(r)]
			for j, v := range full {
				if v != (Value{}) {
					t.Fatalf("stale Value in rowbuf[%d][%d] (len=%d cap=%d): %#v", i, j, len(r), cap(r), v)
				}
			}
		}
	}

	t.Run("ClassicReaderShrinkingRepeatedRow", func(t *testing.T) {
		type repRow struct {
			Items []string `parquet:"items,plain"`
		}
		var buf bytes.Buffer
		w := NewGenericWriter[repRow](&buf, PageBufferSize(4096))
		longItems := make([]string, 8)
		for i := range longItems {
			longItems[i] = fmt.Sprintf("long-%d-%s", i, strings.Repeat("a", 24))
		}
		// Keep both rows on the same page so first Read leaves r.rowbuf[0]
		// un-cleared at len=8, second Read shrinks it to len=1 with stale
		// values in [1:8], and EOF triggers finishPooledRow.
		if _, err := w.Write([]repRow{{Items: longItems}, {Items: []string{"short"}}}); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		r := NewReader(bytes.NewReader(buf.Bytes()))
		defer r.Close()

		var first, second, third repRow
		if err := r.Read(&first); err != nil {
			t.Fatalf("first Read: %v", err)
		}
		if err := r.Read(&second); err != nil {
			t.Fatalf("second Read: %v", err)
		}
		if len(second.Items) != 1 || second.Items[0] != "short" {
			t.Fatalf("second = %#v, want [short]", second)
		}
		if err := r.Read(&third); err != io.EOF {
			t.Fatalf("third Read: err=%v, want io.EOF", err)
		}
		if cap(r.rowbuf[0]) < len(longItems) {
			t.Fatalf("expected rowbuf[0] cap >= %d, got %d", len(longItems), cap(r.rowbuf[0]))
		}
		assertRowBufCleared(t, r.rowbuf)
	})

	t.Run("GenericConvertedShrinkingRow", func(t *testing.T) {
		// Shredded variant with 2 typed string fields has 4 leaf columns
		// (metadata, value, typed_value.x, typed_value.y) and converts down
		// to a 2-column unshredded variant within a single ReadRows call.
		shredded, err := ShreddedVariant(Group{
			"x": String(),
			"y": String(),
		})
		if err != nil {
			t.Fatalf("ShreddedVariant: %v", err)
		}
		srcSchema := NewSchema("src", Group{"v": shredded})
		type dstRow struct {
			V any `parquet:"v,variant"`
		}
		var buf bytes.Buffer
		w := NewGenericWriter[any](&buf, srcSchema)
		if _, err := w.Write([]any{
			map[string]any{"v": map[string]any{"x": "alpha", "y": "beta"}},
		}); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		r := NewGenericReader[dstRow](bytes.NewReader(buf.Bytes()))
		defer r.Close()

		dst := make([]dstRow, 1)
		n, err := r.Read(dst)
		if (err != nil && err != io.EOF) || n != 1 {
			t.Fatalf("Read: n=%d err=%v", n, err)
		}
		if cap(r.base.rowbuf[0]) < 4 {
			t.Fatalf("expected converted rowbuf[0] cap >= 4, got %d", cap(r.base.rowbuf[0]))
		}
		assertRowBufCleared(t, r.base.rowbuf)
	})

	t.Run("NonPooledRowBufPreservesExternalCapacityTail", func(t *testing.T) {
		slab := []Value{ByteArrayValue([]byte("row0")), ByteArrayValue([]byte("row1"))}
		r := &Reader{rowbuf: []Row{slab[:1]}}
		r.Reset()
		if slab[0] != (Value{}) {
			t.Fatalf("expected slab[0] cleared, got %#v", slab[0])
		}
		if slab[1].String() != "row1" {
			t.Fatalf("non-pooled clearRowBuf clobbered external capacity tail: %#v", slab[1])
		}
	})

	t.Run("OversizedRepeatedRowDropsCapacityAfterClearing", func(t *testing.T) {
		type repRow struct {
			Items []string `parquet:"items,plain"`
		}
		longItems := make([]string, 100)
		for i := range longItems {
			longItems[i] = fmt.Sprintf("item-%03d", i)
		}
		var buf bytes.Buffer
		if err := Write(&buf, []repRow{
			{Items: longItems},
			{Items: []string{"small-1"}},
			{Items: []string{"small-2"}},
		}); err != nil {
			t.Fatalf("Write: %v", err)
		}

		r := NewGenericReader[repRow](bytes.NewReader(buf.Bytes()))
		defer r.Close()

		dst := make([]repRow, 1)
		if n, err := r.Read(dst); err != nil || n != 1 {
			t.Fatalf("first Read: n=%d err=%v", n, err)
		}
		spike := r.base.rowbuf[0][:cap(r.base.rowbuf[0])]
		if len(spike) < len(longItems) {
			t.Fatalf("expected initial rowbuf cap >= %d, got %d", len(longItems), len(spike))
		}

		if err := r.SeekToRow(1); err != nil {
			t.Fatalf("SeekToRow: %v", err)
		}
		if cap(r.base.rowbuf[0]) != len(spike) {
			t.Fatalf("expected SeekToRow on empty-length buffer to keep cap=%d, got %d", len(spike), cap(r.base.rowbuf[0]))
		}

		if n, err := r.Read(dst); err != nil || n != 1 {
			t.Fatalf("second Read: n=%d err=%v", n, err)
		}
		for i, v := range spike {
			if v != (Value{}) {
				t.Fatalf("stale Value left in dropped spike buffer at %d: %#v", i, v)
			}
		}
		if r.base.rowbuf[0] != nil {
			t.Fatalf("expected oversized rowbuf[0] dropped to nil, got cap=%d", cap(r.base.rowbuf[0]))
		}

		if n, err := r.Read(dst); (err != nil && err != io.EOF) || n != 1 || len(dst[0].Items) != 1 || dst[0].Items[0] != "small-2" {
			t.Fatalf("third Read: n=%d err=%v got=%#v", n, err, dst[0])
		}
		if cap(r.base.rowbuf[0]) >= len(longItems) {
			t.Fatalf("expected small replacement buffer, got cap=%d", cap(r.base.rowbuf[0]))
		}
	})
}

func TestRowGroupRowsReleaseDeferredSkipsNonDeferredColumns(t *testing.T) {
	type row struct {
		Long  string `parquet:"long,plain"`
		Short string `parquet:"short,plain"`
	}

	const totalRows = defaultValueBufferSize + 11
	rows := make([]row, totalRows)
	for i := range rows {
		rows[i] = row{
			Long:  fmt.Sprintf("val-%04d-%s", i, strings.Repeat("x", 32)),
			Short: "ok",
		}
	}

	var buf bytes.Buffer
	w := NewGenericWriter[row](&buf, PageBufferSize(defaultValueBufferSize*41))
	if _, err := w.Write(rows[:defaultValueBufferSize]); err != nil {
		t.Fatalf("Write page 1: %v", err)
	}
	if _, err := w.Write(rows[defaultValueBufferSize:]); err != nil {
		t.Fatalf("Write page 2: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	rr := f.RowGroups()[0].Rows().(*rowGroupRows)
	defer rr.Close()
	deferred := rr.setPooled(true)

	out := make([]Row, defaultValueBufferSize)
	if n, err := rr.ReadRows(out); err != nil || n != defaultValueBufferSize {
		t.Fatalf("first ReadRows: n=%d err=%v", n, err)
	}
	if n, err := rr.ReadRows(out[:5]); err != nil || n != 5 {
		t.Fatalf("second ReadRows: n=%d err=%v", n, err)
	}
	if len(*deferred) == 0 || !rr.columns[0].reader.pageDeferred || rr.columns[1].reader.pageDeferred {
		t.Fatalf("expected only column 0 deferred, got deferred=%d col0=%v col1=%v",
			len(*deferred), rr.columns[0].reader.pageDeferred, rr.columns[1].reader.pageDeferred)
	}

	rr.releaseDeferred()
	if rr.columns[0].reader.pageDeferred {
		t.Fatalf("expected column 0 pageDeferred reset after releaseDeferred")
	}
	col0 := rr.buffer(0)
	for i := range 5 {
		if col0[i] != (Value{}) {
			t.Fatalf("expected deferred column 0 slot %d cleared, got %#v", i, col0[i])
		}
	}
	if col1 := rr.buffer(1); col1[0] == (Value{}) {
		t.Fatalf("expected non-deferred column 1 buffer untouched by releaseDeferred")
	}
}

type testCustomType struct{ Type }

func TestNodeCopiesAssignedValues(t *testing.T) {
	shreddedBuiltIn, err := ShreddedVariant(Leaf(Int32Type))
	if err != nil {
		t.Fatalf("ShreddedVariant(Int32Type): %v", err)
	}
	builtIn := NewSchema("builtin", Group{
		"s":  String(),
		"b":  Leaf(ByteArrayType),
		"f":  Leaf(FixedLenByteArrayType(8)),
		"u":  UUID(),
		"d":  Decimal(2, 10, FixedLenByteArrayType(16)),
		"j":  JSON(),
		"v":  Variant(),
		"sv": shreddedBuiltIn,
	})
	if !nodeCopiesAssignedValues(builtIn) {
		t.Fatalf("expected built-in schema to allow pooled reads")
	}

	// Any custom Type (including scalar types, whose ConvertValue may receive
	// pooled ByteArray source values) must disable pooled reads.
	customScalar := NewSchema("custom_scalar", Group{
		"s": String(),
		"i": Leaf(testCustomType{Type: Int32Type}),
	})
	if nodeCopiesAssignedValues(customScalar) {
		t.Fatalf("expected custom scalar Int32 type to disable pooled reads")
	}

	customBytes := NewSchema("custom_bytes", Group{
		"s": String(),
		"c": Leaf(testCustomType{Type: ByteArrayType}),
	})
	if nodeCopiesAssignedValues(customBytes) {
		t.Fatalf("expected custom ByteArray Type to disable pooled reads")
	}

	customDecimal := NewSchema("custom_decimal", Group{
		"d": Decimal(2, 10, testCustomType{Type: FixedLenByteArrayType(16)}),
	})
	if nodeCopiesAssignedValues(customDecimal) {
		t.Fatalf("expected decimal wrapping custom FixedLenByteArray Type to disable pooled reads")
	}

	shreddedCustom, err := ShreddedVariant(Leaf(testCustomType{Type: ByteArrayType}))
	if err != nil {
		t.Fatalf("ShreddedVariant(custom): %v", err)
	}
	customVariant := NewSchema("custom_variant", Group{
		"v": shreddedCustom,
	})
	if nodeCopiesAssignedValues(customVariant) {
		t.Fatalf("expected shredded VARIANT with custom Type leaf to disable pooled reads")
	}

	scalarOnly := NewSchema("scalar_only", Group{
		"i": Leaf(Int64Type),
		"f": Leaf(FloatType),
		"b": Leaf(BooleanType),
	})
	if canPoolReader(scalarOnly, nil) {
		t.Fatalf("expected scalar-only schema to skip pooled reads")
	}
	fixedOnly := NewSchema("fixed_only", Group{
		"f": Leaf(FixedLenByteArrayType(8)),
		"u": UUID(),
	})
	if canPoolReader(fixedOnly, nil) {
		t.Fatalf("expected FixedLenByteArray-only schema to skip pooled reads")
	}
	if !canPoolReader(builtIn, nil) {
		t.Fatalf("expected built-in byte-array schema to enable pooled reads")
	}
}

func TestConvertedRowGroupCustomSourceSchemaDisablesPooling(t *testing.T) {
	type srcRow struct {
		N int32  `parquet:"n"`
		S string `parquet:"s,plain"`
	}
	type dstRow struct {
		S string `parquet:"s,plain"`
	}

	var buf bytes.Buffer
	if err := Write(&buf, []srcRow{{S: "alpha", N: 1}, {S: "beta", N: 2}}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	customSrcSchema := NewSchema("custom_src", Group{
		"s": String(),
		"n": Leaf(testCustomType{Type: Int32Type}),
	})
	base := f.RowGroups()[0]
	srcRG := &rowGroup{
		schema:  customSrcSchema,
		numRows: base.NumRows(),
		columns: base.ColumnChunks(),
	}

	r := NewGenericRowGroupReader[dstRow](srcRG)
	defer r.Close()

	dst := make([]dstRow, 2)
	if n, err := r.Read(dst); (err != nil && err != io.EOF) || n != 2 {
		t.Fatalf("Read: n=%d err=%v", n, err)
	}
	if dst[0].S != "alpha" || dst[1].S != "beta" {
		t.Fatalf("got %#v, want alpha/beta", dst)
	}

	cr, ok := r.base.file.rows.(*convertedRows)
	if !ok {
		t.Fatalf("expected *convertedRows, got %T", r.base.file.rows)
	}
	if cr.pooledRows != nil {
		t.Fatalf("expected convertedRows.pooledRows == nil for custom source schema")
	}
	rr, ok := cr.rows.(*rowGroupRows)
	if !ok {
		t.Fatalf("expected underlying *rowGroupRows, got %T", cr.rows)
	}
	if !rr.columns[1].reader.detach || rr.columns[1].reader.deferred != nil {
		t.Fatalf("expected underlying rowGroupRows to remain detached/non-pooled (detach=%v deferred=%v)",
			rr.columns[1].reader.detach, rr.columns[1].reader.deferred != nil)
	}
}

type sharedRowsRowGroup struct {
	RowGroup
	rows Rows
}

func (g *sharedRowsRowGroup) Rows() Rows {
	if g.rows == nil {
		g.rows = g.RowGroup.Rows()
	}
	return g.rows
}

func TestExternalSharedRowsNotPooled(t *testing.T) {
	type fullRow struct {
		S string `parquet:"s,plain"`
		N int32  `parquet:"n"`
	}
	type projRow struct {
		S string `parquet:"s,plain"`
	}

	makeRows := func(prefix string, n int) []fullRow {
		out := make([]fullRow, n)
		for i := range out {
			out[i] = fullRow{
				S: fmt.Sprintf("%s-%05d-%s", prefix, i, strings.Repeat("x", 48)),
				N: int32(i),
			}
		}
		return out
	}

	var buf1, buf2 bytes.Buffer
	wantRows := makeRows("keep", 512)
	if err := Write(&buf1, wantRows, PageBufferSize(2048)); err != nil {
		t.Fatalf("Write file1: %v", err)
	}
	if err := Write(&buf2, makeRows("clobber", 512), PageBufferSize(2048)); err != nil {
		t.Fatalf("Write file2: %v", err)
	}
	f1, err := OpenFile(bytes.NewReader(buf1.Bytes()), int64(buf1.Len()))
	if err != nil {
		t.Fatalf("OpenFile 1: %v", err)
	}
	f2, err := OpenFile(bytes.NewReader(buf2.Bytes()), int64(buf2.Len()))
	if err != nil {
		t.Fatalf("OpenFile 2: %v", err)
	}

	rg := &sharedRowsRowGroup{RowGroup: f1.RowGroups()[0]}
	r := NewRowGroupReader(rg)

	var first fullRow
	if err := r.Read(&first); err != nil {
		t.Fatalf("Read(0): %v", err)
	}
	if first.S != wantRows[0].S {
		t.Fatalf("row 0 = %q, want %q", first.S, wantRows[0].S)
	}

	// Switch to a projected schema so updateReadSchema builds a convertedRowGroup
	// while retaining the external shared Rows via Reset().
	var projected projRow
	if err := r.Read(&projected); err != nil {
		t.Fatalf("Read(1) projected: %v", err)
	}
	if r.read.pooled || r.read.deferred != nil {
		t.Fatalf("expected external shared Rows to stay non-pooled after schema switch (pooled=%v deferred=%v)",
			r.read.pooled, r.read.deferred != nil)
	}

	// Read raw rows directly through the shared Rows handle and through r.ReadRows.
	directRaw := make([]Row, 1)
	if n, err := rg.Rows().ReadRows(directRaw); err != nil || n != 1 {
		t.Fatalf("direct ReadRows: n=%d err=%v", n, err)
	}
	wantDirect := strings.Clone(directRaw[0][0].String())
	if !strings.HasPrefix(wantDirect, "keep-") {
		t.Fatalf("unexpected direct raw row: %q", wantDirect)
	}
	raw := make([]Row, 1)
	if n, err := r.ReadRows(raw); err != nil || n != 1 {
		t.Fatalf("Reader.ReadRows: n=%d err=%v", n, err)
	}
	wantRaw := strings.Clone(raw[0][0].String())
	if !strings.HasPrefix(wantRaw, "keep-") {
		t.Fatalf("unexpected Reader.ReadRows row: %q", wantRaw)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Drain another file to reuse any pooled page buffers that were not detached.
	r2 := NewGenericReader[fullRow](f2)
	tmp := make([]fullRow, 64)
	for {
		_, err := r2.Read(tmp)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("clobber Read: %v", err)
		}
	}
	_ = r2.Close()

	if got := directRaw[0][0].String(); got != wantDirect {
		t.Fatalf("direct raw row corrupted after schema switch on shared Rows: got %q, want %q", got, wantDirect)
	}
	if got := raw[0][0].String(); got != wantRaw {
		t.Fatalf("Reader.ReadRows row corrupted after schema switch on shared Rows: got %q, want %q", got, wantRaw)
	}
}

func TestReaderFirstRowPooledCleanup(t *testing.T) {
	type repRow struct {
		Tags []string `parquet:"tags,plain"`
	}

	tags := make([]string, 32)
	for i := range tags {
		tags[i] = fmt.Sprintf("tag-%02d-%s", i, strings.Repeat("x", 32))
	}

	var buf bytes.Buffer
	if err := Write(&buf, []repRow{{Tags: tags}}, PageBufferSize(128)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	// Row 0 spans multiple pages, so page 0 is deferred during the first Read
	// call even though r.read.deferred starts nil before rows are opened.
	r := NewReader(f)
	defer r.Close()
	if !r.read.pooled || r.read.deferred != nil {
		t.Fatalf("unexpected initial state: pooled=%v deferred=%v", r.read.pooled, r.read.deferred != nil)
	}
	var got repRow
	if err := r.Read(&got); err != nil {
		t.Fatalf("Read(0): %v", err)
	}
	if r.read.deferred == nil || len(*r.read.deferred) != 0 {
		t.Fatalf("expected deferred pages released after row 0, deferred=%v", r.read.deferred)
	}
	if len(r.rowbuf[0]) != 0 {
		t.Fatalf("expected rowbuf cleared after row 0 deferred release, got len=%d", len(r.rowbuf[0]))
	}
	if len(got.Tags) != len(tags) || got.Tags[0] != tags[0] || got.Tags[len(tags)-1] != tags[len(tags)-1] {
		t.Fatalf("unexpected row 0 tags: len=%d", len(got.Tags))
	}

	// A Reconstruct error on row 0 must also clear r.rowbuf.
	type badJSONWriteRow struct {
		Doc string `parquet:"doc,json,plain"`
	}
	type badJSONReadRow struct {
		Doc map[string]any `parquet:"doc,json"`
	}
	var badBuf bytes.Buffer
	if err := Write(&badBuf, []badJSONWriteRow{{Doc: "{not-json"}}); err != nil {
		t.Fatalf("Write bad json: %v", err)
	}
	badFile, err := OpenFile(bytes.NewReader(badBuf.Bytes()), int64(badBuf.Len()))
	if err != nil {
		t.Fatalf("OpenFile bad json: %v", err)
	}
	r2 := NewReader(badFile)
	defer r2.Close()
	var bad badJSONReadRow
	if err := r2.Read(&bad); err == nil {
		t.Fatalf("expected Reconstruct error on row 0")
	}
	if len(r2.rowbuf) > 0 && len(r2.rowbuf[0]) != 0 {
		t.Fatalf("expected rowbuf cleared after row 0 Reconstruct error, got len=%d", len(r2.rowbuf[0]))
	}
	if r2.read.deferred != nil && len(*r2.read.deferred) != 0 {
		t.Fatalf("expected deferred pages released after row 0 error, got %d", len(*r2.read.deferred))
	}
}

type internalCol0OverrideRowGroup struct {
	RowGroup
	col0 ColumnChunk
}

func (g internalCol0OverrideRowGroup) ColumnChunks() []ColumnChunk {
	orig := g.RowGroup.ColumnChunks()
	out := append([]ColumnChunk(nil), orig...)
	out[0] = g.col0
	return out
}

func TestPooledRowBufClearsScratchTailOnColumn0EarlyEOF(t *testing.T) {
	type twoCol struct {
		A string `parquet:"a,plain"`
		B string `parquet:"b,plain"`
	}
	wantA := make([]twoCol, 200)
	for i := range wantA {
		wantA[i] = twoCol{
			A: fmt.Sprintf("alpha-a-%04d-%s", i, strings.Repeat("a", 32)),
			B: fmt.Sprintf("alpha-b-%04d-%s", i, strings.Repeat("b", 32)),
		}
	}
	writeFile := func(rows []twoCol, opts ...WriterOption) *File {
		var buf bytes.Buffer
		if err := Write(&buf, rows, opts...); err != nil {
			t.Fatalf("Write: %v", err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		return f
	}

	rgs := writeFile(wantA, PageBufferSize(256), MaxRowsPerRowGroup(100)).RowGroups()
	shortRG := writeFile(wantA[100:102], PageBufferSize(256)).RowGroups()[0]
	rg := MultiRowGroup(rgs[0], internalCol0OverrideRowGroup{
		RowGroup: rgs[1],
		col0:     shortRG.ColumnChunks()[0],
	})

	r := NewGenericRowGroupReader[twoCol](rg)
	defer r.Close()

	if n, err := r.Read(make([]twoCol, 5)); err != nil || n != 5 {
		t.Fatalf("initial Read: n=%d err=%v", n, err)
	}
	if !r.base.file.pooled {
		t.Fatalf("expected pooled reader for MultiRowGroup")
	}
	if err := r.SeekToRow(100); err != nil {
		t.Fatalf("SeekToRow(100): %v", err)
	}

	after := make([]twoCol, 5)
	n, err := r.Read(after)
	if err == nil {
		t.Fatalf("expected error on torn row after column-0 EOF, got n=%d", n)
	}
	if n != 2 || after[0] != wantA[100] || after[1] != wantA[101] {
		t.Fatalf("got n=%d after[:2]=%#v, want 2 rows %#v", n, after[:2], wantA[100:102])
	}

	if len(r.base.rowbuf) < 5 {
		t.Fatalf("expected rowbuf len >= 5, got %d", len(r.base.rowbuf))
	}
	for i := 2; i < 5; i++ {
		slot := r.base.rowbuf[i]
		if len(slot) != 0 {
			t.Fatalf("rowbuf[%d] len = %d, want 0", i, len(slot))
		}
		for j, v := range slot[:cap(slot)] {
			if v != (Value{}) {
				t.Fatalf("rowbuf[%d][%d] retained non-zero Value after early-EOF error: %#v", i, j, v)
			}
		}
	}
	if r.base.file.deferred != nil && len(*r.base.file.deferred) != 0 {
		t.Fatalf("expected deferred pages released, got %d", len(*r.base.file.deferred))
	}
}
