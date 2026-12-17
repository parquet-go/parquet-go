package parquet

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestRowGroupRowsClearsStaleTailSlotsOnShortRefill(t *testing.T) {
	type row struct {
		S string `parquet:"s,plain"`
	}

	// Write enough rows for a full defaultValueBufferSize (170) refill followed
	// by a short refill (11 rows) and then EOF (0 rows).
	const totalRows = defaultValueBufferSize + 11
	rows := make([]row, totalRows)
	for i := range rows {
		rows[i] = row{S: fmt.Sprintf("val-%04d", i)}
	}

	var buf bytes.Buffer
	if err := Write(&buf, rows); err != nil {
		t.Fatalf("Write: %v", err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	rr := f.RowGroups()[0].Rows().(*rowGroupRows)
	defer rr.Close()

	// Consume the first full buffer.
	out := make([]Row, defaultValueBufferSize)
	n, err := rr.ReadRows(out)
	if err != nil || n != defaultValueBufferSize {
		t.Fatalf("first ReadRows: n=%d err=%v", n, err)
	}

	// Trigger the short refill (11 rows) by reading 5 rows.
	n, err = rr.ReadRows(out[:5])
	if err != nil || n != 5 {
		t.Fatalf("second ReadRows: n=%d err=%v", n, err)
	}
	colBuf := rr.buffer(0)
	if rr.columns[0].length != 11 {
		t.Fatalf("expected short refill length=11, got %d", rr.columns[0].length)
	}
	for i := 11; i < len(colBuf); i++ {
		if colBuf[i] != (Value{}) {
			t.Fatalf("stale Value left at slot %d after short refill: %#v", i, colBuf[i])
		}
	}

	// Drain remaining 6 rows and hit EOF; all buffer slots must be cleared.
	n, err = rr.ReadRows(out[:10])
	if err != io.EOF || n != 6 {
		t.Fatalf("EOF ReadRows: n=%d err=%v", n, err)
	}
	for i := range colBuf {
		if colBuf[i] != (Value{}) {
			t.Fatalf("stale Value left at slot %d after EOF: %#v", i, colBuf[i])
		}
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
