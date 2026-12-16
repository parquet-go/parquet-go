package parquet

import (
	"bytes"
	"fmt"
	"io"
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

type customSchemaRowGroup struct {
	RowGroup
	schema *Schema
}

func (g customSchemaRowGroup) Schema() *Schema { return g.schema }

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
	srcRG := customSchemaRowGroup{RowGroup: f.RowGroups()[0], schema: customSrcSchema}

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
	if rr.pooled != pooledOff || !rr.columns[1].reader.detach || rr.columns[1].reader.deferred != nil {
		t.Fatalf("expected underlying rowGroupRows to remain detached/non-pooled (pooled=%v detach=%v deferred=%v)",
			rr.pooled, rr.columns[1].reader.detach, rr.columns[1].reader.deferred != nil)
	}
}
