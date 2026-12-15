package parquet

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/variant"
)

// variantMetadataRow is the row written by the shredded-variant metadata
// tests. The schema passed to the writer is shredded, so these rows go
// through column_buffer_variant.go rather than variant.Marshal.
type variantMetadataRow struct {
	V any `parquet:"v,variant"`
}

type optionalVariantRow struct {
	V *optionalVariantValue `parquet:"v"`
}

type optionalVariantValue struct {
	A int64 `variant:"a"`
}

type rawVariantMetadataRow struct {
	V rawVariantMetadata `parquet:"v,variant"`
}

type rawVariantMetadata struct {
	Metadata []byte
	Value    []byte
}

type variantMetadataCase struct {
	name  string
	value any
}

func shreddedMetadataSchema(t *testing.T) *Schema {
	t.Helper()
	return newShreddedMetadataSchema(t, false)
}

func optionalShreddedMetadataSchema(t *testing.T) *Schema {
	t.Helper()
	return newShreddedMetadataSchema(t, true)
}

func newShreddedMetadataSchema(t *testing.T, optional bool) *Schema {
	t.Helper()
	shredded, err := ShreddedVariant(Group{
		"a": Int(64),
		"b": String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var node Node = shredded
	if optional {
		node = Optional(shredded)
	}
	return NewSchema("row", Group{"v": node})
}

func variantMetadataCases() []variantMetadataCase {
	return []variantMetadataCase{
		{name: "null", value: nil},
		{name: "scalar", value: "scalar"},
		{name: "empty_object", value: struct{}{}},
		{name: "one", value: struct {
			A int64 `variant:"a"`
		}{A: 1}},
		{name: "many_sorted", value: struct {
			A int64  `variant:"a"`
			B string `variant:"b"`
			C bool   `variant:"c"`
			D int64  `variant:"d"`
			E string `variant:"e"`
			F int64  `variant:"f"`
			G string `variant:"g"`
			H int64  `variant:"h"`
		}{A: 1, B: "b", C: true, D: 4, E: "e", F: 6, G: "g", H: 8}},
		{name: "many_unsorted", value: struct {
			Z int64  `variant:"z"`
			A int64  `variant:"a"`
			M string `variant:"m"`
		}{Z: 1, A: 2, M: "m"}},
		{name: "nested_unsorted", value: struct {
			Z struct {
				B int64 `variant:"b"`
			} `variant:"z"`
			A string `variant:"a"`
		}{Z: struct {
			B int64 `variant:"b"`
		}{B: 3}, A: "a"}},
		{name: "duplicate_name", value: struct {
			A struct {
				A int64 `variant:"a"`
			} `variant:"a"`
		}{A: struct {
			A int64 `variant:"a"`
		}{A: 9}}},
		{name: "empty_field_name", value: map[string]any{"": int64(1)}},
		{name: "residual_only", value: struct {
			Z string `variant:"z"`
		}{Z: "only"}},
	}
}

// metadataBuiltFromValue is the encoding Build produces for the dictionary
// the shredded writer pre-registers. AppendTo at the call sites must match it.
func metadataBuiltFromValue(t *testing.T, value any) []byte {
	t.Helper()
	v, err := variant.ValueOf(value)
	if err != nil {
		t.Fatal(err)
	}
	var b variant.MetadataBuilder
	addVariantFieldNames(&b, v)
	_, meta := b.Build()
	return meta
}

func columnIndexOf(t *testing.T, schema *Schema, path ...string) int {
	t.Helper()
	for i, column := range schema.Columns() {
		if slices.Equal(column, path) {
			return i
		}
	}
	t.Fatalf("column %q not in schema %v", path, schema.Columns())
	return -1
}

func rowColumnBytes(t *testing.T, row Row, index int) [][]byte {
	t.Helper()
	var got [][]byte
	var found bool
	row.Range(func(columnIndex int, columnValues []Value) bool {
		if columnIndex != index {
			return true
		}
		found = true
		for _, value := range columnValues {
			if value.IsNull() {
				got = append(got, nil)
				continue
			}
			got = append(got, append([]byte(nil), value.ByteArray()...))
		}
		return false
	})
	if !found {
		t.Fatalf("row has no values for column %d: %+v", index, row)
	}
	return got
}

func writeRows[T any](t *testing.T, schema *Schema, rows []T) []byte {
	t.Helper()
	buf := new(bytes.Buffer)
	w := NewGenericWriter[T](buf, schema)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readLeafBytes(t *testing.T, data []byte, path ...string) [][]byte {
	t.Helper()
	f := openTestFile(t, data)
	col := f.Root()
	for _, name := range path {
		next := col.Column(name)
		if next == nil {
			t.Fatalf("missing column %q under %v", name, col.Path())
		}
		col = next
	}
	pages := col.Pages()
	defer pages.Close()
	var out [][]byte
	for {
		page, err := pages.ReadPage()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]Value, 32)
		values := page.Values()
		for {
			n, err := values.ReadValues(buf)
			for _, value := range buf[:n] {
				value = value.Clone()
				if value.IsNull() {
					out = append(out, nil)
					continue
				}
				out = append(out, append([]byte(nil), value.ByteArray()...))
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				Release(page)
				t.Fatal(err)
			}
		}
		Release(page)
	}
	return out
}

func assertMetadataEqual(t *testing.T, got, want []byte, label string) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Fatalf("%s metadata = %x, want null", label, got)
		}
		return
	}
	if got == nil {
		t.Fatalf("%s metadata is null, want %x", label, want)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s metadata:\n got %x\nwant %x", label, got, want)
	}
}

// TestShreddedVariantMetadataBytesMatchBuild checks the writer paths that
// encode a MetadataBuilder and keep only the bytes. Zero rows write nothing.
// One row and many rows cover an empty dictionary, a single name, many names,
// sorted and unsorted order, the empty string, and a repeated name. An absent
// optional group stays null instead of emitting an empty dictionary.
func TestShreddedVariantMetadataBytesMatchBuild(t *testing.T) {
	schema := shreddedMetadataSchema(t)
	metaCol := columnIndexOf(t, schema, "v", "metadata")
	cases := variantMetadataCases()

	check := func(t *testing.T, rows []variantMetadataRow) {
		t.Helper()
		wants := make([][]byte, len(rows))
		for i, row := range rows {
			wants[i] = metadataBuiltFromValue(t, row.V)
			deconstructed := schema.Deconstruct(nil, row)
			got := rowColumnBytes(t, deconstructed, metaCol)
			if len(got) != 1 {
				t.Fatalf("row %d deconstruct produced %d metadata values, want 1", i, len(got))
			}
			assertMetadataEqual(t, got[0], wants[i], fmt.Sprintf("row %d deconstruct", i))
		}

		fileBytes := readLeafBytes(t, writeRows(t, schema, rows), "v", "metadata")
		if len(fileBytes) != len(wants) {
			t.Fatalf("writer produced %d metadata values, want %d", len(fileBytes), len(wants))
		}
		for i := range wants {
			assertMetadataEqual(t, fileBytes[i], wants[i], fmt.Sprintf("row %d writer", i))
		}
	}

	t.Run("zero", func(t *testing.T) {
		data := writeRows(t, schema, []variantMetadataRow{})
		f := openTestFile(t, data)
		if f.NumRows() != 0 {
			t.Fatalf("zero-row file has %d rows", f.NumRows())
		}
		if got := readLeafBytes(t, data, "v", "metadata"); len(got) != 0 {
			t.Fatalf("zero-row file metadata values = %d, want 0", len(got))
		}
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			check(t, []variantMetadataRow{{V: tc.value}})
		})
	}

	t.Run("many", func(t *testing.T) {
		rows := make([]variantMetadataRow, len(cases))
		for i, tc := range cases {
			rows[i].V = tc.value
		}
		check(t, rows)
	})

	t.Run("optional", func(t *testing.T) {
		optionalSchema := optionalShreddedMetadataSchema(t)
		optionalCol := columnIndexOf(t, optionalSchema, "v", "metadata")
		present := optionalVariantRow{V: &optionalVariantValue{A: 7}}
		absent := optionalVariantRow{}
		wantPresent := metadataBuiltFromValue(t, optionalVariantValue{A: 7})

		for _, row := range []optionalVariantRow{absent, present} {
			deconstructed := optionalSchema.Deconstruct(nil, row)
			got := rowColumnBytes(t, deconstructed, optionalCol)
			if len(got) != 1 {
				t.Fatalf("optional deconstruct produced %d metadata values, want 1", len(got))
			}
			if row.V == nil {
				assertMetadataEqual(t, got[0], nil, "absent deconstruct")
			} else {
				assertMetadataEqual(t, got[0], wantPresent, "present deconstruct")
			}
		}

		fileBytes := readLeafBytes(t, writeRows(t, optionalSchema, []optionalVariantRow{absent, present}), "v", "metadata")
		if len(fileBytes) != 2 {
			t.Fatalf("optional writer produced %d metadata values, want 2", len(fileBytes))
		}
		assertMetadataEqual(t, fileBytes[0], nil, "absent writer")
		assertMetadataEqual(t, fileBytes[1], wantPresent, "present writer")
	})
}

// TestShreddedVariantReencodedMetadataMatchesBuild checks the paths that
// rebuild a dictionary and keep only the bytes: reconstructing a shredded
// row into a raw variant struct, and converting shredded rows to an
// unshredded variant. The bytes must be what Build would encode for the
// dictionary they contain, and the value must still decode to the original.
func TestShreddedVariantReencodedMetadataMatchesBuild(t *testing.T) {
	schema := shreddedMetadataSchema(t)
	cases := variantMetadataCases()
	rows := make([]variantMetadataRow, len(cases))
	for i, tc := range cases {
		rows[i].V = tc.value
	}

	t.Run("zero_convert", func(t *testing.T) {
		conv := mustVariantConversion(t, schema)
		var nilRows []Row
		n, err := conv.Convert(nilRows)
		if err != nil || n != 0 || nilRows != nil {
			t.Fatalf("Convert(nil) = (%d, %v), rows %#v", n, err, nilRows)
		}
		empty := []Row{}
		n, err = conv.Convert(empty)
		if err != nil || n != 0 || len(empty) != 0 {
			t.Fatalf("Convert(empty) = (%d, %v), len %d", n, err, len(empty))
		}
	})

	t.Run("reconstruct", func(t *testing.T) {
		data := writeRows(t, schema, rows)
		gotRows := readAllRows(t, data)
		if len(gotRows) != len(rows) {
			t.Fatalf("read %d rows, wrote %d", len(gotRows), len(rows))
		}
		for i, source := range gotRows {
			var dst rawVariantMetadataRow
			if err := schema.Reconstruct(&dst, source); err != nil {
				t.Fatalf("row %d reconstruct: %v", i, err)
			}
			assertReencodedMetadata(t, i, cases[i].value, dst.V.Metadata, dst.V.Value)
		}
	})

	t.Run("one_convert", func(t *testing.T) {
		assertConvertedMetadata(t, schema, rows[:1], cases[:1])
	})

	t.Run("many_convert", func(t *testing.T) {
		assertConvertedMetadata(t, schema, rows, cases)
	})

	t.Run("optional_absent_reconstruct", func(t *testing.T) {
		optionalSchema := optionalShreddedMetadataSchema(t)
		data := writeRows(t, optionalSchema, []optionalVariantRow{{}, {V: &optionalVariantValue{A: 4}}})
		gotRows := readAllRows(t, data)
		if len(gotRows) != 2 {
			t.Fatalf("read %d optional rows, want 2", len(gotRows))
		}
		var absent rawVariantMetadataRow
		if err := optionalSchema.Reconstruct(&absent, gotRows[0]); err != nil {
			t.Fatal(err)
		}
		if absent.V.Metadata != nil || absent.V.Value != nil {
			t.Fatalf("absent reconstruct = metadata %x value %x, want nulls", absent.V.Metadata, absent.V.Value)
		}
		var present rawVariantMetadataRow
		if err := optionalSchema.Reconstruct(&present, gotRows[1]); err != nil {
			t.Fatal(err)
		}
		assertReencodedMetadata(t, 1, optionalVariantValue{A: 4}, present.V.Metadata, present.V.Value)
	})
}

func mustVariantConversion(t *testing.T, source *Schema) Conversion {
	t.Helper()
	target := NewSchema("row", Group{"v": Variant()})
	conv, err := Convert(target, source)
	if err != nil {
		t.Fatal(err)
	}
	return conv
}

func assertConvertedMetadata(t *testing.T, schema *Schema, inputs []variantMetadataRow, cases []variantMetadataCase) {
	t.Helper()
	conv := mustVariantConversion(t, schema)
	metaCol := columnIndexOf(t, conv.Schema(), "v", "metadata")
	valueCol := columnIndexOf(t, conv.Schema(), "v", "value")
	source := make([]Row, len(inputs))
	for i, input := range inputs {
		source[i] = schema.Deconstruct(nil, input)
	}
	n, err := conv.Convert(source)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(inputs) || len(source) != len(inputs) {
		t.Fatalf("Convert wrote %d rows, len %d, want %d", n, len(source), len(inputs))
	}
	for i, row := range source {
		meta := rowColumnBytes(t, row, metaCol)
		val := rowColumnBytes(t, row, valueCol)
		if len(meta) != 1 || len(val) != 1 {
			t.Fatalf("row %d convert produced metadata %d value %d, want 1 each", i, len(meta), len(val))
		}
		assertReencodedMetadata(t, i, cases[i].value, meta[0], val[0])
	}
}

func assertReencodedMetadata(t *testing.T, row int, original any, metadata, value []byte) {
	t.Helper()
	if metadata == nil {
		t.Fatalf("row %d re-encoded metadata is null", row)
	}
	decodedMeta, err := variant.DecodeMetadata(metadata)
	if err != nil {
		t.Fatalf("row %d DecodeMetadata: %v", row, err)
	}
	var b variant.MetadataBuilder
	for _, key := range decodedMeta.Strings {
		b.Add(key)
	}
	_, want := b.Build()
	if !bytes.Equal(metadata, want) {
		t.Fatalf("row %d re-encoded metadata is not Build's encoding:\n got %x\nwant %x", row, metadata, want)
	}
	decoded, err := variant.Decode(decodedMeta, value)
	if err != nil {
		t.Fatalf("row %d Decode: %v", row, err)
	}
	wantValue, err := variant.ValueOf(original)
	if err != nil {
		t.Fatal(err)
	}
	if !decoded.Equal(wantValue) {
		t.Fatalf("row %d value = %#v, want %#v", row, decoded.GoValue(), wantValue.GoValue())
	}
}

func BenchmarkDeconstructShreddedVariant(b *testing.B) {
	schema := benchmarkShreddedMetadataSchema(b)
	row := variantMetadataRow{V: wideVariantObject()}
	b.ReportAllocs()
	for b.Loop() {
		_ = schema.Deconstruct(nil, row)
	}
}

func BenchmarkWriteShreddedVariantWide(b *testing.B) {
	schema := benchmarkShreddedMetadataSchema(b)
	obj := wideVariantObject()
	rows := make([]variantMetadataRow, 128)
	for i := range rows {
		rows[i].V = obj
	}
	buf := new(bytes.Buffer)
	w := NewGenericWriter[variantMetadataRow](buf, schema)
	b.ReportAllocs()
	for b.Loop() {
		buf.Reset()
		w.Reset(buf)
		if _, err := w.Write(rows); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkShreddedMetadataSchema(b *testing.B) *Schema {
	b.Helper()
	shredded, err := ShreddedVariant(Group{
		"f00": Int(64),
	})
	if err != nil {
		b.Fatal(err)
	}
	return NewSchema("row", Group{"v": shredded})
}

func wideVariantObject() map[string]any {
	obj := make(map[string]any, 32)
	for i := range 32 {
		obj[fmt.Sprintf("field_%02d", i)] = int64(i)
	}
	return obj
}
