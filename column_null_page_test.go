package parquet_test

import (
	"bytes"
	"io"
	"reflect"
	"strconv"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// TestNullColumnDataPageRoundTrip reads files this package writes for a
// required NULL column. Data page v2 stores num_nulls equal to num_values
// and the column has no definition levels, so the reader must keep those
// values. Optional NULL, repeated NULL, and a required NULL nested in an
// optional group still round-trip on both page versions.
func TestNullColumnDataPageRoundTrip(t *testing.T) {
	cases := []struct {
		name   string
		schema *parquet.Schema
		nullAt int
		rows   func(n int) []map[string]any
	}{
		{
			name: "required-first",
			schema: parquet.NewSchema("record", parquet.Group{
				"n": parquet.Leaf(parquet.NullType),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"n": nil, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "required-in-required-group",
			schema: parquet.NewSchema("record", parquet.Group{
				"g": parquet.Group{
					"n": parquet.Leaf(parquet.NullType),
					"v": parquet.Int(64),
				},
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{
						"g": map[string]any{"n": nil, "v": int64(i + 1)},
					}
				}
				return rows
			},
		},
		{
			name: "required-only",
			schema: parquet.NewSchema("record", parquet.Group{
				"n": parquet.Leaf(parquet.NullType),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"n": nil}
				}
				return rows
			},
		},
		{
			name: "optional",
			schema: parquet.NewSchema("record", parquet.Group{
				"o": parquet.Optional(parquet.Leaf(parquet.NullType)),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"o": nil, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "repeated-empty",
			schema: parquet.NewSchema("record", parquet.Group{
				"r": parquet.Repeated(parquet.Leaf(parquet.NullType)),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"r": []any{}, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "repeated-values",
			schema: parquet.NewSchema("record", parquet.Group{
				"r": parquet.Repeated(parquet.Leaf(parquet.NullType)),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"r": []any{nil, nil, nil}, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "repeated-mixed",
			schema: parquet.NewSchema("record", parquet.Group{
				"r": parquet.Repeated(parquet.Leaf(parquet.NullType)),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					var repeated []any
					switch i % 3 {
					case 0:
						repeated = []any{}
					case 1:
						repeated = []any{nil}
					default:
						repeated = []any{nil, nil}
					}
					rows[i] = map[string]any{"r": repeated, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "required-in-optional-group-present",
			schema: parquet.NewSchema("record", parquet.Group{
				"g": parquet.Optional(parquet.Group{
					"n": parquet.Leaf(parquet.NullType),
				}),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{
						"g": map[string]any{"n": nil},
						"v": int64(i + 1),
					}
				}
				return rows
			},
		},
		{
			name: "required-in-optional-group-absent",
			schema: parquet.NewSchema("record", parquet.Group{
				"g": parquet.Optional(parquet.Group{
					"n": parquet.Leaf(parquet.NullType),
				}),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"g": nil, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "required-in-optional-group-mixed",
			schema: parquet.NewSchema("record", parquet.Group{
				"g": parquet.Optional(parquet.Group{
					"n": parquet.Leaf(parquet.NullType),
				}),
				"v": parquet.Int(64),
			}),
			nullAt: 0,
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					row := map[string]any{"v": int64(i + 1)}
					if i%2 == 0 {
						row["g"] = map[string]any{"n": nil}
					} else {
						row["g"] = nil
					}
					rows[i] = row
				}
				return rows
			},
		},
	}

	for _, tc := range cases {
		for _, version := range []int{1, 2} {
			for _, n := range []int{0, 1, 17} {
				t.Run(tc.name+"/v"+strconv.Itoa(version)+"/rows="+strconv.Itoa(n), func(t *testing.T) {
					rows := tc.rows(n)
					oracle := parquet.NewGenericBuffer[map[string]any](tc.schema)
					if n > 0 {
						if _, err := oracle.Write(rows); err != nil {
							t.Fatal(err)
						}
					}
					wantRows := readRowGroupRows(t, oracle)
					wantRowsInColumn := oracle.ColumnBuffers()[tc.nullAt].Len()
					wantValues := countColumnValues(wantRows, tc.nullAt)

					data := writeNullPageFile(t, tc.schema, version, rows)
					file := openNullPageFile(t, data)
					if file.NumRows() != int64(n) {
						t.Fatalf("file NumRows = %d, want %d", file.NumRows(), n)
					}

					if n == 0 {
						if groups := file.RowGroups(); len(groups) != 0 {
							t.Fatalf("row groups = %d, want 0", len(groups))
						}
						assertNullPageMaps(t, data, tc.schema, nil)
						assertEmptyNullCopy(t, tc.schema, version, data)
						return
					}

					groups := file.RowGroups()
					if len(groups) != 1 {
						t.Fatalf("row groups = %d, want 1", len(groups))
					}
					rg := groups[0]
					if rg.NumRows() != int64(n) {
						t.Fatalf("row group NumRows = %d, want %d", rg.NumRows(), n)
					}
					if got := readRowGroupRows(t, rg); !rowsEqual(got, wantRows) {
						t.Fatalf("Rows() mismatch\ngot  %v\nwant %v", got, wantRows)
					}
					if got := sumPageValues(t, rg.ColumnChunks()[tc.nullAt]); got != int64(wantValues) {
						t.Fatalf("decoded null values = %d, want %d", got, wantValues)
					}
					assertNullPageMaps(t, data, tc.schema, rows)

					copied := copyNullRowsToBuffer(t, tc.schema, rg)
					if copied.ColumnBuffers()[tc.nullAt].Len() != wantRowsInColumn {
						t.Fatalf("CopyRows null Len = %d, want %d", copied.ColumnBuffers()[tc.nullAt].Len(), wantRowsInColumn)
					}
					if got := readRowGroupRows(t, copied); !rowsEqual(got, wantRows) {
						t.Fatal("CopyRows rows mismatch")
					}
					copiedFile := writeBufferFile(t, tc.schema, version, copied, false)
					assertFileMatches(t, copiedFile, tc.schema, tc.nullAt, n, wantValues, rows, wantRows)

					written := parquet.NewGenericBuffer[map[string]any](tc.schema)
					if _, err := written.WriteRowGroup(rg); err != nil {
						t.Fatal(err)
					}
					if written.ColumnBuffers()[tc.nullAt].Len() != wantRowsInColumn {
						t.Fatalf("WriteRowGroup null Len = %d, want %d", written.ColumnBuffers()[tc.nullAt].Len(), wantRowsInColumn)
					}
					if got := readRowGroupRows(t, written); !rowsEqual(got, wantRows) {
						t.Fatal("WriteRowGroup rows mismatch")
					}
					writtenFile := writeBufferFile(t, tc.schema, version, written, true)
					assertFileMatches(t, writtenFile, tc.schema, tc.nullAt, n, wantValues, rows, wantRows)

					// An empty source does not change a buffer that already
					// holds the file's rows.
					beforeRows := written.NumRows()
					beforeNulls := written.ColumnBuffers()[tc.nullAt].Len()
					empty := parquet.NewGenericBuffer[map[string]any](tc.schema)
					if added, err := written.WriteRowGroup(empty); err != nil || added != 0 {
						t.Fatalf("WriteRowGroup(empty) = %d, %v", added, err)
					}
					emptyRows := empty.Rows()
					if _, err := parquet.CopyRows(written, emptyRows); err != nil {
						emptyRows.Close()
						t.Fatal(err)
					}
					emptyRows.Close()
					if written.NumRows() != beforeRows || written.ColumnBuffers()[tc.nullAt].Len() != beforeNulls {
						t.Fatalf("empty source changed buffer to rows=%d nulls=%d", written.NumRows(), written.ColumnBuffers()[tc.nullAt].Len())
					}

					// A non-empty destination keeps its own row and then the file.
					seed := parquet.NewGenericBuffer[map[string]any](tc.schema)
					if _, err := seed.Write(tc.rows(1)); err != nil {
						t.Fatal(err)
					}
					seedNulls := seed.ColumnBuffers()[tc.nullAt].Len()
					if _, err := seed.WriteRowGroup(rg); err != nil {
						t.Fatal(err)
					}
					if seed.NumRows() != int64(1+n) {
						t.Fatalf("appended NumRows = %d, want %d", seed.NumRows(), 1+n)
					}
					if got := seed.ColumnBuffers()[tc.nullAt].Len(); got != seedNulls+wantRowsInColumn {
						t.Fatalf("appended null Len = %d, want %d", got, seedNulls+wantRowsInColumn)
					}
				})
			}
		}
	}
}

func writeNullPageFile(t *testing.T, schema *parquet.Schema, version int, rows []map[string]any) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[map[string]any](&buf, schema, parquet.DataPageVersion(version))
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func openNullPageFile(t *testing.T, data []byte) *parquet.File {
	t.Helper()
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return file
}

func assertNullPageMaps(t *testing.T, data []byte, schema *parquet.Schema, want []map[string]any) {
	t.Helper()
	reader := parquet.NewGenericReader[map[string]any](bytes.NewReader(data), schema)
	defer reader.Close()
	var got []map[string]any
	buf := make([]map[string]any, 4)
	for {
		n, err := reader.Read(buf)
		got = append(got, buf[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("GenericReader stalled")
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GenericReader mismatch\ngot  %#v\nwant %#v", got, want)
	}
}

func assertEmptyNullCopy(t *testing.T, schema *parquet.Schema, version int, data []byte) {
	t.Helper()
	dst := parquet.NewGenericBuffer[map[string]any](schema)
	reader := parquet.NewGenericReader[map[string]any](bytes.NewReader(data), schema)
	defer reader.Close()
	copied, err := parquet.CopyRows(dst, reader)
	if err != nil {
		t.Fatal(err)
	}
	if copied != 0 || dst.NumRows() != 0 || dst.ColumnBuffers()[0].Len() != 0 {
		t.Fatalf("CopyRows(empty file) = %d rows, buffer rows %d, null Len %d", copied, dst.NumRows(), dst.ColumnBuffers()[0].Len())
	}

	seed := parquet.NewGenericBuffer[map[string]any](schema)
	if _, err := seed.Write(oneRow(schema)); err != nil {
		t.Fatal(err)
	}
	beforeRows, beforeNulls := seed.NumRows(), seed.ColumnBuffers()[0].Len()
	if added, err := seed.WriteRowGroup(dst); err != nil || added != 0 {
		t.Fatalf("WriteRowGroup(empty) = %d, %v", added, err)
	}
	again := parquet.NewGenericReader[map[string]any](bytes.NewReader(data), schema)
	defer again.Close()
	if _, err := parquet.CopyRows(seed, again); err != nil {
		t.Fatal(err)
	}
	if seed.NumRows() != beforeRows || seed.ColumnBuffers()[0].Len() != beforeNulls {
		t.Fatalf("empty file changed seed to rows=%d nulls=%d", seed.NumRows(), seed.ColumnBuffers()[0].Len())
	}

	rewritten := writeBufferFile(t, schema, version, dst, true)
	file := openNullPageFile(t, rewritten)
	if file.NumRows() != 0 || len(file.RowGroups()) != 0 {
		t.Fatalf("rewritten empty file rows=%d groups=%d", file.NumRows(), len(file.RowGroups()))
	}
}

func oneRow(schema *parquet.Schema) []map[string]any {
	// A single present row used only to show that copying nothing leaves an
	// existing row in place. The shape follows the schema's top-level fields.
	row := map[string]any{}
	for _, field := range schema.Fields() {
		row[field.Name()] = nullPageFieldValue(field)
	}
	return []map[string]any{row}
}

func nullPageFieldValue(field parquet.Field) any {
	switch {
	case field.Leaf() && field.Optional():
		return nil
	case field.Leaf() && field.Repeated():
		return []any{}
	case field.Leaf():
		if field.Type() == parquet.NullType {
			return nil
		}
		return int64(1)
	case field.Optional():
		return nil
	case field.Repeated():
		return []any{}
	default:
		nested := map[string]any{}
		for _, child := range field.Fields() {
			nested[child.Name()] = nullPageFieldValue(child)
		}
		return nested
	}
}

func copyNullRowsToBuffer(t *testing.T, schema *parquet.Schema, rg parquet.RowGroup) *parquet.GenericBuffer[map[string]any] {
	t.Helper()
	dst := parquet.NewGenericBuffer[map[string]any](schema)
	rows := rg.Rows()
	defer rows.Close()
	if _, err := parquet.CopyRows(dst, rows); err != nil {
		t.Fatal(err)
	}
	return dst
}

func writeBufferFile(t *testing.T, schema *parquet.Schema, version int, buf parquet.RowGroup, useRowGroup bool) []byte {
	t.Helper()
	var out bytes.Buffer
	w := parquet.NewGenericWriter[map[string]any](&out, schema, parquet.DataPageVersion(version))
	if useRowGroup {
		if _, err := w.WriteRowGroup(buf); err != nil {
			t.Fatal(err)
		}
	} else {
		rows := buf.Rows()
		defer rows.Close()
		if _, err := parquet.CopyRows(w, rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func assertFileMatches(t *testing.T, data []byte, schema *parquet.Schema, nullAt, n, wantValues int, wantMaps []map[string]any, wantRows []parquet.Row) {
	t.Helper()
	file := openNullPageFile(t, data)
	if file.NumRows() != int64(n) {
		t.Fatalf("rewritten NumRows = %d, want %d", file.NumRows(), n)
	}
	groups := file.RowGroups()
	if len(groups) != 1 {
		t.Fatalf("rewritten row groups = %d, want 1", len(groups))
	}
	rg := groups[0]
	if got := readRowGroupRows(t, rg); !rowsEqual(got, wantRows) {
		t.Fatal("rewritten Rows() mismatch")
	}
	if got := sumPageValues(t, rg.ColumnChunks()[nullAt]); got != int64(wantValues) {
		t.Fatalf("rewritten null values = %d, want %d", got, wantValues)
	}
	assertNullPageMaps(t, data, schema, wantMaps)
}

func sumPageValues(t *testing.T, chunk parquet.ColumnChunk) int64 {
	t.Helper()
	pages := chunk.Pages()
	defer pages.Close()
	var n int64
	for {
		page, err := pages.ReadPage()
		if err == io.EOF {
			return n
		}
		if err != nil {
			t.Fatal(err)
		}
		n += page.NumValues()
		parquet.Release(page)
	}
}

func TestNullColumnDictionaryDataPage(t *testing.T) {
	dict := &parquet.RLEDictionary
	cases := []struct {
		name   string
		schema *parquet.Schema
		rows   func(n int) []map[string]any
	}{
		{
			name: "required",
			schema: parquet.NewSchema("record", parquet.Group{
				"n": parquet.Encoded(parquet.Leaf(parquet.NullType), dict),
				"v": parquet.Int(64),
			}),
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"n": nil, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "required-only",
			schema: parquet.NewSchema("record", parquet.Group{
				"n": parquet.Encoded(parquet.Leaf(parquet.NullType), dict),
			}),
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"n": nil}
				}
				return rows
			},
		},
		{
			name: "optional",
			schema: parquet.NewSchema("record", parquet.Group{
				"o": parquet.Optional(parquet.Encoded(parquet.Leaf(parquet.NullType), dict)),
				"v": parquet.Int(64),
			}),
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					rows[i] = map[string]any{"o": nil, "v": int64(i + 1)}
				}
				return rows
			},
		},
		{
			name: "repeated",
			schema: parquet.NewSchema("record", parquet.Group{
				"r": parquet.Repeated(parquet.Encoded(parquet.Leaf(parquet.NullType), dict)),
				"v": parquet.Int(64),
			}),
			rows: func(n int) []map[string]any {
				rows := make([]map[string]any, n)
				for i := range rows {
					values := []any{}
					if i%2 == 1 {
						values = []any{nil, nil}
					}
					rows[i] = map[string]any{"r": values, "v": int64(i + 1)}
				}
				return rows
			},
		},
	}

	for _, tc := range cases {
		for _, version := range []int{1, 2} {
			for _, n := range []int{0, 1, 8} {
				t.Run(tc.name+"/v"+strconv.Itoa(version)+"/rows="+strconv.Itoa(n), func(t *testing.T) {
					rows := tc.rows(n)
					data := writeNullPageFile(t, tc.schema, version, rows)
					file := openNullPageFile(t, data)
					if file.NumRows() != int64(n) {
						t.Fatalf("NumRows = %d, want %d", file.NumRows(), n)
					}
					var want []map[string]any
					if n > 0 {
						want = rows
					}
					assertNullPageMaps(t, data, tc.schema, want)
					if n == 0 {
						return
					}
					enc := file.Root().Columns()[0].Encoding()
					if enc == nil || enc.Encoding() != parquet.RLEDictionary.Encoding() {
						t.Fatalf("column encoding = %v, want RLE_DICTIONARY", enc)
					}
					oracle := parquet.NewGenericBuffer[map[string]any](tc.schema)
					if _, err := oracle.Write(rows); err != nil {
						t.Fatal(err)
					}
					wantValues := countColumnValues(readRowGroupRows(t, oracle), 0)
					if got := sumPageValues(t, file.RowGroups()[0].ColumnChunks()[0]); got != int64(wantValues) {
						t.Fatalf("decoded values = %d, want %d", got, wantValues)
					}
				})
			}
		}
	}
}

func countColumnValues(rows []parquet.Row, column int) int {
	n := 0
	for _, row := range rows {
		for _, value := range row {
			if value.Column() == column {
				n++
			}
		}
	}
	return n
}

func rowsEqual(got, want []parquet.Row) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			return false
		}
	}
	return true
}
