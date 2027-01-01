package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sort"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"

	geom "github.com/twpayne/go-geom"
	"github.com/twpayne/go-geom/encoding/wkb"
)

type copyTestRow struct {
	ID   int64   `parquet:"id"`
	Name string  `parquet:"name,dict"`
	Val  float64 `parquet:"val"`
}

func makeCopyTestRows(n int) []copyTestRow {
	rows := make([]copyTestRow, n)
	for i := range rows {
		rows[i] = copyTestRow{
			ID:   int64(i),
			Name: fmt.Sprintf("name-%d", i%10),
			Val:  float64(i) * 1.5,
		}
	}
	return rows
}

func writeCopyTestFile(t testing.TB, rows []copyTestRow, opts ...WriterOption) *File {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[copyTestRow](&buf, opts...)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("writing source rows: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing source writer: %v", err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("opening source file: %v", err)
	}
	return f
}

func readCopyTestRows(t *testing.T, b []byte, n int) []copyTestRow {
	t.Helper()
	r := NewGenericReader[copyTestRow](bytes.NewReader(b))
	defer r.Close()
	got := make([]copyTestRow, n)
	read := 0
	for read < n {
		m, err := r.Read(got[read:])
		read += m
		if err != nil {
			break
		}
	}
	return got[:read]
}

// TestWriteRowGroupCopyFastPath verifies that rewriting a file's row groups with
// a matching writer configuration takes the verbatim-copy fast path and produces
// a file with identical data.
func TestWriteRowGroupCopyFastPath(t *testing.T) {
	rows := makeCopyTestRows(1000)
	src := writeCopyTestFile(t, rows)

	before := copyPathCounter.Load()

	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst)
	for _, rg := range src.RowGroups() {
		if _, err := w.WriteRowGroup(rg); err != nil {
			t.Fatalf("WriteRowGroup: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing dst writer: %v", err)
	}

	if copied := copyPathCounter.Load() - before; copied == 0 {
		t.Fatal("expected the copy fast path to fire, but no columns were copied")
	}

	got := readCopyTestRows(t, dst.Bytes(), len(rows))
	if !reflect.DeepEqual(got, rows) {
		t.Fatalf("round-tripped rows differ from source: got %d rows", len(got))
	}
}

func TestWriteNullColumnPhysicalType(t *testing.T) {
	schema := NewSchema("record", Group{
		"id":      Int(64),
		"missing": Optional(Leaf(NullType)),
		"name":    String(),
	})
	rows := []map[string]any{
		{"id": int64(1), "missing": nil, "name": "one"},
		{"id": int64(2), "missing": nil, "name": "two"},
	}
	for _, mode := range []string{"Writer", "GenericWriter", "WriteRowGroup"} {
		t.Run(mode, func(t *testing.T) {
			var output bytes.Buffer
			switch mode {
			case "Writer":
				w := NewWriter(&output, schema)
				for _, row := range rows {
					if err := w.Write(row); err != nil {
						t.Fatal(err)
					}
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			case "GenericWriter", "WriteRowGroup":
				w := NewGenericWriter[map[string]any](&output, schema)
				if _, err := w.Write(rows); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				if mode == "WriteRowGroup" {
					src := openTestFile(t, output.Bytes())
					var copied bytes.Buffer
					w := NewWriter(&copied, schema)
					before := copyPathCounter.Load()
					if _, err := w.WriteRowGroup(src.RowGroups()[0]); err != nil {
						t.Fatal(err)
					}
					if got := copyPathCounter.Load() - before; got != int64(len(schema.Columns())) {
						t.Errorf("copied %d columns, want %d", got, len(schema.Columns()))
					}
					if err := w.Close(); err != nil {
						t.Fatal(err)
					}
					output = copied
				}
			}
			file := openTestFile(t, output.Bytes())
			for i, column := range file.Metadata().RowGroups[0].Columns {
				want := file.Metadata().Schema[i+1].Type.V
				if got := column.MetaData.Type; got != want {
					t.Errorf("column %v physical type = %v, schema type = %v", column.MetaData.PathInSchema, got, want)
				}
				if column.MetaData.PathInSchema[0] == "missing" && want != format.Int32 {
					t.Errorf("NULL schema physical type = %v, want INT32", want)
				}
			}
			got, err := Read[any](bytes.NewReader(output.Bytes()), int64(output.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, []any{rows[0], rows[1]}) {
				t.Errorf("rows = %#v, want %#v", got, rows)
			}
		})
	}
}

// legacyNullPhysicalType is the column chunk physical type older parquet-go
// wrote for NULL columns. nullType.Kind is -1. The schema element stayed INT32.
const legacyNullPhysicalType format.Type = -1

// TestCopyLegacyNullColumnPhysicalType reads a file whose NULL column chunk
// still has that legacy type. Merging or copying it into a new file must not
// take the verbatim path, and the new footer must say INT32. Rows round-trip.
//
// The verbatim path copies a row group only when every column matches, so a
// mismatch on the NULL column keeps the whole row group off that path. The
// remarshaled INT32 case is the control: rewriting the footer without changing
// the type still copies.
func TestCopyLegacyNullColumnPhysicalType(t *testing.T) {
	schema := NewSchema("record", Group{
		"id":      Int(64),
		"missing": Optional(Leaf(NullType)),
		"name":    String(),
	})
	first := []map[string]any{
		{"id": int64(1), "missing": nil, "name": "one"},
		{"id": int64(2), "missing": nil, "name": "two"},
	}
	second := []map[string]any{
		{"id": int64(3), "missing": nil, "name": "three"},
	}
	written := writeNullColumnRows(t, schema, first)
	remarshaled := rewriteColumnChunkType(t, written, "missing", format.Int32)
	legacyBytes := rewriteColumnChunkType(t, written, "missing", legacyNullPhysicalType)

	legacy := openTestFile(t, legacyBytes)
	assertNullChunkType(t, legacy, "missing", legacyNullPhysicalType, format.Int32)
	if got, err := Read[any](bytes.NewReader(legacyBytes), int64(len(legacyBytes))); err != nil || !reflect.DeepEqual(got, []any{first[0], first[1]}) {
		t.Fatalf("legacy file rows = %#v, %v", got, err)
	}

	t.Run("remarshaled INT32", func(t *testing.T) {
		src := openTestFile(t, remarshaled)
		out := writeRowGroupCopy(t, schema, src.RowGroups()[0], int64(len(schema.Columns())))
		assertRewrittenNullColumn(t, out, []any{first[0], first[1]})
	})

	t.Run("WriteRowGroup", func(t *testing.T) {
		out := writeRowGroupCopy(t, schema, legacy.RowGroups()[0], 0)
		assertRewrittenNullColumn(t, out, []any{first[0], first[1]})
	})

	t.Run("MergeRowGroups", func(t *testing.T) {
		other := openTestFile(t, rewriteColumnChunkType(t, writeNullColumnRows(t, schema, second), "missing", legacyNullPhysicalType))
		merged, err := MergeRowGroups([]RowGroup{legacy.RowGroups()[0], other.RowGroups()[0]})
		if err != nil {
			t.Fatal(err)
		}
		out := writeRowGroupCopy(t, schema, merged, 0)
		assertRewrittenNullColumn(t, out, []any{first[0], first[1], second[0]})
	})
}

func writeNullColumnRows(t *testing.T, schema *Schema, rows []map[string]any) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, schema)
	for _, row := range rows {
		if err := w.Write(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// rewriteColumnChunkType returns a copy of a parquet file whose named column
// chunk has physical type typ. The schema element is left as the writer
// emitted it.
func rewriteColumnChunkType(t *testing.T, data []byte, column string, typ format.Type) []byte {
	t.Helper()
	footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	footerStart := len(data) - 8 - footerSize
	var proto thrift.CompactProtocol
	var meta format.FileMetaData
	if err := thrift.Unmarshal(&proto, data[footerStart:footerStart+footerSize], &meta); err != nil {
		t.Fatalf("unmarshal footer: %v", err)
	}
	found := false
	for i := range meta.RowGroups {
		for j := range meta.RowGroups[i].Columns {
			col := &meta.RowGroups[i].Columns[j].MetaData
			if len(col.PathInSchema) == 1 && col.PathInSchema[0] == column {
				col.Type = typ
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("column %q not found in footer", column)
	}
	footer, err := thrift.Marshal(&proto, &meta)
	if err != nil {
		t.Fatal(err)
	}
	out := slices.Clone(data[:footerStart])
	out = append(out, footer...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))
	out = append(out, "PAR1"...)
	return out
}

func writeRowGroupCopy(t *testing.T, schema *Schema, rowGroup RowGroup, wantCopied int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, schema)
	before := copyPathCounter.Load()
	if _, err := w.WriteRowGroup(rowGroup); err != nil {
		t.Fatal(err)
	}
	if got := copyPathCounter.Load() - before; got != wantCopied {
		t.Errorf("copied %d columns, want %d", got, wantCopied)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func assertNullChunkType(t *testing.T, file *File, column string, chunkType, schemaType format.Type) {
	t.Helper()
	var saw bool
	for i, col := range file.Metadata().RowGroups[0].Columns {
		if len(col.MetaData.PathInSchema) != 1 || col.MetaData.PathInSchema[0] != column {
			continue
		}
		saw = true
		if got := col.MetaData.Type; got != chunkType {
			t.Errorf("column chunk %s physical type = %v, want %v", column, got, chunkType)
		}
		if got := file.Metadata().Schema[i+1].Type.V; got != schemaType {
			t.Errorf("schema %s physical type = %v, want %v", column, got, schemaType)
		}
	}
	if !saw {
		t.Fatalf("column %q not found", column)
	}
}

func assertRewrittenNullColumn(t *testing.T, data []byte, rows []any) {
	t.Helper()
	file := openTestFile(t, data)
	for _, group := range file.Metadata().RowGroups {
		for i, column := range group.Columns {
			want := file.Metadata().Schema[i+1].Type.V
			got := column.MetaData.Type
			if got != want {
				t.Errorf("column %v physical type = %v, schema type = %v", column.MetaData.PathInSchema, got, want)
			}
			if len(column.MetaData.PathInSchema) == 1 && column.MetaData.PathInSchema[0] == "missing" && got != format.Int32 {
				t.Errorf("NULL column physical type = %v, want INT32", got)
			}
		}
	}
	got, err := Read[any](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, rows) {
		t.Errorf("rows = %#v, want %#v", got, rows)
	}
}

func TestWriteRowGroupCopiesGeospatialStatistics(t *testing.T) {
	type row struct {
		Geometry geom.T `parquet:"geometry,geometry(OGC:CRS84)"`
	}
	var input bytes.Buffer
	if err := Write(&input, []row{
		{geom.NewPointFlat(geom.XYZM, []float64{1, 2, 3, 4})},
		{geom.NewLineStringFlat(geom.XYZM, []float64{5, 6, 7, 8, -1, -2, -3, -4})},
	}); err != nil {
		t.Fatal(err)
	}
	src := openTestFile(t, input.Bytes())
	sourceStats := &src.Metadata().RowGroups[0].Columns[0].MetaData.GeospatialStatistics
	want := *sourceStats
	want.GeoSpatialTypes = slices.Clone(want.GeoSpatialTypes)
	if len(want.GeoSpatialTypes) != 2 || !want.BBox.ZMin.Valid || !want.BBox.MMax.Valid {
		t.Fatalf("missing source geometry types or bounds: %+v", want)
	}

	var output bytes.Buffer
	w := NewGenericWriter[row](&output)
	before := copyPathCounter.Load()
	if _, err := w.WriteRowGroup(src.RowGroups()[0]); err != nil {
		t.Fatal(err)
	}
	if copyPathCounter.Load() == before {
		t.Fatal("expected the column chunk to be copied verbatim")
	}
	// The writer owns the staged metadata until it writes the footer on Close.
	sourceStats.GeoSpatialTypes[0] = 0
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	dst := openTestFile(t, output.Bytes())
	got := dst.Metadata().RowGroups[0].Columns[0].MetaData.GeospatialStatistics
	if !reflect.DeepEqual(got, want) {
		t.Errorf("copied geospatial statistics: got %+v, want %+v", got, want)
	}
}

// TestSortingWriterSingleRunCopiesGeospatialStatistics is the case from #627:
// every row fits in the sort buffer, so Close writes that single sorted run
// through loadCopiedChunk. The copied geometry column must keep its bounding
// box and geometry types.
//
// Rows are WKB values on an explicit schema. SortingWriter buffers through
// RowBuffer, and Schema.Deconstruct does not marshal geom.T.
func TestSortingWriterSingleRunCopiesGeospatialStatistics(t *testing.T) {
	schema := NewSchema("t", Group{
		"id":       Int(64),
		"geometry": Geometry("OGC:CRS84"),
	})
	idCol, geomCol := -1, -1
	for i, path := range schema.Columns() {
		switch path[0] {
		case "id":
			idCol = i
		case "geometry":
			geomCol = i
		}
	}
	if idCol < 0 || geomCol < 0 {
		t.Fatalf("schema columns = %v", schema.Columns())
	}

	point, err := wkb.Marshal(geom.NewPointFlat(geom.XYZM, []float64{1, 2, 3, 4}), wkb.NDR)
	if err != nil {
		t.Fatal(err)
	}
	line, err := wkb.Marshal(geom.NewLineStringFlat(geom.XYZM, []float64{5, 6, 7, 8, -1, -2, -3, -4}), wkb.NDR)
	if err != nil {
		t.Fatal(err)
	}
	// Values are addressed by leaf index. Group orders fields by name, so the
	// slice order is the schema order rather than the order the fields were
	// declared. Written out of id order so a missed sort is visible, and with
	// two XYZM geometry types so the copied bounds and type list are non-trivial.
	rowOf := func(id int64, g []byte) Row {
		row := make(Row, len(schema.Columns()))
		row[idCol] = Int64Value(id).Level(0, 0, idCol)
		row[geomCol] = ByteArrayValue(g).Level(0, 0, geomCol)
		return row
	}
	rows := []Row{rowOf(2, point), rowOf(1, line)}

	var plain bytes.Buffer
	pw := NewWriter(&plain, schema)
	if _, err := pw.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	wantFile := openTestFile(t, plain.Bytes())
	want := wantFile.Metadata().RowGroups[0].Columns[geomCol].MetaData.GeospatialStatistics
	want.GeoSpatialTypes = slices.Clone(want.GeoSpatialTypes)
	if len(want.GeoSpatialTypes) != 2 || !want.BBox.ZMin.Valid || !want.BBox.MMax.Valid {
		t.Fatalf("missing source geometry types or bounds: %+v", want)
	}

	var output bytes.Buffer
	// sortRowCount is larger than the input, so Close flushes one sorted run
	// and does not spill a second.
	w := NewSortingWriter[any](&output, 1000, schema, SortingWriterConfig(SortingColumns(Ascending("id"))))
	before := copyPathCounter.Load()
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if copied := copyPathCounter.Load() - before; copied != int64(len(schema.Columns())) {
		t.Fatalf("single sorted run copied %d columns through loadCopiedChunk, want %d", copied, len(schema.Columns()))
	}

	dst := openTestFile(t, output.Bytes())
	if got := len(dst.RowGroups()); got != 1 {
		t.Fatalf("row groups = %d, want 1", got)
	}
	geomMeta := dst.Metadata().RowGroups[0].Columns[geomCol].MetaData
	if path := geomMeta.PathInSchema; len(path) != 1 || path[0] != "geometry" {
		t.Fatalf("geometry column path = %v", path)
	}
	if got := geomMeta.GeospatialStatistics; !reflect.DeepEqual(got, want) {
		t.Errorf("geospatial statistics: got %+v, want %+v", got, want)
	}

	r := dst.RowGroups()[0].Rows()
	defer r.Close()
	read := make([]Row, len(rows))
	n, err := r.ReadRows(read)
	if n != len(rows) {
		t.Fatal(err)
	}
	if read[0][idCol].Int64() != 1 || read[1][idCol].Int64() != 2 {
		t.Fatalf("sorted ids = %d, %d", read[0][idCol].Int64(), read[1][idCol].Int64())
	}
}

// TestWriteRowGroupCopyMultipleRowGroupsAndIndexes rewrites a multi-row-group
// file via the copy path and verifies the output's offset index (via SeekToRow)
// and column index bounds are intact — properties a plain sequential read would
// not exercise.
func TestWriteRowGroupCopyMultipleRowGroupsAndIndexes(t *testing.T) {
	rows := makeCopyTestRows(1000)
	// Force several row groups in the source.
	src := writeCopyTestFile(t, rows, MaxRowsPerRowGroup(250))
	if got := len(src.RowGroups()); got < 2 {
		t.Fatalf("expected multiple source row groups, got %d", got)
	}

	before := copyPathCounter.Load()

	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst, MaxRowsPerRowGroup(250))
	for _, rg := range src.RowGroups() {
		if _, err := w.WriteRowGroup(rg); err != nil {
			t.Fatalf("WriteRowGroup: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing dst writer: %v", err)
	}

	// Every column of every row group should have been copied (3 columns).
	if copied := copyPathCounter.Load() - before; copied != int64(3*len(src.RowGroups())) {
		t.Fatalf("expected %d copied columns, got %d", 3*len(src.RowGroups()), copied)
	}

	out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil {
		t.Fatalf("opening output file: %v", err)
	}
	if got := out.NumRows(); got != int64(len(rows)) {
		t.Fatalf("output row count = %d, want %d", got, len(rows))
	}

	// Exercise the offset index: seek into the middle of each row group's "id"
	// column and confirm the value matches the global row position.
	rowBase := int64(0)
	for _, rg := range out.RowGroups() {
		idChunk := rg.ColumnChunks()[0] // "id"
		oi, err := idChunk.OffsetIndex()
		if err != nil {
			t.Fatalf("output offset index missing: %v", err)
		}
		if oi.NumPages() == 0 {
			t.Fatal("output offset index has no pages")
		}

		pages := idChunk.Pages()
		seekTo := rg.NumRows() / 2
		if err := pages.SeekToRow(seekTo); err != nil {
			pages.Close()
			t.Fatalf("SeekToRow(%d): %v", seekTo, err)
		}
		page, err := pages.ReadPage()
		if err != nil {
			pages.Close()
			t.Fatalf("ReadPage after seek: %v", err)
		}
		vals := make([]Value, 1)
		n, _ := page.Values().ReadValues(vals)
		if n != 1 {
			pages.Close()
			t.Fatal("expected to read one value after seek")
		}
		wantID := rowBase + seekTo
		if vals[0].Int64() != wantID {
			pages.Close()
			t.Fatalf("value after seek = %d, want %d", vals[0].Int64(), wantID)
		}
		pages.Close()

		// Column index bounds for "id" must bracket the row group's id range.
		ci, err := idChunk.ColumnIndex()
		if err != nil {
			t.Fatalf("output column index missing: %v", err)
		}
		minSeen := ci.MinValue(0).Int64()
		maxSeen := ci.MaxValue(ci.NumPages() - 1).Int64()
		if minSeen != rowBase {
			t.Fatalf("column index min = %d, want %d", minSeen, rowBase)
		}
		if want := rowBase + rg.NumRows() - 1; maxSeen != want {
			t.Fatalf("column index max = %d, want %d", maxSeen, want)
		}

		rowBase += rg.NumRows()
	}

	got := readCopyTestRows(t, dst.Bytes(), len(rows))
	if !reflect.DeepEqual(got, rows) {
		t.Fatal("round-tripped rows differ across multiple row groups")
	}
}

// TestWriteRowGroupCopyWithCompression exercises the copy path with a matching
// non-default compression codec.
func TestWriteRowGroupCopyWithCompression(t *testing.T) {
	rows := makeCopyTestRows(1000)
	src := writeCopyTestFile(t, rows, Compression(&Snappy))

	before := copyPathCounter.Load()

	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst, Compression(&Snappy))
	for _, rg := range src.RowGroups() {
		if _, err := w.WriteRowGroup(rg); err != nil {
			t.Fatalf("WriteRowGroup: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing dst writer: %v", err)
	}

	if copied := copyPathCounter.Load() - before; copied == 0 {
		t.Fatal("expected the copy fast path to fire with matching compression")
	}

	got := readCopyTestRows(t, dst.Bytes(), len(rows))
	if !reflect.DeepEqual(got, rows) {
		t.Fatalf("round-tripped rows differ from source with compression")
	}
}

// TestWriteRowGroupCopyDemotesOnCodecMismatch verifies that a mismatched
// compression codec disables the fast path (falling back to re-encode) while
// still producing correct data.
func TestWriteRowGroupCopyDemotesOnCodecMismatch(t *testing.T) {
	rows := makeCopyTestRows(1000)
	src := writeCopyTestFile(t, rows, Compression(&Snappy))

	before := copyPathCounter.Load()

	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst, Compression(&Zstd))
	for _, rg := range src.RowGroups() {
		if _, err := w.WriteRowGroup(rg); err != nil {
			t.Fatalf("WriteRowGroup: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing dst writer: %v", err)
	}

	if copied := copyPathCounter.Load() - before; copied != 0 {
		t.Fatalf("expected codec mismatch to disable copy, but %d columns were copied", copied)
	}

	got := readCopyTestRows(t, dst.Bytes(), len(rows))
	if !reflect.DeepEqual(got, rows) {
		t.Fatalf("round-tripped rows differ from source after demotion")
	}
}

// benchRow is a wider record used to make the re-encode cost of the baseline
// meaningful (compression + multiple typed columns including a dictionary).
type benchRow struct {
	ID    int64   `parquet:"id"`
	Name  string  `parquet:"name,dict"`
	Email string  `parquet:"email"`
	Score float64 `parquet:"score"`
	Flag  bool    `parquet:"flag"`
	Count int32   `parquet:"count"`
}

func makeBenchRows(n int) []benchRow {
	rows := make([]benchRow, n)
	for i := range rows {
		rows[i] = benchRow{
			ID:    int64(i),
			Name:  fmt.Sprintf("category-%d", i%32),
			Email: fmt.Sprintf("user%d@example.com", i),
			Score: float64(i) * 0.125,
			Flag:  i%2 == 0,
			Count: int32(i % 1000),
		}
	}
	return rows
}

func benchmarkWriteRowGroupRewrite(b *testing.B, baseline bool) {
	const numRows = 200_000
	rows := makeBenchRows(numRows)

	var src bytes.Buffer
	sw := NewGenericWriter[benchRow](&src, Compression(&Snappy), MaxRowsPerRowGroup(50_000))
	if _, err := sw.Write(rows); err != nil {
		b.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		b.Fatal(err)
	}
	file, err := OpenFile(bytes.NewReader(src.Bytes()), int64(src.Len()))
	if err != nil {
		b.Fatal(err)
	}
	rowGroups := file.RowGroups()

	// The baseline is the pure row-oriented path: disable both fast paths so it
	// measures full decode + row assembly + re-encode.
	defer func(c, r bool) { disableWriteCopy = c; disableWriteReencode = r }(disableWriteCopy, disableWriteReencode)
	disableWriteCopy = baseline
	disableWriteReencode = baseline

	b.ReportAllocs()
	b.SetBytes(int64(src.Len()))
	b.ResetTimer()

	for b.Loop() {
		w := NewGenericWriter[benchRow](io.Discard, Compression(&Snappy), MaxRowsPerRowGroup(50_000))
		for _, rg := range rowGroups {
			if _, err := w.WriteRowGroup(rg); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWriteRowGroupCopy(b *testing.B) {
	benchmarkWriteRowGroupRewrite(b, false)
}

func BenchmarkWriteRowGroupReencode(b *testing.B) {
	benchmarkWriteRowGroupRewrite(b, true)
}

// TestWriteRowGroupDedupNotBypassed is a regression test: WriteRowGroup of a
// dedup-wrapped merge (single sorted source with DropDuplicatedRows) must not
// take the chunk-level fast paths, which would silently retain the duplicates
// (dedupRowGroup's ColumnChunks are promoted unchanged from the wrapped row
// group).
func TestWriteRowGroupDedupNotBypassed(t *testing.T) {
	ids := []int64{1, 1, 2, 2, 3, 4, 5, 5}
	rows := make([]copyTestRow, len(ids))
	for i, id := range ids {
		rows[i] = copyTestRow{ID: id, Name: "x", Val: float64(id)}
	}
	f := writeCopyTestFile(t, rows, SortingWriterConfig(SortingColumns(Ascending("id"))))

	merged, err := MergeRowGroups(
		[]RowGroup{f.RowGroups()[0]},
		SortingRowGroupConfig(SortingColumns(Ascending("id")), DropDuplicatedRows(true)),
	)
	if err != nil {
		t.Fatal(err)
	}

	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst, SortingWriterConfig(SortingColumns(Ascending("id"))))
	if _, err := w.WriteRowGroup(merged); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if got := out.NumRows(); got != 5 {
		t.Fatalf("deduplicated output has %d rows, want 5 (fast path bypassed dedup)", got)
	}
}

// TestWriteRowGroupConversionNotBypassed is a regression test: WriteRowGroup of
// a converted merge (source schema differs from the target, requiring value
// conversion) must not take the chunk-level fast paths, which would emit the
// unconverted source values under the converted schema (convertedRowGroup's
// ColumnChunks expose the raw source chunks; conversion only happens in Rows()).
func TestWriteRowGroupConversionNotBypassed(t *testing.T) {
	type rowStr struct {
		ID string `parquet:"id"`
	}
	type rowInt struct {
		ID int64 `parquet:"id"`
	}

	var src bytes.Buffer
	sw := NewGenericWriter[rowStr](&src, SortingWriterConfig(SortingColumns(Ascending("id"))))
	if _, err := sw.Write([]rowStr{{"1"}, {"2"}, {"3"}}); err != nil {
		t.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := OpenFile(bytes.NewReader(src.Bytes()), int64(src.Len()))
	if err != nil {
		t.Fatal(err)
	}

	merged, err := MergeRowGroups(f.RowGroups(),
		&RowGroupConfig{Schema: SchemaOf(rowInt{})},
		SortingRowGroupConfig(SortingColumns(Ascending("id"))),
	)
	if err != nil {
		t.Fatal(err)
	}

	var dst bytes.Buffer
	w := NewGenericWriter[rowInt](&dst)
	if _, err := w.WriteRowGroup(merged); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r := NewGenericReader[rowInt](bytes.NewReader(dst.Bytes()))
	defer r.Close()
	out := make([]rowInt, 4)
	n, _ := r.Read(out)
	if n != 3 {
		t.Fatalf("read %d rows, want 3", n)
	}
	for i, want := range []int64{1, 2, 3} {
		if out[i].ID != want {
			t.Fatalf("row %d = %d, want %d (fast path bypassed value conversion)", i, out[i].ID, want)
		}
	}
}

// TestWriteRowGroupCopyMergeNonOverlapping verifies that writing the result of
// MergeRowGroups over non-overlapping, sorted inputs takes the copy fast path
// per segment and preserves global sort order and data.
func TestWriteRowGroupCopyMergeNonOverlapping(t *testing.T) {
	// Two files with disjoint, sorted id ranges.
	first := make([]copyTestRow, 500)
	for i := range first {
		first[i] = copyTestRow{ID: int64(i), Name: fmt.Sprintf("a-%d", i%7), Val: float64(i)}
	}
	second := make([]copyTestRow, 500)
	for i := range second {
		id := int64(1000 + i)
		second[i] = copyTestRow{ID: id, Name: fmt.Sprintf("b-%d", i%7), Val: float64(id)}
	}

	writerSorting := SortingWriterConfig(SortingColumns(Ascending("id")))
	f1 := writeCopyTestFile(t, first, writerSorting)
	f2 := writeCopyTestFile(t, second, writerSorting)

	merged, err := MergeRowGroups(
		[]RowGroup{f1.RowGroups()[0], f2.RowGroups()[0]},
		SortingRowGroupConfig(SortingColumns(Ascending("id"))),
	)
	if err != nil {
		t.Fatal(err)
	}

	before := copyPathCounter.Load()

	var dst bytes.Buffer
	// MaxRowsPerRowGroup equal to each source segment's row count so the two
	// non-overlapping segments are not packed together and each takes the
	// verbatim L0 copy path.
	w := NewGenericWriter[copyTestRow](&dst, writerSorting, MaxRowsPerRowGroup(500))
	if _, err := w.WriteRowGroup(merged); err != nil {
		t.Fatalf("WriteRowGroup(merged): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	if copied := copyPathCounter.Load() - before; copied == 0 {
		t.Fatal("expected the copy fast path to fire for non-overlapping merge segments")
	}

	out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if got := out.NumRows(); got != 1000 {
		t.Fatalf("output row count = %d, want 1000", got)
	}

	// Verify data and global sort order.
	got := readCopyTestRows(t, dst.Bytes(), 1000)
	if len(got) != 1000 {
		t.Fatalf("read %d rows, want 1000", len(got))
	}
	for i := 1; i < len(got); i++ {
		if got[i].ID < got[i-1].ID {
			t.Fatalf("rows out of order at %d: %d < %d", i, got[i].ID, got[i-1].ID)
		}
	}
	want := slices.Concat(first, second)
	if !reflect.DeepEqual(got, want) {
		t.Fatal("merged+copied rows differ from expected")
	}
}

// TestWriteRowGroupReencodeMatchesRowPath verifies that the L3 column-oriented
// re-encode produces the same data as the row-oriented fallback, and that it
// actually fires (config differs from source, so L0 cannot apply).
func TestWriteRowGroupReencodeMatchesRowPath(t *testing.T) {
	rows := makeCopyTestRows(5000)
	src := writeCopyTestFile(t, rows, Compression(&Snappy))

	rewrite := func(reencode bool) []byte {
		defer func(prev bool) { disableWriteReencode = prev }(disableWriteReencode)
		disableWriteReencode = !reencode
		var dst bytes.Buffer
		// Codec differs from source (Snappy -> Zstd) so L0 cannot fire.
		w := NewGenericWriter[copyTestRow](&dst, Compression(&Zstd))
		for _, rg := range src.RowGroups() {
			if _, err := w.WriteRowGroup(rg); err != nil {
				t.Fatalf("WriteRowGroup(reencode=%v): %v", reencode, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return dst.Bytes()
	}

	before := reencodePathCounter.Load()
	l3 := rewrite(true)
	if reencodePathCounter.Load() == before {
		t.Fatal("expected the L3 re-encode path to fire")
	}
	rowPath := rewrite(false)

	gotL3 := readCopyTestRows(t, l3, len(rows))
	gotRow := readCopyTestRows(t, rowPath, len(rows))
	if !reflect.DeepEqual(gotL3, rows) {
		t.Fatal("L3 output differs from source data")
	}
	if !reflect.DeepEqual(gotL3, gotRow) {
		t.Fatal("L3 output differs from row-path output")
	}
}

type copyTestRepeatedRow struct {
	Tags []string `parquet:"tags,plain"`
	ID   int64    `parquet:"id"`
}

func makeCopyTestRepeatedRows(n int) []copyTestRepeatedRow {
	rows := make([]copyTestRepeatedRow, n)
	for i := range rows {
		// Varying list length (1-7 values) makes row boundaries drift against
		// the fixed-size read batches.
		tags := make([]string, 1+i%7)

		for j := range tags {
			tags[j] = fmt.Sprintf("tag-%d-%d", i, j)
		}

		rows[i] = copyTestRepeatedRow{ID: int64(i), Tags: tags}
	}

	return rows
}

// TestWriteRowGroupReencodeRepeatedColumnRowAlignment checks that the L3
// re-encode keeps repeated columns row-aligned. Source pages hold more values
// than the read batch, so a batch can end in the middle of a row, and the
// destination page buffer is small so every write ends in a page flush.
func TestWriteRowGroupReencodeRepeatedColumnRowAlignment(t *testing.T) {
	// 5000 rows hold 19995 tag values in total, which is not a multiple of the
	// 1024-value read batch, so batch boundaries drift across row boundaries.
	rows := makeCopyTestRepeatedRows(5000)

	var srcBuf bytes.Buffer

	sw := NewGenericWriter[copyTestRepeatedRow](&srcBuf, Compression(&Snappy))
	if _, err := sw.Write(rows); err != nil {
		t.Fatalf("writing source rows: %v", err)
	}

	if err := sw.Close(); err != nil {
		t.Fatalf("closing source writer: %v", err)
	}

	src, err := OpenFile(bytes.NewReader(srcBuf.Bytes()), int64(srcBuf.Len()))
	if err != nil {
		t.Fatalf("opening source file: %v", err)
	}

	// A batch can only end mid-row if a source page is larger than a read batch.
	// Otherwise this test would pass without the fix.
	tags, _ := src.Schema().Lookup("tags")
	pages := src.RowGroups()[0].ColumnChunks()[tags.ColumnIndex].Pages()
	defer pages.Close()

	page, err := pages.ReadPage()
	if err != nil {
		t.Fatalf("reading first source page: %v", err)
	}
	defer Release(page)

	if n := page.NumValues(); n <= reencodeValueBufferSize {
		t.Fatalf("first source page has %d values, want more than %d", n, reencodeValueBufferSize)
	}

	var dst bytes.Buffer

	// Codec differs from source (Snappy -> Zstd) so L0 cannot fire.
	w := NewGenericWriter[copyTestRepeatedRow](&dst, Compression(&Zstd), PageBufferSize(512))
	before := reencodePathCounter.Load()

	for _, rg := range src.RowGroups() {
		if _, writeErr := w.WriteRowGroup(rg); writeErr != nil {
			t.Fatalf("WriteRowGroup: %v", writeErr)
		}
	}

	if closeErr := w.Close(); closeErr != nil {
		t.Fatalf("closing destination writer: %v", closeErr)
	}

	if reencodePathCounter.Load() == before {
		t.Fatal("expected the L3 re-encode path to fire")
	}

	got, err := Read[copyTestRepeatedRow](bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil {
		t.Fatalf("reading re-encoded file: %v", err)
	}

	if !reflect.DeepEqual(got, rows) {
		t.Fatal("L3 re-encoded output differs from source data")
	}
}

// BenchmarkWriteRowGroupReencodePaths compares the L3 column-oriented re-encode
// against the row-oriented fallback. The codec differs from the source (Snappy)
// so L0 cannot fire. The "uncompressed" dest isolates the row round-trip cost
// (no compression in the write); the "zstd" dest reflects a realistic codec
// migration.
func BenchmarkWriteRowGroupReencodePaths(b *testing.B) {
	rows := makeBenchRows(200_000)
	var src bytes.Buffer
	sw := NewGenericWriter[benchRow](&src, Compression(&Snappy), MaxRowsPerRowGroup(50_000))
	if _, err := sw.Write(rows); err != nil {
		b.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		b.Fatal(err)
	}
	file, err := OpenFile(bytes.NewReader(src.Bytes()), int64(src.Len()))
	if err != nil {
		b.Fatal(err)
	}
	rowGroups := file.RowGroups()

	run := func(b *testing.B, compression WriterOption, reencode bool) {
		defer func(d bool) { disableWriteReencode = d }(disableWriteReencode)
		disableWriteReencode = !reencode
		b.ReportAllocs()
		b.SetBytes(int64(src.Len()))
		b.ResetTimer()
		for b.Loop() {
			w := NewGenericWriter[benchRow](io.Discard, compression, MaxRowsPerRowGroup(50_000))
			for _, rg := range rowGroups {
				if _, err := w.WriteRowGroup(rg); err != nil {
					b.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
		}
	}

	for _, c := range []struct {
		name string
		opt  WriterOption
	}{
		{"uncompressed", Compression(&Uncompressed)},
		{"zstd", Compression(&Zstd)},
	} {
		b.Run(c.name+"/rowpath", func(b *testing.B) { run(b, c.opt, false) })
		b.Run(c.name+"/L3", func(b *testing.B) { run(b, c.opt, true) })
	}
}

type wideRow struct {
	C0, C1, C2, C3, C4, C5, C6, C7, C8, C9           int64
	C10, C11, C12, C13, C14, C15, C16, C17, C18, C19 int64
	S0, S1, S2, S3                                   string
}

func makeWideRows(n int) []wideRow {
	rows := make([]wideRow, n)
	for i := range rows {
		v := int64(i)
		rows[i] = wideRow{
			C0: v, C1: v + 1, C2: v + 2, C3: v + 3, C4: v + 4,
			C5: v + 5, C6: v + 6, C7: v + 7, C8: v + 8, C9: v + 9,
			C10: v, C11: v + 1, C12: v + 2, C13: v + 3, C14: v + 4,
			C15: v + 5, C16: v + 6, C17: v + 7, C18: v + 8, C19: v + 9,
			S0: fmt.Sprintf("a%d", i%97), S1: fmt.Sprintf("b%d", i%89),
			S2: fmt.Sprintf("c%d", i%83), S3: fmt.Sprintf("d%d", i%79),
		}
	}
	return rows
}

// BenchmarkWriteRowGroupReencodeWide measures L3 vs the row path on a wide
// (24-column) schema, where the row round-trip has more to do.
func BenchmarkWriteRowGroupReencodeWide(b *testing.B) {
	rows := makeWideRows(100_000)
	var src bytes.Buffer
	sw := NewGenericWriter[wideRow](&src, Compression(&Snappy), MaxRowsPerRowGroup(25_000))
	if _, err := sw.Write(rows); err != nil {
		b.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		b.Fatal(err)
	}
	file, err := OpenFile(bytes.NewReader(src.Bytes()), int64(src.Len()))
	if err != nil {
		b.Fatal(err)
	}
	rowGroups := file.RowGroups()

	run := func(b *testing.B, reencode bool) {
		defer func(d bool) { disableWriteReencode = d }(disableWriteReencode)
		disableWriteReencode = !reencode
		b.ReportAllocs()
		b.SetBytes(int64(src.Len()))
		b.ResetTimer()
		for b.Loop() {
			w := NewGenericWriter[wideRow](io.Discard, Compression(&Zstd), MaxRowsPerRowGroup(25_000))
			for _, rg := range rowGroups {
				if _, err := w.WriteRowGroup(rg); err != nil {
					b.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.Run("rowpath", func(b *testing.B) { run(b, false) })
	b.Run("L3", func(b *testing.B) { run(b, true) })
}

// buildIDFile writes a single-row-group file whose rows are sorted by id. The
// caller must pass ids in ascending order. Other fields are derived from id so
// that the fully-sorted sequence of rows is uniquely determined by the id set.
func buildIDFile(t testing.TB, ids []int64) *File {
	t.Helper()
	rows := make([]copyTestRow, len(ids))
	for i, id := range ids {
		rows[i] = copyTestRow{ID: id, Name: fmt.Sprintf("n%d", id%13), Val: float64(id)}
	}
	return writeCopyTestFile(t, rows, SortingWriterConfig(SortingColumns(Ascending("id"))))
}

func idSeq(start, end int64) []int64 {
	out := make([]int64, 0, end-start+1)
	for v := start; v <= end; v++ {
		out = append(out, v)
	}
	return out
}

// TestWriteRowGroupMergeRangePatterns exercises the segment-splitting logic for a
// variety of overlapping/non-overlapping range mixes. For each pattern it
// verifies that the optimized merge (L0 copy of non-overlapping single-row-group
// segments + heap merge of overlapping segments) produces exactly the same
// globally-sorted rows as the pure row-path reference, and that the number of
// column chunks copied matches the expected number of single-row-group segments.
func TestWriteRowGroupMergeRangePatterns(t *testing.T) {
	const numColumns = 3 // id, name, val
	// All source files have the same row count and the destination uses that as
	// MaxRowsPerRowGroup, so non-overlapping segments are never packed together
	// (any two would exceed the limit). Each isolated segment therefore takes the
	// verbatim L0 copy path, letting the copied-chunk count verify the
	// segmentation decision directly. Packing is covered separately.
	const rowsPerFile = 64

	// spec describes one source file: count ids starting at start, spaced by step
	// (so files overlap iff their [start, start+(count-1)*step] ranges intersect,
	// while staying unique within a pattern via disjoint step residues).
	type spec struct{ start, step int64 }

	patterns := []struct {
		name               string
		files              []spec
		wantCopiedSegments int // isolated single-row-group segments (numColumns chunks each)
	}{
		{
			name:               "non_overlapping",
			files:              []spec{{0, 1}, {100, 1}, {200, 1}},
			wantCopiedSegments: 3,
		},
		{
			name:               "all_overlapping",
			files:              []spec{{0, 3}, {1, 3}, {2, 3}},
			wantCopiedSegments: 0,
		},
		{
			name:               "mixed",
			files:              []spec{{0, 1}, {100, 2}, {101, 2}, {300, 1}}, // iso, overlap-pair, iso
			wantCopiedSegments: 2,
		},
		{
			name:               "two_overlapping_pairs",
			files:              []spec{{0, 2}, {1, 2}, {200, 2}, {201, 2}},
			wantCopiedSegments: 0,
		},
		{
			name:               "isolated_then_triple_overlap",
			files:              []spec{{0, 1}, {200, 3}, {201, 3}, {202, 3}},
			wantCopiedSegments: 1,
		},
	}

	for _, p := range patterns {
		t.Run(p.name, func(t *testing.T) {
			files := make([]*File, len(p.files))
			var allIDs []int64
			for i, s := range p.files {
				ids := make([]int64, rowsPerFile)
				for j := range ids {
					ids[j] = s.start + int64(j)*s.step
				}
				files[i] = buildIDFile(t, ids)
				allIDs = append(allIDs, ids...)
			}
			slices.Sort(allIDs)
			expected := make([]copyTestRow, len(allIDs))
			for i, id := range allIDs {
				expected[i] = copyTestRow{ID: id, Name: fmt.Sprintf("n%d", id%13), Val: float64(id)}
			}

			writeMerged := func(fastPaths bool) ([]byte, int64) {
				rgs := make([]RowGroup, len(files))
				for i, f := range files {
					rgs[i] = f.RowGroups()[0]
				}
				merged, err := MergeRowGroups(rgs, SortingRowGroupConfig(SortingColumns(Ascending("id"))))
				if err != nil {
					t.Fatalf("MergeRowGroups: %v", err)
				}
				defer func(c, r bool) { disableWriteCopy = c; disableWriteReencode = r }(disableWriteCopy, disableWriteReencode)
				disableWriteCopy = !fastPaths
				disableWriteReencode = !fastPaths

				before := copyPathCounter.Load()
				var dst bytes.Buffer
				w := NewGenericWriter[copyTestRow](&dst, SortingWriterConfig(SortingColumns(Ascending("id"))), MaxRowsPerRowGroup(rowsPerFile))
				if _, err := w.WriteRowGroup(merged); err != nil {
					t.Fatalf("WriteRowGroup: %v", err)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				return dst.Bytes(), copyPathCounter.Load() - before
			}

			ref, _ := writeMerged(false)
			opt, copied := writeMerged(true)

			gotRef := readCopyTestRows(t, ref, len(expected))
			gotOpt := readCopyTestRows(t, opt, len(expected))

			if !reflect.DeepEqual(gotRef, expected) {
				t.Fatalf("reference (row-path) output is not globally sorted as expected (%d rows)", len(gotRef))
			}
			if !reflect.DeepEqual(gotOpt, expected) {
				t.Fatalf("optimized output differs from expected globally-sorted rows (%d rows)", len(gotOpt))
			}
			if want := int64(p.wantCopiedSegments * numColumns); copied != want {
				t.Fatalf("copied column chunks = %d, want %d (%d single-row-group segments * %d columns)",
					copied, want, p.wantCopiedSegments, numColumns)
			}
		})
	}
}

// TestWriteRowGroupMergeDropDuplicates verifies that when duplicate rows are
// dropped, the merge is NOT split for verbatim copy (dedup spans segment
// boundaries) and the output is correctly deduplicated and sorted.
func TestWriteRowGroupMergeDropDuplicates(t *testing.T) {
	// Overlapping ranges that also share ids 50..99.
	fileA := buildIDFile(t, idSeq(0, 99))
	fileB := buildIDFile(t, idSeq(50, 149))

	merged, err := MergeRowGroups(
		[]RowGroup{fileA.RowGroups()[0], fileB.RowGroups()[0]},
		SortingRowGroupConfig(SortingColumns(Ascending("id")), DropDuplicatedRows(true)),
	)
	if err != nil {
		t.Fatal(err)
	}

	before := copyPathCounter.Load()
	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst, SortingWriterConfig(SortingColumns(Ascending("id"))))
	if _, err := w.WriteRowGroup(merged); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	if copied := copyPathCounter.Load() - before; copied != 0 {
		t.Fatalf("expected no verbatim copy when dropping duplicates, but %d chunks were copied", copied)
	}

	out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil {
		t.Fatal(err)
	}
	// Deduplicated union of [0,99] and [50,149] is [0,149].
	if got := out.NumRows(); got != 150 {
		t.Fatalf("deduplicated row count = %d, want 150", got)
	}
	got := readCopyTestRows(t, dst.Bytes(), 150)
	for i, r := range got {
		if r.ID != int64(i) {
			t.Fatalf("row %d has id %d, want %d (expected deduplicated 0..149 sorted)", i, r.ID, i)
		}
	}
}

// TestWriteRowGroupCopyHonorsSmallerMaxRows verifies that a source row group
// larger than the destination's MaxRowsPerRowGroup is NOT copied verbatim (which
// would exceed the configured limit) but split by the row path instead, while
// still producing correct data.
func TestWriteRowGroupCopyHonorsSmallerMaxRows(t *testing.T) {
	rows := makeCopyTestRows(1000)
	src := writeCopyTestFile(t, rows) // single 1000-row row group

	before := copyPathCounter.Load()
	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst, MaxRowsPerRowGroup(100))
	for _, rg := range src.RowGroups() {
		if _, err := w.WriteRowGroup(rg); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	if copied := copyPathCounter.Load() - before; copied != 0 {
		t.Fatalf("expected no verbatim copy when source exceeds MaxRowsPerRowGroup, but %d chunks were copied", copied)
	}

	out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if got := len(out.RowGroups()); got != 10 {
		t.Fatalf("output row group count = %d, want 10 (1000 rows / 100 max)", got)
	}
	for _, rg := range out.RowGroups() {
		if rg.NumRows() > 100 {
			t.Fatalf("output row group exceeds MaxRowsPerRowGroup: %d > 100", rg.NumRows())
		}
	}
	got := readCopyTestRows(t, dst.Bytes(), len(rows))
	if !reflect.DeepEqual(got, rows) {
		t.Fatal("round-tripped rows differ after maxRows split")
	}
}

func countTestGroups(t *testing.T, rows []copyTestRow, sizes ...int) []RowGroup {
	t.Helper()
	var groups []RowGroup
	for _, size := range sizes {
		file := writeCopyTestFile(t, rows[:size], SortingWriterConfig(SortingColumns(Ascending("id"))))
		groups = append(groups, file.RowGroups()...)
		rows = rows[size:]
	}
	return groups
}

func TestWriteRowGroupRowCount(t *testing.T) {
	for _, test := range []struct {
		name      string
		size      int
		segmented bool
	}{
		{"empty", 0, false}, {"single row", 1, false}, {"at limit", 2, false},
		{"split", 3, false}, {"exact multiple", 4, false}, {"remainder", 5, false},
		{"segmented", 8, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			rows := makeCopyTestRows(test.size)
			var input RowGroup
			if test.segmented {
				// A packed pair, an oversized segment and a trailing segment.
				groups := countTestGroups(t, rows, 1, 1, 5, 1)
				var err error
				input, err = MergeRowGroups(groups, SortingRowGroupConfig(SortingColumns(Ascending("id"))))
				if err != nil {
					t.Fatal(err)
				}
			} else {
				buffer := NewRowBuffer[copyTestRow]()
				if _, err := buffer.Write(rows); err != nil {
					t.Fatal(err)
				}
				input = buffer
			}
			var output bytes.Buffer
			w := NewGenericWriter[copyTestRow](&output, MaxRowsPerRowGroup(2))
			prefix := []copyTestRow{{ID: -1}}
			if _, err := w.Write(prefix); err != nil {
				t.Fatal(err)
			}
			n, err := w.WriteRowGroup(input)
			if err != nil {
				t.Fatal(err)
			}
			if n != int64(len(rows)) {
				t.Errorf("WriteRowGroup returned %d rows, want %d", n, len(rows))
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			file, err := OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
			if err != nil {
				t.Fatal(err)
			}
			for _, group := range file.RowGroups() {
				if group.NumRows() > 2 {
					t.Errorf("row group has %d rows, limit 2", group.NumRows())
				}
			}
			want := append(prefix, rows...)
			if file.NumRows() != int64(len(want)) || !slices.Equal(readCopyTestRows(t, output.Bytes(), len(want)), want) {
				t.Fatal("round-tripped rows differ")
			}
		})
	}
}

func TestWriteRowGroupEmptyRowsCount(t *testing.T) {
	buffer := NewRowBuffer[copyTestRow]()
	row := buffer.Schema().Deconstruct(nil, makeCopyTestRows(1)[0])
	if _, err := buffer.WriteRows([]Row{row, nil, row}); err != nil {
		t.Fatal(err)
	}
	noColumns := NewRowBuffer[struct{}]()
	if _, err := noColumns.Write([]struct{}{{}}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		input RowGroup
		want  int64
		limit int64
	}{{buffer, 2, 2}, {buffer, 2, 3}, {noColumns, 0, 2}} {
		t.Run(fmt.Sprintf("%T/limit=%d", test.input, test.limit), func(t *testing.T) {
			var output bytes.Buffer
			w := NewWriter(&output, MaxRowsPerRowGroup(test.limit))
			n, err := w.WriteRowGroup(test.input)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			file, err := OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if file.NumRows() != test.want {
				t.Errorf("file has %d rows, want %d", file.NumRows(), test.want)
			}
			if n != file.NumRows() {
				t.Errorf("WriteRowGroup returned %d rows, file has %d", n, file.NumRows())
			}
		})
	}
}

// callbackRowGroup exercises serial writer operations between input batches.
type callbackRowGroup struct {
	RowGroup
	write func(RowWriter) (int64, error)
}

func (g callbackRowGroup) Rows() Rows { return callbackRows{g.RowGroup.Rows(), g.write} }

type callbackRows struct {
	Rows
	write func(RowWriter) (int64, error)
}

func (r callbackRows) WriteRowsTo(dst RowWriter) (int64, error) { return r.write(dst) }

func TestWriteRowGroupCallbacks(t *testing.T) {
	rows := makeCopyTestRows(5)
	input := NewRowBuffer[copyTestRow]()
	if _, err := input.Write(rows); err != nil {
		t.Fatal(err)
	}
	batch := make([]Row, len(rows))
	for i, row := range rows {
		batch[i] = input.Schema().Deconstruct(nil, row)
	}
	for _, action := range []string{"flush", "reset", "independent rows", "value tail", "segment flush", "segment prefix", "nested segment flush", "unsplit segment flush"} {
		t.Run(action, func(t *testing.T) {
			var out bytes.Buffer
			w := NewGenericWriter[copyTestRow](&out, MaxRowsPerRowGroup(2))
			want := rows
			g := callbackRowGroup{RowGroup: input}
			segmented := action == "segment flush" || action == "segment prefix" || action == "nested segment flush"
			if segmented || action == "unsplit segment flush" {
				middle := NewRowBuffer[copyTestRow]()
				if _, err := middle.Write(rows[2:3]); err != nil {
					t.Fatal(err)
				}
				g.RowGroup = middle
				want = makeCopyTestRows(8)
			}
			called := false
			g.write = func(dst RowWriter) (int64, error) {
				called = true
				write := func(part []Row) {
					if _, err := dst.WriteRows(part); err != nil {
						t.Fatal(err)
					}
				}
				switch action {
				case "segment flush", "nested segment flush", "unsplit segment flush":
					write(batch[2:3])
					return 1, w.Flush()
				case "segment prefix":
					other := copyTestRow{ID: -1}
					if _, err := w.Write([]copyTestRow{other}); err != nil {
						t.Fatal(err)
					}
					want = slices.Insert(want, 2, other)
					write(batch[2:3])
					return 1, nil
				case "flush":
					write(batch[:3])
					if err := w.Flush(); err != nil {
						t.Fatal(err)
					}
					write(batch[3:])
				case "reset":
					write(batch[:1])
					w.Reset(&out)
					write(batch[1:])
					want = rows[1:]
				case "independent rows":
					prefix := []copyTestRow{{ID: -1}, {ID: -2}}
					if _, err := w.Write(prefix); err != nil {
						t.Fatal(err)
					}
					write(batch)
					want = append(prefix, rows...)
				case "value tail":
					write(batch[:4])
					if err := w.Flush(); err != nil {
						t.Fatal(err)
					}
					for _, v := range batch[4] {
						if _, err := dst.(ValueWriter).WriteValues([]Value{v}); err != nil {
							t.Fatal(err)
						}
					}
				}
				return int64(len(batch)), nil
			}
			var source RowGroup = g
			if action == "unsplit segment flush" {
				source = MultiRowGroup(NewGenericBuffer[copyTestRow](), g)
				want = rows[2:3]
			} else if segmented {
				first := writeCopyTestFile(t, want[:2]).RowGroups()[0]
				if action == "nested segment flush" {
					tail := countTestGroups(t, want[3:], 3, 2)
					source = MultiRowGroup(MultiRowGroup(first, g), tail[0], tail[1])
				} else {
					last := writeCopyTestFile(t, want[3:]).RowGroups()[0]
					source = MultiRowGroup(first, g, last)
				}
			}
			n, err := w.WriteRowGroup(source)
			if !called {
				t.Fatal("source callback was bypassed")
			}
			wantCount := len(want)
			if action == "unsplit segment flush" {
				wantCount = 0 // The final flush writes nothing.
			}
			if err != nil || n != int64(wantCount) {
				t.Errorf("WriteRowGroup = %d, %v; want %d, nil", n, err, wantCount)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := Read[copyTestRow](bytes.NewReader(out.Bytes()), int64(out.Len()))
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("read back %v, %v; want %v", got, err, want)
			}
		})
	}
}

// Embed the concrete source to keep the column fast paths available.
type flushingBuffer struct {
	*GenericBuffer[copyTestRow]
	flushOnChunks bool
	flush         func()
}

func (b flushingBuffer) SortingColumns() []SortingColumn {
	if !b.flushOnChunks {
		b.flush()
	}
	return b.GenericBuffer.SortingColumns()
}
func (b flushingBuffer) ColumnChunks() []ColumnChunk {
	if b.flushOnChunks {
		b.flush()
	}
	return b.GenericBuffer.ColumnChunks()
}

type flushingFileGroup struct {
	*FileRowGroup
	flush func()
}

func (g flushingFileGroup) SortingColumns() []SortingColumn {
	g.flush()
	return g.FileRowGroup.SortingColumns()
}

func TestWriteRowGroupColumnCallbacks(t *testing.T) {
	rows := makeCopyTestRows(8)
	for _, path := range []string{"copy", "re-encode", "pack", "unsplit pack", "unsplit re-encode"} {
		t.Run(path, func(t *testing.T) {
			var out bytes.Buffer
			limit := int64(2)
			unsplit := path == "unsplit pack" || path == "unsplit re-encode"
			if unsplit {
				limit = 4
			}
			w := NewGenericWriter[copyTestRow](&out, MaxRowsPerRowGroup(limit))
			want := rows
			flush := func() {
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			buffer := func(rows []copyTestRow) *GenericBuffer[copyTestRow] {
				b := NewGenericBuffer[copyTestRow]()
				if _, err := b.Write(rows); err != nil {
					t.Fatal(err)
				}
				return b
			}
			first := buffer(rows[:2])
			var input RowGroup
			switch path {
			case "unsplit pack", "unsplit re-encode":
				// A callback adds a row to the same output group. Preserve
				// the final flush count when the input wasn't split.
				other := copyTestRow{ID: -1}
				injected := false
				inject := func() {
					if !injected && w.Size() > 0 {
						injected = true
						if _, err := w.Write([]copyTestRow{other}); err != nil {
							t.Fatal(err)
						}
					}
				}
				if path == "unsplit pack" {
					input = MultiRowGroup(buffer(rows[:1]), flushingBuffer{buffer(rows[1:2]), true, inject})
					want = []copyTestRow{rows[0], other, rows[1]}
				} else {
					input = MultiRowGroup(NewRowBuffer[copyTestRow](), flushingBuffer{first, false, inject})
					want = []copyTestRow{rows[0], rows[1], other}
				}
			case "copy":
				src := writeCopyTestFile(t, rows[2:3])
				input = MultiRowGroup(first, flushingFileGroup{src.RowGroups()[0].(*FileRowGroup), flush}, buffer(rows[3:]))
			case "re-encode":
				input = MultiRowGroup(first, flushingBuffer{buffer(rows[2:3]), false, flush}, buffer(rows[3:]))
			case "pack":
				input = MultiRowGroup(first, buffer(rows[2:3]), flushingBuffer{buffer(rows[3:4]), true, flush}, buffer(rows[4:]))
			}
			n, err := w.WriteRowGroup(input)
			if err != nil {
				t.Fatal(err)
			}
			if n != int64(len(want)) {
				t.Errorf("WriteRowGroup returned %d rows, want %d", n, len(want))
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if unsplit && len(w.File().RowGroups()) != 1 {
				t.Fatal("expected one output group")
			}
			got, err := Read[copyTestRow](bytes.NewReader(out.Bytes()), int64(out.Len()))
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("read back %v, %v; want %v", got, err, want)
			}
		})
	}
}

type rowGroupErrorWriter func([]byte) (int, error)

func (w rowGroupErrorWriter) Write(b []byte) (int, error) { return w(b) }

func TestWriteRowGroupErrorCount(t *testing.T) {
	buffer := NewRowBuffer[copyTestRow]()
	rows := makeCopyTestRows(8)
	if _, err := buffer.Write(rows[:5]); err != nil {
		t.Fatal(err)
	}
	groups := countTestGroups(t, rows, 2, 5, 1)
	merged, err := MergeRowGroups(groups, SortingRowGroupConfig(SortingColumns(Ascending("id"))))
	if err != nil {
		t.Fatal(err)
	}
	nested, err := MergeRowGroups(groups[:2], SortingRowGroupConfig(SortingColumns(Ascending("id"))))
	if err != nil {
		t.Fatal(err)
	}
	nested, err = MergeRowGroups([]RowGroup{nested, groups[2]}, SortingRowGroupConfig(SortingColumns(Ascending("id"))))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		input RowGroup
		stop  int
		want  int64
	}{
		{name: "split first flush", input: buffer, stop: 0, want: 2},
		{name: "split middle flush", input: buffer, stop: 1, want: 4},
		{name: "split final flush", input: buffer, stop: 2},
		{name: "segmented split flush", input: merged, stop: 3, want: 2},
		{name: "last segment", input: merged, stop: 4, want: 3},
		{name: "nested split flush", input: nested, stop: 3, want: 2},
		{name: "nested last segment", input: nested, stop: 4, want: 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			var w *GenericWriter[copyTestRow]
			sink := rowGroupErrorWriter(func(b []byte) (int, error) {
				if len(w.base.writer.rowGroups) == test.stop {
					return 0, io.ErrClosedPipe
				}
				return len(b), nil
			})
			w = NewGenericWriter[copyTestRow](sink, MaxRowsPerRowGroup(2), WriteBufferSize(0))
			n, err := w.WriteRowGroup(test.input)
			if !errors.Is(err, io.ErrClosedPipe) || n != test.want {
				t.Errorf("WriteRowGroup = %d, %v; want %d, %v", n, err, test.want, io.ErrClosedPipe)
			}
			if got := len(w.base.writer.rowGroups); got != test.stop {
				t.Fatalf("committed %d row groups before error, want %d", got, test.stop)
			}
		})
	}
}

// TestWriteRowGroupMergePacksToMaxRows verifies that merging many small
// non-overlapping row groups packs them into output row groups up to
// MaxRowsPerRowGroup (undershooting, never exceeding) rather than emitting one
// tiny output row group per source segment, while preserving data and order.
func TestWriteRowGroupMergePacksToMaxRows(t *testing.T) {
	// 20 disjoint files of 100 rows each (ids 0..1999).
	const numFiles, perFile = 20, 100
	files := make([]*File, numFiles)
	for i := range files {
		files[i] = buildIDFile(t, idSeq(int64(i*perFile), int64(i*perFile+perFile-1)))
	}

	write := func(maxRows int64) *File {
		rgs := make([]RowGroup, numFiles)
		for i, f := range files {
			rgs[i] = f.RowGroups()[0]
		}
		merged, err := MergeRowGroups(rgs, SortingRowGroupConfig(SortingColumns(Ascending("id"))))
		if err != nil {
			t.Fatal(err)
		}
		var dst bytes.Buffer
		w := NewGenericWriter[copyTestRow](&dst, SortingWriterConfig(SortingColumns(Ascending("id"))), MaxRowsPerRowGroup(maxRows))
		if _, err := w.WriteRowGroup(merged); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
		if err != nil {
			t.Fatal(err)
		}
		// Verify data and global order.
		got := readCopyTestRows(t, dst.Bytes(), numFiles*perFile)
		for i, r := range got {
			if r.ID != int64(i) {
				t.Fatalf("row %d has id %d, want %d", i, r.ID, i)
			}
		}
		return out
	}

	// Large limit: all 2000 rows pack into a single output row group.
	if out := write(100000); len(out.RowGroups()) != 1 {
		t.Fatalf("with large MaxRowsPerRowGroup: output row groups = %d, want 1 (packed)", len(out.RowGroups()))
	}

	// Limit of 500: 2000 rows pack into 4 output row groups, none exceeding 500.
	out := write(500)
	if got := len(out.RowGroups()); got != 4 {
		t.Fatalf("with MaxRowsPerRowGroup=500: output row groups = %d, want 4", got)
	}
	for i, rg := range out.RowGroups() {
		if rg.NumRows() > 500 {
			t.Fatalf("row group %d has %d rows, exceeds MaxRowsPerRowGroup=500", i, rg.NumRows())
		}
	}
}

// TestWriteRowGroupMergePacksWithBloomFilters verifies that a merge of many
// small, sorted, non-overlapping row groups can still enter the segment-packing
// path when L0 copy is disabled by destination bloom filters. The packed output
// should consolidate several input row groups into fewer larger output row
// groups, rebuild bloom filters, and use the L3 column-oriented re-encode path
// instead of falling back to the row-oriented merged reader path.
func TestWriteRowGroupMergePacksWithBloomFilters(t *testing.T) {
	const numFiles, perFile = 20, 100

	files := make([]*File, numFiles)
	for i := range files {
		files[i] = buildIDFile(t, idSeq(int64(i*perFile), int64(i*perFile+perFile-1)))
	}

	rgs := make([]RowGroup, numFiles)
	for i, f := range files {
		rgs[i] = f.RowGroups()[0]
	}

	merged, err := MergeRowGroups(
		rgs,
		SortingRowGroupConfig(SortingColumns(Ascending("id"))),
	)
	if err != nil {
		t.Fatal(err)
	}

	beforeCopy := copyPathCounter.Load()
	beforeReencode := reencodePathCounter.Load()

	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](
		&dst,
		SortingWriterConfig(SortingColumns(Ascending("id"))),
		MaxRowsPerRowGroup(500),
		BloomFilters(SplitBlockFilter(10, "id")),
	)
	if _, err := w.WriteRowGroup(merged); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	if copied := copyPathCounter.Load() - beforeCopy; copied != 0 {
		t.Fatalf("expected bloom filters to disable L0 copy, but copied %d column chunks", copied)
	}
	if reencoded := reencodePathCounter.Load() - beforeReencode; reencoded == 0 {
		t.Fatal("expected packed merge with bloom filters to use the L3 re-encode path")
	}

	out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if got := len(out.RowGroups()); got != 4 {
		t.Fatalf("output row groups = %d, want 4 packed groups of 500 rows", got)
	}
	if got := out.NumRows(); got != numFiles*perFile {
		t.Fatalf("output row count = %d, want %d", got, numFiles*perFile)
	}

	for i, rg := range out.RowGroups() {
		if rg.NumRows() > 500 {
			t.Fatalf("row group %d has %d rows, exceeds MaxRowsPerRowGroup=500", i, rg.NumRows())
		}
		filter := rg.ColumnChunks()[0].BloomFilter()
		if filter == nil {
			t.Fatalf("row group %d id column has no bloom filter", i)
		}

		rowBase := int64(i * 500)
		for _, id := range []int64{rowBase, rowBase + rg.NumRows()/2, rowBase + rg.NumRows() - 1} {
			ok, err := filter.Check(ValueOf(id))
			if err != nil {
				t.Fatalf("checking bloom filter for id=%d: %v", id, err)
			}
			if !ok {
				t.Fatalf("bloom filter for row group %d returned false for present id=%d", i, id)
			}
		}
	}

	got := readCopyTestRows(t, dst.Bytes(), numFiles*perFile)
	if len(got) != numFiles*perFile {
		t.Fatalf("read %d rows, want %d", len(got), numFiles*perFile)
	}
	for i, r := range got {
		if r.ID != int64(i) {
			t.Fatalf("row %d has id %d, want %d", i, r.ID, i)
		}
	}
}

// BenchmarkWriteRowGroupMergePackPaths compares the row-oriented packed merge
// path against the optimized column-oriented packed merge path for the same
// scenario as TestWriteRowGroupMergePacksWithBloomFilters:
//
//   - many small sorted, non-overlapping file-backed row groups
//   - destination packs them into larger row groups
//   - destination rebuilds a bloom filter for "id"
//
// "rowpath" disables both write fast paths, so WriteRowGroup(merged) falls back
// to reading merged.Rows() and writing rows. "columnpack" leaves the fast paths
// enabled, so ordered segments are packed column-by-column.
func BenchmarkWriteRowGroupMergePackPaths(b *testing.B) {
	const (
		numFiles = 20
		perFile  = 1_000
		maxRows  = 5_000
	)

	files := make([]*File, numFiles)
	for i := range files {
		files[i] = buildIDFile(b, idSeq(int64(i*perFile), int64(i*perFile+perFile-1)))
	}

	rowGroups := make([]RowGroup, numFiles)
	for i, f := range files {
		rowGroups[i] = f.RowGroups()[0]
	}

	merged, err := MergeRowGroups(
		rowGroups,
		SortingRowGroupConfig(SortingColumns(Ascending("id"))),
	)
	if err != nil {
		b.Fatal(err)
	}

	writerOptions := []WriterOption{
		SortingWriterConfig(SortingColumns(Ascending("id"))),
		MaxRowsPerRowGroup(maxRows),
		BloomFilters(SplitBlockFilter(10, "id")),
	}

	run := func(b *testing.B, fastPaths bool) {
		defer func(copyDisabled, reencodeDisabled bool) {
			disableWriteCopy = copyDisabled
			disableWriteReencode = reencodeDisabled
		}(disableWriteCopy, disableWriteReencode)

		disableWriteCopy = !fastPaths
		disableWriteReencode = !fastPaths

		b.ReportAllocs()
		b.SetBytes(int64(numFiles * perFile))
		b.ResetTimer()

		for b.Loop() {
			w := NewGenericWriter[copyTestRow](io.Discard, writerOptions...)
			if _, err := w.WriteRowGroup(merged); err != nil {
				b.Fatal(err)
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.Run("rowpath", func(b *testing.B) {
		run(b, false)
	})
	b.Run("columnpack", func(b *testing.B) {
		run(b, true)
	})
}

// TestSortingWriterUsesFastPaths verifies that SortingWriter's close-time merge
// goes through WriteRowGroup and benefits from the chunk-level fast paths when
// the sorted flushes do not overlap (packing them toward MaxRowsPerRowGroup),
// while producing correctly sorted output.
func TestSortingWriterUsesFastPaths(t *testing.T) {
	var buf bytes.Buffer
	sw := NewSortingWriter[copyTestRow](&buf, 1000, SortingWriterConfig(SortingColumns(Ascending("id"))))
	rows := make([]copyTestRow, 5000)
	for i := range rows {
		rows[i] = copyTestRow{ID: int64(i), Name: fmt.Sprintf("n%d", i%13), Val: float64(i)}
	}

	beforeCopy, beforeL3 := copyPathCounter.Load(), reencodePathCounter.Load()
	if _, err := sw.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}

	// Already-sorted input produces non-overlapping flush row groups, which the
	// writer packs column-wise (or copies verbatim) instead of heap-merging rows.
	if copyPathCounter.Load() == beforeCopy && reencodePathCounter.Load() == beforeL3 {
		t.Fatal("expected SortingWriter close to use a chunk-level fast path for non-overlapping flushes")
	}

	got := readCopyTestRows(t, buf.Bytes(), 5000)
	if len(got) != 5000 {
		t.Fatalf("read %d rows, want 5000", len(got))
	}
	for i := range got {
		if got[i].ID != int64(i) {
			t.Fatalf("row %d has id %d, want %d", i, got[i].ID, i)
		}
	}
}

// TestSortingWriterDropDuplicatedRows verifies dedup still applies through the
// WriteRowGroup-based close path, for both overlapping and non-overlapping
// flushes.
func TestSortingWriterDropDuplicatedRows(t *testing.T) {
	var buf bytes.Buffer
	sw := NewSortingWriter[copyTestRow](&buf, 4,
		SortingWriterConfig(SortingColumns(Ascending("id")), DropDuplicatedRows(true)))
	// Duplicates within a flush and across flushes (flush size 4).
	ids := []int64{3, 1, 2, 3, 3, 4, 5, 5, 6, 7, 8, 8}
	rows := make([]copyTestRow, len(ids))
	for i, id := range ids {
		rows[i] = copyTestRow{ID: id, Name: "x", Val: float64(id)}
	}
	if _, err := sw.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}

	got := readCopyTestRows(t, buf.Bytes(), len(ids))
	want := []int64{1, 2, 3, 4, 5, 6, 7, 8}
	if len(got) != len(want) {
		t.Fatalf("read %d rows, want %d deduplicated", len(got), len(want))
	}
	for i, id := range want {
		if got[i].ID != id {
			t.Fatalf("row %d has id %d, want %d", i, got[i].ID, id)
		}
	}
}

// TestWriteRowGroupCopyBloomFilter verifies that a writer configured with a
// bloom filter still takes the verbatim copy path when the source chunk carries
// an equivalent filter, that the copied filter works in the output file, and
// that mismatched or absent source filters demote to a rebuild.
func TestWriteRowGroupCopyBloomFilter(t *testing.T) {
	rows := makeCopyTestRows(1000)
	filter10 := SplitBlockFilter(10, "id")

	rewrite := func(src *File, opts ...WriterOption) (*File, int64, int64) {
		beforeCopy, beforeL3 := copyPathCounter.Load(), reencodePathCounter.Load()
		var dst bytes.Buffer
		w := NewGenericWriter[copyTestRow](&dst, opts...)
		for _, rg := range src.RowGroups() {
			if _, err := w.WriteRowGroup(rg); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		out, err := OpenFile(bytes.NewReader(dst.Bytes()), int64(dst.Len()))
		if err != nil {
			t.Fatal(err)
		}
		return out, copyPathCounter.Load() - beforeCopy, reencodePathCounter.Load() - beforeL3
	}

	checkFilter := func(t *testing.T, out *File) {
		t.Helper()
		bf := out.RowGroups()[0].ColumnChunks()[0].BloomFilter()
		if bf == nil {
			t.Fatal("output column has no bloom filter")
		}
		for _, id := range []int64{0, 1, 500, 999} {
			ok, err := bf.Check(ValueOf(id))
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				t.Fatalf("bloom filter misses present value %d", id)
			}
		}
		misses := 0
		for id := int64(10_000); id < 10_100; id++ {
			ok, err := bf.Check(ValueOf(id))
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				misses++
			}
		}
		if misses == 0 {
			t.Fatal("bloom filter matches every absent value; likely bogus")
		}
	}

	t.Run("matching_filter_copies", func(t *testing.T) {
		src := writeCopyTestFile(t, rows, BloomFilters(filter10))
		out, copied, _ := rewrite(src, BloomFilters(filter10))
		if copied == 0 {
			t.Fatal("expected verbatim copy with matching source bloom filter")
		}
		checkFilter(t, out)
	})

	t.Run("missing_source_filter_demotes", func(t *testing.T) {
		src := writeCopyTestFile(t, rows) // no filter in source
		out, copied, l3 := rewrite(src, BloomFilters(filter10))
		if copied != 0 {
			t.Fatalf("expected demotion when source lacks a bloom filter, %d chunks copied", copied)
		}
		if l3 == 0 {
			t.Fatal("expected L3 rebuild when source lacks a bloom filter")
		}
		checkFilter(t, out)
	})

	t.Run("different_bits_per_value_demotes", func(t *testing.T) {
		src := writeCopyTestFile(t, rows, BloomFilters(SplitBlockFilter(2, "id")))
		out, copied, l3 := rewrite(src, BloomFilters(filter10))
		if copied != 0 {
			t.Fatalf("expected demotion on bits-per-value mismatch, %d chunks copied", copied)
		}
		if l3 == 0 {
			t.Fatal("expected L3 rebuild on bits-per-value mismatch")
		}
		checkFilter(t, out)
	})

	// Few distinct ids, so that folding shrinks the source filter.
	foldedRows := makeCopyTestRows(1000)
	for i := range foldedRows {
		foldedRows[i].ID = int64(i % 10)
	}
	checkFoldedFilter := func(t *testing.T, out *File, wantSize int64) {
		t.Helper()
		bf := out.RowGroups()[0].ColumnChunks()[0].BloomFilter()
		if bf == nil {
			t.Fatal("output column has no bloom filter")
		}
		if bf.Size() != wantSize {
			t.Fatalf("output bloom filter has the wrong size: want=%d got=%d", wantSize, bf.Size())
		}
		for id := range int64(10) {
			if ok, err := bf.Check(ValueOf(id)); err != nil {
				t.Fatal(err)
			} else if !ok {
				t.Fatalf("bloom filter misses present value %d", id)
			}
		}
	}

	t.Run("folded_filter_copies", func(t *testing.T) {
		filter := FoldingSplitBlockFilter(10, "id")
		src := writeCopyTestFile(t, foldedRows, BloomFilters(filter))
		srcSize := src.RowGroups()[0].ColumnChunks()[0].BloomFilter().Size()
		if srcSize >= int64(filter.Size(int64(len(foldedRows)))) {
			t.Fatalf("source bloom filter was not folded: %d bytes", srcSize)
		}
		out, copied, _ := rewrite(src, BloomFilters(filter))
		if copied == 0 {
			t.Fatal("expected verbatim copy with matching folded source bloom filter")
		}
		checkFoldedFilter(t, out, srcSize)
	})

	t.Run("folded_different_bits_per_value_demotes", func(t *testing.T) {
		// With only a few distinct values, both filters fold down to the same
		// single block, so use enough of them for the folded sizes to differ.
		rows := makeCopyTestRows(1000)
		for i := range rows {
			rows[i].ID = int64(i % 200)
		}
		src := writeCopyTestFile(t, rows, BloomFilters(FoldingSplitBlockFilter(4, "id")))
		filter := FoldingSplitBlockFilter(20, "id")
		out, copied, l3 := rewrite(src, BloomFilters(filter))
		if copied != 0 {
			t.Fatalf("expected demotion on bits per value mismatch, %d chunks copied", copied)
		}
		if l3 == 0 {
			t.Fatal("expected L3 rebuild on bits per value mismatch")
		}
		// The rebuilt filter must be the one the writer folds on its own.
		rebuilt := writeCopyTestFile(t, rows, BloomFilters(filter))
		checkFoldedFilter(t, out, rebuilt.RowGroups()[0].ColumnChunks()[0].BloomFilter().Size())
	})
}

// TestWriteRowGroupBufferUsesL3 verifies that writing an in-memory
// parquet.Buffer through WriteRowGroup takes the L3 column-oriented path
// (buffers are columnar and order-consistent across columns) and produces the
// same data as the row-oriented path, including optional columns.
func TestWriteRowGroupBufferUsesL3(t *testing.T) {
	type optRow struct {
		ID   int64    `parquet:"id"`
		Name string   `parquet:"name,dict"`
		Opt  *float64 `parquet:"opt,optional"`
	}

	rows := make([]optRow, 500)
	for i := range rows {
		rows[i] = optRow{ID: int64(i), Name: fmt.Sprintf("n%d", i%7)}
		if i%3 != 0 {
			v := float64(i) * 0.5
			rows[i].Opt = &v
		}
	}

	write := func(l3 bool) []byte {
		defer func(prev bool) { disableWriteReencode = prev }(disableWriteReencode)
		disableWriteReencode = !l3

		buffer := NewGenericBuffer[optRow]()
		if _, err := buffer.Write(rows); err != nil {
			t.Fatal(err)
		}
		var dst bytes.Buffer
		w := NewGenericWriter[optRow](&dst)
		before := reencodePathCounter.Load()
		if _, err := w.WriteRowGroup(buffer); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if fired := reencodePathCounter.Load() > before; fired != l3 {
			t.Fatalf("L3 fired=%v, want %v", fired, l3)
		}
		return dst.Bytes()
	}

	l3Out := write(true)
	rowOut := write(false)

	readAll := func(b []byte) []optRow {
		r := NewGenericReader[optRow](bytes.NewReader(b))
		defer r.Close()
		out := make([]optRow, len(rows)+1)
		n, _ := r.Read(out)
		return out[:n]
	}

	gotL3 := readAll(l3Out)
	gotRow := readAll(rowOut)
	if !reflect.DeepEqual(gotL3, rows) {
		t.Fatal("L3 buffer output differs from source rows")
	}
	if !reflect.DeepEqual(gotL3, gotRow) {
		t.Fatal("L3 buffer output differs from row-path output")
	}
}

// filteringRowGroup simulates an application-defined RowGroup implementation
// whose Rows() adds semantics (here: keeping only even ids) while ColumnChunks
// exposes the unfiltered file chunks. Such implementations must never take the
// chunk-level fast paths.
type filteringRowGroup struct {
	RowGroup
}

func (f *filteringRowGroup) Rows() Rows {
	return &filteringRows{Rows: f.RowGroup.Rows()}
}

type filteringRows struct {
	Rows
}

func (f *filteringRows) ReadRows(rows []Row) (int, error) {
	for {
		n, err := f.Rows.ReadRows(rows)
		kept := 0
		for j := range n {
			if rows[j][0].Int64()%2 == 0 {
				if kept != j {
					// Copy the values rather than the slice header so each slot
					// keeps its own backing array (the reader reuses them).
					rows[kept] = append(rows[kept][:0], rows[j]...)
				}
				kept++
			}
		}
		if kept > 0 || err != nil {
			return kept, err
		}
	}
}

// TestWriteRowGroupCustomImplementationNotBypassed verifies that the fast paths
// are opt-in: an application-defined RowGroup (which cannot implement the
// unexported chunkTransparentMarker) is written through its Rows()
// implementation, preserving whatever semantics it adds.
func TestWriteRowGroupCustomImplementationNotBypassed(t *testing.T) {
	rows := makeCopyTestRows(100) // ids 0..99
	src := writeCopyTestFile(t, rows)

	beforeCopy, beforeL3 := copyPathCounter.Load(), reencodePathCounter.Load()

	var dst bytes.Buffer
	w := NewGenericWriter[copyTestRow](&dst)
	if _, err := w.WriteRowGroup(&filteringRowGroup{RowGroup: src.RowGroups()[0]}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	if copyPathCounter.Load() != beforeCopy || reencodePathCounter.Load() != beforeL3 {
		t.Fatal("custom RowGroup implementation took a chunk-level fast path")
	}

	got := readCopyTestRows(t, dst.Bytes(), len(rows))
	if len(got) != 50 {
		t.Fatalf("filtered output has %d rows, want 50 (custom Rows() semantics bypassed)", len(got))
	}
	for i, r := range got {
		if r.ID != int64(i*2) {
			t.Fatalf("row %d has id %d, want %d", i, r.ID, i*2)
		}
	}
}

func TestWriteRowGroupSortingColumns(t *testing.T) {
	for _, generic := range []bool{false, true} {
		for _, source := range []string{"buffer", "rowbuffer", "copy", "split", "packed"} {
			for _, override := range []bool{false, true} {
				t.Run(fmt.Sprintf("generic=%t/%s/override=%t", generic, source, override), func(t *testing.T) {
					options := []WriterOption{SchemaOf(copyTestRow{})}
					maxRows := int64(DefaultMaxRowsPerRowGroup)
					if source == "split" || source == "rowbuffer" {
						maxRows = 2
					} else if source == "packed" {
						maxRows = 3
					}
					options = append(options, MaxRowsPerRowGroup(maxRows))
					writerSorting := []format.SortingColumn{{ColumnIdx: 1, Descending: true}, {ColumnIdx: 0}}
					if override {
						options = append(options, SortingWriterConfig(SortingColumns(Descending("name"), Ascending("id"))))
					}
					var writer interface {
						RowGroupWriter
						Reset(io.Writer)
						Close() error
					}
					if generic {
						writer = NewGenericWriter[copyTestRow](nil, options...)
					} else {
						writer = NewWriter(nil, options...)
					}

					for _, test := range []struct {
						columns []SortingColumn
						want    []format.SortingColumn
					}{
						{[]SortingColumn{Ascending("id")}, []format.SortingColumn{{ColumnIdx: 0}}},
						{[]SortingColumn{NullsFirst(Descending("val")), Ascending("id")}, []format.SortingColumn{{ColumnIdx: 2, Descending: true, NullsFirst: true}, {ColumnIdx: 0}}},
						{[]SortingColumn{Ascending("name"), Descending("val"), NullsFirst(Ascending("id"))}, []format.SortingColumn{{ColumnIdx: 1}, {ColumnIdx: 2, Descending: true}, {ColumnIdx: 0, NullsFirst: true}}},
						{},
						{[]SortingColumn{Descending("id")}, []format.SortingColumn{{ColumnIdx: 0, Descending: true}}},
					} {
						buffer := NewGenericBuffer[copyTestRow](SortingRowGroupConfig(SortingColumns(test.columns...)))
						if _, err := buffer.Write(makeCopyTestRows(5)); err != nil {
							t.Fatal(err)
						}
						sort.Sort(buffer)
						rows := make([]copyTestRow, buffer.NumRows())
						reader := NewGenericRowGroupReader[copyTestRow](buffer)
						if n, err := reader.Read(rows); n != len(rows) || (err != nil && err != io.EOF) {
							t.Fatalf("reading source: %d rows, %v", n, err)
						}
						if err := reader.Close(); err != nil {
							t.Fatal(err)
						}
						var input RowGroup = buffer
						if source == "rowbuffer" {
							rowBuffer := NewRowBuffer[copyTestRow](SortingRowGroupConfig(SortingColumns(test.columns...)))
							if _, err := rowBuffer.Write(rows); err != nil {
								t.Fatal(err)
							}
							// The rows were copied already sorted. SortingColumns
							// reports that order only after a sort of this buffer.
							sort.Sort(rowBuffer)
							input = rowBuffer
						} else if source == "copy" || source == "split" {
							input = writeCopyTestFile(t, rows, SortingWriterConfig(SortingColumns(test.columns...))).RowGroups()[0]
						} else if source == "packed" {
							var groups []RowGroup
							for _, part := range [][]copyTestRow{rows[:1], rows[1:3], rows[3:]} {
								groups = append(groups, writeCopyTestFile(t, part, SortingWriterConfig(SortingColumns(test.columns...))).RowGroups()...)
							}
							var err error
							input, err = MergeRowGroups(groups, SortingRowGroupConfig(SortingColumns(test.columns...)))
							if err != nil {
								t.Fatal(err)
							}
						}

						var output bytes.Buffer
						writer.Reset(&output)
						if _, err := writer.WriteRowGroup(input); err != nil {
							t.Fatal(err)
						}
						if err := writer.Close(); err != nil {
							t.Fatal(err)
						}
						out, err := OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
						if err != nil {
							t.Fatal(err)
						}
						want := test.want
						if override {
							want = writerSorting
						}
						for i, group := range out.Metadata().RowGroups {
							if got := group.SortingColumns; !slices.Equal(got, want) {
								t.Errorf("source %v: row group %d: sorting columns = %+v, want %+v", test.columns, i, got, want)
							}
							if group.NumRows > maxRows {
								t.Errorf("row group has %d rows, limit %d", group.NumRows, maxRows)
							}
						}
						if got := readCopyTestRows(t, output.Bytes(), len(rows)); !slices.Equal(got, rows) {
							t.Errorf("rows = %v, want %v", got, rows)
						}
					}
				})
			}
		}
	}
}

func TestWriteRowGroupMissingSortingColumn(t *testing.T) {
	type row struct {
		Nested struct {
			Value int `parquet:"value"`
		} `parquet:"nested"`
	}
	buffer := NewGenericBuffer[row](SortingRowGroupConfig(SortingColumns(
		Ascending("missing"), Ascending("nested"), NullsFirst(Descending("nested", "value")), Ascending(),
	)))
	if _, err := buffer.Write([]row{{}}); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	writer := NewGenericWriter[row](&output)
	if _, err := writer.WriteRowGroup(buffer); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
	if err != nil {
		t.Fatal(err)
	}
	want := []format.SortingColumn{{ColumnIdx: 0, Descending: true, NullsFirst: true}}
	if got := out.Metadata().RowGroups[0].SortingColumns; !slices.Equal(got, want) {
		t.Errorf("sorting columns = %+v, want %+v", got, want)
	}
}

type statsCopyRow struct {
	ID   int64   `parquet:"id"`
	Name string  `parquet:"name,dict"`
	Note *string `parquet:"note,optional"` // always null
}

// statsLayout captures the statistics-related layout of a column chunk: what
// the page headers, column index, and chunk metadata record.
type statsLayout struct {
	PageStats      format.Statistics // first data page header
	HasColumnIndex bool
	IndexBounds    bool // column index has bounds for a non-null page
	ChunkStats     format.Statistics
}

// dataPageStatistics decodes the data page header at offset in data and
// returns its statistics.
func dataPageStatistics(t *testing.T, data []byte, offset int64) format.Statistics {
	t.Helper()
	var header format.PageHeader
	section := io.NewSectionReader(bytes.NewReader(data), offset, int64(len(data))-offset)
	if err := thrift.NewDecoder((&thrift.CompactProtocol{}).NewReader(section)).Decode(&header); err != nil {
		t.Fatal(err)
	}
	switch {
	case header.DataPageHeader.Valid:
		return header.DataPageHeader.V.Statistics
	case header.DataPageHeaderV2.Valid:
		return header.DataPageHeaderV2.V.Statistics
	}
	t.Fatalf("page at offset %d is a %v page, not a data page", offset, header.Type)
	return format.Statistics{}
}

func statsLayouts(t *testing.T, data []byte) []statsLayout {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(f.RowGroups()); n != 1 {
		t.Fatalf("expected 1 row group, got %d", n)
	}
	var layouts []statsLayout
	for _, cc := range f.RowGroups()[0].ColumnChunks() {
		fc := cc.(*FileColumnChunk)
		meta := &fc.chunk.MetaData
		l := statsLayout{
			PageStats:  dataPageStatistics(t, data, meta.DataPageOffset),
			ChunkStats: meta.Statistics,
		}
		if ci, err := fc.ColumnIndex(); err == nil {
			l.HasColumnIndex = true
			for i := range ci.NumPages() {
				if !ci.NullPage(i) && len(ci.MinValue(i).Bytes()) > 0 {
					l.IndexBounds = true
				}
			}
		}
		layouts = append(layouts, l)
	}
	return layouts
}

// TestWriteRowGroupCopyHonorsStatisticsConfig verifies that the L0 copy path
// fires when the source chunks' page statistics and bounds were written with
// the same configuration as the writer (including skipped statistics), demotes
// when they differ, and in every case produces the same statistics layout as
// writing the rows directly with the writer's configuration.
func TestWriteRowGroupCopyHonorsStatisticsConfig(t *testing.T) {
	rows := make([]statsCopyRow, 300)
	for i := range rows {
		rows[i] = statsCopyRow{ID: int64(i), Name: fmt.Sprintf("name-%d", i%7)}
	}
	write := func(t *testing.T, opts ...WriterOption) []byte {
		t.Helper()
		var buf bytes.Buffer
		w := NewGenericWriter[statsCopyRow](&buf, opts...)
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}

	const numColumns = 3
	none := []WriterOption{}
	tests := []struct {
		name   string
		src    []WriterOption
		dst    []WriterOption
		wantL0 bool
	}{
		{"default", none, none, true},
		{"both skip page statistics", []WriterOption{SkipPageStatistics("name")}, []WriterOption{SkipPageStatistics("name")}, true},
		{"both disable page statistics", []WriterOption{DataPageStatistics(false)}, []WriterOption{DataPageStatistics(false)}, true},
		{"both skip page bounds", []WriterOption{SkipPageBounds("name")}, []WriterOption{SkipPageBounds("name")}, true},
		{"both skip bounds and statistics",
			[]WriterOption{SkipPageBounds("id"), SkipPageStatistics("id")},
			[]WriterOption{SkipPageBounds("id"), SkipPageStatistics("id")}, true},
		{"both deprecated statistics", []WriterOption{DeprecatedDataPageStatistics(true)}, []WriterOption{DeprecatedDataPageStatistics(true)}, true},
		{"deprecated statistics only in source", []WriterOption{DeprecatedDataPageStatistics(true)}, none, true},
		{"deprecated statistics only in writer", none, []WriterOption{DeprecatedDataPageStatistics(true)}, true},
		// An all-null column has no bounds either way, so skipping them is moot.
		{"skip bounds of all-null column in source", []WriterOption{SkipPageBounds("note")}, none, true},
		{"skip bounds of all-null column in writer", none, []WriterOption{SkipPageBounds("note")}, true},
		// The all-null BYTE_ARRAY column has no unencoded bytes, so only the
		// data page v2 null count shows that its statistics were skipped.
		{"both skip statistics of all-null column", []WriterOption{SkipPageStatistics("note")}, []WriterOption{SkipPageStatistics("note")}, true},

		{"skip page statistics only in source", []WriterOption{SkipPageStatistics("name")}, none, false},
		{"skip page statistics only in writer", none, []WriterOption{SkipPageStatistics("name")}, false},
		{"skip different page statistics", []WriterOption{SkipPageStatistics("name")}, []WriterOption{SkipPageStatistics("id")}, false},
		{"disable page statistics only in source", []WriterOption{DataPageStatistics(false)}, none, false},
		{"disable page statistics only in writer", none, []WriterOption{DataPageStatistics(false)}, false},
		{"skip page bounds only in source", []WriterOption{SkipPageBounds("name")}, none, false},
		{"skip page bounds only in writer", none, []WriterOption{SkipPageBounds("name")}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srcData := write(t, tt.src...)
			src, err := OpenFile(bytes.NewReader(srcData), int64(len(srcData)))
			if err != nil {
				t.Fatal(err)
			}

			before := copyPathCounter.Load()
			var out bytes.Buffer
			w := NewGenericWriter[statsCopyRow](&out, tt.dst...)
			if _, err := w.WriteRowGroup(src.RowGroups()[0]); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			copied := copyPathCounter.Load() - before
			wantCopied := int64(0)
			if tt.wantL0 {
				wantCopied = numColumns
			}
			if copied != wantCopied {
				t.Fatalf("copied %d column chunks, want %d", copied, wantCopied)
			}

			got := statsLayouts(t, out.Bytes())
			want := statsLayouts(t, write(t, tt.dst...))
			if !reflect.DeepEqual(got, want) {
				for i := range got {
					if !reflect.DeepEqual(got[i], want[i]) {
						t.Errorf("column %d statistics layout:\n got: %+v\nwant: %+v", i, got[i], want[i])
					}
				}
			}

			gotRows := make([]statsCopyRow, len(rows)+1)
			r := NewGenericReader[statsCopyRow](bytes.NewReader(out.Bytes()))
			n, _ := r.Read(gotRows)
			r.Close()
			if !reflect.DeepEqual(gotRows[:n], rows) {
				t.Fatalf("rows differ after copy: read %d rows", n)
			}
		})
	}
}

// TestWriteRowGroupCopyAmbiguousPageStatistics verifies that a source whose
// first data page header has all-zero statistics because the page holds only
// empty strings (while later pages carry min/max values) is not copied into a
// writer configured to skip page statistics, which would retain the later
// pages' statistics.
func TestWriteRowGroupCopyAmbiguousPageStatistics(t *testing.T) {
	t.Run("source records statistics", func(t *testing.T) { testWriteRowGroupCopyAmbiguousPageStatistics(t, false) })
	// With statistics skipped on both sides the copy would be correct, but the
	// first header cannot be told apart from the case above, so it demotes too.
	t.Run("source skips statistics", func(t *testing.T) { testWriteRowGroupCopyAmbiguousPageStatistics(t, true) })
}

func testWriteRowGroupCopyAmbiguousPageStatistics(t *testing.T, srcSkips bool) {
	type row struct {
		S string `parquet:"s"`
	}
	rows := make([]row, 2000)
	for i := 100; i < len(rows); i++ {
		rows[i].S = "secret"
	}

	srcOpts := []WriterOption{PageBufferSize(64)}
	if srcSkips {
		srcOpts = append(srcOpts, SkipPageStatistics("s"))
	}
	var srcBuf bytes.Buffer
	sw := NewGenericWriter[row](&srcBuf, srcOpts...)
	if _, err := sw.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}
	src, err := OpenFile(bytes.NewReader(srcBuf.Bytes()), int64(srcBuf.Len()))
	if err != nil {
		t.Fatal(err)
	}

	before := copyPathCounter.Load()
	var out bytes.Buffer
	w := NewGenericWriter[row](&out, SkipPageStatistics("s"), PageBufferSize(64))
	if _, err := w.WriteRowGroup(src.RowGroups()[0]); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if copied := copyPathCounter.Load() - before; copied != 0 {
		t.Fatalf("copied %d column chunks, want 0", copied)
	}

	f, err := OpenFile(bytes.NewReader(out.Bytes()), int64(out.Len()))
	if err != nil {
		t.Fatal(err)
	}
	fc := f.RowGroups()[0].ColumnChunks()[0].(*FileColumnChunk)
	oi, err := fc.OffsetIndex()
	if err != nil {
		t.Fatal(err)
	}
	locations := oi.(*FileOffsetIndex).index.PageLocations
	if len(locations) < 2 {
		t.Fatalf("expected multiple pages, got %d", len(locations))
	}
	for i, loc := range locations {
		if stats := dataPageStatistics(t, out.Bytes(), loc.Offset); stats.MinValue != nil || stats.MaxValue != nil || stats.Min != nil || stats.Max != nil {
			t.Fatalf("page %d header retains statistics skipped by the writer: %+v", i, stats)
		}
	}
}

// Fields are in alphabetical order because MergeRowGroups orders the merged
// schema's fields by name.
type skipBoundsRow struct {
	Blob string  `parquet:"blob"`
	ID   int64   `parquet:"id"`
	Note *string `parquet:"note,optional"` // mix of null and non-null pages
}

func makeSkipBoundsRows(start, n int) []skipBoundsRow {
	rows := make([]skipBoundsRow, n)
	for i := range rows {
		id := start + i
		rows[i] = skipBoundsRow{ID: int64(id), Blob: fmt.Sprintf("<html>%d</html>", id)}
		if (i/100)%2 == 1 {
			note := fmt.Sprintf("note-%d", id)
			rows[i].Note = &note
		}
	}
	return rows
}

// TestWriteRowGroupCopySkipPageBounds verifies that row groups written with
// SkipPageBounds (optionally with SkipPageStatistics) on some columns take the
// L0 copy path when the writer skips the same bounds and statistics, both for direct WriteRowGroup calls and for merges of
// non-overlapping files, and that the output matches a direct write with the
// writer's configuration.
func TestWriteRowGroupCopySkipPageBounds(t *testing.T) {
	base := []WriterOption{
		SkipPageBounds("blob"),
		SkipPageBounds("note"),
		PageBufferSize(512), // many pages per chunk
		SortingWriterConfig(SortingColumns(Ascending("id"))),
	}
	t.Run("bounds", func(t *testing.T) { testWriteRowGroupCopySkipPageBounds(t, base) })
	// The note column starts with an all-null page, exercising detection of
	// skipped page statistics through the data page v2 null count; blob and id
	// exercise the offset index and physical type checks.
	t.Run("bounds and statistics", func(t *testing.T) {
		testWriteRowGroupCopySkipPageBounds(t, append(slices.Clone(base),
			SkipPageStatistics("blob"), SkipPageStatistics("note"), SkipPageStatistics("id")))
	})
}

func testWriteRowGroupCopySkipPageBounds(t *testing.T, opts []WriterOption) {
	write := func(t *testing.T, rows []skipBoundsRow) []byte {
		t.Helper()
		var buf bytes.Buffer
		w := NewGenericWriter[skipBoundsRow](&buf, opts...)
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	open := func(t *testing.T, data []byte) *File {
		t.Helper()
		f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	readRows := func(t *testing.T, data []byte, n int) []skipBoundsRow {
		t.Helper()
		got := make([]skipBoundsRow, n+1)
		r := NewGenericReader[skipBoundsRow](bytes.NewReader(data))
		defer r.Close()
		m, _ := r.Read(got)
		return got[:m]
	}

	t.Run("row group", func(t *testing.T) {
		rows := makeSkipBoundsRows(0, 1000)
		src := open(t, write(t, rows))

		before := copyPathCounter.Load()
		var out bytes.Buffer
		w := NewGenericWriter[skipBoundsRow](&out, opts...)
		if _, err := w.WriteRowGroup(src.RowGroups()[0]); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if copied := copyPathCounter.Load() - before; copied != 3 {
			t.Fatalf("copied %d column chunks, want 3", copied)
		}

		got := statsLayouts(t, out.Bytes())
		want := statsLayouts(t, write(t, rows))
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("statistics layout differs from a direct write:\n got: %+v\nwant: %+v", got, want)
		}
		for _, i := range []int{0, 2} { // blob and note
			if got[i].HasColumnIndex || got[i].ChunkStats.MinValue != nil || got[i].ChunkStats.MaxValue != nil {
				t.Fatalf("column %d retains bounds skipped by the writer: %+v", i, got[i])
			}
		}
		if !reflect.DeepEqual(readRows(t, out.Bytes(), len(rows)), rows) {
			t.Fatal("rows differ after copy")
		}
	})

	t.Run("merge", func(t *testing.T) {
		first := makeSkipBoundsRows(0, 500)
		second := makeSkipBoundsRows(1000, 500)
		f1 := open(t, write(t, first))
		f2 := open(t, write(t, second))
		merged, err := MergeRowGroups(
			[]RowGroup{f1.RowGroups()[0], f2.RowGroups()[0]},
			SortingRowGroupConfig(SortingColumns(Ascending("id"))),
		)
		if err != nil {
			t.Fatal(err)
		}

		before := copyPathCounter.Load()
		var out bytes.Buffer
		w := NewGenericWriter[skipBoundsRow](&out, append(slices.Clone(opts), MaxRowsPerRowGroup(500))...)
		if _, err := w.WriteRowGroup(merged); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if copied := copyPathCounter.Load() - before; copied != 6 {
			t.Fatalf("copied %d column chunks, want 6", copied)
		}
		if !reflect.DeepEqual(readRows(t, out.Bytes(), 1000), slices.Concat(first, second)) {
			t.Fatal("merged rows differ")
		}
	})
}
