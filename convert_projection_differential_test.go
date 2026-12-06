package parquet

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
)

// denseLayoutConversion hides *conversion. ConvertRowGroup compacts only a
// standard *conversion, so this wrapper is the dense reader the compact path
// is checked against.
type denseLayoutConversion struct{ Conversion }

// projectionNested is the nested group used by projectionRow. Optional,
// repeated, and repeated-nested leaves all have to survive a sparse read.
type projectionNested struct {
	X *int64
	Y []string
}

// projectionRow is wide enough that a projection of at most two source fields
// is sparse: the compact reader drops unused column chunks only when the
// source has more than twice as many leaves as the target.
type projectionRow struct {
	A int64
	B *string
	C []int32
	D map[string]int64
	E projectionNested
	F *projectionNested
	G float64
	H []projectionNested
	I bool
	J *int32
}

// projectionSubset is a struct projection of projectionRow. GenericReader,
// CopyRows, and MergeRowGroups are checked against these fields.
type projectionSubset struct {
	B *string
	H []projectionNested
}

const projectionPageBytes = 512

func TestConvertRowGroupCompactMatchesDense(t *testing.T) {
	for _, test := range []struct {
		name   string
		rows   int
		random int
	}{
		{name: "zero", rows: 0, random: 8},
		{name: "one", rows: 1, random: 8},
		{name: "few", rows: 5, random: 8},
		{name: "many", rows: 256, random: 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := makeProjectionRows(rand.New(rand.NewPCG(uint64(test.rows)+7, 1)), test.rows)
			file := writeProjectionFile(t, data)
			group := projectionRowGroup(t, file, test.rows)
			if test.rows >= 100 {
				pages := columnPageCount(t, group.ColumnChunks()[0])
				if pages < 2 {
					t.Fatalf("column 0 has %d pages with PageBufferSize %d, want rows split across pages", pages, projectionPageBytes)
				}
			}
			schema := group.Schema()
			fields := schema.Fields()
			if cols := len(schema.Columns()); cols <= 12 {
				t.Fatalf("source schema has %d leaf columns, want more than 12 so two fields plus missing columns stay sparse", cols)
			}

			rng := rand.New(rand.NewPCG(uint64(test.rows)+11, 0x855))
			projections := fixedSparseProjections(fields)
			for range test.random {
				projections = append(projections, randomSparseProjection(rng, fields))
			}
			batches := []int{1, 8, 1024}
			for _, targetFields := range projections {
				target := NewSchema("target", targetFields)
				name := projectionFieldNames(targetFields)
				conv, err := Convert(target, schema)
				if err != nil {
					t.Fatalf("projection %s: %v", name, err)
				}
				assertDenseLayout(t, group, conv)
				assertCompactLayout(t, group, conv)
				mapping := projectionColumnMapping(conv, target)

				for _, batch := range batches {
					seeks := projectionSeeks(rng, group.NumRows())
					for _, seek := range seeks {
						want, err := readConvertedRows(group, denseLayoutConversion{conv}, batch, seek)
						if err != nil {
							t.Fatalf("dense read projection=%s batch=%d seek=%d: %v", name, batch, seek, err)
						}
						got, err := readConvertedRows(group, conv, batch, seek)
						if err != nil {
							t.Fatalf("compact read projection=%s batch=%d seek=%d: %v", name, batch, seek, err)
						}
						if i := rowsDiffer(want, got); i >= 0 {
							t.Fatalf("projection=%s batch=%d seek=%d: got %d rows, want %d, mismatch at %d\ngot  %s\nwant %s",
								name, batch, seek, len(got), len(want), i, previewRow(got, i), previewRow(want, i))
						}
					}
				}

				// Public Convert sees the full source layout. After compact
				// readers have used this conversion, that call has to match
				// the dense reader and a conversion that never compacted.
				full, err := readGroupRows(group, 64, 0)
				if err != nil {
					t.Fatalf("projection %s: read source rows: %v", name, err)
				}
				legacy, err := readConvertedRows(group, denseLayoutConversion{conv}, 64, 0)
				if err != nil {
					t.Fatalf("projection %s: dense read: %v", name, err)
				}
				fresh, err := Convert(target, schema)
				if err != nil {
					t.Fatalf("projection %s: fresh conversion: %v", name, err)
				}
				direct := cloneRows(full)
				wrapped := cloneRows(full)
				untouched := cloneRows(full)
				if n, err := conv.Convert(direct); err != nil || n != len(direct) {
					t.Fatalf("projection %s: Convert = %d, %v", name, n, err)
				}
				if n, err := (denseLayoutConversion{conv}).Convert(wrapped); err != nil || n != len(wrapped) {
					t.Fatalf("projection %s: wrapped Convert = %d, %v", name, n, err)
				}
				if n, err := fresh.Convert(untouched); err != nil || n != len(untouched) {
					t.Fatalf("projection %s: fresh Convert = %d, %v", name, n, err)
				}
				if i := rowsDiffer(legacy, direct); i >= 0 {
					t.Fatalf("projection %s: public Convert differs from dense reader at %d\ngot  %s\nwant %s",
						name, i, previewRow(direct, i), previewRow(legacy, i))
				}
				if i := rowsDiffer(direct, wrapped); i >= 0 {
					t.Fatalf("projection %s: public Convert differs from wrapped Convert at %d\ngot  %s\nwant %s",
						name, i, previewRow(direct, i), previewRow(wrapped, i))
				}
				if i := rowsDiffer(direct, untouched); i >= 0 {
					t.Fatalf("projection %s: public Convert differs from a fresh conversion at %d\ngot  %s\nwant %s",
						name, i, previewRow(direct, i), previewRow(untouched, i))
				}
				for i, want := range mapping {
					if got := conv.Column(i); got != want {
						t.Fatalf("projection %s: Column(%d) = %d after compact reads, want %d", name, i, got, want)
					}
				}
			}
		})
	}
}

func TestConvertRowGroupCompactConcurrent(t *testing.T) {
	const rows = 400
	data := makeProjectionRows(rand.New(rand.NewPCG(3, 9)), rows)
	file := writeProjectionFile(t, data)
	group := projectionRowGroup(t, file, rows)
	schema := group.Schema()
	fields := schema.Fields()
	byName := fieldsByName(fields)
	target := NewSchema("target", Group{
		"B": byName["B"],
		"H": byName["H"],
	})
	conv, err := Convert(target, schema)
	if err != nil {
		t.Fatal(err)
	}
	assertCompactLayout(t, group, conv)

	want, err := readConvertedRows(group, denseLayoutConversion{conv}, 33, 0)
	if err != nil {
		t.Fatal(err)
	}
	full, err := readGroupRows(group, 64, 0)
	if err != nil {
		t.Fatal(err)
	}
	wantFull := cloneRows(full)
	if n, err := (denseLayoutConversion{conv}).Convert(wantFull); err != nil || n != len(wantFull) {
		t.Fatalf("wrapped Convert = %d, %v", n, err)
	}

	var wg sync.WaitGroup
	var once sync.Once
	var mismatch error
	record := func(err error) {
		if err != nil {
			once.Do(func() { mismatch = err })
		}
	}
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := range 12 {
				if (i+j)%2 == 0 {
					got, err := readConvertedRows(group, conv, 1+i, 0)
					if err != nil {
						record(fmt.Errorf("compact reader: %w", err))
						return
					}
					if rowsDiffer(want, got) >= 0 {
						record(errors.New("concurrent compact reader mismatch"))
						return
					}
					continue
				}
				got := cloneRows(full)
				n, err := conv.Convert(got)
				if err != nil || n != len(got) {
					record(fmt.Errorf("public Convert = %d, %v", n, err))
					return
				}
				if rowsDiffer(wantFull, got) >= 0 {
					record(errors.New("concurrent public Convert mismatch"))
					return
				}
			}
		}(i)
	}
	wg.Wait()
	if mismatch != nil {
		t.Fatal(mismatch)
	}
}

func TestConvertRowGroupCompactSubset(t *testing.T) {
	for _, rows := range []int{0, 1, 300} {
		t.Run(fmt.Sprintf("rows=%d", rows), func(t *testing.T) {
			data := makeProjectionRows(rand.New(rand.NewPCG(uint64(rows)+5, 4)), rows)
			file := writeProjectionFile(t, data)
			group := projectionRowGroup(t, file, rows)
			target := SchemaOf(new(projectionSubset))

			reader := NewGenericReader[projectionSubset](file)
			defer reader.Close()
			got := readAllValues(t, reader.Read)
			if len(got) != rows {
				t.Fatalf("GenericReader read %d rows, want %d", len(got), rows)
			}
			for i := range data {
				if !sameSubset(got[i], data[i]) {
					t.Fatalf("row %d: got %#v, want B=%v H=%#v", i, got[i], data[i].B, data[i].H)
				}
			}
			if rows == 0 {
				if err := reader.SeekToRow(0); err != nil {
					t.Fatal(err)
				}
				n, err := reader.Read(make([]projectionSubset, 1))
				if n != 0 || !errors.Is(err, io.EOF) {
					t.Fatalf("read after seek on empty file = %d, %v", n, err)
				}
			} else {
				seek := rows / 2
				if err := reader.SeekToRow(int64(seek)); err != nil {
					t.Fatal(err)
				}
				buf := make([]projectionSubset, 5)
				n, err := reader.Read(buf)
				wantN := min(5, rows-seek)
				if n != wantN || (err != nil && !errors.Is(err, io.EOF)) {
					t.Fatalf("read after seek = %d, %v, want %d rows", n, err, wantN)
				}
				for i := range n {
					if !sameSubset(buf[i], data[seek+i]) {
						t.Fatalf("row %d after seek: got %#v, want B=%v H=%#v", seek+i, buf[i], data[seek+i].B, data[seek+i].H)
					}
				}
			}

			conv, err := Convert(target, file.Schema())
			if err != nil {
				t.Fatal(err)
			}
			dst := NewBuffer(target)
			src := ConvertRowGroup(group, conv).Rows()
			defer src.Close()
			copied, err := CopyRows(dst, src)
			if err != nil || copied != int64(rows) {
				t.Fatalf("CopyRows = %d, %v", copied, err)
			}
			copyReader := NewGenericRowGroupReader[projectionSubset](dst)
			fromCopy := readAllValues(t, copyReader.Read)
			if err := copyReader.Close(); err != nil {
				t.Fatal(err)
			}
			if len(fromCopy) != rows {
				t.Fatalf("copied buffer has %d rows, want %d", len(fromCopy), rows)
			}
			for i := range data {
				if !sameSubset(fromCopy[i], data[i]) {
					t.Fatalf("copied row %d: got %#v, want B=%v H=%#v", i, fromCopy[i], data[i].B, data[i].H)
				}
			}

			merged, err := MergeRowGroups([]RowGroup{group, group}, target)
			if err != nil {
				t.Fatal(err)
			}
			if merged.NumRows() != int64(2*rows) {
				t.Fatalf("merged rows = %d, want %d", merged.NumRows(), 2*rows)
			}
			mergeReader := NewGenericRowGroupReader[projectionSubset](merged)
			fromMerge := readAllValues(t, mergeReader.Read)
			if err := mergeReader.Close(); err != nil {
				t.Fatal(err)
			}
			if len(fromMerge) != 2*rows {
				t.Fatalf("merged read %d rows, want %d", len(fromMerge), 2*rows)
			}
			for i := range rows {
				if !sameSubset(fromMerge[i], data[i]) || !sameSubset(fromMerge[rows+i], data[i]) {
					t.Fatalf("merged row %d: %#v / %#v, want B=%v H=%#v", i, fromMerge[i], fromMerge[rows+i], data[i].B, data[i].H)
				}
			}
		})
	}
}

func makeProjectionRows(r *rand.Rand, n int) []projectionRow {
	rows := make([]projectionRow, n)
	for i := range rows {
		row := &rows[i]
		row.A = r.Int64N(100)
		if r.IntN(2) == 0 {
			s := fmt.Sprintf("s%d", r.IntN(50))
			row.B = &s
		}
		for k := r.IntN(4); k > 0; k-- {
			row.C = append(row.C, r.Int32N(9))
		}
		if r.IntN(2) == 0 {
			row.D = make(map[string]int64)
			for k := r.IntN(3); k > 0; k-- {
				row.D[fmt.Sprintf("k%d", r.IntN(5))] = r.Int64N(9)
			}
		}
		if r.IntN(2) == 0 {
			v := r.Int64N(9)
			row.E.X = &v
		}
		for k := r.IntN(3); k > 0; k-- {
			row.E.Y = append(row.E.Y, "y")
		}
		if r.IntN(2) == 0 {
			row.F = &projectionNested{Y: []string{"q"}}
		}
		row.G = r.Float64()
		for k := r.IntN(3); k > 0; k-- {
			row.H = append(row.H, projectionNested{Y: []string{"h", "i"}})
		}
		row.I = r.IntN(2) == 0
		if r.IntN(3) == 0 {
			v := r.Int32()
			row.J = &v
		}
	}
	return rows
}

func writeProjectionFile(t *testing.T, rows []projectionRow) *File {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[projectionRow](&buf, PageBufferSize(projectionPageBytes))
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			t.Fatalf("write rows: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	file, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("open file: %v", err)
	}
	return file
}

func projectionRowGroup(t *testing.T, file *File, rows int) RowGroup {
	t.Helper()
	groups := file.RowGroups()
	if rows == 0 {
		if len(groups) != 0 {
			t.Fatalf("empty file has %d row groups", len(groups))
		}
		group := fileRowGroupOf(file)
		if group.NumRows() != 0 {
			t.Fatalf("empty file row group has %d rows", group.NumRows())
		}
		return group
	}
	if len(groups) != 1 || groups[0].NumRows() != int64(rows) {
		t.Fatalf("file has %d row groups, want one group of %d rows", len(groups), rows)
	}
	return groups[0]
}

func fieldsByName(fields []Field) map[string]Field {
	byName := make(map[string]Field, len(fields))
	for _, field := range fields {
		byName[field.Name()] = field
	}
	return byName
}

func fixedSparseProjections(fields []Field) []Group {
	byName := fieldsByName(fields)
	field := func(name string) Node { return byName[name] }
	return []Group{
		{},
		{"A": field("A")},
		{"B": field("B"), "H": field("H")},
		{"D": field("D"), "Zmissing": Optional(Leaf(Int64Type))},
		{"F": field("F"), "J": field("J"), "Zreq": Leaf(Int32Type)},
		{
			"C":        field("C"),
			"E":        field("E"),
			"Zmissing": Optional(Leaf(Int64Type)),
			"Zreq":     Leaf(Int32Type),
		},
	}
}

func randomSparseProjection(r *rand.Rand, fields []Field) Group {
	g := make(Group)
	perm := r.Perm(len(fields))
	for _, i := range perm[:r.IntN(3)] {
		g[fields[i].Name()] = fields[i]
	}
	if r.IntN(3) == 0 {
		g["Zmissing"] = Optional(Leaf(Int64Type))
	}
	if r.IntN(4) == 0 {
		g["Zreq"] = Leaf(Int32Type)
	}
	return g
}

func projectionFieldNames(g Group) string {
	names := make([]string, 0, len(g))
	for name := range g {
		names = append(names, name)
	}
	slices.Sort(names)
	if len(names) == 0 {
		return "empty"
	}
	return strings.Join(names, ",")
}

func projectionSeeks(r *rand.Rand, numRows int64) []int64 {
	if numRows <= 1 {
		return []int64{0}
	}
	return []int64{0, 1 + r.Int64N(numRows-1)}
}

func projectionColumnMapping(conv Conversion, target *Schema) []int {
	mapping := make([]int, numLeafColumnsOf(target))
	for i := range mapping {
		mapping[i] = conv.Column(i)
	}
	return mapping
}

func assertDenseLayout(t *testing.T, group RowGroup, conv Conversion) {
	t.Helper()
	converted := convertedGroupOf(t, ConvertRowGroup(group, denseLayoutConversion{conv}))
	if _, ok := converted.conv.(*conversion); ok {
		t.Fatal("wrapped conversion took the *conversion path")
	}
	masked := maskedColumnsOf(t, converted)
	if len(masked) != len(group.ColumnChunks()) {
		t.Fatalf("wrapped conversion has %d column chunks, source has %d", len(masked), len(group.ColumnChunks()))
	}
}

func assertCompactLayout(t *testing.T, group RowGroup, conv Conversion) {
	t.Helper()
	converted := convertedGroupOf(t, ConvertRowGroup(group, conv))
	masked := maskedColumnsOf(t, converted)
	if len(masked) >= len(group.ColumnChunks()) {
		t.Fatalf("masked row group has %d column chunks, source has %d", len(masked), len(group.ColumnChunks()))
	}
	view, ok := converted.conv.(*conversion)
	if !ok || view.original == nil {
		t.Fatal("compact conversion has no original")
	}
	caller, ok := conv.(*conversion)
	if !ok {
		t.Fatalf("caller conversion is %T", conv)
	}
	if view.original != caller {
		t.Fatal("compact conversion original is not the caller conversion")
	}
	if caller.original != nil {
		t.Fatal("caller conversion was marked as a compact view")
	}
}

func convertedGroupOf(t *testing.T, group RowGroup) *convertedRowGroup {
	t.Helper()
	converted, ok := group.(*convertedRowGroup)
	if !ok {
		t.Fatalf("ConvertRowGroup returned %T", group)
	}
	return converted
}

func maskedColumnsOf(t *testing.T, converted *convertedRowGroup) []ColumnChunk {
	t.Helper()
	masked, ok := converted.rowGroup.(*rowGroup)
	if !ok {
		t.Fatalf("masked row group is %T", converted.rowGroup)
	}
	return masked.columns
}

func columnPageCount(t *testing.T, column ColumnChunk) int {
	t.Helper()
	pages := column.Pages()
	defer pages.Close()
	n := 0
	for {
		_, err := pages.ReadPage()
		if errors.Is(err, io.EOF) {
			return n
		}
		if err != nil {
			t.Fatalf("read page: %v", err)
		}
		n++
	}
}

func readConvertedRows(group RowGroup, conv Conversion, batch int, seek int64) ([]Row, error) {
	return readRows(ConvertRowGroup(group, conv).Rows(), batch, seek)
}

func readGroupRows(group RowGroup, batch int, seek int64) ([]Row, error) {
	return readRows(group.Rows(), batch, seek)
}

func readRows(reader Rows, batch int, seek int64) ([]Row, error) {
	defer reader.Close()
	if batch < 1 {
		return nil, fmt.Errorf("batch size %d", batch)
	}
	if err := reader.SeekToRow(seek); err != nil {
		return nil, fmt.Errorf("seek to %d: %w", seek, err)
	}
	buf := make([]Row, batch)
	var out []Row
	for {
		n, err := reader.ReadRows(buf)
		for _, row := range buf[:n] {
			out = append(out, row.Clone())
		}
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, errors.New("ReadRows made no progress")
		}
	}
}

func cloneRows(rows []Row) []Row {
	out := make([]Row, len(rows))
	for i := range rows {
		out[i] = rows[i].Clone()
	}
	return out
}

func rowsDiffer(want, got []Row) int {
	n := min(len(want), len(got))
	for i := range n {
		if !want[i].Equal(got[i]) {
			return i
		}
	}
	if len(want) != len(got) {
		return n
	}
	return -1
}

func previewRow(rows []Row, i int) string {
	if i < 0 || i >= len(rows) {
		return "<none>"
	}
	row := rows[i]
	limit := min(len(row), 8)
	parts := make([]string, limit)
	for j, value := range row[:limit] {
		parts[j] = fmt.Sprintf("{%s c=%d d=%d r=%d}", value, value.Column(), value.DefinitionLevel(), value.RepetitionLevel())
	}
	if len(row) > limit {
		return strings.Join(parts, " ") + fmt.Sprintf(" ... (%d values)", len(row))
	}
	return strings.Join(parts, " ")
}

func readAllValues[T any](t *testing.T, read func([]T) (int, error)) []T {
	t.Helper()
	var out []T
	buf := make([]T, 32)
	for {
		n, err := read(buf)
		out = append(out, buf[:n]...)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if n == 0 {
			t.Fatal("read made no progress")
		}
	}
}

func sameSubset(got projectionSubset, want projectionRow) bool {
	if !sameStringPtr(got.B, want.B) {
		return false
	}
	return sameNestedSlice(got.H, want.H)
}

func sameNestedSlice(got, want []projectionNested) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if !sameInt64Ptr(got[i].X, want[i].X) || !sameStrings(got[i].Y, want[i].Y) {
			return false
		}
	}
	return true
}

func sameInt64Ptr(got, want *int64) bool {
	if got == nil || want == nil {
		return got == nil && want == nil
	}
	return *got == *want
}

func sameStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
