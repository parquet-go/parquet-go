package parquet_test

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
)

type issue818Row struct {
	Key  string `parquet:"key"`
	Blob string `parquet:"blob"`
}

// TestIssue818 is the report's repro: SkipPageBounds on a BYTE_ARRAY column
// must not publish a column index whose data pages claim every value is "".
func TestIssue818(t *testing.T) {
	rows := []issue818Row{{Key: "a", Blob: "hello"}, {Key: "b", Blob: "world"}}

	t.Run("skipped", func(t *testing.T) {
		f := writeIssue818(t, rows, false, true)
		assertColumnIndexOmitted(t, f, 0, 1)
		stats := f.Metadata().RowGroups[0].Columns[1].MetaData.Statistics
		if stats.MinValue != nil || stats.MaxValue != nil {
			t.Fatalf("blob statistics min=%q max=%q, want none", stats.MinValue, stats.MaxValue)
		}
		key, err := f.RowGroups()[0].ColumnChunks()[0].ColumnIndex()
		if err != nil {
			t.Fatalf("key ColumnIndex: %v", err)
		}
		if got := parquet.Search(key, parquet.ValueOf("b"), parquet.ByteArrayType); got != 0 {
			t.Fatalf("Search(key %q) = %d, want 0", "b", got)
		}
		assertIssue818Rows(t, f, rows)
	})

	t.Run("kept", func(t *testing.T) {
		f := writeIssue818(t, rows, false, false)
		blob, err := f.RowGroups()[0].ColumnChunks()[1].ColumnIndex()
		if err != nil {
			t.Fatalf("blob ColumnIndex: %v", err)
		}
		if blob.NumPages() != 1 || blob.NullPage(0) {
			t.Fatalf("blob index pages=%d null=%v, want 1/false", blob.NumPages(), blob.NullPage(0))
		}
		if got := string(blob.MinValue(0).ByteArray()); got != "hello" {
			t.Fatalf("blob min = %q, want hello", got)
		}
		if got := string(blob.MaxValue(0).ByteArray()); got != "world" {
			t.Fatalf("blob max = %q, want world", got)
		}
		assertIssue818Rows(t, f, rows)
	})

	// Two pages, out of order. The kept index orders them; the skipped index is absent
	// and the reader still returns both rows.
	unsorted := []issue818Row{{Key: "b", Blob: "world"}, {Key: "a", Blob: "hello"}}
	for _, skip := range []bool{false, true} {
		name := "kept pages"
		if skip {
			name = "skipped pages"
		}
		t.Run(name, func(t *testing.T) {
			f := writeIssue818(t, unsorted, true, skip)
			if skip {
				assertColumnIndexOmitted(t, f, 0, 1)
			} else {
				blob, err := f.RowGroups()[0].ColumnChunks()[1].ColumnIndex()
				if err != nil {
					t.Fatal(err)
				}
				if blob.NumPages() != 2 {
					t.Fatalf("pages = %d, want 2", blob.NumPages())
				}
				if got := parquet.Search(blob, parquet.ValueOf("hello"), parquet.ByteArrayType); got != 1 {
					t.Fatalf("Search(hello) = %d, want 1", got)
				}
			}
			assertIssue818Rows(t, f, unsorted)
			rows := f.RowGroups()[0].Rows()
			defer rows.Close()
			if err := rows.SeekToRow(1); err != nil {
				t.Fatal(err)
			}
			bufRows := make([]parquet.Row, 1)
			n, err := rows.ReadRows(bufRows)
			if err != nil && !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
			if n != 1 || string(bufRows[0][1].ByteArray()) != "hello" {
				t.Fatalf("SeekToRow(1) = %q (n=%d), want hello", bufRows[0][1].ByteArray(), n)
			}
		})
	}
}

// An empty min and max with null_pages false is the bound "", so a search for
// any other byte array skips the page. That is the result SkipPageBounds must
// not publish.
func TestEmptyByteArrayBoundsExcludeValues(t *testing.T) {
	index := parquet.NewColumnIndex(parquet.ByteArray, &format.ColumnIndex{
		NullPages:     []bool{false},
		NullCounts:    []int64{0},
		MinValues:     [][]byte{{}},
		MaxValues:     [][]byte{{}},
		BoundaryOrder: format.Unordered,
	})
	if got := parquet.Search(index, parquet.ByteArrayValue([]byte("hello")), parquet.ByteArrayType); got != 1 {
		t.Fatalf("Search(hello) = %d, want 1", got)
	}
	if got := parquet.Search(index, parquet.ByteArrayValue(nil), parquet.ByteArrayType); got != 0 {
		t.Fatalf("Search(empty) = %d, want 0", got)
	}
}

func TestSkipPageBoundsColumnIndex(t *testing.T) {
	for _, kind := range skipPageBoundsKinds {
		t.Run(kind.name, func(t *testing.T) {
			for _, sc := range skipPageBoundsScenarios(kind) {
				t.Run(sc.name, func(t *testing.T) {
					testSkipPageBoundsScenario(t, kind, sc)
				})
			}
		})
	}
}

func TestByteArrayIndexerSizeLimitMissingBounds(t *testing.T) {
	indexer := parquet.ByteArrayType.NewColumnIndexer(4)
	indexer.IndexPage(1, 0, parquet.ByteArrayValue([]byte("hi")), parquet.ByteArrayValue([]byte("hi")))
	kept := indexer.ColumnIndex()
	if len(kept.NullPages) != 1 || kept.NullPages[0] {
		t.Fatalf("short value pages=%v, want one data page", kept.NullPages)
	}
	if !bytes.Equal(kept.MinValues[0], []byte("hi")) || !bytes.Equal(kept.MaxValues[0], []byte("hi")) {
		t.Fatalf("short value bounds = %q/%q, want hi/hi", kept.MinValues[0], kept.MaxValues[0])
	}

	indexer.Reset()
	indexer.IndexPage(1, 0, parquet.ByteArrayValue([]byte("hello")), parquet.ByteArrayValue([]byte("hello")))
	truncated := indexer.ColumnIndex()
	if len(truncated.NullPages) != 1 || truncated.NullPages[0] {
		t.Fatalf("truncated value pages=%v, want one data page", truncated.NullPages)
	}

	indexer.Reset()
	indexer.IndexPage(2, 0, parquet.Value{}, parquet.Value{})
	if index := indexer.ColumnIndex(); len(index.NullPages) != 0 || len(index.MinValues) != 0 {
		t.Fatalf("missing bounds with a size limit wrote pages=%v min=%q", index.NullPages, index.MinValues)
	}
}

func TestColumnIndexerMissingBounds(t *testing.T) {
	for _, kind := range columnIndexerKinds {
		t.Run(kind.name, func(t *testing.T) {
			for _, limit := range kind.limits {
				t.Run(limitName(limit), func(t *testing.T) {
					for _, sc := range columnIndexerScenarios(kind) {
						t.Run(sc.name, func(t *testing.T) {
							indexer := kind.typ.NewColumnIndexer(limit)
							for _, step := range sc.steps {
								if step.reset {
									indexer.Reset()
									continue
								}
								indexer.IndexPage(step.n, step.nulls, kind.pick(step.min), kind.pick(step.max))
							}
							index := indexer.ColumnIndex()
							if sc.drop {
								if len(index.NullPages) != 0 || len(index.MinValues) != 0 || len(index.MaxValues) != 0 {
									t.Fatalf("index pages=%d min=%d max=%d, want none", len(index.NullPages), len(index.MinValues), len(index.MaxValues))
								}
								return
							}
							if len(index.NullPages) != len(sc.wantNull) || len(index.MinValues) != len(sc.wantNull) || len(index.MaxValues) != len(sc.wantNull) {
								t.Fatalf("bounds lengths null=%d min=%d max=%d, want %d", len(index.NullPages), len(index.MinValues), len(index.MaxValues), len(sc.wantNull))
							}
							if index.BoundaryOrder != sc.order {
								t.Errorf("boundary order = %v, want %v", index.BoundaryOrder, sc.order)
							}
							for i, nullPage := range sc.wantNull {
								if index.NullPages[i] != nullPage {
									t.Fatalf("page %d null=%v, want %v", i, index.NullPages[i], nullPage)
								}
								if nullPage {
									if len(index.MinValues[i]) != 0 || len(index.MaxValues[i]) != 0 {
										t.Errorf("null page %d bounds = %x/%x, want empty", i, index.MinValues[i], index.MaxValues[i])
									}
									continue
								}
								gotMin := kind.typ.Kind().Value(index.MinValues[i])
								gotMax := kind.typ.Kind().Value(index.MaxValues[i])
								if !parquet.Equal(gotMin, kind.pick(sc.wantMin[i])) || !parquet.Equal(gotMax, kind.pick(sc.wantMax[i])) {
									t.Fatalf("page %d bounds = %v/%v, want %v/%v", i, gotMin, gotMax, kind.pick(sc.wantMin[i]), kind.pick(sc.wantMax[i]))
								}
							}
						})
					}
				})
			}
		})
	}
}

func TestSkipPageBoundsRepeatedByteArray(t *testing.T) {
	type row struct {
		Blob []string `parquet:"blob"`
	}
	cases := []struct {
		name string
		rows []row
		drop bool
	}{
		{name: "zero rows", drop: false},
		{name: "one row one value", rows: []row{{Blob: []string{"hello"}}}, drop: true},
		{name: "one row many values", rows: []row{{Blob: []string{"world", "hello", ""}}}, drop: true},
		{name: "one row empty list", rows: []row{{Blob: []string{}}}, drop: false},
		{name: "many rows", rows: []row{{Blob: []string{"b"}}, {Blob: nil}, {Blob: []string{"a", "c"}}}, drop: true},
		{name: "many empty lists", rows: []row{{}, {}}, drop: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := parquet.NewGenericWriter[row](&buf, parquet.PageBufferSize(1), parquet.SkipPageBounds("blob"))
			if len(tc.rows) > 0 {
				if _, err := w.Write(tc.rows); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			f := openParquet(t, buf.Bytes())
			if len(tc.rows) == 0 {
				if n := len(f.RowGroups()); n != 0 {
					t.Fatalf("row groups = %d, want 0", n)
				}
				return
			}
			if tc.drop {
				assertColumnIndexOmitted(t, f, 0, 0)
			}
			got := readRows[row](t, bytes.NewReader(buf.Bytes()), len(tc.rows))
			if !slices.EqualFunc(got, tc.rows, func(a, b row) bool { return slices.Equal(a.Blob, b.Blob) }) {
				t.Fatalf("rows = %#v, want %#v", got, tc.rows)
			}
		})
	}
}

type skipKind struct {
	name     string
	node     parquet.Node
	nonzero  parquet.Value
	zero     parquet.Value
	optional bool
	nullOnly bool
}

type skipGroup struct {
	values     []parquet.Value
	pagePerRow bool
}

type skipScenario struct {
	name   string
	skip   bool
	groups []skipGroup
	// emptyWrites are WriteRows(nil) calls: before the first group, and between groups.
	emptyWrites int
}

func skipPageBoundsScenarios(kind skipKind) []skipScenario {
	nz, z := kind.nonzero, kind.zero
	null := parquet.Value{}
	var out []skipScenario
	add := func(sc skipScenario, needsValue, needsNull bool) {
		if kind.nullOnly && needsValue {
			return
		}
		if !kind.optional && needsNull {
			return
		}
		out = append(out, sc)
	}
	for _, skip := range []bool{false, true} {
		label := "kept"
		if skip {
			label = "skipped"
		}
		add(skipScenario{name: "zero rows " + label, skip: skip, emptyWrites: 1}, false, false)
		add(skipScenario{name: "one value " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{nz}}}}, true, false)
		add(skipScenario{name: "one zero " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{z}}}}, true, false)
		add(skipScenario{name: "many values one page " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{nz, z, nz}}}}, true, false)
		add(skipScenario{name: "many pages " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{z, nz}, pagePerRow: true}}}, true, false)
		add(skipScenario{name: "unsorted pages " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{nz, z}, pagePerRow: true}}}, true, false)
		add(skipScenario{name: "all null one page " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{null, null}}}}, false, true)
		add(skipScenario{name: "all null pages " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{null, null, null}, pagePerRow: true}}}, false, true)
		add(skipScenario{name: "null and value pages " + label, skip: skip, groups: []skipGroup{{values: []parquet.Value{null, nz, null}, pagePerRow: true}}}, true, true)
		add(skipScenario{
			name:        "two groups values then nulls " + label,
			skip:        skip,
			emptyWrites: 1,
			groups: []skipGroup{
				{values: []parquet.Value{nz, z}, pagePerRow: true},
				{values: []parquet.Value{null, null}, pagePerRow: true},
			},
		}, true, true)
		add(skipScenario{
			name: "two groups nulls then values " + label,
			skip: skip,
			groups: []skipGroup{
				{values: []parquet.Value{null}, pagePerRow: true},
				{values: []parquet.Value{z, nz}, pagePerRow: true},
			},
		}, true, true)
	}
	return out
}

func testSkipPageBoundsScenario(t *testing.T, kind skipKind, sc skipScenario) {
	t.Helper()
	node := kind.node
	if kind.optional {
		node = parquet.Optional(node)
	}
	schema := parquet.NewSchema("row", parquet.Group{
		"v":  node,
		"id": parquet.Leaf(parquet.Int32Type),
	})
	vCol, idCol := columnByName(t, schema, "v"), columnByName(t, schema, "id")
	def := 0
	if kind.optional {
		def = 1
	}

	var buf bytes.Buffer
	opts := []parquet.WriterOption{schema}
	if sc.skip {
		opts = append(opts, parquet.SkipPageBounds("v"))
	}
	for _, group := range sc.groups {
		if group.pagePerRow {
			opts = append(opts, parquet.PageBufferSize(1))
			break
		}
	}
	w := parquet.NewWriter(&buf, opts...)
	for range sc.emptyWrites {
		if _, err := w.WriteRows(nil); err != nil {
			t.Fatal(err)
		}
	}
	for g, group := range sc.groups {
		if g > 0 {
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
			if _, err := w.WriteRows(nil); err != nil {
				t.Fatal(err)
			}
		}
		write := func(rows []parquet.Row) {
			t.Helper()
			if _, err := w.WriteRows(rows); err != nil {
				t.Fatal(err)
			}
		}
		if group.pagePerRow {
			for i, v := range group.values {
				write([]parquet.Row{skipRow(v, int32(i), vCol, idCol, def)})
			}
			continue
		}
		rows := make([]parquet.Row, len(group.values))
		for i, v := range group.values {
			rows[i] = skipRow(v, int32(i), vCol, idCol, def)
		}
		write(rows)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	f := openParquet(t, buf.Bytes())
	fLazy := openParquet(t, buf.Bytes(), parquet.SkipPageIndex(true))
	if len(sc.groups) == 0 {
		if n := len(f.RowGroups()); n != 0 {
			t.Fatalf("row groups = %d, want 0", n)
		}
		if n := len(f.ColumnIndexes()); n != 0 {
			t.Fatalf("column indexes = %d, want 0", n)
		}
		return
	}
	if n := len(f.RowGroups()); n != len(sc.groups) {
		t.Fatalf("row groups = %d, want %d", n, len(sc.groups))
	}

	var want []parquet.Value
	for _, group := range sc.groups {
		want = append(want, group.values...)
	}
	for _, opened := range []*parquet.File{f, fLazy} {
		got := readFileColumn(t, opened, vCol)
		if len(got) != len(want) {
			t.Fatalf("read %d values, want %d", len(got), len(want))
		}
		for i := range want {
			if !parquet.Equal(got[i], want[i]) {
				t.Fatalf("value %d = %v, want %v", i, got[i], want[i])
			}
		}
	}

	typ := node.Type()
	for g, group := range sc.groups {
		chunks := f.RowGroups()[g].ColumnChunks()
		lazyChunks := fLazy.RowGroups()[g].ColumnChunks()
		column := &f.Metadata().RowGroups[g].Columns[vCol]
		stats := column.MetaData.Statistics
		drop := sc.skip && hasNonNull(group.values)
		if drop || len(group.values) == 0 {
			assertChunkIndexOmitted(t, chunks[vCol])
			assertChunkIndexOmitted(t, lazyChunks[vCol])
			if column.ColumnIndexOffset != 0 || column.ColumnIndexLength != 0 {
				t.Fatalf("column index offset=%d length=%d, want 0/0", column.ColumnIndexOffset, column.ColumnIndexLength)
			}
		} else {
			assertGroupIndex(t, chunks[vCol], group, typ)
		}
		if hasNonNull(group.values) {
			if sc.skip {
				if stats.MinValue != nil || stats.MaxValue != nil {
					t.Fatalf("statistics min=%q max=%q, want none", stats.MinValue, stats.MaxValue)
				}
			} else {
				min, max := boundsOf(typ, group.values)
				if !bytes.Equal(stats.MinValue, min.Bytes()) || !bytes.Equal(stats.MaxValue, max.Bytes()) {
					t.Fatalf("statistics min=%q max=%q, want %q/%q", stats.MinValue, stats.MaxValue, min.Bytes(), max.Bytes())
				}
				if min.Kind() == parquet.ByteArray && len(min.ByteArray()) == 0 && stats.MinValue == nil {
					t.Fatal("empty byte array minimum stored as nil")
				}
			}
		}
		var nulls int64
		for _, v := range group.values {
			if v.IsNull() {
				nulls++
			}
		}
		if stats.NullCount != nulls {
			t.Fatalf("null count = %d, want %d", stats.NullCount, nulls)
		}

		idIndex, err := chunks[idCol].ColumnIndex()
		if err != nil {
			t.Fatalf("id ColumnIndex: %v", err)
		}
		oi, err := chunks[vCol].OffsetIndex()
		if err != nil {
			t.Fatalf("offset index: %v", err)
		}
		wantPages := 1
		if group.pagePerRow {
			wantPages = len(group.values)
		}
		if oi.NumPages() != wantPages {
			t.Fatalf("offset pages = %d, want %d", oi.NumPages(), wantPages)
		}
		if idIndex.NumPages() != wantPages {
			t.Fatalf("id pages = %d, want %d", idIndex.NumPages(), wantPages)
		}
		if group.pagePerRow {
			last := int32(len(group.values) - 1)
			if got := parquet.Search(idIndex, parquet.Int32Value(last), parquet.Int32Type); got != int(last) {
				t.Fatalf("Search(id %d) = %d, want %d", last, got, last)
			}
			rows := f.RowGroups()[g].Rows()
			if err := rows.SeekToRow(int64(last)); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			buf := make([]parquet.Row, 1)
			n, err := rows.ReadRows(buf)
			rows.Close()
			if err != nil && !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
			if n != 1 || !parquet.Equal(buf[0][vCol], group.values[last]) {
				t.Fatalf("SeekToRow(%d) = %v, want %v", last, buf[0][vCol], group.values[last])
			}
		}
	}
}

func skipRow(v parquet.Value, id int32, vCol, idCol, def int) parquet.Row {
	row := make(parquet.Row, 2)
	if v.IsNull() {
		row[vCol] = parquet.NullValue().Level(0, 0, vCol)
	} else {
		row[vCol] = v.Level(0, def, vCol)
	}
	row[idCol] = parquet.Int32Value(id).Level(0, 0, idCol)
	return row
}

func assertGroupIndex(t *testing.T, chunk parquet.ColumnChunk, group skipGroup, typ parquet.Type) {
	t.Helper()
	index, err := chunk.ColumnIndex()
	if err != nil {
		t.Fatalf("ColumnIndex: %v", err)
	}
	if group.pagePerRow {
		if index.NumPages() != len(group.values) {
			t.Fatalf("pages = %d, want %d", index.NumPages(), len(group.values))
		}
		for i, v := range group.values {
			if index.NullPage(i) != v.IsNull() {
				t.Fatalf("page %d null=%v, want %v", i, index.NullPage(i), v.IsNull())
			}
			if v.IsNull() {
				continue
			}
			if !parquet.Equal(index.MinValue(i), v) || !parquet.Equal(index.MaxValue(i), v) {
				t.Fatalf("page %d bounds = %v/%v, want %v", i, index.MinValue(i), index.MaxValue(i), v)
			}
		}
		if len(group.values) >= 2 && !hasNull(group.values) && typ.Compare(group.values[0], group.values[1]) < 0 && !index.IsAscending() {
			t.Fatal("boundary order is not ascending")
		}
		return
	}
	if index.NumPages() != 1 {
		t.Fatalf("pages = %d, want 1", index.NumPages())
	}
	if !hasNonNull(group.values) {
		if !index.NullPage(0) {
			t.Fatal("all-null page was not null")
		}
		return
	}
	if index.NullPage(0) {
		t.Fatal("data page marked null")
	}
	min, max := boundsOf(typ, group.values)
	if !parquet.Equal(index.MinValue(0), min) || !parquet.Equal(index.MaxValue(0), max) {
		t.Fatalf("bounds = %v/%v, want %v/%v", index.MinValue(0), index.MaxValue(0), min, max)
	}
}

type valuePick int

const (
	pickNull valuePick = iota
	pickZero
	pickNonzero
)

type indexerKind struct {
	name     string
	typ      parquet.Type
	zero     parquet.Value
	nonzero  parquet.Value
	nullOnly bool
	limits   []int
}

func (k indexerKind) pick(p valuePick) parquet.Value {
	switch p {
	case pickZero:
		return k.zero
	case pickNonzero:
		return k.nonzero
	default:
		return parquet.Value{}
	}
}

type indexerStep struct {
	reset    bool
	n, nulls int64
	min, max valuePick
}

type indexerScenario struct {
	name             string
	steps            []indexerStep
	drop             bool
	wantNull         []bool
	wantMin, wantMax []valuePick
	needsValue       bool
	order            format.BoundaryOrder
}

func columnIndexerScenarios(kind indexerKind) []indexerScenario {
	page := func(n, nulls int64, min, max valuePick) indexerStep {
		return indexerStep{n: n, nulls: nulls, min: min, max: max}
	}
	all := []indexerScenario{
		{name: "no pages", drop: true},
		{name: "zero values", steps: []indexerStep{page(0, 0, pickNull, pickNull)}, wantNull: []bool{true}},
		{name: "one null page", steps: []indexerStep{page(1, 1, pickZero, pickNonzero)}, wantNull: []bool{true}},
		{name: "many null pages", steps: []indexerStep{page(2, 2, pickNull, pickNull), page(4, 4, pickZero, pickNonzero)}, wantNull: []bool{true, true}},
		{name: "one value", needsValue: true, steps: []indexerStep{page(1, 0, pickNonzero, pickNonzero)}, wantNull: []bool{false}, wantMin: []valuePick{pickNonzero}, wantMax: []valuePick{pickNonzero}},
		{name: "one zero", needsValue: true, steps: []indexerStep{page(3, 1, pickZero, pickZero)}, wantNull: []bool{false}, wantMin: []valuePick{pickZero}, wantMax: []valuePick{pickZero}},
		{name: "zero then value", needsValue: true, order: format.Ascending, steps: []indexerStep{page(1, 0, pickZero, pickZero), page(1, 0, pickNonzero, pickNonzero)}, wantNull: []bool{false, false}, wantMin: []valuePick{pickZero, pickNonzero}, wantMax: []valuePick{pickZero, pickNonzero}},
		{name: "value then zero", needsValue: true, order: format.Descending, steps: []indexerStep{page(1, 0, pickNonzero, pickNonzero), page(1, 0, pickZero, pickZero)}, wantNull: []bool{false, false}, wantMin: []valuePick{pickNonzero, pickZero}, wantMax: []valuePick{pickNonzero, pickZero}},
		{name: "null between values", needsValue: true, order: format.Ascending, steps: []indexerStep{page(1, 0, pickNonzero, pickNonzero), page(3, 3, pickZero, pickNonzero), page(1, 0, pickNonzero, pickNonzero)}, wantNull: []bool{false, true, false}, wantMin: []valuePick{pickNonzero, pickNull, pickNonzero}, wantMax: []valuePick{pickNonzero, pickNull, pickNonzero}},
		{name: "null then value", needsValue: true, steps: []indexerStep{page(1, 1, pickNull, pickNull), page(2, 0, pickNonzero, pickNonzero)}, wantNull: []bool{true, false}, wantMin: []valuePick{pickNull, pickNonzero}, wantMax: []valuePick{pickNull, pickNonzero}},
		{name: "missing min and max", needsValue: true, drop: true, steps: []indexerStep{page(1, 0, pickNull, pickNull)}},
		{name: "missing min", needsValue: true, drop: true, steps: []indexerStep{page(2, 0, pickNull, pickNonzero)}},
		{name: "missing max", needsValue: true, drop: true, steps: []indexerStep{page(2, 1, pickNonzero, pickNull)}},
		{name: "value then missing", needsValue: true, drop: true, steps: []indexerStep{page(1, 0, pickNonzero, pickZero), page(1, 0, pickNull, pickNull)}},
		{name: "missing then value", needsValue: true, drop: true, steps: []indexerStep{page(1, 0, pickNull, pickNull), page(1, 0, pickNonzero, pickNonzero)}},
		{name: "null then missing", needsValue: true, drop: true, steps: []indexerStep{page(1, 1, pickNull, pickNull), page(1, 0, pickNull, pickZero)}},
		{name: "missing then null", needsValue: true, drop: true, steps: []indexerStep{page(1, 0, pickNull, pickNull), page(3, 3, pickNull, pickNull)}},
		{name: "many missing", needsValue: true, drop: true, steps: []indexerStep{page(1, 0, pickNull, pickNull), page(2, 0, pickNull, pickNull), page(4, 1, pickNull, pickNull)}},
		{name: "reset after missing", needsValue: true, steps: []indexerStep{page(1, 0, pickNull, pickNull), {reset: true}, page(1, 0, pickNonzero, pickZero)}, wantNull: []bool{false}, wantMin: []valuePick{pickNonzero}, wantMax: []valuePick{pickZero}},
		{name: "reset after value", needsValue: true, drop: true, steps: []indexerStep{page(1, 0, pickZero, pickNonzero), {reset: true}, page(1, 0, pickNull, pickNull)}},
		{name: "reset to zero", needsValue: true, steps: []indexerStep{page(1, 0, pickNonzero, pickNonzero), {reset: true}, page(2, 0, pickZero, pickZero)}, wantNull: []bool{false}, wantMin: []valuePick{pickZero}, wantMax: []valuePick{pickZero}},
		{name: "reset null page", steps: []indexerStep{page(2, 2, pickNull, pickNull), {reset: true}, page(1, 1, pickNull, pickNull)}, wantNull: []bool{true}},
	}
	if kind.nullOnly {
		// A null page stays indexed. A page that claims values but has no bounds does not.
		all = append(all, indexerScenario{
			name:  "non-null page without bounds",
			drop:  true,
			steps: []indexerStep{page(1, 0, pickNull, pickNull)},
		})
	}
	var out []indexerScenario
	for _, sc := range all {
		if sc.needsValue && kind.nullOnly {
			continue
		}
		out = append(out, sc)
	}
	return out
}

func writeIssue818(t *testing.T, rows []issue818Row, pagePerRow, skip bool) *parquet.File {
	t.Helper()
	var buf bytes.Buffer
	opts := []parquet.WriterOption{}
	if pagePerRow {
		opts = append(opts, parquet.PageBufferSize(1))
	}
	if skip {
		opts = append(opts, parquet.SkipPageBounds("blob"))
	}
	w := parquet.NewGenericWriter[issue818Row](&buf, opts...)
	if pagePerRow {
		for _, row := range rows {
			if _, err := w.Write([]issue818Row{row}); err != nil {
				t.Fatal(err)
			}
		}
	} else if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return openParquet(t, buf.Bytes())
}

func assertIssue818Rows(t *testing.T, f *parquet.File, want []issue818Row) {
	t.Helper()
	rows := f.RowGroups()[0].Rows()
	defer rows.Close()
	buf := make([]parquet.Row, len(want))
	n, err := rows.ReadRows(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if n != len(want) {
		t.Fatalf("read %d rows, want %d", n, len(want))
	}
	for i, row := range want {
		if string(buf[i][0].ByteArray()) != row.Key || string(buf[i][1].ByteArray()) != row.Blob {
			t.Fatalf("row %d = %q/%q, want %q/%q", i, buf[i][0].ByteArray(), buf[i][1].ByteArray(), row.Key, row.Blob)
		}
	}
}

func assertColumnIndexOmitted(t *testing.T, f *parquet.File, rowGroup, column int) {
	t.Helper()
	meta := f.Metadata().RowGroups[rowGroup].Columns[column]
	if meta.ColumnIndexOffset != 0 || meta.ColumnIndexLength != 0 {
		t.Fatalf("column index offset=%d length=%d, want 0/0", meta.ColumnIndexOffset, meta.ColumnIndexLength)
	}
	assertChunkIndexOmitted(t, f.RowGroups()[rowGroup].ColumnChunks()[column])
	lazy := openParquet(t, readFileBytes(t, f), parquet.SkipPageIndex(true))
	assertChunkIndexOmitted(t, lazy.RowGroups()[rowGroup].ColumnChunks()[column])
}

func assertChunkIndexOmitted(t *testing.T, chunk parquet.ColumnChunk) {
	t.Helper()
	if _, err := chunk.ColumnIndex(); !errors.Is(err, parquet.ErrMissingColumnIndex) {
		t.Fatalf("ColumnIndex error = %v, want ErrMissingColumnIndex", err)
	}
}

func openParquet(t *testing.T, data []byte, opts ...parquet.FileOption) *parquet.File {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func readFileBytes(t *testing.T, f *parquet.File) []byte {
	t.Helper()
	buf := make([]byte, f.Size())
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	return buf
}

func columnByName(t *testing.T, schema *parquet.Schema, name string) int {
	t.Helper()
	for i, path := range schema.Columns() {
		if len(path) == 1 && path[0] == name {
			return i
		}
	}
	t.Fatalf("column %q not found", name)
	return -1
}

func hasNonNull(values []parquet.Value) bool {
	for _, v := range values {
		if !v.IsNull() {
			return true
		}
	}
	return false
}

func hasNull(values []parquet.Value) bool {
	for _, v := range values {
		if v.IsNull() {
			return true
		}
	}
	return false
}

func boundsOf(typ parquet.Type, values []parquet.Value) (min, max parquet.Value) {
	for _, v := range values {
		if v.IsNull() {
			continue
		}
		if min.IsNull() {
			min, max = v, v
			continue
		}
		if typ.Compare(v, min) < 0 {
			min = v
		}
		if typ.Compare(v, max) > 0 {
			max = v
		}
	}
	return min, max
}

func readFileColumn(t *testing.T, f *parquet.File, col int) []parquet.Value {
	t.Helper()
	var out []parquet.Value
	for _, rg := range f.RowGroups() {
		rows := rg.Rows()
		buf := make([]parquet.Row, 8)
		for {
			n, err := rows.ReadRows(buf)
			for i := range n {
				row := buf[i].Clone()
				var value parquet.Value
				var found bool
				row.Range(func(i int, values []parquet.Value) bool {
					if i != col {
						return true
					}
					if len(values) != 1 {
						t.Fatalf("column %d has %d values", col, len(values))
					}
					value = values[0].Clone()
					found = true
					return false
				})
				if !found {
					rows.Close()
					t.Fatalf("column %d missing from row", col)
				}
				out = append(out, value)
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				rows.Close()
				t.Fatal(err)
			}
			if n == 0 {
				rows.Close()
				t.Fatal("ReadRows made no progress")
			}
		}
		rows.Close()
	}
	return out
}

func readRows[T any](t *testing.T, r io.ReaderAt, n int) []T {
	t.Helper()
	reader := parquet.NewGenericReader[T](r)
	defer reader.Close()
	if n == 0 {
		return nil
	}
	got := make([]T, n)
	read, err := reader.Read(got)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if read != n {
		t.Fatalf("read %d rows, want %d", read, n)
	}
	return got
}

func limitName(limit int) string {
	if limit == 0 {
		return "no size limit"
	}
	return "size limit"
}

func fixed(n byte, size int) parquet.Value {
	return parquet.FixedLenByteArrayValue(bytes.Repeat([]byte{n}, size))
}

var skipPageBoundsKinds = []skipKind{
	{name: "byte array", node: parquet.Leaf(parquet.ByteArrayType), nonzero: parquet.ByteArrayValue([]byte("hello")), zero: parquet.ByteArrayValue(nil), optional: true},
	{name: "string", node: parquet.String(), nonzero: parquet.ByteArrayValue([]byte("hello")), zero: parquet.ByteArrayValue([]byte{}), optional: true},
	{name: "required string", node: parquet.String(), nonzero: parquet.ByteArrayValue([]byte("hello")), zero: parquet.ByteArrayValue(nil)},
	{name: "string dictionary", node: parquet.Encoded(parquet.String(), &parquet.RLEDictionary), nonzero: parquet.ByteArrayValue([]byte("hello")), zero: parquet.ByteArrayValue([]byte{}), optional: true},
	{name: "json", node: parquet.JSON(), nonzero: parquet.ByteArrayValue([]byte(`{"a":1}`)), zero: parquet.ByteArrayValue([]byte{}), optional: true},
	{name: "bson", node: parquet.BSON(), nonzero: parquet.ByteArrayValue([]byte{0x01, 0x02}), zero: parquet.ByteArrayValue(nil), optional: true},
	{name: "enum", node: parquet.Enum(), nonzero: parquet.ByteArrayValue([]byte("red")), zero: parquet.ByteArrayValue([]byte{}), optional: true},
	{name: "boolean", node: parquet.Leaf(parquet.BooleanType), nonzero: parquet.BooleanValue(true), zero: parquet.BooleanValue(false), optional: true},
	{name: "int32", node: parquet.Leaf(parquet.Int32Type), nonzero: parquet.Int32Value(7), zero: parquet.Int32Value(0), optional: true},
	{name: "int64", node: parquet.Leaf(parquet.Int64Type), nonzero: parquet.Int64Value(9), zero: parquet.Int64Value(0), optional: true},
	{name: "int96", node: parquet.Leaf(parquet.Int96Type), nonzero: parquet.Int96Value(deprecated.Int96{1, 0, 0}), zero: parquet.Int96Value(deprecated.Int96{}), optional: true},
	{name: "float", node: parquet.Leaf(parquet.FloatType), nonzero: parquet.FloatValue(1.5), zero: parquet.FloatValue(0), optional: true},
	{name: "double", node: parquet.Leaf(parquet.DoubleType), nonzero: parquet.DoubleValue(2.5), zero: parquet.DoubleValue(0), optional: true},
	{name: "uint32", node: parquet.Uint(32), nonzero: parquet.Int32Value(7), zero: parquet.Int32Value(0), optional: true},
	{name: "uint64", node: parquet.Uint(64), nonzero: parquet.Int64Value(9), zero: parquet.Int64Value(0), optional: true},
	{name: "int8", node: parquet.Int(8), nonzero: parquet.Int32Value(7), zero: parquet.Int32Value(0), optional: true},
	{name: "date", node: parquet.Date(), nonzero: parquet.Int32Value(7), zero: parquet.Int32Value(0), optional: true},
	{name: "time", node: parquet.Time(parquet.Millisecond), nonzero: parquet.Int32Value(7), zero: parquet.Int32Value(0), optional: true},
	{name: "timestamp", node: parquet.Timestamp(parquet.Millisecond), nonzero: parquet.Int64Value(9), zero: parquet.Int64Value(0), optional: true},
	{name: "fixed len 4", node: parquet.Leaf(parquet.FixedLenByteArrayType(4)), nonzero: fixed(0x11, 4), zero: fixed(0, 4), optional: true},
	{name: "fixed len 16", node: parquet.Leaf(parquet.FixedLenByteArrayType(16)), nonzero: fixed(0xab, 16), zero: fixed(0, 16), optional: true},
	{name: "uuid", node: parquet.UUID(), nonzero: fixed(0xab, 16), zero: fixed(0, 16), optional: true},
	{name: "interval", node: parquet.IntervalNode(), nonzero: fixed(0x11, 12), zero: fixed(0, 12), optional: true},
	{name: "decimal int32", node: parquet.Decimal(0, 9, parquet.Int32Type), nonzero: parquet.Int32Value(7), zero: parquet.Int32Value(0), optional: true},
	{name: "decimal int64", node: parquet.Decimal(0, 18, parquet.Int64Type), nonzero: parquet.Int64Value(9), zero: parquet.Int64Value(0), optional: true},
	{name: "decimal byte array", node: parquet.Decimal(0, 10, parquet.ByteArrayType), nonzero: parquet.ByteArrayValue([]byte{0x01}), zero: parquet.ByteArrayValue([]byte{0x00}), optional: true},
	{name: "decimal fixed", node: parquet.Decimal(0, 4, parquet.FixedLenByteArrayType(2)), nonzero: parquet.FixedLenByteArrayValue([]byte{0x00, 0x01}), zero: parquet.FixedLenByteArrayValue([]byte{0x00, 0x00}), optional: true},
	{name: "null", node: parquet.Leaf(parquet.NullType), optional: true, nullOnly: true},
}

var columnIndexerKinds = []indexerKind{
	{name: "byte array", typ: parquet.ByteArrayType, zero: parquet.ByteArrayValue(nil), nonzero: parquet.ByteArrayValue([]byte("hello")), limits: []int{0}},
	{name: "string", typ: parquet.String().Type(), zero: parquet.ByteArrayValue([]byte{}), nonzero: parquet.ByteArrayValue([]byte("hello")), limits: []int{0}},
	{name: "json", typ: parquet.JSON().Type(), zero: parquet.ByteArrayValue([]byte{}), nonzero: parquet.ByteArrayValue([]byte("{}")), limits: []int{0}},
	{name: "bson", typ: parquet.BSON().Type(), zero: parquet.ByteArrayValue(nil), nonzero: parquet.ByteArrayValue([]byte{1}), limits: []int{0}},
	{name: "enum", typ: parquet.Enum().Type(), zero: parquet.ByteArrayValue(nil), nonzero: parquet.ByteArrayValue([]byte("red")), limits: []int{0}},
	{name: "boolean", typ: parquet.BooleanType, zero: parquet.BooleanValue(false), nonzero: parquet.BooleanValue(true), limits: []int{0}},
	{name: "int32", typ: parquet.Int32Type, zero: parquet.Int32Value(0), nonzero: parquet.Int32Value(7), limits: []int{0}},
	{name: "int64", typ: parquet.Int64Type, zero: parquet.Int64Value(0), nonzero: parquet.Int64Value(9), limits: []int{0}},
	{name: "int96", typ: parquet.Int96Type, zero: parquet.Int96Value(deprecated.Int96{}), nonzero: parquet.Int96Value(deprecated.Int96{1, 0, 0}), limits: []int{0}},
	{name: "float", typ: parquet.FloatType, zero: parquet.FloatValue(0), nonzero: parquet.FloatValue(1.5), limits: []int{0}},
	{name: "double", typ: parquet.DoubleType, zero: parquet.DoubleValue(0), nonzero: parquet.DoubleValue(2.5), limits: []int{0}},
	{name: "uint32", typ: parquet.Uint(32).Type(), zero: parquet.Int32Value(0), nonzero: parquet.Int32Value(7), limits: []int{0}},
	{name: "uint64", typ: parquet.Uint(64).Type(), zero: parquet.Int64Value(0), nonzero: parquet.Int64Value(9), limits: []int{0}},
	{name: "date", typ: parquet.Date().Type(), zero: parquet.Int32Value(0), nonzero: parquet.Int32Value(7), limits: []int{0}},
	{name: "time", typ: parquet.Time(parquet.Millisecond).Type(), zero: parquet.Int32Value(0), nonzero: parquet.Int32Value(7), limits: []int{0}},
	{name: "timestamp", typ: parquet.Timestamp(parquet.Millisecond).Type(), zero: parquet.Int64Value(0), nonzero: parquet.Int64Value(9), limits: []int{0}},
	{name: "fixed len 4", typ: parquet.FixedLenByteArrayType(4), zero: fixed(0, 4), nonzero: fixed(0x11, 4), limits: []int{0}},
	{name: "fixed len 16", typ: parquet.FixedLenByteArrayType(16), zero: fixed(0, 16), nonzero: fixed(0xab, 16), limits: []int{0}},
	{name: "uuid", typ: parquet.UUID().Type(), zero: fixed(0, 16), nonzero: fixed(0xab, 16), limits: []int{0}},
	{name: "interval", typ: parquet.IntervalNode().Type(), zero: fixed(0, 12), nonzero: fixed(0x11, 12), limits: []int{0}},
	{name: "decimal int32", typ: parquet.Decimal(0, 9, parquet.Int32Type).Type(), zero: parquet.Int32Value(0), nonzero: parquet.Int32Value(7), limits: []int{0}},
	{name: "decimal byte array", typ: parquet.Decimal(0, 10, parquet.ByteArrayType).Type(), zero: parquet.ByteArrayValue([]byte{0x00}), nonzero: parquet.ByteArrayValue([]byte{0x01}), limits: []int{0}},
	{name: "decimal fixed", typ: parquet.Decimal(0, 4, parquet.FixedLenByteArrayType(2)).Type(), zero: parquet.FixedLenByteArrayValue([]byte{0x00, 0x00}), nonzero: parquet.FixedLenByteArrayValue([]byte{0x00, 0x01}), limits: []int{0}},
	{name: "null", typ: parquet.NullType, nullOnly: true, limits: []int{0}},
}
