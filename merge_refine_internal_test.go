package parquet

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// planTarget builds a refineTarget over a synthetic sorted key space
// [minKey, maxKey] with numRows rows spread uniformly, and cut functions
// rounded to pageRows-page boundaries (pageRows == 1 gives exact cuts).
func planTarget(name string, minKey, maxKey, numRows, pageRows int64) refineTarget {
	rg := &namedTestRowGroup{name: name, numRows: numRows}
	keyOf := func(row int64) int64 {
		if numRows == 1 {
			return minKey
		}
		return minKey + row*(maxKey-minKey)/(numRows-1)
	}
	// exactCutAbove: smallest row such that all rows >= it have key > k.
	exactCutAbove := func(k int64) int64 {
		row := int64(0)
		for row < numRows && keyOf(row) <= k {
			row++
		}
		return row
	}
	// exactCutBelow: largest row such that all rows < it have key < k.
	exactCutBelow := func(k int64) int64 {
		row := int64(0)
		for row < numRows && keyOf(row) < k {
			row++
		}
		return row
	}
	return refineTarget{
		rowGroup: rg,
		minRow:   Row{ValueOf(minKey).Level(0, 0, 0)},
		maxRow:   Row{ValueOf(maxKey).Level(0, 0, 0)},
		numRows:  numRows,
		cutAbove: func(key Row) int64 {
			// Page rounding pushes the boundary page's rows below the cut...
			// no: cutAbove keeps the page containing the key BELOW the cut,
			// i.e. rounds UP to the page end.
			row := exactCutAbove(key[0].Int64())
			return min(((row+pageRows-1)/pageRows)*pageRows, numRows)
		},
		cutBelow: func(key Row) int64 {
			// cutBelow keeps the page containing the key AT OR ABOVE the cut,
			// i.e. rounds DOWN to the page start.
			row := exactCutBelow(key[0].Int64())
			return (row / pageRows) * pageRows
		},
	}
}

// namedTestRowGroup is a placeholder RowGroup carrying an identity; the
// planner only reads NumRows and stores the reference.
type namedTestRowGroup struct {
	name    string
	numRows int64
}

func (g *namedTestRowGroup) NumRows() int64                  { return g.numRows }
func (g *namedTestRowGroup) ColumnChunks() []ColumnChunk     { return nil }
func (g *namedTestRowGroup) Schema() *Schema                 { return nil }
func (g *namedTestRowGroup) SortingColumns() []SortingColumn { return nil }
func (g *namedTestRowGroup) Rows() Rows                      { return nil }

// describePlan renders a plan compactly for assertions, e.g.
// "A[0:5000) M(A[5000:10000) B) C".
func describePlan(plan []RowGroup) string {
	var describe func(rg RowGroup) string
	describe = func(rg RowGroup) string {
		switch g := rg.(type) {
		case *namedTestRowGroup:
			return g.name
		case *rowRangeRowGroup:
			base := describe(g.base)
			return fmt.Sprintf("%s[%d:%d)", base, g.off, g.off+g.length)
		case *testMergedGroup:
			s := "M("
			for i, p := range g.parts {
				if i > 0 {
					s += " "
				}
				s += describe(p)
			}
			return s + ")"
		default:
			return fmt.Sprintf("%T", rg)
		}
	}
	out := ""
	for i, rg := range plan {
		if i > 0 {
			out += " "
		}
		out += describe(rg)
	}
	return out
}

type testMergedGroup struct {
	namedTestRowGroup
	parts []RowGroup
}

func testMakeMerged(parts []RowGroup) RowGroup {
	return &testMergedGroup{parts: parts}
}

func testCompareRows(a, b Row) int {
	switch {
	case a[0].Int64() < b[0].Int64():
		return -1
	case a[0].Int64() > b[0].Int64():
		return +1
	default:
		return 0
	}
}

func TestRefineSegmentPlan(t *testing.T) {
	// Row groups: 10_000 rows each, uniform keys, exact cuts (pageRows=1)
	// unless stated. Keys chosen so overlaps are a small fraction.
	tests := []struct {
		name    string
		targets []refineTarget
		want    string
	}{
		{
			// A: keys [0, 9999], B: keys [9000, 18999] — boundary overlap.
			// A alone below 9000 (rows [0:9000)), overlap [9000,9999],
			// B alone above 9999.
			name: "two_boundary_overlap",
			targets: []refineTarget{
				planTarget("A", 0, 9999, 10000, 1),
				planTarget("B", 9000, 18999, 10000, 1),
			},
			want: "A[0:9000) M(A[9000:10000) B[0:1000)) B[1000:10000)",
		},
		{
			// Chain: A [0,9999], B [9000,18999], C [18000,27999].
			name: "chain_of_three",
			targets: []refineTarget{
				planTarget("A", 0, 9999, 10000, 1),
				planTarget("B", 9000, 18999, 10000, 1),
				planTarget("C", 18000, 27999, 10000, 1),
			},
			want: "A[0:9000) M(A[9000:10000) B[0:1000)) B[1000:9000) M(B[9000:10000) C[0:1000)) C[1000:10000)",
		},
		{
			// Full containment: B inside A. A is lone on both sides.
			name: "containment",
			targets: []refineTarget{
				planTarget("A", 0, 99990, 10000, 1),
				planTarget("B", 40000, 60000, 5000, 1),
			},
			want: "A[0:4000) M(A[4000:6001) B) A[6001:10000)",
		},
		{
			// Identical ranges: fully overlapping, nothing to refine.
			name: "identical",
			targets: []refineTarget{
				planTarget("A", 0, 9999, 10000, 1),
				planTarget("B", 0, 9999, 10000, 1),
			},
			want: "", // nil plan
		},
		{
			// Overlap leaves lone stretches below the floor: no refinement.
			name: "tiny_lone_stretches",
			targets: []refineTarget{
				planTarget("A", 0, 9999, 1500, 1),    // ~6.7 keys/row
				planTarget("B", 500, 10499, 1500, 1), // A alone in [0,500): ~75 rows < floor
			},
			want: "",
		},
		{
			// Cut functions unavailable on B: only A's stretches slice.
			name: "unavailable_cuts",
			targets: []refineTarget{
				planTarget("A", 0, 9999, 10000, 1),
				func() refineTarget {
					t := planTarget("B", 9000, 18999, 10000, 1)
					t.cutAbove = nil
					t.cutBelow = nil
					return t
				}(),
			},
			want: "A[0:9000) M(A[9000:10000) B)",
		},
		{
			// Page-rounded cuts (1000-row pages): boundaries snap so that the
			// boundary pages stay in the merged region.
			name: "page_rounded",
			targets: []refineTarget{
				planTarget("A", 0, 9999, 10000, 1000),
				planTarget("B", 9000, 18999, 10000, 1000),
			},
			want: "A[0:9000) M(A[9000:10000) B[0:1000)) B[1000:10000)",
		},
		{
			// Touching ranges (A.max == B.min): treated as overlapping; both
			// boundary regions merge around the shared key.
			name: "touching",
			targets: []refineTarget{
				planTarget("A", 0, 10000, 10001, 1),
				planTarget("B", 10000, 20000, 10001, 1),
			},
			want: "A[0:10000) M(A[10000:10001) B[0:1)) B[1:10001)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := refineSegment(tt.targets, testCompareRows, testMakeMerged)
			got := describePlan(plan)
			if got != tt.want {
				t.Fatalf("plan mismatch:\ngot  %q\nwant %q", got, tt.want)
			}
		})
	}
}

// refineOracleRow carries a sort key and provenance (source file, position).
type refineOracleRow struct {
	Key int64  `parquet:"key"`
	Src string `parquet:"src"`
}

// TestMergeRefinementOracle verifies that refined merge plans produce the same
// rows as the unrefined merge: identical multiset (checked via provenance),
// globally sorted by key, and stable within each source (each file's rows
// appear in their original relative order). The interleaving of equal keys
// across files is implementation-defined and not compared.
func TestMergeRefinementOracle(t *testing.T) {
	newFile := func(t *testing.T, src string, keys []int64) *File {
		rows := make([]refineOracleRow, len(keys))
		for i, k := range keys {
			rows[i] = refineOracleRow{Key: k, Src: fmt.Sprintf("%s-%d", src, i)}
		}
		var buf bytes.Buffer
		w := NewGenericWriter[refineOracleRow](&buf,
			SortingWriterConfig(SortingColumns(Ascending("key"))),
			PageBufferSize(512), // small pages: fine-grained cuts
		)
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}

	seqKeys := func(start, n, dupEvery int64) []int64 {
		keys := make([]int64, n)
		for i := range keys {
			keys[i] = start + int64(i)
			if dupEvery > 0 && int64(i)%dupEvery == 0 && i > 0 {
				keys[i] = keys[i-1] // duplicate across adjacent rows
			}
		}
		return keys
	}

	scenarios := []struct {
		name       string
		files      map[string][]int64
		wantRefine bool
	}{
		{
			name: "chain_boundary_overlap",
			files: map[string][]int64{
				"a": seqKeys(0, 5000, 0),
				"b": seqKeys(4800, 5000, 0),
				"c": seqKeys(9600, 5000, 0),
			},
			wantRefine: true,
		},
		{
			name: "containment",
			files: map[string][]int64{
				"outer": seqKeys(0, 8000, 0),
				"inner": seqKeys(3000, 2000, 0),
			},
			wantRefine: true,
		},
		{
			name: "duplicates_at_boundaries",
			files: map[string][]int64{
				"a": append(seqKeys(0, 4000, 7), 4000, 4000, 4000),
				"b": append([]int64{4000, 4000}, seqKeys(4001, 4000, 5)...),
			},
			wantRefine: true,
		},
		{
			name: "full_overlap_no_refinement",
			files: map[string][]int64{
				"a": seqKeys(0, 3000, 0),
				"b": seqKeys(1, 3000, 0),
			},
			wantRefine: false,
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			var rowGroups []RowGroup
			for _, name := range slices.Sorted(maps.Keys(sc.files)) {
				rowGroups = append(rowGroups, newFile(t, name, sc.files[name]).RowGroups()[0])
			}

			merge := func(refine bool) (RowGroup, []refineOracleRow) {
				defer func(prev bool) { disableMergeRefinement = prev }(disableMergeRefinement)
				disableMergeRefinement = !refine
				m, err := MergeRowGroups(rowGroups, SortingRowGroupConfig(SortingColumns(Ascending("key"))))
				if err != nil {
					t.Fatal(err)
				}
				rows := m.Rows()
				defer rows.Close()
				var out []refineOracleRow
				buf := make([]Row, 97)
				for {
					n, err := rows.ReadRows(buf)
					for _, row := range buf[:n] {
						out = append(out, refineOracleRow{Key: row[0].Int64(), Src: row[1].String()})
					}
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
					if n == 0 {
						t.Fatal("no progress")
					}
				}
				return m, out
			}

			refinedGroup, refined := merge(true)
			_, reference := merge(false)

			// Structure: refinement fired (or not) as expected.
			hasRange := false
			if seg, ok := refinedGroup.(*sortedSegmentRowGroup); ok {
				for _, s := range seg.segments {
					if _, ok := s.(*rowRangeRowGroup); ok {
						hasRange = true
					}
				}
			}
			if hasRange != sc.wantRefine {
				t.Fatalf("refinement fired = %v, want %v (merged type %T)", hasRange, sc.wantRefine, refinedGroup)
			}

			// Same number of rows, globally sorted.
			if len(refined) != len(reference) {
				t.Fatalf("refined %d rows, reference %d", len(refined), len(reference))
			}
			for i := 1; i < len(refined); i++ {
				if refined[i].Key < refined[i-1].Key {
					t.Fatalf("refined output not sorted at %d: %d < %d", i, refined[i].Key, refined[i-1].Key)
				}
			}

			// Multiset equality via provenance.
			seen := make(map[refineOracleRow]int, len(reference))
			for _, r := range reference {
				seen[r]++
			}
			for _, r := range refined {
				seen[r]--
				if seen[r] < 0 {
					t.Fatalf("row %+v appears more times in refined than reference", r)
				}
			}

			// Per-source stability: each file's rows appear in original order.
			lastPos := make(map[string]int)
			for _, r := range refined {
				sep := strings.LastIndexByte(r.Src, '-')
				src := r.Src[:sep]
				pos, err := strconv.Atoi(r.Src[sep+1:])
				if err != nil {
					t.Fatalf("bad provenance %q: %v", r.Src, err)
				}
				if last, ok := lastPos[src]; ok && pos < last {
					t.Fatalf("source %q rows out of order: position %d after %d", src, pos, last)
				}
				lastPos[src] = pos
			}
		})
	}
}

// TestMergeRefinementSkippedWithDedup verifies that DropDuplicatedRows disables
// refinement (which duplicate of an equal-key run survives depends on tie
// interleaving, which refinement does not preserve) while deduplication remains
// correct.
func TestMergeRefinementSkippedWithDedup(t *testing.T) {
	newFile := func(keys []int64) *File {
		rows := make([]refineOracleRow, len(keys))
		for i, k := range keys {
			rows[i] = refineOracleRow{Key: k, Src: fmt.Sprintf("s-%d", i)}
		}
		var buf bytes.Buffer
		w := NewGenericWriter[refineOracleRow](&buf,
			SortingWriterConfig(SortingColumns(Ascending("key"))), PageBufferSize(512))
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}

	keysA := make([]int64, 5000)
	keysB := make([]int64, 5000)
	for i := range keysA {
		keysA[i] = int64(i)
		keysB[i] = int64(i + 4500) // overlap [4500, 4999] with duplicates
	}
	fa, fb := newFile(keysA), newFile(keysB)

	m, err := MergeRowGroups(
		[]RowGroup{fa.RowGroups()[0], fb.RowGroups()[0]},
		SortingRowGroupConfig(SortingColumns(Ascending("key")), DropDuplicatedRows(true)),
	)
	if err != nil {
		t.Fatal(err)
	}
	if seg, ok := m.(*sortedSegmentRowGroup); ok {
		for _, s := range seg.segments {
			if _, isRange := s.(*rowRangeRowGroup); isRange {
				t.Fatal("refinement must not fire when dropping duplicated rows")
			}
		}
	}

	rows := m.Rows()
	defer rows.Close()
	var keys []int64
	buf := make([]Row, 64)
	for {
		n, err := rows.ReadRows(buf)
		for _, row := range buf[:n] {
			keys = append(keys, row[0].Int64())
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	// Deduplicated union of [0,4999] and [4500,9499] is [0,9499].
	if len(keys) != 9500 {
		t.Fatalf("deduplicated to %d rows, want 9500", len(keys))
	}
	for i, k := range keys {
		if k != int64(i) {
			t.Fatalf("key %d at position %d", k, i)
		}
	}
}

// refineWriteRow includes a repeated column so bloom sizing must handle
// inexact range-view value counts.
type refineWriteRow struct {
	Key  int64   `parquet:"key"`
	Src  string  `parquet:"src"`
	List []int32 `parquet:"list,list"`
}

// TestMergeRefinementWrite writes refined merges through WriteRowGroup and
// verifies that the streamed regions take the column-oriented fast paths, that
// the output matches the row-path reference, and that a bloom filter on a
// repeated column is built exactly despite range views only knowing an upper
// bound of their value count.
func TestMergeRefinementWrite(t *testing.T) {
	newFile := func(src string, start, n int64) *File {
		rows := make([]refineWriteRow, n)
		for i := range rows {
			rows[i] = refineWriteRow{Key: start + int64(i), Src: fmt.Sprintf("%s-%d", src, i)}
			for j := range int(start+int64(i)) % 3 {
				rows[i].List = append(rows[i].List, int32(j))
			}
		}
		var buf bytes.Buffer
		w := NewGenericWriter[refineWriteRow](&buf,
			SortingWriterConfig(SortingColumns(Ascending("key"))), PageBufferSize(512))
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}

	// Chain with ~4% boundary overlaps.
	files := []*File{
		newFile("a", 0, 5000),
		newFile("b", 4800, 5000),
		newFile("c", 9600, 5000),
	}

	write := func(refine bool, opts ...WriterOption) ([]byte, int64) {
		defer func(prev bool) { disableMergeRefinement = prev }(disableMergeRefinement)
		disableMergeRefinement = !refine
		rgs := make([]RowGroup, len(files))
		for i, f := range files {
			rgs[i] = f.RowGroups()[0]
		}
		m, err := MergeRowGroups(rgs,
			&RowGroupConfig{Schema: rgs[0].Schema()},
			SortingRowGroupConfig(SortingColumns(Ascending("key"))),
		)
		if err != nil {
			t.Fatal(err)
		}
		var dst bytes.Buffer
		opts = append(opts, SortingWriterConfig(SortingColumns(Ascending("key"))))
		w := NewGenericWriter[refineWriteRow](&dst, opts...)
		before := reencodePathCounter.Load()
		if _, err := w.WriteRowGroup(m); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return dst.Bytes(), reencodePathCounter.Load() - before
	}

	refined, l3 := write(true)
	reference, _ := write(false)

	if l3 == 0 {
		t.Fatal("expected refined merge to take the column-oriented fast path for streamed regions")
	}

	readAll := func(b []byte) []refineWriteRow {
		r := NewGenericReader[refineWriteRow](bytes.NewReader(b))
		defer r.Close()
		out := make([]refineWriteRow, 16000)
		n, _ := r.Read(out)
		return out[:n]
	}
	gotR := readAll(refined)
	gotRef := readAll(reference)
	if len(gotR) != len(gotRef) {
		t.Fatalf("refined write has %d rows, reference %d", len(gotR), len(gotRef))
	}
	for i := 1; i < len(gotR); i++ {
		if gotR[i].Key < gotR[i-1].Key {
			t.Fatalf("refined write output not sorted at %d", i)
		}
	}

	t.Run("bloom_on_repeated_column", func(t *testing.T) {
		out, _ := write(true, BloomFilters(SplitBlockFilter(10, "list", "list", "element")))
		f, err := OpenFile(bytes.NewReader(out), int64(len(out)))
		if err != nil {
			t.Fatal(err)
		}
		checked := 0
		for _, rg := range f.RowGroups() {
			var listChunk ColumnChunk
			for _, c := range rg.ColumnChunks() {
				if c.Type().Kind() == Int32 {
					listChunk = c
				}
			}
			bf := listChunk.BloomFilter()
			if bf == nil {
				continue // row groups whose column had no filter written
			}
			ok, err := bf.Check(ValueOf(int32(0)))
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				t.Fatal("bloom filter misses value 0, present in every non-empty list")
			}
			checked++
		}
		if checked == 0 {
			t.Fatal("no bloom filters found in refined output")
		}
	})
}

func benchmarkMergeRefinement(b *testing.B, mode string, refine bool, write bool) {
	const numFiles, rowsPerFile = 8, 20_000
	files := make([]*File, numFiles)
	for i := range files {
		var start int64
		switch mode {
		case "chain": // ~2% boundary overlap with the next file
			start = int64(i) * (rowsPerFile - rowsPerFile/50)
		case "full_overlap":
			start = int64(i) // all files cover ~the same range
		case "slivers": // ~50% overlap: lone stretches straddle the floor
			start = int64(i) * rowsPerFile / 2
		}
		rows := make([]benchRow, rowsPerFile)
		for j := range rows {
			id := start + int64(j)
			rows[j] = benchRow{ID: id, Name: fmt.Sprintf("c%d", id%32), Email: fmt.Sprintf("u%d@x.com", id), Score: float64(id), Flag: id%2 == 0, Count: int32(id % 1000)}
		}
		var buf bytes.Buffer
		w := NewGenericWriter[benchRow](&buf, SortingWriterConfig(SortingColumns(Ascending("id"))), PageBufferSize(4096))
		if _, err := w.Write(rows); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			b.Fatal(err)
		}
		files[i] = f
	}

	defer func(prev bool) { disableMergeRefinement = prev }(disableMergeRefinement)
	disableMergeRefinement = !refine

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rgs := make([]RowGroup, numFiles)
		for i, f := range files {
			rgs[i] = f.RowGroups()[0]
		}
		m, err := MergeRowGroups(rgs,
			&RowGroupConfig{Schema: rgs[0].Schema()},
			SortingRowGroupConfig(SortingColumns(Ascending("id"))),
		)
		if err != nil {
			b.Fatal(err)
		}
		if write {
			w := NewGenericWriter[benchRow](io.Discard, SortingWriterConfig(SortingColumns(Ascending("id"))))
			if _, err := w.WriteRowGroup(m); err != nil {
				b.Fatal(err)
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
		} else {
			rows := m.Rows()
			buf := make([]Row, 256)
			for {
				_, err := rows.ReadRows(buf)
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			rows.Close()
		}
	}
}

func BenchmarkMergeRefinement(b *testing.B) {
	for _, mode := range []string{"chain", "full_overlap", "slivers"} {
		for _, op := range []string{"read", "write"} {
			write := op == "write"
			b.Run(fmt.Sprintf("%s/%s/refined", mode, op), func(b *testing.B) { benchmarkMergeRefinement(b, mode, true, write) })
			b.Run(fmt.Sprintf("%s/%s/baseline", mode, op), func(b *testing.B) { benchmarkMergeRefinement(b, mode, false, write) })
		}
	}
}

// Embedding FileRowGroup promotes its chunk transparency marker, but its Rows
// come from the converted view.
type convertedFileGroup struct {
	*FileRowGroup
	converted RowGroup
}

func (g convertedFileGroup) Schema() *Schema             { return g.converted.Schema() }
func (g convertedFileGroup) ColumnChunks() []ColumnChunk { return g.converted.ColumnChunks() }
func (g convertedFileGroup) Rows() Rows                  { return g.converted.Rows() }

func TestMergeRefinementConversion(t *testing.T) {
	tsSchema := func(key, payload TimeUnit) *Schema {
		return NewSchema("row", Group{"k": Timestamp(key), "v": Timestamp(payload)})
	}
	target := tsSchema(Microsecond, Microsecond)

	writeFile := func(s *Schema, rows []Row, sorting ...SortingColumn) *File {
		t.Helper()
		var buf bytes.Buffer
		w := NewWriter(&buf, s, PageBufferSize(512), SortingWriterConfig(SortingColumns(sorting...)))
		if _, err := w.WriteRows(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}

	tsRows := func(s *Schema, start int64, n int, value int64) []Row {
		kLeaf, _ := s.Lookup("k")
		vLeaf, _ := s.Lookup("v")
		rows := make([]Row, n)
		for i := range rows {
			kv := Int64Value(start+int64(i)).Level(0, kLeaf.MaxDefinitionLevel, kLeaf.ColumnIndex)
			vv := Int64Value(value).Level(0, vLeaf.MaxDefinitionLevel, vLeaf.ColumnIndex)
			if kLeaf.ColumnIndex < vLeaf.ColumnIndex {
				rows[i] = Row{kv, vv}
			} else {
				rows[i] = Row{vv, kv}
			}
		}
		return rows
	}

	tsFile := func(s *Schema, start int64, n int, value int64) RowGroup {
		t.Helper()
		return writeFile(s, tsRows(s, start, n, value), Ascending("k")).RowGroups()[0]
	}

	checkKV := func(t *testing.T, group RowGroup, wantKeys []int64, wantVal int64) {
		t.Helper()
		checkRows := func(t *testing.T, rows []Row) {
			t.Helper()
			if len(rows) != len(wantKeys) {
				t.Fatalf("got %d rows, want %d", len(rows), len(wantKeys))
			}
			for i, row := range rows {
				if row[0].IsNull() || row[1].IsNull() {
					t.Fatalf("row %d: unexpected null in %v", i, row)
				}
				if row[0].Int64() != wantKeys[i] || row[1].Int64() != wantVal {
					t.Fatalf("row %d: got (%d, %d), want (%d, %d)", i, row[0].Int64(), row[1].Int64(), wantKeys[i], wantVal)
				}
			}
		}
		t.Run("Rows", func(t *testing.T) {
			checkRows(t, readRowGroupRows(t, group))
		})
		t.Run("WriteRowGroup", func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf, group.Schema(), SortingWriterConfig(SortingColumns(Ascending("k"))))
			n, err := w.WriteRowGroup(group)
			if err != nil {
				t.Fatal(err)
			}
			if n != int64(len(wantKeys)) {
				t.Fatalf("wrote %d rows, want %d", n, len(wantKeys))
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			checkRows(t, readAllRows(t, buf.Bytes()))
		})
	}

	a := tsFile(tsSchema(Microsecond, Millisecond), 9000, 4000, 7)
	b := tsFile(target, 10900, 200, 7000)

	var wantKeys []int64
	for i := int64(9000); i < 13000; i++ {
		wantKeys = append(wantKeys, i)
		if i >= 10900 && i < 11100 {
			wantKeys = append(wantKeys, i)
		}
	}

	t.Run("payload", func(t *testing.T) {
		merged, err := MergeRowGroups([]RowGroup{a, b}, target)
		if err != nil {
			t.Fatal(err)
		}
		seg, ok := merged.(*sortedSegmentRowGroup)
		if !ok {
			t.Fatalf("expected *sortedSegmentRowGroup from refinement, got %T", merged)
		}
		slicedConverted := 0
		for _, s := range seg.segments {
			if _, ok := s.(*convertedRowGroup); ok {
				slicedConverted++
			}
		}
		if slicedConverted < 2 {
			t.Fatalf("expected at least 2 sliced *convertedRowGroup segments, got %d", slicedConverted)
		}
		checkKV(t, merged, wantKeys, 7000)

		// Seeking into the first and last sliced segments preserves conversion.
		for _, pos := range []int64{10, int64(len(wantKeys)) - 10} {
			r := merged.Rows()
			if err := r.SeekToRow(pos); err != nil {
				r.Close()
				t.Fatalf("SeekToRow(%d): %v", pos, err)
			}
			buf := make([]Row, 1)
			n, err := r.ReadRows(buf)
			r.Close()
			if err != nil || n != 1 {
				t.Fatalf("ReadRows after SeekToRow(%d): n=%d err=%v", pos, n, err)
			}
			if buf[0][0].Int64() != wantKeys[pos] || buf[0][1].Int64() != 7000 {
				t.Fatalf("row %d after seek: got (%d, %d), want (%d, 7000)", pos, buf[0][0].Int64(), buf[0][1].Int64(), wantKeys[pos])
			}
		}
	})

	t.Run("reorderedColumns", func(t *testing.T) {
		type reversedRow struct {
			V int64 `parquet:"v,timestamp(millisecond)"`
			K int64 `parquet:"k,timestamp(microsecond)"`
		}
		revSchema := SchemaOf(&reversedRow{})
		vLeaf, _ := revSchema.Lookup("v")
		kLeaf, _ := revSchema.Lookup("k")
		if vLeaf.ColumnIndex != 0 || kLeaf.ColumnIndex != 1 {
			t.Fatalf("expected reversed column order (v=0, k=1), got v=%d k=%d", vLeaf.ColumnIndex, kLeaf.ColumnIndex)
		}
		revA := tsFile(revSchema, 9000, 4000, 7)
		merged, err := MergeRowGroups([]RowGroup{revA, b}, target)
		if err != nil {
			t.Fatal(err)
		}
		checkKV(t, merged, wantKeys, 7000)
	})

	t.Run("numericWidening", func(t *testing.T) {
		narrow := NewSchema("row", Group{"k": Int(64), "v": Int(32)})
		wide := NewSchema("row", Group{"k": Int(64), "v": Int(64)})
		nRows := make([]Row, 4000)
		for i := range nRows {
			nRows[i] = Row{Int64Value(9000+int64(i)).Level(0, 0, 0), Int32Value(42).Level(0, 0, 1)}
		}
		wRows := make([]Row, 200)
		for i := range wRows {
			wRows[i] = Row{Int64Value(10900+int64(i)).Level(0, 0, 0), Int64Value(42).Level(0, 0, 1)}
		}
		fa := writeFile(narrow, nRows, Ascending("k")).RowGroups()[0]
		fb := writeFile(wide, wRows, Ascending("k")).RowGroups()[0]
		merged, err := MergeRowGroups([]RowGroup{fa, fb}, wide)
		if err != nil {
			t.Fatal(err)
		}
		checkKV(t, merged, wantKeys, 42)
	})

	t.Run("optionalLevels", func(t *testing.T) {
		req := NewSchema("row", Group{"k": Int(64), "v": Int(64)})
		opt := NewSchema("row", Group{"k": Int(64), "v": Optional(Int(64))})
		fa := tsFile(req, 9000, 4000, 7)
		fb := tsFile(opt, 10900, 200, 7)
		merged, err := MergeRowGroups([]RowGroup{fa, fb}, opt)
		if err != nil {
			t.Fatal(err)
		}
		checkKV(t, merged, wantKeys, 7)
	})

	t.Run("sparseProjectionAndRepeatedSource", func(t *testing.T) {
		wide := NewSchema("row", Group{
			"a0": Int(32),
			"a1": Repeated(Int(32)),
			"a2": Int(32),
			"a3": Int(32),
			"a4": Int(32),
			"a5": Int(32),
			"a6": Int(32),
			"a7": Int(32),
			"k":  Timestamp(Microsecond),
			"v":  Timestamp(Millisecond),
		})
		kLeaf, _ := wide.Lookup("k")
		vLeaf, _ := wide.Lookup("v")
		a1Leaf, _ := wide.Lookup("a1")
		rows := make([]Row, 4000)
		for i := range rows {
			var vals []Value
			for col := range 10 {
				switch col {
				case a1Leaf.ColumnIndex:
					vals = append(vals, Int32Value(1).Level(0, 1, col), Int32Value(2).Level(1, 1, col))
				case kLeaf.ColumnIndex:
					vals = append(vals, Int64Value(9000+int64(i)).Level(0, 0, col))
				case vLeaf.ColumnIndex:
					vals = append(vals, Int64Value(7).Level(0, 0, col))
				default:
					vals = append(vals, Int32Value(0).Level(0, 0, col))
				}
			}
			rows[i] = vals
		}
		fa := writeFile(wide, rows, Ascending("k")).RowGroups()[0]
		merged, err := MergeRowGroups([]RowGroup{fa, b}, target)
		if err != nil {
			t.Fatal(err)
		}
		checkKV(t, merged, wantKeys, 7000)
	})

	t.Run("missingColumn", func(t *testing.T) {
		srcSchema := NewSchema("row", Group{"k": Int(64), "v": Int(64)})
		dstSchema := NewSchema("row", Group{"k": Int(64), "v": Int(64), "extra": Optional(Int(32))})
		eLeaf, _ := dstSchema.Lookup("extra")
		kLeaf, _ := dstSchema.Lookup("k")
		vLeaf, _ := dstSchema.Lookup("v")
		fa := tsFile(srcSchema, 9000, 4000, 7)
		bRows := make([]Row, 200)
		for i := range bRows {
			row := make(Row, 3)
			row[eLeaf.ColumnIndex] = Int32Value(99).Level(0, 1, eLeaf.ColumnIndex)
			row[kLeaf.ColumnIndex] = Int64Value(10900+int64(i)).Level(0, 0, kLeaf.ColumnIndex)
			row[vLeaf.ColumnIndex] = Int64Value(7).Level(0, 0, vLeaf.ColumnIndex)
			bRows[i] = row
		}
		fb := writeFile(dstSchema, bRows, Ascending("k")).RowGroups()[0]
		merged, err := MergeRowGroups([]RowGroup{fa, fb}, dstSchema)
		if err != nil {
			t.Fatal(err)
		}
		verify := func(t *testing.T, rows []Row) {
			t.Helper()
			if len(rows) != len(wantKeys) {
				t.Fatalf("got %d rows, want %d", len(rows), len(wantKeys))
			}
			nonNull := 0
			for i, row := range rows {
				if row[kLeaf.ColumnIndex].Int64() != wantKeys[i] || row[vLeaf.ColumnIndex].Int64() != 7 {
					t.Fatalf("row %d: got %v, want key %d val 7", i, row, wantKeys[i])
				}
				if !row[eLeaf.ColumnIndex].IsNull() {
					if row[eLeaf.ColumnIndex].Int32() != 99 {
						t.Fatalf("row %d: got extra=%d, want 99", i, row[eLeaf.ColumnIndex].Int32())
					}
					nonNull++
				}
			}
			if nonNull != 200 {
				t.Fatalf("got %d non-null extra values, want 200", nonNull)
			}
		}
		t.Run("Rows", func(t *testing.T) { verify(t, readRowGroupRows(t, merged)) })
		t.Run("WriteRowGroup", func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf, dstSchema, SortingWriterConfig(SortingColumns(Ascending("k"))))
			if _, err := w.WriteRowGroup(merged); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			verify(t, readAllRows(t, buf.Bytes()))
		})
	})

	t.Run("customConversion", func(t *testing.T) {
		conv, err := Convert(target, a.Schema())
		if err != nil {
			t.Fatal(err)
		}
		custom := ConvertRowGroup(a, struct{ Conversion }{conv})
		merged, err := MergeRowGroups([]RowGroup{custom, b}, target)
		if err != nil {
			t.Fatal(err)
		}
		checkKV(t, merged, wantKeys, 7000)
	})

	t.Run("overflowInLoneStretch", func(t *testing.T) {
		rows := tsRows(tsSchema(Microsecond, Millisecond), 9000, 4000, 7)
		rows[1][1] = Int64Value(math.MaxInt64).Level(0, 0, 1)
		overflowA := writeFile(tsSchema(Microsecond, Millisecond), rows, Ascending("k")).RowGroups()[0]
		merged, err := MergeRowGroups([]RowGroup{overflowA, b}, target)
		if err != nil {
			t.Fatal(err)
		}
		t.Run("Rows", func(t *testing.T) {
			r := merged.Rows()
			defer r.Close()
			buf := make([]Row, 64)
			for {
				_, err := r.ReadRows(buf)
				if errors.Is(err, ErrInvalidConversion) {
					return
				}
				if err != nil {
					t.Fatalf("got error %v, want ErrInvalidConversion", err)
				}
			}
		})
		t.Run("WriteRowGroup", func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf, target, SortingWriterConfig(SortingColumns(Ascending("k"))))
			_, err := w.WriteRowGroup(merged)
			if !errors.Is(err, ErrInvalidConversion) {
				t.Fatalf("WriteRowGroup error = %v, want ErrInvalidConversion", err)
			}
		})
	})

	t.Run("nonTransparentWrappersNotSliced", func(t *testing.T) {
		conv, err := Convert(target, a.Schema())
		if err != nil {
			t.Fatal(err)
		}
		convA := ConvertRowGroup(a, conv)

		t.Run("opaqueWrapper", func(t *testing.T) {
			merged, err := MergeRowGroups([]RowGroup{struct{ RowGroup }{convA}, b}, target)
			if err != nil {
				t.Fatal(err)
			}
			checkKV(t, merged, wantKeys, 7000)
		})

		t.Run("embeddedFileRowGroup", func(t *testing.T) {
			wrapped := convertedFileGroup{FileRowGroup: a.(*FileRowGroup), converted: convA}
			merged, err := MergeRowGroups([]RowGroup{wrapped, b}, target)
			if err != nil {
				t.Fatal(err)
			}
			checkKV(t, merged, wantKeys, 7000)
		})

		t.Run("priorDisjointMerge", func(t *testing.T) {
			a1 := tsFile(tsSchema(Microsecond, Millisecond), 0, 2000, 7)
			b1 := tsFile(target, 3000, 2000, 7000)
			first, err := MergeRowGroups([]RowGroup{a1, b1}, target)
			if err != nil {
				t.Fatal(err)
			}
			next := tsFile(target, 4000, 100, 7000)
			merged, err := MergeRowGroups([]RowGroup{first, next}, target)
			if err != nil {
				t.Fatal(err)
			}
			var keys []int64
			for i := range int64(2000) {
				keys = append(keys, i)
			}
			for i := int64(3000); i < 5000; i++ {
				keys = append(keys, i)
				if i >= 4000 && i < 4100 {
					keys = append(keys, i)
				}
			}
			checkKV(t, merged, keys, 7000)
		})

		t.Run("priorDedupRowGroup", func(t *testing.T) {
			dupRows := make([]Row, 4000)
			for i := range dupRows {
				dupRows[i] = Row{Int64Value(int64(i/2)).Level(0, 0, 0), Int64Value(7000).Level(0, 0, 1)}
			}
			fDup := writeFile(target, dupRows, Ascending("k")).RowGroups()[0]
			deduped, err := MergeRowGroups([]RowGroup{fDup}, target, SortingRowGroupConfig(SortingColumns(Ascending("k")), DropDuplicatedRows(true)))
			if err != nil {
				t.Fatal(err)
			}
			next := tsFile(target, 1500, 100, 7000)
			merged, err := MergeRowGroups([]RowGroup{deduped, next}, target)
			if err != nil {
				t.Fatal(err)
			}
			var keys []int64
			for i := range int64(2000) {
				keys = append(keys, i)
				if i >= 1500 && i < 1600 {
					keys = append(keys, i)
				}
			}
			checkKV(t, merged, keys, 7000)
		})
	})

	t.Run("convertRowGroupPreservesConcreteChunkTypes", func(t *testing.T) {
		conv, err := Convert(target, a.Schema())
		if err != nil {
			t.Fatal(err)
		}

		// File-backed row group keeps *FileColumnChunk and its indexes for same-index columns.
		fileConv := ConvertRowGroup(a, conv)
		fc, ok := fileConv.ColumnChunks()[0].(*FileColumnChunk)
		if !ok {
			t.Fatalf("file path chunk[0] = %T, want *FileColumnChunk", fileConv.ColumnChunks()[0])
		}
		if ci, err := fc.ColumnIndex(); err != nil || ci == nil {
			t.Fatalf("file path ColumnIndex = (%v, %v), want non-nil", ci, err)
		}
		if oi, err := fc.OffsetIndex(); err != nil || oi == nil {
			t.Fatalf("file path OffsetIndex = (%v, %v), want non-nil", oi, err)
		}

		// Buffer-backed row group keeps ColumnBuffer and its indexes for same-index columns.
		buf := NewBuffer(a.Schema(), SortingRowGroupConfig(SortingColumns(Ascending("k"))))
		if _, err := buf.WriteRows(tsRows(a.Schema(), 9000, 4, 7)); err != nil {
			t.Fatal(err)
		}
		bufConv := ConvertRowGroup(buf, conv)
		cb, ok := bufConv.ColumnChunks()[0].(ColumnBuffer)
		if !ok {
			t.Fatalf("buffer path chunk[0] = %T, want ColumnBuffer", bufConv.ColumnChunks()[0])
		}
		if ci, err := cb.ColumnIndex(); err != nil || ci == nil {
			t.Fatalf("buffer path ColumnIndex = (%v, %v), want non-nil", ci, err)
		}
		if oi, err := cb.OffsetIndex(); err != nil || oi == nil {
			t.Fatalf("buffer path OffsetIndex = (%v, %v), want non-nil", oi, err)
		}
	})

	t.Run("sliceConvertedRowGroupMetadata", func(t *testing.T) {
		conv, err := Convert(target, a.Schema())
		if err != nil {
			t.Fatal(err)
		}
		convA := ConvertRowGroup(a, conv)
		sliced := sliceRowGroup(convA, 100, 250)
		if sliced.NumRows() != 250 {
			t.Fatalf("NumRows = %d, want 250", sliced.NumRows())
		}
		if !EqualNodes(sliced.Schema(), target) {
			t.Fatalf("unexpected schema: %v", sliced.Schema())
		}
		if len(sliced.SortingColumns()) != 1 {
			t.Fatalf("SortingColumns len = %d, want 1", len(sliced.SortingColumns()))
		}
		for i, chunk := range sliced.ColumnChunks() {
			if chunk.Column() != i {
				t.Fatalf("chunk[%d].Column() = %d, want %d", i, chunk.Column(), i)
			}
			if _, err := chunk.ColumnIndex(); err != ErrMissingColumnIndex {
				t.Fatalf("chunk[%d].ColumnIndex() err = %v, want ErrMissingColumnIndex", i, err)
			}
			if _, err := chunk.OffsetIndex(); err != ErrMissingOffsetIndex {
				t.Fatalf("chunk[%d].OffsetIndex() err = %v, want ErrMissingOffsetIndex", i, err)
			}
			if bf := chunk.BloomFilter(); bf != nil {
				t.Fatalf("chunk[%d].BloomFilter() = %v, want nil", i, bf)
			}
		}
		var keys []int64
		for i := int64(9100); i < 9350; i++ {
			keys = append(keys, i)
		}
		checkKV(t, sliced, keys, 7000)
	})
}

// A key whose type differs between files must not send every row through the
// merge when its page bounds can still be compared.
func TestMergeRowGroupsOfDifferentKeyTypesKeepsSegments(t *testing.T) {
	type int32Row struct {
		Key int32 `parquet:"key"`
	}
	type int64Row struct {
		Key int64 `parquet:"key"`
	}
	type stringRow struct {
		Key string `parquet:"key"`
	}
	type bytesRow struct {
		Key []byte `parquet:"key"`
	}
	for _, test := range []struct {
		name      string
		rowGroups []RowGroup
	}{
		{"int32 and int64", []RowGroup{
			sortedBufferOf(t, int32Row{-3}, int32Row{2}),
			sortedBufferOf(t, int64Row{-7}, int64Row{-5}),
		}},
		{"string and bytes", []RowGroup{
			sortedBufferOf(t, stringRow{"a"}, stringRow{"b"}),
			sortedBufferOf(t, bytesRow{[]byte("c")}, bytesRow{[]byte("d")}),
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			merged, err := MergeRowGroups(test.rowGroups)
			if err != nil {
				t.Fatal(err)
			}
			segments, ok := merged.(*sortedSegmentRowGroup)
			if !ok || len(segments.segments) != 2 {
				t.Fatalf("got %T, want two independent segments", merged)
			}
		})
	}
}

func sortedBufferOf[T any](t *testing.T, rows ...T) RowGroup {
	t.Helper()
	buffer := NewGenericBuffer[T](SortingRowGroupConfig(SortingColumns(Ascending("key"))))
	if _, err := buffer.Write(rows); err != nil {
		t.Fatal(err)
	}
	return buffer
}
