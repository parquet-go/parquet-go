package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/variant"
)

// TestVariantReaderDictionaryAcrossRowGroups checks that a VariantReader
// decodes every column chunk with that chunk's own dictionary.
//
// A reader over MultiRowGroup, whether that is one file with several row
// groups or row groups stitched from several files, walks each chunk's
// pages in order. Each chunk has its own dictionary. The cases cover one
// and many row groups, the same dictionary, a different dictionary of equal
// size, a larger one, a smaller one, plain chunks mixed with dictionary
// chunks, empty and non-empty chunks, and zero, one, and many rows.
func TestVariantReaderDictionaryAcrossRowGroups(t *testing.T) {
	tests := []dictRowGroupCase{
		{
			name:   "one-group-one-row",
			groups: []dictGroup{{dict: true, keys: []int{4}}},
		},
		{
			name:   "one-group-many-rows",
			groups: []dictGroup{{dict: true, keys: repeatKeys([]int{3, 1, 4, 1}, 32)}},
		},
		{
			name:   "one-group-plain",
			groups: []dictGroup{{dict: false, keys: repeatKeys([]int{2, 0, 5}, 16)}},
		},
		{
			name:   "zero-rows",
			groups: []dictGroup{{dict: true}},
		},
		{
			// Each row group builds its own dictionary from the values it
			// contains, so groups share a dictionary only when they introduce
			// the same values in the same order.
			name: "same-dictionary",
			groups: []dictGroup{
				{dict: true, keys: []int{2, 5, 9, 2, 5, 9, 2}},
				{dict: true, keys: []int{2, 5, 9, 9, 2}},
				{dict: true, keys: []int{2, 5, 9}},
			},
		},
		{
			name: "same-dictionary-one-row",
			groups: []dictGroup{
				{dict: true, keys: repeatKeys([]int{4}, 16)},
				{dict: true, keys: []int{4}},
			},
		},
		{
			name: "different-dictionary",
			groups: []dictGroup{
				{dict: true, keys: []int{1, 2, 1, 2}},
				{dict: true, keys: []int{3, 4, 3, 4}},
			},
		},
		{
			name: "larger-dictionary",
			groups: []dictGroup{
				{dict: true, keys: []int{1, 2, 1}},
				{dict: true, keys: []int{3, 4, 5, 6, 3}},
			},
		},
		{
			name: "smaller-dictionary",
			groups: []dictGroup{
				{dict: true, keys: []int{1, 2, 3, 4, 1}},
				{dict: true, keys: []int{8, 9, 8}},
			},
		},
		{
			name: "reordered-dictionary",
			groups: []dictGroup{
				{dict: true, keys: []int{2, 5, 9, 2}},
				{dict: true, keys: []int{9, 5, 2, 9}},
			},
		},
		{
			name: "many-groups",
			groups: []dictGroup{
				{dict: true, keys: []int{7}},
				{dict: true, keys: []int{1, 4, 2, 4}},
				{dict: true, keys: []int{8, 8}},
				{dict: true, keys: []int{3, 5, 3, 5, 3}},
			},
		},
		{
			name: "one-row-groups",
			groups: []dictGroup{
				{dict: true, keys: []int{1}},
				{dict: true, keys: []int{2}},
				{dict: true, keys: []int{3}},
				{dict: true, keys: []int{4}},
			},
		},
		{
			name:     "small-pages",
			pageSize: 1,
			groups: []dictGroup{
				{dict: true, keys: repeatKeys([]int{1, 2, 3}, 200)},
				{dict: true, keys: repeatKeys([]int{4, 5, 6, 7, 8}, 40)},
			},
		},
		{
			name: "empty-string",
			groups: []dictGroup{
				{dict: true, keys: []int{0, 1, 0, 1}},
				{dict: true, keys: []int{4}},
			},
		},
		{
			name: "null-rows",
			groups: []dictGroup{
				{dict: true, keys: []int{1, -1, 2, -1, 1, -1}},
				{dict: true, keys: []int{-1, 4, -1, 5, 4}},
			},
		},
		{
			name: "all-null-then-values",
			groups: []dictGroup{
				{dict: true, keys: []int{-1, -1, -1}},
				{dict: true, keys: []int{1, 2, 3}},
			},
		},
		{
			name: "dict-then-plain",
			groups: []dictGroup{
				{dict: true, keys: []int{1, 2, 1, 2}},
				{dict: false, keys: []int{3, 4, 5, 3}},
			},
		},
		{
			name: "plain-then-dict",
			groups: []dictGroup{
				{dict: false, keys: []int{1, 2, 1}},
				{dict: true, keys: []int{6, 7, 8, 6}},
			},
		},
		{
			name: "dict-plain-dict",
			groups: []dictGroup{
				{dict: true, keys: []int{1, 2, 1}},
				{dict: false, keys: []int{3, 4, 3, 4}},
				{dict: true, keys: []int{5, 6, 7, 5}},
			},
		},
		{
			name: "plain-dict-plain",
			groups: []dictGroup{
				{dict: false, keys: []int{1, 2}},
				{dict: true, keys: []int{3, 4, 3}},
				{dict: false, keys: []int{8, 9, 8, 9}},
			},
		},
		{
			name: "zero-before",
			groups: []dictGroup{
				{dict: true},
				{dict: true, keys: []int{1, 2, 3, 1}},
			},
		},
		{
			name: "zero-between",
			groups: []dictGroup{
				{dict: true, keys: []int{1, 2, 1}},
				{dict: true},
				{dict: true, keys: []int{3, 4, 5, 3}},
			},
		},
		{
			name: "zero-after",
			groups: []dictGroup{
				{dict: true, keys: []int{4, 5, 4, 5}},
				{dict: true},
			},
		},
		{
			name: "unsorted-values",
			groups: []dictGroup{
				{dict: true, keys: []int{9, 1, 8, 1, 9}},
				{dict: true, keys: []int{2, 7, 2}},
				{dict: true, keys: []int{6, 0, 4, 6}},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			built := test.build(t)
			if built.rg.NumRows() != int64(len(built.want)) {
				t.Fatalf("NumRows = %d, want %d", built.rg.NumRows(), len(built.want))
			}

			alone, alonePresent := built.readGroups(t, 7)
			assertVariantRows(t, alone, alonePresent, built.want, built.present)

			windows := []int{1, len(built.want) + 10}
			if n := built.firstGroupRows(); n > 1 {
				windows = append(windows, n)
			}
			for _, window := range windows {
				t.Run(fmt.Sprintf("window-%d", window), func(t *testing.T) {
					got, present := readVariantMerged(t, built.rg, window)
					assertVariantRows(t, got, present, built.want, built.present)
				})
			}

			t.Run("next-zero", func(t *testing.T) {
				s := openVariantSession(t, built.rg)
				defer s.Close()
				n, err := s.r.Next(0)
				if n != 0 || err != nil {
					t.Fatalf("Next(0) = (%d, %v), want (0, nil)", n, err)
				}
				if len(built.want) == 0 {
					n, err = s.r.Next(1)
					if n != 0 || err != io.EOF {
						t.Fatalf("Next(1) on zero rows = (%d, %v), want (0, EOF)", n, err)
					}
					return
				}
				got, present := s.readAll(3)
				assertVariantRows(t, got, present, built.want, built.present)
			})

			if len(built.want) >= 2 {
				t.Run("next-zero-after-row", func(t *testing.T) {
					s := openVariantSession(t, built.rg)
					defer s.Close()
					head, headPresent := s.readN(1, 1)
					n, err := s.r.Next(0)
					if n != 0 || err != nil {
						t.Fatalf("Next(0) = (%d, %v), want (0, nil)", n, err)
					}
					tail, tailPresent := s.readAll(1)
					assertVariantRows(t, append(head, tail...), append(headPresent, tailPresent...), built.want, built.present)
				})
			}

			if len(built.want) > 0 {
				t.Run("seek-last-then-start", func(t *testing.T) {
					s := openVariantSession(t, built.rg)
					defer s.Close()
					last := int64(len(built.want) - 1)
					if err := s.r.SeekToRow(last); err != nil {
						t.Fatalf("SeekToRow(%d): %v", last, err)
					}
					got, present := s.readAll(1)
					assertVariantRows(t, got, present, built.want[last:], built.present[last:])
					if err := s.r.SeekToRow(0); err != nil {
						t.Fatal(err)
					}
					got, present = s.readAll(5)
					assertVariantRows(t, got, present, built.want, built.present)
				})
			}

			if start, ok := built.lastGroupStart(); ok && start > 0 {
				t.Run("seek-after-prefix", func(t *testing.T) {
					s := openVariantSession(t, built.rg)
					defer s.Close()
					head, headPresent := s.readN(start, 1)
					assertVariantRows(t, head, headPresent, built.want[:start], built.present[:start])
					if err := s.r.SeekToRow(int64(start)); err != nil {
						t.Fatalf("SeekToRow(%d): %v", start, err)
					}
					tail, tailPresent := s.readAll(4)
					assertVariantRows(t, tail, tailPresent, built.want[start:], built.present[start:])
				})
			}
		})
	}
}

type dictGroup struct {
	dict bool
	keys []int // negative keys are null variant rows; an empty slice is a zero-row group
}

type dictRowGroupCase struct {
	name     string
	groups   []dictGroup
	pageSize int
}

type dictBuilt struct {
	rg      parquet.RowGroup
	keep    []any // retains file bytes and readers for the life of the test
	groups  []parquet.RowGroup
	want    []variant.Value
	present []bool
	starts  []int
}

func (c dictRowGroupCase) build(t *testing.T) dictBuilt {
	t.Helper()
	sameEncoding := true
	for _, g := range c.groups {
		if len(g.keys) > 0 && g.dict != c.groups[0].dict {
			sameEncoding = false
			break
		}
	}
	singleFile := sameEncoding && !c.hasEmptyGroup()
	if singleFile {
		return c.buildFile(t)
	}
	return c.buildPieces(t)
}

func (c dictRowGroupCase) hasEmptyGroup() bool {
	for _, g := range c.groups {
		if len(g.keys) == 0 {
			return true
		}
	}
	return false
}

func (c dictRowGroupCase) buildFile(t *testing.T) dictBuilt {
	t.Helper()
	dict := true
	if len(c.groups) > 0 {
		dict = c.groups[0].dict
	}
	schema := dictVariantSchema(t, dict)
	buf := new(bytes.Buffer)
	opts := []parquet.WriterOption{schema}
	if c.pageSize > 0 {
		opts = append(opts, parquet.PageBufferSize(c.pageSize))
	}
	w := parquet.NewGenericWriter[shreddedVariantRow](buf, opts...)
	var built dictBuilt
	for i, g := range c.groups {
		built.starts = append(built.starts, len(built.want))
		rows, want, present := dictRows(g.keys)
		built.want = append(built.want, want...)
		built.present = append(built.present, present...)
		if _, err := w.Write(rows); err != nil {
			t.Fatalf("group %d write: %v", i, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("group %d flush: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	data := bytes.Clone(buf.Bytes())
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	built.keep = []any{data, f}
	if len(f.RowGroups()) != len(c.groups) {
		t.Fatalf("row groups = %d, want %d", len(f.RowGroups()), len(c.groups))
	}
	built.groups = append(built.groups, f.RowGroups()...)
	for i, g := range c.groups {
		c.checkDictionary(t, built.groups[i], g)
	}
	built.rg = parquet.MultiRowGroup(built.groups...)
	return built
}

func (c dictRowGroupCase) buildPieces(t *testing.T) dictBuilt {
	t.Helper()
	var built dictBuilt
	var schema *parquet.Schema
	for _, g := range c.groups {
		built.starts = append(built.starts, len(built.want))
		_, want, present := dictRows(g.keys)
		built.want = append(built.want, want...)
		built.present = append(built.present, present...)
		if len(g.keys) == 0 {
			if schema == nil {
				schema = dictVariantSchema(t, g.dict)
			}
			built.groups = append(built.groups, parquet.NewBuffer(schema))
			continue
		}
		f, rg, data := writeDictPiece(t, g.dict, g.keys, c.pageSize)
		built.keep = append(built.keep, data, f)
		if schema == nil {
			schema = f.Schema()
		}
		c.checkDictionary(t, rg, g)
		built.groups = append(built.groups, rg)
	}
	if len(built.groups) == 0 {
		t.Fatal("no groups")
	}
	built.rg = parquet.MultiRowGroup(built.groups...)
	return built
}

func writeDictPiece(t *testing.T, dict bool, keys []int, pageSize int) (*parquet.File, parquet.RowGroup, []byte) {
	t.Helper()
	schema := dictVariantSchema(t, dict)
	rows, _, _ := dictRows(keys)
	buf := new(bytes.Buffer)
	opts := []parquet.WriterOption{schema}
	if pageSize > 0 {
		opts = append(opts, parquet.PageBufferSize(pageSize))
	}
	w := parquet.NewGenericWriter[shreddedVariantRow](buf, opts...)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	data := bytes.Clone(buf.Bytes())
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if len(f.RowGroups()) != 1 {
		t.Fatalf("row groups = %d, want 1", len(f.RowGroups()))
	}
	return f, f.RowGroups()[0], data
}

func (c dictRowGroupCase) checkDictionary(t *testing.T, rg parquet.RowGroup, g dictGroup) {
	t.Helper()
	distinct := distinctKeys(g.keys)
	for _, field := range []string{"s", "n", "i", "f", "d", "u"} {
		pages, dictPages, dictLen, shared := inspectDictionary(t, rg, field)
		if distinct == 0 {
			if dictPages > 0 && dictLen != 0 {
				t.Fatalf("column %s: all-null chunk has dictionary len %d", field, dictLen)
			}
			continue
		}
		if pages == 0 {
			t.Fatalf("column %s: no pages", field)
		}
		if g.dict {
			if dictPages == 0 {
				t.Fatalf("column %s: dictionary encoding produced no dictionary pages", field)
			}
			if !shared {
				t.Fatalf("column %s: one column chunk exposed more than one dictionary", field)
			}
			if dictLen != distinct {
				t.Fatalf("column %s: dictionary len %d, want %d", field, dictLen, distinct)
			}
			continue
		}
		if dictPages != 0 {
			t.Fatalf("column %s: plain chunk has a dictionary", field)
		}
	}
}

func (b dictBuilt) readGroups(t *testing.T, window int) ([]variant.Value, []bool) {
	t.Helper()
	var vals []variant.Value
	var present []bool
	for i, rg := range b.groups {
		got, gotPresent := readVariantMerged(t, rg, window)
		end := len(b.want)
		if i+1 < len(b.starts) {
			end = b.starts[i+1]
		}
		assertVariantRows(t, got, gotPresent, b.want[b.starts[i]:end], b.present[b.starts[i]:end])
		vals = append(vals, got...)
		present = append(present, gotPresent...)
	}
	return vals, present
}

func (b dictBuilt) firstGroupRows() int {
	if len(b.starts) == 0 {
		return 0
	}
	if len(b.starts) == 1 {
		return len(b.want)
	}
	return b.starts[1] - b.starts[0]
}

func (b dictBuilt) lastGroupStart() (int, bool) {
	last := -1
	for i := range b.starts {
		end := len(b.want)
		if i+1 < len(b.starts) {
			end = b.starts[i+1]
		}
		if end > b.starts[i] {
			last = i
		}
	}
	if last <= 0 {
		return 0, false
	}
	return b.starts[last], true
}

func dictVariantSchema(t *testing.T, dict bool) *parquet.Schema {
	t.Helper()
	enc := func(n parquet.Node) parquet.Node {
		if !dict {
			return n
		}
		return parquet.Encoded(n, &parquet.RLEDictionary)
	}
	shredded, err := parquet.ShreddedVariant(parquet.Group{
		"d": enc(parquet.Leaf(parquet.DoubleType)),
		"f": enc(parquet.Leaf(parquet.FloatType)),
		"i": enc(parquet.Int(32)),
		"n": enc(parquet.Int(64)),
		"s": enc(parquet.String()),
		"u": enc(parquet.UUID()),
	})
	if err != nil {
		t.Fatalf("shredded variant schema: %v", err)
	}
	return parquet.NewSchema("table", parquet.Group{
		"id":  parquet.Int(32),
		"var": parquet.Optional(shredded),
	})
}

func dictRows(keys []int) ([]shreddedVariantRow, []variant.Value, []bool) {
	rows := make([]shreddedVariantRow, len(keys))
	want := make([]variant.Value, len(keys))
	present := make([]bool, len(keys))
	for i, key := range keys {
		rows[i].ID = int32(i)
		if key < 0 {
			continue
		}
		v := dictValue(key)
		rows[i].Var = encodeRawVariant(v)
		want[i] = v
		present[i] = true
	}
	return rows, want, present
}

func dictValue(key int) variant.Value {
	var id uuid.UUID
	id[0] = byte(key)
	id[1] = byte(key >> 8)
	id[15] = 0x5A
	s := ""
	if key != 0 {
		s = fmt.Sprintf("k%04d", key)
	}
	return variant.MakeObject([]variant.Field{
		{Name: "d", Value: variant.Double(float64(key)*1.25 + 0.125)},
		{Name: "f", Value: variant.Float(float32(key) + 0.5)},
		{Name: "i", Value: variant.Int32(int32(key) - 3)},
		{Name: "n", Value: variant.Int64(int64(key)*100 + 1)},
		{Name: "s", Value: variant.String(s)},
		{Name: "u", Value: variant.UUID(id)},
	})
}

func distinctKeys(keys []int) int {
	seen := make(map[int]struct{})
	for _, key := range keys {
		if key >= 0 {
			seen[key] = struct{}{}
		}
	}
	return len(seen)
}

func repeatKeys(keys []int, n int) []int {
	out := make([]int, 0, n)
	for len(out) < n {
		out = append(out, keys...)
	}
	return out[:n]
}

func inspectDictionary(t *testing.T, rg parquet.RowGroup, field string) (pages, dictPages, dictLen int, shared bool) {
	t.Helper()
	leaf, ok := rg.Schema().Lookup("var", "typed_value", field, "typed_value")
	if !ok {
		t.Fatalf("lookup var.typed_value.%s.typed_value: columns %q", field, rg.Schema().Columns())
	}
	ps := rg.ColumnChunks()[leaf.ColumnIndex].Pages()
	defer ps.Close()
	var dict parquet.Dictionary
	shared = true
	for {
		p, err := ps.ReadPage()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("column %s ReadPage: %v", field, err)
		}
		pages++
		if d := p.Dictionary(); d != nil {
			dictPages++
			if dict == nil {
				dict = d
				dictLen = d.Len()
			} else if d != dict || d.Len() != dictLen {
				shared = false
			}
		}
		parquet.Release(p)
	}
	return pages, dictPages, dictLen, shared
}

func assertVariantRows(t *testing.T, got []variant.Value, gotPresent []bool, want []variant.Value, wantPresent []bool) {
	t.Helper()
	if len(got) != len(want) || len(gotPresent) != len(wantPresent) {
		t.Fatalf("read %d rows (present %d), want %d rows (present %d)", len(got), len(gotPresent), len(want), len(wantPresent))
	}
	for i := range want {
		if gotPresent[i] != wantPresent[i] {
			t.Fatalf("row %d present = %v, want %v", i, gotPresent[i], wantPresent[i])
		}
		if wantPresent[i] && !got[i].Equal(want[i]) {
			t.Fatalf("row %d:\n got %#v\nwant %#v", i, got[i].GoValue(), want[i].GoValue())
		}
	}
}

type variantSession struct {
	t        *testing.T
	r        *parquet.VariantReader
	root     *parquet.VariantCursor
	typedIdx map[*parquet.VariantCursor][]int32
}

func openVariantSession(t *testing.T, rg parquet.RowGroup) *variantSession {
	t.Helper()
	r, err := parquet.NewVariantReader(rg, "var")
	if err != nil {
		t.Fatalf("NewVariantReader: %v", err)
	}
	root := r.Root()
	materializeVariantCursors(root)
	return &variantSession{
		t:        t,
		r:        r,
		root:     root,
		typedIdx: make(map[*parquet.VariantCursor][]int32),
	}
}

func (s *variantSession) Close() {
	if err := s.r.Close(); err != nil {
		s.t.Fatalf("Close: %v", err)
	}
}

func (s *variantSession) readAll(window int) ([]variant.Value, []bool) {
	s.t.Helper()
	var vals []variant.Value
	var present []bool
	for {
		n, err := s.r.Next(window)
		if err == io.EOF {
			return vals, present
		}
		if err != nil {
			s.t.Fatalf("Next: %v", err)
		}
		if n == 0 {
			s.t.Fatal("Next returned 0 rows without io.EOF")
		}
		s.appendWindow(&vals, &present, n)
	}
}

func (s *variantSession) readN(n, window int) ([]variant.Value, []bool) {
	s.t.Helper()
	var vals []variant.Value
	var present []bool
	for len(vals) < n {
		w := window
		if remain := n - len(vals); w > remain {
			w = remain
		}
		got, err := s.r.Next(w)
		if err != nil {
			s.t.Fatalf("Next: %v", err)
		}
		if got == 0 {
			s.t.Fatalf("Next returned 0 rows, want %d more", n-len(vals))
		}
		s.appendWindow(&vals, &present, got)
	}
	return vals, present
}

func (s *variantSession) appendWindow(vals *[]variant.Value, present *[]bool, n int) {
	s.t.Helper()
	fillTypedIndexes(s.root, s.typedIdx)
	for e := range n {
		v, ok, err := reconstructVariantEntry(s.root, e, s.typedIdx)
		if err != nil {
			s.t.Fatalf("reconstruct row: %v", err)
		}
		*vals = append(*vals, v)
		*present = append(*present, ok)
	}
}

func readVariantMerged(t *testing.T, rg parquet.RowGroup, window int) ([]variant.Value, []bool) {
	t.Helper()
	s := openVariantSession(t, rg)
	defer s.Close()
	return s.readAll(window)
}
