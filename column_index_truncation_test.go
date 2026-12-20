package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// Column index truncation keeps a BYTE_ARRAY max
// unchanged when its prefix is 0xFF. Incrementing that prefix overflows, and
// the shortened value sorts below the real max, so Search skips the page.
func TestColumnIndexMaxTruncation(t *testing.T) {
	for _, tc := range columnIndexTruncationCases() {
		t.Run(tc.name, func(t *testing.T) {
			runColumnIndexTruncationCase(t, tc)
		})
	}
}

type truncationPage struct {
	min  []byte
	max  []byte
	rows int64
	null bool
}

type truncationProbe struct {
	value   []byte
	null    bool
	page    int
	missing bool
}

type truncationCase struct {
	name       string
	width      int // 0 selects BYTE_ARRAY; otherwise FIXED_LEN_BYTE_ARRAY
	limit      int
	pages      []truncationPage
	wantMin    [][]byte
	wantMax    [][]byte
	ascending  bool
	descending bool
	unordered  bool
	probes     []truncationProbe
}

func runColumnIndexTruncationCase(t *testing.T, tc truncationCase) {
	t.Helper()

	var indexer parquet.ColumnIndexer
	var valueOf func([]byte) parquet.Value
	var kind parquet.Kind
	var typ parquet.Type
	dummyWidth := tc.width
	if tc.width == 0 {
		indexer = parquet.ByteArrayType.NewColumnIndexer(tc.limit)
		valueOf = parquet.ByteArrayValue
		kind = parquet.ByteArray
		typ = parquet.ByteArrayType
		dummyWidth = 8
	} else {
		indexer = parquet.FixedLenByteArrayType(tc.width).NewColumnIndexer(tc.limit)
		valueOf = parquet.FixedLenByteArrayValue
		kind = parquet.FixedLenByteArray
		typ = parquet.FixedLenByteArrayType(tc.width)
	}

	bufs := make([][]byte, 0, len(tc.pages)*2)
	for _, page := range tc.pages {
		if page.null {
			indexer.IndexPage(page.rows, page.rows, parquet.Value{}, parquet.Value{})
			continue
		}
		rows := page.rows
		if rows == 0 {
			rows = 1
		}
		minBuf := append([]byte(nil), page.min...)
		maxBuf := append([]byte(nil), page.max...)
		bufs = append(bufs, minBuf, maxBuf)
		indexer.IndexPage(rows, 0, valueOf(minBuf), valueOf(maxBuf))
	}

	first := indexer.ColumnIndex()
	second := indexer.ColumnIndex()
	assertTruncatedColumnIndex(t, tc, first)
	assertTruncatedColumnIndex(t, tc, second)

	for _, buf := range bufs {
		for i := range buf {
			buf[i] = 0x5A
		}
	}
	assertTruncatedColumnIndex(t, tc, first)

	indexer.Reset()
	dummy := bytes.Repeat([]byte{0x7E}, dummyWidth)
	indexer.IndexPage(1, 0, valueOf(dummy), valueOf(dummy))
	indexer.IndexPage(3, 0, valueOf(dummy), valueOf(dummy))
	assertTruncatedColumnIndex(t, tc, first)

	columnIndex := parquet.NewColumnIndex(kind, &first)
	switch {
	case tc.ascending && !columnIndex.IsAscending():
		t.Fatalf("IsAscending() = false, want true")
	case tc.descending && !columnIndex.IsDescending():
		t.Fatalf("IsDescending() = false, want true")
	case tc.unordered && (columnIndex.IsAscending() || columnIndex.IsDescending()):
		t.Fatalf("boundary order ascending=%v descending=%v, want unordered", columnIndex.IsAscending(), columnIndex.IsDescending())
	}
	for _, probe := range tc.probes {
		v := parquet.Value{}
		if !probe.null {
			v = valueOf(probe.value)
		}
		got := parquet.Search(columnIndex, v, typ)
		want := probe.page
		if probe.missing {
			want = columnIndex.NumPages()
		}
		if got != want {
			t.Errorf("Search(%x null=%v) = %d, want %d", probe.value, probe.null, got, want)
		}
	}
}

func assertTruncatedColumnIndex(t *testing.T, tc truncationCase, index format.ColumnIndex) {
	t.Helper()
	if len(index.NullPages) != len(tc.pages) || len(index.MinValues) != len(tc.wantMin) || len(index.MaxValues) != len(tc.wantMax) || len(index.NullCounts) != len(tc.pages) {
		t.Fatalf("pages null=%d min=%d max=%d counts=%d, want null=%d min=%d max=%d counts=%d",
			len(index.NullPages), len(index.MinValues), len(index.MaxValues), len(index.NullCounts),
			len(tc.pages), len(tc.wantMin), len(tc.wantMax), len(tc.pages))
	}
	for i, page := range tc.pages {
		if index.NullPages[i] != page.null {
			t.Errorf("page %d null = %v, want %v", i, index.NullPages[i], page.null)
		}
		wantCount := int64(0)
		if page.null {
			wantCount = page.rows
		}
		if index.NullCounts[i] != wantCount {
			t.Errorf("page %d null count = %d, want %d", i, index.NullCounts[i], wantCount)
		}
		if !bytes.Equal(index.MinValues[i], tc.wantMin[i]) || len(index.MinValues[i]) != len(tc.wantMin[i]) {
			t.Errorf("min[%d] = %x (len %d), want %x", i, index.MinValues[i], len(index.MinValues[i]), tc.wantMin[i])
		}
		if !bytes.Equal(index.MaxValues[i], tc.wantMax[i]) || len(index.MaxValues[i]) != len(tc.wantMax[i]) {
			t.Errorf("max[%d] = %x (len %d), want %x", i, index.MaxValues[i], len(index.MaxValues[i]), tc.wantMax[i])
		}
		if cap(index.MinValues[i]) != len(index.MinValues[i]) {
			t.Errorf("min[%d] cap %d != len %d", i, cap(index.MinValues[i]), len(index.MinValues[i]))
		}
		if cap(index.MaxValues[i]) != len(index.MaxValues[i]) {
			t.Errorf("max[%d] cap %d != len %d", i, cap(index.MaxValues[i]), len(index.MaxValues[i]))
		}
	}
}

func columnIndexTruncationCases() []truncationCase {
	const limit = 4
	ff := bytes.Repeat([]byte{0xFF}, limit)
	saturated := append(append([]byte{}, ff...), 0x00, 0x01)
	allFF := bytes.Repeat([]byte{0xFF}, 6)
	normal := []byte{0x30, 0x00, 0x00, 0x10, 0x00, 0x02}
	normalMin := []byte{0x30, 0x00, 0x00, 0x10}
	normalMax := []byte{0x30, 0x00, 0x00, 0x11}
	last := []byte{0x40, 0x00, 0x00, 0xFE, 0x11, 0x22}
	lastMin := []byte{0x40, 0x00, 0x00, 0xFE}
	lastMax := []byte{0x40, 0x00, 0x00, 0xFF}
	carry := []byte{0x50, 0x01, 0xFF, 0xFF, 0x01, 0x02}
	carryMin := []byte{0x50, 0x01, 0xFF, 0xFF}
	carryMax := []byte{0x50, 0x02, 0x00, 0x00}
	short := []byte{0x10, 0x01}
	exact := []byte{0x20, 0x00, 0x00, 0x01}
	empty := []byte{}

	var cases []truncationCase
	add := func(tc truncationCase) {
		cases = append(cases, tc)
	}
	// One data page, with one row and with many rows. Bounds do not depend on
	// the row count.
	one := func(name string, value, wantMin, wantMax []byte, probes []truncationProbe) {
		for _, rows := range []int64{1, 100} {
			add(truncationCase{
				name:    fmt.Sprintf("byte array/%s/rows=%d", name, rows),
				limit:   limit,
				pages:   []truncationPage{{min: value, max: value, rows: rows}},
				wantMin: [][]byte{wantMin},
				wantMax: [][]byte{wantMax},
				probes:  probes,
			})
		}
	}

	add(truncationCase{name: "byte array/zero pages", limit: limit})
	one("empty", empty, empty, empty, []truncationProbe{
		{value: empty, page: 0},
		{value: []byte{0x00}, missing: true},
		{null: true, missing: true},
	})
	one("nil", nil, nil, nil, []truncationProbe{
		{value: nil, page: 0},
		{value: []byte{0x00}, missing: true},
	})
	one("shorter", short, short, short, []truncationProbe{
		{value: short, page: 0},
		{value: []byte{0x10, 0x00}, missing: true},
		{value: []byte{0x10, 0x01, 0x00}, missing: true},
	})
	one("equal", exact, exact, exact, []truncationProbe{
		{value: exact, page: 0},
		{value: append(append([]byte{}, exact...), 0x00), missing: true},
	})
	one("equal all 0xFF", ff, ff, ff, []truncationProbe{
		{value: ff, page: 0},
		{value: append(append([]byte{}, ff...), 0x00), missing: true},
	})
	one("longer", normal, normalMin, normalMax, []truncationProbe{
		{value: normal, page: 0},
		{value: normalMax, page: 0},
		{value: append(append([]byte{}, normalMax...), 0x00), missing: true},
	})
	one("last prefix byte below 0xFF", last, lastMin, lastMax, []truncationProbe{
		{value: last, page: 0},
		{value: append(append([]byte{}, lastMax...), 0x00), missing: true},
	})
	one("carry", carry, carryMin, carryMax, []truncationProbe{
		{value: carry, page: 0},
		{value: append(append([]byte{}, carryMax...), 0x00), missing: true},
	})
	one("saturated prefix", saturated, ff, saturated, []truncationProbe{
		{value: saturated, page: 0},
		{value: append(append([]byte{}, ff...), 0x00), page: 0},
		{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x02}, missing: true},
	})
	one("saturated value", allFF, ff, allFF, []truncationProbe{
		{value: allFF, page: 0},
		{value: append(append([]byte{}, ff...), 0x00), page: 0},
		{value: bytes.Repeat([]byte{0xFF}, 7), missing: true},
	})

	add(truncationCase{
		name:    "byte array/range",
		limit:   limit,
		pages:   []truncationPage{{min: short, max: saturated, rows: 50}},
		wantMin: [][]byte{short},
		wantMax: [][]byte{saturated},
		probes: []truncationProbe{
			{value: short, page: 0},
			{value: saturated, page: 0},
			{value: append(append([]byte{}, ff...), 0x00), page: 0},
			{value: []byte{0x10, 0x00}, missing: true},
			{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x02}, missing: true},
		},
	})

	add(truncationCase{
		name:    "byte array/limit zero",
		limit:   0,
		pages:   []truncationPage{{min: saturated, max: saturated, rows: 1}},
		wantMin: [][]byte{saturated},
		wantMax: [][]byte{saturated},
		probes: []truncationProbe{
			{value: saturated, page: 0},
			{value: ff, missing: true},
		},
	})
	add(truncationCase{
		name:    "byte array/limit above length",
		limit:   32,
		pages:   []truncationPage{{min: allFF, max: allFF, rows: 100}},
		wantMin: [][]byte{allFF},
		wantMax: [][]byte{allFF},
		probes: []truncationProbe{
			{value: allFF, page: 0},
			{value: ff, missing: true},
		},
	})

	for _, rows := range []int64{0, 1, 100} {
		add(truncationCase{
			name:    fmt.Sprintf("byte array/null page/rows=%d", rows),
			limit:   limit,
			pages:   []truncationPage{{null: true, rows: rows}},
			wantMin: [][]byte{nil},
			wantMax: [][]byte{nil},
			probes: []truncationProbe{
				{null: true, page: 0},
				{value: []byte{0x01}, missing: true},
			},
		})
	}

	add(truncationCase{
		name:  "byte array/many pages ascending",
		limit: limit,
		pages: []truncationPage{
			{null: true, rows: 1},
			{min: empty, max: empty, rows: 1},
			{min: short, max: short, rows: 1},
			{min: exact, max: exact, rows: 100},
			{min: normal, max: normal, rows: 1},
			{min: last, max: last, rows: 50},
			{min: carry, max: carry, rows: 1},
			{min: ff, max: ff, rows: 1},
			{min: saturated, max: saturated, rows: 50},
		},
		wantMin:   [][]byte{nil, empty, short, exact, normalMin, lastMin, carryMin, ff, ff},
		wantMax:   [][]byte{nil, empty, short, exact, normalMax, lastMax, carryMax, ff, saturated},
		ascending: true,
		probes: []truncationProbe{
			{null: true, page: 0},
			{value: empty, page: 1},
			{value: short, page: 2},
			{value: exact, page: 3},
			{value: normal, page: 4},
			{value: append(append([]byte{}, normalMax...), 0x00), missing: true},
			{value: last, page: 5},
			{value: carry, page: 6},
			{value: ff, page: 7},
			{value: append(append([]byte{}, ff...), 0x00), page: 8},
			{value: saturated, page: 8},
			{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x02}, missing: true},
		},
	})

	add(truncationCase{
		name:  "byte array/many pages descending",
		limit: limit,
		pages: []truncationPage{
			{min: saturated, max: saturated, rows: 100},
			{min: ff, max: ff, rows: 1},
			{min: carry, max: carry, rows: 1},
			{min: empty, max: empty, rows: 1},
		},
		wantMin:    [][]byte{ff, ff, carryMin, empty},
		wantMax:    [][]byte{saturated, ff, carryMax, empty},
		descending: true,
		probes: []truncationProbe{
			{value: saturated, page: 0},
			{value: append(append([]byte{}, ff...), 0x00), page: 0},
			{value: ff, page: 0},
			{value: carry, page: 2},
			{value: empty, page: 3},
			{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x02}, missing: true},
		},
	})

	add(truncationCase{
		name:  "byte array/many pages unsorted",
		limit: limit,
		pages: []truncationPage{
			{min: carry, max: carry, rows: 1},
			{min: saturated, max: saturated, rows: 100},
			{min: short, max: short, rows: 1},
			{min: empty, max: empty, rows: 1},
		},
		wantMin:   [][]byte{carryMin, ff, short, empty},
		wantMax:   [][]byte{carryMax, saturated, short, empty},
		unordered: true,
		probes: []truncationProbe{
			{value: carry, page: 0},
			{value: saturated, page: 1},
			{value: append(append([]byte{}, ff...), 0x00), page: 1},
			{value: short, page: 2},
			{value: empty, page: 3},
			{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x02}, missing: true},
		},
	})

	// FIXED_LEN_BYTE_ARRAY. Value width is the type length, so "shorter" and
	// "equal" are separate types.
	fixed8 := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	fixedLast := []byte{0xFF, 0xFF, 0xFF, 0xFE, 0x01, 0x02, 0x03, 0x04}
	fixedSat := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x01}
	fixedAll := bytes.Repeat([]byte{0xFF}, 8)

	for _, rows := range []int64{1, 100} {
		add(truncationCase{
			name:    fmt.Sprintf("fixed/shorter/rows=%d", rows),
			width:   2,
			limit:   limit,
			pages:   []truncationPage{{min: []byte{0xFF, 0xFE}, max: []byte{0xFF, 0xFE}, rows: rows}},
			wantMin: [][]byte{{0xFF, 0xFE}},
			wantMax: [][]byte{{0xFF, 0xFE}},
			probes: []truncationProbe{
				{value: []byte{0xFF, 0xFE}, page: 0},
				{value: []byte{0xFF, 0xFF}, missing: true},
			},
		})
		add(truncationCase{
			name:    fmt.Sprintf("fixed/equal all 0xFF/rows=%d", rows),
			width:   limit,
			limit:   limit,
			pages:   []truncationPage{{min: ff, max: ff, rows: rows}},
			wantMin: [][]byte{ff},
			wantMax: [][]byte{ff},
			probes: []truncationProbe{
				{value: ff, page: 0},
				{value: append(append([]byte{}, ff...), 0x00), missing: true},
			},
		})
		add(truncationCase{
			name:    fmt.Sprintf("fixed/longer/rows=%d", rows),
			width:   len(fixed8),
			limit:   limit,
			pages:   []truncationPage{{min: fixed8, max: fixed8, rows: rows}},
			wantMin: [][]byte{fixed8},
			wantMax: [][]byte{fixed8},
			probes: []truncationProbe{
				{value: fixed8, page: 0},
				{value: append(append([]byte{}, fixed8...), 0x00), missing: true},
			},
		})
		add(truncationCase{
			name:    fmt.Sprintf("fixed/saturated/rows=%d", rows),
			width:   len(fixedSat),
			limit:   limit,
			pages:   []truncationPage{{min: fixedSat, max: fixedSat, rows: rows}},
			wantMin: [][]byte{fixedSat},
			wantMax: [][]byte{fixedSat},
			probes: []truncationProbe{
				{value: fixedSat, page: 0},
				{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00}, missing: true},
				{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x02}, missing: true},
			},
		})
	}

	add(truncationCase{
		name:  "fixed/many pages ascending",
		width: len(fixed8),
		limit: limit,
		pages: []truncationPage{
			{min: fixed8, max: fixed8, rows: 1},
			{null: true, rows: 100},
			{min: fixedLast, max: fixedLast, rows: 50},
			{min: fixedSat, max: fixedSat, rows: 1},
			{min: fixedAll, max: fixedAll, rows: 100},
		},
		wantMin:   [][]byte{fixed8, nil, fixedLast, fixedSat, fixedAll},
		wantMax:   [][]byte{fixed8, nil, fixedLast, fixedSat, fixedAll},
		ascending: true,
		probes: []truncationProbe{
			{null: true, page: 1},
			{value: fixed8, page: 0},
			{value: fixedLast, page: 2},
			{value: fixedSat, page: 3},
			{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00}, missing: true},
			{value: fixedAll, page: 4},
			{value: bytes.Repeat([]byte{0xFF}, 9), missing: true},
		},
	})

	add(truncationCase{
		name:  "fixed/many pages descending",
		width: len(fixedAll),
		limit: limit,
		pages: []truncationPage{
			{min: fixedAll, max: fixedAll, rows: 100},
			{min: fixedSat, max: fixedSat, rows: 1},
			{min: fixed8, max: fixed8, rows: 1},
		},
		wantMin:    [][]byte{fixedAll, fixedSat, fixed8},
		wantMax:    [][]byte{fixedAll, fixedSat, fixed8},
		descending: true,
		probes: []truncationProbe{
			{value: fixedAll, page: 0},
			{value: fixedSat, page: 1},
			{value: fixed8, page: 2},
		},
	})

	add(truncationCase{
		name:  "fixed/many pages unsorted",
		width: len(fixed8),
		limit: limit,
		pages: []truncationPage{
			{min: fixed8, max: fixed8, rows: 1},
			{min: fixedAll, max: fixedAll, rows: 50},
			{min: fixedLast, max: fixedLast, rows: 1},
		},
		wantMin:   [][]byte{fixed8, fixedAll, fixedLast},
		wantMax:   [][]byte{fixed8, fixedAll, fixedLast},
		unordered: true,
		probes: []truncationProbe{
			{value: fixed8, page: 0},
			{value: fixedAll, page: 1},
			{value: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00}, missing: true},
			{value: fixedLast, page: 2},
		},
	})

	add(truncationCase{
		name:  "fixed/zero pages",
		width: 8,
		limit: limit,
	})
	add(truncationCase{
		name:    "fixed/null page",
		width:   8,
		limit:   limit,
		pages:   []truncationPage{{null: true, rows: 0}, {null: true, rows: 1}, {null: true, rows: 100}},
		wantMin: [][]byte{nil, nil, nil},
		wantMax: [][]byte{nil, nil, nil},
		probes: []truncationProbe{
			{null: true, page: 0},
			{value: bytes.Repeat([]byte{0x11}, 8), missing: true},
		},
	})
	add(truncationCase{
		name:    "fixed/limit zero",
		width:   len(fixedSat),
		limit:   0,
		pages:   []truncationPage{{min: fixedSat, max: fixedSat, rows: 1}},
		wantMin: [][]byte{fixedSat},
		wantMax: [][]byte{fixedSat},
		probes: []truncationProbe{
			{value: fixedSat, page: 0},
			{value: ff, missing: true},
		},
	})

	return cases
}

func TestWrittenFixedLenByteArrayColumnIndexBounds(t *testing.T) {
	type row struct{ Key [32]byte }
	// The keys differ only beyond the default column index size limit.
	minKey, maxKey := [32]byte{31: 1}, [32]byte{31: 2}
	var buf bytes.Buffer
	if err := parquet.Write(&buf, []row{{maxKey}, {minKey}}); err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	assertWrittenTruncationPage(t, f, 0, minKey[:], maxKey[:])
}

func TestWrittenColumnIndexAllFFMaxIsSearchable(t *testing.T) {
	const limit = parquet.DefaultColumnIndexSizeLimit

	t.Run("zero rows", func(t *testing.T) {
		for _, name := range []string{"byte array", "fixed"} {
			t.Run(name, func(t *testing.T) {
				var f *parquet.File
				if name == "byte array" {
					f = writeTruncationFile[byteTruncationRow](t, nil)
				} else {
					f = writeTruncationFile[fixed24TruncationRow](t, nil)
				}
				if n := len(f.RowGroups()); n != 0 {
					t.Fatalf("row groups = %d, want 0", n)
				}
				if n := len(f.ColumnIndexes()); n != 0 {
					t.Fatalf("column indexes = %d, want 0", n)
				}
			})
		}
	})

	ffLong := bytes.Repeat([]byte{0xFF}, 24)
	ffPrefix := bytes.Repeat([]byte{0xFF}, limit)
	between := append(append([]byte{}, ffPrefix...), 0x00)
	above := bytes.Repeat([]byte{0xFF}, 25)

	t.Run("byte array/one row", func(t *testing.T) {
		f := writeTruncationFile(t, []byteTruncationRow{{V: ffLong}})
		assertWrittenTruncationPage(t, f, 0, ffPrefix, ffLong)
		assertSearchFindsStoredValue(t, f, ffLong, false, 0)
		assertSearchPage(t, f, between, false, 0)
		assertSearchPage(t, f, above, false, -1)
		assertStatistics(t, f, ffLong, ffLong)
	})

	t.Run("byte array/many rows", func(t *testing.T) {
		rows := make([]byteTruncationRow, 50)
		for i := range rows {
			rows[i].V = append([]byte(nil), ffLong...)
		}
		f := writeTruncationFile(t, rows)
		if got := f.RowGroups()[0].NumRows(); got != int64(len(rows)) {
			t.Fatalf("rows = %d, want %d", got, len(rows))
		}
		assertWrittenTruncationPage(t, f, 0, ffPrefix, ffLong)
		assertSearchFindsStoredValue(t, f, ffLong, false, 0)
		assertSearchPage(t, f, between, false, 0)
		assertSearchPage(t, f, above, false, -1)
	})

	t.Run("fixed/one row", func(t *testing.T) {
		f := writeTruncationFile(t, []fixed24TruncationRow{fixed24Row(ffLong)})
		assertWrittenTruncationPage(t, f, 0, ffLong, ffLong)
		assertSearchFindsStoredValue(t, f, ffLong, true, 0)
		assertSearchPage(t, f, between, true, -1)
		assertSearchPage(t, f, above, true, -1)
		assertStatistics(t, f, ffLong, ffLong)
	})

	t.Run("fixed/many rows", func(t *testing.T) {
		rows := make([]fixed24TruncationRow, 50)
		for i := range rows {
			rows[i] = fixed24Row(ffLong)
		}
		f := writeTruncationFile(t, rows)
		assertWrittenTruncationPage(t, f, 0, ffLong, ffLong)
		assertSearchFindsStoredValue(t, f, ffLong, true, 0)
		assertSearchPage(t, f, between, true, -1)
	})

	short := bytes.Repeat([]byte{0x11}, 8)
	exact := bytes.Repeat([]byte{0x22}, limit)
	last := bytes.Repeat([]byte{0x33}, 24)
	last[limit-1] = 0xFE
	lastMin := append([]byte(nil), last[:limit]...)
	lastMax := append([]byte(nil), lastMin...)
	lastMax[limit-1] = 0xFF
	normal := bytes.Repeat([]byte{0x44}, 24)
	normalMin := bytes.Repeat([]byte{0x44}, limit)
	normalMax := append([]byte(nil), normalMin...)
	normalMax[limit-1] = 0x45

	pages := []writtenTruncationPage{
		{value: short, wantMin: short, wantMax: short},
		{value: exact, wantMin: exact, wantMax: exact},
		{value: last, wantMin: lastMin, wantMax: lastMax},
		{value: normal, wantMin: normalMin, wantMax: normalMax},
		{value: ffPrefix, wantMin: ffPrefix, wantMax: ffPrefix},
		{value: ffLong, wantMin: ffPrefix, wantMax: ffLong},
	}

	t.Run("byte array/many pages", func(t *testing.T) {
		rows := make([]byteTruncationRow, len(pages))
		for i, page := range pages {
			rows[i].V = page.value
		}
		f := writeTruncationFile(t, rows)
		assertWrittenTruncationPages(t, f, pages, false)
		assertSearchFindsStoredValue(t, f, ffLong, false, len(pages)-1)
		assertSearchPage(t, f, between, false, len(pages)-1)
		assertSearchPage(t, f, above, false, -1)
		assertSearchPage(t, f, append(append([]byte{}, normalMax...), 0x00), false, -1)
		assertStatistics(t, f, short, ffLong)
	})

	t.Run("byte array/descending", func(t *testing.T) {
		f := writeTruncationFile(t, []byteTruncationRow{{V: ffLong}, {V: short}})
		assertWrittenTruncationPage(t, f, 0, ffPrefix, ffLong)
		assertWrittenTruncationPage(t, f, 1, short, short)
		assertSearchFindsStoredValue(t, f, ffLong, false, 0)
		assertSearchPage(t, f, between, false, 0)
		if ci := writtenColumnIndex(t, f); ci.IsAscending() || !ci.IsDescending() {
			t.Fatalf("ascending=%v descending=%v, want descending", ci.IsAscending(), ci.IsDescending())
		}
	})

	t.Run("byte array/unsorted", func(t *testing.T) {
		f := writeTruncationFile(t, []byteTruncationRow{{V: normal}, {V: ffLong}, {V: short}})
		assertWrittenTruncationPage(t, f, 1, ffPrefix, ffLong)
		assertSearchFindsStoredValue(t, f, ffLong, false, 1)
		assertSearchPage(t, f, between, false, 1)
		if ci := writtenColumnIndex(t, f); ci.IsAscending() || ci.IsDescending() {
			t.Fatalf("ascending=%v descending=%v, want unordered", ci.IsAscending(), ci.IsDescending())
		}
	})

	t.Run("fixed/many pages", func(t *testing.T) {
		// Width is 24, so every value is longer than the default limit.
		// shorter and equal widths are covered by the following subtests.
		fixedPages := []writtenTruncationPage{
			{value: normal, wantMin: normal, wantMax: normal},
			{value: last, wantMin: last, wantMax: last},
			{value: ffLong, wantMin: ffLong, wantMax: ffLong},
		}
		rows := make([]fixed24TruncationRow, len(fixedPages))
		for i, page := range fixedPages {
			rows[i] = fixed24Row(page.value)
		}
		f := writeTruncationFile(t, rows)
		assertWrittenTruncationPages(t, f, fixedPages, true)
		assertSearchFindsStoredValue(t, f, ffLong, true, len(fixedPages)-1)
		assertSearchPage(t, f, between, true, -1)
		assertSearchPage(t, f, above, true, -1)
		// last sorts below normal; statistics keep the full values.
		assertStatistics(t, f, last, ffLong)
	})

	t.Run("fixed/shorter than limit", func(t *testing.T) {
		value := bytes.Repeat([]byte{0x11}, 8)
		var row fixed8TruncationRow
		copy(row.V[:], value)
		f := writeTruncationFile(t, []fixed8TruncationRow{row})
		assertWrittenTruncationPage(t, f, 0, value, value)
		assertSearchFindsStoredValue(t, f, value, true, 0)
	})

	t.Run("fixed/equal to limit", func(t *testing.T) {
		var row fixed16TruncationRow
		for i := range row.V {
			row.V[i] = 0xFF
		}
		f := writeTruncationFile(t, []fixed16TruncationRow{row})
		assertWrittenTruncationPage(t, f, 0, ffPrefix, ffPrefix)
		assertSearchFindsStoredValue(t, f, ffPrefix, true, 0)
		assertSearchPage(t, f, between, true, -1)
	})

	t.Run("custom limit", func(t *testing.T) {
		const custom = 4
		value := bytes.Repeat([]byte{0xFF}, 6)
		prefix := bytes.Repeat([]byte{0xFF}, custom)
		f := writeTruncationFile(t, []byteTruncationRow{{V: value}}, parquet.ColumnIndexSizeLimit(func([]string) int { return custom }))
		assertWrittenTruncationPage(t, f, 0, prefix, value)
		assertSearchFindsStoredValue(t, f, value, false, 0)
		assertSearchPage(t, f, append(append([]byte{}, prefix...), 0x00), false, 0)
	})
}

type byteTruncationRow struct {
	V []byte `parquet:"v"`
}

type fixed8TruncationRow struct {
	V [8]byte `parquet:"v"`
}

type fixed16TruncationRow struct {
	V [16]byte `parquet:"v"`
}

type fixed24TruncationRow struct {
	V [24]byte `parquet:"v"`
}

func fixed24Row(v []byte) fixed24TruncationRow {
	var row fixed24TruncationRow
	copy(row.V[:], v)
	return row
}

type writtenTruncationPage struct {
	value   []byte
	wantMin []byte
	wantMax []byte
}

func writeTruncationFile[T any](t *testing.T, rows []T, opts ...parquet.WriterOption) *parquet.File {
	t.Helper()
	opts = append(opts, parquet.PageBufferSize(1))
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[T](&buf, opts...)
	if len(rows) > 0 {
		// One value per call so each value is flushed to its own page.
		for i := range rows {
			if _, err := w.Write(rows[i : i+1]); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func writtenColumnIndex(t *testing.T, f *parquet.File) parquet.ColumnIndex {
	t.Helper()
	ci, err := f.RowGroups()[0].ColumnChunks()[0].ColumnIndex()
	if err != nil {
		t.Fatal(err)
	}
	return ci
}

func assertWrittenTruncationPages(t *testing.T, f *parquet.File, pages []writtenTruncationPage, fixed bool) {
	t.Helper()
	raw := f.ColumnIndexes()
	if len(raw) != 1 {
		t.Fatalf("column indexes = %d, want 1", len(raw))
	}
	if len(raw[0].MaxValues) != len(pages) {
		t.Fatalf("pages = %d, want %d", len(raw[0].MaxValues), len(pages))
	}
	for i, page := range pages {
		assertWrittenTruncationPage(t, f, i, page.wantMin, page.wantMax)
		assertSearchFindsStoredValue(t, f, page.value, fixed, i)
	}
}

func assertWrittenTruncationPage(t *testing.T, f *parquet.File, page int, wantMin, wantMax []byte) {
	t.Helper()
	raw := f.ColumnIndexes()
	if len(raw) != 1 {
		t.Fatalf("column indexes = %d, want 1", len(raw))
	}
	index := raw[0]
	if page >= len(index.MaxValues) {
		t.Fatalf("page %d, have %d", page, len(index.MaxValues))
	}
	if !bytes.Equal(index.MinValues[page], wantMin) || len(index.MinValues[page]) != len(wantMin) {
		t.Errorf("page %d min = %x (len %d), want %x", page, index.MinValues[page], len(index.MinValues[page]), wantMin)
	}
	if !bytes.Equal(index.MaxValues[page], wantMax) || len(index.MaxValues[page]) != len(wantMax) {
		t.Errorf("page %d max = %x (len %d), want %x", page, index.MaxValues[page], len(index.MaxValues[page]), wantMax)
	}
}

func assertSearchPage(t *testing.T, f *parquet.File, value []byte, fixed bool, wantPage int) {
	t.Helper()
	ci := writtenColumnIndex(t, f)
	v, typ := truncationSearchValue(value, fixed)
	got := parquet.Search(ci, v, typ)
	if wantPage < 0 {
		wantPage = ci.NumPages()
	}
	if got != wantPage {
		t.Fatalf("Search(%x) = %d, want %d (%d pages)", value, got, wantPage, ci.NumPages())
	}
}

func assertSearchFindsStoredValue(t *testing.T, f *parquet.File, value []byte, fixed bool, wantPage int) {
	t.Helper()
	assertSearchPage(t, f, value, fixed, wantPage)
	chunk := f.RowGroups()[0].ColumnChunks()[0]
	oi, err := chunk.OffsetIndex()
	if err != nil {
		t.Fatal(err)
	}
	rows := f.RowGroups()[0].Rows()
	defer rows.Close()
	start := oi.FirstRowIndex(wantPage)
	end := f.RowGroups()[0].NumRows()
	if wantPage+1 < oi.NumPages() {
		end = oi.FirstRowIndex(wantPage + 1)
	}
	if err := rows.SeekToRow(start); err != nil {
		t.Fatal(err)
	}
	buf := make([]parquet.Row, 1)
	for row := start; row < end; row++ {
		n, err := rows.ReadRows(buf)
		if n == 1 && bytes.Equal(buf[0][0].ByteArray(), value) {
			return
		}
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if err == io.EOF {
			break
		}
	}
	t.Fatalf("page %d rows [%d,%d) do not contain %x", wantPage, start, end, value)
}

func assertStatistics(t *testing.T, f *parquet.File, wantMin, wantMax []byte) {
	t.Helper()
	stats := f.Metadata().RowGroups[0].Columns[0].MetaData.Statistics
	if !bytes.Equal(stats.MinValue, wantMin) || !bytes.Equal(stats.MaxValue, wantMax) {
		t.Fatalf("statistics min=%x max=%x, want min=%x max=%x", stats.MinValue, stats.MaxValue, wantMin, wantMax)
	}
}

func truncationSearchValue(value []byte, fixed bool) (parquet.Value, parquet.Type) {
	if fixed {
		return parquet.FixedLenByteArrayValue(value), parquet.FixedLenByteArrayType(len(value))
	}
	return parquet.ByteArrayValue(value), parquet.ByteArrayType
}
