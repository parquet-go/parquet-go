package parquet

import (
	"bytes"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

// dictByteArraySizeRow is the matrix of BYTE_ARRAY shapes left untested by #831:
// required, optional, repeated, and LIST, each dictionary-encoded, plus the
// plain-encoded and non-BYTE_ARRAY columns beside them.
type dictByteArraySizeRow struct {
	Required    string    `parquet:"required,dict"`
	Optional    *string   `parquet:"optional,optional,dict"`
	Repeated    []string  `parquet:"repeated,dict"`
	RepeatedOpt []*string `parquet:"repeated_opt,dict"`
	List        []string  `parquet:"list,list,dict"`
	ListOpt     []*string `parquet:"list_opt,list,dict"`
	OptList     []string  `parquet:"opt_list,optional,list,dict"`
	Plain       string    `parquet:"plain,plain"`
	PlainList   []string  `parquet:"plain_list,list,plain"`
	PlainRep    []string  `parquet:"plain_repeated,plain"`
	Count       int64     `parquet:"count"`
}

type dictByteArrayColumn struct {
	path      string
	byteArray bool
	dict      bool
	length    func(dictByteArraySizeRow) int64
}

// Paths match ColumnMetaData.PathInSchema. LIST leaves are group "list", field "element".
var dictByteArrayColumns = []dictByteArrayColumn{
	{path: "required", byteArray: true, dict: true, length: func(r dictByteArraySizeRow) int64 { return int64(len(r.Required)) }},
	{path: "optional", byteArray: true, dict: true, length: func(r dictByteArraySizeRow) int64 { return stringPtrBytes(r.Optional) }},
	{path: "repeated", byteArray: true, dict: true, length: func(r dictByteArraySizeRow) int64 { return stringSliceBytes(r.Repeated) }},
	{path: "repeated_opt", byteArray: true, dict: true, length: func(r dictByteArraySizeRow) int64 { return stringPtrSliceBytes(r.RepeatedOpt) }},
	{path: "list.list.element", byteArray: true, dict: true, length: func(r dictByteArraySizeRow) int64 { return stringSliceBytes(r.List) }},
	{path: "list_opt.list.element", byteArray: true, dict: true, length: func(r dictByteArraySizeRow) int64 { return stringPtrSliceBytes(r.ListOpt) }},
	{path: "opt_list.list.element", byteArray: true, dict: true, length: func(r dictByteArraySizeRow) int64 { return stringSliceBytes(r.OptList) }},
	{path: "plain", byteArray: true, dict: false, length: func(r dictByteArraySizeRow) int64 { return int64(len(r.Plain)) }},
	{path: "plain_list.list.element", byteArray: true, dict: false, length: func(r dictByteArraySizeRow) int64 { return stringSliceBytes(r.PlainList) }},
	{path: "plain_repeated", byteArray: true, dict: false, length: func(r dictByteArraySizeRow) int64 { return stringSliceBytes(r.PlainRep) }},
	{path: "count", byteArray: false, dict: false, length: func(dictByteArraySizeRow) int64 { return 0 }},
}

type dictByteArrayValueKind int

const (
	dictByteArrayNone dictByteArrayValueKind = iota
	dictByteArrayEmpty
	dictByteArrayNull
	dictByteArrayValues
	dictByteArrayMixed
)

// PageBufferSize of 512 splits a few thousand rows into many data pages.
const (
	dictByteArrayPageBytes = 512
	dictByteArrayManyRows  = 5000
	dictByteArrayMinPages  = 20
)

func TestWriterDictionaryByteArrayUnencodedPageSizes(t *testing.T) {
	cases := []struct {
		name  string
		rows  int
		kind  dictByteArrayValueKind
		pages int // 0: no row group; 1: exactly one data page; >1: at least that many on required
	}{
		{name: "zero rows", rows: 0, kind: dictByteArrayNone, pages: 0},
		{name: "one row empty values", rows: 1, kind: dictByteArrayEmpty, pages: 1},
		{name: "one row nulls", rows: 1, kind: dictByteArrayNull, pages: 1},
		{name: "one row non-empty values", rows: 1, kind: dictByteArrayValues, pages: 1},
		{name: "many rows empty values", rows: dictByteArrayManyRows, kind: dictByteArrayEmpty, pages: dictByteArrayMinPages},
		{name: "many rows nulls", rows: dictByteArrayManyRows, kind: dictByteArrayNull, pages: dictByteArrayMinPages},
		{name: "many rows mixed values", rows: dictByteArrayManyRows, kind: dictByteArrayMixed, pages: dictByteArrayMinPages},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := dictByteArrayRows(tc.rows, tc.kind)
			if len(rows) != tc.rows {
				t.Fatalf("generated %d rows, want %d", len(rows), tc.rows)
			}
			assertDictByteArrayFixture(t, rows, tc.kind)

			var buf bytes.Buffer
			w := NewGenericWriter[dictByteArraySizeRow](&buf, PageBufferSize(dictByteArrayPageBytes))
			if len(rows) > 0 {
				if _, err := w.Write(rows); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			got, err := Read[dictByteArraySizeRow](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatal(err)
			}
			assertDictByteArrayRowsEqual(t, rows, got)

			f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if tc.pages == 0 {
				if n := len(f.RowGroups()); n != 0 {
					t.Fatalf("row groups = %d, want 0", n)
				}
				if n := len(f.OffsetIndexes()); n != 0 {
					t.Fatalf("offset indexes = %d, want 0", n)
				}
				if n := f.NumRows(); n != 0 {
					t.Fatalf("NumRows = %d, want 0", n)
				}
				return
			}

			if got := len(f.RowGroups()); got != 1 {
				t.Fatalf("row groups = %d, want 1", got)
			}
			meta := f.Metadata().RowGroups[0].Columns
			indexes := f.OffsetIndexes()
			chunks := f.RowGroups()[0].ColumnChunks()
			if len(indexes) != len(meta) || len(chunks) != len(meta) {
				t.Fatalf("columns = %d, offset indexes = %d, chunks = %d", len(meta), len(indexes), len(chunks))
			}

			byPath := make(map[string]int, len(meta))
			for i, col := range meta {
				byPath[strings.Join([]string(col.MetaData.PathInSchema), ".")] = i
			}
			for _, spec := range dictByteArrayColumns {
				idx, ok := byPath[spec.path]
				if !ok {
					var paths []string
					for path := range byPath {
						paths = append(paths, path)
					}
					slices.Sort(paths)
					t.Fatalf("missing column %s; have %s", spec.path, strings.Join(paths, ", "))
				}
				checkDictByteArrayColumn(t, spec, rows, meta[idx], indexes[idx], chunks[idx], tc.pages)
			}
		})
	}
}

func checkDictByteArrayColumn(t *testing.T, spec dictByteArrayColumn, rows []dictByteArraySizeRow, chunk format.ColumnChunk, index format.OffsetIndex, pages ColumnChunk, wantPages int) {
	t.Helper()
	path := spec.path
	nPages := len(index.PageLocations)
	switch {
	case wantPages == 1 && nPages != 1:
		t.Errorf("%s: data pages = %d, want 1", path, nPages)
	case wantPages > 1 && spec.path == "required" && nPages < wantPages:
		t.Errorf("%s: data pages = %d, want at least %d with PageBufferSize %d", path, nPages, wantPages, dictByteArrayPageBytes)
	case wantPages > 1 && nPages < 2:
		t.Errorf("%s: data pages = %d, want at least 2", path, nPages)
	}

	var prevRow int64 = -1
	for i, loc := range index.PageLocations {
		if i == 0 && loc.FirstRowIndex != 0 {
			t.Errorf("%s: first page row = %d, want 0", path, loc.FirstRowIndex)
		}
		if loc.FirstRowIndex <= prevRow {
			t.Errorf("%s: page %d first row = %d, want > %d", path, i, loc.FirstRowIndex, prevRow)
		}
		prevRow = loc.FirstRowIndex
	}
	if nPages > 0 && index.PageLocations[nPages-1].FirstRowIndex >= int64(len(rows)) {
		t.Errorf("%s: last page first row = %d, want < %d", path, index.PageLocations[nPages-1].FirstRowIndex, len(rows))
	}

	if !spec.byteArray {
		if chunk.MetaData.Type == format.ByteArray {
			t.Errorf("%s: physical type = BYTE_ARRAY", path)
		}
		if index.UnencodedByteArrayDataBytes != nil {
			t.Errorf("%s: unencoded sizes = %v, want unset", path, index.UnencodedByteArrayDataBytes)
		}
		if got := chunk.MetaData.SizeStatistics.UnencodedByteArrayDataBytes; got != 0 {
			t.Errorf("%s: UnencodedByteArrayDataBytes = %d, want 0", path, got)
		}
		return
	}
	if chunk.MetaData.Type != format.ByteArray {
		t.Fatalf("%s: physical type = %s, want BYTE_ARRAY", path, chunk.MetaData.Type)
	}
	assertDictByteArrayEncoding(t, path, chunk.MetaData.EncodingStats, spec.dict)

	if nPages > 0 && index.UnencodedByteArrayDataBytes == nil {
		t.Fatalf("%s: unencoded sizes unset for %d data pages", path, nPages)
	}
	if len(index.UnencodedByteArrayDataBytes) != nPages {
		t.Fatalf("%s: unencoded sizes = %d, data pages = %d", path, len(index.UnencodedByteArrayDataBytes), nPages)
	}

	decoded := decodedByteArrayPageSizes(t, pages)
	if len(decoded) != nPages {
		t.Fatalf("%s: decoded %d data pages, offset index has %d", path, len(decoded), nPages)
	}
	if !slices.Equal(index.UnencodedByteArrayDataBytes, decoded) {
		t.Errorf("%s: offset index sizes = %v, decoded page sizes = %v", path, []int64(index.UnencodedByteArrayDataBytes), decoded)
	}

	want := dictByteArrayColumnBytes(rows, spec.length)
	got := sumInt64(index.UnencodedByteArrayDataBytes)
	if got != want {
		t.Errorf("%s: sum of page sizes = %d, input bytes = %d", path, got, want)
	}
	if total := chunk.MetaData.SizeStatistics.UnencodedByteArrayDataBytes; total != want || total != got {
		t.Errorf("%s: UnencodedByteArrayDataBytes = %d, page sum = %d, input bytes = %d", path, total, got, want)
	}
}

func assertDictByteArrayEncoding(t *testing.T, path string, stats []format.PageEncodingStats, dict bool) {
	t.Helper()
	want := format.Plain
	if dict {
		want = format.RLEDictionary
	}
	var sawData bool
	for _, st := range stats {
		if st.PageType != format.DataPage && st.PageType != format.DataPageV2 {
			continue
		}
		sawData = true
		if st.Encoding != want {
			t.Errorf("%s: data page encoding = %s, want %s", path, st.Encoding, want)
		}
	}
	if !sawData {
		t.Errorf("%s: no data page encoding", path)
	}
}

func decodedByteArrayPageSizes(t *testing.T, chunk ColumnChunk) []int64 {
	t.Helper()
	pages := chunk.Pages()
	defer pages.Close()
	buf := make([]Value, 256)
	var sizes []int64
	for {
		page, err := pages.ReadPage()
		if err == io.EOF {
			return sizes
		}
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, byteArrayPageBytes(t, page, buf))
		Release(page)
	}
}

func byteArrayPageBytes(t *testing.T, page Page, buf []Value) int64 {
	t.Helper()
	reader := page.Values()
	var size int64
	for {
		n, err := reader.ReadValues(buf)
		for _, value := range buf[:n] {
			if value.IsNull() {
				continue
			}
			size += int64(len(value.ByteArray()))
		}
		if err == io.EOF {
			return size
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("ReadValues returned no values")
		}
	}
}

func assertDictByteArrayFixture(t *testing.T, rows []dictByteArraySizeRow, kind dictByteArrayValueKind) {
	t.Helper()
	switch kind {
	case dictByteArrayNone:
		if len(rows) != 0 {
			t.Fatalf("zero-row fixture has %d rows", len(rows))
		}
	case dictByteArrayEmpty, dictByteArrayNull:
		for _, col := range dictByteArrayColumns {
			if !col.byteArray {
				continue
			}
			if n := dictByteArrayColumnBytes(rows, col.length); n != 0 {
				t.Errorf("%s fixture bytes = %d, want 0", col.path, n)
			}
		}
	case dictByteArrayValues:
		if len(rows) != 1 {
			t.Fatalf("non-empty fixture has %d rows, want 1", len(rows))
		}
		want := map[string]int64{
			"required":                2,  // "é"
			"optional":                4,  // "🙂"
			"repeated":                4,  // "ab" + "ab" + ""
			"repeated_opt":            2,  // "c" + "" + "c"
			"list.list.element":       12, // "中文" + "中文"
			"list_opt.list.element":   2,  // "ab" + null
			"opt_list.list.element":   5,  // "hello" + ""
			"plain":                   2,  // "ab"
			"plain_list.list.element": 4,  // "ab" + "ab"
			"plain_repeated":          2,  // "x" + "x"
		}
		for _, col := range dictByteArrayColumns {
			if !col.byteArray {
				continue
			}
			got := col.length(rows[0])
			if got != want[col.path] {
				t.Errorf("fixture %s = %d, want %d", col.path, got, want[col.path])
			}
		}
	case dictByteArrayMixed:
		var required, plainList int64
		for _, col := range dictByteArrayColumns {
			switch col.path {
			case "required":
				required = dictByteArrayColumnBytes(rows, col.length)
			case "plain_list.list.element":
				plainList = dictByteArrayColumnBytes(rows, col.length)
			}
		}
		// plain_list stores required's value twice on every row.
		if required == 0 || plainList != 2*required {
			t.Fatalf("mixed fixture required = %d, plain_list = %d, want plain_list = 2*required and required > 0", required, plainList)
		}
	default:
		t.Fatalf("unknown fixture kind %d", kind)
	}
}

func dictByteArrayRows(n int, kind dictByteArrayValueKind) []dictByteArraySizeRow {
	if n == 0 {
		return nil
	}
	rows := make([]dictByteArraySizeRow, n)
	for i := range rows {
		switch kind {
		case dictByteArrayEmpty:
			rows[i] = emptyDictByteArrayRow()
		case dictByteArrayNull:
			rows[i] = nullDictByteArrayRow()
		case dictByteArrayValues:
			rows[i] = nonEmptyDictByteArrayRow()
		case dictByteArrayMixed:
			rows[i] = mixedDictByteArrayRow(i)
		default:
			panic(kind)
		}
	}
	return rows
}

func nonEmptyDictByteArrayRow() dictByteArraySizeRow {
	ab := stringp("ab")
	return dictByteArraySizeRow{
		Required:    "é",
		Optional:    stringp("🙂"),
		Repeated:    []string{"ab", "ab", ""},
		RepeatedOpt: []*string{stringp("c"), stringp(""), stringp("c")},
		List:        []string{"中文", "中文"},
		ListOpt:     []*string{ab, nil},
		OptList:     []string{"hello", ""},
		Plain:       "ab",
		PlainList:   []string{"ab", "ab"},
		PlainRep:    []string{"x", "x"},
		Count:       1,
	}
}

func emptyDictByteArrayRow() dictByteArraySizeRow {
	return dictByteArraySizeRow{
		Required:    "",
		Optional:    stringp(""),
		Repeated:    []string{""},
		RepeatedOpt: []*string{stringp("")},
		List:        []string{""},
		ListOpt:     []*string{stringp("")},
		OptList:     []string{},
		Plain:       "",
		PlainList:   []string{""},
		PlainRep:    []string{""},
		Count:       0,
	}
}

func nullDictByteArrayRow() dictByteArraySizeRow {
	return dictByteArraySizeRow{
		Required: "",
		ListOpt:  []*string{nil},
		Plain:    "",
		Count:    0,
	}
}

func mixedDictByteArrayRow(i int) dictByteArraySizeRow {
	vocab := []string{"", "a", "ab", "é", "🙂", "中文"}
	value := vocab[i%len(vocab)]
	other := vocab[(i/3)%len(vocab)]
	row := dictByteArraySizeRow{
		Required:  value,
		Plain:     other,
		PlainList: []string{value, value},
		Count:     int64(i),
	}
	if i%4 != 0 {
		row.Optional = stringp(value)
	}
	if i%5 != 0 {
		row.Repeated = []string{value, value, other}
	}
	if i%6 != 0 {
		row.RepeatedOpt = []*string{stringp(value), stringp(""), stringp(value)}
	}
	switch i % 7 {
	case 0:
		row.List = nil
	case 1:
		row.List = []string{}
	default:
		row.List = []string{other, other}
	}
	if i%8 == 0 {
		row.ListOpt = []*string{nil, stringp(value)}
	} else {
		row.ListOpt = []*string{stringp(value), stringp(value)}
	}
	switch i % 9 {
	case 0:
		row.OptList = nil
	case 1:
		row.OptList = []string{}
	default:
		row.OptList = []string{value, ""}
	}
	if i%2 == 0 {
		row.PlainRep = []string{}
	} else {
		row.PlainRep = []string{other, value}
	}
	return row
}

func assertDictByteArrayRowsEqual(t *testing.T, want, got []dictByteArraySizeRow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("read %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if !dictByteArrayRowEqual(want[i], got[i]) {
			t.Fatalf("row %d:\ngot  %#v\nwant %#v", i, got[i], want[i])
		}
	}
}

func dictByteArrayRowEqual(a, b dictByteArraySizeRow) bool {
	return a.Required == b.Required &&
		a.Plain == b.Plain &&
		a.Count == b.Count &&
		sameStringPtr(a.Optional, b.Optional) &&
		slices.Equal(a.Repeated, b.Repeated) &&
		slices.Equal(a.List, b.List) &&
		slices.Equal(a.PlainList, b.PlainList) &&
		slices.Equal(a.PlainRep, b.PlainRep) &&
		sameOptList(a.OptList, b.OptList) &&
		sameStringPtrSlice(a.RepeatedOpt, b.RepeatedOpt) &&
		sameStringPtrSlice(a.ListOpt, b.ListOpt)
}

func sameOptList(a, b []string) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	return slices.Equal(a, b)
}

func sameStringPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func sameStringPtrSlice(a, b []*string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameStringPtr(a[i], b[i]) {
			return false
		}
	}
	return true
}

func dictByteArrayColumnBytes(rows []dictByteArraySizeRow, length func(dictByteArraySizeRow) int64) int64 {
	var n int64
	for i := range rows {
		n += length(rows[i])
	}
	return n
}

func stringp(s string) *string {
	p := new(string)
	*p = s
	return p
}

func stringPtrBytes(p *string) int64 {
	if p == nil {
		return 0
	}
	return int64(len(*p))
}

func stringSliceBytes(values []string) int64 {
	var n int64
	for _, value := range values {
		n += int64(len(value))
	}
	return n
}

func stringPtrSliceBytes(values []*string) int64 {
	var n int64
	for _, value := range values {
		n += stringPtrBytes(value)
	}
	return n
}

func sumInt64(values []int64) int64 {
	var n int64
	for _, value := range values {
		n += value
	}
	return n
}
