package parquet

import (
	"encoding/binary"
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

// TestDecodeDataPageV2RequiredNullKeepsNumValues checks the value count
// decodeDataPageV2 passes to the page. num_nulls is subtracted only when
// definition levels exist (maxDefinitionLevel > 0), so optionalPage and
// repeatedPage can reinsert the omitted entries. Required columns, NULL
// and otherwise, keep the header num_values. A malformed num_nulls is
// rejected before that adjustment. A required non-NULL payload shorter
// than num_values is rejected.
func TestDecodeDataPageV2RequiredNullKeepsNumValues(t *testing.T) {
	t.Run("required", func(t *testing.T) {
		col := &Column{typ: NullType}
		for _, tc := range []struct {
			name      string
			numValues int32
			numNulls  int32
			want      int64
		}{
			{name: "zero", numValues: 0, numNulls: 0, want: 0},
			{name: "one", numValues: 1, numNulls: 1, want: 1},
			{name: "many", numValues: 8, numNulls: 8, want: 8},
			{name: "nulls below values", numValues: 5, numNulls: 2, want: 5},
			{name: "no nulls", numValues: 4, numNulls: 0, want: 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				page := decodeNullPageV2(t, col, tc.numValues, tc.numNulls, nil)
				if got := pageBase(page).NumValues(); got != tc.want {
					t.Fatalf("base NumValues = %d, want %d", got, tc.want)
				}
				if got := page.NumValues(); got != tc.want {
					t.Fatalf("NumValues = %d, want %d", got, tc.want)
				}
				if got := page.NumNulls(); got != tc.want {
					t.Fatalf("NumNulls = %d, want %d", got, tc.want)
				}
			})
		}
	})

	t.Run("optional subtracts", func(t *testing.T) {
		col := &Column{typ: NullType, maxDefinitionLevel: 1}
		for _, tc := range []struct {
			name      string
			levels    []byte
			numNulls  int32
			wantBase  int64
			wantPage  int64
			wantNulls int64
		}{
			{
				name:      "one null",
				levels:    []byte{0},
				numNulls:  1,
				wantBase:  0,
				wantPage:  1,
				wantNulls: 1,
			},
			{
				name:      "one present",
				levels:    []byte{1},
				numNulls:  0,
				wantBase:  1,
				wantPage:  1,
				wantNulls: 0,
			},
			{
				name:      "mixed",
				levels:    []byte{0, 1, 0, 1, 1},
				numNulls:  2,
				wantBase:  3,
				wantPage:  5,
				wantNulls: 2,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				payload := encodeLevelPayload(t, lookupLevelEncoding(format.RLE, 1), tc.levels)
				header := &format.DataPageHeaderV2{
					NumValues:                  int32(len(tc.levels)),
					NumNulls:                   tc.numNulls,
					NumRows:                    int32(len(tc.levels)),
					Encoding:                   format.Plain,
					DefinitionLevelsByteLength: int32(len(payload)),
				}
				page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: header}, payload, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { Release(page) })
				if got := pageBase(page).NumValues(); got != tc.wantBase {
					t.Fatalf("base NumValues = %d, want %d", got, tc.wantBase)
				}
				if got := page.NumValues(); got != tc.wantPage {
					t.Fatalf("NumValues = %d, want %d", got, tc.wantPage)
				}
				if got := page.NumNulls(); got != tc.wantNulls {
					t.Fatalf("NumNulls = %d, want %d", got, tc.wantNulls)
				}
			})
		}
	})

	t.Run("repeated subtracts", func(t *testing.T) {
		// One empty list (definition level 0) and one list of two nulls.
		col := &Column{typ: NullType, maxRepetitionLevel: 1, maxDefinitionLevel: 1}
		repetition := []byte{0, 0, 1}
		definition := []byte{0, 1, 1}
		rep := encodeLevelPayload(t, lookupLevelEncoding(format.RLE, 1), repetition)
		def := encodeLevelPayload(t, lookupLevelEncoding(format.RLE, 1), definition)
		body := append(append([]byte{}, rep...), def...)
		header := &format.DataPageHeaderV2{
			NumValues:                  int32(len(definition)),
			NumNulls:                   1,
			NumRows:                    2,
			Encoding:                   format.Plain,
			RepetitionLevelsByteLength: int32(len(rep)),
			DefinitionLevelsByteLength: int32(len(def)),
		}
		page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: header}, body, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { Release(page) })
		if got := pageBase(page).NumValues(); got != 2 {
			t.Fatalf("base NumValues = %d, want 2", got)
		}
		if got := page.NumValues(); got != 3 {
			t.Fatalf("NumValues = %d, want 3", got)
		}
		if got := page.NumRows(); got != 2 {
			t.Fatalf("NumRows = %d, want 2", got)
		}
		if got := page.NumNulls(); got != 1 {
			t.Fatalf("NumNulls = %d, want 1", got)
		}
	})

	t.Run("dictionary", func(t *testing.T) {
		col := &Column{typ: NullType}
		for _, tc := range []struct {
			name     string
			encoding format.Encoding
			n        int32
		}{
			{name: "rle zero", encoding: format.RLEDictionary, n: 0},
			{name: "rle one", encoding: format.RLEDictionary, n: 1},
			{name: "rle many", encoding: format.RLEDictionary, n: 8},
			{name: "plain dictionary", encoding: format.PlainDictionary, n: 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
					NumValues: tc.n,
					NumNulls:  tc.n,
					NumRows:   tc.n,
					Encoding:  tc.encoding,
				}}, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { Release(page) })
				if got := page.NumValues(); got != int64(tc.n) {
					t.Fatalf("NumValues = %d, want %d", got, tc.n)
				}
				if got := page.NumNulls(); got != int64(tc.n) {
					t.Fatalf("NumNulls = %d, want %d", got, tc.n)
				}
				if _, ok := pageBase(page).(*nullPage); !ok {
					t.Fatalf("page type = %T, want null page", pageBase(page))
				}
			})
		}
	})

	t.Run("required non-null", func(t *testing.T) {
		col := &Column{typ: Int64Type}
		for _, tc := range []struct {
			name      string
			numValues int32
			numNulls  int32
			data      []byte
			want      []int64
			wantErr   bool
		}{
			{name: "zero", numValues: 0, numNulls: 0, want: []int64{}},
			{name: "one", numValues: 1, numNulls: 0, data: int64PageBytes(1), want: []int64{1}},
			{name: "many", numValues: 4, numNulls: 0, data: int64PageBytes(1, 2, 3, 4), want: []int64{1, 2, 3, 4}},
			// num_nulls is not subtracted: the payload still holds every value.
			{name: "one with null count", numValues: 1, numNulls: 1, data: int64PageBytes(7), want: []int64{7}},
			{name: "many with null count", numValues: 4, numNulls: 2, data: int64PageBytes(1, 2, 3, 4), want: []int64{1, 2, 3, 4}},
			{name: "many all null count", numValues: 4, numNulls: 4, data: int64PageBytes(1, 2, 3, 4), want: []int64{1, 2, 3, 4}},
			// A short payload is not repaired by subtracting num_nulls.
			{name: "truncated empty", numValues: 4, numNulls: 4, wantErr: true},
			{name: "truncated one", numValues: 1, numNulls: 1, wantErr: true},
			{name: "truncated short", numValues: 4, numNulls: 2, data: int64PageBytes(1, 2), wantErr: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
					NumValues: tc.numValues,
					NumNulls:  tc.numNulls,
					NumRows:   tc.numValues,
					Encoding:  format.Plain,
				}}, tc.data, nil)
				if tc.wantErr {
					if page != nil {
						Release(page)
					}
					if !errors.Is(err, ErrCorrupted) {
						t.Fatalf("err = %v, want %v", err, ErrCorrupted)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { Release(page) })
				if got := page.NumValues(); got != int64(len(tc.want)) {
					t.Fatalf("NumValues = %d, want %d", got, len(tc.want))
				}
				data := page.Data()
				if got := data.Int64(); !slices.Equal(got, tc.want) {
					t.Fatalf("values = %v, want %v", got, tc.want)
				}
			})
		}
	})

	t.Run("optional non-null subtracts", func(t *testing.T) {
		col := &Column{typ: Int64Type, maxDefinitionLevel: 1}
		for _, tc := range []struct {
			name      string
			levels    []byte
			values    []int64
			numNulls  int32
			wantBase  int64
			wantPage  int64
			wantNulls int64
		}{
			{name: "one null", levels: []byte{0}, numNulls: 1, wantBase: 0, wantPage: 1, wantNulls: 1},
			{name: "one present", levels: []byte{1}, values: []int64{9}, wantBase: 1, wantPage: 1, wantNulls: 0},
			{
				name:      "many",
				levels:    []byte{0, 1, 0, 1, 1},
				values:    []int64{4, 5, 6},
				numNulls:  2,
				wantBase:  3,
				wantPage:  5,
				wantNulls: 2,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				payload := encodeLevelPayload(t, lookupLevelEncoding(format.RLE, 1), tc.levels)
				body := append(append([]byte{}, payload...), int64PageBytes(tc.values...)...)
				header := &format.DataPageHeaderV2{
					NumValues:                  int32(len(tc.levels)),
					NumNulls:                   tc.numNulls,
					NumRows:                    int32(len(tc.levels)),
					Encoding:                   format.Plain,
					DefinitionLevelsByteLength: int32(len(payload)),
				}
				page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: header}, body, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { Release(page) })
				if got := pageBase(page).NumValues(); got != tc.wantBase {
					t.Fatalf("base NumValues = %d, want %d", got, tc.wantBase)
				}
				if got := page.NumValues(); got != tc.wantPage {
					t.Fatalf("NumValues = %d, want %d", got, tc.wantPage)
				}
				if got := page.NumNulls(); got != tc.wantNulls {
					t.Fatalf("NumNulls = %d, want %d", got, tc.wantNulls)
				}
				data := pageBase(page).Data()
				if got := data.Int64(); !slices.Equal(got, tc.values) {
					t.Fatalf("values = %v, want %v", got, tc.values)
				}
			})
		}
	})

	t.Run("malformed", func(t *testing.T) {
		columns := []*Column{
			{typ: NullType},
			{typ: NullType, maxDefinitionLevel: 1},
			{typ: Int64Type},
		}
		for i, col := range columns {
			for _, tc := range []struct {
				name      string
				numValues int32
				numNulls  int32
			}{
				{name: "negative nulls", numValues: 4, numNulls: -1},
				{name: "nulls exceed values", numValues: 4, numNulls: 5},
				{name: "negative values", numValues: -1, numNulls: 0},
			} {
				t.Run(tc.name+"/"+strconv.Itoa(i), func(t *testing.T) {
					page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
						NumValues: tc.numValues,
						NumNulls:  tc.numNulls,
						NumRows:   1,
						Encoding:  format.Plain,
					}}, nil, nil)
					if page != nil {
						Release(page)
					}
					if !errors.Is(err, ErrCorrupted) {
						t.Fatalf("err = %v, want %v", err, ErrCorrupted)
					}
				})
			}
		}
	})
}

func decodeNullPageV2(t *testing.T, col *Column, numValues, numNulls int32, data []byte) Page {
	t.Helper()
	page, err := col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
		NumValues: numValues,
		NumNulls:  numNulls,
		NumRows:   numValues,
		Encoding:  format.Plain,
	}}, data, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Release(page) })
	return page
}

// logicalNullType reports whatever logical type its inner Type reports,
// without being a *nullType itself. decodeDataPage must recognize NULL
// from LogicalType.
type logicalNullType struct{ Type }

func (t logicalNullType) LogicalType() *format.LogicalType { return t.Type.LogicalType() }

func TestDecodeDictionaryPageLogicalNull(t *testing.T) {
	nullCol := &Column{typ: logicalNullType{Type: NullType}}
	for _, version := range []int{1, 2} {
		for _, tc := range []struct {
			name     string
			encoding format.Encoding
			n        int32
		}{
			{name: "rle zero", encoding: format.RLEDictionary, n: 0},
			{name: "rle one", encoding: format.RLEDictionary, n: 1},
			{name: "rle many", encoding: format.RLEDictionary, n: 8},
			{name: "plain dictionary", encoding: format.PlainDictionary, n: 4},
		} {
			t.Run("v"+strconv.Itoa(version)+"/"+tc.name, func(t *testing.T) {
				page, err := decodeVersionedDataPage(nullCol, version, tc.encoding, tc.n, tc.n, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { Release(page) })
				if got := page.NumValues(); got != int64(tc.n) {
					t.Fatalf("NumValues = %d, want %d", got, tc.n)
				}
				if got := page.NumNulls(); got != int64(tc.n) {
					t.Fatalf("NumNulls = %d, want %d", got, tc.n)
				}
				if _, ok := pageBase(page).(*nullPage); !ok {
					t.Fatalf("page type = %T, want null page", pageBase(page))
				}
			})
		}
	}

	// A wrapper whose logical type is not NULL still needs a dictionary.
	// BooleanType.LogicalType is nil, which is not a NULL annotation.
	for _, col := range []*Column{
		{typ: logicalNullType{Type: Int64Type}},
		{typ: BooleanType},
	} {
		for _, n := range []int32{0, 1, 8} {
			page, err := decodeVersionedDataPage(col, 2, format.RLEDictionary, n, 0, nil)
			if page != nil {
				Release(page)
			}
			if !errors.Is(err, ErrCorrupted) {
				t.Fatalf("%s n=%d err = %v, want %v", col.typ, n, err, ErrCorrupted)
			}
		}
	}
}

func decodeVersionedDataPage(col *Column, version int, enc format.Encoding, numValues, numNulls int32, data []byte) (Page, error) {
	switch version {
	case 1:
		return col.DecodeDataPageV1(DataPageHeaderV1{header: &format.DataPageHeader{
			NumValues:               numValues,
			Encoding:                enc,
			DefinitionLevelEncoding: format.RLE,
			RepetitionLevelEncoding: format.RLE,
		}}, data, nil)
	default:
		return col.DecodeDataPageV2(DataPageHeaderV2{header: &format.DataPageHeaderV2{
			NumValues: numValues,
			NumNulls:  numNulls,
			NumRows:   numValues,
			Encoding:  enc,
		}}, data, nil)
	}
}

func int64PageBytes(values ...int64) []byte {
	buf := make([]byte, 8*len(values))
	for i, v := range values {
		binary.LittleEndian.PutUint64(buf[i*8:], uint64(v))
	}
	return buf
}

func pageBase(page Page) Page {
	for {
		switch p := page.(type) {
		case *bufferedPage:
			page = p.Page
		case *optionalPage:
			return p.base
		case *repeatedPage:
			return p.base
		default:
			return page
		}
	}
}
