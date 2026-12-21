package parquet

import (
	"errors"
	"strconv"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

// TestDecodeDataPageV2RequiredNullKeepsNumValues checks the value count
// decodeDataPageV2 passes to the page. A required NULL column keeps the
// header num_values. A NULL column with definition levels, and a required
// non-NULL column, still subtract num_nulls. A malformed num_nulls is
// rejected before that adjustment.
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

	t.Run("required non-null still subtracts", func(t *testing.T) {
		col := &Column{typ: Int64Type}
		page := decodeNullPageV2(t, col, 4, 4, nil)
		if got := page.NumValues(); got != 0 {
			t.Fatalf("NumValues = %d, want 0", got)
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
