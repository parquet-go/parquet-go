package parquet_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

type dictPoolRow struct {
	Str   string    `parquet:"str,dict"`
	I32   int32     `parquet:"i32,dict"`
	I64   int64     `parquet:"i64,dict"`
	FLBA8 [8]byte   `parquet:"flba8,dict"`
	Fixed [16]byte  `parquet:"fixed,dict"`
	ID    uuid.UUID `parquet:"id,dict"`
}

const dictPoolNumCols = 6

func makeDictPoolRows(n int, prefix string, base, strPad int) []dictPoolRow {
	rows := make([]dictPoolRow, n)
	const cardinality = 64
	pad := strings.Repeat(prefix[:1], strPad)
	for i := range n {
		k := i % cardinality
		var flba8 [8]byte
		copy(flba8[:], fmt.Sprintf("%s%04d", prefix[:3], k))
		var fixed [16]byte
		copy(fixed[:], fmt.Sprintf("%s-%04d", prefix, k))
		var id uuid.UUID
		copy(id[:], fixed[:])
		binary.BigEndian.PutUint32(id[12:], uint32(base+k))
		rows[i] = dictPoolRow{
			Str:   fmt.Sprintf("%s%s-%04d", pad, prefix, k),
			I32:   int32(base + k),
			I64:   int64(base*1000 + k),
			FLBA8: flba8,
			Fixed: fixed,
			ID:    id,
		}
	}
	return rows
}

func readAllValuesErr(vr parquet.ValueReader) ([]parquet.Value, error) {
	var out []parquet.Value
	buf := make([]parquet.Value, 128)
	for {
		n, err := vr.ReadValues(buf)
		out = append(out, buf[:n]...)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func readAllValues(t *testing.T, vr parquet.ValueReader) []parquet.Value {
	t.Helper()
	vals, err := readAllValuesErr(vr)
	if err != nil {
		t.Fatalf("ReadValues: %v", err)
	}
	return vals
}

func checkColValue(colIdx int, got parquet.Value, want dictPoolRow) error {
	switch colIdx {
	case 0:
		if s := got.String(); s != want.Str {
			return fmt.Errorf("str = %q, want %q", s, want.Str)
		}
	case 1:
		if v := got.Int32(); v != want.I32 {
			return fmt.Errorf("i32 = %d, want %d", v, want.I32)
		}
	case 2:
		if v := got.Int64(); v != want.I64 {
			return fmt.Errorf("i64 = %d, want %d", v, want.I64)
		}
	case 3:
		if b := got.ByteArray(); !bytes.Equal(b, want.FLBA8[:]) {
			return fmt.Errorf("flba8 = %q, want %q", b, want.FLBA8[:])
		}
	case 4:
		if b := got.ByteArray(); !bytes.Equal(b, want.Fixed[:]) {
			return fmt.Errorf("fixed = %q, want %q", b, want.Fixed[:])
		}
	case 5:
		if b := got.ByteArray(); !bytes.Equal(b, want.ID[:]) {
			return fmt.Errorf("id = %x, want %x", b, want.ID[:])
		}
	}
	return nil
}

func assertColValue(t *testing.T, colIdx int, got parquet.Value, want dictPoolRow) {
	t.Helper()
	if err := checkColValue(colIdx, got, want); err != nil {
		t.Fatal(err)
	}
}

func stressDictPoolReuseErr(other []byte) error {
	f, err := parquet.OpenFile(bytes.NewReader(other), int64(len(other)))
	if err != nil {
		return fmt.Errorf("open other file: %w", err)
	}
	for range 4 {
		for _, rg := range f.RowGroups() {
			for _, cc := range rg.ColumnChunks() {
				pages := cc.Pages()
				for {
					p, err := pages.ReadPage()
					if err == io.EOF {
						break
					}
					if err != nil {
						return fmt.Errorf("read other page: %w", err)
					}
					parquet.Release(p)
				}
				if err := pages.Close(); err != nil {
					return fmt.Errorf("close other pages: %w", err)
				}
			}
		}
	}
	return nil
}

func stressDictPoolReuse(t *testing.T, other []byte) {
	t.Helper()
	if err := stressDictPoolReuseErr(other); err != nil {
		t.Fatal(err)
	}
}

func TestDictionaryPoolLifecycle(t *testing.T) {
	if !withTracebufLeakCheck(t, "") {
		return
	}

	// Distinct string lengths between rowsA and rowsB catch dictOffsets reuse bugs
	// independently of dictValues byte corruption.
	rowsA := makeDictPoolRows(512, "alpha", 1000, 0)
	rowsB := makeDictPoolRows(512, "zzzzz", 9000, 64)
	codecs := []struct {
		name  string
		codec compress.Codec
	}{
		{"Uncompressed", &parquet.Uncompressed},
		{"ZSTD", &parquet.Zstd},
	}

	for _, tc := range codecs {
		rawA := writeParquet(t, rowsA, parquet.Compression(tc.codec), parquet.PageBufferSize(512))
		rawB := writeParquet(t, rowsB, parquet.Compression(tc.codec), parquet.PageBufferSize(512))

		t.Run("RoundTrip/"+tc.name, func(t *testing.T) {
			f := openParquet(t, rawA)
			for colIdx, cc := range f.RowGroups()[0].ColumnChunks() {
				pages := cc.Pages()
				var got []parquet.Value
				for {
					p, err := pages.ReadPage()
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatalf("col %d ReadPage: %v", colIdx, err)
					}
					got = append(got, readAllValues(t, p.Values())...)
					parquet.Release(p)
				}
				if len(got) != len(rowsA) {
					t.Fatalf("col %d got %d values, want %d", colIdx, len(got), len(rowsA))
				}
				for i, v := range got {
					assertColValue(t, colIdx, v, rowsA[i])
				}
				if err := pages.SeekToRow(100); err != nil {
					t.Fatalf("col %d SeekToRow: %v", colIdx, err)
				}
				p, err := pages.ReadPage()
				if err != nil {
					t.Fatalf("col %d ReadPage after SeekToRow: %v", colIdx, err)
				}
				assertColValue(t, colIdx, readAllValues(t, p.Values())[0], rowsA[100])
				parquet.Release(p)
				if err := pages.Close(); err != nil {
					t.Fatalf("col %d first Close: %v", colIdx, err)
				}
				if err := pages.Close(); err != nil {
					t.Fatalf("col %d second Close: %v", colIdx, err)
				}
			}
			collectTracebufLeaks(t)
		})

		t.Run("CloseBeforePageRelease/"+tc.name, func(t *testing.T) {
			f := openParquet(t, rawA)
			var held []parquet.Page
			for _, cc := range f.RowGroups()[0].ColumnChunks() {
				pages := cc.Pages()
				p, err := pages.ReadPage()
				if err != nil {
					t.Fatalf("ReadPage: %v", err)
				}
				if err := pages.Close(); err != nil {
					t.Fatalf("Close before Release: %v", err)
				}
				held = append(held, p)
			}
			stressDictPoolReuse(t, rawB)
			out := make([]parquet.Value, 1)
			for i, p := range held {
				assertColValue(t, i, readAllValues(t, p.Values())[0], rowsA[0])
				p.Dictionary().Lookup([]int32{0}, out)
				assertColValue(t, i, out[0], rowsA[0])
				parquet.Release(p)
			}
			held = nil
			collectTracebufLeaks(t)
		})

		t.Run("ReleaseAndDetachValues/"+tc.name, func(t *testing.T) {
			f := openParquet(t, rawA)
			rr := f.RowGroups()[0].Rows()
			var savedRows []parquet.Row
			buf := make([]parquet.Row, 64)
			for {
				n, err := rr.ReadRows(buf)
				for i := range n {
					cp := make(parquet.Row, len(buf[i]))
					copy(cp, buf[i])
					savedRows = append(savedRows, cp)
				}
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatalf("ReadRows: %v", err)
				}
			}
			if err := rr.Close(); err != nil {
				t.Fatalf("Rows.Close: %v", err)
			}
			savedCols := make([][]parquet.Value, dictPoolNumCols)
			for _, colIdx := range []int{0, 3, 4, 5} {
				vr := parquet.NewColumnChunkValueReader(f.RowGroups()[0].ColumnChunks()[colIdx])
				savedCols[colIdx] = readAllValues(t, vr)
				if err := vr.Close(); err != nil {
					t.Fatalf("col %d ValueReader.Close: %v", colIdx, err)
				}
			}

			stressDictPoolReuse(t, rawB)

			if len(savedRows) != len(rowsA) {
				t.Fatalf("got %d rows, want %d", len(savedRows), len(rowsA))
			}
			for i, row := range savedRows {
				for colIdx := range dictPoolNumCols {
					assertColValue(t, colIdx, row[colIdx], rowsA[i])
				}
			}
			for _, colIdx := range []int{0, 3, 4, 5} {
				for i, v := range savedCols[colIdx] {
					assertColValue(t, colIdx, v, rowsA[i])
				}
			}
			savedRows = nil
			savedCols = nil
			collectTracebufLeaks(t)
		})
	}

	t.Run("ReadDictionaryAndClosedFilePages", func(t *testing.T) {
		rawA := writeParquet(t, rowsA, parquet.Compression(&parquet.Zstd))
		rawB := writeParquet(t, rowsB, parquet.Compression(&parquet.Zstd))
		f := openParquet(t, rawA)
		for _, readPageFirst := range []bool{false, true} {
			dicts := make([]parquet.Dictionary, 0, dictPoolNumCols)
			for _, cc := range f.RowGroups()[0].ColumnChunks() {
				fp := cc.Pages().(*parquet.FilePages)
				if readPageFirst {
					p, err := fp.ReadPage()
					if err != nil {
						t.Fatalf("ReadPage: %v", err)
					}
					parquet.Release(p)
				}
				d, err := fp.ReadDictionary()
				if err != nil || d == nil {
					t.Fatalf("ReadDictionary = (%v, %v), want non-nil dict", d, err)
				}
				if err := fp.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if p, err := fp.ReadPage(); p != nil || err != io.EOF {
					t.Fatalf("closed ReadPage = (%v, %v), want (nil, io.EOF)", p, err)
				}
				if cd, err := fp.ReadDictionary(); cd != nil || err != nil {
					t.Fatalf("closed ReadDictionary = (%v, %v), want (nil, nil)", cd, err)
				}
				if err := fp.SeekToRow(0); err != io.ErrClosedPipe {
					t.Fatalf("closed SeekToRow = %v, want io.ErrClosedPipe", err)
				}
				dicts = append(dicts, d)
			}
			stressDictPoolReuse(t, rawB)
			out := make([]parquet.Value, 1)
			for i, d := range dicts {
				d.Lookup([]int32{0}, out)
				assertColValue(t, i, out[0], rowsA[0])
			}
			dicts = nil
		}
		collectTracebufLeaks(t)
	})

	t.Run("OptionalAndRepeated", func(t *testing.T) {
		type nestedRow struct {
			Opt *string  `parquet:"opt,dict,optional"`
			Rep []string `parquet:"rep,dict"`
		}
		rows := make([]nestedRow, 256)
		for i := range rows {
			if i%3 != 0 {
				s := fmt.Sprintf("opt-%02d", i%16)
				rows[i].Opt = &s
			}
			if i%4 != 0 {
				rows[i].Rep = []string{fmt.Sprintf("rep-a-%02d", i%16), fmt.Sprintf("rep-b-%02d", i%16)}
			}
		}
		raw := writeParquet(t, rows, parquet.Compression(&parquet.Zstd), parquet.PageBufferSize(512))
		rawOther := writeParquet(t, rowsB, parquet.Compression(&parquet.Zstd))
		f := openParquet(t, raw)

		var heldVals [2][]parquet.Value
		var heldBounds [2][2]parquet.Value
		var wantBounds [2][2][]byte
		for colIdx, cc := range f.RowGroups()[0].ColumnChunks() {
			pages := cc.Pages()
			for first := true; ; first = false {
				p, err := pages.ReadPage()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatalf("col %d ReadPage: %v", colIdx, err)
				}
				if first {
					minV, maxV, ok := p.Bounds()
					if !ok {
						t.Fatalf("col %d expected bounds", colIdx)
					}
					heldBounds[colIdx] = [2]parquet.Value{minV, maxV}
					wantBounds[colIdx] = [2][]byte{append([]byte(nil), minV.Bytes()...), append([]byte(nil), maxV.Bytes()...)}
					s := p.Slice(0, p.NumRows())
					parquet.Release(p)
					p = s
				}
				heldVals[colIdx] = append(heldVals[colIdx], readAllValues(t, p.Values())...)
				parquet.Release(p)
			}
			if err := pages.Close(); err != nil {
				t.Fatalf("col %d Close: %v", colIdx, err)
			}
		}
		stressDictPoolReuse(t, rawOther)

		for colIdx := range 2 {
			if !bytes.Equal(heldBounds[colIdx][0].Bytes(), wantBounds[colIdx][0]) ||
				!bytes.Equal(heldBounds[colIdx][1].Bytes(), wantBounds[colIdx][1]) {
				t.Fatalf("col %d bounds corrupted after pool reuse", colIdx)
			}
		}
		if len(heldVals[0]) != len(rows) {
			t.Fatalf("opt values = %d, want %d", len(heldVals[0]), len(rows))
		}
		for i, v := range heldVals[0] {
			if rows[i].Opt == nil {
				if !v.IsNull() {
					t.Fatalf("opt[%d] = %q, want null", i, v.String())
				}
			} else if v.String() != *rows[i].Opt {
				t.Fatalf("opt[%d] = %q, want %q", i, v.String(), *rows[i].Opt)
			}
		}
		repNonNull := 0
		for _, v := range heldVals[1] {
			if !v.IsNull() {
				if !strings.HasPrefix(v.String(), "rep-") {
					t.Fatalf("rep value corrupted: %q", v.String())
				}
				repNonNull++
			}
		}
		if repNonNull == 0 {
			t.Fatal("expected non-null repeated values")
		}
		heldVals = [2][]parquet.Value{}
		heldBounds = [2][2]parquet.Value{}
		collectTracebufLeaks(t)
	})

	t.Run("EmptyStringDictionary", func(t *testing.T) {
		type emptyRow struct {
			S string `parquet:"s,dict"`
		}
		raw := writeParquet(t, make([]emptyRow, 16), parquet.Compression(&parquet.Uncompressed))
		pages := openParquet(t, raw).RowGroups()[0].ColumnChunks()[0].Pages().(*parquet.FilePages)
		p, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("ReadPage: %v", err)
		}
		vals := readAllValues(t, p.Values())
		if len(vals) != 16 || vals[0].String() != "" {
			t.Fatalf("unexpected empty-string values: len=%d first=%q", len(vals), vals[0].String())
		}
		parquet.Release(p)
		dict, err := pages.ReadDictionary()
		if err != nil {
			t.Fatalf("ReadDictionary: %v", err)
		}
		if err := pages.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		idxs := make([]int32, 1)
		dict.Insert(idxs, []parquet.Value{parquet.ByteArrayValue([]byte("mutated"))})
		stressDictPoolReuse(t, writeParquet(t, rowsB, parquet.Compression(&parquet.Uncompressed)))
		out := make([]parquet.Value, 1)
		dict.Lookup(idxs, out)
		if got := out[0].String(); got != "mutated" {
			t.Fatalf("Lookup(inserted) = %q, want %q", got, "mutated")
		}
		dict = nil
		collectTracebufLeaks(t)
	})

	t.Run("VariantMultiRowGroup", func(t *testing.T) {
		// Exercises dict -> plain -> dict transitions across all shredded leaf types.
		built := dictRowGroupCase{
			name: "dict-plain-dict",
			groups: []dictGroup{
				{dict: true, keys: []int{0, 1, 2, -1, 0, 3}},
				{dict: false, keys: []int{10, 11, -1, 12}},
				{dict: true, keys: []int{20, 21, 20, 22, -1}},
			},
			pageSize: 256,
		}.buildPieces(t)
		got, present := readVariantMerged(t, built.rg, 4)
		assertVariantRows(t, got, present, built.want, built.present)
		collectTracebufLeaks(t)
	})

	t.Run("CorruptedDictionaryNoLeak", func(t *testing.T) {
		for _, tc := range codecs {
			t.Run(tc.name, func(t *testing.T) {
				raw := writeParquet(t, makeDictPoolRows(64, "alpha", 1000, 0), parquet.Compression(tc.codec))
				dictOff := openParquet(t, raw).Metadata().RowGroups[0].Columns[0].MetaData.DictionaryPageOffset

				pr := (&thrift.CompactProtocol{}).NewReaderFromBytes(raw[dictOff:])
				var hdr format.PageHeader
				if err := thrift.NewDecoder(pr).Decode(&hdr); err != nil {
					t.Fatalf("decode PageHeader: %v", err)
				}
				bodyOff := int(dictOff) + pr.BytesRead()
				body := append([]byte(nil), raw[bodyOff:bodyOff+int(hdr.CompressedPageSize)]...)

				// Decode, corrupt the PLAIN ByteArray length prefix, and re-encode so
				// decompression succeeds and DecodeByteArray fails.
				plainBody, err := tc.codec.Decode(nil, body)
				if err != nil {
					t.Fatalf("decompress dict body: %v", err)
				}
				plainBody[0], plainBody[1], plainBody[2], plainBody[3] = 0xFF, 0xFF, 0xFF, 0x7F
				body, err = tc.codec.Encode(nil, plainBody)
				if err != nil {
					t.Fatalf("recompress dict body: %v", err)
				}
				hdr.CompressedPageSize = int32(len(body))
				hdr.CRC = 0
				hdrBytes, err := thrift.Marshal(&thrift.CompactProtocol{}, &hdr)
				if err != nil {
					t.Fatalf("marshal PageHeader: %v", err)
				}

				corrupted := append([]byte(nil), raw...)
				n := copy(corrupted[dictOff:], hdrBytes)
				copy(corrupted[int(dictOff)+n:], body)

				pages := openParquet(t, corrupted).RowGroups()[0].ColumnChunks()[0].Pages()
				if p, err := pages.ReadPage(); err == nil {
					parquet.Release(p)
					t.Fatal("expected error decoding corrupted dictionary page")
				} else if !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "too short to contain a PLAIN encoded byte array value") {
					t.Fatalf("expected PLAIN byte array decode error, got: %v", err)
				}
				if err := pages.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				collectTracebufLeaks(t)
			})
		}
	})
}

func TestDictionaryPoolCapacityClipped(t *testing.T) {
	raw := writeParquet(t, makeDictPoolRows(64, "alpha", 1000, 0), parquet.Compression(&parquet.Zstd))
	f := openParquet(t, raw)

	// ByteArray column (col 0): values and offsets must both be clipped to len.
	baPages := f.RowGroups()[0].ColumnChunks()[0].Pages()
	baPage, err := baPages.ReadPage()
	if err != nil {
		t.Fatalf("ReadPage(ByteArray): %v", err)
	}
	baDict := baPage.Dictionary()
	baData := baDict.Page().Data()
	baVals, baOffs := baData.ByteArray()
	if cap(baVals) != len(baVals) {
		t.Fatalf("ByteArray dict values cap=%d, want len=%d", cap(baVals), len(baVals))
	}
	if cap(baOffs) != len(baOffs) {
		t.Fatalf("ByteArray dict offsets cap=%d, want len=%d", cap(baOffs), len(baOffs))
	}
	parquet.Release(baPage)
	if err := baPages.Close(); err != nil {
		t.Fatalf("Close(ByteArray): %v", err)
	}

	// Non-16-byte FixedLenByteArray column (col 3, [8]byte): cap must equal len
	// and out-of-bounds Lookup(dict.Len()) must panic instead of reading stale tail bytes.
	flbaPages := f.RowGroups()[0].ColumnChunks()[3].Pages()
	flbaPage, err := flbaPages.ReadPage()
	if err != nil {
		t.Fatalf("ReadPage(FLBA8): %v", err)
	}
	flbaDict := flbaPage.Dictionary()
	flbaValues := flbaDict.Page().Data()
	flbaData, flbaSize := flbaValues.FixedLenByteArray()
	if flbaSize != 8 {
		t.Fatalf("FLBA8 size=%d, want 8", flbaSize)
	}
	if cap(flbaData) != len(flbaData) {
		t.Fatalf("FLBA8 dict data cap=%d, want len=%d", cap(flbaData), len(flbaData))
	}
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		out := make([]parquet.Value, 1)
		flbaDict.Lookup([]int32{int32(flbaDict.Len())}, out)
	}()
	if !panicked {
		t.Fatalf("FLBA8 dict Lookup(%d) did not panic; excess pooled capacity leaked", flbaDict.Len())
	}
	parquet.Release(flbaPage)
	if err := flbaPages.Close(); err != nil {
		t.Fatalf("Close(FLBA8): %v", err)
	}
}

func TestDictionaryPoolEscapeRoutes(t *testing.T) {
	rowsA := makeDictPoolRows(256, "alpha", 1000, 0)
	rowsB := makeDictPoolRows(256, "zzzzz", 9000, 64)
	rawA := writeParquet(t, rowsA, parquet.Compression(&parquet.Zstd), parquet.PageBufferSize(512))
	rawB := writeParquet(t, rowsB, parquet.Compression(&parquet.Zstd), parquet.PageBufferSize(512))
	f := openParquet(t, rawA)

	// Cyclic permutation by 1 moves every column so ConvertRowGroup wraps all 6 in convertedPage.
	type rotatedRow struct {
		ID    uuid.UUID `parquet:"id,dict"`
		Str   string    `parquet:"str,dict"`
		I32   int32     `parquet:"i32,dict"`
		I64   int64     `parquet:"i64,dict"`
		FLBA8 [8]byte   `parquet:"flba8,dict"`
		Fixed [16]byte  `parquet:"fixed,dict"`
	}
	conv, err := parquet.Convert(parquet.SchemaOf(new(rotatedRow)), f.Schema())
	if err != nil {
		t.Fatalf("Convert: %v", err)
	}
	convertedRG := parquet.ConvertRowGroup(f.RowGroups()[0], conv)

	type pageMode struct {
		name      string
		openPages func(colIdx int) parquet.Pages
		transform func(p parquet.Page) parquet.Page
	}
	modes := []pageMode{
		{
			name:      "Plain",
			openPages: func(colIdx int) parquet.Pages { return f.RowGroups()[0].ColumnChunks()[colIdx].Pages() },
		},
		{
			name:      "Slice",
			openPages: func(colIdx int) parquet.Pages { return f.RowGroups()[0].ColumnChunks()[colIdx].Pages() },
			transform: func(p parquet.Page) parquet.Page {
				s := p.Slice(0, p.NumRows()/2)
				parquet.Release(p)
				return s
			},
		},
		{
			name: "AsyncPages",
			openPages: func(colIdx int) parquet.Pages {
				return parquet.AsyncPages(f.RowGroups()[0].ColumnChunks()[colIdx].Pages())
			},
		},
		{
			name: "Converted",
			openPages: func(colIdx int) parquet.Pages {
				return convertedRG.ColumnChunks()[(colIdx+1)%dictPoolNumCols].Pages()
			},
		},
	}

	readOne := func(t *testing.T, m pageMode, colIdx int) (parquet.Pages, parquet.Page) {
		t.Helper()
		pages := m.openPages(colIdx)
		p, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("%s col %d ReadPage: %v", m.name, colIdx, err)
		}
		if m.transform != nil {
			p = m.transform(p)
		}
		return pages, p
	}

	routes := []struct {
		name   string
		escape func(t *testing.T, colIdx int, p parquet.Page) func(t *testing.T)
	}{
		{
			name: "Dictionary",
			escape: func(t *testing.T, colIdx int, p parquet.Page) func(t *testing.T) {
				d := p.Dictionary()
				return func(t *testing.T) {
					out := make([]parquet.Value, 1)
					d.Lookup([]int32{0}, out)
					assertColValue(t, colIdx, out[0], rowsA[0])
				}
			},
		},
		{
			name: "Type",
			escape: func(t *testing.T, colIdx int, p parquet.Page) func(t *testing.T) {
				typ := p.Type()
				return func(t *testing.T) {
					out := make([]parquet.Value, 1)
					typ.NewPage(0, 1, encoding.Int32Values([]int32{0})).Dictionary().Lookup([]int32{0}, out)
					assertColValue(t, colIdx, out[0], rowsA[0])
					typ.NewColumnBuffer(0, 1).Dictionary().Lookup([]int32{0}, out)
					assertColValue(t, colIdx, out[0], rowsA[0])
				}
			},
		},
		{
			name: "Values",
			escape: func(t *testing.T, colIdx int, p parquet.Page) func(t *testing.T) {
				vals := readAllValues(t, p.Values())
				if len(vals) == 0 {
					t.Fatalf("col %d read 0 values", colIdx)
				}
				return func(t *testing.T) {
					for i, v := range vals {
						assertColValue(t, colIdx, v, rowsA[i])
					}
				}
			},
		},
		{
			name: "Bounds",
			escape: func(t *testing.T, colIdx int, p parquet.Page) func(t *testing.T) {
				minV, maxV, ok := p.Bounds()
				if !ok {
					t.Fatalf("col %d Bounds() returned ok=false", colIdx)
				}
				wantMin := append([]byte(nil), minV.Bytes()...)
				wantMax := append([]byte(nil), maxV.Bytes()...)
				return func(t *testing.T) {
					if !bytes.Equal(minV.Bytes(), wantMin) {
						t.Fatalf("col %d min bound corrupted: got %x, want %x", colIdx, minV.Bytes(), wantMin)
					}
					if !bytes.Equal(maxV.Bytes(), wantMax) {
						t.Fatalf("col %d max bound corrupted: got %x, want %x", colIdx, maxV.Bytes(), wantMax)
					}
				}
			},
		},
	}

	for _, m := range modes {
		for _, r := range routes {
			t.Run(m.name+"/"+r.name, func(t *testing.T) {
				checks := make([]func(t *testing.T), dictPoolNumCols)
				for colIdx := range dictPoolNumCols {
					pages, p := readOne(t, m, colIdx)
					checks[colIdx] = r.escape(t, colIdx, p)
					parquet.Release(p)
					if err := pages.Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}
				}
				stressDictPoolReuse(t, rawB)
				for _, verify := range checks {
					verify(t)
				}
			})
		}
	}
}

func TestDictionaryPoolAsyncConcurrent(t *testing.T) {
	rowsA := makeDictPoolRows(512, "alpha", 1000, 0)
	rawA := writeParquet(t, rowsA, parquet.Compression(&parquet.Zstd), parquet.PageBufferSize(256))
	rawB := writeParquet(t, makeDictPoolRows(512, "zzzzz", 9000, 64), parquet.Compression(&parquet.Zstd), parquet.PageBufferSize(256))
	f := openParquet(t, rawA)

	var wg sync.WaitGroup
	wg.Go(func() {
		if err := stressDictPoolReuseErr(rawB); err != nil {
			t.Errorf("stressDictPoolReuse: %v", err)
		}
	})

	for colIdx, cc := range f.RowGroups()[0].ColumnChunks() {
		pages := parquet.AsyncPages(cc.Pages())
		var heldPages []parquet.Page
		for {
			p, err := pages.ReadPage()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("col %d ReadPage: %v", colIdx, err)
			}
			heldPages = append(heldPages, p)
		}
		wg.Go(func() {
			if err := pages.Close(); err != nil {
				t.Errorf("col %d Close: %v", colIdx, err)
			}
		})
		for _, p := range heldPages {
			s := p.Slice(0, p.NumRows())
			wg.Go(func() {
				defer parquet.Release(p)
				out := make([]parquet.Value, 1)
				p.Dictionary().Lookup([]int32{0}, out)
				if err := checkColValue(colIdx, out[0], rowsA[0]); err != nil {
					t.Errorf("col %d Dictionary.Lookup: %v", colIdx, err)
				}
			})
			wg.Go(func() {
				defer parquet.Release(s)
				vals, err := readAllValuesErr(s.Values())
				if err != nil {
					t.Errorf("col %d Values: %v", colIdx, err)
					return
				}
				if len(vals) > 0 && colIdx == 0 && !strings.HasPrefix(vals[0].String(), "alpha-") {
					t.Errorf("unexpected string %q", vals[0].String())
				}
				_, _, _ = s.Bounds()
				_ = s.Type()
			})
		}
	}
	wg.Wait()
}
