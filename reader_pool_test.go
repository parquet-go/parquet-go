package parquet_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
)

type pooledNestedItem struct {
	Label string `parquet:"label"`
	Tag   []byte `parquet:"tag"`
}

type pooledMultiEncodingRow struct {
	PlainStr   string             `parquet:"plain_str,plain"`
	DictStr    string             `parquet:"dict_str,dict"`
	DeltaLen   string             `parquet:"delta_len,delta"`
	RawBytes   []byte             `parquet:"raw_bytes,plain"`
	DictBytes  []byte             `parquet:"dict_bytes,dict"`
	Fixed16    [16]byte           `parquet:"fixed16,plain"`
	DictFixed  [16]byte           `parquet:"dict_fixed,dict"`
	UUID       uuid.UUID          `parquet:"uuid,dict"`
	OptStr     *string            `parquet:"opt_str,optional,plain"`
	OptBytes   *[]byte            `parquet:"opt_bytes,optional,dict"`
	RepStrs    []string           `parquet:"rep_strs,plain"`
	NestedList []pooledNestedItem `parquet:"nested_list"`
}

func makePooledMultiEncodingRows(n int, prefix string) []pooledMultiEncodingRow {
	rows := make([]pooledMultiEncodingRow, n)
	for i := range n {
		k := i % 16
		var f16, df16 [16]byte
		copy(f16[:], fmt.Sprintf("%s-f%06d", prefix, i))
		copy(df16[:], fmt.Sprintf("%s-d%06d", prefix, k))
		var id uuid.UUID
		copy(id[:], df16[:])
		binary.BigEndian.PutUint32(id[12:], uint32(k))

		r := pooledMultiEncodingRow{
			PlainStr:  fmt.Sprintf("%s-plain-%05d-%s", prefix, i, strings.Repeat("p", 32)),
			DictStr:   fmt.Sprintf("%s-dict-%02d-%s", prefix, k, strings.Repeat("d", 32)),
			DeltaLen:  fmt.Sprintf("%s-dlen-%05d", prefix, i),
			RawBytes:  []byte(fmt.Sprintf("%s-raw-%05d-%s", prefix, i, strings.Repeat("r", 24))),
			DictBytes: []byte(fmt.Sprintf("%s-db-%02d-%s", prefix, k, strings.Repeat("b", 24))),
			Fixed16:   f16,
			DictFixed: df16,
			UUID:      id,
			RepStrs:   []string{fmt.Sprintf("%s-r0-%d", prefix, i), fmt.Sprintf("%s-r1-%d", prefix, i)},
			NestedList: []pooledNestedItem{
				{Label: fmt.Sprintf("%s-n0-%d", prefix, i), Tag: []byte(fmt.Sprintf("t0-%d", i))},
				{Label: fmt.Sprintf("%s-n1-%d", prefix, i), Tag: []byte(fmt.Sprintf("t1-%d", i))},
			},
		}
		if i%3 != 0 {
			s := fmt.Sprintf("%s-opt-%05d", prefix, i)
			r.OptStr = &s
			b := []byte(fmt.Sprintf("%s-ob-%02d", prefix, k))
			r.OptBytes = &b
		}
		rows[i] = r
	}
	return rows
}

func readAllGeneric[T any](r *parquet.GenericReader[T], batchSize int) ([]T, error) {
	defer r.Close()
	var out []T
	buf := make([]T, batchSize)
	for {
		n, err := r.Read(buf)
		out = append(out, buf[:n]...)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func churnPool[T any](t *testing.T, data []byte) {
	t.Helper()
	for range 4 {
		r := parquet.NewGenericReader[T](bytes.NewReader(data))
		if _, err := readAllGeneric(r, 64); err != nil {
			t.Fatalf("churnPool: %v", err)
		}
	}
}

func TestGenericReaderPooledLifecycle(t *testing.T) {
	if !withTracebufLeakCheck(t, "") {
		return
	}

	const numRows = 600
	rowsA := makePooledMultiEncodingRows(numRows, "alpha")
	rowsB := makePooledMultiEncodingRows(numRows, "omega")
	rawA := writeParquet(t, rowsA, parquet.PageBufferSize(512))
	rawB := writeParquet(t, rowsB, parquet.PageBufferSize(512))

	openAndRead := func(data []byte, useRowGroup bool) ([]pooledMultiEncodingRow, error) {
		f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return nil, err
		}
		if useRowGroup {
			return readAllGeneric(parquet.NewGenericRowGroupReader[pooledMultiEncodingRow](f.RowGroups()[0]), 37)
		}
		return readAllGeneric(parquet.NewGenericReader[pooledMultiEncodingRow](f), 37)
	}

	for _, tc := range []struct {
		name        string
		useRowGroup bool
	}{
		{"GenericReader", false},
		{"GenericRowGroupReader", true},
	} {
		t.Run("MultiPage/"+tc.name, func(t *testing.T) {
			gotA, err := openAndRead(rawA, tc.useRowGroup)
			if err != nil {
				t.Fatalf("read A: %v", err)
			}
			gotB, err := openAndRead(rawB, tc.useRowGroup)
			if err != nil {
				t.Fatalf("read B: %v", err)
			}
			if !reflect.DeepEqual(gotA, rowsA) {
				t.Fatalf("rowsA mismatch")
			}
			if !reflect.DeepEqual(gotB, rowsB) {
				t.Fatalf("rowsB mismatch")
			}
		})
	}

	t.Run("UntypedAndClassicReader", func(t *testing.T) {
		type simpleRow struct {
			S string `parquet:"s,plain"`
			D string `parquet:"d,dict"`
			B []byte `parquet:"b,plain"`
		}
		wantA := make([]simpleRow, 256)
		wantB := make([]simpleRow, 256)
		for i := range wantA {
			wantA[i] = simpleRow{
				S: fmt.Sprintf("a-plain-%04d-%s", i, strings.Repeat("a", 24)),
				D: fmt.Sprintf("a-dict-%02d-%s", i%8, strings.Repeat("x", 24)),
				B: []byte(fmt.Sprintf("a-bytes-%04d", i)),
			}
			wantB[i] = simpleRow{
				S: fmt.Sprintf("b-plain-%04d-%s", i, strings.Repeat("b", 24)),
				D: fmt.Sprintf("b-dict-%02d-%s", i%8, strings.Repeat("y", 24)),
				B: []byte(fmt.Sprintf("b-bytes-%04d", i)),
			}
		}
		dataA := writeParquet(t, wantA, parquet.PageBufferSize(256))
		dataB := writeParquet(t, wantB, parquet.PageBufferSize(256))

		gotAny, err := readAllGeneric(parquet.NewGenericReader[any](bytes.NewReader(dataA)), 37)
		if err != nil {
			t.Fatalf("GenericReader[any]: %v", err)
		}
		fA := openParquet(t, dataA)
		gotMap, err := readAllGeneric(parquet.NewGenericReader[map[string]any](fA, fA.Schema()), 37)
		if err != nil {
			t.Fatalf("GenericReader[map[string]any]: %v", err)
		}

		rClassic := parquet.NewReader(bytes.NewReader(dataA))
		var gotClassic []simpleRow
		for {
			var row simpleRow
			err := rClassic.Read(&row)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("Reader.Read: %v", err)
			}
			gotClassic = append(gotClassic, row)
		}
		if err := rClassic.Close(); err != nil {
			t.Fatalf("rClassic.Close: %v", err)
		}

		churnPool[simpleRow](t, dataB)

		for i, w := range wantA {
			if m := gotAny[i].(map[string]any); m["s"] != w.S || m["d"] != w.D || m["b"] != string(w.B) {
				t.Fatalf("any[%d] = %#v, want %#v", i, m, w)
			}
			if m := gotMap[i]; m["s"] != w.S || m["d"] != w.D || m["b"] != string(w.B) {
				t.Fatalf("map[%d] = %#v, want %#v", i, m, w)
			}
			if !reflect.DeepEqual(gotClassic[i], w) {
				t.Fatalf("classic[%d] = %#v, want %#v", i, gotClassic[i], w)
			}
		}
	})

	t.Run("ConcurrentPoolSharing", func(t *testing.T) {
		const workers = 6
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				data, want := rawA, rowsA
				if id%2 == 1 {
					data, want = rawB, rowsB
				}
				for range 4 {
					got, err := openAndRead(data, id%3 == 0)
					if err != nil {
						errCh <- err
						return
					}
					if !reflect.DeepEqual(got, want) {
						errCh <- fmt.Errorf("worker %d corrupted", id)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	})

	t.Run("InterleavedReadAndReadRows", func(t *testing.T) {
		type row struct {
			Plain string `parquet:"plain,plain"`
			Dict  string `parquet:"dict,dict"`
			Bin   []byte `parquet:"bin,plain"`
		}
		makeRows := func(n int, prefix string) []row {
			out := make([]row, n)
			for i := range n {
				out[i] = row{
					Plain: fmt.Sprintf("%s-p-%04d-%s", prefix, i, strings.Repeat("p", 32)),
					Dict:  fmt.Sprintf("%s-d-%02d-%s", prefix, i%16, strings.Repeat("d", 32)),
					Bin:   []byte(fmt.Sprintf("%s-b-%04d-%s", prefix, i, strings.Repeat("b", 24))),
				}
			}
			return out
		}
		wantA := makeRows(400, "alpha")
		wantB := makeRows(400, "zzzzz")
		dataA := writeParquet(t, wantA, parquet.PageBufferSize(256))
		dataB := writeParquet(t, wantB, parquet.PageBufferSize(256))

		r := parquet.NewGenericReader[row](bytes.NewReader(dataA))

		typed1 := make([]row, 10)
		if n, err := r.Read(typed1); err != nil || n != 10 {
			t.Fatalf("Read 1: n=%d err=%v", n, err)
		}
		raw1 := make([]parquet.Row, 35)
		if n, err := r.ReadRows(raw1); err != nil || n != 35 {
			t.Fatalf("ReadRows 1: n=%d err=%v", n, err)
		}
		typed2 := make([]row, 80)
		if n, err := r.Read(typed2); err != nil || n != 80 {
			t.Fatalf("Read 2: n=%d err=%v", n, err)
		}

		// Iter with early break, then SeekToRow, ReadRows, Reset, Close.
		iterIdx := 125
		for v, err := range r.Iter() {
			if err != nil {
				t.Fatalf("Iter: %v", err)
			}
			if !reflect.DeepEqual(v, wantA[iterIdx]) {
				t.Fatalf("Iter[%d] = %#v, want %#v", iterIdx, v, wantA[iterIdx])
			}
			iterIdx++
			if iterIdx == 130 {
				break
			}
		}
		if err := r.SeekToRow(200); err != nil {
			t.Fatalf("SeekToRow: %v", err)
		}
		raw2 := make([]parquet.Row, 20)
		if n, err := r.ReadRows(raw2); err != nil || n != 20 {
			t.Fatalf("ReadRows 2: n=%d err=%v", n, err)
		}
		r.Reset()
		if n, err := r.Read(make([]row, 5)); err != nil || n != 5 {
			t.Fatalf("Read after Reset: n=%d err=%v", n, err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		churnPool[row](t, dataB)

		if !reflect.DeepEqual(typed1, wantA[:10]) || !reflect.DeepEqual(typed2, wantA[45:125]) {
			t.Fatalf("typed rows corrupted")
		}
		checkRaw := func(got []parquet.Row, want []row) {
			t.Helper()
			for i, raw := range got {
				if string(raw[0].ByteArray()) != want[i].Plain ||
					string(raw[1].ByteArray()) != want[i].Dict ||
					!bytes.Equal(raw[2].ByteArray(), want[i].Bin) {
					t.Fatalf("raw[%d] corrupted", i)
				}
			}
		}
		checkRaw(raw1, wantA[10:45])
		checkRaw(raw2, wantA[200:220])
	})

	t.Run("MultiRowGroupAndConverted", func(t *testing.T) {
		type fullRow struct {
			ID   int64  `parquet:"id"`
			Name string `parquet:"name,plain"`
			Tag  string `parquet:"tag,dict"`
			Blob []byte `parquet:"blob,plain"`
		}
		type projectedRow struct {
			Tag  string `parquet:"tag,dict"`
			Name string `parquet:"name,plain"`
		}
		want := make([]fullRow, 350)
		for i := range want {
			want[i] = fullRow{
				ID:   int64(i),
				Name: fmt.Sprintf("name-%04d-%s", i, strings.Repeat("n", 24)),
				Tag:  fmt.Sprintf("tag-%02d-%s", i%12, strings.Repeat("t", 24)),
				Blob: []byte(fmt.Sprintf("blob-%04d", i)),
			}
		}
		data := writeParquet(t, want, parquet.PageBufferSize(256), parquet.MaxRowsPerRowGroup(100))
		f := openParquet(t, data)
		if len(f.RowGroups()) < 3 {
			t.Fatalf("expected >= 3 row groups, got %d", len(f.RowGroups()))
		}
		got, err := readAllGeneric(parquet.NewGenericReader[projectedRow](f), 73)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("got %d rows, want %d", len(got), len(want))
		}
		for i, w := range want {
			if got[i].Name != w.Name || got[i].Tag != w.Tag {
				t.Fatalf("row %d = %#v, want Name=%q Tag=%q", i, got[i], w.Name, w.Tag)
			}
		}
	})

	collectTracebufLeaks(t)
}

type aliasingByteArrayType struct{ parquet.Type }

func (t aliasingByteArrayType) AssignValue(dst reflect.Value, src parquet.Value) error {
	dst.SetBytes(src.ByteArray())
	return nil
}

func TestGenericReaderCustomTypeDisablesPooling(t *testing.T) {
	type srcRow struct {
		Payload []byte `parquet:"payload,plain"`
	}
	makeSrc := func(n int, prefix string) []srcRow {
		out := make([]srcRow, n)
		for i := range n {
			out[i] = srcRow{Payload: []byte(fmt.Sprintf("%s-%05d-%s", prefix, i, strings.Repeat("x", 32)))}
		}
		return out
	}
	wantA := makeSrc(300, "alpha")
	rawA := writeParquet(t, wantA, parquet.PageBufferSize(256))
	rawB := writeParquet(t, makeSrc(300, "zzzzz"), parquet.PageBufferSize(256))

	customSchema := parquet.NewSchema("custom", parquet.Group{
		"payload": parquet.Leaf(aliasingByteArrayType{Type: parquet.ByteArrayType}),
	})
	got, err := readAllGeneric(parquet.NewGenericReader[srcRow](bytes.NewReader(rawA), customSchema), 64)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	churnPool[srcRow](t, rawB)
	if !reflect.DeepEqual(got, wantA) {
		t.Fatalf("aliased payload corrupted")
	}
}

type failSeekPages struct {
	parquet.Pages
	failOn    int64
	remaining *int
}

func (p *failSeekPages) SeekToRow(rowIndex int64) error {
	if rowIndex == p.failOn && (p.remaining == nil || *p.remaining > 0) {
		if p.remaining != nil {
			*p.remaining--
		}
		return errors.New("injected seek error")
	}
	return p.Pages.SeekToRow(rowIndex)
}

type failSeekColumnChunk struct {
	parquet.ColumnChunk
	failOn    int64
	remaining *int
}

func (c failSeekColumnChunk) Pages() parquet.Pages {
	return &failSeekPages{Pages: c.ColumnChunk.Pages(), failOn: c.failOn, remaining: c.remaining}
}

type failSeekRowGroup struct {
	parquet.RowGroup
	failCol   int
	failOn    int64
	remaining *int
	wrapRows  func(parquet.Rows) parquet.Rows
}

func (g failSeekRowGroup) ColumnChunks() []parquet.ColumnChunk {
	cols := append([]parquet.ColumnChunk(nil), g.RowGroup.ColumnChunks()...)
	cols[g.failCol] = failSeekColumnChunk{ColumnChunk: cols[g.failCol], failOn: g.failOn, remaining: g.remaining}
	return cols
}

func (g failSeekRowGroup) Rows() parquet.Rows {
	rr := parquet.NewRowGroupRowReader(g)
	if g.wrapRows != nil {
		return g.wrapRows(rr)
	}
	return rr
}

type forwardingRows struct{ parquet.Rows }

func TestGenericReaderPartialSeekFailureNoUAF(t *testing.T) {
	type twoCol struct {
		A string `parquet:"a,plain"`
		B string `parquet:"b,plain"`
	}
	makeRows := func(prefix string) []twoCol {
		out := make([]twoCol, 200)
		for i := range out {
			out[i] = twoCol{
				A: fmt.Sprintf("%s-a-%04d-%s", prefix, i, strings.Repeat("a", 32)),
				B: fmt.Sprintf("%s-b-%04d-%s", prefix, i, strings.Repeat("b", 32)),
			}
		}
		return out
	}
	wantA := makeRows("alpha")
	rawA := writeParquet(t, wantA, parquet.PageBufferSize(256), parquet.MaxRowsPerRowGroup(100))
	rawB := writeParquet(t, makeRows("zzzzz"), parquet.PageBufferSize(256), parquet.MaxRowsPerRowGroup(100))

	t.Run("DirectAndWrapped", func(t *testing.T) {
		for _, wrapped := range []bool{false, true} {
			name := "direct"
			if wrapped {
				name = "wrapped"
			}
			t.Run(name, func(t *testing.T) {
				f := openParquet(t, rawA)
				rg := failSeekRowGroup{
					RowGroup: parquet.MultiRowGroup(f.RowGroups()...),
					failCol:  1,
					failOn:   150,
				}
				if wrapped {
					rg.wrapRows = func(rr parquet.Rows) parquet.Rows { return forwardingRows{rr} }
				}
				r := parquet.NewGenericRowGroupReader[twoCol](rg)
				defer r.Close()

				buf := make([]twoCol, 10)
				if n, err := r.Read(buf); err != nil || n != 10 {
					t.Fatalf("initial Read: n=%d err=%v", n, err)
				}
				if err := r.SeekToRow(150); err == nil {
					t.Fatalf("expected injected SeekToRow error")
				}
				churnPool[twoCol](t, rawB)

				// Resuming Read directly (without re-seeking) must recover to row 10 cleanly.
				got, err := readAllGeneric(r, 37)
				if err != nil {
					t.Fatalf("resumed Read: %v", err)
				}
				if !reflect.DeepEqual(got, wantA[10:]) {
					t.Fatalf("resumed rows after partial seek failure did not match wantA[10:]")
				}
			})
		}
	})

	t.Run("DeferredInitialSeekRetry", func(t *testing.T) {
		f := openParquet(t, rawA)
		failOnce := 1
		rg := failSeekRowGroup{
			RowGroup:  parquet.MultiRowGroup(f.RowGroups()...),
			failCol:   1,
			failOn:    150,
			remaining: &failOnce,
		}
		r := parquet.NewGenericRowGroupReader[twoCol](rg)
		defer r.Close()

		// SeekToRow before the first Read is deferred until Read opens Rows().
		if err := r.SeekToRow(150); err != nil {
			t.Fatalf("deferred SeekToRow(150): %v", err)
		}
		if _, err := r.Read(make([]twoCol, 10)); err == nil {
			t.Fatalf("expected first Read to fail on injected deferred seek")
		}
		got, err := readAllGeneric(r, 37)
		if err != nil {
			t.Fatalf("retry Read: %v", err)
		}
		if !reflect.DeepEqual(got, wantA[150:]) {
			t.Fatalf("retry after deferred seek failure read %d rows (first=%#v), want wantA[150:] (%d rows)",
				len(got), got[0], len(wantA[150:]))
		}
	})
	t.Run("ResetThenPartialSeek", func(t *testing.T) {
		f := openParquet(t, rawA)
		rg := failSeekRowGroup{
			RowGroup: parquet.MultiRowGroup(f.RowGroups()...),
			failCol:  1,
			failOn:   150,
		}
		r := parquet.NewGenericRowGroupReader[twoCol](rg)
		defer r.Close()

		if n, err := r.Read(make([]twoCol, 10)); err != nil || n != 10 {
			t.Fatalf("first Read: n=%d err=%v", n, err)
		}
		r.Reset()
		if n, err := r.Read(make([]twoCol, 5)); err != nil || n != 5 {
			t.Fatalf("Read after Reset: n=%d err=%v", n, err)
		}
		if err := r.SeekToRow(150); err == nil {
			t.Fatalf("expected injected SeekToRow error")
		}
		churnPool[twoCol](t, rawB)

		got, err := readAllGeneric(r, 37)
		if err != nil {
			t.Fatalf("resumed Read after Reset+partial seek: %v", err)
		}
		if !reflect.DeepEqual(got, wantA[5:]) {
			t.Fatalf("got %d rows (first=%#v), want wantA[5:] (%d rows)", len(got), got[0], len(wantA[5:]))
		}
	})

	t.Run("Column0FailedSeekInMultiPages", func(t *testing.T) {
		for _, reseek := range []bool{false, true} {
			name := "resumeRead"
			if reseek {
				name = "reseekCurrent"
			}
			t.Run(name, func(t *testing.T) {
				f := openParquet(t, rawA)
				rgs := f.RowGroups()
				if len(rgs) < 2 {
					t.Fatalf("expected >= 2 row groups, got %d", len(rgs))
				}
				reseekFail := 0
				rg0 := failSeekRowGroup{
					RowGroup:  rgs[0],
					failCol:   0,
					failOn:    10,
					remaining: &reseekFail,
				}
				// Inject the seek failure on chunk 1 of column 0 so multiPages.SeekToRow
				// closes chunk 0 and opens chunk 1 before failing.
				rg1 := failSeekRowGroup{
					RowGroup: rgs[1],
					failCol:  0,
					failOn:   50,
				}
				rg := parquet.MultiRowGroup(rg0, rg1)
				r := parquet.NewGenericRowGroupReader[twoCol](rg)
				defer r.Close()

				if n, err := r.Read(make([]twoCol, 10)); err != nil || n != 10 {
					t.Fatalf("initial Read: n=%d err=%v", n, err)
				}
				if err := r.SeekToRow(150); err == nil {
					t.Fatalf("expected injected SeekToRow error")
				}
				churnPool[twoCol](t, rawB)

				if reseek {
					reseekFail = 1
					if err := r.SeekToRow(10); err == nil {
						t.Fatalf("expected explicit SeekToRow(10) to be forwarded and fail")
					}
					if err := r.SeekToRow(10); err != nil {
						t.Fatalf("retry SeekToRow(10) after failed col-0 seek: %v", err)
					}
				}
				got, err := readAllGeneric(r, 37)
				if err != nil {
					t.Fatalf("resumed Read: %v", err)
				}
				if !reflect.DeepEqual(got, wantA[10:]) {
					t.Fatalf("got %d rows (first=%#v), want wantA[10:] (%d rows)", len(got), got[0], len(wantA[10:]))
				}
			})
		}
	})

	t.Run("ResetTransientSeekFailure", func(t *testing.T) {
		for _, reseek := range []bool{false, true} {
			name := "readAfterReset"
			if reseek {
				name = "seek0AfterReset"
			}
			t.Run("GenericReader/"+name, func(t *testing.T) {
				f := openParquet(t, rawA)
				remaining := 0
				rg := failSeekRowGroup{
					RowGroup:  parquet.MultiRowGroup(f.RowGroups()...),
					failCol:   0,
					failOn:    0,
					remaining: &remaining,
				}
				r := parquet.NewGenericRowGroupReader[twoCol](rg)
				defer r.Close()

				if n, err := r.Read(make([]twoCol, 10)); err != nil || n != 10 {
					t.Fatalf("initial Read: n=%d err=%v", n, err)
				}
				if reseek {
					remaining = 2
				} else {
					remaining = 1
				}
				r.Reset()
				if reseek {
					if remaining != 1 {
						t.Fatalf("expected Reset to trigger injected SeekToRow(0) error, remaining=%d", remaining)
					}
					if err := r.SeekToRow(0); err == nil {
						t.Fatalf("expected explicit SeekToRow(0) to be forwarded and fail")
					}
					if err := r.SeekToRow(0); err != nil {
						t.Fatalf("retry SeekToRow(0) after failed Reset: %v", err)
					}
				} else if remaining != 0 {
					t.Fatalf("expected Reset to trigger injected SeekToRow(0) error")
				}
				got, err := readAllGeneric(r, 37)
				if err != nil {
					t.Fatalf("Read after failed Reset: %v", err)
				}
				if !reflect.DeepEqual(got, wantA) {
					t.Fatalf("got %d rows (first=%#v), want wantA (%d rows)", len(got), got[0], len(wantA))
				}
			})

			t.Run("RowGroupRows/"+name, func(t *testing.T) {
				f := openParquet(t, rawA)
				remaining := 0
				rg := failSeekRowGroup{
					RowGroup:  parquet.MultiRowGroup(f.RowGroups()...),
					failCol:   0,
					failOn:    0,
					remaining: &remaining,
				}
				rr := rg.Rows()
				defer rr.Close()

				if n, err := rr.ReadRows(make([]parquet.Row, 10)); err != nil || n != 10 {
					t.Fatalf("initial ReadRows: n=%d err=%v", n, err)
				}
				if reseek {
					remaining = 2
				} else {
					remaining = 1
				}
				rr.(interface{ Reset() }).Reset()
				if reseek {
					if remaining != 1 {
						t.Fatalf("expected Reset to trigger injected SeekToRow(0) error, remaining=%d", remaining)
					}
					if err := rr.SeekToRow(0); err == nil {
						t.Fatalf("expected explicit SeekToRow(0) to be forwarded and fail")
					}
					if err := rr.SeekToRow(0); err != nil {
						t.Fatalf("retry SeekToRow(0) after failed Reset: %v", err)
					}
				} else if remaining != 0 {
					t.Fatalf("expected Reset to trigger injected SeekToRow(0) error")
				}
				first := make([]parquet.Row, 1)
				if n, err := rr.ReadRows(first); err != nil || n != 1 {
					t.Fatalf("ReadRows after failed Reset: n=%d err=%v", n, err)
				}
				if gotA, gotB := string(first[0][0].ByteArray()), string(first[0][1].ByteArray()); gotA != wantA[0].A || gotB != wantA[0].B {
					t.Fatalf("got row 0 = (%q, %q), want (%q, %q)", gotA, gotB, wantA[0].A, wantA[0].B)
				}
			})
		}
	})
}

type retainingScalarInt32Type struct{ parquet.Type }

func (t retainingScalarInt32Type) ConvertValue(val parquet.Value, _ parquet.Type) (parquet.Value, error) {
	return parquet.Value{}, valueRetainingError{val: val}
}

func TestGenericReaderCustomScalarConvertValueDisablesPooling(t *testing.T) {
	type srcRow struct {
		V string `parquet:"v,plain"`
	}
	type dstRow struct {
		V int32 `parquet:"v"`
	}
	wantA := []srcRow{{V: "alpha-" + strings.Repeat("a", 64)}}
	rawA := writeParquet(t, wantA, parquet.PageBufferSize(256))
	rawB := writeParquet(t, []srcRow{{V: "zzzzz-" + strings.Repeat("z", 64)}}, parquet.PageBufferSize(256))

	for _, passSchema := range []bool{true, false} {
		name := "inferredSchema"
		if passSchema {
			name = "explicitSchema"
		}
		t.Run(name, func(t *testing.T) {
			f := openParquet(t, rawA)
			dstSchema := parquet.NewSchema("dst", parquet.Group{
				"v": parquet.Leaf(retainingScalarInt32Type{Type: parquet.Int32Type}),
			})
			conv, err := parquet.Convert(dstSchema, f.Schema())
			if err != nil {
				t.Fatalf("Convert: %v", err)
			}
			convRG := parquet.ConvertRowGroup(f.RowGroups()[0], conv)
			var r *parquet.GenericReader[dstRow]
			if passSchema {
				r = parquet.NewGenericRowGroupReader[dstRow](convRG, dstSchema)
			} else {
				r = parquet.NewGenericRowGroupReader[dstRow](convRG)
			}
			_, err = r.Read(make([]dstRow, 1))
			_ = r.Close()

			var retErr valueRetainingError
			if !errors.As(err, &retErr) {
				t.Fatalf("expected valueRetainingError, got %v", err)
			}
			churnPool[srcRow](t, rawB)
			if got := string(retErr.val.ByteArray()); got != wantA[0].V {
				t.Fatalf("retained scalar ConvertValue error corrupted: got %q, want %q", got, wantA[0].V)
			}
		})
	}
}

func TestGenericReaderShreddedVariantCustomTypeDisablesPooling(t *testing.T) {
	type variantRow struct {
		V any `parquet:"v,variant"`
	}
	srcShredded, err := parquet.ShreddedVariant(parquet.String())
	if err != nil {
		t.Fatalf("ShreddedVariant(String): %v", err)
	}
	srcSchema := parquet.NewSchema("src", parquet.Group{"v": srcShredded})

	wantStr := "alpha-" + strings.Repeat("a", 64)
	rawA := writeParquet(t, []variantRow{{V: wantStr}}, srcSchema, parquet.PageBufferSize(256))
	rawB := writeParquet(t, []variantRow{{V: "zzzzz-" + strings.Repeat("z", 64)}}, srcSchema, parquet.PageBufferSize(256))

	dstShredded, err := parquet.ShreddedVariant(parquet.Leaf(retainingScalarInt32Type{Type: parquet.Int32Type}))
	if err != nil {
		t.Fatalf("ShreddedVariant(custom): %v", err)
	}
	dstSchema := parquet.NewSchema("dst", parquet.Group{"v": dstShredded})

	f := openParquet(t, rawA)
	conv, err := parquet.Convert(dstSchema, f.Schema())
	if err != nil {
		t.Fatalf("Convert: %v", err)
	}
	convRG := parquet.ConvertRowGroup(f.RowGroups()[0], conv)
	r := parquet.NewGenericRowGroupReader[variantRow](convRG, dstSchema)
	_, err = r.Read(make([]variantRow, 1))
	_ = r.Close()

	var retErr valueRetainingError
	if !errors.As(err, &retErr) {
		t.Fatalf("expected valueRetainingError, got %v", err)
	}
	churnPool[variantRow](t, rawB)
	if got := string(retErr.val.ByteArray()); got != wantStr {
		t.Fatalf("retained shredded VARIANT ConvertValue error corrupted: got %q, want %q", got, wantStr)
	}
}

type valueRetainingError struct{ val parquet.Value }

func (e valueRetainingError) Error() string { return "retained value error" }

type retainingConversion struct{ schema *parquet.Schema }

func (c retainingConversion) Schema() *parquet.Schema { return c.schema }
func (c retainingConversion) Column(i int) int        { return i }
func (c retainingConversion) Convert(rows []parquet.Row) (int, error) {
	return 0, valueRetainingError{val: rows[0][0]}
}

// Regression test: external Conversion implementations must stay non-pooled so
// Values retained inside errors remain valid after Close and pool churn.
func TestGenericReaderCustomConversionDisablesPooling(t *testing.T) {
	type srcRow struct {
		S string `parquet:"s,plain"`
	}
	type dstRow struct {
		S     string `parquet:"s,plain"`
		Extra string `parquet:"extra,optional"`
	}
	wantA := []srcRow{{S: "alpha-" + strings.Repeat("a", 64)}}
	wantB := []srcRow{{S: "zzzzz-" + strings.Repeat("z", 64)}}
	rawA := writeParquet(t, wantA, parquet.PageBufferSize(256))
	rawB := writeParquet(t, wantB, parquet.PageBufferSize(256))

	f := openParquet(t, rawA)
	dstSchema := parquet.SchemaOf(new(dstRow))
	convRG := parquet.ConvertRowGroup(f.RowGroups()[0], retainingConversion{schema: dstSchema})
	r := parquet.NewGenericRowGroupReader[dstRow](convRG)
	_, err := r.Read(make([]dstRow, 1))
	_ = r.Close()

	var retErr valueRetainingError
	if !errors.As(err, &retErr) {
		t.Fatalf("expected valueRetainingError, got %v", err)
	}
	churnPool[srcRow](t, rawB)
	if got := string(retErr.val.ByteArray()); got != wantA[0].S {
		t.Fatalf("retained error value corrupted: got %q, want %q", got, wantA[0].S)
	}
}

type embeddedReaderRows struct {
	*parquet.Reader
	called *bool
}

func (r *embeddedReaderRows) ReadRows(rows []parquet.Row) (int, error) {
	*r.called = true
	return r.Reader.ReadRows(rows)
}

type embeddedReaderRowGroup struct {
	parquet.RowGroup
	called *bool
}

func (g embeddedReaderRowGroup) Rows() parquet.Rows {
	return &embeddedReaderRows{
		Reader: parquet.NewRowGroupReader(g.RowGroup),
		called: g.called,
	}
}

// Regression test: *parquet.Reader must not implement pooledRows, so an external
// wrapper embedding *parquet.Reader and overriding ReadRows is not bypassed.
func TestGenericReaderEmbeddedReaderOverrideNotBypassed(t *testing.T) {
	type row struct {
		S string `parquet:"s,plain"`
	}
	want := []row{{S: "hello"}, {S: "world"}}
	raw := writeParquet(t, want)
	f := openParquet(t, raw)

	called := false
	rg := embeddedReaderRowGroup{RowGroup: f.RowGroups()[0], called: &called}
	got, err := readAllGeneric(parquet.NewGenericRowGroupReader[row](rg), 8)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if !called {
		t.Fatalf("embedded *parquet.Reader ReadRows override was bypassed")
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func benchGenericReaderPooled[T any](b *testing.B, rows []T) {
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows, parquet.PageBufferSize(16*1024)); err != nil {
		b.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		b.Fatal(err)
	}
	rg := f.RowGroups()[0]

	b.Run("GenericReader", func(b *testing.B) {
		b.ReportAllocs()
		dst := make([]T, 256)
		for b.Loop() {
			r := parquet.NewGenericReader[T](f)
			for {
				_, err := r.Read(dst)
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			_ = r.Close()
		}
	})

	b.Run("GenericRowGroupReader", func(b *testing.B) {
		b.ReportAllocs()
		dst := make([]T, 256)
		for b.Loop() {
			r := parquet.NewGenericRowGroupReader[T](rg)
			for {
				_, err := r.Read(dst)
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			_ = r.Close()
		}
	})
}

func BenchmarkGenericReaderPooledByteArray(b *testing.B) {
	type plainRow struct {
		A string `parquet:"a,plain"`
		B string `parquet:"b,plain"`
		C []byte `parquet:"c,plain"`
	}
	type dictRow struct {
		A string `parquet:"a,dict"`
		B string `parquet:"b,dict"`
		C []byte `parquet:"c,dict"`
	}

	const numRows = 8192
	plainRows := make([]plainRow, numRows)
	dictRows := make([]dictRow, numRows)
	for i := range numRows {
		plainRows[i] = plainRow{
			A: fmt.Sprintf("value-alpha-%05d-%s", i, strings.Repeat("a", 40)),
			B: fmt.Sprintf("value-beta-%05d-%s", i, strings.Repeat("b", 40)),
			C: []byte(fmt.Sprintf("payload-%05d-%s", i, strings.Repeat("c", 32))),
		}
		k := i % 64
		dictRows[i] = dictRow{
			A: fmt.Sprintf("dict-alpha-%02d-%s", k, strings.Repeat("a", 40)),
			B: fmt.Sprintf("dict-beta-%02d-%s", k, strings.Repeat("b", 40)),
			C: []byte(fmt.Sprintf("dict-payload-%02d-%s", k, strings.Repeat("c", 32))),
		}
	}

	b.Run("Plain", func(b *testing.B) { benchGenericReaderPooled(b, plainRows) })
	b.Run("Dict", func(b *testing.B) { benchGenericReaderPooled(b, dictRows) })
}
