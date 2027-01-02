package parquet_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/parquet-go/parquet-go"
)

type seekRow struct{ A, B int64 }
type seekConvRow struct{ B, A int64 }

func seqSeekRows(start, count int) []seekRow {
	rows := make([]seekRow, count)
	for i := range rows {
		id := int64(start + i)
		rows[i] = seekRow{id, id * 10}
	}
	return rows
}
func writeSeekBuf(t *testing.T, rows []seekRow, opts ...parquet.RowGroupOption) *parquet.GenericBuffer[seekRow] {
	t.Helper()
	buf := parquet.NewGenericBuffer[seekRow](opts...)
	if _, err := buf.Write(rows); err != nil {
		t.Fatal(err)
	}
	return buf
}
func writeMultiPageRG(t *testing.T, rows []seekRow) parquet.RowGroup {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[seekRow](&buf, parquet.PageBufferSize(32))
	for i := range rows {
		if _, err := w.Write(rows[i : i+1]); err != nil {
			t.Fatal(err)
		}
	}
	mustErr(t, w.Close(), nil)
	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	mustErr(t, err, nil)
	rg := f.RowGroups()[0]
	if idx, err := rg.ColumnChunks()[0].OffsetIndex(); err != nil || idx.NumPages() < 2 {
		t.Fatalf("expected >= 2 pages, got err=%v pages=%d", err, idx.NumPages())
	}
	return rg
}
func mustErr(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got err=%v, want %v", err, want)
	}
}
func mustRead0(t *testing.T, n int, err, want error) {
	t.Helper()
	if n != 0 || !errors.Is(err, want) {
		t.Fatalf("got n=%d err=%v, want 0, %v", n, err, want)
	}
}
func assertSeeks(t *testing.T, got []int64, want ...int64) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("seeks: got %v, want %v", got, want)
	}
}
func faultColSeek(col int, row int64, err *error) func(int, int64) error {
	return func(c int, r int64) error {
		if *err != nil && c == col && (row < 0 || r == row) {
			return *err
		}
		return nil
	}
}

var errBackwardSeek = errors.New("cannot seek backward")

type seekFaultRG struct {
	parquet.RowGroup
	forwardOnly bool
	onSeek      func(int, int64) error
	onClose     func(int) error
	onReadVals  func(int, []parquet.Value, func([]parquet.Value) (int, error)) (int, error)
}

func newFaultRG(t *testing.T, rows []seekRow, onSeek func(int, int64) error) *seekFaultRG {
	return &seekFaultRG{RowGroup: writeSeekBuf(t, rows), onSeek: onSeek}
}
func (g *seekFaultRG) Rows() parquet.Rows { return parquet.NewRowGroupRowReader(g) }
func (g *seekFaultRG) ColumnChunks() []parquet.ColumnChunk {
	orig := g.RowGroup.ColumnChunks()
	out := make([]parquet.ColumnChunk, len(orig))
	for i, c := range orig {
		out[i] = seekFaultChunk{c, g, i}
	}
	return out
}

type seekFaultChunk struct {
	parquet.ColumnChunk
	*seekFaultRG
	col int
}

func (c seekFaultChunk) Pages() parquet.Pages {
	return &seekFaultPages{c.ColumnChunk.Pages(), c.seekFaultRG, c.col, 0}
}

type seekFaultPages struct {
	parquet.Pages
	*seekFaultRG
	col int
	pos int64
}

func (p *seekFaultPages) SeekToRow(row int64) error {
	if p.onSeek != nil {
		if err := p.onSeek(p.col, row); err != nil {
			return err
		}
	}
	if p.forwardOnly && row < p.pos {
		return errBackwardSeek
	}
	if err := p.Pages.SeekToRow(row); err != nil {
		return err
	}
	p.pos = row
	return nil
}
func (p *seekFaultPages) ReadPage() (parquet.Page, error) {
	page, err := p.Pages.ReadPage()
	if err != nil {
		return nil, err
	}
	p.pos += page.NumRows()
	if p.onReadVals != nil {
		return seekFaultPage{page, p.seekFaultRG, p.col}, nil
	}
	return page, nil
}
func (p *seekFaultPages) Close() error {
	err := p.Pages.Close()
	if p.onClose != nil {
		err = errors.Join(err, p.onClose(p.col))
	}
	return err
}

type seekFaultPage struct {
	parquet.Page
	*seekFaultRG
	col int
}

func (p seekFaultPage) Values() parquet.ValueReader {
	vr := p.Page.Values()
	return parquet.ValueReaderFunc(func(v []parquet.Value) (int, error) { return p.onReadVals(p.col, v, vr.ReadValues) })
}

type hookRows struct {
	parquet.Rows
	seeks   []int64
	seekErr error
	readErr error
	onSeek  func(int64) error
	onRead  func(parquet.Rows, []parquet.Row) (int, error)
}

func (r *hookRows) SeekToRow(idx int64) error {
	r.seeks = append(r.seeks, idx)
	if r.onSeek != nil {
		return r.onSeek(idx)
	}
	if err := r.Rows.SeekToRow(idx); err != nil {
		return err
	}
	return r.seekErr
}
func (r *hookRows) ReadRows(rows []parquet.Row) (int, error) {
	if r.onRead != nil {
		return r.onRead(r.Rows, rows)
	}
	if r.readErr != nil {
		return 0, r.readErr
	}
	return r.Rows.ReadRows(rows)
}

type resettableHookRows struct{ *hookRows }

func (r resettableHookRows) Reset() { r.Rows.(interface{ Reset() }).Reset() }
func hookRG(rg parquet.RowGroup, h *hookRows, resettable bool) parquet.RowGroup {
	return rowsFuncGroup{rg, func(r parquet.Rows) parquet.Rows {
		h.Rows = r
		if resettable {
			return resettableHookRows{h}
		}
		return h
	}}
}

type seekHarness struct {
	read  func([]seekRow) (int, error)
	seek  func(int64) error
	reset func()
	close func() error
}

func (h seekHarness) readN(t *testing.T, n int) []seekRow {
	t.Helper()
	buf := make([]seekRow, n)
	if got, err := h.read(buf); err != nil || got != n {
		t.Fatalf("read(%d): n=%d err=%v", n, got, err)
	}
	return buf
}
func (h seekHarness) readErr(t *testing.T, n int, want error) {
	t.Helper()
	got, err := h.read(make([]seekRow, n))
	mustRead0(t, got, err, want)
}
func (h seekHarness) readAll(t *testing.T) []seekRow {
	t.Helper()
	out, buf := []seekRow{}, make([]seekRow, 7)
	for {
		n, err := h.read(buf)
		out = append(out, buf[:n]...)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil || n == 0 {
			t.Fatalf("read: n=%d err=%v", n, err)
		}
	}
}
func openSeek(mode string, rg parquet.RowGroup) seekHarness {
	raw := func(rr parquet.RowReader) func([]seekRow) (int, error) {
		return func(dst []seekRow) (int, error) {
			tmp := make([]parquet.Row, len(dst))
			n, err := rr.ReadRows(tmp)
			for i, row := range tmp[:n] {
				dst[i] = seekRow{row[0].Int64(), row[1].Int64()}
			}
			return n, err
		}
	}
	switch mode {
	case "direct":
		r := parquet.NewGenericRowGroupReader[seekRow](rg)
		return seekHarness{r.Read, r.SeekToRow, r.Reset, r.Close}
	case "converted":
		r := parquet.NewGenericRowGroupReader[seekConvRow](rg)
		return seekHarness{func(dst []seekRow) (int, error) {
			tmp := make([]seekConvRow, len(dst))
			n, err := r.Read(tmp)
			for i, v := range tmp[:n] {
				dst[i] = seekRow{v.A, v.B}
			}
			return n, err
		}, r.SeekToRow, r.Reset, r.Close}
	case "raw":
		r := rg.Rows()
		return seekHarness{raw(r), r.SeekToRow, func() { r.(interface{ Reset() }).Reset() }, r.Close}
	case "raw-reader":
		r := parquet.NewRowGroupReader(rg)
		return seekHarness{raw(r), r.SeekToRow, r.Reset, r.Close}
	default:
		r := parquet.NewRowGroupReader(rg)
		return seekHarness{func(dst []seekRow) (int, error) {
			for i := range dst {
				if err := r.Read(&dst[i]); err != nil {
					return i, err
				}
			}
			return len(dst), nil
		}, r.SeekToRow, r.Reset, r.Close}
	}
}

func TestRowGroupPartialSeekRealigns(t *testing.T) {
	want, errInjected := seqSeekRows(0, 30), errors.New("col 1 seek failed")
	for _, mode := range []string{"direct", "converted", "raw"} {
		t.Run(mode, func(t *testing.T) {
			var seekErr error
			h := openSeek(mode, newFaultRG(t, want, faultColSeek(1, -1, &seekErr)))
			defer h.close()
			head := h.readN(t, 5)
			seekErr = errInjected
			mustErr(t, h.seek(20), errInjected)
			seekErr = nil
			assertRowsEqual(t, want, append(head, h.readAll(t)...))
		})
	}
}

func TestMultiRowGroupColumn0InnerSeekFailureRealigns(t *testing.T) {
	part0, part1 := seqSeekRows(0, 20), seqSeekRows(20, 20)
	want := slices.Concat(part0, part1)
	errInjected, errInjected2 := errors.New("multiPages col 0 fault"), errors.New("multiPages col 0 close 2")
	for _, tc := range []struct {
		name, mode, failKind         string
		forwardOnly0, reseek, async0 bool
		target                       int64
	}{
		{"subsequent-read", "direct", "chunk1-seek", true, false, false, 25},
		{"explicit-seek-to-prev-row", "direct", "chunk1-seek", true, true, false, 25},
		{"converted-subsequent-read", "converted", "chunk1-seek", true, false, false, 25},
		{"same-chunk-inner-seek-failure", "raw", "chunk0-seek", false, false, false, 12},
		{"old-close-failure/to-later-chunk", "raw", "chunk0-close", false, false, false, 25},
		{"old-close-failure/to-later-chunk-async", "raw", "chunk0-close", false, false, true, 25},
		{"old-close-failure/at-eof", "raw", "chunk0-close", false, false, false, int64(len(want))},
		{"old-close-failure/converted-reset", "converted", "chunk0-close-reset", false, false, false, 25},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failErr error
			var closeErr atomic.Pointer[error]
			rg0 := &seekFaultRG{RowGroup: writeMultiPageRG(t, part0), forwardOnly: tc.forwardOnly0}
			rg1 := newFaultRG(t, part1, nil)
			switch tc.failKind {
			case "chunk0-seek":
				rg0.onSeek = faultColSeek(0, tc.target, &failErr)
			case "chunk0-close", "chunk0-close-reset":
				rg0.onClose = func(col int) error {
					if p := closeErr.Load(); col == 0 && p != nil {
						return *p
					}
					return nil
				}
			default:
				rg1.onSeek = faultColSeek(0, -1, &failErr)
			}
			var rg0Arg parquet.RowGroup = rg0
			if tc.async0 {
				rg0Arg = parquet.AsyncRowGroup(rg0)
			}
			h := openSeek(tc.mode, parquet.MultiRowGroup(rg0Arg, rg1))
			defer h.close()
			head := h.readN(t, 5)
			if tc.failKind == "chunk0-close-reset" {
				closeErr.Store(&errInjected)
				mustErr(t, h.seek(tc.target), nil)
				closeErr.Store(nil)
				h.reset()
				assertRowsEqual(t, want, h.readAll(t))
				mustErr(t, h.close(), errInjected)
				return
			}
			if tc.failKind == "chunk0-close" {
				closeErr.Store(&errInjected)
				mustErr(t, h.seek(tc.target), nil)
				closeErr.Store(nil)
				assertRowsEqual(t, want[tc.target:], h.readAll(t))
				mustErr(t, h.seek(5), nil)
				assertRowsEqual(t, want, append(head, h.readAll(t)...))
				mustErr(t, h.seek(5), nil)
				closeErr.Store(&errInjected2)
				mustErr(t, h.seek(tc.target), nil)
				closeErr.Store(nil)
				err := h.close()
				mustErr(t, err, errInjected)
				mustErr(t, err, errInjected2)
				return
			}
			failErr = errInjected
			mustErr(t, h.seek(tc.target), errInjected)
			failErr = nil
			if tc.reseek {
				mustErr(t, h.seek(5), nil)
			}
			assertRowsEqual(t, want, append(head, h.readAll(t)...))
		})
	}
}

func TestRowGroupResetRealigns(t *testing.T) {
	want := seqSeekRows(0, 30)
	errInjected, errForward := errors.New("col 1 seek failed"), errors.New("forwarded seek(0) failed")
	for _, mode := range []string{"raw", "direct"} {
		t.Run("reset-row-index/"+mode, func(t *testing.T) {
			var seekErr error
			h := openSeek(mode, newFaultRG(t, want, faultColSeek(1, -1, &seekErr)))
			defer h.close()
			_ = h.readN(t, 10)
			h.reset()
			head := h.readN(t, 5)
			seekErr = errInjected
			mustErr(t, h.seek(20), errInjected)
			seekErr = nil
			assertRowsEqual(t, want, append(head, h.readAll(t)...))
		})
	}
	t.Run("reset-row-index/seek-to-stale-index", func(t *testing.T) {
		h := openSeek("direct", newFaultRG(t, want, nil))
		defer h.close()
		_ = h.readN(t, 10)
		h.reset()
		_ = h.readN(t, 5)
		mustErr(t, h.seek(15), nil)
		assertRowsEqual(t, want[15:], h.readAll(t))
	})
	for _, kind := range []string{"direct", "opaque-resettable", "raw"} {
		for _, explicitSeek := range []bool{false, true} {
			t.Run(fmt.Sprintf("transient-reset/%s/seek=%v", kind, explicitSeek), func(t *testing.T) {
				var seekErr error
				var rg parquet.RowGroup = newFaultRG(t, want, faultColSeek(1, 0, &seekErr))
				mode := kind
				if kind == "opaque-resettable" {
					rg, mode = hookRG(rg, &hookRows{}, true), "direct"
				}
				h := openSeek(mode, rg)
				defer h.close()
				_ = h.readN(t, 5)
				seekErr = errInjected
				h.reset()
				if explicitSeek {
					seekErr = errForward
					mustErr(t, h.seek(0), errForward)
				}
				seekErr = nil
				if explicitSeek {
					mustErr(t, h.seek(0), nil)
				}
				assertRowsEqual(t, want, h.readAll(t))
			})
		}
	}
}

func TestDeferredInitialSeekFailureRetries(t *testing.T) {
	want, errInjected := seqSeekRows(0, 30), errors.New("deferred initial seek failed")
	seekErr := errInjected
	h := openSeek("direct", newFaultRG(t, want, faultColSeek(1, 10, &seekErr)))
	defer h.close()
	mustErr(t, h.seek(10), nil)
	h.readErr(t, 5, errInjected)
	seekErr = nil
	assertRowsEqual(t, want[10:], h.readAll(t))
}

func TestAsyncRowGroupRecoverableReadErrorRealigns(t *testing.T) {
	want := seqSeekRows(0, 30)
	for _, faultCol := range []int{0, 1} {
		for _, mode := range []string{"seek-same-row", "read-after-error", "reset-and-read"} {
			t.Run(fmt.Sprintf("col%d/%s", faultCol, mode), func(t *testing.T) {
				var failFault atomic.Bool
				rg := newFaultRG(t, want, func(col int, row int64) error {
					if failFault.Load() && col == faultCol && row == 10 {
						return parquet.ErrSeekOutOfRange
					}
					return nil
				})
				h := openSeek("direct", parquet.AsyncRowGroup(rg))
				defer h.close()
				_ = h.readN(t, 5)
				failFault.Store(true)
				mustErr(t, h.seek(10), nil)
				h.readErr(t, 5, parquet.ErrSeekOutOfRange)
				failFault.Store(false)
				expected := want[10:]
				switch mode {
				case "seek-same-row":
					mustErr(t, h.seek(10), nil)
				case "reset-and-read":
					h.reset()
					expected = want
				}
				assertRowsEqual(t, expected, h.readAll(t))
			})
		}
	}
}

func TestOpaqueRowsSeekAndResetForwarding(t *testing.T) {
	want := seqSeekRows(0, 30)
	errInit, errPersist := errors.New("initial seek failed"), errors.New("persisting seek failed")
	t.Run("partial-seek", func(t *testing.T) {
		var seekErr error
		h := openSeek("direct", hookRG(newFaultRG(t, want, faultColSeek(1, -1, &seekErr)), &hookRows{}, false))
		defer h.close()
		head := h.readN(t, 5)
		seekErr = errInit
		mustErr(t, h.seek(20), errInit)
		seekErr = errPersist
		mustErr(t, h.seek(5), errPersist)
		seekErr = nil
		mustErr(t, h.seek(5), nil)
		assertRowsEqual(t, want, append(head, h.readAll(t)...))
	})
	for _, zeroErr := range []error{nil, io.EOF} {
		t.Run(fmt.Sprintf("zero-progress-keeps-dirty/%v", zeroErr), func(t *testing.T) {
			var seekErr error
			zeroOnce := false
			r := parquet.NewGenericRowGroupReader[seekRow](hookRG(newFaultRG(t, want, faultColSeek(1, -1, &seekErr)), &hookRows{
				onRead: func(in parquet.Rows, rows []parquet.Row) (int, error) {
					if zeroOnce {
						zeroOnce = false
						return 0, zeroErr
					}
					return in.ReadRows(rows)
				},
			}, true))
			defer r.Close()
			h := seekHarness{r.Read, r.SeekToRow, r.Reset, r.Close}
			_ = h.readN(t, 5)
			seekErr = errInit
			h.reset()
			zeroOnce = true
			n, err := r.ReadRows(make([]parquet.Row, 3))
			mustRead0(t, n, err, zeroErr)
			seekErr = errPersist
			mustErr(t, h.seek(0), errPersist)
			seekErr = nil
			mustErr(t, h.seek(0), nil)
			assertRowsEqual(t, want, h.readAll(t))
		})
	}
	t.Run("reader-read-reset-read", func(t *testing.T) {
		h := openSeek("reader", hookRG(writeSeekBuf(t, want), &hookRows{onSeek: func(int64) error { return errSeekFailed }}, true))
		defer h.close()
		assertRowsEqual(t, want[:5], h.readN(t, 5))
		mustErr(t, h.seek(1), nil)
		h.reset()
		assertRowsEqual(t, want, h.readAll(t))
	})
	t.Run("read-error-from-clean-marks-dirty", func(t *testing.T) {
		custom := &hookRows{}
		h := openSeek("direct", hookRG(writeSeekBuf(t, want), custom, false))
		defer h.close()
		head := h.readN(t, 5)
		custom.readErr = errInit
		h.readErr(t, 1, errInit)
		custom.readErr = nil
		mustErr(t, h.seek(5), nil)
		assertSeeks(t, custom.seeks, 5)
		assertRowsEqual(t, want, append(head, h.readAll(t)...))
	})
	t.Run("reader-read-explicit-seek-after-dirty", func(t *testing.T) {
		custom := &hookRows{}
		h := openSeek("reader", hookRG(writeSeekBuf(t, want), custom, false))
		defer h.close()
		head := h.readN(t, 5)
		mustErr(t, h.seek(20), nil)
		custom.seekErr = errInit
		h.readErr(t, 1, errInit)
		custom.seekErr = nil
		mustErr(t, h.seek(5), nil)
		custom.seekErr = errPersist
		h.readErr(t, 1, errPersist)
		assertSeeks(t, custom.seeks, 20, 5)
		custom.seekErr = nil
		mustErr(t, h.seek(5), nil)
		got := append(head, h.readAll(t)...)
		assertSeeks(t, custom.seeks, 20, 5, 5)
		assertRowsEqual(t, want, got)
	})
}

func TestForwardOnlyPagesTransientValueError(t *testing.T) {
	want, errTransient := seqSeekRows(0, 30), errors.New("transient value read error")
	for _, tc := range []struct {
		name                                  string
		forwardOnly, expectRealign0           bool
		batchSize, faultCol, partialN, failAt int
	}{
		{"col0-initial-no-backward-seek", true, false, 5, 0, 0, 1},
		{"col0-partial-values-no-backward-seek", true, false, 5, 0, 3, 1},
		{"col1-error-realigns", false, true, 5, 1, 0, 1},
		{"col0-mid-batch-error-realigns", false, true, 10, 0, 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seeks []int64
			calls := 0
			rg := newFaultRG(t, want, func(col int, row int64) error {
				if col == 0 {
					seeks = append(seeks, row)
				}
				return nil
			})
			rg.forwardOnly = tc.forwardOnly
			rg.onReadVals = func(col int, dst []parquet.Value, next func([]parquet.Value) (int, error)) (int, error) {
				if col == tc.faultCol {
					calls++
					if calls == tc.failAt {
						if tc.partialN > 0 && tc.failAt == 1 {
							n, _ := next(dst[:tc.partialN])
							return n, errTransient
						}
						return 0, errTransient
					}
					if calls < tc.failAt {
						return next(dst[:tc.partialN])
					}
				}
				return next(dst)
			}
			h := openSeek("raw", rg)
			defer h.close()
			h.readErr(t, tc.batchSize, errTransient)
			assertRowsEqual(t, want, h.readAll(t))
			if tc.expectRealign0 && (len(seeks) < 2 || seeks[1] != 0) {
				t.Fatalf("expected realignment SeekToRow(0), got seeks=%v", seeks)
			}
		})
	}
	t.Run("backward-seek-rejection-preserves-cursor", func(t *testing.T) {
		rg := newFaultRG(t, want, nil)
		rg.forwardOnly = true
		h := openSeek("raw", rg)
		defer h.close()
		head := h.readN(t, 5)
		mustErr(t, h.seek(2), errBackwardSeek)
		assertRowsEqual(t, want, append(head, h.readAll(t)...))
	})
}

func TestConcatenatingRowsPartialAdvanceRecovery(t *testing.T) {
	part0, part1 := seqSeekRows(0, 10), seqSeekRows(10, 20)
	want, errSeg := slices.Concat(part0, part1), errors.New("segment read failed")
	sortOpt := parquet.SortingRowGroupConfig(parquet.SortingColumns(parquet.Ascending("A")))
	mergeFaultLast := func(t *testing.T, fail *bool, parts ...[]seekRow) parquet.RowGroup {
		t.Helper()
		rgs := make([]parquet.RowGroup, len(parts))
		for i, p := range parts {
			rgs[i] = writeSeekBuf(t, p, sortOpt)
		}
		rgs[len(rgs)-1] = &seekFaultRG{RowGroup: rgs[len(rgs)-1], onReadVals: func(_ int, dst []parquet.Value, next func([]parquet.Value) (int, error)) (int, error) {
			if *fail {
				return 0, errSeg
			}
			return next(dst)
		}}
		merged, err := parquet.MergeRowGroups(rgs, sortOpt)
		mustErr(t, err, nil)
		return merged
	}
	for _, tc := range []struct {
		name, mode          string
		parts               [][]seekRow
		seekFail, seekAfter int64
		want                []seekRow
	}{
		{"read-rows-after-partial-advance", "raw-reader", [][]seekRow{part0, part1}, 15, -1, want},
		{"seek-zero-after-partial-advance", "direct", [][]seekRow{part0, part1}, 15, 0, want},
		{"segment-boundary-zero-advance", "direct", [][]seekRow{{{0, 0}, {1, 10}}, {{10, 100}, {12, 120}, {14, 140}}, {{11, 110}, {13, 130}, {15, 150}}}, 4, -1, []seekRow{{0, 0}, {1, 10}, {10, 100}, {11, 110}, {12, 120}, {13, 130}, {14, 140}, {15, 150}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fail := false
			h := openSeek(tc.mode, mergeFaultLast(t, &fail, tc.parts...))
			defer h.close()
			head := h.readN(t, 2)
			fail = true
			mustErr(t, h.seek(tc.seekFail), errSeg)
			fail = false
			if tc.seekAfter >= 0 {
				mustErr(t, h.seek(tc.seekAfter), nil)
				assertRowsEqual(t, tc.want, h.readAll(t))
				return
			}
			assertRowsEqual(t, tc.want, append(head, h.readAll(t)...))
		})
	}
	t.Run("reader-read", func(t *testing.T) {
		fail := false
		h := openSeek("reader", mergeFaultLast(t, &fail, part0, part1))
		defer h.close()
		head := h.readN(t, 2)
		mustErr(t, h.seek(15), nil)
		fail = true
		h.readErr(t, 1, errSeg)
		fail = false
		mustErr(t, h.seek(2), nil)
		assertRowsEqual(t, want, append(head, h.readAll(t)...))
	})
	t.Run("backward-seek-preserves-reader", func(t *testing.T) {
		fail, opens := false, 0
		h := openSeek("direct", rowsFuncGroup{mergeFaultLast(t, &fail, part0, part1), func(r parquet.Rows) parquet.Rows { opens++; return r }})
		defer h.close()
		head := h.readN(t, 2)
		if err := h.seek(1); err == nil {
			t.Fatal("SeekToRow(1): expected backward seek error")
		}
		assertRowsEqual(t, want, append(head, h.readAll(t)...))
		if opens != 1 {
			t.Fatalf("expected 1 open, got %d", opens)
		}
	})
}
