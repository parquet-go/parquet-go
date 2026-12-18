package parquet

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go/encoding"
)

type testPages struct {
	pageIndex int
	pages     []Page

	reads  atomic.Int64
	onRead chan int
	retErr atomic.Bool
}

func (p *testPages) ReadPage() (Page, error) {
	// if we have a return error, return it and reset it
	if p.retErr.Load() {
		p.retErr.Store(false)
		return nil, errors.New("test error")
	}

	if p.pageIndex >= len(p.pages) {
		return nil, io.EOF
	}
	idx := p.pageIndex
	page := p.pages[idx]
	p.pageIndex++
	p.reads.Add(1)
	if p.onRead != nil {
		select {
		case p.onRead <- idx:
		default:
		}
	}
	return page, nil
}

func (p *testPages) Close() error {
	p.pages = nil
	return nil
}

func (p *testPages) SeekToRow(rowIndex int64) error {
	if rowIndex < 0 || rowIndex >= int64(len(p.pages)) {
		return ErrSeekOutOfRange
	}
	p.pageIndex = int(rowIndex)
	return nil
}

// TestAsyncPagesRead tests an ordered read of async pages.
func TestAsyncPagesRead(t *testing.T) {
	tp := &testPages{
		pages: make([]Page, 10),
	}
	for i := range tp.pages {
		tp.pages[i] = newInt32Page(int32Type{}, 0, 1, encoding.Int32Values([]int32{int32(i)}))
	}

	// read all 10 pages in order and confirm expected values
	asyncPages := AsyncPages(tp)
	defer asyncPages.Close()
	for i := range tp.pages {
		expectInt(t, int32(i), asyncPages)
	}
}

// TestAsyncPagesSeekToRow tests seeking to a random row and confirming expected values.
func TestAsyncPagesSeekToRow(t *testing.T) {
	tp := &testPages{
		pages: make([]Page, 10),
	}
	for i := range tp.pages {
		tp.pages[i] = newInt32Page(int32Type{}, 0, 1, encoding.Int32Values([]int32{int32(i)}))
	}

	// seek to random row 10 timesand confirm expected values
	asyncPages := AsyncPages(tp)
	defer asyncPages.Close()
	for range 10 {
		rowIndex := rand.Intn(len(tp.pages))
		err := asyncPages.SeekToRow(int64(rowIndex))
		if err != nil {
			t.Fatalf("error seeking to row: %v", err)
		}

		expectInt(t, int32(rowIndex), asyncPages)
	}
}

// TestAsyncPagesSeekToRow recovers from ErrSeekOutOfRange
func TestAsyncPagesRecoversFromSeekOutOfRange(t *testing.T) {
	tp := &testPages{
		pages: make([]Page, 10),
	}
	for i := range tp.pages {
		tp.pages[i] = newInt32Page(int32Type{}, 0, 1, encoding.Int32Values([]int32{int32(i)}))
	}

	asyncPages := AsyncPages(tp)
	defer asyncPages.Close()

	// seek to a known row and confirm expected value
	expected := int32(3)
	err := asyncPages.SeekToRow(int64(expected))
	if err != nil {
		t.Fatalf("error seeking to row: %v", err)
	}
	expectInt(t, expected, asyncPages)

	// seek to an invalid row and confirm we get an error. read page should error repeatedly until we do
	// a valid seek
	err = asyncPages.SeekToRow(int64(15))
	if err != nil {
		t.Fatalf("error seeking to row: %v", err)
	}
	_, err = asyncPages.ReadPage()
	if err != ErrSeekOutOfRange {
		t.Fatalf("expected ErrSeekOutOfRange, got %v", err)
	}
	_, err = asyncPages.ReadPage()
	if err != ErrSeekOutOfRange {
		t.Fatalf("expected ErrSeekOutOfRange, got %v", err)
	}

	// do a valid seek and confirm all is well
	expected = int32(7)
	err = asyncPages.SeekToRow(int64(expected))
	if err != nil {
		t.Fatalf("error seeking to row: %v", err)
	}
	expectInt(t, expected, asyncPages)
}

// TestAsyncPagesAlwaysReturnsSameErrorAfterOne tests that AsyncPages always returns an error after the underlying
// pages object has returned an error.
func TestAsyncPagesAlwaysReturnsSameErrorAfterOne(t *testing.T) {
	tp := &testPages{
		pages: make([]Page, 10),
	}
	for i := range tp.pages {
		tp.pages[i] = newInt32Page(int32Type{}, 0, 1, encoding.Int32Values([]int32{int32(i)}))
	}

	asyncPages := AsyncPages(tp)
	defer asyncPages.Close()

	// read a few pages
	for i := range 3 {
		expectInt(t, int32(i), asyncPages)
	}

	// set an error
	tp.retErr.Store(true)

	// read until we get an error. AsyncPages has likely loaded at least one more page so the next read will
	// probably succeed and the one after will fail
	var err error
	for {
		_, err = asyncPages.ReadPage()
		if err != nil {
			break
		}
	}
	if err == io.EOF {
		t.Fatalf("expected fatal error, got EOF")
	}

	// read again and confirm we get the same error
	_, nextErr := asyncPages.ReadPage()
	if nextErr == nil || nextErr != err {
		t.Fatalf("expected error, got %v", nextErr)
	}
}

func expectInt(t *testing.T, expected int32, p Pages) {
	page, err := p.ReadPage()
	if err != nil && err != io.EOF {
		t.Fatalf("error reading page: %v", err)
	}

	values := make([]Value, 10)
	vr := page.Values()
	n, err := vr.ReadValues(values)
	if err != nil && err != io.EOF {
		t.Fatalf("error reading values: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 value, got %d", n)
	}

	if values[0].Int32() != int32(expected) {
		t.Fatalf("expected page to have value %d, got %d", expected, values[0].Int32())
	}
}

func BenchmarkByteArrayPageReadValues(b *testing.B) {
	for _, size := range []int{1, 4096} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			data := make([]byte, 0, 16*size)
			offsets := make([]uint32, size+1)
			for i := range size {
				data = append(data, bytes.Repeat([]byte{byte(i)}, (i%7+1)*4)...)
				offsets[i+1] = uint32(len(data))
			}
			page := newByteArrayPage(ByteArrayType, 3, int32(size), encoding.ByteArrayValues(data, offsets))
			reader := byteArrayPageValues{page: page}
			values := make([]Value, defaultValueBufferSize)
			b.ReportAllocs()
			for b.Loop() {
				reader.offset = 0
				for {
					_, err := reader.ReadValues(values)
					if err == io.EOF {
						break
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func TestByteArrayPageReadValuesAllocs(t *testing.T) {
	page := newByteArrayPage(ByteArrayType, 0, 6, encoding.ByteArrayValues([]byte("ABCDEF"), []uint32{0, 1, 1, 3, 4, 5, 6}))
	reader := byteArrayPageValues{page: page}
	values := make([]Value, 6)
	if allocs := testing.AllocsPerRun(100, func() {
		reader.offset = 0
		for {
			if _, err := reader.ReadValues(values); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
		}
	}); allocs != 0 {
		t.Fatalf("ReadValues allocated %g times per page, want 0", allocs)
	}
}

func makeInt32TestPages(n int, onRead chan int) *testPages {
	tp := &testPages{
		pages:  make([]Page, n),
		onRead: onRead,
	}
	for i := range tp.pages {
		tp.pages[i] = newInt32Page(int32Type{}, 0, 1, encoding.Int32Values([]int32{int32(i)}))
	}
	return tp
}

func waitReadIndex(t *testing.T, ch <-chan int, want int) {
	t.Helper()
	select {
	case got := <-ch:
		if got != want {
			t.Fatalf("expected underlying ReadPage index %d, got %d", want, got)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for underlying ReadPage index %d", want)
	}
}

func TestAsyncPagesIdempotent(t *testing.T) {
	tp := makeInt32TestPages(5, nil)
	p1 := AsyncPages(tp)
	defer p1.Close()

	p2 := AsyncPages(p1)
	if p1 != p2 {
		t.Fatalf("expected AsyncPages(AsyncPages(p)) to return the same instance")
	}

	for i := range 5 {
		expectInt(t, int32(i), p2)
	}
}

func TestAsyncPagesAdaptivePrefetch(t *testing.T) {
	onRead := make(chan int, 32)
	tp := makeInt32TestPages(20, onRead)

	ap := AsyncPages(tp)
	defer ap.Close()

	// Initial SeekToRow before first ReadPage preserves eager prefetching
	// (important for rowGroupRows.ReadRows which issues SeekToRow(0) first).
	if err := ap.SeekToRow(0); err != nil {
		t.Fatalf("SeekToRow(0): %v", err)
	}
	expectInt(t, 0, ap)
	waitReadIndex(t, onRead, 0)
	// Page 1 should be eagerly prefetched in the background.
	waitReadIndex(t, onRead, 1)

	// A subsequent SeekToRow switches to lazy mode (no speculative next-page read).
	if err := ap.SeekToRow(2); err != nil {
		t.Fatalf("SeekToRow(2): %v", err)
	}
	expectInt(t, 2, ap)
	waitReadIndex(t, onRead, 2)

	// Repeated seeks should each issue strictly one underlying ReadPage.
	before := tp.reads.Load()
	for i := 3; i < 10; i++ {
		if err := ap.SeekToRow(int64(i)); err != nil {
			t.Fatalf("SeekToRow(%d): %v", i, err)
		}
		expectInt(t, int32(i), ap)
		waitReadIndex(t, onRead, i)
	}
	if got := tp.reads.Load() - before; got != 7 {
		t.Fatalf("expected 7 underlying reads across 7 seeks in lazy mode, got %d", got)
	}

	// Resuming sequential ReadPage without SeekToRow restores eager prefetching.
	expectInt(t, 10, ap)
	waitReadIndex(t, onRead, 10)
	// Page 11 should now be prefetched automatically in the background.
	waitReadIndex(t, onRead, 11)
	expectInt(t, 11, ap)
}

func TestAsyncPagesLazyCloseAndConsecutiveSeeks(t *testing.T) {
	tp := makeInt32TestPages(10, nil)
	ap := AsyncPages(tp)

	// Enter lazy mode.
	if err := ap.SeekToRow(0); err != nil {
		t.Fatalf("SeekToRow(0): %v", err)
	}
	expectInt(t, 0, ap)
	if err := ap.SeekToRow(1); err != nil {
		t.Fatalf("SeekToRow(1): %v", err)
	}
	expectInt(t, 1, ap)

	// Consecutive seeks while parked in lazy mode should deliver the last seek.
	if err := ap.SeekToRow(2); err != nil {
		t.Fatalf("SeekToRow(2): %v", err)
	}
	if err := ap.SeekToRow(5); err != nil {
		t.Fatalf("SeekToRow(5): %v", err)
	}
	expectInt(t, 5, ap)

	// Closing while parked in lazy mode should return cleanly, and subsequent
	// ReadPage calls must return io.EOF without blocking.
	if err := ap.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := ap.ReadPage(); err != io.EOF {
		t.Fatalf("ReadPage after Close: got %v, want io.EOF", err)
	}
}
