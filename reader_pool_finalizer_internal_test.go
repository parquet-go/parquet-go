//go:build !debug

package parquet

import (
	"bytes"
	"runtime"
	"sync"
	"testing"
	"time"
)

type closeNotifyPages struct {
	Pages
	once   sync.Once
	closed chan struct{}
}

func (p *closeNotifyPages) Close() error {
	err := p.Pages.Close()
	p.once.Do(func() { close(p.closed) })
	return err
}

type closeNotifyColumnChunk struct {
	ColumnChunk
	closed chan struct{}
}

func (c closeNotifyColumnChunk) Pages() Pages {
	return &closeNotifyPages{Pages: c.ColumnChunk.Pages(), closed: c.closed}
}

func TestPooledRowGroupRowsFinalizerCollectible(t *testing.T) {
	type row struct {
		S string `parquet:"s,plain"`
	}

	var buf bytes.Buffer
	if err := Write(&buf, []row{{S: "alpha"}, {S: "beta"}}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	closed := make(chan struct{})
	base := f.RowGroups()[0]
	srcCols := base.ColumnChunks()
	cols := make([]ColumnChunk, len(srcCols))
	copy(cols, srcCols)
	cols[0] = closeNotifyColumnChunk{ColumnChunk: srcCols[0], closed: closed}
	rg := &rowGroup{
		schema:  base.Schema(),
		numRows: base.NumRows(),
		columns: cols,
	}

	func() {
		r := NewGenericRowGroupReader[row](rg)
		dst := make([]row, 1)
		if n, err := r.Read(dst); err != nil || n != 1 || dst[0].S != "alpha" {
			t.Fatalf("Read: n=%d err=%v got=%q", n, err, dst[0].S)
		}
		if r.base.file.deferred == nil {
			t.Fatal("expected pooled mode to be active")
		}
	}()

	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for {
		runtime.GC()
		select {
		case <-closed:
			return
		case <-deadline.C:
			t.Fatal("pooled rowGroupRows finalizer did not run; deferred pointer likely forms a reference cycle")
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
}
