package parquet

import (
	"errors"
	"io"
	"iter"
)

// genericReaderIterBatch is the number of rows Iter pulls per Read call.
// Callers still receive one row at a time. 128 amortizes the fixed cost of
// Read without parking a long tail when the caller breaks out of the loop.
const genericReaderIterBatch = 128

// errIterRowsBuffered is returned by ReadRows while Iter has buffered rows
// that Read and Iter have not consumed yet.
var errIterRowsBuffered = errors.New("parquet: GenericReader.Iter has buffered rows; consume them with Read or Iter before ReadRows")

// iterHold contains either decoded Iter rows or a raw suffix after a decoding
// error. A decoded hold can precede one raw hold; raw rows borrow base.rowbuf
// and must be consumed before another source read or rowbuf resize.
type iterHold[T any] struct {
	tail []T
	raw  []Row
	err  error
	next *iterHold[T]
}

// Iter returns an iterator over the remaining rows.
//
// Each step yields one row. Rows are read in batches through Read and the
// batch buffer is reused across those reads. The yielded value does not alias
// that buffer or the reader's page buffers. It remains valid after later
// iterations and after a later Read.
//
// io.EOF ends the sequence and is not yielded. Any other error is yielded
// once, paired with the zero T, after every row that was read successfully.
// The sequence stops at that error.
//
// Breaking out of the loop does not close the reader and does not start a
// goroutine. Rows already pulled into the current batch and not yet yielded
// stay buffered on the reader. A later Read or Iter returns those rows before
// reading further. SeekToRow drops the buffer only after the seek succeeds.
// Reset and Close drop it unconditionally. ReadRows does not return buffered
// rows; it returns an error until they are consumed or discarded, so a raw
// read cannot skip ahead of the rows still owed to the typed reader.
//
// The reader must not be used concurrently with Iter, including from the
// loop body.
func (r *GenericReader[T]) Iter() iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		buf := make([]T, genericReaderIterBatch)
		for {
			n, err := r.Read(buf)
			for i := range n {
				if !yield(buf[i], nil) {
					r.holdIter(buf[i+1:n], err)
					clear(buf[:n])
					return
				}
			}
			clear(buf[:n])
			if err != nil {
				if errors.Is(err, io.EOF) {
					return
				}
				var zero T
				yield(zero, err)
				return
			}
			if n == 0 {
				var zero T
				yield(zero, io.ErrNoProgress)
				return
			}
		}
	}
}

// holdIter parks the unread decoded suffix and error before any raw suffix
// already retained by Read after a reconstruction error.
func (r *GenericReader[T]) holdIter(unread []T, err error) {
	if len(unread) == 0 && (err == nil || errors.Is(err, io.EOF)) {
		return
	}
	tail := make([]T, len(unread))
	copy(tail, unread)
	r.iterHold = &iterHold[T]{tail: tail, err: err, next: r.iterHold}
}

// readWithHold returns buffered rows before reading further.
// done reports that rows already contains the full result.
func (r *GenericReader[T]) readWithHold(rows []T) (int, error) {
	nTotal := 0
	for r.iterHold != nil {
		n, err, done := r.takeIterHold(rows[nTotal:])
		nTotal += n
		if done {
			return nTotal, err
		}
	}
	m, err := r.read(r, rows[nTotal:])
	return nTotal + m, err
}

// takeIterHold copies or reconstructs buffered rows into rows.
// done is false only when the buffer was fully consumed, it carried no
// error, and rows still has room for a further read.
func (r *GenericReader[T]) takeIterHold(rows []T) (n int, err error, done bool) {
	hold := r.iterHold
	if hold.raw != nil {
		n = min(len(rows), len(hold.raw))
		for i, row := range hold.raw[:n] {
			if err := r.base.Schema().Reconstruct(&rows[i], row); err != nil {
				hold.raw = hold.raw[i+1:]
				return i, err, true
			}
		}
		hold.raw = hold.raw[n:]
		if len(hold.raw) != 0 {
			return n, nil, true
		}
	} else {
		n = copy(rows, hold.tail)
		if n < len(hold.tail) {
			clear(hold.tail[:n])
			hold.tail = hold.tail[n:]
			return n, nil, true
		}
	}
	err = hold.err
	clear(hold.tail)
	r.iterHold = hold.next
	if err != nil || n == len(rows) {
		return n, err, true
	}
	return n, nil, false
}
