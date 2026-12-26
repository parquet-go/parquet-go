// Package compress provides the generic APIs implemented by parquet compression
// codecs.
//
// https://github.com/apache/parquet-format/blob/master/Compression.md
package compress

import (
	"bytes"
	"fmt"
	"io"

	"github.com/parquet-go/parquet-go/format"
	"github.com/parquet-go/parquet-go/internal/memory"
)

// The Codec interface represents parquet compression codecs implemented by the
// compress sub-packages.
//
// Codec instances must be safe to use concurrently from multiple goroutines.
type Codec interface {
	// Returns a human-readable name for the codec.
	String() string

	// Returns the code of the compression codec in the parquet format.
	CompressionCodec() format.CompressionCodec

	// Writes the compressed version of src to dst and returns it.
	//
	// The method automatically reallocates the output buffer if its capacity
	// was too small to hold the compressed data.
	Encode(dst, src []byte) ([]byte, error)

	// Writes the uncompressed version of src to dst and returns it.
	//
	// The method automatically reallocates the output buffer if its capacity
	// was too small to hold the uncompressed data.
	Decode(dst, src []byte) ([]byte, error)
}

type Reader interface {
	io.ReadCloser
	Reset(io.Reader) error
}

type Writer interface {
	io.WriteCloser
	Reset(io.Writer)
}

type Compressor struct {
	writers memory.Pool[writer]
}

type writer struct {
	output bytes.Buffer
	writer Writer
}

func (c *Compressor) Encode(dst, src []byte, newWriter func(io.Writer) (Writer, error)) ([]byte, error) {
	w := c.writers.Get(
		func() *writer { return new(writer) },
		func(*writer) {},
	)
	w.output = *bytes.NewBuffer(dst[:0])
	if w.writer == nil {
		var err error
		if w.writer, err = newWriter(&w.output); err != nil {
			return dst, err
		}
	} else {
		w.writer.Reset(&w.output)
	}

	defer func() {
		w.output = *bytes.NewBuffer(nil)
		w.writer.Reset(io.Discard)
		c.writers.Put(w)
	}()

	if _, err := w.writer.Write(src); err != nil {
		return w.output.Bytes(), err
	}
	if err := w.writer.Close(); err != nil {
		return w.output.Bytes(), err
	}
	return w.output.Bytes(), nil
}

type Decompressor struct {
	readers memory.Pool[reader]
}

type reader struct {
	input  bytes.Reader
	reader Reader
	probe  [1]byte
}

func (d *Decompressor) Decode(dst, src []byte, newReader func(io.Reader) (Reader, error)) ([]byte, error) {
	r, err := d.acquire(src, newReader)
	if err != nil {
		return dst, err
	}
	defer d.release(r)

	if cap(dst) == 0 {
		dst = make([]byte, 0, 2*len(src))
	} else {
		dst = dst[:0]
	}

	for {
		n, err := r.reader.Read(dst[len(dst):cap(dst)])
		dst = dst[:len(dst)+n]

		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return dst, err
		}

		if len(dst) == cap(dst) {
			tmp := make([]byte, len(dst), 2*len(dst))
			copy(tmp, dst)
			dst = tmp
		}
	}
}

// DecodeLimit decompresses src into dst and rejects output larger than
// maxDecodedSize. A negative maxDecodedSize leaves Decode's grow-on-demand
// behavior unchanged.
//
// The method is intentionally omitted from Codec so existing implementations
// keep compiling. Codecs in this module implement the same signature so page
// and bloom-filter readers can bound decompression without changing Decode.
func (d *Decompressor) DecodeLimit(dst, src []byte, maxDecodedSize int, newReader func(io.Reader) (Reader, error)) ([]byte, error) {
	if maxDecodedSize < 0 {
		return d.Decode(dst, src, newReader)
	}

	r, err := d.acquire(src, newReader)
	if err != nil {
		return dst, err
	}
	defer d.release(r)

	if cap(dst) == 0 {
		guess := 2 * len(src)
		if guess > maxDecodedSize || guess < 0 {
			guess = maxDecodedSize
		}
		dst = make([]byte, 0, guess)
	} else {
		dst = dst[:0]
		if cap(dst) > maxDecodedSize {
			dst = dst[:0:maxDecodedSize]
		}
	}

	for {
		if len(dst) == maxDecodedSize {
			n, err := r.reader.Read(r.probe[:])
			if n > 0 {
				return dst, fmt.Errorf("decompressed size exceeds limit of %d bytes", maxDecodedSize)
			}
			if err != nil {
				if err == io.EOF {
					err = nil
				}
				return dst, err
			}
			continue
		}

		if len(dst) == cap(dst) {
			next := 2 * len(dst)
			if next <= len(dst) || next > maxDecodedSize {
				next = maxDecodedSize
			}
			tmp := make([]byte, len(dst), next)
			copy(tmp, dst)
			dst = tmp
		}

		remain := maxDecodedSize - len(dst)
		space := dst[len(dst):cap(dst)]
		if len(space) > remain {
			space = space[:remain]
		}
		n, err := r.reader.Read(space)
		dst = dst[:len(dst)+n]

		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return dst, err
		}
	}
}

func (d *Decompressor) acquire(src []byte, newReader func(io.Reader) (Reader, error)) (*reader, error) {
	// Pool.Get cannot report an error, and creating or resetting the
	// underlying reader fails on truncated or corrupt input. Do that work
	// after Get so the error can be returned. A reader that failed is left
	// out of the pool: a failed constructor has no decoder to reuse, and a
	// failed Reset leaves the decoder unusable.
	r := d.readers.Get(
		func() *reader { return new(reader) },
		func(*reader) {},
	)
	r.input.Reset(src)
	var err error
	if r.reader == nil {
		r.reader, err = newReader(&r.input)
	} else {
		err = r.reader.Reset(&r.input)
	}
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (d *Decompressor) release(r *reader) {
	r.input.Reset(nil)
	if err := r.reader.Reset(nil); err == nil {
		d.readers.Put(r)
	}
}
