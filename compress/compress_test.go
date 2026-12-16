package compress_test

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"testing"

	kgzip "github.com/klauspost/compress/gzip"

	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/compress/brotli"
	"github.com/parquet-go/parquet-go/compress/gzip"
	"github.com/parquet-go/parquet-go/compress/lz4"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"github.com/parquet-go/parquet-go/compress/uncompressed"
	"github.com/parquet-go/parquet-go/compress/zstd"
)

var tests = [...]struct {
	scenario string
	codec    compress.Codec
}{
	{
		scenario: "uncompressed",
		codec:    new(uncompressed.Codec),
	},

	{
		scenario: "snappy",
		codec:    new(snappy.Codec),
	},

	{
		scenario: "gzip",
		codec:    new(gzip.Codec),
	},

	{
		scenario: "brotli",
		codec:    new(brotli.Codec),
	},

	{
		scenario: "zstd",
		codec:    new(zstd.Codec),
	},

	{
		scenario: "lz4-fastest",
		codec:    &lz4.Codec{Level: lz4.Fastest},
	},
	{
		scenario: "lz4-fast",
		codec:    &lz4.Codec{Level: lz4.Fast},
	},
	{
		scenario: "lz4-l1",
		codec:    &lz4.Codec{Level: lz4.Level1},
	},
	{
		scenario: "lz4-l5",
		codec:    &lz4.Codec{Level: lz4.Level5},
	},
	{
		scenario: "lz4-l9",
		codec:    &lz4.Codec{Level: lz4.Level9},
	},
}

var (
	testdata = bytes.Repeat([]byte("1234567890qwertyuiopasdfghjklzxcvbnm"), 10e3)
	//go:embed testdata/e.txt
	testdataE []byte
	//go:embed testdata/gettysburg.txt
	testdataGettysburg []byte
	//go:embed testdata/html.txt
	testdataHTML []byte
	//go:embed testdata/Mark.Twain-Tom.Sawyer.txt
	testdataTomSawyer []byte
	//go:embed testdata/pi.txt
	testdataPi []byte
	//go:embed testdata/pngdata.bin
	testdataPNGData []byte
)

func TestCompressionCodec(t *testing.T) {
	buffer := make([]byte, 0, len(testdata))
	output := make([]byte, 0, len(testdata))

	for _, test := range tests {
		t.Run(test.scenario, func(t *testing.T) {
			const N = 10
			// Run the test multiple times to exercise codecs that maintain
			// state across compression/decompression.
			for i := range N {
				var err error

				buffer, err = test.codec.Encode(buffer[:0], testdata)
				if err != nil {
					t.Fatal(err)
				}

				output, err = test.codec.Decode(output[:0], buffer)
				if err != nil {
					t.Fatal(err)
				}

				if !bytes.Equal(testdata, output) {
					t.Errorf("content mismatch after compressing and decompressing (attempt %d/%d)", i+1, N)
				}
			}
		})
	}
}

// Corrupt input must come back as an error. A successful decode leaves a
// reader in the pool, so the first call below takes Reset. The same input
// is decoded again so a reader put back after that failure is used again.
func TestDecodeInvalidInput(t *testing.T) {
	plain := []byte("hello parquet")
	type input struct {
		name string
		src  []byte
		want error
	}
	codecs := []struct {
		name   string
		codec  compress.Codec
		inputs []input
	}{
		{
			name:  "gzip",
			codec: new(gzip.Codec),
			inputs: []input{
				{name: "empty", src: nil, want: io.EOF},
				{name: "one-byte", src: []byte{0x1f}, want: io.ErrUnexpectedEOF},
				{name: "garbage-header", src: []byte("not-a-valid-header"), want: kgzip.ErrHeader},
			},
		},
		{
			name:  "brotli",
			codec: new(brotli.Codec),
			inputs: []input{
				{name: "empty", src: nil, want: io.ErrUnexpectedEOF},
				{name: "one-byte", src: []byte{0x1f}, want: io.ErrUnexpectedEOF},
				{name: "garbage-header", src: []byte("not-a-valid-header"), want: errors.New("brotli: PADDING_2")},
			},
		},
	}

	for _, codec := range codecs {
		t.Run(codec.name, func(t *testing.T) {
			valid, err := codec.codec.Encode(nil, plain)
			if err != nil {
				t.Fatal(err)
			}
			decodeValid := func() {
				t.Helper()
				out, err := codec.codec.Decode(nil, valid)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(out, plain) {
					t.Fatalf("got %q, want %q", out, plain)
				}
			}
			for _, test := range codec.inputs {
				t.Run(test.name, func(t *testing.T) {
					decodeValid()
					for attempt := range 2 {
						out, err := codec.codec.Decode(nil, test.src)
						if !errorMatches(err, test.want) {
							t.Fatalf("attempt %d: got %v, want %v", attempt+1, err, test.want)
						}
						if len(out) != 0 {
							t.Fatalf("attempt %d: decoded %d bytes", attempt+1, len(out))
						}
					}
					decodeValid()
				})
			}
		})
	}
}

func errorMatches(err, want error) bool {
	if err == nil {
		return false
	}
	// errors.Is covers sentinel errors. Brotli's decoder error is compared by text.
	return errors.Is(err, want) || err.Error() == want.Error()
}

// A reader that fails Reset is not reusable. Decode must drop it instead of
// putting it back in the pool for the next call.
type flakyReader struct{ dead bool }

func (f *flakyReader) Read([]byte) (int, error) { return 0, io.EOF }

func (f *flakyReader) Close() error { return nil }

func (f *flakyReader) Reset(r io.Reader) error {
	if f.dead {
		panic("broken reader returned to the pool")
	}
	if r == nil {
		return nil
	}
	var b [1]byte
	n, err := r.Read(b[:])
	if n == 1 && b[0] == 'x' {
		f.dead = true
		return errors.New("bad")
	}
	if err == io.EOF {
		return nil
	}
	return err
}

func TestDecompressorDropsFailedReader(t *testing.T) {
	newReader := func(r io.Reader) (compress.Reader, error) {
		var b [1]byte
		n, err := r.Read(b[:])
		if n == 1 && b[0] == 'x' {
			return nil, errors.New("bad")
		}
		if err != nil && err != io.EOF {
			return nil, err
		}
		return &flakyReader{}, nil
	}
	var d compress.Decompressor
	for attempt := range 2 {
		out, err := d.Decode(nil, []byte{'x'}, newReader)
		if err == nil || err.Error() != "bad" {
			t.Fatalf("attempt %d: got %v, want bad", attempt+1, err)
		}
		if len(out) != 0 {
			t.Fatalf("attempt %d: decoded %d bytes", attempt+1, len(out))
		}
	}
	if _, err := d.Decode(nil, []byte{'y'}, newReader); err != nil {
		t.Fatal(err)
	}
	for attempt := range 2 {
		_, err := d.Decode(nil, []byte{'x'}, newReader)
		if err == nil || err.Error() != "bad" {
			t.Fatalf("reset attempt %d: got %v, want bad", attempt+1, err)
		}
	}
	if _, err := d.Decode(nil, []byte{'y'}, newReader); err != nil {
		t.Fatal(err)
	}
}

func TestEncodeInvalidLevel(t *testing.T) {
	codec := &gzip.Codec{Level: 99}
	for attempt := range 2 {
		out, err := codec.Encode(nil, []byte("hello parquet"))
		if err == nil {
			t.Fatalf("attempt %d: expected error for invalid gzip level, got nil", attempt+1)
		}
		if len(out) != 0 {
			t.Fatalf("attempt %d: encoded %d bytes", attempt+1, len(out))
		}
	}
}

func TestCompressorDropsFailedWriter(t *testing.T) {
	fail := true
	newWriter := func(w io.Writer) (compress.Writer, error) {
		if fail {
			return nil, errors.New("bad writer")
		}
		return &simpleWriter{Writer: w}, nil
	}
	var c compress.Compressor
	for attempt := range 2 {
		out, err := c.Encode(nil, []byte("hello"), newWriter)
		if err == nil || err.Error() != "bad writer" {
			t.Fatalf("attempt %d: got %v, want bad writer", attempt+1, err)
		}
		if len(out) != 0 {
			t.Fatalf("attempt %d: encoded %d bytes", attempt+1, len(out))
		}
	}
	fail = false
	out, err := c.Encode(nil, []byte("hello"), newWriter)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out, []byte("hello")) {
		t.Fatalf("got %q, want %q", out, "hello")
	}
}

func BenchmarkEncode(b *testing.B) {
	buffer := make([]byte, 0, len(testdata))

	for testdataName, testdataBytes := range map[string][]byte{
		"e":          testdataE,
		"gettysburg": testdataGettysburg,
		"html":       testdataHTML,
		"tom-sawyer": testdataTomSawyer,
		"pi":         testdataPi,
		"png":        testdataPNGData,
	} {
		for _, test := range tests {
			testName := fmt.Sprintf("%s-%s", test.scenario, testdataName)

			buffer, _ = test.codec.Encode(buffer[:0], testdataBytes)
			b.Logf("%s | Compression ratio: %.2f%%", testName, float64(len(buffer))/float64(len(testdataBytes))*100)

			b.Run(testName, func(b *testing.B) {
				b.SetBytes(int64(len(testdataBytes)))
				benchmarkZeroAllocsPerRun(b, func() {
					buffer, _ = test.codec.Encode(buffer[:0], testdataBytes)
				})
			})
		}
	}
}

func BenchmarkDecode(b *testing.B) {
	buffer := make([]byte, 0, len(testdata))
	output := make([]byte, 0, len(testdata))

	for _, test := range tests {
		b.Run(test.scenario, func(b *testing.B) {
			buffer, _ = test.codec.Encode(buffer[:0], testdata)
			b.SetBytes(int64(len(testdata)))
			benchmarkZeroAllocsPerRun(b, func() {
				output, _ = test.codec.Encode(output[:0], buffer)
			})
		})
	}
}

type simpleReader struct{ io.Reader }

func (s *simpleReader) Close() error            { return nil }
func (s *simpleReader) Reset(r io.Reader) error { s.Reader = r; return nil }

type simpleWriter struct{ io.Writer }

func (s *simpleWriter) Close() error      { return nil }
func (s *simpleWriter) Reset(w io.Writer) { s.Writer = w }

func BenchmarkCompressor(b *testing.B) {
	compressor := compress.Compressor{}
	src := make([]byte, 1000)
	dst := make([]byte, 1000)

	benchmarkZeroAllocsPerRun(b, func() {
		dst, _ = compressor.Encode(dst, src, func(w io.Writer) (compress.Writer, error) {
			return &simpleWriter{Writer: w}, nil
		})
	})
}

func BenchmarkDecompressor(b *testing.B) {
	decompressor := compress.Decompressor{}
	src := make([]byte, 1000)
	dst := make([]byte, 1000)

	benchmarkZeroAllocsPerRun(b, func() {
		dst, _ = decompressor.Decode(dst, src, func(r io.Reader) (compress.Reader, error) {
			return &simpleReader{Reader: r}, nil
		})
	})
}

func benchmarkZeroAllocsPerRun(b *testing.B, f func()) {
	if allocs := testing.AllocsPerRun(max(b.N, 100), f); allocs != 0 {
		b.Errorf("too many memory allocations: %g > 0", allocs)
	}
}
