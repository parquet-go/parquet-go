package zstd_test

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"sync"
	"testing"

	"github.com/parquet-go/parquet-go/compress/zstd"
)

func TestCodecConcurrency(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	src := bytes.Repeat([]byte("1234567890qwertyuiopasdfghjklzxcvbnm"), 1000)
	for _, level := range []zstd.Level{zstd.SpeedFastest, zstd.SpeedDefault} {
		t.Run(fmt.Sprint(level), func(t *testing.T) {
			var want []byte
			var encodeBytes, decodeBytes uint64
			for _, concurrency := range []uint{1, 0, 4, 8} {
				c := &zstd.Codec{Level: level, Concurrency: concurrency}
				var encoded, decoded []byte
				enc := allocated(func() {
					var err error
					encoded, err = c.Encode(nil, src)
					if err != nil {
						t.Fatal(err)
					}
				})
				dec := allocated(func() {
					var err error
					decoded, err = c.Decode(nil, nil)
					if err != nil {
						t.Fatal(err)
					}
				})
				if len(decoded) != 0 {
					t.Fatal("empty input produced decoded bytes")
				}
				var err error
				decoded, err = c.Decode(nil, encoded)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(decoded, src) {
					t.Fatal("decoded data differs from input")
				}
				if want == nil {
					want, encodeBytes, decodeBytes = encoded, enc, dec
				}
				if !bytes.Equal(encoded, want) {
					t.Errorf("concurrency %d: compressed bytes differ", concurrency)
				}
				// An exclusively borrowed codec needs one internal worker.
				// Allow for runtime and pool allocation noise, not extra workers.
				if enc > encodeBytes+encodeBytes/2 {
					t.Errorf("concurrency %d: Encode allocated %d bytes, concurrency 1 allocated %d", concurrency, enc, encodeBytes)
				}
				if dec > decodeBytes+decodeBytes/2 {
					t.Errorf("concurrency %d: Decode allocated %d bytes, concurrency 1 allocated %d", concurrency, dec, decodeBytes)
				}
			}
		})
	}
}

func TestCodecInvalidConcurrency(t *testing.T) {
	for name, call := range map[string]func(*zstd.Codec){
		"Encode": func(c *zstd.Codec) { _, _ = c.Encode(nil, nil) },
		"Decode": func(c *zstd.Codec) { _, _ = c.Decode(nil, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected invalid concurrency to panic")
				}
			}()
			call(&zstd.Codec{Concurrency: ^uint(0)/2 + 1})
		})
	}
}

func allocated(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestCodecParallel(t *testing.T) {
	c := &zstd.Codec{Concurrency: 8}
	var wg sync.WaitGroup
	for id := range 4 {
		wg.Go(func() {
			src := bytes.Repeat([]byte{byte(id)}, 32<<10)
			var encoded, decoded []byte
			for i := range 8 {
				src[0] = byte(i)
				var err error
				encoded, err = c.Encode(encoded, src)
				if err != nil {
					t.Error(err)
					return
				}
				decoded, err = c.Decode(decoded, encoded)
				if err != nil {
					t.Error(err)
					return
				}
				if !bytes.Equal(decoded, src) {
					t.Error("decoded data differs from input")
					return
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkCodecCold(b *testing.B) {
	src, err := os.ReadFile("../testdata/html.txt")
	if err != nil {
		b.Fatal(err)
	}
	for _, level := range []zstd.Level{zstd.SpeedFastest, zstd.SpeedDefault, zstd.SpeedBetterCompression, zstd.SpeedBestCompression} {
		for _, concurrency := range []uint{1, 8} {
			b.Run(fmt.Sprintf("Encode/%s/concurrency=%d", level, concurrency), func(b *testing.B) {
				b.SetBytes(int64(len(src)))
				b.ReportAllocs()
				for b.Loop() {
					c := &zstd.Codec{Level: level, Concurrency: concurrency}
					if _, err := c.Encode(nil, src); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
	encoded, err := new(zstd.Codec).Encode(nil, src)
	if err != nil {
		b.Fatal(err)
	}
	for _, concurrency := range []uint{1, 8} {
		b.Run(fmt.Sprintf("Decode/concurrency=%d", concurrency), func(b *testing.B) {
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for b.Loop() {
				c := &zstd.Codec{Concurrency: concurrency}
				if _, err := c.Decode(nil, encoded); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func makeRandomBytes(n int) []byte {
	out := make([]byte, n)
	_, _ = rand.NewChaCha8([32]byte{}).Read(out)
	return out
}

func makeHexBytes(n int) []byte {
	raw := makeRandomBytes(n / 2)
	out := make([]byte, len(raw)*2)
	hex.Encode(out, raw)
	return out
}

func TestCodecAllLitEntropyCompression(t *testing.T) {
	src := makeHexBytes(128 << 10)
	for _, level := range []zstd.Level{zstd.SpeedFastest, zstd.SpeedDefault} {
		t.Run(fmt.Sprint(level), func(t *testing.T) {
			c := &zstd.Codec{Level: level}
			encoded, err := c.Encode(nil, src)
			if err != nil {
				t.Fatal(err)
			}
			// 16-symbol lowercase hex compresses to ~4 bits/byte with Huffman coding.
			if maxSize := len(src) * 60 / 100; len(encoded) >= maxSize {
				t.Fatalf("expected all-literal entropy compression (< %d bytes), got %d bytes from %d", maxSize, len(encoded), len(src))
			}
			decoded, err := c.Decode(nil, encoded)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(decoded, src) {
				t.Fatal("decoded data differs from input")
			}
		})
	}
}

func BenchmarkCodecEncode(b *testing.B) {
	html, err := os.ReadFile("../testdata/html.txt")
	if err != nil {
		b.Fatal(err)
	}
	inputs := []struct {
		name string
		data []byte
	}{
		{name: "hex128k", data: makeHexBytes(128 << 10)},
		{name: "html", data: html},
		{name: "random128k", data: makeRandomBytes(128 << 10)},
	}
	levels := []zstd.Level{zstd.SpeedFastest, zstd.SpeedDefault}

	for _, in := range inputs {
		for _, level := range levels {
			b.Run(fmt.Sprintf("%s/%s", in.name, level), func(b *testing.B) {
				c := &zstd.Codec{Level: level}
				dst, err := c.Encode(nil, in.data)
				if err != nil {
					b.Fatal(err)
				}
				compressedLen := float64(len(dst))
				b.SetBytes(int64(len(in.data)))
				b.ReportAllocs()
				for b.Loop() {
					dst, err = c.Encode(dst[:0], in.data)
					if err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(compressedLen, "compressed-bytes/op")
			})
		}
	}
}
