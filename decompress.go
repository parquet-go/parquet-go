package parquet

import (
	"fmt"

	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/compress/brotli"
	"github.com/parquet-go/parquet-go/compress/gzip"
	"github.com/parquet-go/parquet-go/compress/lz4"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"github.com/parquet-go/parquet-go/compress/uncompressed"
	"github.com/parquet-go/parquet-go/compress/zstd"
)

// decodeLimiter is implemented by this module's codecs. It is separate from
// compress.Codec so Decode keeps its grow-on-demand contract and third-party
// codecs remain usable.
type decodeLimiter interface {
	DecodeLimit(dst, src []byte, maxDecodedSize int) ([]byte, error)
}

// decodeCodecLimit decompresses src without producing more than maxDecodedSize
// bytes. Built-in codecs use DecodeLimit so decompression stops before a large
// allocation. Any other codec, including a wrapper that embeds a built-in codec
// and overrides Decode, goes through Codec.Decode and is then rejected if the
// result exceeds the limit.
func decodeCodecLimit(codec compress.Codec, dst, src []byte, maxDecodedSize int) ([]byte, error) {
	if maxDecodedSize < 0 {
		return codec.Decode(dst, src)
	}
	var (
		decoded []byte
		err     error
	)
	if limiter, ok := builtinDecodeLimiter(codec); ok {
		decoded, err = limiter.DecodeLimit(dst, src, maxDecodedSize)
	} else {
		decoded, err = codec.Decode(dst, src)
	}
	if err != nil {
		return decoded, err
	}
	if len(decoded) > maxDecodedSize {
		return nil, fmt.Errorf("decompressed size %d exceeds limit of %d bytes", len(decoded), maxDecodedSize)
	}
	return decoded, nil
}

func builtinDecodeLimiter(codec compress.Codec) (decodeLimiter, bool) {
	switch codec.(type) {
	case *gzip.Codec,
		*brotli.Codec,
		*snappy.Codec,
		*zstd.Codec,
		*lz4.Codec,
		*uncompressed.Codec,
		*lz4ReadCodec, lz4ReadCodec,
		*unsupported:
		limiter, ok := codec.(decodeLimiter)
		return limiter, ok
	default:
		return nil, false
	}
}
