package parquet

import (
	"fmt"

	"github.com/parquet-go/parquet-go/compress"
)

// decodeLimiter is implemented by this module's codecs. It is separate from
// compress.Codec so Decode keeps its grow-on-demand contract and third-party
// codecs remain usable.
type decodeLimiter interface {
	DecodeLimit(dst, src []byte, maxDecodedSize int) ([]byte, error)
}

// decodeCodecLimit decompresses src without producing more than maxDecodedSize
// bytes. Codecs that do not implement decodeLimiter still decode through
// Codec.Decode, then the result is rejected if it exceeds the limit.
func decodeCodecLimit(codec compress.Codec, dst, src []byte, maxDecodedSize int) ([]byte, error) {
	if maxDecodedSize < 0 {
		return codec.Decode(dst, src)
	}
	var (
		decoded []byte
		err     error
	)
	if limiter, ok := codec.(decodeLimiter); ok {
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
