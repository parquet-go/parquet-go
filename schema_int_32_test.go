//go:build 386 || arm || mips || mipsle

package parquet_test

import "testing"

// nativeInt64BitWidth is a no-op where int and uint are 32 bits.
// The values in the 64-bit cases do not fit in those types.
func nativeInt64BitWidth(t *testing.T) {
	t.Helper()
}
