//go:build !386 && !arm && !mips && !mipsle

package parquet_test

import "testing"

func nativeInt64BitWidth(t *testing.T) {
	t.Helper()

	t.Run("int with int(64)", func(t *testing.T) {
		type Row struct {
			Value int `parquet:"value,int(64)"`
		}
		testRoundTrip(t, []Row{
			{Value: 0},
			{Value: 1},
			{Value: -1},
			{Value: 9223372036854775807},
		})
	})

	t.Run("uint with uint(64)", func(t *testing.T) {
		type Row struct {
			Value uint `parquet:"value,uint(64)"`
		}
		testRoundTrip(t, []Row{
			{Value: 0},
			{Value: 1},
			{Value: 18446744073709551615},
		})
	})
}
