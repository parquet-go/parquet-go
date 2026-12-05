//go:build goexperiment.simd && !go1.27

package delta

import "simd/archsimd"

func fastPrefixSuffixValidator() (func([]int32, []int32, int) (int, int, bool), bool) {
	if !archsimd.X86.AVX2() {
		return nil, false
	}
	return validatePrefixAndSuffixLengthValuesSIMD, true
}
