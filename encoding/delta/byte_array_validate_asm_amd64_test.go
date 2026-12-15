//go:build amd64 && !purego && (!goexperiment.simd || go1.27)

package delta

import "golang.org/x/sys/cpu"

func fastPrefixSuffixValidator() (func([]int32, []int32, int) (int, int, bool), bool) {
	if !cpu.X86.HasAVX2 {
		return nil, false
	}
	return validatePrefixAndSuffixLengthValuesAVX2, true
}
