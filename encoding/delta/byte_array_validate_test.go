//go:build amd64 && (!purego || (goexperiment.simd && !go1.27))

package delta

import "testing"

func TestPrefixSuffixLengthValidatorsAgree(t *testing.T) {
	fast, ok := fastPrefixSuffixValidator()
	if !ok {
		t.Skip("CPU does not support the accelerated validator")
	}
	// 1<<31 fits in int on amd64 and not on 386, so this case stays here.
	cases := append(prefixSuffixLengthCases(), lengthTotalCase{
		name:      "eight 1<<28 exact max",
		prefix:    repeatInt32(0, 8),
		suffix:    repeatInt32(1<<28, 8),
		maxLength: 1 << 31,
	})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sp, ss, serr := scalarPrefixSuffixTotals(tc.prefix, tc.suffix, tc.maxLength)
			wp, ws, werr := validatePrefixAndSuffixLengthValues(tc.prefix, tc.suffix, tc.maxLength)
			if (serr == nil) != (werr == nil) {
				t.Fatalf("scalar err=%v accelerated path err=%v", serr, werr)
			}
			if serr == nil && (sp != wp || ss != ws) {
				t.Fatalf("totals scalar=%d,%d accelerated path=%d,%d", sp, ss, wp, ws)
			}
			if serr != nil && werr != nil && serr.Error() != werr.Error() {
				t.Fatalf("scalar err=%v accelerated path err=%v", serr, werr)
			}

			fp, fs, fok := fast(tc.prefix, tc.suffix, tc.maxLength)
			if fok {
				if serr != nil {
					t.Fatalf("accelerated validator accepted input scalar rejects: %v", serr)
				}
				if fp != sp || fs != ss {
					t.Fatalf("accelerated totals=%d,%d scalar=%d,%d", fp, fs, sp, ss)
				}
			}
			if serr != nil && fok {
				t.Fatalf("accelerated validator accepted rejected input")
			}
			if lanesStayBelow31(tc.prefix, tc.suffix) && fok != (serr == nil) {
				t.Fatalf("accelerated ok=%v scalar err=%v", fok, serr)
			}
		})
	}
}
