package parquet

import (
	"errors"
	"testing"
)

func TestRejectOversizedRepeatedRuns(t *testing.T) {
	tests := []struct {
		name       string
		src        []byte
		bitWidth   int
		valueBytes int
		numValues  int
		wantErr    bool
	}{
		{name: "empty", numValues: 0},
		{name: "empty many", numValues: 4},
		{name: "zero count", src: levelRun(0), numValues: 0},
		{name: "one exact", src: append(levelRun(1), 1), bitWidth: 1, valueBytes: 1, numValues: 1},
		{name: "padded group", src: append(levelRun(8), 1), bitWidth: 1, valueBytes: 1, numValues: 1},
		{name: "past the group", src: append(levelRun(9), 1), bitWidth: 1, valueBytes: 1, numValues: 1, wantErr: true},
		{name: "many exact", src: append(levelRun(24), 7), bitWidth: 8, valueBytes: 1, numValues: 24},
		{name: "two runs over", src: append(append(levelRun(8), 1), append(levelRun(8), 1)...), bitWidth: 1, valueBytes: 1, numValues: 4, wantErr: true},
		{name: "two runs exact", src: append(append(levelRun(2), 1), append(levelRun(2), 1)...), bitWidth: 1, valueBytes: 1, numValues: 4},
		{name: "bit-packed not counted", src: []byte{0x03, 0x01}, bitWidth: 1, valueBytes: 1, numValues: 3},
		{name: "bit width 0", src: levelRun(4), numValues: 4},
		{name: "bit width 0 over", src: levelRun(9), numValues: 4, wantErr: true},
		{name: "zero declared", src: append(levelRun(1), 1), bitWidth: 1, valueBytes: 1, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := rejectOversizedRepeatedRuns(test.src, test.bitWidth, test.valueBytes, test.numValues)
			if test.wantErr {
				if !errors.Is(err, ErrCorrupted) {
					t.Fatalf("err = %v, want %v", err, ErrCorrupted)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
