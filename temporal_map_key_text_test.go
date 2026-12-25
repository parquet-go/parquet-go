package parquet_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

func TestUntypedDateMapKeyDecimal(t *testing.T) {
	type row struct {
		M map[time.Time]string `parquet:"m" parquet-key:",date"`
	}
	// Days outside the Unicode range both become "\uFFFD" if the key is
	// converted as a rune, and one entry disappears.
	dayA := int64(0x110000)
	dayB := int64(0x110001)
	late := time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC)
	a := time.Unix(dayA*86400, 0).UTC()
	b := time.Unix(dayB*86400, 0).UTC()
	in := row{M: map[time.Time]string{late: "late", a: "a", b: "b", time.Unix(0, 0).UTC(): "epoch"}}
	got := readAnyMap(t, []row{in})
	want := map[string]any{
		"20162":   []byte("late"),
		"1114112": []byte("a"),
		"1114113": []byte("b"),
		"0":       []byte("epoch"),
	}
	assertAnyMap(t, got, want)
}

func TestUntypedTimestampMapKeyDecimal(t *testing.T) {
	type row struct {
		M map[time.Time]string `parquet:"m" parquet-key:",timestamp(millisecond)"`
	}
	a := time.UnixMilli(1114112).UTC()
	b := time.UnixMilli(1114113).UTC()
	neg := time.UnixMilli(-1).UTC()
	in := row{M: map[time.Time]string{a: "a", b: "b", neg: "neg"}}
	got := readAnyMap(t, []row{in})
	want := map[string]any{
		"1114112": []byte("a"),
		"1114113": []byte("b"),
		"-1":      []byte("neg"),
	}
	assertAnyMap(t, got, want)
}

func TestUntypedTimestampInt64KeyDecimal(t *testing.T) {
	type row struct {
		M map[int64]string `parquet:"m" parquet-key:",timestamp(microsecond)"`
	}
	in := row{M: map[int64]string{1114112: "a", 1114113: "b", -1: "neg", 0: "z"}}
	got := readAnyMap(t, []row{in})
	want := map[string]any{
		"1114112": []byte("a"),
		"1114113": []byte("b"),
		"-1":      []byte("neg"),
		"0":       []byte("z"),
	}
	assertAnyMap(t, got, want)
	typed, err := parquet.Read[row](bytes.NewReader(mustFile(t, []row{in})), int64(len(mustFile(t, []row{in}))))
	if err != nil {
		t.Fatal(err)
	}
	if len(typed) != 1 || typed[0].M[1114112] != "a" || typed[0].M[1114113] != "b" {
		t.Fatalf("typed = %#v", typed[0].M)
	}
}

func TestUntypedDateInt32KeyDecimal(t *testing.T) {
	type row struct {
		M map[int32]string `parquet:"m" parquet-key:",date"`
	}
	in := row{M: map[int32]string{20162: "late", 1114112: "a", 1114113: "b", -3653: "pre"}}
	got := readAnyMap(t, []row{in})
	want := map[string]any{
		"20162":   []byte("late"),
		"1114112": []byte("a"),
		"1114113": []byte("b"),
		"-3653":   []byte("pre"),
	}
	assertAnyMap(t, got, want)
}

func readAnyMap[T any](t *testing.T, rows []T) map[string]any {
	t.Helper()
	data := mustFile(t, rows)
	got, err := parquet.Read[any](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("len %d", len(got))
	}
	field := got[0].(map[string]any)["m"]
	m, ok := field.(map[string]any)
	if !ok {
		t.Fatalf("m = %#v", field)
	}
	return m
}

func mustFile[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func assertAnyMap(t *testing.T, got, want map[string]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("len %d want %d\ngot  %#v\nwant %#v", len(got), len(want), got, want)
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok {
			t.Fatalf("missing %q in %#v", k, got)
		}
		gb, wok := gv.([]byte)
		wb, bok := wv.([]byte)
		if !wok || !bok || string(gb) != string(wb) {
			t.Fatalf("key %q = %#v, want %#v", k, gv, wv)
		}
	}
}
