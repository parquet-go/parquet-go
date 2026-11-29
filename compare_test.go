package parquet

import (
	"bytes"
	"cmp"
	"fmt"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/deprecated"
)

func assertCompare(t *testing.T, a, b Value, cmp func(Value, Value) int, want int) {
	if got := cmp(a, b); got != want {
		t.Errorf("compare(%v, %v): got=%d want=%d", a, b, got, want)
	}
}

func TestCompareNullsFirst(t *testing.T) {
	cmp := CompareNullsFirst(Int32Type.Compare)
	assertCompare(t, Value{}, Value{}, cmp, 0)
	assertCompare(t, Value{}, ValueOf(int32(0)), cmp, -1)
	assertCompare(t, ValueOf(int32(0)), Value{}, cmp, +1)
	assertCompare(t, ValueOf(int32(0)), ValueOf(int32(1)), cmp, -1)
}

func TestCompareNullsLast(t *testing.T) {
	cmp := CompareNullsLast(Int32Type.Compare)
	assertCompare(t, Value{}, Value{}, cmp, 0)
	assertCompare(t, Value{}, ValueOf(int32(0)), cmp, +1)
	assertCompare(t, ValueOf(int32(0)), Value{}, cmp, -1)
	assertCompare(t, ValueOf(int32(0)), ValueOf(int32(1)), cmp, -1)
}

func TestCompareRowsTimeNanosecond(t *testing.T) {
	typ := &timeNanoAdjustedToUTC

	cmpAsc := compareRowsFuncOfIndexAscending(0, typ)
	cmpDesc := compareRowsFuncOfIndexDescending(0, typ)

	// 10,000,000 ns (10 ms)
	row1 := Row{ValueOf(int64(10000000))}
	// 3,000,000,000,000 ns (3000 seconds = 50 minutes).
	// If compared as a signed 32-bit int, 3,000,000,000,000 wraps around or truncates.
	// Specifically, int32(3000000000000) = -1305411584
	row2 := Row{ValueOf(int64(3000000000000))}

	// Ascending: row1 should be less than row2 (returns -1)
	if got := cmpAsc(row1, row2); got >= 0 {
		t.Errorf("Ascending: 10ms should be less than 50min, got %d", got)
	}

	// Descending: row1 should be greater than row2 (returns +1)
	if got := cmpDesc(row1, row2); got <= 0 {
		t.Errorf("Descending: 10ms should be greater than 50min, got %d", got)
	}
}

func BenchmarkCompareBE128(b *testing.B) {
	v1 := [16]byte{}
	v2 := [16]byte{}

	for b.Loop() {
		compareBE128(&v1, &v2)
	}
}

func BenchmarkLessBE128(b *testing.B) {
	v1 := [16]byte{}
	v2 := [16]byte{}

	for b.Loop() {
		lessBE128(&v1, &v2)
	}
}

func TestCompareRowsOptional(t *testing.T) {
	types := []Type{
		BooleanType, Int32Type, Int64Type, uint32Type{}, uint64Type{}, Int96Type, FloatType, DoubleType,
		ByteArrayType, FixedLenByteArrayType(3), FixedLenByteArrayType(16),
		String().Type(), Enum().Type(), JSON().Type(), BSON().Type(),
		UUID().Type(), Date().Type(), Geometry("").Type(), Geography("", 0).Type(),
		Decimal(2, 9, Int32Type).Type(), Decimal(2, 18, Int64Type).Type(),
		Decimal(2, 20, ByteArrayType).Type(), Decimal(2, 20, FixedLenByteArrayType(16)).Type(),
		float16Type{}, IntervalNode().Type(), &nullType{},
	}
	for _, bits := range []int{8, 16, 32, 64} {
		types = append(types, Int(bits).Type(), Uint(bits).Type())
	}
	for _, unit := range []TimeUnit{Millisecond, Microsecond, Nanosecond} {
		for _, utc := range []bool{false, true} {
			types = append(types, TimeAdjusted(unit, utc).Type(), TimestampAdjusted(unit, utc).Type())
		}
	}
	for _, typ := range types {
		t.Run(typ.String(), func(t *testing.T) {
			values := []Value{{}}
			switch typ.Kind() {
			case Boolean:
				values = append(values, BooleanValue(false), BooleanValue(true))
			case Int32:
				values = append(values, Int32Value(-1), Int32Value(0), Int32Value(1), Int32Value(math.MinInt32), Int32Value(math.MaxInt32))
			case Int64:
				values = append(values, Int64Value(-1), Int64Value(0), Int64Value(1), Int64Value(3_000_000_000_000), Int64Value(math.MinInt64))
			case Int96:
				values = append(values, Int96Value(deprecated.Int96{1, 0, 0}), Int96Value(deprecated.Int96{0, 0, 1}))
			case Float:
				values = append(values, FloatValue(-1), FloatValue(0), FloatValue(1), FloatValue(float32(math.NaN())), FloatValue(float32(math.Inf(1))))
			case Double:
				values = append(values, DoubleValue(-1), DoubleValue(0), DoubleValue(1), DoubleValue(math.NaN()), DoubleValue(math.Inf(-1)))
			case ByteArray:
				values = append(values, ByteArrayValue(nil), ByteArrayValue([]byte{0}), ByteArrayValue([]byte{0xff}), ByteArrayValue([]byte("abc")))
			case FixedLenByteArray:
				for _, b := range []byte{0, 1, 0xff} {
					values = append(values, FixedLenByteArrayValue(bytes.Repeat([]byte{b}, typ.Length())))
				}
			}
			for _, layout := range []string{"flat", "nested", "repeated-before", "repeated-after"} {
				for _, desc := range []bool{false, true} {
					for _, nullsFirst := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/desc=%t/nullsFirst=%t", layout, desc, nullsFirst), func(t *testing.T) {
							prefix := Required(Leaf(Int64Type))
							key := Optional(Leaf(typ))
							suffix := Required(Leaf(Int32Type))
							path := []string{"key"}
							if layout == "nested" {
								key = Optional(Group{"value": key})
								path = append(path, "value")
							}
							if layout == "repeated-before" {
								prefix = Repeated(Leaf(Int64Type))
							}
							if layout == "repeated-after" {
								suffix = Repeated(Leaf(Int32Type))
							}
							schema := NewSchema("test", Group{"a": prefix, "key": key, "z": suffix})
							sorting := Ascending(path...)
							compare := typ.Compare
							if desc {
								sorting = Descending(path...)
								compare = CompareDescending(compare)
							}
							if nullsFirst {
								sorting = NullsFirst(sorting)
								compare = CompareNullsFirst(compare)
							} else {
								compare = CompareNullsLast(compare)
							}
							// A second key must still break a tie when both first keys are null.
							compareRows := schema.Comparator(sorting, Ascending("a"))
							compareKey := schema.Comparator(sorting)
							leaf, _ := schema.Lookup(path...)
							row := func(v Value, p int64) Row {
								def := 0
								if !v.IsNull() {
									def = leaf.MaxDefinitionLevel
								}
								r := Row{Int64Value(p).Level(0, 0, 0)}
								if layout == "repeated-before" {
									r[0] = r[0].Level(0, 1, 0)
									r = append(r, Int64Value(p).Level(1, 1, 0))
								}
								r = append(r, v.Level(0, def, 1), Int32Value(0).Level(0, 0, 2))
								if layout == "repeated-after" {
									r[len(r)-1] = Int32Value(0).Level(0, 1, 2)
									r = append(r, Int32Value(1).Level(1, 1, 2))
								}
								return r
							}
							for _, a := range values {
								for _, b := range values {
									for _, p := range []int64{-1, 0, 1} {
										want := compare(a, b)
										if got := compareKey(row(a, p), row(b, 0)); cmp.Compare(got, 0) != cmp.Compare(want, 0) {
											t.Fatalf("compare key (%v, %v), prefix=%d: got %d, want %d", a, b, p, got, want)
										}
										if want == 0 {
											want = cmp.Compare(p, int64(0))
										}
										if got := compareRows(row(a, p), row(b, 0)); cmp.Compare(got, 0) != cmp.Compare(want, 0) {
											t.Fatalf("compare(%v, %v), secondary=%d: got %d, want %d", a, b, p, got, want)
										}
									}
								}
							}
						})
					}
				}
			}
		})
	}
}

func TestCompareRowsOptionalKeys(t *testing.T) {
	type key struct {
		A *int64
		B *string
	}
	type record struct {
		Key  *key
		Tail []int32
	}
	schema := SchemaOf(record{})
	one, two := int64(1), int64(2)
	a, b := "a", "b"
	input := []record{
		{}, {Key: &key{}}, {Key: &key{A: &one}},
		{Key: &key{A: &one, B: &a}}, {Key: &key{A: &one, B: &b}},
		{Key: &key{A: &two, B: &a}, Tail: []int32{1, 2}},
	}
	for _, desc := range []bool{false, true} {
		for _, nullsFirst := range []bool{false, true} {
			primary := Ascending("Key", "A")
			cmpA := Int64Type.Compare
			if desc {
				primary = Descending("Key", "A")
				cmpA = CompareDescending(cmpA)
			}
			if nullsFirst {
				primary = NullsFirst(primary)
				cmpA = CompareNullsFirst(cmpA)
			} else {
				cmpA = CompareNullsLast(cmpA)
			}
			compare := schema.Comparator(primary, NullsFirst(Descending("Key", "B")))
			cmpB := CompareNullsFirst(CompareDescending(String().Type().Compare))
			for _, x := range input {
				for _, y := range input {
					rx, ry := schema.Deconstruct(nil, x), schema.Deconstruct(nil, y)
					want := cmpA(rx[0], ry[0])
					if want == 0 {
						want = cmpB(rx[1], ry[1])
					}
					if got := compare(rx, ry); cmp.Compare(got, 0) != cmp.Compare(want, 0) {
						t.Fatalf("desc=%t nullsFirst=%t: compare(%v,%v)=%d, want %d", desc, nullsFirst, rx, ry, got, want)
					}
				}
			}
		}
	}
	if got := schema.Comparator()(nil, nil); got != 0 {
		t.Fatal(got)
	}
}
