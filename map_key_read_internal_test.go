package parquet

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go/deprecated"
)

// TestReadMapStringAnyUnchanged locks the map[string]any values produced for
// keys that already read. Boolean, floating-point, and group keys are covered
// separately: those reads panic on the revision this test was added against.
func TestReadMapStringAnyUnchanged(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			t.Run("string", func(t *testing.T) {
				root := Group{"m": readMapNode(group, String(), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				one := mapEntryRow(key, value,
					[]Value{ByteArrayValue([]byte("ab"))},
					[]Value{Int32Value(10)},
				)
				many := mapEntryRow(key, value,
					[]Value{
						ByteArrayValue([]byte("ab")),
						ByteArrayValue([]byte("A")),
						ByteArrayValue([]byte("")),
						ByteArrayValue([]byte{0xff, 0x00}),
					},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3), Int32Value(4)},
				)
				wantMany := []any{
					map[string]any{"m": map[string]any{}},
					map[string]any{"m": map[string]any{"ab": int32(10)}},
					map[string]any{"m": map[string]any{
						"ab": int32(1), "A": int32(2), "": int32(3), "\xff\x00": int32(4),
					}},
				}
				assertAnyMaps(t, root, nil, nil)
				assertAnyMaps(t, root, []Row{levelRow(schema, 0), one, many}, wantMany)
			})

			t.Run("int32", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Int(32), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				one := mapEntryRow(key, value,
					[]Value{Int32Value(0)},
					[]Value{Int32Value(10)},
				)
				many := mapEntryRow(key, value,
					[]Value{Int32Value(0), Int32Value(65), Int32Value(-1), Int32Value(1114112), Int32Value(1114113)},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3), Int32Value(4), Int32Value(5)},
				)
				want := []any{
					map[string]any{"m": map[string]any{}},
					map[string]any{"m": map[string]any{"0": int32(10)}},
					map[string]any{"m": map[string]any{
						"0": int32(1), "65": int32(2), "-1": int32(3), "1114112": int32(4), "1114113": int32(5),
					}},
				}
				assertAnyMaps(t, root, nil, nil)
				assertAnyMaps(t, root, []Row{levelRow(schema, 0), one, many}, want)
			})

			t.Run("int64", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Int(64), Int(64))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{Int64Value(0), Int64Value(math.MinInt64), Int64Value(math.MaxInt64)},
					[]Value{Int64Value(1), Int64Value(2), Int64Value(3)},
				)
				want := []any{
					map[string]any{"m": map[string]any{}},
					map[string]any{"m": map[string]any{
						"0": int64(1), "-9223372036854775808": int64(2), "9223372036854775807": int64(3),
					}},
				}
				assertAnyMaps(t, root, []Row{levelRow(schema, 0), many}, want)
			})

			t.Run("optional", func(t *testing.T) {
				root := Group{"m": Optional(readMapNode(group, String(), Optional(Int(32))))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				if key.MaxDefinitionLevel != 2 || value.MaxDefinitionLevel != 3 {
					t.Fatalf("levels key=%d value=%d, want 2 and 3", key.MaxDefinitionLevel, value.MaxDefinitionLevel)
				}
				present := Row{
					ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					ByteArrayValue([]byte("b")).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
					NullValue().Level(1, value.MaxDefinitionLevel-1, value.ColumnIndex),
				}
				want := []any{
					map[string]any{"m": nil},
					map[string]any{"m": map[string]any{}},
					map[string]any{"m": map[string]any{"a": i32ptr(1), "b": (*int32)(nil)}},
				}
				assertAnyMaps(t, root, nil, nil)
				assertAnyMaps(t, root, []Row{levelRow(schema, 0), levelRow(schema, 1), present}, want)
			})

			t.Run("date", func(t *testing.T) {
				// DATE keys are int32 days. The string form is Go's integer
				// conversion, not the day count: 65 is "A", and 1114112 collapses
				// with 1114113.
				root := Group{"m": readMapNode(group, Date(), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{Int32Value(0), Int32Value(65), Int32Value(1114112), Int32Value(1114113)},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3), Int32Value(4)},
				)
				want := []any{
					map[string]any{"m": map[string]any{
						"\x00": int32(1), "A": int32(2), "\uFFFD": int32(4),
					}},
				}
				assertAnyMaps(t, root, []Row{many}, want)
			})

			t.Run("byte array", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(ByteArrayType), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{ByteArrayValue([]byte("ab")), ByteArrayValue([]byte{0xff, 0x00}), ByteArrayValue([]byte{})},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3)},
				)
				want := []any{
					map[string]any{"m": map[string]any{"ab": int32(1), "\xff\x00": int32(2), "": int32(3)}},
				}
				assertAnyMaps(t, root, []Row{many}, want)
			})

			t.Run("decimal byte array", func(t *testing.T) {
				// DECIMAL stored as BYTE_ARRAY is still the raw bytes. A
				// fixed-length decimal uses the same bytes.
				root := Group{"m": readMapNode(group, Decimal(0, 9, ByteArrayType), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{ByteArrayValue([]byte{0x00, 0x01}), ByteArrayValue([]byte{0xff, 0xff}), ByteArrayValue(nil)},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3)},
				)
				want := []any{
					map[string]any{"m": map[string]any{"\x00\x01": int32(1), "\xff\xff": int32(2), "": int32(3)}},
				}
				assertAnyMaps(t, root, []Row{many}, want)
			})

			t.Run("decimal int32", func(t *testing.T) {
				// DECIMAL on INT32 is not an integer column for string keys.
				// The string stays Go's rune conversion, the same as DATE.
				root := Group{"m": readMapNode(group, Decimal(0, 9, Int32Type), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{Int32Value(0), Int32Value(65), Int32Value(1114112), Int32Value(1114113)},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3), Int32Value(4)},
				)
				want := []any{
					map[string]any{"m": map[string]any{
						"\x00": int32(1), "A": int32(2), "\uFFFD": int32(4),
					}},
				}
				assertAnyMaps(t, root, []Row{many}, want)
			})
		})
	}
}

// TestReadKeyOnlyMapListUnchanged locks the list of keys a key-only MAP already
// produces. A Go map field is not in this set: that read panics.
func TestReadKeyOnlyMapListUnchanged(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		for _, optional := range []bool{false, true} {
			name := group
			if optional {
				name += "/optional"
			}
			t.Run(name, func(t *testing.T) {
				node := readMapNode(group, Int(32), nil)
				if optional {
					node = Optional(node)
				}
				root := Group{"m": node}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				rows := []Row{levelRow(schema, 0)}
				want := []any{map[string]any{"m": []any{}}}
				if optional {
					rows = []Row{levelRow(schema, 0), levelRow(schema, 1)}
					want = []any{
						map[string]any{"m": nil},
						map[string]any{"m": []any{}},
					}
				}
				one := Row{Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex)}
				many := Row{
					Int32Value(4).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(5).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(6).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
				}
				rows = append(rows, one, many)
				want = append(want,
					map[string]any{"m": []any{int32(1)}},
					map[string]any{"m": []any{int32(4), int32(5), int32(6)}},
				)
				assertAnyMaps(t, root, nil, nil)
				assertAnyMaps(t, root, rows, want)

				f := writeTestFile(t, root, rows)
				type sliceRow struct {
					M []int32 `parquet:"m"`
				}
				got := readWithFileSchema[sliceRow](t, f)
				for i, row := range want {
					keys, _ := row.(map[string]any)["m"].([]any)
					var sliceWant []int32
					if row.(map[string]any)["m"] != nil {
						sliceWant = make([]int32, len(keys))
						for j, k := range keys {
							sliceWant[j] = k.(int32)
						}
					}
					if !reflect.DeepEqual(got[i].M, sliceWant) {
						t.Errorf("row %d []int32 = %#v, want %#v", i, got[i].M, sliceWant)
					}
				}
				type anyField struct {
					M any `parquet:"m"`
				}
				anyGot := readWithFileSchema[anyField](t, f)
				for i := range anyGot {
					if !reflect.DeepEqual(anyGot[i].M, want[i].(map[string]any)["m"]) {
						t.Errorf("row %d any field = %#v, want %#v", i, anyGot[i].M, want[i].(map[string]any)["m"])
					}
				}
			})
		}
	}
}

func TestReadScalarMapKeyAsString(t *testing.T) {
	nan32 := math.Float32frombits(0x7f800001)
	tests := []struct {
		name string
		key  Node
		keys func(leaf LeafColumn) []Value
		want map[string]any
	}{
		{
			name: "bool",
			key:  Leaf(BooleanType),
			keys: func(leaf LeafColumn) []Value {
				return []Value{BooleanValue(false), BooleanValue(true)}
			},
			want: map[string]any{"false": int32(1), "true": int32(2)},
		},
		{
			name: "float",
			key:  Leaf(FloatType),
			keys: func(leaf LeafColumn) []Value {
				return []Value{
					FloatValue(0),
					FloatValue(float32(math.Copysign(0, -1))),
					FloatValue(1.5),
					FloatValue(float32(math.NaN())),
					FloatValue(nan32),
					FloatValue(float32(math.Inf(1))),
					FloatValue(float32(math.Inf(-1))),
					FloatValue(1.000001),
					FloatValue(float32(math.SmallestNonzeroFloat32)),
					FloatValue(float32(math.MaxFloat32)),
				}
			},
			want: map[string]any{
				"0":             int32(1),
				"-0":            int32(2),
				"1.5":           int32(3),
				"NaN":           int32(5),
				"+Inf":          int32(6),
				"-Inf":          int32(7),
				"1.000001":      int32(8),
				"1e-45":         int32(9),
				"3.4028235e+38": int32(10),
			},
		},
		{
			name: "double",
			key:  Leaf(DoubleType),
			keys: func(leaf LeafColumn) []Value {
				return []Value{
					DoubleValue(0),
					DoubleValue(math.Copysign(0, -1)),
					DoubleValue(1.5),
					DoubleValue(math.NaN()),
					DoubleValue(math.Float64frombits(0x7ff0000000000001)),
					DoubleValue(math.Inf(1)),
					DoubleValue(math.Inf(-1)),
					DoubleValue(math.SmallestNonzeroFloat64),
					DoubleValue(math.MaxFloat64),
				}
			},
			want: map[string]any{
				"0":                       int32(1),
				"-0":                      int32(2),
				"1.5":                     int32(3),
				"NaN":                     int32(5),
				"+Inf":                    int32(6),
				"-Inf":                    int32(7),
				"5e-324":                  int32(8),
				"1.7976931348623157e+308": int32(9),
			},
		},
	}

	for _, group := range []string{"key_value", "entries"} {
		for _, test := range tests {
			t.Run(group+"/"+test.name, func(t *testing.T) {
				for _, optional := range []bool{false, true} {
					t.Run(fmt.Sprintf("optional=%t", optional), func(t *testing.T) {
						node := readMapNode(group, test.key, Int(32))
						if optional {
							node = Optional(node)
						}
						root := Group{"m": node}
						schema := NewSchema("schema", root)
						key := mustLeaf(t, schema, "m", group, "key")
						value := mustLeaf(t, schema, "m", group, "value")
						keys := test.keys(key)
						vals := make([]Value, len(keys))
						for i := range vals {
							vals[i] = Int32Value(int32(i + 1))
						}
						present := mapEntryRow(key, value, keys, vals)
						one := mapEntryRow(key, value, keys[:1], vals[:1])
						oneWant := map[string]any{}
						for k, v := range test.want {
							if v.(int32) == 1 {
								oneWant[k] = v
							}
						}
						rows := []Row{levelRow(schema, 0), one, present}
						want := []any{
							map[string]any{"m": map[string]any{}},
							map[string]any{"m": oneWant},
							map[string]any{"m": test.want},
						}
						if optional {
							rows = append([]Row{levelRow(schema, 0), levelRow(schema, 1)}, rows[1:]...)
							want = append([]any{
								map[string]any{"m": nil},
								map[string]any{"m": map[string]any{}},
							}, want[1:]...)
						}
						assertAnyMaps(t, root, nil, nil)
						assertAnyMaps(t, root, rows, want)

						f := writeTestFile(t, root, rows[len(rows)-1:])
						type plain struct {
							M map[string]int32 `parquet:"m"`
						}
						got := readWithFileSchema[plain](t, f)
						if len(got) != 1 || !reflect.DeepEqual(got[0].M, int32Map(test.want)) {
							t.Fatalf("map[string]int32 = %#v, want %#v", got, int32Map(test.want))
						}
						type named struct {
							M map[mapKeyString]int32 `parquet:"m"`
						}
						namedGot := readWithFileSchema[named](t, f)
						if len(namedGot) != 1 || !reflect.DeepEqual(namedGot[0].M, namedMap(test.want)) {
							t.Fatalf("named string key = %#v, want %#v", namedGot, namedMap(test.want))
						}
					})
				}
			})
		}
	}
}

func TestReadGroupMapKey(t *testing.T) {
	keyNode := Group{"a": Int(32), "b": String()}
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			root := Group{"m": readMapNode(group, keyNode, Int(32))}
			schema := NewSchema("schema", root)
			a := mustLeaf(t, schema, "m", group, "key", "a")
			b := mustLeaf(t, schema, "m", group, "key", "b")
			value := mustLeaf(t, schema, "m", group, "value")
			empty := levelRow(schema, 0)
			one := Row{
				Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
				ByteArrayValue([]byte("x")).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
				Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			}
			many := Row{
				Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
				Int32Value(2).Level(1, a.MaxDefinitionLevel, a.ColumnIndex),
				ByteArrayValue([]byte("a b")).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
				ByteArrayValue([]byte("a")).Level(1, b.MaxDefinitionLevel, b.ColumnIndex),
				Int32Value(8).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				Int32Value(9).Level(1, value.MaxDefinitionLevel, value.ColumnIndex),
			}
			assertAnyMaps(t, root, nil, nil)
			assertAnyMaps(t, root, []Row{empty}, []any{map[string]any{"m": map[string]any{}}})
			assertMapKeyError(t, root, []Row{one}, errMapKeyString)
			assertMapKeyError(t, root, []Row{many}, errMapKeyString)
			// A row that has no keys still reads when a later row does not.
			assertMapKeyError(t, root, []Row{empty, one}, errMapKeyString)

			opt := Group{"m": Optional(readMapNode(group, keyNode, Int(32)))}
			optSchema := NewSchema("schema", opt)
			assertAnyMaps(t, opt, []Row{levelRow(optSchema, 0)}, []any{map[string]any{"m": nil}})
			assertAnyMaps(t, opt, []Row{levelRow(optSchema, 1)}, []any{map[string]any{"m": map[string]any{}}})
		})
	}
}

func TestReadKeyOnlyMapIntoGoMap(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			for _, optional := range []bool{false, true} {
				t.Run(fmt.Sprintf("optional=%t", optional), func(t *testing.T) {
					node := readMapNode(group, Int(32), nil)
					if optional {
						node = Optional(node)
					}
					root := Group{"m": node}
					schema := NewSchema("schema", root)
					key := mustLeaf(t, schema, "m", group, "key")
					type mapRow struct {
						M map[int32]int32 `parquet:"m"`
					}
					type anyMapRow struct {
						M map[string]any `parquet:"m"`
					}

					if optional {
						// A null map never reaches the key-only reconstructor, so the
						// Go map stays nil instead of becoming an error.
						f := writeTestFile(t, root, []Row{levelRow(schema, 0)})
						got := readWithFileSchema[mapRow](t, f)
						if len(got) != 1 || got[0].M != nil {
							t.Fatalf("null optional map = %#v, want nil", got)
						}
						anyGot := readWithFileSchema[anyMapRow](t, f)
						if len(anyGot) != 1 || anyGot[0].M != nil {
							t.Fatalf("null optional map[string]any = %#v, want nil", anyGot)
						}
					}

					present := []Row{{Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex)}}
					empty := []Row{levelRow(schema, 0)}
					if optional {
						empty = []Row{levelRow(schema, 1)}
					}
					many := []Row{{
						Int32Value(4).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
						Int32Value(5).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
						Int32Value(6).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
					}}
					for _, rows := range [][]Row{empty, present, many} {
						assertKeyOnlyMapError[mapRow](t, root, rows)
						assertKeyOnlyMapError[anyMapRow](t, root, rows)
					}
					// Zero rows never reconstruct, so a Go map field is left alone.
					f := writeTestFile(t, root, nil)
					r := NewGenericReader[mapRow](bytes.NewReader(fileBytes(t, f)), f.Schema())
					t.Cleanup(func() { r.Close() })
					n, err := r.Read(make([]mapRow, 1))
					if n != 0 || !errors.Is(err, io.EOF) {
						t.Fatalf("zero rows n=%d err=%v", n, err)
					}
				})
			}
		})
	}
}

func TestTypedMapKeyRoundTrip(t *testing.T) {
	type boolRow struct {
		M map[bool]int32 `parquet:"m"`
	}
	boolRows := []boolRow{
		{},
		{M: map[bool]int32{}},
		{M: map[bool]int32{true: 1}},
		{M: map[bool]int32{false: 1, true: 2}},
	}
	assertRoundTrip(t, boolRows, []boolRow{
		{M: map[bool]int32{}},
		{M: map[bool]int32{}},
		{M: map[bool]int32{true: 1}},
		{M: map[bool]int32{false: 1, true: 2}},
	})

	type optBool struct {
		M map[bool]int32 `parquet:"m,optional"`
	}
	assertRoundTrip(t, []optBool{
		{},
		{M: map[bool]int32{}},
		{M: map[bool]int32{false: 0}},
		{M: map[bool]int32{true: 1, false: 2}},
	}, []optBool{
		{},
		{M: map[bool]int32{}},
		{M: map[bool]int32{false: 0}},
		{M: map[bool]int32{true: 1, false: 2}},
	})

	type f32Row struct {
		M map[float32]int32 `parquet:"m"`
	}
	assertRoundTrip(t, []f32Row{
		{},
		{M: map[float32]int32{}},
		{M: map[float32]int32{1.5: 1}},
		{M: map[float32]int32{1.5: 1, 2: 2}},
	}, []f32Row{
		{M: map[float32]int32{}},
		{M: map[float32]int32{}},
		{M: map[float32]int32{1.5: 1}},
		{M: map[float32]int32{1.5: 1, 2: 2}},
	})

	type f64Row struct {
		M map[float64]int32 `parquet:"m"`
	}
	assertRoundTrip(t, []f64Row{
		{},
		{M: map[float64]int32{1.5: 1, -2.5: 2}},
	}, []f64Row{
		{M: map[float64]int32{}},
		{M: map[float64]int32{1.5: 1, -2.5: 2}},
	})

	type gk struct {
		A int32  `parquet:"a"`
		B string `parquet:"b"`
	}
	type gRow struct {
		M map[gk]int32 `parquet:"m"`
	}
	assertRoundTrip(t, []gRow{
		{},
		{M: map[gk]int32{}},
		{M: map[gk]int32{{A: 1, B: "x"}: 7}},
		{M: map[gk]int32{{A: 1, B: "a b"}: 8, {A: 2, B: "a"}: 9}},
	}, []gRow{
		{M: map[gk]int32{}},
		{M: map[gk]int32{}},
		{M: map[gk]int32{{A: 1, B: "x"}: 7}},
		{M: map[gk]int32{{A: 1, B: "a b"}: 8, {A: 2, B: "a"}: 9}},
	})

	type flbaRow struct {
		M map[[4]byte]int32 `parquet:"m"`
	}
	assertRoundTrip(t, []flbaRow{
		{},
		{M: map[[4]byte]int32{}},
		{M: map[[4]byte]int32{{1, 2, 3, 4}: 7}},
		{M: map[[4]byte]int32{{0, 0, 0, 0}: 1, {0xff, 0, 0, 1}: 2}},
	}, []flbaRow{
		{M: map[[4]byte]int32{}},
		{M: map[[4]byte]int32{}},
		{M: map[[4]byte]int32{{1, 2, 3, 4}: 7}},
		{M: map[[4]byte]int32{{0, 0, 0, 0}: 1, {0xff, 0, 0, 1}: 2}},
	})

	type i96Row struct {
		M map[deprecated.Int96]int32 `parquet:"m"`
	}
	assertRoundTrip(t, []i96Row{
		{},
		{M: map[deprecated.Int96]int32{}},
		{M: map[deprecated.Int96]int32{{1, 0, 0}: 7}},
		{M: map[deprecated.Int96]int32{{}: 1, {0xffffffff, 0xffffffff, 0xffffffff}: 2}},
	}, []i96Row{
		{M: map[deprecated.Int96]int32{}},
		{M: map[deprecated.Int96]int32{}},
		{M: map[deprecated.Int96]int32{{1, 0, 0}: 7}},
		{M: map[deprecated.Int96]int32{{}: 1, {0xffffffff, 0xffffffff, 0xffffffff}: 2}},
	})
}

// TestReadFixedLenMapKeyAsString covers fixed-length byte array keys that
// panic in reflect.Value.Convert when read into a string key. The string is
// the raw bytes, the same text a BYTE_ARRAY key already produces.
func TestReadFixedLenMapKeyAsString(t *testing.T) {
	uuidBytes := []byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	tests := []struct {
		name   string
		key    Node
		raw    [][]byte
		absent string
	}{
		{
			name: "plain",
			key:  Leaf(FixedLenByteArrayType(4)),
			raw: [][]byte{
				{0, 0, 0, 0},
				{1, 2, 3, 4},
				{0xff, 0x00, 0x00, 0x00},
				{0xff, 0xff, 0xff, 0xff},
			},
			absent: "00000000",
		},
		{
			name:   "plain one byte",
			key:    Leaf(FixedLenByteArrayType(1)),
			raw:    [][]byte{{0xff}, {0x00}, {0x41}},
			absent: "ff",
		},
		{
			name:   "uuid",
			key:    UUID(),
			raw:    [][]byte{make([]byte, 16), uuidBytes},
			absent: "00112233-4455-6677-8899-aabbccddeeff",
		},
		{
			name: "float16",
			key:  Leaf(float16Type{}),
			raw: [][]byte{
				{0x00, 0x00},
				{0x00, 0x3c}, // binary16 1.0; the key is the bytes, not "1"
				{0xff, 0xff},
			},
			absent: "1",
		},
		{
			name: "interval",
			key:  IntervalNode(),
			raw: [][]byte{
				{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0},
				make([]byte, 12),
			},
		},
		{
			name: "decimal",
			key:  Decimal(0, 9, FixedLenByteArrayType(4)),
			raw: [][]byte{
				{0x00, 0x00, 0x00, 0x01},
				{0xff, 0xff, 0xff, 0xff},
				{0x00, 0x00, 0x00, 0x00},
			},
			absent: "1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			keys := make([]Value, len(test.raw))
			want := make(map[string]any, len(test.raw))
			for i, raw := range test.raw {
				keys[i] = FixedLenByteArrayValue(append([]byte(nil), raw...))
				want[string(raw)] = int32(i + 1)
			}
			if test.absent != "" {
				if _, ok := want[test.absent]; ok {
					t.Fatalf("fixture %q is also the raw bytes", test.absent)
				}
			}
			assertStringKeyedMapRead(t, test.key, keys, want)
			if test.absent != "" {
				if _, ok := want[test.absent]; ok {
					t.Fatalf("key %q replaced the raw bytes", test.absent)
				}
			}
		})
	}
}

// TestReadInt96MapKeyAsString covers INT96 keys, which panic in
// reflect.Value.Convert. The string is the decimal text of Value.String.
func TestReadInt96MapKeyAsString(t *testing.T) {
	keys := []deprecated.Int96{
		{},
		{1, 0, 0},
		{0xffffffff, 0, 0},
		{0, 1, 0},
		{0, 0, 1},
		{0, 0, 0x80000000},
		{0xffffffff, 0xffffffff, 0xffffffff},
	}
	text := []string{
		"0",
		"1",
		"4294967295",
		"4294967296",
		"18446744073709551616",
		"-39614081257132168796771975168",
		"-1",
	}
	values := make([]Value, len(keys))
	want := make(map[string]any, len(keys))
	for i, key := range keys {
		if key.String() != text[i] || Int96Value(key).String() != text[i] {
			t.Fatalf("INT96 %v string %q Value.String %q, want %q", key, key.String(), Int96Value(key).String(), text[i])
		}
		values[i] = Int96Value(key)
		want[text[i]] = int32(i + 1)
	}
	assertStringKeyedMapRead(t, Leaf(Int96Type), values, want)
}

// TestReadRepeatedFixedAndInt96MapKey checks that a repeated key keeps the
// later value, for both the raw-byte string and the INT96 decimal string.
func TestReadRepeatedFixedAndInt96MapKey(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			t.Run("fixed", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(FixedLenByteArrayType(2)), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value,
					[]Value{
						FixedLenByteArrayValue([]byte{0x00, 0xff}),
						FixedLenByteArrayValue([]byte{0x01, 0x02}),
						FixedLenByteArrayValue([]byte{0x00, 0xff}),
					},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3)},
				)
				want := []any{map[string]any{"m": map[string]any{"\x00\xff": int32(3), "\x01\x02": int32(2)}}}
				assertAnyMaps(t, root, []Row{row}, want)
			})
			t.Run("int96", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(Int96Type), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value,
					[]Value{
						Int96Value(deprecated.Int96{1, 0, 0}),
						Int96Value(deprecated.Int96{}),
						Int96Value(deprecated.Int96{1, 0, 0}),
					},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3)},
				)
				want := []any{map[string]any{"m": map[string]any{"1": int32(3), "0": int32(2)}}}
				assertAnyMaps(t, root, []Row{row}, want)
			})
		})
	}
}

func TestReadFixedLenMapKeyWithListValue(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			root := Group{"m": readMapNode(group, Leaf(FixedLenByteArrayType(4)), List(Int(32)))}
			schema := NewSchema("schema", root)
			key := mustLeaf(t, schema, "m", group, "key")
			elem := mustLeaf(t, schema, "m", group, "value", "list", "element")
			empty := levelRow(schema, 0)
			one := Row{
				FixedLenByteArrayValue([]byte{1, 2, 3, 4}).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(10).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
			}
			many := Row{
				FixedLenByteArrayValue([]byte{1, 2, 3, 4}).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				FixedLenByteArrayValue([]byte{5, 6, 7, 8}).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(10).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
				Int32Value(11).Level(elem.MaxRepetitionLevel, elem.MaxDefinitionLevel, elem.ColumnIndex),
				Int32Value(12).Level(1, elem.MaxDefinitionLevel, elem.ColumnIndex),
			}
			k1, k2 := string([]byte{1, 2, 3, 4}), string([]byte{5, 6, 7, 8})
			want := []any{
				map[string]any{"m": map[string]any{}},
				map[string]any{"m": map[string]any{k1: []any{int32(10)}}},
				map[string]any{"m": map[string]any{
					k1: []any{int32(10), int32(11)},
					k2: []any{int32(12)},
				}},
			}
			assertAnyMaps(t, root, nil, nil)
			assertAnyMaps(t, root, []Row{empty, one, many}, want)

			f := writeTestFile(t, root, []Row{many})
			type listRow struct {
				M map[string][]int32 `parquet:"m"`
			}
			got := readWithFileSchema[listRow](t, f)
			wantTyped := map[string][]int32{k1: {10, 11}, k2: {12}}
			if len(got) != 1 || !reflect.DeepEqual(got[0].M, wantTyped) {
				t.Fatalf("map[string][]int32 = %#v, want %#v", got, wantTyped)
			}
		})
	}
}

func TestReadMismatchedMapKey(t *testing.T) {
	stringKeys := []Value{
		ByteArrayValue([]byte("a")),
		ByteArrayValue([]byte("bb")),
		ByteArrayValue(nil),
	}
	intKeys := []Value{Int32Value(0), Int32Value(-1), Int32Value(1114112)}
	boolKeys := []Value{BooleanValue(false), BooleanValue(true)}
	floatKeys := []Value{DoubleValue(0), DoubleValue(math.Copysign(0, -1)), DoubleValue(math.NaN())}
	flbaKeys := []Value{
		FixedLenByteArrayValue([]byte{1, 2, 3, 4}),
		FixedLenByteArrayValue([]byte{0, 0, 0, 0}),
	}
	int96Keys := []Value{
		Int96Value(deprecated.Int96{}),
		Int96Value(deprecated.Int96{1, 0, 0}),
	}
	boolEmpty := boolMapRow{M: map[bool]int32{}}
	f64Empty := f64MapRow{M: map[float64]int32{}}
	i32Empty := i32MapRow{M: map[int32]int32{}}
	i64Empty := i64MapRow{M: map[int64]int32{}}

	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{"string into bool", func(t *testing.T) {
			assertLeafMapKeyError[boolMapRow](t, String(), stringKeys, errMapKeyType, boolEmpty)
		}},
		{"string into int32", func(t *testing.T) {
			assertLeafMapKeyError[i32MapRow](t, String(), stringKeys, errMapKeyType, i32Empty)
		}},
		{"string into float64", func(t *testing.T) {
			assertLeafMapKeyError[f64MapRow](t, String(), stringKeys, errMapKeyType, f64Empty)
		}},
		{"int32 into bool", func(t *testing.T) {
			assertLeafMapKeyError[boolMapRow](t, Int(32), intKeys, errMapKeyType, boolEmpty)
		}},
		{"bool into int32", func(t *testing.T) {
			assertLeafMapKeyError[i32MapRow](t, Leaf(BooleanType), boolKeys, errMapKeyType, i32Empty)
		}},
		{"float64 into bool", func(t *testing.T) {
			assertLeafMapKeyError[boolMapRow](t, Leaf(DoubleType), floatKeys, errMapKeyType, boolEmpty)
		}},
		{"fixed len into int32", func(t *testing.T) {
			assertLeafMapKeyError[i32MapRow](t, Leaf(FixedLenByteArrayType(4)), flbaKeys, errMapKeyType, i32Empty)
		}},
		{"int96 into bool", func(t *testing.T) {
			assertLeafMapKeyError[boolMapRow](t, Leaf(Int96Type), int96Keys, errMapKeyType, boolEmpty)
		}},
		{"int96 into int64", func(t *testing.T) {
			assertLeafMapKeyError[i64MapRow](t, Leaf(Int96Type), int96Keys, errMapKeyType, i64Empty)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, test.run)
	}
}

func TestReadGroupMapKeyIntoScalarMap(t *testing.T) {
	t.Run("bool", func(t *testing.T) {
		assertGroupMapKeyError[boolMapRow](t, boolMapRow{M: map[bool]int32{}})
	})
	t.Run("float64", func(t *testing.T) {
		assertGroupMapKeyError[f64MapRow](t, f64MapRow{M: map[float64]int32{}})
	})
	t.Run("int32", func(t *testing.T) {
		assertGroupMapKeyError[i32MapRow](t, i32MapRow{M: map[int32]int32{}})
	})
}

func TestReadGroupMapKeyWithListValue(t *testing.T) {
	keyNode := Group{"a": Int(32), "b": String()}
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			root := Group{"m": readMapNode(group, keyNode, List(Int(32)))}
			schema := NewSchema("schema", root)
			a := mustLeaf(t, schema, "m", group, "key", "a")
			b := mustLeaf(t, schema, "m", group, "key", "b")
			elem := mustLeaf(t, schema, "m", group, "value", "list", "element")
			one := Row{
				Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
				ByteArrayValue([]byte("x")).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
				Int32Value(7).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
			}
			empty := boolListRow{M: map[bool][]int32{}}
			assertTypedMapKeyError[boolListRow](t, root, []Row{levelRow(schema, 0), one}, errMapKeyType, empty, true)
			assertTypedMapKeyError[boolListRow](t, root, []Row{one}, errMapKeyType, empty, false)
		})
	}
}

// TestReadConvertibleMapKeyUnchanged locks conversions that already succeed.
// Widening a number and reading an INT96 into its underlying array must keep
// the same values.
func TestReadConvertibleMapKeyUnchanged(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			t.Run("int32 to int64", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Int(32), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				one := mapEntryRow(key, value, []Value{Int32Value(0)}, []Value{Int32Value(10)})
				many := mapEntryRow(key, value,
					[]Value{Int32Value(0), Int32Value(-1), Int32Value(1114112), Int32Value(65)},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3), Int32Value(4)},
				)
				type row struct {
					M map[int64]int32 `parquet:"m"`
				}
				want := []row{
					{M: map[int64]int32{}},
					{M: map[int64]int32{0: 10}},
					{M: map[int64]int32{0: 1, -1: 2, 1114112: 3, 65: 4}},
				}
				assertTypedMaps(t, root, []Row{levelRow(schema, 0), one, many}, want)
			})

			t.Run("float32 to float64", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(FloatType), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{FloatValue(1.5), FloatValue(-2.5)},
					[]Value{Int32Value(1), Int32Value(2)},
				)
				type row struct {
					M map[float64]int32 `parquet:"m"`
				}
				want := []row{{M: map[float64]int32{1.5: 1, -2.5: 2}}}
				assertTypedMaps(t, root, []Row{many}, want)
			})

			t.Run("int96 to array", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(Int96Type), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{
						Int96Value(deprecated.Int96{}),
						Int96Value(deprecated.Int96{1, 0, 0}),
						Int96Value(deprecated.Int96{0, 0, 0x80000000}),
					},
					[]Value{Int32Value(1), Int32Value(2), Int32Value(3)},
				)
				type row struct {
					M map[[3]uint32]int32 `parquet:"m"`
				}
				want := []row{{M: map[[3]uint32]int32{
					{}:                 1,
					{1, 0, 0}:          2,
					{0, 0, 0x80000000}: 3,
				}}}
				assertTypedMaps(t, root, []Row{many}, want)
			})

			t.Run("fixed len to array", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(FixedLenByteArrayType(4)), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				many := mapEntryRow(key, value,
					[]Value{
						FixedLenByteArrayValue([]byte{1, 2, 3, 4}),
						FixedLenByteArrayValue([]byte{0, 0, 0, 0}),
					},
					[]Value{Int32Value(7), Int32Value(8)},
				)
				type row struct {
					M map[[4]byte]int32 `parquet:"m"`
				}
				want := []row{{M: map[[4]byte]int32{{1, 2, 3, 4}: 7, {}: 8}}}
				assertTypedMaps(t, root, []Row{many}, want)
			})
		})
	}
}

type boolMapRow struct {
	M map[bool]int32 `parquet:"m"`
}

type f64MapRow struct {
	M map[float64]int32 `parquet:"m"`
}

type i32MapRow struct {
	M map[int32]int32 `parquet:"m"`
}

type i64MapRow struct {
	M map[int64]int32 `parquet:"m"`
}

type boolListRow struct {
	M map[bool][]int32 `parquet:"m"`
}

func assertStringKeyedMapRead(t *testing.T, key Node, keys []Value, want map[string]any) {
	t.Helper()
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			for _, optional := range []bool{false, true} {
				t.Run(fmt.Sprintf("optional=%t", optional), func(t *testing.T) {
					node := readMapNode(group, key, Int(32))
					if optional {
						node = Optional(node)
					}
					root := Group{"m": node}
					schema := NewSchema("schema", root)
					leaf := mustLeaf(t, schema, "m", group, "key")
					value := mustLeaf(t, schema, "m", group, "value")
					vals := make([]Value, len(keys))
					for i := range vals {
						vals[i] = Int32Value(int32(i + 1))
					}
					present := mapEntryRow(leaf, value, keys, vals)
					one := mapEntryRow(leaf, value, keys[:1], vals[:1])
					oneWant := map[string]any{}
					for k, v := range want {
						if v.(int32) == 1 {
							oneWant[k] = v
						}
					}
					rows := []Row{levelRow(schema, 0), one, present}
					got := []any{
						map[string]any{"m": map[string]any{}},
						map[string]any{"m": oneWant},
						map[string]any{"m": want},
					}
					if optional {
						rows = append([]Row{levelRow(schema, 0), levelRow(schema, 1)}, rows[1:]...)
						got = append([]any{
							map[string]any{"m": nil},
							map[string]any{"m": map[string]any{}},
						}, got[1:]...)
					}
					assertAnyMaps(t, root, nil, nil)
					assertAnyMaps(t, root, rows, got)

					f := writeTestFile(t, root, rows[len(rows)-1:])
					type plain struct {
						M map[string]int32 `parquet:"m"`
					}
					plainGot := readWithFileSchema[plain](t, f)
					if len(plainGot) != 1 || !reflect.DeepEqual(plainGot[0].M, int32Map(want)) {
						t.Fatalf("map[string]int32 = %#v, want %#v", plainGot, int32Map(want))
					}
					type named struct {
						M map[mapKeyString]int32 `parquet:"m"`
					}
					namedGot := readWithFileSchema[named](t, f)
					if len(namedGot) != 1 || !reflect.DeepEqual(namedGot[0].M, namedMap(want)) {
						t.Fatalf("named string key = %#v, want %#v", namedGot, namedMap(want))
					}
				})
			}
		})
	}
}

func assertLeafMapKeyError[T any](t *testing.T, key Node, keys []Value, sentinel error, empty T) {
	t.Helper()
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			for _, optional := range []bool{false, true} {
				t.Run(fmt.Sprintf("optional=%t", optional), func(t *testing.T) {
					node := readMapNode(group, key, Int(32))
					if optional {
						node = Optional(node)
					}
					root := Group{"m": node}
					schema := NewSchema("schema", root)
					leaf := mustLeaf(t, schema, "m", group, "key")
					value := mustLeaf(t, schema, "m", group, "value")
					vals := make([]Value, len(keys))
					for i := range vals {
						vals[i] = Int32Value(int32(i + 1))
					}
					one := mapEntryRow(leaf, value, keys[:1], vals[:1])
					many := mapEntryRow(leaf, value, keys, vals)
					emptyRow := levelRow(schema, 0)
					if optional {
						f := writeTestFile(t, root, []Row{levelRow(schema, 0)})
						got := readWithFileSchema[T](t, f)
						var zero T
						if len(got) != 1 || !reflect.DeepEqual(got[0], zero) {
							t.Fatalf("null optional = %#v, want zero", got)
						}
						emptyRow = levelRow(schema, 1)
					}
					assertTypedMapKeyError(t, root, []Row{one}, sentinel, empty, false)
					assertTypedMapKeyError(t, root, []Row{many}, sentinel, empty, false)
					assertTypedMapKeyError(t, root, []Row{emptyRow, one}, sentinel, empty, true)

					f := writeTestFile(t, root, nil)
					r := NewGenericReader[T](bytes.NewReader(fileBytes(t, f)), f.Schema())
					t.Cleanup(func() { r.Close() })
					n, err := r.Read(make([]T, 1))
					if n != 0 || !errors.Is(err, io.EOF) {
						t.Fatalf("zero rows n=%d err=%v", n, err)
					}
				})
			}
		})
	}
}

func assertGroupMapKeyError[T any](t *testing.T, empty T) {
	t.Helper()
	keyNode := Group{"a": Int(32), "b": String()}
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			root := Group{"m": readMapNode(group, keyNode, Int(32))}
			schema := NewSchema("schema", root)
			a := mustLeaf(t, schema, "m", group, "key", "a")
			b := mustLeaf(t, schema, "m", group, "key", "b")
			value := mustLeaf(t, schema, "m", group, "value")
			emptyRow := levelRow(schema, 0)
			one := Row{
				Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
				ByteArrayValue([]byte("x")).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
				Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			}
			many := Row{
				Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
				Int32Value(2).Level(1, a.MaxDefinitionLevel, a.ColumnIndex),
				ByteArrayValue([]byte("a b")).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
				ByteArrayValue([]byte("a")).Level(1, b.MaxDefinitionLevel, b.ColumnIndex),
				Int32Value(8).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				Int32Value(9).Level(1, value.MaxDefinitionLevel, value.ColumnIndex),
			}
			assertTypedMapKeyError(t, root, []Row{one}, errMapKeyType, empty, false)
			assertTypedMapKeyError(t, root, []Row{many}, errMapKeyType, empty, false)
			assertTypedMapKeyError(t, root, []Row{emptyRow, one}, errMapKeyType, empty, true)

			f := writeTestFile(t, root, nil)
			r := NewGenericReader[T](bytes.NewReader(fileBytes(t, f)), f.Schema())
			t.Cleanup(func() { r.Close() })
			n, err := r.Read(make([]T, 1))
			if n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("zero rows n=%d err=%v", n, err)
			}

			opt := Group{"m": Optional(readMapNode(group, keyNode, Int(32)))}
			optSchema := NewSchema("schema", opt)
			nullFile := writeTestFile(t, opt, []Row{levelRow(optSchema, 0)})
			nullGot := readWithFileSchema[T](t, nullFile)
			var zero T
			if len(nullGot) != 1 || !reflect.DeepEqual(nullGot[0], zero) {
				t.Fatalf("null optional = %#v, want zero", nullGot)
			}
			emptyFile := writeTestFile(t, opt, []Row{levelRow(optSchema, 1)})
			emptyGot := readWithFileSchema[T](t, emptyFile)
			if len(emptyGot) != 1 || !reflect.DeepEqual(emptyGot[0], empty) {
				t.Fatalf("empty optional = %#v, want %#v", emptyGot, empty)
			}
		})
	}
}

func assertTypedMapKeyError[T any](t *testing.T, root Node, rows []Row, sentinel error, first T, wantFirst bool) {
	t.Helper()
	f := writeTestFile(t, root, rows)
	data := fileBytes(t, f)
	r := NewGenericReader[T](bytes.NewReader(data), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]T, len(rows))
	n, err := r.Read(buf)
	if !errors.Is(err, sentinel) {
		t.Fatalf("Read n=%d err=%v, want %v", n, err, sentinel)
	}
	if wantFirst {
		if n != 1 || !reflect.DeepEqual(buf[0], first) {
			t.Fatalf("Read n=%d first=%#v err=%v, want %#v and %v", n, buf[0], err, first, sentinel)
		}
	} else if n != 0 {
		t.Fatalf("Read n=%d, want 0 when the first row fails", n)
	}
	raw := readMapShapeRows(t, data)
	saw := false
	for i, row := range raw {
		var v T
		err := f.Schema().Reconstruct(&v, row.Clone())
		if errors.Is(err, sentinel) {
			saw = true
			continue
		}
		if err != nil {
			t.Fatalf("Reconstruct row %d: %v", i, err)
		}
		if wantFirst && i == 0 && !reflect.DeepEqual(v, first) {
			t.Fatalf("Reconstruct row 0 = %#v, want %#v", v, first)
		}
	}
	if !saw {
		t.Fatal("Reconstruct succeeded for every row")
	}
}

func assertTypedMaps[T any](t *testing.T, root Node, rows []Row, want []T) {
	t.Helper()
	f := writeTestFile(t, root, nil)
	if got := readWithFileSchema[T](t, f); len(got) != 0 {
		t.Fatalf("zero rows %#v", got)
	}
	f = writeTestFile(t, root, rows)
	got := readWithFileSchema[T](t, f)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
	data := fileBytes(t, f)
	raw := readMapShapeRows(t, data)
	if len(raw) != len(want) {
		t.Fatalf("ReadRows = %d, want %d", len(raw), len(want))
	}
	for i, row := range raw {
		var v T
		if err := f.Schema().Reconstruct(&v, row.Clone()); err != nil {
			t.Fatalf("Reconstruct row %d: %v", i, err)
		}
		if !reflect.DeepEqual(v, want[i]) {
			t.Fatalf("Reconstruct row %d = %#v, want %#v", i, v, want[i])
		}
	}
}

type mapKeyString string

func readMapNode(group string, key, value Node) Node {
	fields := Group{"key": Required(key)}
	if value != nil {
		fields["value"] = value
	}
	return mapNode{Group{group: Repeated(fields)}}
}

func levelRow(schema *Schema, def int) Row {
	cols := schema.Columns()
	row := make(Row, len(cols))
	for i := range row {
		row[i] = NullValue().Level(0, def, i)
	}
	return row
}

func mapEntryRow(key, value LeafColumn, keys, vals []Value) Row {
	row := make(Row, 0, len(keys)+len(vals))
	for i, v := range keys {
		rep := 0
		if i > 0 {
			rep = 1
		}
		row = append(row, v.Level(rep, key.MaxDefinitionLevel, key.ColumnIndex))
	}
	for i, v := range vals {
		rep := 0
		if i > 0 {
			rep = 1
		}
		// A value that already carries a definition level is a null. Keep that
		// level and only fill the column index and repetition.
		if v.IsNull() {
			row = append(row, v.Level(rep, v.DefinitionLevel(), value.ColumnIndex))
			continue
		}
		row = append(row, v.Level(rep, value.MaxDefinitionLevel, value.ColumnIndex))
	}
	return row
}

//go:fix inline
func i32ptr(v int32) *int32 { return new(v) }

func int32Map(m map[string]any) map[string]int32 {
	out := make(map[string]int32, len(m))
	for k, v := range m {
		out[k] = v.(int32)
	}
	return out
}

func namedMap(m map[string]any) map[mapKeyString]int32 {
	out := make(map[mapKeyString]int32, len(m))
	for k, v := range m {
		out[mapKeyString(k)] = v.(int32)
	}
	return out
}

func assertAnyMaps(t *testing.T, root Node, rows []Row, want []any) {
	t.Helper()
	f := writeTestFile(t, root, rows)
	data := fileBytes(t, f)
	if len(rows) == 0 {
		if got := readGenericRows(t, data); len(got) != 0 {
			t.Fatalf("zero rows generic = %#v", got)
		}
		if got := readClassicRows(t, data); len(got) != 0 {
			t.Fatalf("zero rows reader = %#v", got)
		}
		r := NewGenericReader[map[string]any](bytes.NewReader(data), f.Schema())
		t.Cleanup(func() { r.Close() })
		n, err := r.Read(make([]map[string]any, 1))
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("zero rows map[string]any n=%d err=%v", n, err)
		}
		return
	}
	got := readGenericRows(t, data)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NewGenericReader[any] = %#v, want %#v", got, want)
	}
	if classic := readClassicRows(t, data); !reflect.DeepEqual(classic, want) {
		t.Fatalf("Reader.Read = %#v, want %#v", classic, want)
	}
	r := NewGenericReader[map[string]any](bytes.NewReader(data), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]map[string]any, len(want))
	n, err := r.Read(buf)
	if n != len(want) || (err != nil && !errors.Is(err, io.EOF)) || !reflect.DeepEqual(buf[:n], anyToMaps(want)) {
		t.Fatalf("NewGenericReader[map[string]any] n=%d err=%v got %#v, want %#v", n, err, buf[:n], want)
	}
	raw := readMapShapeRows(t, data)
	if len(raw) != len(want) {
		t.Fatalf("ReadRows = %d, want %d", len(raw), len(want))
	}
	for i, row := range raw {
		var v any
		if err := f.Schema().Reconstruct(&v, row.Clone()); err != nil {
			t.Fatalf("Reconstruct row %d: %v", i, err)
		}
		if !reflect.DeepEqual(v, want[i]) {
			t.Fatalf("Reconstruct row %d = %#v, want %#v", i, v, want[i])
		}
	}
}

func anyToMaps(rows []any) []map[string]any {
	out := make([]map[string]any, len(rows))
	for i, row := range rows {
		out[i] = row.(map[string]any)
	}
	return out
}

func assertMapKeyError(t *testing.T, root Node, rows []Row, sentinel error) {
	t.Helper()
	f := writeTestFile(t, root, rows)
	data := fileBytes(t, f)
	r := NewGenericReader[map[string]any](bytes.NewReader(data), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]map[string]any, len(rows))
	n, err := r.Read(buf)
	if !errors.Is(err, sentinel) {
		t.Fatalf("Read n=%d err=%v, want %v", n, err, sentinel)
	}
	// A row with no keys is returned. The row whose key cannot be converted is not.
	if len(rows) > 1 {
		if n != 1 || !reflect.DeepEqual(buf[0], map[string]any{"m": map[string]any{}}) {
			t.Fatalf("Read n=%d first=%#v err=%v, want the empty map and %v", n, buf[0], err, sentinel)
		}
	} else if n != 0 {
		t.Fatalf("Read n=%d, want 0 when the first row fails", n)
	}
	raw := readMapShapeRows(t, data)
	saw := false
	for i, row := range raw {
		var v any
		err := f.Schema().Reconstruct(&v, row.Clone())
		if errors.Is(err, sentinel) {
			saw = true
			continue
		}
		if err != nil {
			t.Fatalf("Reconstruct row %d: %v", i, err)
		}
	}
	if !saw {
		t.Fatal("Reconstruct succeeded for every row")
	}
}

func readWithFileSchema[T any](t *testing.T, f *File) []T {
	t.Helper()
	r := NewGenericReader[T](bytes.NewReader(fileBytes(t, f)), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]T, 8)
	n, err := r.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read: n=%d err=%v", n, err)
	}
	if n == len(buf) {
		t.Fatal("row buffer filled")
	}
	return append([]T(nil), buf[:n]...)
}

func assertKeyOnlyMapError[T any](t *testing.T, root Node, rows []Row) {
	t.Helper()
	f := writeTestFile(t, root, rows)
	data := fileBytes(t, f)
	r := NewGenericReader[T](bytes.NewReader(data), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]T, len(rows))
	n, err := r.Read(buf)
	if n != 0 || !errors.Is(err, errKeyOnlyMap) {
		t.Fatalf("%T Read n=%d err=%v, want %v", *new(T), n, err, errKeyOnlyMap)
	}
	raw := readMapShapeRows(t, data)
	if len(raw) != len(rows) {
		t.Fatalf("ReadRows = %d, want %d", len(raw), len(rows))
	}
	var zero T
	if err := f.Schema().Reconstruct(&zero, raw[0].Clone()); !errors.Is(err, errKeyOnlyMap) {
		t.Fatalf("Reconstruct err=%v, want %v", err, errKeyOnlyMap)
	}
}

func assertRoundTrip[T any](t *testing.T, in, want []T) {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[T](&buf)
	if _, err := w.Write(in); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := Read[T](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip %#v, want %#v", got, want)
	}
	if len(in) == 0 {
		return
	}
	// Zero rows of the same type leave the reader at EOF.
	empty, err := Read[T](bytes.NewReader(writeTyped(t, []T{})), int64(len(writeTyped(t, []T{}))))
	if err != nil || len(empty) != 0 {
		t.Fatalf("zero rows %#v err=%v", empty, err)
	}
}

func TestReadOptionalValueMapKey(t *testing.T) {
	uuidBytes := []byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	tests := []struct {
		name string
		key  Node
		keys []Value
		text []string
	}{
		{
			name: "string",
			key:  String(),
			keys: []Value{ByteArrayValue([]byte("ab")), ByteArrayValue([]byte{0xff, 0x00})},
			text: []string{"ab", "\xff\x00"},
		},
		{
			name: "int32",
			key:  Int(32),
			keys: []Value{Int32Value(65), Int32Value(0), Int32Value(-1)},
			text: []string{"65", "0", "-1"},
		},
		{
			name: "bool",
			key:  Leaf(BooleanType),
			keys: []Value{BooleanValue(false), BooleanValue(true)},
			text: []string{"false", "true"},
		},
		{
			name: "float",
			key:  Leaf(FloatType),
			keys: []Value{FloatValue(1.5), FloatValue(float32(math.Copysign(0, -1)))},
			text: []string{"1.5", "-0"},
		},
		{
			name: "fixed",
			key:  Leaf(FixedLenByteArrayType(4)),
			keys: []Value{FixedLenByteArrayValue([]byte{1, 2, 3, 4}), FixedLenByteArrayValue([]byte{0, 0, 0, 0})},
			text: []string{string([]byte{1, 2, 3, 4}), string([]byte{0, 0, 0, 0})},
		},
		{
			name: "uuid",
			key:  UUID(),
			keys: []Value{FixedLenByteArrayValue(uuidBytes), FixedLenByteArrayValue(make([]byte, 16))},
			text: []string{string(uuidBytes), string(make([]byte, 16))},
		},
		{
			name: "int96",
			key:  Leaf(Int96Type),
			keys: []Value{Int96Value(deprecated.Int96{1, 0, 0}), Int96Value(deprecated.Int96{})},
			text: []string{"1", "0"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, group := range []string{"key_value", "entries"} {
				t.Run(group, func(t *testing.T) {
					root := Group{"m": readMapNode(group, test.key, Optional(Int(32)))}
					schema := NewSchema("schema", root)
					key := mustLeaf(t, schema, "m", group, "key")
					value := mustLeaf(t, schema, "m", group, "value")
					vals := make([]Value, len(test.keys))
					want := make(map[string]int32, len(test.keys))
					for i := range test.keys {
						vals[i] = Int32Value(int32(i + 1))
						want[test.text[i]] = int32(i + 1)
					}
					present := mapEntryRow(key, value, test.keys, vals)
					one := mapEntryRow(key, value, test.keys[:1], vals[:1])
					nullVals := make([]Value, len(test.keys))
					nullWant := make(map[string]int32, len(test.keys))
					for i := range test.keys {
						nullVals[i] = NullValue().Level(0, value.MaxDefinitionLevel-1, 0)
						nullWant[test.text[i]] = 0
					}
					nulls := mapEntryRow(key, value, test.keys, nullVals)
					mixedVals := []Value{
						Int32Value(9),
						NullValue().Level(0, value.MaxDefinitionLevel-1, 0),
					}
					mixed := mapEntryRow(key, value, test.keys[:2], mixedVals)
					mixedWant := map[string]int32{test.text[0]: 9, test.text[1]: 0}

					type row struct {
						M map[string]int32 `parquet:"m"`
					}
					assertTypedMaps(t, root, []Row{
						levelRow(schema, 0),
						one,
						present,
						nulls,
						mixed,
					}, []row{
						{M: map[string]int32{}},
						{M: map[string]int32{test.text[0]: 1}},
						{M: want},
						{M: nullWant},
						{M: mixedWant},
					})
				})
			}
		})
	}

	t.Run("date key stays time", func(t *testing.T) {
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, Date(), Optional(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value, []Value{Int32Value(1)}, []Value{Int32Value(7)})
				type timeRow struct {
					M map[time.Time]int32 `parquet:"m"`
				}
				want := time.Unix(86400, 0).UTC()
				assertTypedMaps(t, root, []Row{levelRow(schema, 0), row}, []timeRow{
					{M: map[time.Time]int32{}},
					{M: map[time.Time]int32{want: 7}},
				})
			})
		}
	})

	t.Run("int32 key widens", func(t *testing.T) {
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, Int(32), Optional(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value,
					[]Value{Int32Value(65), Int32Value(-1)},
					[]Value{Int32Value(7), NullValue().Level(0, value.MaxDefinitionLevel-1, 0)},
				)
				type wideRow struct {
					M map[int64]int32 `parquet:"m"`
				}
				assertTypedMaps(t, root, []Row{row}, []wideRow{{M: map[int64]int32{65: 7, -1: 0}}})
			})
		}
	})

	t.Run("uuid key stays uuid", func(t *testing.T) {
		id := uuid.UUID{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, UUID(), Optional(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value, []Value{FixedLenByteArrayValue(id[:])}, []Value{Int32Value(7)})
				type uuidRow struct {
					M map[uuid.UUID]int32 `parquet:"m"`
				}
				assertTypedMaps(t, root, []Row{row}, []uuidRow{{M: map[uuid.UUID]int32{id: 7}}})
			})
		}
	})

}

func TestReadOptionalValueSpecialMapKey(t *testing.T) {
	t.Run("pointer string", func(t *testing.T) {
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, String(), Optional(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value, []Value{ByteArrayValue([]byte("ab"))}, []Value{Int32Value(7)})
				type ptrRow struct {
					M map[*string]int32 `parquet:"m"`
				}
				got := readWithFileSchema[ptrRow](t, writeTestFile(t, root, []Row{row}))
				if len(got) != 1 || len(got[0].M) != 1 {
					t.Fatalf("map[*string]int32 = %#v", got)
				}
				for k, v := range got[0].M {
					if k == nil || *k != "ab" || v != 7 {
						t.Fatalf("key=%v value=%d", k, v)
					}
				}
			})
		}
	})

	t.Run("pointer time", func(t *testing.T) {
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, Date(), Optional(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value, []Value{Int32Value(1)}, []Value{Int32Value(7)})
				type ptrRow struct {
					M map[*time.Time]int32 `parquet:"m"`
				}
				got := readWithFileSchema[ptrRow](t, writeTestFile(t, root, []Row{row}))
				want := time.Unix(86400, 0).UTC()
				if len(got) != 1 || len(got[0].M) != 1 {
					t.Fatalf("map[*time.Time]int32 = %#v", got)
				}
				for k, v := range got[0].M {
					if k == nil || !k.Equal(want) || v != 7 {
						t.Fatalf("key=%v value=%d, want %v", k, v, want)
					}
				}
			})
		}
	})

	t.Run("json struct", func(t *testing.T) {
		type jsonKey struct {
			A int32 `json:"a"`
		}
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, JSON(), Optional(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(key, value,
					[]Value{ByteArrayValue([]byte(`{"a":4}`))},
					[]Value{Int32Value(7)},
				)
				type jsonRow struct {
					M map[jsonKey]int32 `parquet:"m"`
				}
				assertTypedMaps(t, root, []Row{row}, []jsonRow{{M: map[jsonKey]int32{{A: 4}: 7}}})
			})
		}
	})

	t.Run("fixed pointer", func(t *testing.T) {
		key := [4]byte{1, 2, 3, 4}
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(FixedLenByteArrayType(4)), Optional(Int(32)))}
				schema := NewSchema("schema", root)
				leaf := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				row := mapEntryRow(leaf, value,
					[]Value{FixedLenByteArrayValue(key[:])},
					[]Value{Int32Value(7)},
				)
				type ptrRow struct {
					M map[*[4]byte]int32 `parquet:"m"`
				}
				got := readWithFileSchema[ptrRow](t, writeTestFile(t, root, []Row{row}))
				if len(got) != 1 || len(got[0].M) != 1 {
					t.Fatalf("%#v", got)
				}
				for k, v := range got[0].M {
					if k == nil || *k != key || v != 7 {
						t.Fatalf("key=%v value=%d", k, v)
					}
				}
			})
		}
	})

	t.Run("group struct", func(t *testing.T) {
		type gk struct {
			A int32  `parquet:"a"`
			B string `parquet:"b"`
		}
		keyNode := Group{"a": Int(32), "b": String()}
		for _, group := range []string{"key_value", "entries"} {
			t.Run(group, func(t *testing.T) {
				root := Group{"m": readMapNode(group, keyNode, Optional(Int(32)))}
				schema := NewSchema("schema", root)
				a := mustLeaf(t, schema, "m", group, "key", "a")
				b := mustLeaf(t, schema, "m", group, "key", "b")
				value := mustLeaf(t, schema, "m", group, "value")
				row := Row{
					Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
					ByteArrayValue([]byte("x")).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
					Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				}
				type gRow struct {
					M map[gk]int32 `parquet:"m"`
				}
				assertTypedMaps(t, root, []Row{row}, []gRow{{M: map[gk]int32{{A: 1, B: "x"}: 7}}})
			})
		}
	})
}

func TestReadJSONMapKeyMatchesMain(t *testing.T) {
	// An optional non-pointer value decodes a JSON key into the destination.
	// A required value keeps the schema key, so these file schemas are not in
	// this table: main does not decode those bytes as numbers.
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group+"/optional", func(t *testing.T) {
			assertJSONMapKey(t, group, true, []string{"65", "7"}, map[int16]int32{65: 7, 7: 0})
			assertJSONMapKey(t, group, true, []string{"65", "7"}, map[int32]int32{65: 7, 7: 0})
			assertJSONMapKey(t, group, true, []string{"65", "7"}, map[int64]int32{65: 7, 7: 0})
			assertJSONMapKey(t, group, true, []string{"65", "7"}, map[uint64]int32{65: 7, 7: 0})
			assertJSONMapKey(t, group, true, []string{"1.5", "2"}, map[float64]int32{1.5: 7, 2: 0})
			assertJSONMapKey(t, group, true, []string{"true", "false"}, map[bool]int32{true: 7, false: 0})
		})
	}
}

func TestReadPointerMapKeyMatchesMain(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			assertPointerStringKey(t, group, true)
			assertPointerTimeKey(t, group, true, Date(), Int32Value(1), time.Unix(86400, 0).UTC())
			assertPointerTimeKey(t, group, true, Timestamp(Millisecond), Int64Value(1000), time.UnixMilli(1000).UTC())
			assertPointerFixedKey(t, group, true)
		})
	}
}

func TestReadMismatchedOptionalValueNoPanic(t *testing.T) {
	keyNode := Group{"a": Int(32), "b": String()}
	cases := []struct {
		name string
		key  Node
		keys []Value
		run  func(*testing.T, Node, []Row)
	}{
		{
			name: "group into bool",
			key:  keyNode,
			run: func(t *testing.T, root Node, rows []Row) {
				assertTypedMapKeyError(t, root, rows, errMapKeyType, boolMapRow{M: map[bool]int32{}}, false)
			},
		},
		{
			name: "int32 into bool",
			key:  Int(32),
			keys: []Value{Int32Value(1), Int32Value(0)},
			run: func(t *testing.T, root Node, rows []Row) {
				assertTypedMapKeyError(t, root, rows, errMapKeyType, boolMapRow{M: map[bool]int32{}}, false)
			},
		},
		{
			name: "string into bool",
			key:  String(),
			keys: []Value{ByteArrayValue([]byte("a")), ByteArrayValue([]byte("b"))},
			run: func(t *testing.T, root Node, rows []Row) {
				assertTypedMapKeyError(t, root, rows, errMapKeyType, boolMapRow{M: map[bool]int32{}}, false)
			},
		},
		{
			name: "int96 into bool",
			key:  Leaf(Int96Type),
			keys: []Value{Int96Value(deprecated.Int96{1, 0, 0})},
			run: func(t *testing.T, root Node, rows []Row) {
				assertTypedMapKeyError(t, root, rows, errMapKeyType, boolMapRow{M: map[bool]int32{}}, false)
			},
		},
		{
			name: "fixed into int32",
			key:  Leaf(FixedLenByteArrayType(4)),
			keys: []Value{FixedLenByteArrayValue([]byte{1, 2, 3, 4})},
			run: func(t *testing.T, root Node, rows []Row) {
				assertTypedMapKeyError(t, root, rows, errMapKeyType, i32MapRow{M: map[int32]int32{}}, false)
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			for _, group := range []string{"key_value", "entries"} {
				t.Run(group, func(t *testing.T) {
					root := Group{"m": readMapNode(group, test.key, Optional(Int(32)))}
					schema := NewSchema("schema", root)
					if test.name == "group into bool" {
						a := mustLeaf(t, schema, "m", group, "key", "a")
						b := mustLeaf(t, schema, "m", group, "key", "b")
						value := mustLeaf(t, schema, "m", group, "value")
						one := Row{
							Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
							ByteArrayValue([]byte("x")).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
							Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
						}
						empty := boolMapRow{M: map[bool]int32{}}
						assertTypedMapKeyError(t, root, []Row{one}, errMapKeyType, empty, false)
						assertTypedMapKeyError(t, root, []Row{levelRow(schema, 0), one}, errMapKeyType, empty, true)
						return
					}
					key := mustLeaf(t, schema, "m", group, "key")
					value := mustLeaf(t, schema, "m", group, "value")
					vals := make([]Value, len(test.keys))
					for i := range vals {
						vals[i] = Int32Value(int32(i + 1))
					}
					one := mapEntryRow(key, value, test.keys[:1], vals[:1])
					test.run(t, root, []Row{one})
				})
			}
		})
	}
}

func TestJSONKeyMismatchedValueNoPanic(t *testing.T) {
	// These JSON texts do not decode as int32. Main returns that decode error.
	// A number or JSON null does decode, and the mismatched string value then
	// panics on main as well.
	texts := []string{"true", "false", `"ab"`, `{"a":1}`, "1.5", "[1]"}
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			root := Group{"m": readMapNode(group, JSON(), Optional(String()))}
			schema := NewSchema("schema", root)
			key := mustLeaf(t, schema, "m", group, "key")
			value := mustLeaf(t, schema, "m", group, "value")
			type row struct {
				M map[int32]*int32 `parquet:"m"`
			}
			for _, text := range texts {
				present := mapEntryRow(key, value,
					[]Value{ByteArrayValue([]byte(text))},
					[]Value{ByteArrayValue([]byte("zz"))},
				)
				func() {
					defer func() {
						if rec := recover(); rec != nil {
							t.Errorf("%s panic: %v", text, rec)
						}
					}()
					f := writeTestFile(t, root, []Row{present})
					r := NewGenericReader[row](bytes.NewReader(fileBytes(t, f)), f.Schema())
					t.Cleanup(func() { r.Close() })
					n, err := r.Read(make([]row, 1))
					if err == nil {
						t.Errorf("%s read n=%d, want an error", text, n)
					}
				}()
			}
			// Zero rows and an empty map do not hit the bad value.
			f := writeTestFile(t, root, nil)
			r := NewGenericReader[row](bytes.NewReader(fileBytes(t, f)), f.Schema())
			t.Cleanup(func() { r.Close() })
			n, err := r.Read(make([]row, 1))
			if n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("zero rows n=%d err=%v", n, err)
			}
		})
	}
}

func assertJSONMapKey[K comparable](t *testing.T, group string, optional bool, texts []string, want map[K]int32) {
	t.Helper()
	valueNode := Node(Int(32))
	if optional {
		valueNode = Optional(valueNode)
	}
	root := Group{"m": readMapNode(group, JSON(), valueNode)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	value := mustLeaf(t, schema, "m", group, "value")
	keys := make([]Value, len(texts))
	vals := make([]Value, len(texts))
	for i, text := range texts {
		keys[i] = ByteArrayValue([]byte(text))
		if optional && i == len(texts)-1 {
			vals[i] = NullValue().Level(0, value.MaxDefinitionLevel-1, 0)
			continue
		}
		vals[i] = Int32Value(int32(7 + i))
	}
	type row struct {
		M map[K]int32 `parquet:"m"`
	}
	empty := writeTestFile(t, root, nil)
	if got := readWithFileSchema[row](t, empty); len(got) != 0 {
		t.Fatalf("zero rows %#v", got)
	}
	present := mapEntryRow(key, value, keys, vals)
	got := readWithFileSchema[row](t, writeTestFile(t, root, []Row{levelRow(schema, 0), present}))
	wantRows := []row{{M: map[K]int32{}}, {M: want}}
	if !reflect.DeepEqual(got, wantRows) {
		t.Fatalf("%s optional=%t got %#v, want %#v", group, optional, got, wantRows)
	}
}

func assertPointerStringKey(t *testing.T, group string, optional bool) {
	t.Helper()
	valueNode := Node(Int(32))
	if optional {
		valueNode = Optional(valueNode)
	}
	root := Group{"m": readMapNode(group, String(), valueNode)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	value := mustLeaf(t, schema, "m", group, "value")
	row := mapEntryRow(key, value, []Value{ByteArrayValue([]byte("ab"))}, []Value{Int32Value(7)})
	type ptrRow struct {
		M map[*string]int32 `parquet:"m"`
	}
	got := readWithFileSchema[ptrRow](t, writeTestFile(t, root, []Row{row}))
	if len(got) != 1 || len(got[0].M) != 1 {
		t.Fatalf("%#v", got)
	}
	for k, v := range got[0].M {
		if k == nil || *k != "ab" || v != 7 {
			t.Fatalf("key=%v value=%d", k, v)
		}
	}
}

func assertPointerTimeKey(t *testing.T, group string, optional bool, keyNode Node, keyValue Value, want time.Time) {
	t.Helper()
	valueNode := Node(Int(32))
	if optional {
		valueNode = Optional(valueNode)
	}
	root := Group{"m": readMapNode(group, keyNode, valueNode)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	value := mustLeaf(t, schema, "m", group, "value")
	row := mapEntryRow(key, value, []Value{keyValue}, []Value{Int32Value(7)})
	type ptrRow struct {
		M map[*time.Time]int32 `parquet:"m"`
	}
	got := readWithFileSchema[ptrRow](t, writeTestFile(t, root, []Row{row}))
	if len(got) != 1 || len(got[0].M) != 1 {
		t.Fatalf("%#v", got)
	}
	for k, v := range got[0].M {
		if k == nil || !k.Equal(want) || v != 7 {
			t.Fatalf("key=%v value=%d, want %v", k, v, want)
		}
	}
}

func assertPointerFixedKey(t *testing.T, group string, optional bool) {
	t.Helper()
	key := [4]byte{1, 2, 3, 4}
	valueNode := Node(Int(32))
	if optional {
		valueNode = Optional(valueNode)
	}
	root := Group{"m": readMapNode(group, Leaf(FixedLenByteArrayType(4)), valueNode)}
	schema := NewSchema("schema", root)
	leaf := mustLeaf(t, schema, "m", group, "key")
	value := mustLeaf(t, schema, "m", group, "value")
	row := mapEntryRow(leaf, value, []Value{FixedLenByteArrayValue(key[:])}, []Value{Int32Value(7)})
	type ptrRow struct {
		M map[*[4]byte]int32 `parquet:"m"`
	}
	got := readWithFileSchema[ptrRow](t, writeTestFile(t, root, []Row{row}))
	if len(got) != 1 || len(got[0].M) != 1 {
		t.Fatalf("%#v", got)
	}
	for k, v := range got[0].M {
		if k == nil || *k != key || v != 7 {
			t.Fatalf("key=%v value=%d", k, v)
		}
	}
}

// TestReadMapAssignableUnchanged locks reads that already succeed next to the
// shapes that used to panic in reflect. File-schema reconstruction and a Go
// schema read are both recorded, including where those two disagree.
func TestReadMapAssignableUnchanged(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			type arrayRow struct {
				M map[[4]byte]int32 `parquet:"m"`
			}
			for _, spec := range []struct {
				name    string
				key     Node
				raw     []byte
				fileKey [4]byte
				goKey   [4]byte
				goErr   string
			}{
				{name: "string4", key: String(), raw: []byte("abcd"), fileKey: [4]byte{'a', 'b', 'c', 'd'}, goKey: [4]byte{0xab, 0xcd}},
				{name: "string5", key: String(), raw: []byte("abcde"), fileKey: [4]byte{'a', 'b', 'c', 'd'}, goErr: "odd length hex string"},
				{name: "bytes4", key: Leaf(ByteArrayType), raw: []byte("abcd"), fileKey: [4]byte{'a', 'b', 'c', 'd'}, goKey: [4]byte{'a', 'b', 'c', 'd'}},
				{name: "bytes2", key: Leaf(ByteArrayType), raw: []byte("ab"), goKey: [4]byte{'a', 'b'}},
				{name: "bytes0", key: Leaf(ByteArrayType), raw: []byte{}, goKey: [4]byte{}},
			} {
				t.Run(spec.name, func(t *testing.T) {
					root := Group{"m": readMapNode(group, spec.key, Int(32))}
					schema := NewSchema("schema", root)
					key := mustLeaf(t, schema, "m", group, "key")
					value := mustLeaf(t, schema, "m", group, "value")
					row := mapEntryRow(key, value, []Value{ByteArrayValue(spec.raw)}, []Value{Int32Value(7)})
					f := writeTestFile(t, root, []Row{row})
					data := fileBytes(t, f)
					if spec.name != "bytes2" && spec.name != "bytes0" {
						want := []arrayRow{{M: map[[4]byte]int32{spec.fileKey: 7}}}
						assertTypedMaps(t, root, []Row{row}, want)
					}
					// A Go schema always names the repeated group key_value.
					// An entries file does not match that schema, so the read
					// is an empty map. key_value keeps the converted key.
					wantGo := []arrayRow{{M: map[[4]byte]int32{}}}
					wantErr := ""
					if group == "key_value" {
						wantGo = []arrayRow{{M: map[[4]byte]int32{spec.goKey: 7}}}
						wantErr = spec.goErr
					}
					got, err := readGoRows[arrayRow](t, data)
					if wantErr != "" {
						if err == nil || !strings.Contains(err.Error(), wantErr) {
							t.Fatalf("go schema err=%v, want %s", err, wantErr)
						}
					} else if err != nil || !reflect.DeepEqual(got, wantGo) {
						t.Fatalf("go schema got %#v err=%v, want %#v", got, err, wantGo)
					}
					classic, err := readClassicAll[arrayRow](t, data)
					if wantErr != "" {
						if err == nil || !strings.Contains(err.Error(), wantErr) {
							t.Fatalf("Reader.Read err=%v, want %s", err, wantErr)
						}
					} else if err != nil || !reflect.DeepEqual(classic, wantGo) {
						t.Fatalf("Reader.Read got %#v err=%v, want %#v", classic, err, wantGo)
					}
				})
			}

			root := Group{"m": readMapNode(group, Leaf(ByteArrayType), Int(32))}
			schema := NewSchema("schema", root)
			key := mustLeaf(t, schema, "m", group, "key")
			value := mustLeaf(t, schema, "m", group, "value")
			present := mapEntryRow(key, value, []Value{ByteArrayValue([]byte("ab"))}, []Value{Int32Value(7)})
			type anyRow struct {
				M map[any]int32 `parquet:"m"`
			}
			if group == "key_value" {
				data := fileBytes(t, writeTestFile(t, root, []Row{present}))
				if got, err := readGoRows[anyRow](t, data); err != nil || !reflect.DeepEqual(got, []anyRow{{M: map[any]int32{struct{}{}: 7}}}) {
					t.Fatalf("map[any] byte array go schema %#v err=%v", got, err)
				}
				if got, err := readClassicAll[anyRow](t, data); err != nil || !reflect.DeepEqual(got, []anyRow{{M: map[any]int32{struct{}{}: 7}}}) {
					t.Fatalf("map[any] byte array Reader.Read %#v err=%v", got, err)
				}
			}

			gkey := Group{"a": Int(32), "b": Int(32)}
			root = Group{"m": readMapNode(group, gkey, Int(32))}
			schema = NewSchema("schema", root)
			a := mustLeaf(t, schema, "m", group, "key", "a")
			b := mustLeaf(t, schema, "m", group, "key", "b")
			value = mustLeaf(t, schema, "m", group, "value")
			present = Row{
				Int32Value(1).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
				Int32Value(2).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
				Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			}
			f := writeTestFile(t, root, []Row{present})
			raw := readMapShapeRows(t, fileBytes(t, f))
			var gotAny anyRow
			if err := f.Schema().Reconstruct(&gotAny, raw[0].Clone()); err != nil || len(gotAny.M) != 1 {
				t.Fatalf("comparable group key %#v err=%v", gotAny, err)
			}
			for k, v := range gotAny.M {
				rv := reflect.ValueOf(k)
				if rv.Field(0).Int() != 1 || rv.Field(1).Int() != 2 || v != 7 {
					t.Fatalf("key=%#v value=%d", k, v)
				}
			}
			if group == "key_value" {
				if got, err := readGoRows[anyRow](t, fileBytes(t, f)); err != nil || !reflect.DeepEqual(got, []anyRow{{M: map[any]int32{struct{}{}: 7}}}) {
					t.Fatalf("comparable group go schema %#v err=%v", got, err)
				}
			}

			root = Group{"m": readMapNode(group, String(), nil)}
			schema = NewSchema("schema", root)
			key = mustLeaf(t, schema, "m", group, "key")
			type sliceRow struct {
				M []int32 `parquet:"m"`
			}
			empty := writeTestFile(t, root, []Row{levelRow(schema, 0)})
			if got := readWithFileSchema[sliceRow](t, empty); !reflect.DeepEqual(got, []sliceRow{{M: []int32{}}}) {
				t.Fatalf("empty key-only slice %#v", got)
			}
			if group == "key_value" {
				dataRow := Row{
					ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					ByteArrayValue([]byte("b")).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
				}
				data := fileBytes(t, writeTestFile(t, root, []Row{dataRow}))
				if got, err := readGoRows[sliceRow](t, data); err != nil || !reflect.DeepEqual(got, []sliceRow{{M: []int32{}}}) {
					t.Fatalf("key-only go schema %#v err=%v", got, err)
				}
				if got, err := readClassicAll[sliceRow](t, data); err != nil || !reflect.DeepEqual(got, []sliceRow{{M: []int32{}}}) {
					t.Fatalf("key-only Reader.Read %#v err=%v", got, err)
				}

				root = Group{"m": readMapNode(group, String(), Int(32))}
				schema = NewSchema("schema", root)
				key = mustLeaf(t, schema, "m", group, "key")
				value = mustLeaf(t, schema, "m", group, "value")
				ptrRows := []Row{
					levelRow(schema, 0),
					mapEntryRow(key, value, []Value{ByteArrayValue([]byte("a"))}, []Value{Int32Value(9)}),
				}
				type ptrRow struct {
					M *map[string]int32 `parquet:"m"`
				}
				data = fileBytes(t, writeTestFile(t, root, ptrRows))
				wantPtr := []ptrRow{{M: &map[string]int32{}}, {M: &map[string]int32{"a": 9}}}
				if got, err := readGoRows[ptrRow](t, data); err != nil || !reflect.DeepEqual(got, wantPtr) {
					t.Fatalf("pointer go schema %#v err=%v", got, err)
				}
				if got, err := readClassicAll[ptrRow](t, data); err != nil || !reflect.DeepEqual(got, wantPtr) {
					t.Fatalf("pointer Reader.Read %#v err=%v", got, err)
				}

				root = Group{"m": readMapNode(group, Timestamp(Nanosecond), Int(32))}
				schema = NewSchema("schema", root)
				key = mustLeaf(t, schema, "m", group, "key")
				value = mustLeaf(t, schema, "m", group, "value")
				present = mapEntryRow(key, value, []Value{Int64Value(0)}, []Value{Int32Value(4)})
				type timeRow struct {
					M map[time.Time]string `parquet:"m"`
				}
				data = fileBytes(t, writeTestFile(t, root, []Row{present}))
				wantTime := []timeRow{{M: map[time.Time]string{time.Unix(0, 0).UTC(): "4"}}}
				if got, err := readGoRows[timeRow](t, data); err != nil || !reflect.DeepEqual(got, wantTime) {
					t.Fatalf("time key go schema %#v err=%v", got, err)
				}
				if got, err := readClassicAll[timeRow](t, data); err != nil || !reflect.DeepEqual(got, wantTime) {
					t.Fatalf("time key Reader.Read %#v err=%v", got, err)
				}
			}
		})
	}
}

func readGoRows[T any](t *testing.T, data []byte) ([]T, error) {
	t.Helper()
	var got []T
	var err error
	assertNoPanic(t, func() {
		r := NewGenericReader[T](bytes.NewReader(data))
		t.Cleanup(func() { r.Close() })
		buf := make([]T, 8)
		var n int
		n, err = r.Read(buf)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		got = append([]T(nil), buf[:n]...)
	})
	return got, err
}

func readClassicAll[T any](t *testing.T, data []byte) ([]T, error) {
	t.Helper()
	var got []T
	var err error
	assertNoPanic(t, func() {
		r := NewReader(bytes.NewReader(data))
		t.Cleanup(func() { r.Close() })
		for {
			var row T
			err = r.Read(&row)
			if errors.Is(err, io.EOF) {
				err = nil
				return
			}
			if err != nil {
				return
			}
			got = append(got, row)
		}
	})
	return got, err
}

func assertNoPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if rec := recover(); rec != nil {
			t.Fatalf("panic: %v", rec)
		}
	}()
	fn()
}

func writeTyped[T any](t *testing.T, rows []T) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewGenericWriter[T](&buf)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
