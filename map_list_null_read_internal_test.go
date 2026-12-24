package parquet

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

// TestReadMapWithListKeys covers issue 990. A LIST cannot be a Go map key.
// Empty maps still read. A map with entries returns the same conversion
// error as a group key, for a key_value group and for an entries group.
func TestReadMapWithListKeys(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			t.Run("list value", func(t *testing.T) {
				root := Group{"m": readMapNode(group, List(Int(32)), List(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key", "list", "element")
				value := mustLeaf(t, schema, "m", group, "value", "list", "element")
				empty := levelRow(schema, 0)
				one := Row{
					Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(2).Level(key.MaxRepetitionLevel, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(3).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				}
				many := Row{
					Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(2).Level(key.MaxRepetitionLevel, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(4).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(3).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
					Int32Value(5).Level(1, value.MaxDefinitionLevel, value.ColumnIndex),
					Int32Value(6).Level(value.MaxRepetitionLevel, value.MaxDefinitionLevel, value.ColumnIndex),
				}
				assertAnyMaps(t, root, nil, nil)
				assertAnyMaps(t, root, []Row{empty}, []any{map[string]any{"m": map[string]any{}}})
				assertMapKeyError(t, root, []Row{one}, errMapKeyString)
				assertMapKeyError(t, root, []Row{many}, errMapKeyString)
				assertMapKeyError(t, root, []Row{empty, one}, errMapKeyString)

				opt := Group{"m": Optional(readMapNode(group, List(Int(32)), List(Int(32))))}
				optSchema := NewSchema("schema", opt)
				assertAnyMaps(t, opt, []Row{levelRow(optSchema, 0)}, []any{map[string]any{"m": nil}})
				assertAnyMaps(t, opt, []Row{levelRow(optSchema, 1)}, []any{map[string]any{"m": map[string]any{}}})
			})

			t.Run("scalar value", func(t *testing.T) {
				root := Group{"m": readMapNode(group, List(Int(32)), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key", "list", "element")
				value := mustLeaf(t, schema, "m", group, "value")
				empty := levelRow(schema, 0)
				one := Row{
					Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				}
				assertAnyMaps(t, root, []Row{empty}, []any{map[string]any{"m": map[string]any{}}})
				assertMapKeyError(t, root, []Row{one}, errMapKeyString)
			})

			t.Run("nested list key", func(t *testing.T) {
				root := Group{"m": readMapNode(group, List(List(Int(32))), List(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key", "list", "element", "list", "element")
				value := mustLeaf(t, schema, "m", group, "value", "list", "element")
				one := Row{
					Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(2).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				}
				assertAnyMaps(t, root, []Row{levelRow(schema, 0)}, []any{map[string]any{"m": map[string]any{}}})
				assertMapKeyError(t, root, []Row{one}, errMapKeyString)
			})

			t.Run("null value", func(t *testing.T) {
				root := Group{"m": readMapNode(group, List(Int(32)), Leaf(NullType))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key", "list", "element")
				value := mustLeaf(t, schema, "m", group, "value")
				one := Row{
					Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					NullValue().Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				}
				assertAnyMaps(t, root, []Row{levelRow(schema, 0)}, []any{map[string]any{"m": map[string]any{}}})
				assertMapKeyError(t, root, []Row{one}, errMapKeyString)
			})
		})
	}
}

// TestReadMapWithNullValues covers issue 990. A NULL map value used to panic
// in goTypeOfLeaf. Required and optional NULL values read as nil. Empty maps
// and null optional maps still read.
func TestReadMapWithNullValues(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			t.Run("required", func(t *testing.T) {
				root := Group{"m": readMapNode(group, String(), Leaf(NullType))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				empty := levelRow(schema, 0)
				null := NullValue().Level(0, value.MaxDefinitionLevel, 0)
				one := mapEntryRow(key, value,
					[]Value{ByteArrayValue([]byte("k"))},
					[]Value{null},
				)
				many := mapEntryRow(key, value,
					[]Value{ByteArrayValue([]byte("k")), ByteArrayValue([]byte("j"))},
					[]Value{null, null},
				)
				want := []any{
					map[string]any{"m": map[string]any{}},
					map[string]any{"m": map[string]any{"k": nil}},
					map[string]any{"m": map[string]any{"k": nil, "j": nil}},
				}
				assertAnyMaps(t, root, nil, nil)
				assertAnyMaps(t, root, []Row{empty, one, many}, want)
			})

			t.Run("optional", func(t *testing.T) {
				root := Group{"m": readMapNode(group, String(), Optional(Leaf(NullType)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				absent := Row{
					ByteArrayValue([]byte("k")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					NullValue().Level(0, value.MaxDefinitionLevel-1, value.ColumnIndex),
				}
				present := Row{
					ByteArrayValue([]byte("j")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					NullValue().Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				}
				want := []any{
					map[string]any{"m": map[string]any{}},
					map[string]any{"m": map[string]any{"k": nil}},
					map[string]any{"m": map[string]any{"j": nil}},
				}
				assertAnyMaps(t, root, []Row{levelRow(schema, 0), absent, present}, want)

				opt := Group{"m": Optional(readMapNode(group, String(), Optional(Leaf(NullType))))}
				optSchema := NewSchema("schema", opt)
				assertAnyMaps(t, opt, []Row{levelRow(optSchema, 0)}, []any{map[string]any{"m": nil}})
				assertAnyMaps(t, opt, []Row{levelRow(optSchema, 1)}, []any{map[string]any{"m": map[string]any{}}})
			})

			t.Run("list of null", func(t *testing.T) {
				root := Group{"m": readMapNode(group, String(), List(Leaf(NullType)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				elem := mustLeaf(t, schema, "m", group, "value", "list", "element")
				one := Row{
					ByteArrayValue([]byte("k")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					NullValue().Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
					NullValue().Level(elem.MaxRepetitionLevel, elem.MaxDefinitionLevel, elem.ColumnIndex),
				}
				want := []any{
					map[string]any{"m": map[string]any{}},
					map[string]any{"m": map[string]any{"k": []any{nil, nil}}},
				}
				assertAnyMaps(t, root, []Row{levelRow(schema, 0), one}, want)
			})

			t.Run("null key", func(t *testing.T) {
				root := Group{"m": readMapNode(group, Leaf(NullType), Int(32))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", group, "key")
				value := mustLeaf(t, schema, "m", group, "value")
				one := mapEntryRow(key, value,
					[]Value{NullValue().Level(0, key.MaxDefinitionLevel, 0)},
					[]Value{Int32Value(1)},
				)
				assertAnyMaps(t, root, []Row{levelRow(schema, 0)}, []any{map[string]any{"m": map[string]any{}}})
				assertMapKeyError(t, root, []Row{one}, errMapKeyString)
			})
		})
	}
}

func TestNullLeafGoType(t *testing.T) {
	if got := Leaf(NullType).GoType(); got != reflect.TypeFor[any]() {
		t.Fatalf("NULL GoType = %v, want any", got)
	}
	if got := Optional(Leaf(NullType)).GoType(); got != reflect.TypeFor[*any]() {
		t.Fatalf("optional NULL GoType = %v, want *any", got)
	}
	schema := NewSchema("schema", Group{
		"n": Leaf(NullType),
		"o": Optional(Leaf(NullType)),
	})
	if schema.GoType() == nil {
		t.Fatal("schema GoType is nil")
	}
	wrapped := Leaf(logicalNullType{Type: NullType})
	if got := wrapped.GoType(); got != reflect.TypeFor[any]() {
		t.Fatalf("wrapped NULL GoType = %v, want any", got)
	}
	if !logicalTypeIs[*format.NullType](NullType.LogicalType()) {
		t.Fatal("NullType logical type is not NULL")
	}
}

func TestReadStructWithNullFieldUnchanged(t *testing.T) {
	root := Group{
		"a": Int(32),
		"n": Leaf(NullType),
	}
	schema := NewSchema("schema", root)
	row := Row{
		Int32Value(1).Level(0, 0, 0),
		NullValue().Level(0, 0, 1),
	}
	assertAnyMaps(t, root, []Row{row}, []any{map[string]any{"a": int32(1), "n": nil}})
	if schema.GoType() == nil {
		t.Fatal("schema GoType is nil")
	}
}

func TestReadMapWithListKeysTypedError(t *testing.T) {
	root := Group{"m": Map(List(Int(32)), Int(32))}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", "key_value", "key", "list", "element")
	value := mustLeaf(t, schema, "m", "key_value", "value")
	one := Row{
		Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
		Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
	}
	type row struct {
		M map[string]int32 `parquet:"m"`
	}
	f := writeTestFile(t, root, []Row{one})
	r := NewGenericReader[row](bytes.NewReader(fileBytes(t, f)), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]row, 1)
	n, err := r.Read(buf)
	if n != 0 || !errors.Is(err, errMapKeyString) {
		t.Fatalf("typed read n=%d err=%v, want %v", n, err, errMapKeyString)
	}
}
