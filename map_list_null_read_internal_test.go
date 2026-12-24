package parquet

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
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

func TestReadMapWithNullKeyAndCollectionValue(t *testing.T) {
	t.Run("list value", func(t *testing.T) {
		root := Group{"m": Map(Leaf(NullType), List(Int(32)))}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		elem := mustLeaf(t, schema, "m", "key_value", "value", "list", "element")
		one := Row{
			NullValue().Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int32Value(7).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
		}
		assertAnyMaps(t, root, []Row{levelRow(schema, 0)}, []any{map[string]any{"m": map[string]any{}}})
		assertMapKeyError(t, root, []Row{one}, errMapKeyString)
	})

	t.Run("map value", func(t *testing.T) {
		root := Group{"m": Map(Leaf(NullType), Map(String(), Int(32)))}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		innerKey := mustLeaf(t, schema, "m", "key_value", "value", "key_value", "key")
		innerValue := mustLeaf(t, schema, "m", "key_value", "value", "key_value", "value")
		one := Row{
			NullValue().Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			ByteArrayValue([]byte("a")).Level(0, innerKey.MaxDefinitionLevel, innerKey.ColumnIndex),
			Int32Value(1).Level(0, innerValue.MaxDefinitionLevel, innerValue.ColumnIndex),
		}
		assertAnyMaps(t, root, []Row{levelRow(schema, 0)}, []any{map[string]any{"m": map[string]any{}}})
		assertMapKeyError(t, root, []Row{one}, errMapKeyString)
	})
}

func TestReadMapWithGroupKeyContainingListAndNullValue(t *testing.T) {
	root := Group{"m": Map(Group{"xs": List(Int(32))}, Leaf(NullType))}
	schema := NewSchema("schema", root)
	elem := mustLeaf(t, schema, "m", "key_value", "key", "xs", "list", "element")
	value := mustLeaf(t, schema, "m", "key_value", "value")
	one := Row{
		Int32Value(1).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
		NullValue().Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
	}
	assertAnyMaps(t, root, []Row{levelRow(schema, 0)}, []any{map[string]any{"m": map[string]any{}}})
	assertMapKeyError(t, root, []Row{one}, errMapKeyString)
}

func TestReadMapWithMalformedListKey(t *testing.T) {
	bad := listNode{Group{"x": Int(32)}}
	nested := listNode{Group{"list": Repeated(Group{"element": bad})}}
	for _, key := range []Node{bad, nested} {
		root := Group{"m": Map(key, Int(32))}
		schema := NewSchema("schema", root)
		// Main read an empty map with a malformed LIST key. Keep that.
		assertAnyMaps(t, root, []Row{levelRow(schema, 0)}, []any{map[string]any{"m": map[string]any{}}})
		leaf := schema.Columns()[0]
		col := mustLeaf(t, schema, leaf...)
		one := Row{
			Int32Value(1).Level(0, col.MaxDefinitionLevel, col.ColumnIndex),
			Int32Value(7).Level(0, mustLeaf(t, schema, schema.Columns()[1]...).MaxDefinitionLevel, 1),
		}
		assertMapReadError(t, root, []Row{one}, "does not match a supported list shape")
	}
}

func TestWriteMapWithNullAndCollection(t *testing.T) {
	root := Group{"m": Map(Leaf(NullType), List(Int(32)))}
	schema := NewSchema("schema", root)
	buf := new(bytes.Buffer)
	w := NewGenericWriter[any](buf, schema)
	row := map[string]any{"m": map[any]any{nil: []int32{7}}}
	if _, err := w.Write([]any{row}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f := openTestFile(t, buf.Bytes())
	key := mustLeaf(t, f.Schema(), "m", "key_value", "key")
	elem := mustLeaf(t, f.Schema(), "m", "key_value", "value", "list", "element")
	if key.Node.Type().LogicalType() == nil || !logicalTypeIs[*format.NullType](key.Node.Type().LogicalType()) {
		t.Fatalf("written key type = %v, want NULL", key.Node.Type())
	}
	got := make([]Row, 1)
	n, err := f.RowGroups()[0].Rows().ReadRows(got)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != 1 || len(got[0]) != 2 || !got[0][0].IsNull() || got[0][1].Int32() != 7 {
		t.Fatalf("written row = %v, want null key and list value 7", got[0])
	}
	_ = elem

	root = Group{"m": Map(Leaf(NullType), Map(String(), Int(32)))}
	schema = NewSchema("schema", root)
	buf.Reset()
	w = NewGenericWriter[any](buf, schema)
	row = map[string]any{"m": map[any]any{nil: map[string]any{"a": int32(1)}}}
	if _, err := w.Write([]any{row}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f = openTestFile(t, buf.Bytes())
	key = mustLeaf(t, f.Schema(), "m", "key_value", "key")
	if key.Node.Type().LogicalType() == nil || !logicalTypeIs[*format.NullType](key.Node.Type().LogicalType()) {
		t.Fatalf("written nested map key type = %v, want NULL", key.Node.Type())
	}
}

func TestReadMapWithStructValueContainingNull(t *testing.T) {
	value := Group{
		"n": Leaf(NullType),
		"x": Int(32),
	}
	check := func(t *testing.T, root Node, row Row) {
		t.Helper()
		f := writeTestFile(t, root, []Row{row})
		data := fileBytes(t, f)
		for _, got := range []any{
			readGenericRows(t, data)[0],
			readNullStructMap(t, data)[0],
			readMapField(t, data),
		} {
			n, x := structMapNullAndInt(t, got)
			if n != nil || x != 7 {
				t.Fatalf("got n=%#v x=%d, want n=nil x=7 from %#v", n, x, got)
			}
		}
	}

	root := Group{"m": Map(String(), value)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", "key_value", "key")
	n := mustLeaf(t, schema, "m", "key_value", "value", "n")
	x := mustLeaf(t, schema, "m", "key_value", "value", "x")
	check(t, root, Row{
		ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
		NullValue().Level(0, n.MaxDefinitionLevel, n.ColumnIndex),
		Int32Value(7).Level(0, x.MaxDefinitionLevel, x.ColumnIndex),
	})

	opt := Group{"m": Map(String(), Optional(value))}
	optSchema := NewSchema("schema", opt)
	okey := mustLeaf(t, optSchema, "m", "key_value", "key")
	on := mustLeaf(t, optSchema, "m", "key_value", "value", "n")
	ox := mustLeaf(t, optSchema, "m", "key_value", "value", "x")
	check(t, opt, Row{
		ByteArrayValue([]byte("a")).Level(0, okey.MaxDefinitionLevel, okey.ColumnIndex),
		NullValue().Level(0, on.MaxDefinitionLevel, on.ColumnIndex),
		Int32Value(7).Level(0, ox.MaxDefinitionLevel, ox.ColumnIndex),
	})

	nested := Group{"m": Map(String(), Group{"inner": value})}
	nestedSchema := NewSchema("schema", nested)
	nkey := mustLeaf(t, nestedSchema, "m", "key_value", "key")
	nn := mustLeaf(t, nestedSchema, "m", "key_value", "value", "inner", "n")
	nx := mustLeaf(t, nestedSchema, "m", "key_value", "value", "inner", "x")
	f := writeTestFile(t, nested, []Row{{
		ByteArrayValue([]byte("a")).Level(0, nkey.MaxDefinitionLevel, nkey.ColumnIndex),
		NullValue().Level(0, nn.MaxDefinitionLevel, nn.ColumnIndex),
		Int32Value(7).Level(0, nx.MaxDefinitionLevel, nx.ColumnIndex),
	}})
	got := readGenericRows(t, fileBytes(t, f))[0].(map[string]any)["m"].(map[string]any)["a"]
	inner := reflect.ValueOf(got).FieldByName("Inner")
	if !inner.IsValid() || inner.FieldByName("N").Interface() != nil || inner.FieldByName("X").Int() != 7 {
		t.Fatalf("nested struct value %#v", got)
	}
}

func readNullStructMap(t *testing.T, data []byte) []map[string]any {
	t.Helper()
	r := NewGenericReader[map[string]any](bytes.NewReader(data), openTestFile(t, data).Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]map[string]any, 2)
	for i := range buf {
		buf[i] = map[string]any{}
	}
	n, err := r.Read(buf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	return buf[:n]
}

func readMapField(t *testing.T, data []byte) map[string]any {
	t.Helper()
	type row struct {
		M map[string]any `parquet:"m"`
	}
	got := readWithFileSchema[row](t, openTestFile(t, data))
	if len(got) != 1 {
		t.Fatalf("rows = %#v", got)
	}
	return map[string]any{"m": got[0].M}
}

func structMapNullAndInt(t *testing.T, row any) (any, int32) {
	t.Helper()
	m := row.(map[string]any)["m"].(map[string]any)["a"]
	v := reflect.ValueOf(m)
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			t.Fatalf("null struct value in %#v", row)
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		t.Fatalf("map value %T, want struct", m)
	}
	n := v.FieldByName("N")
	x := v.FieldByName("X")
	if !n.IsValid() || !x.IsValid() {
		t.Fatalf("struct fields %#v", m)
	}
	var nv any
	if n.Kind() == reflect.Interface && !n.IsNil() {
		nv = n.Interface()
	} else if n.Kind() != reflect.Interface {
		nv = n.Interface()
	}
	return nv, int32(x.Int())
}

func assertMapReadError(t *testing.T, root Node, rows []Row, want string) {
	t.Helper()
	f := writeTestFile(t, root, rows)
	data := fileBytes(t, f)
	r := NewGenericReader[map[string]any](bytes.NewReader(data), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]map[string]any, len(rows))
	n, err := r.Read(buf)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("Read n=%d err=%v, want error containing %q", n, err, want)
	}
	if err == io.EOF {
		t.Fatal("Read returned EOF")
	}
}
