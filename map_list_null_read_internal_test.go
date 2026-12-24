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

func TestReadMapWithRepeatedNull(t *testing.T) {
	t.Run("struct field", func(t *testing.T) {
		root := Group{"m": Map(String(), Group{
			"n": Repeated(Leaf(NullType)),
			"x": Int(32),
		})}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		n := mustLeaf(t, schema, "m", "key_value", "value", "n")
		x := mustLeaf(t, schema, "m", "key_value", "value", "x")
		row := Row{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			NullValue().Level(0, n.MaxDefinitionLevel, n.ColumnIndex),
			Int32Value(7).Level(0, x.MaxDefinitionLevel, x.ColumnIndex),
		}
		f := writeTestFile(t, root, []Row{row})
		data := fileBytes(t, f)
		for _, got := range []any{
			readGenericRows(t, data)[0],
			readClassicRows(t, data)[0],
			readNullStructMap(t, data)[0],
			readMapField(t, data),
		} {
			ns, xv := repeatedNullStructMap(t, got)
			if len(ns) != 1 || ns[0] != nil || xv != 7 {
				t.Fatalf("got n=%#v x=%d, want n=[nil] x=7 from %#v", ns, xv, got)
			}
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[any](buf, schema)
		value := readGenericRows(t, data)[0]
		if _, err := w.Write([]any{value}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		written := openTestFile(t, buf.Bytes())
		got := make([]Row, 1)
		nread, err := written.RowGroups()[0].Rows().ReadRows(got)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if nread != 1 || len(got[0]) != 3 || string(got[0][0].ByteArray()) != "a" || !got[0][1].IsNull() || got[0][2].Int32() != 7 {
			t.Fatalf("written row = %v, want [a <null> 7]", got[0])
		}
	})

	t.Run("repeated value", func(t *testing.T) {
		root := Group{"m": Map(String(), Repeated(Leaf(NullType)))}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		n := mustLeaf(t, schema, "m", "key_value", "value")
		row := Row{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			NullValue().Level(0, n.MaxDefinitionLevel, n.ColumnIndex),
			NullValue().Level(n.MaxRepetitionLevel, n.MaxDefinitionLevel, n.ColumnIndex),
		}
		want := []any{map[string]any{"m": map[string]any{"a": []any{nil, nil}}}}
		assertAnyMaps(t, root, []Row{row}, want)
	})
}

func repeatedNullStructMap(t *testing.T, row any) ([]any, int32) {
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
	if n.Kind() != reflect.Slice {
		t.Fatalf("repeated NULL field %s, want slice", n.Kind())
	}
	out := make([]any, n.Len())
	for i := range out {
		elem := n.Index(i)
		if elem.Kind() == reflect.Interface && elem.IsNil() {
			continue
		}
		out[i] = elem.Interface()
	}
	return out, int32(x.Int())
}

func fillListGoValue(t *testing.T, listType reflect.Type, values ...int32) reflect.Value {
	t.Helper()
	v := reflect.New(listType).Elem()
	listField := v.Field(0)
	elemType := listField.Type().Elem()
	s := reflect.MakeSlice(listField.Type(), len(values), len(values))
	for i, n := range values {
		elem := reflect.New(elemType).Elem()
		elem.Field(0).SetInt(int64(n))
		s.Index(i).Set(elem)
	}
	listField.Set(s)
	return v
}

func TestMapListStructValue(t *testing.T) {
	t.Run("null key", func(t *testing.T) {
		root := Group{"m": Map(Leaf(NullType), List(Int(32)))}
		schema := NewSchema("schema", root)
		listType := schema.Fields()[0].Fields()[0].Fields()[1].GoType()
		listVal := fillListGoValue(t, listType, 7, 8)
		row := map[string]any{"m": map[any]any{nil: listVal.Interface()}}
		got := schema.Deconstruct(nil, row)
		if len(got) != 3 || !got[0].IsNull() || got[1].Int32() != 7 || got[2].Int32() != 8 {
			t.Fatalf("Deconstruct = %v, want [<null> 7 8]", got)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[any](buf, schema)
		if _, err := w.Write([]any{row}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f := openTestFile(t, buf.Bytes())
		written := make([]Row, 1)
		n, err := f.RowGroups()[0].Rows().ReadRows(written)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if n != 1 || len(written[0]) != 3 || !written[0][0].IsNull() || written[0][1].Int32() != 7 || written[0][2].Int32() != 8 {
			t.Fatalf("written row = %v, want [<null> 7 8]", written[0])
		}

		key := mustLeaf(t, schema, "m", "key_value", "key")
		elem := mustLeaf(t, schema, "m", "key_value", "value", "list", "element")
		src := writeTestFile(t, root, []Row{{
			NullValue().Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int32Value(7).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
			Int32Value(8).Level(elem.MaxRepetitionLevel, elem.MaxDefinitionLevel, elem.ColumnIndex),
		}})
		data := fileBytes(t, src)
		rows := make([]Row, 1)
		if _, err := src.RowGroups()[0].Rows().ReadRows(rows); err != nil && err != io.EOF {
			t.Fatal(err)
		}
		var anyRow any
		if err := schema.Reconstruct(&anyRow, rows[0]); !errors.Is(err, errMapKeyString) {
			t.Fatalf("Reconstruct any err=%v, want %v", err, errMapKeyString)
		}
		r := NewGenericReader[any](bytes.NewReader(data), src.Schema())
		t.Cleanup(func() { r.Close() })
		out := make([]any, 1)
		if n, err := r.Read(out); n != 0 || !errors.Is(err, errMapKeyString) {
			t.Fatalf("GenericReader n=%d err=%v, want %v", n, err, errMapKeyString)
		}

		mapType := reflect.MapOf(reflect.TypeFor[any](), listType)
		dest := reflect.New(reflect.StructOf([]reflect.StructField{{
			Name: "M",
			Type: mapType,
			Tag:  `parquet:"m"`,
		}}))
		if err := schema.Reconstruct(dest.Interface(), rows[0]); !errors.Is(err, errRepeatedDest) {
			t.Fatalf("Reconstruct list struct err=%v, want %v", err, errRepeatedDest)
		}
	})

	t.Run("struct value with null and list", func(t *testing.T) {
		root := Group{"m": Map(String(), Group{
			"n": Leaf(NullType),
			"v": List(Int(32)),
		})}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		n := mustLeaf(t, schema, "m", "key_value", "value", "n")
		elem := mustLeaf(t, schema, "m", "key_value", "value", "v", "list", "element")
		src := writeTestFile(t, root, []Row{{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			NullValue().Level(0, n.MaxDefinitionLevel, n.ColumnIndex),
			Int32Value(7).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
			Int32Value(8).Level(elem.MaxRepetitionLevel, elem.MaxDefinitionLevel, elem.ColumnIndex),
		}})
		data := fileBytes(t, src)
		got := readGenericRows(t, data)[0].(map[string]any)["m"].(map[string]any)["a"].(map[string]any)
		if got["n"] != nil {
			t.Fatalf("n = %#v, want nil", got["n"])
		}
		if !reflect.DeepEqual(got["v"], []any{int32(7), int32(8)}) {
			t.Fatalf("v = %#v, want [7 8]", got["v"])
		}
		classic := readClassicRows(t, data)[0].(map[string]any)["m"].(map[string]any)["a"].(map[string]any)
		if classic["n"] != nil || !reflect.DeepEqual(classic["v"], []any{int32(7), int32(8)}) {
			t.Fatalf("Reader = %#v", classic)
		}

		valueType := schema.Fields()[0].Fields()[0].Fields()[1].GoType()
		entry := reflect.New(valueType).Elem()
		entry.Field(0).Set(reflect.Zero(valueType.Field(0).Type))
		entry.Field(1).Set(fillListGoValue(t, valueType.Field(1).Type, 7, 8))
		m := reflect.MakeMap(reflect.MapOf(reflect.TypeFor[string](), valueType))
		m.SetMapIndex(reflect.ValueOf("a"), entry)
		row := map[string]any{"m": m.Interface()}
		deconstructed := schema.Deconstruct(nil, row)
		if len(deconstructed) != 4 || string(deconstructed[0].ByteArray()) != "a" || !deconstructed[1].IsNull() || deconstructed[2].Int32() != 7 || deconstructed[3].Int32() != 8 {
			t.Fatalf("Deconstruct = %v, want [a <null> 7 8]", deconstructed)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[any](buf, schema)
		if _, err := w.Write([]any{row}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		writtenFile := openTestFile(t, buf.Bytes())
		written := make([]Row, 1)
		nread, err := writtenFile.RowGroups()[0].Rows().ReadRows(written)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if nread != 1 || len(written[0]) != 4 || string(written[0][0].ByteArray()) != "a" || !written[0][1].IsNull() || written[0][2].Int32() != 7 || written[0][3].Int32() != 8 {
			t.Fatalf("written row = %v, want [a <null> 7 8]", written[0])
		}

		rows := make([]Row, 1)
		if _, err := src.RowGroups()[0].Rows().ReadRows(rows); err != nil && err != io.EOF {
			t.Fatal(err)
		}
		var anyRow any
		if err := schema.Reconstruct(&anyRow, rows[0]); err != nil {
			t.Fatal(err)
		}
		listType := valueType.Field(1).Type
		mapType := reflect.MapOf(reflect.TypeFor[string](), reflect.StructOf([]reflect.StructField{
			{Name: "N", Type: reflect.TypeFor[any](), Tag: `parquet:"n"`},
			{Name: "V", Type: listType, Tag: `parquet:"v"`},
		}))
		dest := reflect.New(reflect.StructOf([]reflect.StructField{{
			Name: "M",
			Type: mapType,
			Tag:  `parquet:"m"`,
		}}))
		if err := schema.Reconstruct(dest.Interface(), rows[0]); err != nil {
			t.Fatalf("Reconstruct schema-shaped map value: %v", err)
		}
		reconstructed := dest.Elem().Field(0).MapIndex(reflect.ValueOf("a"))
		if !reconstructed.IsValid() {
			t.Fatal("missing reconstructed map entry")
		}
		listField := reconstructed.Field(1)
		if listField.Kind() != reflect.Struct || listField.NumField() != 1 || listField.Field(0).Len() != 2 {
			t.Fatalf("reconstructed LIST = %#v, want two elements", listField.Interface())
		}
		if listField.Field(0).Index(0).Field(0).Int() != 7 || listField.Field(0).Index(1).Field(0).Int() != 8 {
			t.Fatalf("reconstructed LIST elements = %#v", listField.Interface())
		}
	})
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
