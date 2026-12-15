package parquet

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"
)

// TestMapReadReflectNoPanic covers MAP reads that panic inside reflect on a
// destination the column cannot fill. Both repeated-group names are covered.
// Zero rows never reconstruct. An empty collection is returned when building
// it does not assign a value. A present value returns an error.
func TestMapReadReflectNoPanic(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			for _, test := range mapReflectCases(group) {
				t.Run(test.name, func(t *testing.T) {
					test.run(t)
				})
			}
		})
	}
}

type mapReflectCase struct {
	name string
	run  func(*testing.T)
}

func mapReflectCases(group string) []mapReflectCase {
	return []mapReflectCase{
		{name: "list value into int32", run: func(t *testing.T) {
			root, rows := listMapRows(t, group)
			type row struct {
				M map[string]int32 `parquet:"m"`
			}
			assertMapReflectError[row](t, root, rows, errRepeatedDest, true)
		}},
		{name: "list value into map", run: func(t *testing.T) {
			root, rows := listMapRows(t, group)
			type row struct {
				M map[string]map[string]int32 `parquet:"m"`
			}
			assertMapReflectError[row](t, root, rows, errRepeatedDest, true)
		}},
		{name: "map value into int32", run: func(t *testing.T) {
			root, rows := nestedMapRows(t, group)
			type row struct {
				M map[string]int32 `parquet:"m"`
			}
			assertMapReflectError[row](t, root, rows, errMapDest, true)
		}},
		{name: "map value into []int32", run: func(t *testing.T) {
			root, rows := nestedMapRows(t, group)
			type row struct {
				M map[string][]int32 `parquet:"m"`
			}
			assertMapReflectError[row](t, root, rows, errMapDest, true)
		}},
		{name: "short byte array key", run: func(t *testing.T) {
			root, rows := byteKeyRows(t, group, Leaf(ByteArrayType), [][]byte{{1, 2}, {3}})
			type row struct {
				M map[[4]byte]int32 `parquet:"m"`
			}
			assertMapReflectError[row](t, root, rows, errMapKeyType, true)
		}},
		{name: "short string key", run: func(t *testing.T) {
			root, rows := byteKeyRows(t, group, String(), [][]byte{[]byte("ab"), []byte("c")})
			type row struct {
				M map[[4]byte]int32 `parquet:"m"`
			}
			assertMapReflectError[row](t, root, rows, errMapKeyType, true)
		}},
	}
}

// TestFileSchemaMapKeepsSuccessfulReads covers file-schema reads that succeed.
// The repeated group is key_value or entries, and the map is required or
// optional. Zero rows return EOF. An empty map stays empty. One entry and
// many entries in one row keep the values.
func TestFileSchemaMapKeepsSuccessfulReads(t *testing.T) {
	for _, group := range []string{"key_value", "entries"} {
		t.Run(group, func(t *testing.T) {
			for _, optional := range []bool{false, true} {
				name := "required"
				valueNode := Node(Int(32))
				if optional {
					name = "optional"
					valueNode = Optional(Int(32))
				}
				t.Run(name, func(t *testing.T) {
					if optional {
						assertFileSchemaMap(t, group, String(), valueNode, [][]byte{[]byte("ab")}, []Value{Int32Value(1)}, map[any]int32{"ab": 1})
						assertFileSchemaMap(t, group, String(), valueNode, [][]byte{[]byte("ab"), []byte("cd")}, []Value{
							Int32Value(1),
							NullValue().Level(0, 0, 0),
						}, map[any]int32{"ab": 1, "cd": 0})
						assertFileSchemaMap(t, group, Leaf(ByteArrayType), valueNode, [][]byte{[]byte("abcd")}, []Value{Int32Value(1)}, map[any]int32{"abcd": 1})
					}
					var one, two any = int32(1), int32(2)
					if optional {
						one, two = i32ptr(1), i32ptr(2)
					}
					assertFileSchemaMap(t, group, Leaf(ByteArrayType), valueNode, [][]byte{[]byte("abcd")}, []Value{Int32Value(1)}, map[[4]byte]any{
						{byte('a'), byte('b'), byte('c'), byte('d')}: one,
					})
					assertFileSchemaMap(t, group, Leaf(ByteArrayType), valueNode, [][]byte{[]byte("abcd"), []byte("wxyz")}, []Value{Int32Value(1), Int32Value(2)}, map[[4]byte]any{
						{byte('a'), byte('b'), byte('c'), byte('d')}: one,
						{byte('w'), byte('x'), byte('y'), byte('z')}: two,
					})
				})
			}
		})
	}
}

func assertFileSchemaMap[M any](t *testing.T, group string, keyNode, valueNode Node, keys [][]byte, vals []Value, want M) {
	t.Helper()
	root := Group{"m": readMapNode(group, keyNode, valueNode)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	value := mustLeaf(t, schema, "m", group, "value")
	keyVals := make([]Value, len(keys))
	for i, k := range keys {
		keyVals[i] = ByteArrayValue(k)
	}
	for i, v := range vals {
		if v.IsNull() {
			vals[i] = NullValue().Level(0, value.MaxDefinitionLevel-1, 0)
		}
	}
	type row struct {
		M M `parquet:"m"`
	}
	check := func(rows []Row, wantRows []row) {
		t.Helper()
		f := writeTestFile(t, root, rows)
		data := fileBytes(t, f)
		r := NewGenericReader[row](bytes.NewReader(data), f.Schema())
		t.Cleanup(func() { r.Close() })
		buf := make([]row, len(wantRows)+1)
		n, err := r.Read(buf)
		if n != len(wantRows) || (err != nil && err != io.EOF) || !reflect.DeepEqual(buf[:n], wantRows) {
			t.Fatalf("GenericReader n=%d err=%v got %#v want %#v", n, err, buf[:n], wantRows)
		}
		raw := readMapShapeRows(t, data)
		if len(raw) != len(wantRows) {
			t.Fatalf("rows %d want %d", len(raw), len(wantRows))
		}
		for i := range raw {
			var got row
			if err := f.Schema().Reconstruct(&got, raw[i].Clone()); err != nil {
				t.Fatalf("Reconstruct %d: %v", i, err)
			}
			if !reflect.DeepEqual(got, wantRows[i]) {
				t.Fatalf("Reconstruct %#v want %#v", got, wantRows[i])
			}
		}
	}
	f := writeTestFile(t, root, nil)
	r := NewGenericReader[row](bytes.NewReader(fileBytes(t, f)), f.Schema())
	t.Cleanup(func() { r.Close() })
	n, err := r.Read(make([]row, 1))
	if n != 0 || err != io.EOF {
		t.Fatalf("zero rows n=%d err=%v", n, err)
	}
	emptyMap := reflect.MakeMap(reflect.TypeOf(want)).Interface().(M)
	check([]Row{levelRow(schema, 0)}, []row{{M: emptyMap}})
	many := mapEntryRow(key, value, keyVals, vals)
	check([]Row{many}, []row{{M: want}})
}

// assertMapReflectError checks GenericReader, Reader.Read, and Reconstruct.
// emptyOK means a row with no values is a successful empty destination, and
// the following rows return sentinel. Otherwise every reconstructed row
// returns sentinel. Zero rows are always EOF.
func assertMapReflectError[T any](t *testing.T, root Node, rows []Row, sentinel error, emptyOK bool) {
	t.Helper()
	f := writeTestFile(t, root, nil)
	assertZeroMapRows[T](t, f)

	// One present row, then many values in one row, then empty plus those rows.
	one := rows[:1]
	if emptyOK {
		one = rows[1:2]
	}
	many := rows[len(rows)-1:]
	sets := [][]Row{one, many}
	if emptyOK {
		sets = append(sets, rows)
	}
	for _, set := range sets {
		f = writeTestFile(t, root, set)
		data := fileBytes(t, f)
		assertNoPanic(t, func() {
			r := NewGenericReader[T](bytes.NewReader(data), f.Schema())
			t.Cleanup(func() { r.Close() })
			buf := make([]T, len(set)+1)
			n, err := r.Read(buf)
			if !errors.Is(err, sentinel) {
				t.Fatalf("GenericReader n=%d err=%v, want %v", n, err, sentinel)
			}
			if emptyOK && len(set) > 1 {
				if n != 1 || !emptyCollection(buf[0]) {
					t.Fatalf("GenericReader prefix n=%d %#v, want one empty row", n, buf[:n])
				}
			} else if n != 0 {
				t.Fatalf("GenericReader n=%d, want 0 when the first row fails", n)
			}
		})
		assertNoPanic(t, func() {
			r := NewReader(bytes.NewReader(data))
			t.Cleanup(func() { r.Close() })
			for {
				var row T
				err := r.Read(&row)
				if err == nil || errors.Is(err, io.EOF) {
					if err == nil {
						continue
					}
					return
				}
				return
			}
		})
		raw := readMapShapeRows(t, data)
		saw := false
		for i, row := range raw {
			var v T
			err := func() (err error) {
				defer func() {
					if rec := recover(); rec != nil {
						t.Fatalf("Reconstruct row %d panic: %v", i, rec)
					}
				}()
				return f.Schema().Reconstruct(&v, row.Clone())
			}()
			if errors.Is(err, sentinel) {
				saw = true
				continue
			}
			if err != nil {
				t.Fatalf("Reconstruct row %d: %v", i, err)
			}
			if !emptyOK || !emptyCollection(v) {
				t.Fatalf("Reconstruct row %d = %#v, want %v or empty", i, v, sentinel)
			}
		}
		if !saw {
			t.Fatal("Reconstruct succeeded for every row")
		}
	}

	// A failed read must leave the value buffer pool usable.
	f = writeTestFile(t, root, one)
	data := fileBytes(t, f)
	r := NewGenericReader[T](bytes.NewReader(data), f.Schema())
	_, err := r.Read(make([]T, 1))
	r.Close()
	if !errors.Is(err, sentinel) {
		t.Fatalf("setup read err=%v", err)
	}
	type okRow struct {
		M map[string]int32 `parquet:"m"`
	}
	okRows := []okRow{{M: map[string]int32{"a": 1}}, {M: map[string]int32{}}}
	if got, err := readGoRows[okRow](t, writeTyped(t, okRows)); err != nil || !reflect.DeepEqual(got, okRows) {
		t.Fatalf("read after error %#v err=%v", got, err)
	}
}

func emptyCollection(v any) bool {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Struct || rv.NumField() != 1 {
		return false
	}
	f := rv.Field(0)
	switch f.Kind() {
	case reflect.Map, reflect.Slice:
		return f.Len() == 0
	case reflect.Pointer:
		if f.IsNil() {
			return true
		}
		elem := f.Elem()
		return elem.Kind() == reflect.Map && elem.Len() == 0
	default:
		return f.IsZero()
	}
}

func assertZeroMapRows[T any](t *testing.T, f *File) {
	t.Helper()
	data := fileBytes(t, f)
	assertNoPanic(t, func() {
		r := NewGenericReader[T](bytes.NewReader(data), f.Schema())
		t.Cleanup(func() { r.Close() })
		n, err := r.Read(make([]T, 1))
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("zero rows generic schema n=%d err=%v", n, err)
		}
	})
	got, err := readGoRows[T](t, data)
	if err != nil || len(got) != 0 {
		t.Fatalf("zero rows go schema %#v err=%v", got, err)
	}
	got, err = readClassicAll[T](t, data)
	if err != nil || len(got) != 0 {
		t.Fatalf("zero rows Reader.Read %#v err=%v", got, err)
	}
}

func stringMapRows(t *testing.T, group string, value Node, keys []string, vals []int32) (Node, []Row) {
	t.Helper()
	root := Group{"m": readMapNode(group, String(), value)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	leaf := mustLeaf(t, schema, "m", group, "value")
	oneKey := []Value{ByteArrayValue([]byte(keys[0]))}
	oneVal := []Value{Int32Value(vals[0])}
	manyKey := make([]Value, len(keys))
	manyVal := make([]Value, len(vals))
	for i := range keys {
		manyKey[i] = ByteArrayValue([]byte(keys[i]))
		manyVal[i] = Int32Value(vals[i])
	}
	return root, []Row{
		levelRow(schema, 0),
		mapEntryRow(key, leaf, oneKey, oneVal),
		mapEntryRow(key, leaf, manyKey, manyVal),
	}
}

func listMapRows(t *testing.T, group string) (Node, []Row) {
	t.Helper()
	root := Group{"m": readMapNode(group, String(), List(Int(32)))}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	elem := mustLeaf(t, schema, "m", group, "value", "list", "element")
	one := Row{
		ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
		Int32Value(10).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
	}
	many := Row{
		ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
		ByteArrayValue([]byte("b")).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
		Int32Value(10).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
		Int32Value(11).Level(elem.MaxRepetitionLevel, elem.MaxDefinitionLevel, elem.ColumnIndex),
		Int32Value(12).Level(1, elem.MaxDefinitionLevel, elem.ColumnIndex),
	}
	return root, []Row{levelRow(schema, 0), one, many}
}

func nestedMapRows(t *testing.T, group string) (Node, []Row) {
	t.Helper()
	root := Group{"m": readMapNode(group, String(), Map(String(), Int(32)))}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	innerKey := mustLeaf(t, schema, "m", group, "value", "key_value", "key")
	innerVal := mustLeaf(t, schema, "m", group, "value", "key_value", "value")
	one := Row{
		ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
		ByteArrayValue([]byte("k")).Level(0, innerKey.MaxDefinitionLevel, innerKey.ColumnIndex),
		Int32Value(7).Level(0, innerVal.MaxDefinitionLevel, innerVal.ColumnIndex),
	}
	// Column values stay grouped: every key, then every nested key, then every
	// nested value. Interleaving columns makes Row.Range invent an extra column.
	many := Row{
		ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
		ByteArrayValue([]byte("b")).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
		ByteArrayValue([]byte("k")).Level(0, innerKey.MaxDefinitionLevel, innerKey.ColumnIndex),
		ByteArrayValue([]byte("m")).Level(innerKey.MaxRepetitionLevel, innerKey.MaxDefinitionLevel, innerKey.ColumnIndex),
		ByteArrayValue([]byte("n")).Level(1, innerKey.MaxDefinitionLevel, innerKey.ColumnIndex),
		Int32Value(7).Level(0, innerVal.MaxDefinitionLevel, innerVal.ColumnIndex),
		Int32Value(8).Level(innerVal.MaxRepetitionLevel, innerVal.MaxDefinitionLevel, innerVal.ColumnIndex),
		Int32Value(9).Level(1, innerVal.MaxDefinitionLevel, innerVal.ColumnIndex),
	}
	return root, []Row{levelRow(schema, 0), one, many}
}

func byteKeyRows(t *testing.T, group string, keyNode Node, keys [][]byte) (Node, []Row) {
	t.Helper()
	root := Group{"m": readMapNode(group, keyNode, Int(32))}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	value := mustLeaf(t, schema, "m", group, "value")
	oneK := []Value{ByteArrayValue(keys[0])}
	manyK := make([]Value, len(keys))
	manyV := make([]Value, len(keys))
	for i := range keys {
		manyK[i] = ByteArrayValue(keys[i])
		manyV[i] = Int32Value(int32(i + 1))
	}
	return root, []Row{
		levelRow(schema, 0),
		mapEntryRow(key, value, oneK, []Value{Int32Value(1)}),
		mapEntryRow(key, value, manyK, manyV),
	}
}

func groupKeyRows(t *testing.T, group string, withInt bool) (Node, []Row) {
	t.Helper()
	var keyNode Node
	if withInt {
		keyNode = Group{"a": Leaf(ByteArrayType), "b": Int(32)}
	} else {
		keyNode = Group{"a": Leaf(ByteArrayType)}
	}
	root := Group{"m": readMapNode(group, keyNode, Int(32))}
	schema := NewSchema("schema", root)
	a := mustLeaf(t, schema, "m", group, "key", "a")
	value := mustLeaf(t, schema, "m", group, "value")
	one := Row{
		ByteArrayValue([]byte("x")).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
	}
	many := Row{
		ByteArrayValue([]byte("x")).Level(0, a.MaxDefinitionLevel, a.ColumnIndex),
		ByteArrayValue([]byte("y")).Level(1, a.MaxDefinitionLevel, a.ColumnIndex),
	}
	if withInt {
		b := mustLeaf(t, schema, "m", group, "key", "b")
		one = append(one, Int32Value(1).Level(0, b.MaxDefinitionLevel, b.ColumnIndex))
		many = append(many,
			Int32Value(1).Level(0, b.MaxDefinitionLevel, b.ColumnIndex),
			Int32Value(2).Level(1, b.MaxDefinitionLevel, b.ColumnIndex),
		)
	}
	one = append(one, Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex))
	many = append(many,
		Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
		Int32Value(8).Level(1, value.MaxDefinitionLevel, value.ColumnIndex),
	)
	return root, []Row{levelRow(schema, 0), one, many}
}

func keyOnlyRows(t *testing.T, group string, keyNode Node, keys []Value) (Node, []Row) {
	t.Helper()
	root := Group{"m": readMapNode(group, keyNode, nil)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	one := Row{keys[0].Level(0, key.MaxDefinitionLevel, key.ColumnIndex)}
	many := make(Row, len(keys))
	for i, v := range keys {
		rep := 0
		if i > 0 {
			rep = 1
		}
		many[i] = v.Level(rep, key.MaxDefinitionLevel, key.ColumnIndex)
	}
	return root, []Row{levelRow(schema, 0), one, many}
}

func timeKeyRows(t *testing.T, group string, keyNode, valueNode Node, keyValue, val Value) (Node, []Row) {
	t.Helper()
	root := Group{"m": readMapNode(group, keyNode, valueNode)}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", group, "key")
	value := mustLeaf(t, schema, "m", group, "value")
	one := mapEntryRow(key, value, []Value{keyValue}, []Value{val})
	many := mapEntryRow(key, value,
		[]Value{keyValue, keyValue},
		[]Value{val, val},
	)
	return root, []Row{levelRow(schema, 0), one, many}
}
