package parquet

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
)

// datafusionMapEntries is the one-row file from issue 931. The map group is
// named entries, which is what arrow-rs writers emit.
const datafusionMapEntries = "" +
	"UEFSMRUEFRQVJkwVBBUAEgAAKLUv/SAKUQAAAQAAAGEBAAAAYhUAFR4VMCwVBBUQFQYVBgAAKLUv/SAPeQAA" +
	"AgAAAAMCAgAAAAQBAQMCFQQVIBUyTBUEFQASAAAotS/9IBCBAAABAAAAAAAAAAIAAAAAAAAAFQAVHhUwLBUE" +
	"FRAVBhUGAAAotS/9IA95AAACAAAAAwICAAAABAIBAwIZEgIZGAFhGRgBYhUCGRYAGSYCAhkmAAQAGRICGRgI" +
	"AQAAAAAAAAAZGAgCAAAAAAAAABUCGRYAGSYCAhk2AAAEABkcFkoVUhYAABkWBAAZHBbqARVSFgAAABUCGVxI" +
	"DGFycm93X3NjaGVtYRUCADUAGAFtFQIVAkwsAAAANQQYB2VudHJpZXMVBAAVDCUAGANrZXklAEwcAAAAFQQl" +
	"AhgFdmFsdWUAFgIZHBksJgAcFQwZNQAGEBk4AW0HZW50cmllcwNrZXkVDBYEFnAWlAEmSiYIHDYAKAFiGAFh" +
	"EREAGSwVABUQFQIAFQQVABUCADwWBBkmAgIZJgAEAAAWvgMVGha8AhUyACYAHBUEGTUABhAZOAFtB2VudHJp" +
	"ZXMFdmFsdWUVDBYEFnwWoAEm6gEmnAEcGAgCAAAAAAAAABgIAQAAAAAAAAAWACgIAgAAAAAAAAAYCAEAAAAA" +
	"AAAAEREAGSwVABUQFQIAFQQVABUCADwpJgICGTYAAAQAABbYAxUWFu4CFVAAFuwBFgImCBa0AhQAABkcGAxB" +
	"UlJPVzpzY2hlbWEY8AIvLy8vL3d3QkFBQVFBQUFBQUFBS0FBd0FDZ0FKQUFRQUNnQUFBQkFBQUFBQUFRUUFD" +
	"QUFJQUFBQUJBQUlBQUFBQkFBQUFBRUFBQUFFQUFBQWRQLy8veGdBQUFBTUFBQUFBQUFBRWNBQUFBQUJBQUFB" +
	"Q0FBQUFHai8vLytVLy8vL0hBQUFBQXdBQUFBQUFBQU5sQUFBQUFJQUFBQmtBQUFBR0FBQUFJei8vLzhRQUJR" +
	"QUVBQU9BQThBQkFBQUFBZ0FFQUFBQUJnQUFBQWdBQUFBQUFBQkFod0FBQUFJQUF3QUJBQUxBQWdBQUFCQUFB" +
	"QUFBQUFBQVFBQUFBQUZBQUFBZG1Gc2RXVUFBQUFRQUJRQUVBQUFBQThBQkFBQUFBZ0FFQUFBQUJnQUFBQU1B" +
	"QUFBQUFBQUJSQUFBQUFBQUFBQUJBQUVBQVFBQUFBREFBQUFhMlY1QUFjQUFBQmxiblJ5YVdWekFBRUFBQUJ0" +
	"QUFBQQAYGWRhdGFmdXNpb24gdmVyc2lvbiA1NS4yLjAZLBwAABwAAADjAgAAUEFSMQ=="

//go:fix inline
func i64ptr(v int64) *int64 { return new(v) }

// TestReadMapEntryNames covers MAP groups whose repeated group or fields are
// not named key_value/key/value. Readers identify the key and the value by
// position. Writers keep requiring the standard names.
func TestReadMapEntryNames(t *testing.T) {
	t.Run("entries", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"entries": Repeated(Group{
			"key":   String(),
			"value": Optional(Int(64)),
		})}}}
		standard := Group{"m": Map(String(), Optional(Int(64)))}
		rows, want := sampleOptionalMaps(t, root)
		assertSameMapRead(t, standard, root, rows, want)
		assertStructMapEmpty(t, root, rows)
	})

	t.Run("positional fields", func(t *testing.T) {
		// a_val sorts before m_key. The file order is the reverse, so a reader
		// that picks fields by name order treats the value as the key.
		root := Group{"m": mapNode{Group{"entries": Repeated(orderedGroup{
			Group: Group{
				"m_key": String(),
				"a_val": Optional(Int(64)),
			},
			order: []string{"m_key", "a_val"},
		})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "entries", "m_key")
		value := mustLeaf(t, schema, "m", "entries", "a_val")
		if key.ColumnIndex != 0 || value.ColumnIndex != 1 {
			t.Fatalf("column order = key %d value %d, want key first", key.ColumnIndex, value.ColumnIndex)
		}
		rows, want := optionalMapRows(key, value)
		assertMapAny(t, root, rows, want)
		assertStructMapEmpty(t, root, rows)
	})

	t.Run("key name in value position", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"entries": Repeated(orderedGroup{
			Group: Group{
				"zzz": String(),
				"key": Optional(Int(64)),
			},
			order: []string{"zzz", "key"},
		})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "entries", "zzz")
		value := mustLeaf(t, schema, "m", "entries", "key")
		if key.ColumnIndex != 0 || value.ColumnIndex != 1 {
			t.Fatalf("column order = zzz %d key %d, want zzz first", key.ColumnIndex, value.ColumnIndex)
		}
		one := Row{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int64Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
		}
		want := []any{map[string]any{"m": map[string]any{"a": i64ptr(1)}}}
		assertMapAny(t, root, []Row{one}, want)
	})

	t.Run("key only entries", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"entries": Repeated(Group{"key": Int(32)})}}}
		standard := Group{"m": mapNode{Group{"key_value": Repeated(Group{"key": Int(32)})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "entries", "key")
		rows := []Row{
			{},
			{Int32Value(1).Level(0, key.MaxDefinitionLevel, key.ColumnIndex)},
			{
				Int32Value(4).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(5).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(6).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
			},
			{NullValue().Level(0, 0, key.ColumnIndex)},
		}
		// The first row is empty only after the schema's column count is known.
		rows[0] = nullRows(schema, 1)[0]
		want := []any{
			map[string]any{"m": []any{}},
			map[string]any{"m": []any{int32(1)}},
			map[string]any{"m": []any{int32(4), int32(5), int32(6)}},
			map[string]any{"m": []any{}},
		}
		assertSameMapRead(t, standard, root, rows, want)
	})

	t.Run("value field is the key", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"key_value": Repeated(Group{"value": Int(32)})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "value")
		rows := []Row{
			nullRows(schema, 1)[0],
			{Int32Value(4).Level(0, key.MaxDefinitionLevel, key.ColumnIndex)},
		}
		want := []any{
			map[string]any{"m": []any{}},
			map[string]any{"m": []any{int32(4)}},
		}
		assertMapAny(t, root, rows, want)
	})

	t.Run("second field is the value", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"key_value": Repeated(Group{
			"key":   Int(32),
			"other": Int(32),
		})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "key_value", "key")
		value := mustLeaf(t, schema, "m", "key_value", "other")
		if key.ColumnIndex != 0 || value.ColumnIndex != 1 {
			t.Fatalf("column order = key %d other %d", key.ColumnIndex, value.ColumnIndex)
		}
		rows := []Row{
			nullRows(schema, 1)[0],
			{
				Int32Value(7).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(8).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			},
		}
		want := []any{
			map[string]any{"m": map[string]any{}},
			map[string]any{"m": map[string]any{"7": int32(8)}},
		}
		assertMapAny(t, root, rows, want)
	})

	t.Run("key only positional", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"entries": Repeated(Group{"item": Int(32)})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "entries", "item")
		rows := []Row{
			nullRows(schema, 1)[0],
			{Int32Value(9).Level(0, key.MaxDefinitionLevel, key.ColumnIndex)},
		}
		want := []any{
			map[string]any{"m": []any{}},
			map[string]any{"m": []any{int32(9)}},
		}
		assertMapAny(t, root, rows, want)
	})

	// LogicalTypes.md allows a group named map whose fields are not key and value.
	t.Run("spec map str num", func(t *testing.T) {
		root := Group{"m": Optional(mapNode{Group{"map": Repeated(orderedGroup{
			Group: Group{"str": String(), "num": Int(64)},
			order: []string{"str", "num"},
		})}})}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "map", "str")
		value := mustLeaf(t, schema, "m", "map", "num")
		if key.ColumnIndex != 0 || value.ColumnIndex != 1 {
			t.Fatalf("column order = str %d num %d, want str first", key.ColumnIndex, value.ColumnIndex)
		}
		rows := []Row{
			{
				NullValue().Level(0, 0, key.ColumnIndex),
				NullValue().Level(0, 0, value.ColumnIndex),
			},
			{
				NullValue().Level(0, 1, key.ColumnIndex),
				NullValue().Level(0, 1, value.ColumnIndex),
			},
			{
				ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				Int64Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			},
		}
		want := []any{
			map[string]any{"m": nil},
			map[string]any{"m": map[string]any{}},
			map[string]any{"m": map[string]any{"a": int64(1)}},
		}
		assertMapAny(t, root, rows, want)
	})

	t.Run("entries list value", func(t *testing.T) {
		value := Optional(List(Int(32)))
		root := Group{"m": mapNode{Group{"entries": Repeated(Group{
			"key":   String(),
			"value": value,
		})}}}
		standard := Group{"m": Map(String(), value)}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "entries", "key")
		elem := mustLeaf(t, schema, "m", "entries", "value", "list", "element")
		std := NewSchema("schema", standard)
		stdKey := mustLeaf(t, std, "m", "key_value", "key")
		stdElem := mustLeaf(t, std, "m", "key_value", "value", "list", "element")
		if key.ColumnIndex != stdKey.ColumnIndex || elem.ColumnIndex != stdElem.ColumnIndex ||
			key.MaxDefinitionLevel != stdKey.MaxDefinitionLevel || elem.MaxDefinitionLevel != stdElem.MaxDefinitionLevel ||
			elem.MaxRepetitionLevel != stdElem.MaxRepetitionLevel {
			t.Fatalf("entries levels differ from key_value")
		}
		rows := []Row{{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int32Value(1).Level(0, elem.MaxDefinitionLevel, elem.ColumnIndex),
			Int32Value(2).Level(elem.MaxRepetitionLevel, elem.MaxDefinitionLevel, elem.ColumnIndex),
		}, {
			NullValue().Level(0, 0, key.ColumnIndex),
			NullValue().Level(0, 0, elem.ColumnIndex),
		}}
		got := readMapAny(t, root, rows)
		want := readMapAny(t, standard, rows)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("entries %#v, standard %#v", got, want)
		}
		if len(got) != 2 {
			t.Fatalf("got %#v", got)
		}
	})

	t.Run("optional entries", func(t *testing.T) {
		root := Group{"m": Optional(mapNode{Group{"entries": Repeated(Group{
			"key":   String(),
			"value": Optional(Int(64)),
		})}})}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "entries", "key")
		value := mustLeaf(t, schema, "m", "entries", "value")
		if key.MaxDefinitionLevel != 2 || value.MaxDefinitionLevel != 3 {
			t.Fatalf("levels key def=%d value def=%d", key.MaxDefinitionLevel, value.MaxDefinitionLevel)
		}
		rows := []Row{
			{
				NullValue().Level(0, 0, key.ColumnIndex),
				NullValue().Level(0, 0, value.ColumnIndex),
			},
			{
				NullValue().Level(0, 1, key.ColumnIndex),
				NullValue().Level(0, 1, value.ColumnIndex),
			},
			{
				ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				ByteArrayValue([]byte("b")).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
				Int64Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				NullValue().Level(1, key.MaxDefinitionLevel, value.ColumnIndex),
			},
		}
		want := []any{
			map[string]any{"m": nil},
			map[string]any{"m": map[string]any{}},
			map[string]any{"m": map[string]any{"a": i64ptr(1), "b": (*int64)(nil)}},
		}
		assertMapAny(t, root, rows, want)
		assertStructMapEmpty(t, root, rows)
	})

	t.Run("zero rows", func(t *testing.T) {
		for _, root := range []Node{
			Group{"m": mapNode{Group{"entries": Repeated(Group{"key": String(), "value": Optional(Int(64))})}}},
			Group{"m": mapNode{Group{"entries": Repeated(orderedGroup{
				Group: Group{"m_key": String(), "a_val": Optional(Int(64))},
				order: []string{"m_key", "a_val"},
			})}}},
			Group{"m": mapNode{Group{"entries": Repeated(Group{"key": Int(32)})}}},
		} {
			assertMapAny(t, root, nil, nil)
		}
	})

	t.Run("still rejected", func(t *testing.T) {
		for _, root := range []Node{
			// Key is optional.
			Group{"m": mapNode{Group{"entries": Repeated(Group{"key": Optional(Int(32)), "value": Int(32)})}}},
			// Value column is repeated.
			Group{"m": mapNode{Group{"entries": Repeated(Group{"key": Int(32), "value": Repeated(Int(32))})}}},
			// Three fields. Position does not say which one is the value.
			Group{"m": mapNode{Group{"entries": Repeated(Group{"key": Int(32), "value": Int(32), "extra": Int(32)})}}},
			// Canonical names with the value column first. Taking them by
			// position would swap the columns, so the read stays rejected.
			Group{"m": mapNode{Group{"entries": Repeated(orderedGroup{
				Group: Group{"key": String(), "value": Optional(Int(64))},
				order: []string{"value", "key"},
			})}}},
		} {
			assertMapRejected(t, root)
		}
	})
}

func TestReadDataFusionMapEntries(t *testing.T) {
	data, err := base64.StdEncoding.DecodeString(datafusionMapEntries)
	if err != nil {
		t.Fatal(err)
	}
	f := openTestFile(t, data)
	if _, ok := f.Schema().Lookup("m", "entries", "key"); !ok {
		t.Fatalf("schema:\n%s", f.Schema())
	}
	if _, ok := f.Schema().Lookup("m", "key_value", "key"); ok {
		t.Fatal("fixture uses the standard key_value name")
	}
	want := []any{map[string]any{"m": map[string]any{"a": i64ptr(1), "b": i64ptr(2)}}}
	if got := readGenericRows(t, data); !reflect.DeepEqual(got, want) {
		t.Fatalf("generic read = %#v, want %#v", got, want)
	}
	if got := readClassicRows(t, data); !reflect.DeepEqual(got, want) {
		t.Fatalf("reader = %#v, want %#v", got, want)
	}
	r := NewGenericReader[map[string]any](bytes.NewReader(data), f.Schema())
	t.Cleanup(func() { r.Close() })
	buf := make([]map[string]any, 1)
	n, err := r.Read(buf)
	if n != 1 || (err != nil && !errors.Is(err, io.EOF)) || !reflect.DeepEqual(buf[0], want[0]) {
		t.Fatalf("NewGenericReader[map[string]any](file, file.Schema()) n=%d err=%v got %#v", n, err, buf[:n])
	}

	type row struct {
		M map[string]*int64 `parquet:"m"`
	}
	got := readGeneric[row](t, f)
	if len(got) != 1 || len(got[0].M) != 0 || got[0].M == nil {
		t.Fatalf("struct read = %#v, want one empty map", got)
	}
}

func TestReadGroupSchemaIntoMap(t *testing.T) {
	type row struct {
		M map[string]int64 `parquet:"m"`
	}
	var buf bytes.Buffer
	if err := Write(&buf, []row{{M: map[string]int64{"a": 1, "b": 2}}}); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	f := openTestFile(t, data)
	want := map[string]any{"m": map[string]any{"a": int64(1), "b": int64(2)}}

	read := func(dst []map[string]any) {
		t.Helper()
		r := NewGenericReader[map[string]any](bytes.NewReader(data), f.Schema())
		t.Cleanup(func() { r.Close() })
		n, err := r.Read(dst)
		if n != 1 || (err != nil && !errors.Is(err, io.EOF)) || !reflect.DeepEqual(dst[0], want) {
			t.Fatalf("n=%d err=%v got %#v, want %#v", n, err, dst[:n], want)
		}
	}
	read(make([]map[string]any, 1))
	read([]map[string]any{{}})
	read([]map[string]any{{"keep": "no"}})
}

func TestReadEmptyGroupIntoNilMap(t *testing.T) {
	type row struct {
		A  map[string]int64 `parquet:"a"`
		ID int64            `parquet:"id"`
	}
	root := Group{"a": Group{}, "id": Int(64)}
	schema := NewSchema("schema", root)
	id := mustLeaf(t, schema, "id")
	for _, n := range []int{0, 1, 5} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			rows := make([]Row, n)
			for i := range rows {
				rows[i] = Row{Int64Value(int64(i)).Level(0, id.MaxDefinitionLevel, id.ColumnIndex)}
			}
			f := writeTestFile(t, root, rows)
			data := fileBytes(t, f)
			r := NewGenericReader[row](bytes.NewReader(data), f.Schema())
			t.Cleanup(func() { r.Close() })
			got := make([]row, n+1)
			nn, err := r.Read(got)
			if n == 0 {
				if nn != 0 || !errors.Is(err, io.EOF) {
					t.Fatalf("empty file n=%d err=%v", nn, err)
				}
				return
			}
			if nn != n || (err != nil && !errors.Is(err, io.EOF)) {
				t.Fatalf("n=%d err=%v", nn, err)
			}
			for i := range got[:nn] {
				if got[i].A != nil {
					t.Fatalf("row %d A = %#v, want nil", i, got[i].A)
				}
				if got[i].ID != int64(i) {
					t.Fatalf("row %d ID = %d, want %d", i, got[i].ID, i)
				}
			}
		})
	}
}

func TestReadRenamedTemporalAndJSONMap(t *testing.T) {
	day := Int32Value(20000)
	millis := Int64Value(1_700_000_000_000)
	payload := ByteArrayValue([]byte(`{"a":1}`))
	for _, test := range []struct {
		name  string
		value Node
		cell  Value
		null  bool
	}{
		{name: "date", value: Date(), cell: day},
		{name: "timestamp", value: Timestamp(Millisecond), cell: millis},
		{name: "json", value: JSON(), cell: payload},
		{name: "optional date", value: Optional(Date()), cell: day, null: true},
		{name: "optional timestamp", value: Optional(Timestamp(Millisecond)), cell: millis, null: true},
		{name: "optional json", value: Optional(JSON()), cell: payload, null: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			standard := Group{"m": Map(String(), test.value)}
			root := Group{"m": mapNode{Group{"entries": Repeated(orderedGroup{
				Group: Group{"m_key": String(), "a_val": test.value},
				order: []string{"m_key", "a_val"},
			})}}}
			schema := NewSchema("schema", root)
			key := mustLeaf(t, schema, "m", "entries", "m_key")
			value := mustLeaf(t, schema, "m", "entries", "a_val")
			std := NewSchema("schema", standard)
			stdKey := mustLeaf(t, std, "m", "key_value", "key")
			stdValue := mustLeaf(t, std, "m", "key_value", "value")
			if key.ColumnIndex != stdKey.ColumnIndex || value.ColumnIndex != stdValue.ColumnIndex ||
				key.MaxDefinitionLevel != stdKey.MaxDefinitionLevel || value.MaxDefinitionLevel != stdValue.MaxDefinitionLevel {
				t.Fatalf("levels differ from key_value")
			}
			rows := []Row{{
				ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				test.cell.Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			}}
			if test.null {
				rows = append(rows, Row{
					ByteArrayValue([]byte("b")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					NullValue().Level(0, key.MaxDefinitionLevel, value.ColumnIndex),
				})
			}
			got := readMapAny(t, root, rows)
			want := readMapAny(t, standard, rows)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("renamed %#v, standard %#v", got, want)
			}
		})
	}

	t.Run("date key", func(t *testing.T) {
		root := Group{"m": mapNode{Group{"entries": Repeated(orderedGroup{
			Group: Group{"day": Date(), "label": String()},
			order: []string{"day", "label"},
		})}}}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "m", "entries", "day")
		value := mustLeaf(t, schema, "m", "entries", "label")
		if key.ColumnIndex != 0 || value.ColumnIndex != 1 {
			t.Fatalf("column order = day %d label %d", key.ColumnIndex, value.ColumnIndex)
		}
		rows := []Row{{
			Int32Value(20000).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			ByteArrayValue([]byte("late")).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
		}}
		got := readMapAny(t, root, rows)
		want := readMapAny(t, Group{"m": Map(Date(), String())}, rows)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("renamed %#v, standard %#v", got, want)
		}
	})
}

func TestMapKeyValueStaysStrict(t *testing.T) {
	for _, node := range []Node{
		mapNode{Group{"entries": Repeated(Group{"key": String(), "value": Optional(Int(64))})}},
		mapNode{Group{"entries": Repeated(Group{"item": Int(32)})}},
		mapNode{Group{"key_value": Repeated(Group{"value": Int(32)})}},
		mapNode{Group{"key_value": Repeated(Group{"key": Int(32), "other": Int(32)})}},
	} {
		if _, _, ok := mapKeyValue(node); ok {
			t.Fatalf("mapKeyValue accepted\n%s", node)
		}
	}
	if _, _, ok := mapKeyValue(Map(String(), Int(64))); !ok {
		t.Fatal("mapKeyValue rejected a standard map")
	}

	type row struct {
		M map[string]int64 `parquet:"m"`
	}
	var buf bytes.Buffer
	w := NewGenericWriter[row](&buf)
	if _, err := w.Write([]row{{M: map[string]int64{"a": 1}}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f := openTestFile(t, buf.Bytes())
	if _, ok := f.Schema().Lookup("m", "key_value", "key"); !ok {
		t.Fatalf("writer schema:\n%s", f.Schema())
	}
	if _, ok := f.Schema().Lookup("m", "entries", "key"); ok {
		t.Fatalf("writer used entries:\n%s", f.Schema())
	}
}

func TestWriteNonstandardMapPanics(t *testing.T) {
	schema := NewSchema("schema", Group{"m": mapNode{Group{"entries": Repeated(Group{
		"key":   String(),
		"value": Optional(Int(64)),
	})}}})
	defer func() {
		rec := recover()
		if rec == nil {
			t.Fatal("writing a Go map through an entries schema did not panic")
		}
		if !strings.Contains(fmt.Sprint(rec), "logical type MAP") {
			t.Fatalf("panic = %v, want the invalid map shape", rec)
		}
	}()
	var buf bytes.Buffer
	w := NewGenericWriter[struct {
		M map[string]*int64 `parquet:"m"`
	}](&buf, schema)
	n := int64(1)
	_, _ = w.Write([]struct {
		M map[string]*int64 `parquet:"m"`
	}{{M: map[string]*int64{"a": &n}}})
	_ = w.Close()
}

func sampleOptionalMaps(t *testing.T, root Node) ([]Row, []any) {
	t.Helper()
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", "entries", "key")
	value := mustLeaf(t, schema, "m", "entries", "value")
	if key.MaxDefinitionLevel != 1 || value.MaxDefinitionLevel != 2 || key.MaxRepetitionLevel != 1 {
		t.Fatalf("levels key def=%d value def=%d rep=%d", key.MaxDefinitionLevel, value.MaxDefinitionLevel, key.MaxRepetitionLevel)
	}
	return optionalMapRows(key, value)
}

func optionalMapRows(key, value LeafColumn) ([]Row, []any) {
	rows := []Row{
		{
			NullValue().Level(0, 0, key.ColumnIndex),
			NullValue().Level(0, 0, value.ColumnIndex),
		},
		{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int64Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
		},
		{
			ByteArrayValue([]byte("b")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			ByteArrayValue([]byte("c")).Level(1, key.MaxDefinitionLevel, key.ColumnIndex),
			Int64Value(2).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			NullValue().Level(1, key.MaxDefinitionLevel, value.ColumnIndex),
		},
		{
			ByteArrayValue([]byte("")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int64Value(0).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
		},
	}
	want := []any{
		map[string]any{"m": map[string]any{}},
		map[string]any{"m": map[string]any{"a": i64ptr(1)}},
		map[string]any{"m": map[string]any{"b": i64ptr(2), "c": (*int64)(nil)}},
		map[string]any{"m": map[string]any{"": i64ptr(0)}},
	}
	return rows, want
}

func assertSameMapRead(t *testing.T, standard, other Node, rows []Row, want []any) {
	t.Helper()
	standardRows := readMapAny(t, standard, rows)
	otherRows := readMapAny(t, other, rows)
	if !reflect.DeepEqual(otherRows, standardRows) || !reflect.DeepEqual(otherRows, want) {
		t.Fatalf("entries %#v, standard %#v, want %#v", otherRows, standardRows, want)
	}
}

func assertMapAny(t *testing.T, root Node, rows []Row, want []any) {
	t.Helper()
	got := readMapAny(t, root, rows)
	if len(rows) == 0 {
		if len(got) != 0 {
			t.Fatalf("zero rows read %#v", got)
		}
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func readMapAny(t *testing.T, root Node, rows []Row) []any {
	t.Helper()
	f := writeTestFile(t, root, rows)
	data := fileBytes(t, f)
	if len(rows) == 0 {
		r := NewGenericReader[any](bytes.NewReader(data))
		t.Cleanup(func() { r.Close() })
		buf := make([]any, 1)
		n, err := r.Read(buf)
		if n != 0 || !errors.Is(err, io.EOF) || isInvalidMapShape(err) {
			t.Fatalf("empty file n=%d err=%v", n, err)
		}
		return nil
	}
	got := readGenericRows(t, data)
	if classic := readClassicRows(t, data); !reflect.DeepEqual(classic, got) {
		t.Fatalf("reader %#v, generic %#v", classic, got)
	}
	var v any
	if err := f.Schema().Reconstruct(&v, readMapShapeRows(t, data)[0].Clone()); err != nil {
		t.Fatalf("Reconstruct: %v", err)
	} else if !reflect.DeepEqual(v, got[0]) {
		t.Fatalf("Reconstruct %#v, read %#v", v, got[0])
	}
	// Raw rows stay readable. Reconstruction is the step that used to fail.
	raw := readMapShapeRows(t, data)
	if len(raw) != len(rows) {
		t.Fatalf("ReadRows = %d rows, wrote %d", len(raw), len(rows))
	}
	return got
}

// assertStructMapEmpty checks that a Go map still reads as an empty map.
// The Go schema names the repeated group key_value, and these files do not,
// so column conversion does not see the entries. That read already succeeded
// with an empty map; reconstruction of the file schema is what used to fail.
func assertStructMapEmpty(t *testing.T, root Node, rows []Row) {
	t.Helper()
	if len(rows) == 0 {
		return
	}
	f := writeTestFile(t, root, rows)
	type row struct {
		M map[string]*int64 `parquet:"m"`
	}
	got := readGeneric[row](t, f)
	if len(got) != len(rows) {
		t.Fatalf("struct read length %d, want %d", len(got), len(rows))
	}
	for i, row := range got {
		if row.M == nil || len(row.M) != 0 {
			t.Fatalf("row %d struct map = %#v, want empty", i, row.M)
		}
	}
	classic := readClassic[row](t, f)
	if !reflect.DeepEqual(classic, got) {
		t.Fatalf("classic struct %#v, generic %#v", classic, got)
	}
}

func assertMapRejected(t *testing.T, root Node) {
	t.Helper()
	schema := NewSchema("schema", root)
	f := writeTestFile(t, root, nullRows(schema, 1))
	data := fileBytes(t, f)
	r := NewGenericReader[any](bytes.NewReader(data))
	t.Cleanup(func() { r.Close() })
	n, err := r.Read(make([]any, 1))
	if n != 0 || !isInvalidMapShape(err) {
		t.Fatalf("Read of\n%s\nn=%d err=%v, want a malformed schema error", root, n, err)
	}
}
