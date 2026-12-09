package parquet

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go/variant"
)

func TestListLogicalElementRules(t *testing.T) {
	pyarrow := listNode{Group{"list": Repeated(Group{"item": Optional(String())})}}
	elem, elemName, ok := listLogicalElement(pyarrow, "answers")
	if !ok || !elem.Leaf() || !elem.Optional() || elem.(Field).Name() != "item" || elemName != "item" {
		t.Fatalf("rule 5 item: elem=%v name=%q ok=%v", elem, elemName, ok)
	}

	standard := listNode{Group{"list": Repeated(Group{"element": String()})}}
	elem, _, ok = listLogicalElement(standard, "answers")
	if !ok || !elem.Leaf() || elem.(Field).Name() != "element" || elem.Optional() {
		t.Fatalf("standard element: %#v ok=%v", elem, ok)
	}

	primitive := listNode{Group{"values": Repeated(Int(32))}}
	elem, _, ok = listLogicalElement(primitive, "nums")
	if !ok || !elem.Leaf() || !elem.Required() || elem.Repeated() {
		t.Fatalf("rule 1: leaf=%v required=%v repeated=%v", elem.Leaf(), elem.Required(), elem.Repeated())
	}

	tuple := listNode{Group{"element": Repeated(Group{
		"str": String(),
		"num": Int(32),
	})}}
	elem, _, ok = listLogicalElement(tuple, "pairs")
	if !ok || elem.Leaf() || elem.Repeated() || len(elem.Fields()) != 2 {
		t.Fatalf("rule 2: %+v", elem)
	}

	arrayTuple := listNode{Group{"array": Repeated(Group{"str": String()})}}
	elem, _, ok = listLogicalElement(arrayTuple, "my_list")
	if !ok || elem.Leaf() || len(elem.Fields()) != 1 || elem.Fields()[0].Name() != "str" {
		t.Fatalf("rule 4 array: unwrapped or renamed: %v", elem)
	}

	namedTuple := listNode{Group{"my_list_tuple": Repeated(Group{"str": String()})}}
	elem, _, ok = listLogicalElement(namedTuple, "my_list")
	if !ok || elem.Leaf() || elem.Fields()[0].Name() != "str" {
		t.Fatalf("rule 4 _tuple: %v", elem)
	}

	// A single field whose repeated group is not "array" or "<name>_tuple"
	// stays unwrapped, even when the inner field is a group.
	notTuple := listNode{Group{"element": Repeated(Group{"str": String()})}}
	elem, _, ok = listLogicalElement(notTuple, "my_list")
	if !ok || !elem.Leaf() || elem.(Field).Name() != "str" {
		t.Fatalf("rule 5 renamed inner field: %v", elem)
	}

	nested := listNode{Group{"array": Repeated(listNode{Group{"array": Repeated(Int(32))}})}}
	elem, elemName, ok = listLogicalElement(nested, "matrix")
	if !ok || elem.Leaf() || !isList(elem) || elem.Repeated() || elemName != "array" {
		t.Fatalf("rule 3: leaf=%v list=%v repeated=%v name=%q", elem.Leaf(), isList(elem), elem.Repeated(), elemName)
	}
}

func TestNormalizeListsPreservesLeafLevels(t *testing.T) {
	roots := []Node{
		Group{"answers": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(String())})}})},
		Group{"answers": Optional(listNode{Group{"list": Repeated(Group{"item": String()})}})},
		Group{"nums": Optional(listNode{Group{"values": Repeated(Int(32))}})},
		Group{"pairs": Optional(listNode{Group{"element": Repeated(Group{"str": String(), "num": Int(32)})}})},
		Group{"my_list": Optional(listNode{Group{"array": Repeated(Group{"str": String()})}})},
		Group{"my_list": Optional(listNode{Group{"my_list_tuple": Repeated(Group{"str": String()})}})},
		Group{"my_list": Optional(listNode{Group{"element": Repeated(Group{"str": String()})}})},
		Group{"fav": Optional(listNode{Group{"bag": Repeated(Group{"array_element": Optional(String())})}})},
		Group{"matrix": Optional(listNode{Group{"array": Repeated(listNode{Group{"array": Repeated(Int(32))}})}})},
		Group{"matrix": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(Int(32))})}})})}})},
		Group{
			"answers": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(String())})}}),
			"passages": Optional(Group{
				"is_selected":  Optional(listNode{Group{"list": Repeated(Group{"item": Optional(Int(32))})}}),
				"passage_text": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(String())})}}),
			}),
			"query": Optional(String()),
		},
	}
	for _, root := range roots {
		norm := normalizeLists(root, "schema")
		sameLeafLevels(t, root, norm)
	}
}

func sameLeafLevels(t *testing.T, original, normalized Node) {
	t.Helper()
	var want, got []leafColumn
	forEachLeafColumnOf(original, func(leaf leafColumn) { want = append(want, leaf) })
	forEachLeafColumnOf(normalized, func(leaf leafColumn) { got = append(got, leaf) })
	if len(want) != len(got) {
		t.Fatalf("leaf count %d, want %d\noriginal:\n%s", len(got), len(want), original)
	}
	for i := range want {
		if got[i].columnIndex != want[i].columnIndex ||
			got[i].maxDefinitionLevel != want[i].maxDefinitionLevel ||
			got[i].maxRepetitionLevel != want[i].maxRepetitionLevel {
			t.Fatalf("leaf %d got index=%d def=%d rep=%d path=%v, want index=%d def=%d rep=%d path=%v\noriginal:\n%s",
				i,
				got[i].columnIndex, got[i].maxDefinitionLevel, got[i].maxRepetitionLevel, got[i].path,
				want[i].columnIndex, want[i].maxDefinitionLevel, want[i].maxRepetitionLevel, want[i].path,
				original)
		}
	}
}

func TestListWriterUsesElementName(t *testing.T) {
	type row struct {
		Answers []string `parquet:"answers,list"`
	}
	var buf bytes.Buffer
	w := NewGenericWriter[row](&buf)
	if _, err := w.Write([]row{{Answers: []string{"a", "b"}}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f := openTestFile(t, buf.Bytes())
	if _, ok := f.Schema().Lookup("answers", "list", "element"); !ok {
		t.Fatalf("writer schema:\n%s", f.Schema())
	}
	if _, ok := f.Schema().Lookup("answers", "list", "item"); ok {
		t.Fatalf("writer renamed the element to item:\n%s", f.Schema())
	}
	got := readGeneric[row](t, f)
	want := []row{{Answers: []string{"a", "b"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v", got)
	}
}

func TestReadLegacyLists(t *testing.T) {
	t.Run("pyarrow item", func(t *testing.T) {
		// optional group v (LIST) { repeated group list { optional binary item (STRING); } }
		root := Group{"v": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(String())})}})}
		schema := NewSchema("schema", root)
		leaf := mustLeaf(t, schema, "v", "list", "item")
		if _, ok := schema.Lookup("v", "list", "element"); ok {
			t.Fatal("fixture used the standard element name")
		}
		if leaf.MaxDefinitionLevel != 3 || leaf.MaxRepetitionLevel != 1 {
			t.Fatalf("def=%d rep=%d\n%s", leaf.MaxDefinitionLevel, leaf.MaxRepetitionLevel, schema)
		}
		col := leaf.ColumnIndex
		rows := []Row{
			{NullValue().Level(0, 0, col)},
			{NullValue().Level(0, 1, col)},
			{
				ByteArrayValue([]byte("a")).Level(0, 3, col),
				ByteArrayValue([]byte("b")).Level(1, 3, col),
			},
			{
				NullValue().Level(0, 2, col),
				ByteArrayValue([]byte("c")).Level(1, 3, col),
			},
			{ByteArrayValue([]byte("")).Level(0, 3, col)},
		}
		f := writeTestFile(t, root, rows)
		sameLeafLevels(t, f.Schema(), normalizeLists(f.Schema(), f.Schema().Name()))

		type optionalStrings struct {
			V []*string `parquet:"v,optional,list"`
		}
		sp := func(s string) *string { return &s }
		want := []optionalStrings{
			{},
			{V: []*string{}},
			{V: []*string{sp("a"), sp("b")}},
			{V: []*string{nil, sp("c")}},
			{V: []*string{sp("")}},
		}
		got := readGeneric[optionalStrings](t, f)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("generic reader got %#v", got)
		}
		if got[1].V == nil {
			t.Fatal("empty list became nil")
		}
		classic := readClassic[optionalStrings](t, f)
		if !reflect.DeepEqual(classic, want) {
			t.Fatalf("reader got %#v", classic)
		}

		// Required Go strings keep present values. A null element has no
		// representation and becomes the zero string.
		type requiredStrings struct {
			V []string `parquet:"v,optional,list"`
		}
		gotReq := readGeneric[requiredStrings](t, f)
		wantReq := []requiredStrings{
			{},
			{V: []string{}},
			{V: []string{"a", "b"}},
			{V: []string{"", "c"}},
			{V: []string{""}},
		}
		if !reflect.DeepEqual(gotReq, wantReq) {
			t.Fatalf("required elements got %#v", gotReq)
		}
	})

	t.Run("pyarrow required item", func(t *testing.T) {
		root := Group{"v": Optional(listNode{Group{"list": Repeated(Group{"item": String()})}})}
		schema := NewSchema("schema", root)
		leaf := mustLeaf(t, schema, "v", "list", "item")
		if leaf.MaxDefinitionLevel != 2 || leaf.MaxRepetitionLevel != 1 {
			t.Fatalf("def=%d rep=%d\n%s", leaf.MaxDefinitionLevel, leaf.MaxRepetitionLevel, schema)
		}
		col := leaf.ColumnIndex
		f := writeTestFile(t, root, []Row{
			{NullValue().Level(0, 0, col)},
			{NullValue().Level(0, 1, col)},
			{
				ByteArrayValue([]byte("x")).Level(0, 2, col),
				ByteArrayValue([]byte("y")).Level(1, 2, col),
			},
		})
		type row struct {
			V []string `parquet:"v,list"`
		}
		got := readGeneric[row](t, f)
		// A required Go list cannot represent a null list, so both the null
		// and the empty file lists reconstruct as empty slices.
		want := []row{{V: []string{}}, {V: []string{}}, {V: []string{"x", "y"}}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %#v", got)
		}
	})

	t.Run("rule 1 repeated primitive", func(t *testing.T) {
		root := Group{"nums": Optional(listNode{Group{"values": Repeated(Int(32))}})}
		schema := NewSchema("schema", root)
		if _, ok := schema.Lookup("nums", "list", "element"); ok {
			t.Fatal("fixture was rewritten to the standard list shape")
		}
		leaf := mustLeaf(t, schema, "nums", "values")
		if leaf.MaxDefinitionLevel != 2 || leaf.MaxRepetitionLevel != 1 {
			t.Fatalf("def=%d rep=%d\n%s", leaf.MaxDefinitionLevel, leaf.MaxRepetitionLevel, schema)
		}
		col := leaf.ColumnIndex
		f := writeTestFile(t, root, []Row{
			{NullValue().Level(0, 0, col)},
			{NullValue().Level(0, 1, col)},
			{Int32Value(10).Level(0, 2, col), Int32Value(20).Level(1, 2, col)},
		})
		type row struct {
			Nums []int32 `parquet:"nums,optional,list"`
		}
		got := readGeneric[row](t, f)
		want := []row{{}, {Nums: []int32{}}, {Nums: []int32{10, 20}}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %#v", got)
		}
	})

	t.Run("rule 2 repeated group", func(t *testing.T) {
		root := Group{"pairs": Optional(listNode{Group{"element": Repeated(Group{
			"str": String(),
			"num": Int(32),
		})}})}
		schema := NewSchema("schema", root)
		num := mustLeaf(t, schema, "pairs", "element", "num")
		str := mustLeaf(t, schema, "pairs", "element", "str")
		if num.ColumnIndex != 0 || str.ColumnIndex != 1 || num.MaxDefinitionLevel != 2 {
			t.Fatalf("num=%+v str=%+v\n%s", num, str, schema)
		}
		f := writeTestFile(t, root, []Row{
			{
				NullValue().Level(0, 0, num.ColumnIndex),
				NullValue().Level(0, 0, str.ColumnIndex),
			},
			{
				Int32Value(1).Level(0, 2, num.ColumnIndex),
				Int32Value(2).Level(1, 2, num.ColumnIndex),
				ByteArrayValue([]byte("a")).Level(0, 2, str.ColumnIndex),
				ByteArrayValue([]byte("b")).Level(1, 2, str.ColumnIndex),
			},
		})
		type pair struct {
			Str string `parquet:"str"`
			Num int32  `parquet:"num"`
		}
		type row struct {
			Pairs []pair `parquet:"pairs,optional,list"`
		}
		got := readGeneric[row](t, f)
		want := []row{
			{},
			{Pairs: []pair{{Str: "a", Num: 1}, {Str: "b", Num: 2}}},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %#v", got)
		}
	})

	t.Run("rule 4 array and name_tuple", func(t *testing.T) {
		for _, repeatedName := range []string{"array", "my_list_tuple"} {
			t.Run(repeatedName, func(t *testing.T) {
				root := Group{"my_list": Optional(listNode{Group{repeatedName: Repeated(Group{"str": String()})}})}
				schema := NewSchema("schema", root)
				leaf := mustLeaf(t, schema, "my_list", repeatedName, "str")
				if leaf.MaxDefinitionLevel != 2 {
					t.Fatalf("def=%d\n%s", leaf.MaxDefinitionLevel, schema)
				}
				f := writeTestFile(t, root, []Row{
					{ByteArrayValue([]byte("one")).Level(0, 2, leaf.ColumnIndex)},
					{
						ByteArrayValue([]byte("two")).Level(0, 2, leaf.ColumnIndex),
						ByteArrayValue([]byte("three")).Level(1, 2, leaf.ColumnIndex),
					},
				})
				type tuple struct {
					Str string `parquet:"str"`
				}
				type row struct {
					MyList []tuple `parquet:"my_list,optional,list"`
				}
				got := readGeneric[row](t, f)
				want := []row{
					{MyList: []tuple{{Str: "one"}}},
					{MyList: []tuple{{Str: "two"}, {Str: "three"}}},
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("got %#v", got)
				}
				wantAny := []any{
					map[string]any{"my_list": []any{map[string]any{"str": "one"}}},
					map[string]any{"my_list": []any{map[string]any{"str": "two"}, map[string]any{"str": "three"}}},
				}
				if got := readGeneric[any](t, f); !reflect.DeepEqual(got, wantAny) {
					t.Fatalf("got %#v, want %#v", got, wantAny)
				}
			})
		}
	})

	t.Run("rule 5 renamed element", func(t *testing.T) {
		// Spec example: repeated group "element" { required binary str }.
		// The inner field is the element, not a one-field tuple.
		root := Group{"my_list": Optional(listNode{Group{"element": Repeated(Group{"str": String()})}})}
		schema := NewSchema("schema", root)
		leaf := mustLeaf(t, schema, "my_list", "element", "str")
		f := writeTestFile(t, root, []Row{
			{ByteArrayValue([]byte("s")).Level(0, leaf.MaxDefinitionLevel, leaf.ColumnIndex)},
		})
		type row struct {
			MyList []string `parquet:"my_list,optional,list"`
		}
		got := readGeneric[row](t, f)
		if !reflect.DeepEqual(got, []row{{MyList: []string{"s"}}}) {
			t.Fatalf("got %#v\n%s", got, schema)
		}
	})

	t.Run("athena bag array_element", func(t *testing.T) {
		root := Group{"fav": Optional(listNode{Group{"bag": Repeated(Group{"array_element": Optional(String())})}})}
		schema := NewSchema("schema", root)
		leaf := mustLeaf(t, schema, "fav", "bag", "array_element")
		col := leaf.ColumnIndex
		f := writeTestFile(t, root, []Row{{
			ByteArrayValue([]byte("a")).Level(0, leaf.MaxDefinitionLevel, col),
			ByteArrayValue([]byte("b")).Level(1, leaf.MaxDefinitionLevel, col),
		}})
		type row struct {
			Fav []string `parquet:"fav,optional,list"`
		}
		got := readGeneric[row](t, f)
		if !reflect.DeepEqual(got, []row{{Fav: []string{"a", "b"}}}) {
			t.Fatalf("got %#v", got)
		}
	})

	t.Run("pyarrow nested item", func(t *testing.T) {
		root := Group{"matrix": Optional(listNode{Group{"list": Repeated(Group{
			"item": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(Int(32))})}}),
		})}})}
		schema := NewSchema("schema", root)
		leaf := mustLeaf(t, schema, "matrix", "list", "item", "list", "item")
		if _, ok := schema.Lookup("matrix", "list", "element", "list", "element"); ok {
			t.Fatal("fixture used the standard element name")
		}
		if leaf.MaxDefinitionLevel != 5 || leaf.MaxRepetitionLevel != 2 {
			t.Fatalf("def=%d rep=%d\n%s", leaf.MaxDefinitionLevel, leaf.MaxRepetitionLevel, schema)
		}
		col := leaf.ColumnIndex
		// [[1, 2], [3]]
		f := writeTestFile(t, root, []Row{{
			Int32Value(1).Level(0, 5, col),
			Int32Value(2).Level(2, 5, col),
			Int32Value(3).Level(1, 5, col),
		}})
		type row struct {
			Matrix [][]int32 `parquet:"matrix,list"`
		}
		got := readGeneric[row](t, f)
		want := []row{{Matrix: [][]int32{{1, 2}, {3}}}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %#v", got)
		}
	})

	t.Run("rule 3 nested 2-level", func(t *testing.T) {
		root := Group{"matrix": Optional(listNode{Group{
			"array": Repeated(listNode{Group{"array": Repeated(Int(32))}}),
		}})}
		schema := NewSchema("schema", root)
		leaf := mustLeaf(t, schema, "matrix", "array", "array")
		if leaf.MaxDefinitionLevel != 3 || leaf.MaxRepetitionLevel != 2 {
			t.Fatalf("def=%d rep=%d\n%s", leaf.MaxDefinitionLevel, leaf.MaxRepetitionLevel, schema)
		}
		col := leaf.ColumnIndex
		f := writeTestFile(t, root, []Row{{
			Int32Value(1).Level(0, 3, col),
			Int32Value(2).Level(2, 3, col),
			Int32Value(3).Level(1, 3, col),
		}})
		type row struct {
			Matrix [][]int32 `parquet:"matrix,optional,list"`
		}
		got := readGeneric[row](t, f)
		if !reflect.DeepEqual(got, []row{{Matrix: [][]int32{{1, 2}, {3}}}}) {
			t.Fatalf("got %#v\n%s", got, schema)
		}
	})

	t.Run("pyarrow group of lists", func(t *testing.T) {
		// Shape from microsoft/ms_marco: the middle group stays "list" and the
		// element is "item".
		root := Group{
			"answers": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(String())})}}),
			"passages": Optional(Group{
				"is_selected":  Optional(listNode{Group{"list": Repeated(Group{"item": Optional(Int(32))})}}),
				"passage_text": Optional(listNode{Group{"list": Repeated(Group{"item": Optional(String())})}}),
			}),
			"query": Optional(String()),
		}
		schema := NewSchema("schema", root)
		cols := schema.Columns()
		wantCols := [][]string{
			{"answers", "list", "item"},
			{"passages", "is_selected", "list", "item"},
			{"passages", "passage_text", "list", "item"},
			{"query"},
		}
		if len(cols) != len(wantCols) {
			t.Fatalf("columns %v\n%s", cols, schema)
		}
		for i := range wantCols {
			if !slices.Equal(cols[i], wantCols[i]) {
				t.Fatalf("column %d = %v, want %v\n%s", i, cols[i], wantCols[i], schema)
			}
		}
		answers := mustLeaf(t, schema, "answers", "list", "item")
		selected := mustLeaf(t, schema, "passages", "is_selected", "list", "item")
		text := mustLeaf(t, schema, "passages", "passage_text", "list", "item")
		query := mustLeaf(t, schema, "query")
		if answers.MaxDefinitionLevel != 3 || selected.MaxDefinitionLevel != 4 || query.MaxDefinitionLevel != 1 {
			t.Fatalf("answers def=%d selected def=%d text def=%d query def=%d\n%s",
				answers.MaxDefinitionLevel, selected.MaxDefinitionLevel, text.MaxDefinitionLevel, query.MaxDefinitionLevel, schema)
		}
		f := writeTestFile(t, root, []Row{
			{
				ByteArrayValue([]byte("alpha")).Level(0, answers.MaxDefinitionLevel, answers.ColumnIndex),
				ByteArrayValue([]byte("beta")).Level(1, answers.MaxDefinitionLevel, answers.ColumnIndex),
				Int32Value(1).Level(0, selected.MaxDefinitionLevel, selected.ColumnIndex),
				Int32Value(0).Level(1, selected.MaxDefinitionLevel, selected.ColumnIndex),
				ByteArrayValue([]byte("p0")).Level(0, text.MaxDefinitionLevel, text.ColumnIndex),
				ByteArrayValue([]byte("p1")).Level(1, text.MaxDefinitionLevel, text.ColumnIndex),
				ByteArrayValue([]byte("what")).Level(0, query.MaxDefinitionLevel, query.ColumnIndex),
			},
			{
				NullValue().Level(0, 0, answers.ColumnIndex),
				NullValue().Level(0, 0, selected.ColumnIndex),
				NullValue().Level(0, 0, text.ColumnIndex),
				NullValue().Level(0, 0, query.ColumnIndex),
			},
		})
		sameLeafLevels(t, f.Schema(), normalizeLists(f.Schema(), f.Schema().Name()))

		type passages struct {
			IsSelected  []int32  `parquet:"is_selected,list"`
			PassageText []string `parquet:"passage_text,list"`
		}
		type row struct {
			Answers  []string  `parquet:"answers,list"`
			Passages *passages `parquet:"passages"`
			Query    *string   `parquet:"query"`
		}
		q := "what"
		want := []row{
			{
				Answers: []string{"alpha", "beta"},
				Passages: &passages{
					IsSelected:  []int32{1, 0},
					PassageText: []string{"p0", "p1"},
				},
				Query: &q,
			},
			{Answers: []string{}},
		}
		got := readGeneric[row](t, f)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("generic reader got %#v", got)
		}
		classic := readClassic[row](t, f)
		if !reflect.DeepEqual(classic, want) {
			t.Fatalf("reader got %#v", classic)
		}
	})
}

func mustLeaf(t *testing.T, schema *Schema, path ...string) LeafColumn {
	t.Helper()
	leaf, ok := schema.Lookup(path...)
	if !ok {
		t.Fatalf("missing column %v\n%s", path, schema)
	}
	return leaf
}

func writeTestFile(t *testing.T, root Node, rows []Row) *File {
	t.Helper()
	schema := NewSchema("schema", root)
	var buf bytes.Buffer
	w := NewWriter(&buf, schema)
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatalf("write rows: %v\nschema:\n%s", err, schema)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return openTestFile(t, buf.Bytes())
}

func openTestFile(t *testing.T, data []byte) *File {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func readGeneric[T any](t *testing.T, f *File) []T {
	t.Helper()
	r := NewGenericReader[T](bytes.NewReader(fileBytes(t, f)))
	t.Cleanup(func() { r.Close() })
	rows := make([]T, 32)
	n, err := r.Read(rows)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n == len(rows) {
		t.Fatal("row buffer filled")
	}
	return slices.Clone(rows[:n])
}

func readClassic[T any](t *testing.T, f *File) []T {
	t.Helper()
	r := NewReader(bytes.NewReader(fileBytes(t, f)))
	t.Cleanup(func() { r.Close() })
	var out []T
	for {
		var row T
		err := r.Read(&row)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
}

func fileBytes(t *testing.T, f *File) []byte {
	t.Helper()
	buf := make([]byte, f.Size())
	n, err := f.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if int64(n) != f.Size() {
		t.Fatalf("read %d of %d", n, f.Size())
	}
	return buf
}

func TestReadNestedMapValues(t *testing.T) {
	// Written by PyArrow 26.0.1 with use_compliant_nested_type=False: lists
	// uses "item", while structs.values uses "element".
	data, err := os.ReadFile("testdata/nested_map_values.parquet")
	if err != nil {
		t.Fatal(err)
	}
	f := openTestFile(t, data)
	type listStruct struct {
		Values []*int32 `parquet:"values,list,optional"`
	}
	type row struct {
		Lists   map[string][]*int32          `parquet:"lists,optional" parquet-value:",list,optional"`
		Maps    map[string]map[string]*int32 `parquet:"maps,optional" parquet-value:",optional"`
		Structs map[string]*listStruct       `parquet:"structs,optional"`
	}
	p := func(n int32) *int32 { return &n }
	want := []row{
		{
			Lists:   map[string][]*int32{"a": {p(1), nil, p(2)}, "b": {}},
			Maps:    map[string]map[string]*int32{"a": {"x": p(1), "y": p(2)}, "b": {}},
			Structs: map[string]*listStruct{"a": {Values: []*int32{p(3), nil, p(4)}}, "b": {Values: []*int32{}}},
		},
		{
			Lists:   map[string][]*int32{"c": nil},
			Maps:    map[string]map[string]*int32{"c": nil},
			Structs: map[string]*listStruct{"c": nil, "d": {}},
		},
		{Lists: map[string][]*int32{}, Maps: map[string]map[string]*int32{}, Structs: map[string]*listStruct{}},
		{},
	}
	type obj = map[string]any
	wantAny := []any{
		obj{
			"lists":   obj{"a": []any{int32(1), nil, int32(2)}, "b": []any{}},
			"maps":    obj{"a": obj{"x": int32(1), "y": int32(2)}, "b": obj{}},
			"structs": obj{"a": obj{"values": []any{int32(3), nil, int32(4)}}, "b": obj{"values": []any{}}},
		},
		obj{"lists": obj{"c": nil}, "maps": obj{"c": nil}, "structs": obj{"c": nil, "d": obj{"values": nil}}},
		obj{"lists": obj{}, "maps": obj{}, "structs": obj{}},
		obj{"lists": nil, "maps": nil, "structs": nil},
	}
	if got := readGeneric[any](t, f); !reflect.DeepEqual(got, wantAny) {
		t.Errorf("got %#v, want %#v", got, wantAny)
	}
	if got := readClassic[any](t, f); !reflect.DeepEqual(got, wantAny) {
		t.Errorf("got %#v, want %#v", got, wantAny)
	}
	t.Run("repeated values", func(t *testing.T) {
		type repeatedRow struct {
			Lists map[string][]int32 `parquet:"lists,optional"`
		}
		want := []repeatedRow{
			{Lists: map[string][]int32{"a": {1, 0, 2}, "b": {}}},
			{Lists: map[string][]int32{"c": {}}},
			{Lists: map[string][]int32{}},
			{},
		}
		if got := readGeneric[repeatedRow](t, f); !reflect.DeepEqual(got, want) {
			t.Errorf("got %#v, want %#v", got, want)
		}
	})
	t.Run("legacy map entries", func(t *testing.T) {
		root := Group{"lists": Optional(mapNode{Group{"map": Repeated(Group{
			"key":   String(),
			"value": Optional(listNode{Group{"array": Repeated(Group{"x": Int(32)})}}),
		})}})}
		schema := NewSchema("schema", root)
		key := mustLeaf(t, schema, "lists", "map", "key")
		value := mustLeaf(t, schema, "lists", "map", "value", "array", "x")
		f := writeTestFile(t, root, []Row{{
			ByteArrayValue([]byte("a")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int32Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
			Int32Value(2).Level(value.MaxRepetitionLevel, value.MaxDefinitionLevel, value.ColumnIndex),
		}})
		type element struct {
			X int32  `parquet:"x"`
			Y int32  `parquet:"y"`
			Z *int32 `parquet:"z,optional"`
		}
		type legacyRow struct {
			Lists map[string][]element `parquet:"lists,optional"`
		}
		want := []legacyRow{{Lists: map[string][]element{"a": {{X: 1}, {X: 2}}}}}
		if got := readGeneric[legacyRow](t, f); !reflect.DeepEqual(got, want) {
			t.Errorf("got %#v, want %#v", got, want)
		}
	})
	for _, test := range []struct {
		name string
		read func(*testing.T) []row
	}{
		{"generic", func(t *testing.T) []row {
			r := NewGenericReader[row](bytes.NewReader(data))
			defer r.Close()
			batch := make([]row, 1)
			var got []row
			for range want {
				n, err := r.Read(batch)
				if n != 1 || (err != nil && err != io.EOF) {
					t.Fatalf("read nested map values: n=%d err=%v", n, err)
				}
				got = append(got, batch[0])
			}
			return got
		}},
		{"file schema", func(t *testing.T) []row {
			r := NewGenericReader[row](bytes.NewReader(data), f.Schema())
			defer r.Close()
			got := make([]row, len(want)+1)
			n, err := r.Read(got)
			if err != nil && err != io.EOF {
				t.Fatal(err)
			}
			return got[:n]
		}},
		{"classic", func(t *testing.T) []row { return readClassic[row](t, f) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			defer func() {
				if err := recover(); err != nil {
					t.Errorf("reading nested map values panicked: %v", err)
				}
			}()
			if got := test.read(t); !reflect.DeepEqual(got, want) {
				t.Errorf("got %#v, want %#v", got, want)
			}
		})
	}
	t.Run("integer keys", func(t *testing.T) {
		for _, test := range []struct {
			name string
			key  Node
			data Value
			text string
		}{
			{"int32", Int(32), Int32Value(7), "7"},
			{"int64", Int(64), Int64Value(-1), "-1"},
			{"uint32", Uint(32), Int32Value(-1), "4294967295"},
			{"uint64", Uint(64), Int64Value(-1), "18446744073709551615"},
		} {
			t.Run(test.name, func(t *testing.T) {
				root := Group{"m": Map(test.key, List(Int(32)))}
				schema := NewSchema("schema", root)
				key := mustLeaf(t, schema, "m", "key_value", "key")
				value := mustLeaf(t, schema, "m", "key_value", "value", "list", "element")
				f := writeTestFile(t, root, []Row{{
					test.data.Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
					Int32Value(1).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
					Int32Value(2).Level(value.MaxRepetitionLevel, value.MaxDefinitionLevel, value.ColumnIndex),
				}})
				want := []any{obj{"m": obj{test.text: []any{int32(1), int32(2)}}}}
				if got := readGeneric[any](t, f); !reflect.DeepEqual(got, want) {
					t.Errorf("got %#v, want %#v", got, want)
				}
			})
		}
	})
}

func TestReadMapWithMalformedListValue(t *testing.T) {
	for _, test := range []struct {
		name  string
		child Node
	}{
		{"required group", Group{"element": Int(32)}},
		{"optional group", Optional(Group{"element": Int(32)})},
		{"required primitive", Int(32)},
		{"optional primitive", Optional(Int(32))},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := Group{
				"m": Optional(Map(String(), listNode{Group{"list": test.child}})),
				"z": Int(32),
			}
			schema := NewSchema("schema", root)
			key := mustLeaf(t, schema, "m", "key_value", "key")
			valuePath := []string{"m", "key_value", "value", "list"}
			if !test.child.Leaf() {
				valuePath = append(valuePath, "element")
			}
			value := mustLeaf(t, schema, valuePath...)
			z := mustLeaf(t, schema, "z")
			nullMap := func(n int32) Row {
				return Row{
					NullValue().Level(0, 0, key.ColumnIndex),
					NullValue().Level(0, 0, value.ColumnIndex),
					Int32Value(n).Level(0, z.MaxDefinitionLevel, z.ColumnIndex),
				}
			}
			f := writeTestFile(t, root, []Row{nullMap(41), {
				ByteArrayValue([]byte("k")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
				Int32Value(7).Level(0, value.MaxDefinitionLevel, value.ColumnIndex),
				Int32Value(42).Level(0, z.MaxDefinitionLevel, z.ColumnIndex),
			}, nullMap(43)})
			t.Run("untyped", func(t *testing.T) {
				defer func() {
					if err := recover(); err != nil {
						t.Errorf("reading malformed map list panicked: %v", err)
					}
				}()
				r := NewGenericReader[any](f)
				defer r.Close()
				rows := make([]any, 1)
				readNull := func(z int32) {
					t.Helper()
					n, err := r.Read(rows)
					want := map[string]any{"m": nil, "z": z}
					if n != 1 || (err != nil && err != io.EOF) || !reflect.DeepEqual(rows[0], want) {
						t.Errorf("reading null map: n=%d err=%v got=%#v, want %#v", n, err, rows[0], want)
					}
				}
				readNull(41)
				if n, err := r.Read(rows); n != 0 || err == nil {
					t.Errorf("reading malformed map list: n=%d err=%v, want no rows and an error", n, err)
				}
				readNull(43)
			})
			t.Run("conversion", func(t *testing.T) {
				defer func() {
					if err := recover(); err != nil {
						t.Errorf("converting malformed map list panicked: %v", err)
					}
				}()
				type row struct {
					M map[string][]int32 `parquet:"m,optional"`
					Z int32              `parquet:"z"`
				}
				if _, err := Convert(SchemaOf(row{}), f.Schema()); err != nil {
					t.Fatal(err)
				}
				want := []row{{Z: 41}, {M: map[string][]int32{"k": {}}, Z: 42}, {Z: 43}}
				if got := readGeneric[row](t, f); !reflect.DeepEqual(got, want) {
					t.Errorf("got %#v, want %#v", got, want)
				}
			})
		})
	}
}

func TestReadLegacyListProjection(t *testing.T) {
	for _, middle := range []string{"list", "bag"} {
		for _, element := range []string{"element", "item"} {
			for _, target := range [][2]string{{middle, element}, {"list", "element"}} {
				t.Run(middle+"/"+element+"/"+target[0]+"/"+target[1], func(t *testing.T) {
					from := Group{"l": Optional(listNode{Group{middle: Repeated(Group{element: Optional(Group{"x": Int(32)})})}})}
					to := NewSchema("schema", Group{"l": Optional(listNode{Group{target[0]: Repeated(Group{target[1]: Optional(Group{
						"x": Int(32), "y": Int(32), "z": Optional(Int(32)),
					})})}})})
					schema := NewSchema("schema", from)
					x := mustLeaf(t, schema, "l", middle, element, "x")
					input := []Row{
						{Int32Value(11).Level(0, 3, 0), Int32Value(22).Level(1, 3, 0)},
						{NullValue().Level(0, 1, 0)},
						{NullValue().Level(0, 0, 0)},
						{NullValue().Level(0, 2, 0), Int32Value(33).Level(1, 3, 0)},
					}
					if x.MaxDefinitionLevel != 3 || x.MaxRepetitionLevel != 1 || x.ColumnIndex != 0 {
						t.Fatalf("unexpected input levels: %+v", x)
					}
					conv, err := Convert(to, schema)
					if err != nil {
						t.Fatal(err)
					}
					rows := make([]Row, len(input))
					for i := range input {
						rows[i] = input[i].Clone()
					}
					if n, err := conv.Convert(rows); n != len(rows) || err != nil {
						t.Fatalf("converted %d rows: %v", n, err)
					}
					for i, row := range rows {
						want := input[i].Clone()
						for column := 1; column <= 2; column++ {
							for _, parent := range input[i] {
								value := NullValue()
								if column == 1 && parent.DefinitionLevel() == 3 {
									value = Int32Value(0)
								}
								want = append(want, value.Level(parent.RepetitionLevel(), parent.DefinitionLevel(), column))
							}
						}
						if !row.Equal(want) {
							t.Errorf("converted row %d: got %+v, want %+v", i, row, want)
						}
					}
					f := writeTestFile(t, from, input)
					r := NewGenericReader[any](f, to)
					defer r.Close()
					got := make([]any, len(input))
					n, err := r.Read(got)
					point := func(x int32) any { return map[string]any{"x": x, "y": int32(0), "z": nil} }
					want := []any{
						map[string]any{"l": []any{point(11), point(22)}},
						map[string]any{"l": []any{}},
						map[string]any{"l": nil},
						map[string]any{"l": []any{nil, point(33)}},
					}
					if n != len(want) || (err != nil && err != io.EOF) || !reflect.DeepEqual(got, want) {
						t.Errorf("reading projected list: n=%d err=%v got %#v, want %#v", n, err, got, want)
					}
				})
			}
		}
	}
}

func TestReadNestedMapTupleValues(t *testing.T) {
	for _, placement := range []string{"map value", "struct in map", "nested map", "list of maps"} {
		for _, optional := range []bool{false, true} {
			name := "required"
			if optional {
				name = "optional"
			}
			t.Run(placement+"/"+name, func(t *testing.T) {
				listName := "value"
				if placement == "struct in map" {
					listName = "xs"
				}
				list := Node(listNode{Group{listName + "_tuple": Repeated(Group{"x": Int(32)})}})
				if optional {
					list = Optional(list)
				}
				var root Node
				item := []any{map[string]any{"x": int32(42)}}
				var want any
				switch placement {
				case "map value":
					root = Group{"m": Map(String(), list)}
					want = map[string]any{"m": map[string]any{"k": item}}
				case "struct in map":
					root = Group{"m": Map(String(), Group{"xs": list})}
					want = map[string]any{"m": map[string]any{"k": map[string]any{"xs": item}}}
				case "nested map":
					root = Group{"m": Map(String(), Map(String(), list))}
					want = map[string]any{"m": map[string]any{"k": map[string]any{"k": item}}}
				case "list of maps":
					root = Group{"m": List(Map(String(), list))}
					want = map[string]any{"m": []any{map[string]any{"k": item}}}
				}
				schema := NewSchema("schema", root)
				var row Row
				for _, path := range schema.Columns() {
					leaf := mustLeaf(t, schema, path...)
					value := ByteArrayValue([]byte("k"))
					if leaf.Node.Type().Kind() == Int32 {
						value = Int32Value(42)
					}
					row = append(row, value.Level(0, leaf.MaxDefinitionLevel, leaf.ColumnIndex))
				}
				f := writeTestFile(t, root, []Row{row})
				if got := readGeneric[any](t, f); !reflect.DeepEqual(got, []any{want}) {
					t.Errorf("got %#v, want %#v", got, []any{want})
				}
			})
		}
	}
}

func TestReadNestedListTuples(t *testing.T) {
	tuple := func(name string) Node {
		return listNode{Group{name + "_tuple": Repeated(Group{"x": Int(32)})}}
	}
	for _, test := range []struct {
		name string
		node Node
	}{
		{"required element", List(tuple("element"))},
		{"optional item", listNode{Group{"bag": Repeated(Group{"item": Optional(tuple("item"))})}}},
		{"legacy repeated list", listNode{Group{"groups": Repeated(tuple("groups"))}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := Group{"m": Map(String(), test.node)}
			want := map[string]any{"m": map[string]any{"k": []any{[]any{map[string]any{"x": int32(42)}}}}}
			schema := NewSchema("schema", root)
			var row Row
			for _, path := range schema.Columns() {
				leaf := mustLeaf(t, schema, path...)
				value := ByteArrayValue([]byte("k"))
				if leaf.Node.Type().Kind() == Int32 {
					value = Int32Value(42)
				}
				row = append(row, value.Level(0, leaf.MaxDefinitionLevel, leaf.ColumnIndex))
			}
			f := writeTestFile(t, root, []Row{row})
			if got := readGeneric[any](t, f); !reflect.DeepEqual(got, []any{want}) {
				t.Errorf("got %#v, want %#v", got, []any{want})
			}
		})
	}
}

func TestReadNestedOptionalListTuples(t *testing.T) {
	inner := listNode{Group{"item_tuple": Repeated(Group{"x": Int(32)})}}
	root := Group{"m": Map(String(), listNode{Group{"bag": Repeated(Group{"item": Optional(inner)})}})}
	schema := NewSchema("schema", root)
	key := mustLeaf(t, schema, "m", "key_value", "key")
	x := mustLeaf(t, schema, "m", "key_value", "value", "bag", "item", "item_tuple", "x")
	if x.MaxDefinitionLevel != 4 || x.MaxRepetitionLevel != 3 {
		t.Fatalf("unexpected levels: %+v", x)
	}
	f := writeTestFile(t, root, []Row{
		{
			ByteArrayValue([]byte("k")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			NullValue().Level(0, 2, x.ColumnIndex),
			NullValue().Level(2, 3, x.ColumnIndex),
			Int32Value(42).Level(2, 4, x.ColumnIndex),
			Int32Value(43).Level(2, 4, x.ColumnIndex),
			Int32Value(44).Level(3, 4, x.ColumnIndex),
		},
		{
			ByteArrayValue([]byte("k")).Level(0, key.MaxDefinitionLevel, key.ColumnIndex),
			Int32Value(9).Level(0, 4, x.ColumnIndex),
		},
	})
	want := []any{
		map[string]any{"m": map[string]any{"k": []any{nil, []any{}, []any{map[string]any{"x": int32(42)}}, []any{map[string]any{"x": int32(43)}, map[string]any{"x": int32(44)}}}}},
		map[string]any{"m": map[string]any{"k": []any{[]any{map[string]any{"x": int32(9)}}}}},
	}
	if got := readGeneric[any](t, f); !reflect.DeepEqual(got, want) {
		t.Errorf("got %#v, want %#v", got, want)
	}
	type point struct {
		X int32 `parquet:"x"`
	}
	type record struct {
		M map[string][][]point `parquet:"m"`
	}
	r := NewGenericReader[record](f, f.Schema())
	defer r.Close()
	got := make([]record, len(want))
	n, err := r.Read(got)
	wantTyped := []record{
		{M: map[string][][]point{"k": {nil, {}, {{42}}, {{43}, {44}}}}},
		{M: map[string][][]point{"k": {{{9}}}}},
	}
	if n != len(wantTyped) || (err != nil && err != io.EOF) || !reflect.DeepEqual(got, wantTyped) {
		t.Errorf("n=%d err=%v got %#v, want %#v", n, err, got, wantTyped)
	}
}

func TestReconstructLegacyListRoot(t *testing.T) {
	root := Group{"xs": listNode{Group{"xs_tuple": Repeated(Group{"x": Int(32)})}}}.Fields()[0]
	schema := NewSchema("schema", root)
	leaf := mustLeaf(t, schema, "xs_tuple", "x")
	var got any
	if err := schema.Reconstruct(&got, Row{Int32Value(42).Level(0, leaf.MaxDefinitionLevel, leaf.ColumnIndex)}); err != nil {
		t.Fatal(err)
	}
	if want := []any{map[string]any{"x": int32(42)}}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %#v, want %#v", got, want)
	}
}

type nonComparableListField struct {
	Field
	unused []byte
}

type singleFieldNode struct {
	Node
	field Field
}

func (n singleFieldNode) Fields() []Field { return []Field{n.field} }

func TestConvertMissingFieldInNonComparableList(t *testing.T) {
	from := NewSchema("source", Group{"items": List(Group{"x": Int(32)})})
	group := Group{"items": List(Group{"y": Int(32)})}
	to := NewSchema("target", singleFieldNode{
		Node:  group,
		field: nonComparableListField{Field: group.Fields()[0]},
	})
	conversion, err := Convert(to, from)
	if err != nil {
		t.Fatal(err)
	}
	rows := []Row{{Int32Value(42).Level(0, 1, 0)}}
	if n, err := conversion.Convert(rows); err != nil || n != 1 {
		t.Fatalf("Convert: n=%d err=%v", n, err)
	}
	want := []Row{{Int32Value(0).Level(0, 1, 0)}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %v, want %v", rows, want)
	}
}

func TestReadMapLogicalValues(t *testing.T) {
	for _, test := range []struct {
		name  string
		node  Node
		value Value
		want  any
	}{
		{"enum", Enum(), ByteArrayValue([]byte("blue")), "blue"},
		{"binary", Leaf(ByteArrayType), ByteArrayValue([]byte("bytes")), "bytes"},
		{"fixed", Leaf(FixedLenByteArrayType(3)), FixedLenByteArrayValue([]byte{1, 2, 3}), []byte{1, 2, 3}},
		{"uint32", Uint(32), Int32Value(-1), uint32(math.MaxUint32)},
		{"decimal32", Decimal(2, 9, Int32Type), Int32Value(125), float32(1.25)},
		{"decimal64", Decimal(2, 18, Int64Type), Int64Value(125), float64(1.25)},
		{"decimal bytes", Decimal(2, 4, ByteArrayType), ByteArrayValue([]byte{0, 125}), new(big.Float).SetPrec(192).SetFloat64(1.25)},
		{"decimal fixed", Decimal(2, 4, FixedLenByteArrayType(2)), FixedLenByteArrayValue([]byte{255, 131}), new(big.Float).SetPrec(192).SetFloat64(-1.25)},
		{"json", JSON(), ByteArrayValue([]byte(`{"name":"alice","n":1}`)), map[string]any{"name": "alice", "n": float64(1)}},
		{"json null", JSON(), ByteArrayValue([]byte(`null`)), nil},
		{"comma field", Group{"full,name": String()}, ByteArrayValue([]byte("alice")), map[string]any{"full,name": "alice"}},
		{"optional comma field", Optional(Group{"full,name": String()}), ByteArrayValue([]byte("alice")), map[string]any{"full,name": "alice"}},
		{"escaped field", Group{"full\\name": String()}, ByteArrayValue([]byte("alice")), map[string]any{"full\\name": "alice"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := Group{"m": Map(String(), test.node), "v": test.node}
			mapLevel, topLevel := 1, 0
			if test.node.Optional() {
				mapLevel++
				topLevel++
			}
			f := writeTestFile(t, root, []Row{{
				NullValue().Level(0, 0, 0),
				NullValue().Level(0, 0, 1),
				test.value.Level(0, topLevel, 2),
			}, {
				ByteArrayValue([]byte("key")).Level(0, 1, 0),
				test.value.Level(0, mapLevel, 1),
				test.value.Level(0, topLevel, 2),
			}})
			equal := func(got any) bool {
				if want, ok := test.want.(*big.Float); ok {
					n, ok := got.(*big.Float)
					return ok && n.Cmp(want) == 0
				}
				return reflect.DeepEqual(got, test.want)
			}
			defer func() {
				if v := recover(); v != nil {
					t.Errorf("logical map values: reconstruction panicked: %v", v)
				}
			}()
			for _, got := range [][]any{readGeneric[any](t, f), readClassic[any](t, f)} {
				if empty := got[0].(map[string]any)["m"].(map[string]any); len(empty) != 0 {
					t.Errorf("logical map values: empty map has entries: %#v", empty)
				}
				row := got[1].(map[string]any)
				m := row["m"].(map[string]any)
				if !equal(m["key"]) || !equal(row["v"]) {
					t.Errorf("logical map values: map=%#v, top-level=%#v, want %#v", m["key"], row["v"], test.want)
				}
			}
		})
	}
}

func TestReadMapJSONValueAfterError(t *testing.T) {
	root := Group{"m": Map(String(), JSON()), "z": String()}
	good := Row{
		ByteArrayValue([]byte("good")).Level(0, 1, 0),
		ByteArrayValue([]byte(`{"n":1}`)).Level(0, 1, 1),
	}
	small := Row{
		ByteArrayValue([]byte("next")).Level(0, 1, 0),
		ByteArrayValue([]byte(`{}`)).Level(0, 1, 1),
		ByteArrayValue([]byte("current")).Level(0, 0, 2),
	}
	want := map[string]any{"m": map[string]any{"next": map[string]any{}}, "z": "current"}
	for _, invalid := range []string{"", "{", `{"n":1`, `{"n":1}x`, `{"n":1}{}`} {
		t.Run(invalid, func(t *testing.T) {
			bad := Row{good[0], ByteArrayValue([]byte("bad")).Level(1, 1, 0), good[1], ByteArrayValue([]byte(invalid)).Level(1, 1, 1), small[2]}
			f := writeTestFile(t, root, []Row{bad, small})
			r := NewGenericReader[any](f)
			defer r.Close()
			batch := make([]any, 1)
			if n, err := r.Read(batch); n != 0 || err == nil || err == io.EOF {
				t.Fatalf("invalid JSON map value: n=%d err=%v", n, err)
			}
			retained := batch[0]
			partial := map[string]any{}
			if !reflect.DeepEqual(retained, partial) {
				t.Errorf("partial map: got %#v, want %#v", retained, partial)
			}
			if n, err := r.Read(batch); n != 1 || (err != nil && err != io.EOF) {
				t.Fatalf("read after error: n=%d err=%v", n, err)
			}
			if !reflect.DeepEqual(batch[0], want) || !reflect.DeepEqual(retained, partial) {
				t.Errorf("maps after error: got %#v, retained %#v", batch[0], retained)
			}
			// Reuse the same schema and destination after an error, then omit
			// a later required column. Pooled scratch must not fill it in.
			for range 2 {
				if err := f.Schema().Reconstruct(&batch[0], bad); err == nil {
					t.Fatal("invalid JSON map value was accepted")
				}
				if err := f.Schema().Reconstruct(&batch[0], small); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(batch[0], want) {
					t.Errorf("reconstruct after error: got %#v, want %#v", batch[0], want)
				}
				if err := f.Schema().Reconstruct(&batch[0], small[:2]); err == nil || !strings.Contains(err.Error(), "no values found") {
					t.Errorf("missing later column: got %#v, error %v", batch[0], err)
				}
			}
		})
	}
}

func TestReadMapVariantValues(t *testing.T) {
	shredded, err := ShreddedVariant(String())
	if err != nil {
		t.Fatal(err)
	}
	shreddedObject, err := ShreddedVariant(Group{"name": String()})
	if err != nil {
		t.Fatal(err)
	}
	for name, node := range map[string]Node{"unshredded": Variant(), "shredded": shredded, "shredded object": shreddedObject} {
		t.Run(name, func(t *testing.T) {
			want := []any{"hello", map[string]any{"name": "alice"}, map[string]any{"name": "alice", "other": "extra"}, []byte{1, 2}, nil}
			rows := make([]Row, len(want))
			for i, value := range want {
				metadata, data, err := variant.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				row := Row{ByteArrayValue([]byte("key")).Level(0, 1, 0), ByteArrayValue(metadata).Level(0, 1, 1)}
				if name == "shredded object" {
					if object, ok := value.(map[string]any); ok {
						if extra, ok := object["other"]; ok {
							metadata, data, err = variant.Marshal(map[string]any{"other": extra})
							if err != nil {
								t.Fatal(err)
							}
							row[1] = ByteArrayValue(metadata).Level(0, 1, 1)
							row = append(row, ByteArrayValue(data).Level(0, 2, 2))
						} else {
							row = append(row, NullValue().Level(0, 1, 2))
						}
						row = append(row, NullValue().Level(0, 2, 3), ByteArrayValue([]byte(object["name"].(string))).Level(0, 3, 4))
					} else {
						row = append(row, ByteArrayValue(data).Level(0, 2, 2), NullValue().Level(0, 1, 3), NullValue().Level(0, 1, 4))
					}
				} else if name == "shredded" {
					if text, ok := value.(string); ok {
						row = append(row, NullValue().Level(0, 1, 2), ByteArrayValue([]byte(text)).Level(0, 2, 3))
					} else {
						row = append(row, ByteArrayValue(data).Level(0, 2, 2), NullValue().Level(0, 1, 3))
					}
				} else {
					row = append(row, ByteArrayValue(data).Level(0, 1, 2))
				}
				rows[i] = row
				want[i] = map[string]any{"m": map[string]any{"key": value}}
			}
			file := writeTestFile(t, Group{"m": Map(String(), node)}, rows)
			for _, got := range [][]any{readGeneric[any](t, file), readClassic[any](t, file)} {
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("variant map values: got %#v, want %#v", got, want)
				}
			}
		})
	}
	t.Run("both variant values present", func(t *testing.T) {
		metadata, data, err := variant.Marshal("one")
		if err != nil {
			t.Fatal(err)
		}
		file := writeTestFile(t, Group{"m": Map(String(), shredded)}, []Row{{
			ByteArrayValue([]byte("key")).Level(0, 1, 0), ByteArrayValue(metadata).Level(0, 1, 1),
			ByteArrayValue(data).Level(0, 2, 2), ByteArrayValue([]byte("two")).Level(0, 2, 3),
		}})
		reader := NewGenericReader[any](file)
		defer reader.Close()
		if n, err := reader.Read(make([]any, 1)); n != 0 || err == nil || err == io.EOF {
			t.Fatalf("invalid variant value accepted: n=%d err=%v", n, err)
		}
	})
	for _, extra := range []bool{false, true} {
		t.Run(fmt.Sprintf("invalid column count/extra=%t", extra), func(t *testing.T) {
			fields := Group{"metadata": Leaf(ByteArrayType)}
			row := Row{ByteArrayValue([]byte("key")).Level(0, 1, 0), ByteArrayValue([]byte{0x11, 0, 0}).Level(0, 1, 1)}
			if extra {
				fields["value"], fields["zz_extra"] = Leaf(ByteArrayType), Int(32)
				_, data, err := variant.Marshal("hello")
				if err != nil {
					t.Fatal(err)
				}
				row = append(row, ByteArrayValue(data).Level(0, 1, 2), Int32Value(10).Level(0, 1, 3))
			}
			file := writeTestFile(t, Group{"m": Map(String(), variantNode{fields})}, []Row{row})
			reader := NewGenericReader[any](file)
			defer reader.Close()
			if n, err := reader.Read(make([]any, 1)); n != 0 || err == nil || err == io.EOF {
				t.Fatalf("expected invalid variant schema error: n=%d err=%v", n, err)
			}
		})
	}
}

func TestReadMapLargeKey(t *testing.T) {
	var key [2048]byte
	key[0], key[len(key)-1] = 'a', 'z'
	file := writeTestFile(t, Group{"m": Map(Leaf(FixedLenByteArrayType(len(key))), Optional(Int(32)))}, []Row{{
		FixedLenByteArrayValue(key[:]).Level(0, 1, 0), Int32Value(42).Level(0, 2, 1),
	}})
	var got struct {
		M map[[2048]byte]any `parquet:"m"`
	}
	row := readAllRows(t, fileBytes(t, file))[0]
	if err := file.Schema().Reconstruct(&got, row); err != nil {
		t.Fatal(err)
	}
	for _, value := range row {
		if value.Kind() == FixedLenByteArray {
			for i := range value.ByteArray() {
				value.ByteArray()[i] = 0
			}
		}
	}
	if !reflect.DeepEqual(got.M, map[[2048]byte]any{key: int32(42)}) {
		t.Fatal("large map key or logical value changed")
	}
}

func TestReadMapGroupKey(t *testing.T) {
	for _, name := range []string{"a", "-", "escaped\\name", strings.Repeat(`\`, 1<<16)} {
		file := writeTestFile(t, Group{"m": Map(Group{name: Int(32)}, Optional(Int(32)))}, []Row{{
			Int32Value(1).Level(0, 1, 0), Int32Value(42).Level(0, 2, 1),
		}})
		keyValue, _, _ := mapKeyValue(file.Schema().Fields()[0])
		keyType := fieldByName(keyValue, "key").GoType()
		dst := reflect.New(reflect.StructOf([]reflect.StructField{{
			Name: "M", Type: reflect.MapOf(keyType, reflect.TypeFor[any]()), Tag: `parquet:"m"`,
		}}))
		row := readAllRows(t, fileBytes(t, file))[0]
		wantKey := int64(1)
		if name == "-" {
			// Keep the existing ignored Go-key field without shifting values
			// into the key column when compiling the value decoder.
			wantKey = 0
		}
		for range 2 {
			if err := file.Schema().Reconstruct(dst.Interface(), row); err != nil {
				t.Fatal(err)
			}
			m := dst.Elem().Field(0)
			keys := m.MapKeys()
			if len(keys) != 1 || keys[0].Field(0).Int() != wantKey || m.MapIndex(keys[0]).Interface() != int32(42) {
				t.Fatal("group map key or logical value changed")
			}
		}
	}
}

func TestReadMapWideValues(t *testing.T) {
	// Include the key and value group in the decoder's node count.
	for _, width := range []int{0, 1024 - 2, 1024 - 1, MaxColumnIndex - 1} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			value := make(Group, width)
			wantValue := make(map[string]any, width)
			row := Row{ByteArrayValue([]byte("key")).Level(0, 1, 0)}
			for i := range width {
				name := fmt.Sprintf("f%05d", i)
				value[name], wantValue[name] = Int(32), int32(i)
				row = append(row, Int32Value(int32(i)).Level(0, 1, i+1))
			}
			root := Group{"m": Map(String(), value)}
			var got []any
			if width == MaxColumnIndex-1 {
				// Exercise the largest column count accepted by OpenFile.
				// Only the parsed schema is needed to reconstruct this row.
				file := writeTestFile(t, root, nil)
				got = make([]any, 2)
				for i := range got {
					if err := file.Schema().Reconstruct(&got[i], row); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				file := writeTestFile(t, root, []Row{row, row})
				got = readGeneric[any](t, file)
			}
			want := map[string]any{"m": map[string]any{"key": wantValue}}
			for _, got := range got {
				if !reflect.DeepEqual(got, want) {
					t.Fatal("wide map value changed")
				}
			}
		})
	}
}

func TestReadMapConcreteValue(t *testing.T) {
	type record struct {
		M map[string]time.Duration `parquet:"m"`
	}
	file := writeTestFile(t, Group{"m": Map(String(), Time(Microsecond))}, []Row{{
		ByteArrayValue([]byte("key")).Level(0, 1, 0), Int64Value(10).Level(0, 1, 1),
	}})
	reader := NewGenericReader[record](file, file.Schema())
	defer reader.Close()
	rows := make([]record, 1)
	if n, err := reader.Read(rows); n != 1 || (err != nil && err != io.EOF) {
		t.Fatalf("read concrete map: n=%d err=%v", n, err)
	}
	// The untyped-value repair must not newly apply TIME's duration scaling
	// to concrete elements reconstructed with an explicit file schema.
	if !reflect.DeepEqual(rows[0].M, map[string]time.Duration{"key": 10}) {
		t.Fatalf("concrete map value changed: %#v", rows[0].M)
	}
}

// Forward-only Rows are supported by RowSeeker. Decoding a buffered row must
// not require rewinding this source to recover the rest of the batch.
type mapValueRowGroup struct {
	RowGroup
	sourceError bool
}

func (g mapValueRowGroup) Rows() Rows {
	return &mapValueRows{Rows: g.RowGroup.Rows(), sourceError: g.sourceError}
}

type mapValueRows struct {
	Rows
	position    int64
	sourceError bool
}

func (r *mapValueRows) ReadRows(rows []Row) (int, error) {
	n, err := r.Rows.ReadRows(rows)
	r.position += int64(n)
	if r.sourceError && n > 0 {
		r.sourceError = false
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (r *mapValueRows) SeekToRow(index int64) error {
	if index < r.position {
		return errors.New("cannot seek backward")
	}
	if err := r.Rows.SeekToRow(index); err != nil {
		return err
	}
	r.position = index
	return nil
}

func TestReadMapValueBatchAfterError(t *testing.T) {
	for _, kind := range []string{"JSON", "VARIANT"} {
		var node Node = JSON()
		var metadata []byte
		values := [][]byte{[]byte(`"first"`), []byte(`"last"`)}
		invalid := []byte(`[1,]`)
		if kind == "VARIANT" {
			node = Variant()
			for i, text := range []string{"first", "last"} {
				var err error
				metadata, values[i], err = variant.Marshal(text)
				if err != nil {
					t.Fatal(err)
				}
			}
			invalid = []byte{3}
		}
		for _, badRows := range [][]int{{0}, {1}, {2}, {0, 1}, {0, 2}} {
			badAt := badRows[0]
			rows := make([]Row, 3)
			for i := range rows {
				data := values[1]
				if slices.Contains(badRows, i) {
					data = invalid
				} else if i < badAt {
					data = values[0]
				}
				row := Row{ByteArrayValue([]byte("key")).Level(0, 1, 0)}
				if kind == "VARIANT" {
					row = append(row, ByteArrayValue(metadata).Level(0, 1, 1))
				}
				rows[i] = append(row, ByteArrayValue(data).Level(0, 1, len(row)))
			}
			file := writeTestFile(t, Group{"m": Map(String(), node)}, rows)
			var want []any
			for i := range rows {
				if slices.Contains(badRows, i) {
					continue
				}
				text := "first"
				if i > badAt {
					text = "last"
				}
				want = append(want, map[string]any{"m": map[string]any{"key": text}})
			}
			for _, mode := range []string{"Read1", "Read3", "Classic", "Resize", "SmallThenLarge", "Iter", "IterBreak", "IterBreakFailedSeek", "IterBreakRaw", "Raw", "RawAlternate", "FailedSeek", "Reset", "Seek", "Close", "SourceError"} {
				t.Run(fmt.Sprintf("%s/bad=%v/%s", kind, badRows, mode), func(t *testing.T) {
					r := NewGenericRowGroupReader[any](mapValueRowGroup{file.RowGroups()[0], mode == "SourceError"})
					defer r.Close()
					read := r.Read
					if mode == "Classic" {
						classic := NewReader(file)
						defer classic.Close()
						read = func(rows []any) (int, error) {
							if err := classic.Read(&rows[0]); err != nil {
								return 0, err
							}
							return 1, nil
						}
					}
					var got []any
					decodeErrors, sourceErrors := 0, 0
					observe := func(err error) {
						if err != nil && err != io.EOF {
							if errors.Is(err, io.ErrUnexpectedEOF) {
								sourceErrors++
							} else {
								decodeErrors++
							}
						}
					}
					if strings.HasPrefix(mode, "Iter") {
						for call := range 3 {
							for row, err := range r.Iter() {
								if err != nil {
									observe(err)
									continue
								}
								got = append(got, row)
								if mode != "Iter" && call == 0 {
									break
								}
							}
							if call == 0 && mode == "IterBreakFailedSeek" {
								if err := r.SeekToRow(0); err == nil {
									t.Fatal("backward seek succeeded")
								}
							}
							if call == 0 && mode == "IterBreakRaw" && badAt == 1 {
								if n, err := r.ReadRows(make([]Row, 1)); n != 0 || !errors.Is(err, errIterRowsBuffered) {
									t.Fatalf("decoded iteration hold: n=%d err=%v", n, err)
								}
							}
						}
					} else {
						batch := make([]any, 3)
						if mode == "Read1" || mode == "SmallThenLarge" || mode == "Classic" {
							batch = batch[:1]
						}
						for call := range 7 {
							if call == 1 && mode == "Resize" {
								batch = batch[:1]
							} else if (call == 1 && mode == "SmallThenLarge") || (call == 2 && mode == "Resize") {
								batch = make([]any, 8)
							}
							n, err := read(batch)
							got = append(got, batch[:n]...)
							observe(err)
							if call == 0 && (mode == "Raw" || mode == "RawAlternate") {
								var raw [3]Row
								rawBatch := raw[:]
								if mode == "RawAlternate" {
									rawBatch = raw[:1]
								}
								n, err := r.ReadRows(rawBatch)
								observe(err)
								if n != min(len(rawBatch), 2-badAt) {
									t.Errorf("raw suffix: got %d rows, want %d", n, min(len(rawBatch), 2-badAt))
								}
								for _, row := range raw[:n] {
									var value any
									if err := file.Schema().Reconstruct(&value, row); err != nil {
										observe(err)
										continue
									}
									got = append(got, value)
								}
							}
							if call == 0 && mode == "FailedSeek" {
								if err := r.SeekToRow(0); err == nil {
									t.Fatal("backward seek succeeded")
								}
							}
							if call == 0 && mode == "Reset" {
								r.Reset()
								got = nil
								decodeErrors = 0
							}
							if call == 0 && mode == "Close" {
								if err := r.Close(); err != nil {
									t.Fatal(err)
								}
								if n, err := read(batch); n != 0 || err == nil {
									t.Fatalf("closed reader: n=%d err=%v", n, err)
								}
								break
							}
							if call == 0 && mode == "Seek" {
								if err := r.SeekToRow(3); err != nil {
									t.Fatal(err)
								}
							}
							if err == io.EOF {
								break
							}
						}
					}
					expected := want
					wantErrors := len(badRows)
					if mode == "Seek" || mode == "Close" {
						expected = want[:badAt]
						wantErrors = 1
					}
					if !slices.EqualFunc(got, expected, reflect.DeepEqual) || decodeErrors != wantErrors || (mode == "SourceError" && sourceErrors != 1) {
						t.Errorf("map batch recovery: got %#v, want %#v, decoding errors=%d source errors=%d", got, expected, decodeErrors, sourceErrors)
					}
				})
			}
		}
	}
}
